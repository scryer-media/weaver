// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! SSU2 uses a datagram port for each capable family. Address admission
//! belongs to the provider, including for observed and introduced peers.
//! All socket work shares the route generation and meters with NTCP2.

pub mod data;
#[cfg(test)]
pub(crate) mod fixture;
pub mod reachability;
mod record;
pub(crate) use record::forwarded;

pub(crate) fn dialable(ri: &crate::directory::Verified, caps: &crate::Capabilities) -> bool {
    [Family::V4, Family::V6].into_iter().any(|family| {
        caps.family(family)
            .and_then(|c| c.udp_payload_max)
            .and_then(|payload| Limit::route(family, payload))
            .is_some_and(|limit| record::endpoint(ri, limit, None).is_ok())
    })
}
mod session;
#[cfg(test)]
mod tests;
pub(crate) use data::Fragments;
pub use session::{Event, Hub, Link};

use crate::{
    Datagrams, Env, Family, Generation, Outgoing, Received,
    budget::{Charge, Class},
    tcp::{self, Shared, Tcp},
};
use std::{future::poll_fn, net::SocketAddr, sync::Arc, time::Duration};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("SSU2 socket I/O failed")]
    Socket,
    #[error("SSU2 datagram send failed")]
    Send,
    #[error("SSU2 route unavailable")]
    Route,
    #[error("unsupported SSU2 address")]
    Address,
    #[error("invalid SSU2 datagram")]
    Packet,
    #[error("SSU2 link capacity exhausted")]
    Full,
    #[error("SSU2 handshake failed")]
    Handshake,
    #[error("SSU2 negotiation failed ({0})")]
    Negotiation(#[from] weaver_i2p_proto::ssu2::handshake::Error),
    #[error(transparent)]
    Data(#[from] data::Error),
    #[error("SSU2 peer closed the link ({0})")]
    Closed(u8),
    #[error("SSU2 handshake expired")]
    Expired,
    #[error("SSU2 link idle")]
    Idle,
    #[error("SSU2 link replaced by authenticated peer")]
    Replaced,
    #[error("SSU2 worker unavailable")]
    Worker,
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
}

type Result<T> = std::result::Result<T, Error>;

const BATCH: usize = 64;
const MAX: usize = 1500;
const EMPTY: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 0);

/// The provider reports UDP payload bytes. RouterInfo advertises a full
/// IP MTU. Only the latter includes IP and UDP headers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limit {
    family: Family,
    payload: u16,
}

impl Limit {
    fn overhead(family: Family) -> u16 {
        match family {
            Family::V4 => 28,
            Family::V6 => 48,
        }
    }
    pub fn route(family: Family, payload: u16) -> Option<Self> {
        (payload >= 1280).then_some(Self {
            family,
            payload: payload.min(MAX as u16 - Self::overhead(family)),
        })
    }
    pub fn peer(self, mtu: u16) -> Result<Self> {
        if !(1280..=1500).contains(&mtu) {
            return Err(Error::Address);
        }
        Ok(Self {
            payload: self.payload.min(mtu - Self::overhead(self.family)),
            ..self
        })
    }
    pub fn bytes(self) -> usize {
        usize::from(self.payload)
    }
    pub fn mtu(self) -> u16 {
        self.payload + Self::overhead(self.family)
    }
    pub fn version(self, offered: &[u8]) -> u8 {
        let has = |v: &[u8]| offered.split(|&b| b == b',').any(|part| part == v);
        if self.payload >= 1290 && has(b"4") {
            4
        } else if has(b"3") {
            3
        } else {
            2
        }
    }
}

enum Ready {
    Sent(usize),
    Received(usize),
}

pub struct Socket {
    _slot: tokio::sync::OwnedSemaphorePermit,
    socket: Option<Box<dyn Datagrams>>,
    net: Arc<dyn crate::RouterNet>,
    failures: u8,
    shared: Arc<Shared>,
    limit: Limit,
    buffers: Box<[[u8; MAX]]>,
    info: Box<[Received; BATCH]>,
    discarded: u64,
    _charge: Charge,
}

impl Socket {
    pub async fn open(tcp: &Tcp, family: Family) -> Result<Option<Self>> {
        let shared = tcp.shared.clone();
        let route = &shared.route;
        route.check().map_err(|_| Error::Route)?;
        let Some(limit) = route
            .caps
            .borrow()
            .family(family)
            .and_then(|caps| caps.udp_payload_max)
            .and_then(|size| Limit::route(family, size))
        else {
            return Ok(None);
        };
        let slot = shared.sockets[usize::from(family == Family::V6)]
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Full)?;
        let charge = shared.budget.charge(Class::Links, BATCH * MAX + 4096)?;
        let bound = route
            .guard(async { Ok(tcp.net.udp(family).await?) })
            .await
            .map_err(|_| Error::Route)?;
        let Some(item) = bound else { return Ok(None) };
        let socket = route.take(item).map_err(|_| Error::Route)?;
        Ok(Some(Self {
            _slot: slot,
            socket: Some(socket),
            net: tcp.net.clone(),
            failures: 0,
            shared,
            limit,
            buffers: vec![[0; MAX]; BATCH].into_boxed_slice(),
            info: Box::new(
                [Received {
                    from: EMPTY,
                    len: 0,
                }; BATCH],
            ),
            discarded: 0,
            _charge: charge,
        }))
    }

    pub fn generation(&self) -> Generation {
        self.shared.route.generation
    }
    pub fn limit(&self) -> Limit {
        self.limit
    }
    pub fn discarded_bytes(&self) -> u64 {
        self.discarded
    }

    /// A nonblocking callback sees each admitted datagram in its original
    /// buffer. Return false for a failed first check. Only accepted bytes
    /// spend inbound bandwidth.
    pub async fn receive(
        &mut self,
        env: &impl Env,
        accept: impl FnMut(SocketAddr, &mut [u8]) -> bool,
    ) -> Result<usize> {
        let Ready::Received(count) = self.drive(env, &[], true).await? else {
            return Err(Error::Packet);
        };
        Ok(self.deliver(count, env.now(), accept))
    }

    fn deliver(
        &mut self,
        count: usize,
        now: std::time::Instant,
        mut accept: impl FnMut(SocketAddr, &mut [u8]) -> bool,
    ) -> usize {
        let mut accepted = 0;
        for (item, buf) in self.info[..count].iter().zip(self.buffers.iter_mut()) {
            if item.len >= 40
                && item.len <= self.limit.bytes()
                && item.from.port() != 0
                && Family::of(&item.from) == self.limit.family
                && self.shared.input.delay(now).is_zero()
                && accept(item.from, &mut buf[..item.len])
            {
                self.shared.input.spent(now, item.len);
                accepted += 1;
            } else {
                self.shared.metrics.discard(item.len);
                self.discarded = self.discarded.saturating_add(item.len as u64);
            }
        }
        accepted
    }

    /// A partial batch advances by exactly the returned prefix. Never
    /// debit a cancelled or pending syscall, and never send a suffix on
    /// another route after revocation.
    pub async fn send(&mut self, env: &impl Env, batch: &[Outgoing<'_>]) -> Result<usize> {
        let Ready::Sent(count) = self.drive(env, batch, false).await? else {
            return Err(Error::Packet);
        };
        Ok(count)
    }

    async fn drive(
        &mut self,
        env: &impl Env,
        batch: &[Outgoing<'_>],
        receive: bool,
    ) -> Result<Ready> {
        if self.socket.is_none() {
            let route = &self.shared.route;
            route.check().map_err(|_| Error::Route)?;
            let bound = route
                .guard(async { Ok(self.net.udp(self.limit.family).await?) })
                .await
                .map_err(|_| Error::Socket)?
                .ok_or(Error::Socket)?;
            self.socket = Some(route.take(bound).map_err(|_| Error::Route)?);
        }
        let socket = self.socket.as_ref().ok_or(Error::Socket)?;
        if (batch.is_empty() && !receive)
            || batch.len() > BATCH
            || batch.iter().any(|d| {
                d.to.port() == 0
                    || Family::of(&d.to) != self.limit.family
                    || !(40..=self.limit.bytes()).contains(&d.payload.len())
            })
        {
            return Err(Error::Packet);
        }
        let meter = &self.shared.output;
        let send = async {
            loop {
                let outcome = poll_fn(|cx| {
                    let now = env.now();
                    let delay = meter.delay(now);
                    if delay != Duration::ZERO {
                        return std::task::Poll::Ready(Ok(Err(delay)));
                    }
                    let credit = meter.credit(now);
                    let (mut len, mut bytes) = (0, 0);
                    for packet in batch {
                        len += 1;
                        bytes += packet.payload.len();
                        if bytes > credit {
                            break;
                        }
                    }
                    socket.poll_send(cx, &batch[..len]).map(|sent| match sent {
                        Ok(n) if n > 0 && n <= len => {
                            meter.spent(now, batch[..n].iter().map(|p| p.payload.len()).sum());
                            Ok(Ok(n))
                        }
                        _ => Err(tcp::Error::Address),
                    })
                })
                .await?;
                match outcome {
                    Ok(n) => return Ok(Ready::Sent(n)),
                    Err(wait) => tokio::time::sleep(wait).await,
                }
            }
        };
        let read = async {
            let mut iter = self.buffers.iter_mut();
            let mut slices: [&mut [u8]; BATCH] =
                std::array::from_fn(|_| iter.next().unwrap().as_mut_slice());
            let count = poll_fn(|cx| socket.poll_recv(cx, &mut slices, &mut self.info[..])).await?;
            if !(1..=BATCH).contains(&count) {
                return Err(tcp::Error::Closed);
            }
            Ok(Ready::Received(count))
        };
        let result = self
            .shared
            .route
            .guard(async {
                tokio::select! {
                    sent = send, if !batch.is_empty() => sent,
                    received = read, if receive => received,
                }
            })
            .await;
        if result.is_ok() {
            self.failures = 0;
        }
        result.map_err(|error| {
            if self.shared.route.check().is_err() {
                self.socket = None;
                Error::Route
            } else if matches!(error, tcp::Error::Address) {
                Error::Send
            } else {
                self.failures += 1;
                if self.failures >= 3 {
                    self.socket = None;
                    self.failures = 0;
                }
                Error::Socket
            }
        })
    }
}
