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
pub use record::Unusable;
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
    Datagrams, Env, Family, Generation, Outgoing, Received, RouteFault,
    budget::{Charge, Class},
    tcp::{self, Shared, Tcp},
};
use std::{future::poll_fn, net::SocketAddr, sync::Arc, time::Duration};
use weaver_i2p_proto::termination::Termination;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("SSU2 socket I/O failed")]
    Socket,
    #[error("SSU2 datagram send failed")]
    Send,
    #[error("SSU2 route unavailable: {0}")]
    Route(#[from] RouteFault),
    #[error("unsupported SSU2 address")]
    Address,
    #[error("no usable SSU2 endpoint: {0}")]
    Endpoint(#[from] Unusable),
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
    #[error("SSU2 peer closed the link ({0:?})")]
    Closed(Termination),
    #[error("SSU2 handshake expired")]
    Expired,
    #[error("SSU2 link idle")]
    Idle,
    #[error("SSU2 link replaced by authenticated peer")]
    Replaced,
    #[error("SSU2 worker unavailable")]
    Worker,
    #[error("SSU2 router stopped")]
    Shutdown,
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
}

impl Error {
    /// The Termination reason sent to the peer when a live link ends for
    /// this error (SSU2 spec, Termination block). None when nothing may be
    /// sent: the socket or route is gone, or the peer already confirmed
    /// our Termination.
    fn termination(&self) -> Option<Termination> {
        match self {
            Self::Socket | Self::Send | Self::Route(_) | Self::Closed(Termination::Received) => {
                None
            }
            Self::Closed(_) => Some(Termination::Received),
            Self::Idle => Some(Termination::Idle),
            Self::Shutdown => Some(Termination::Shutdown),
            Self::Data(data::Error::Timeout) => Some(Termination::Timeout),
            Self::Data(data::Error::Block | data::Error::Message) => Some(Termination::Payload),
            Self::Full
            | Self::Budget(_)
            | Self::Data(data::Error::Full | data::Error::Budget(_)) => Some(Termination::Limits),
            Self::Replaced => Some(Termination::Replaced),
            Self::Address
            | Self::Endpoint(_)
            | Self::Packet
            | Self::Handshake
            | Self::Negotiation(_)
            | Self::Expired
            | Self::Worker
            | Self::Data(data::Error::Limit | data::Error::Exhausted | data::Error::Replay) => {
                Some(Termination::Normal)
            }
        }
    }
}

type Result<T> = std::result::Result<T, Error>;

const BATCH: usize = 64;
const MAX: usize = 1500;
/// What a bound socket holds from its start: its receive batch and its
/// own state.
pub(crate) const SOCKET_BYTES: usize = BATCH * MAX + 4096;
/// What a family's session hub holds from its start: its own state. Its
/// tables and queues are charged each turn as they hold, and each link's
/// indices with its slot, `LINK_INDEX_BYTES` a link.
pub(crate) const HUB_BYTES: usize = size_of::<Hub>();
const EMPTY: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 0);

/// The smallest IP MTU SSU2 runs on, for both families. At it a payload is
/// 1252 bytes on IPv4 and 1232 on IPv6.
pub const MIN_MTU: u16 = 1280;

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
        (u32::from(payload) + u32::from(Self::overhead(family)) >= u32::from(MIN_MTU)).then_some(
            Self {
                family,
                payload: payload.min(MAX as u16 - Self::overhead(family)),
            },
        )
    }
    pub fn peer(self, mtu: u16) -> Result<Self> {
        if !(MIN_MTU..=1500).contains(&mtu) {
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

/// Input before authentication has its own allowance, so handshakes
/// and probes cannot spend or stall what established sessions receive.
/// Inbound handshakes are admitted at most 16 a second, and a hybrid
/// handshake with its RouterInfo is under 8 KiB, so this is four times
/// the most that admitted handshakes can carry.
pub(crate) const HANDSHAKE_KIB: u32 = 512;

/// The smallest datagram received: an SSU2 short header and the
/// smallest header protection sample.
pub(crate) const SMALLEST_INPUT: usize = 40;

/// The meter a received datagram is charged to.
#[derive(Clone, Copy)]
pub(crate) enum Gate {
    /// A datagram for an established session.
    Session,
    /// Token Requests, probes, tokenless or bad-token Session Requests
    /// and other input from a source that has not proved its address.
    Handshake,
    /// A Session Request with a token this router issued, and the rest
    /// of a handshake already admitted. Spoofed sources cannot reach it.
    Token,
}

/// Which meters have credit for the datagram being delivered.
pub(crate) struct Gates<'a> {
    session: &'a tcp::Meter,
    handshake: &'a tcp::Meter,
    token: &'a tcp::Meter,
    now: std::time::Instant,
}

impl Gates<'_> {
    fn meter(&self, gate: Gate) -> &tcp::Meter {
        match gate {
            Gate::Session => self.session,
            Gate::Handshake => self.handshake,
            Gate::Token => self.token,
        }
    }
    pub fn open(&self, gate: Gate) -> bool {
        self.meter(gate).delay(self.now).is_zero()
    }
}

/// The error a [`Datagrams`] port ends a send with when the OS refused
/// `batch[sent]` as larger than its path allows. The `sent` datagrams
/// before it went; that one is dropped, and the socket stays usable.
#[derive(Debug, thiserror::Error)]
#[error("datagram larger than its path allows")]
pub struct Oversize {
    pub sent: usize,
}

impl Oversize {
    pub fn error(sent: usize) -> std::io::Error {
        std::io::Error::other(Self { sent })
    }

    /// Whether the OS refused a datagram as larger than its path allows
    /// (EMSGSIZE, WSAEMSGSIZE), as the host numbers it.
    pub fn refused(error: &std::io::Error) -> bool {
        #[cfg(windows)]
        const CODE: Option<i32> = Some(10040);
        #[cfg(any(target_os = "linux", target_os = "android"))]
        const CODE: Option<i32> = Some(90);
        #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
        const CODE: Option<i32> = Some(40);
        #[cfg(not(any(unix, windows)))]
        const CODE: Option<i32> = None;
        CODE.is_some() && error.raw_os_error() == CODE
    }

    pub fn of(error: &std::io::Error) -> Option<usize> {
        error
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<Self>())
            .map(|o| o.sent)
    }
}

pub struct Socket {
    socket: Option<(Box<dyn Datagrams>, tokio::sync::OwnedSemaphorePermit)>,
    shared: Arc<Shared>,
    limit: Limit,
    buffers: Box<[[u8; MAX]]>,
    info: Box<[Received; BATCH]>,
    discarded: u64,
    /// The place in the last send's batch of the datagram the OS found
    /// too large for its path.
    oversized: Option<usize>,
    _charge: Charge,
}

impl Socket {
    pub async fn open(tcp: &Tcp, family: Family) -> Result<Option<Self>> {
        let shared = tcp.shared.clone();
        let route = &shared.route;
        route.check()?;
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
        let charge = shared.budget.charge(Class::Links, SOCKET_BYTES)?;
        let Some(item) = route.watch(tcp.net.udp(family)).await?? else {
            return Ok(None);
        };
        let socket = route.take(item)?;
        Ok(Some(Self {
            socket: Some((socket, slot)),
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
            oversized: None,
            _charge: charge,
        }))
    }

    pub fn generation(&self) -> Generation {
        self.shared.route.generation
    }
    /// The place in the last send's batch of the datagram the OS refused
    /// as too large.
    pub(crate) fn take_oversized(&mut self) -> Option<usize> {
        self.oversized.take()
    }
    pub fn limit(&self) -> Limit {
        self.limit
    }
    pub fn discarded_bytes(&self) -> u64 {
        self.discarded
    }

    /// A nonblocking callback sees each admitted datagram in its original
    /// buffer. It returns the meter to charge, after checking that meter
    /// has credit, or None for a failed first check. Only accepted bytes
    /// spend inbound bandwidth.
    #[cfg(test)]
    pub(crate) async fn receive(
        &mut self,
        env: &impl Env,
        accept: impl FnMut(SocketAddr, &mut [u8], &Gates<'_>) -> Option<Gate>,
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
        mut accept: impl FnMut(SocketAddr, &mut [u8], &Gates<'_>) -> Option<Gate>,
    ) -> usize {
        let mut accepted = 0;
        let family = usize::from(self.limit.family == Family::V6);
        let gates = Gates {
            session: &self.shared.input,
            handshake: &self.shared.udp_handshake[family],
            token: &self.shared.udp_token[family],
            now,
        };
        for (item, buf) in self.info[..count].iter().zip(self.buffers.iter_mut()) {
            if item.len >= SMALLEST_INPUT
                && item.len <= self.limit.bytes()
                && item.from.port() != 0
                && Family::of(&item.from) == self.limit.family
                && let Some(gate) = accept(item.from, &mut buf[..item.len], &gates)
            {
                gates.meter(gate).spent(now, item.len);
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
        let (socket, _) = self.socket.as_ref().ok_or(Error::Socket)?;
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
        let mut oversized = None;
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
                        // The port broke its contract: nothing sent while
                        // ready, or more than it was handed.
                        Ok(_) => Err(Error::Send),
                        // One datagram too large for its path is that
                        // datagram's refusal, not the socket's end.
                        Err(error) => match Oversize::of(&error) {
                            Some(n) if n < len => {
                                meter.spent(now, batch[..n].iter().map(|p| p.payload.len()).sum());
                                oversized = Some(n);
                                Ok(Ok(n + 1))
                            }
                            Some(_) | None => Err(Error::Send),
                        },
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
            let count = poll_fn(|cx| socket.poll_recv(cx, &mut slices, &mut self.info[..]))
                .await
                .map_err(|_| Error::Socket)?;
            if !(1..=BATCH).contains(&count) {
                return Err(Error::Socket);
            }
            Ok(Ready::Received(count))
        };
        let result = self
            .shared
            .route
            .watch(async {
                tokio::select! {
                    sent = send, if !batch.is_empty() => sent,
                    received = read, if receive => received,
                }
            })
            .await;
        let error = match result {
            Ok(Ok(ready)) => {
                self.oversized = oversized;
                return Ok(ready);
            }
            Ok(Err(error)) => error,
            Err(fault) => Error::Route(fault),
        };
        // The provider consumes destination refusals. An I/O error is
        // final for this binding, including its family permit.
        self.socket = None;
        Err(match self.shared.route.check() {
            Err(fault) => Error::Route(fault),
            Ok(()) => error,
        })
    }
}
