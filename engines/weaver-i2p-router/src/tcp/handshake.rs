// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{AcceptError, Listener};
use ntcp2::{Initiator, Request};
use std::net::SocketAddr;
use tokio::io::AsyncWriteExt;
use zeroize::Zeroizing;

const HANDSHAKE: Duration = Duration::from_secs(15);

/// One use only. Draw before scheduling, so other operations can read the
/// clock while this handshake waits on I/O.
pub struct Entropy {
    secret: Zeroizing<[u8; 32]>,
    padding: [u8; 256],
    lengths: [u8; 2],
}

impl Entropy {
    pub fn draw(env: &mut impl Env) -> Self {
        let mut value = Self {
            secret: Zeroizing::new([0; 32]),
            padding: [0; 256],
            lengths: [0; 2],
        };
        env.fill(value.secret.as_mut());
        env.fill(&mut value.padding);
        env.fill(&mut value.lengths);
        value
    }
    fn pad(&self, index: usize) -> &[u8] {
        let start = index * 128;
        &self.padding[start..start + usize::from(self.lengths[index] & 127)]
    }
}

struct Socket<'a, E> {
    stream: Stream,
    io: &'a Shared,
    env: &'a E,
}

impl<E: Env> Socket<'_, E> {
    async fn read(&mut self, len: usize) -> Result<Vec<u8>> {
        if len > 4096 {
            return Err(Error::Limits);
        }
        let mut buf = vec![0; len];
        let mut pos = 0;
        while pos < len {
            pos += self
                .io
                .input
                .read(self.env, &mut self.stream, &mut buf[pos..])
                .await?;
        }
        Ok(buf)
    }

    // Neither side can legitimately send another byte before our reply.
    async fn end_of_flight(&mut self) -> Result<()> {
        // A blocked meter must not masquerade as a Pending socket.
        loop {
            let delay = self.io.input.delay(self.env.now());
            if delay.is_zero() {
                break;
            }
            tokio::time::sleep(delay).await;
        }
        let mut byte = [0];
        tokio::select! {
            biased;
            read = self.io.input.read(self.env, &mut self.stream, &mut byte) => {
                read?;
                Err(Error::EarlyData)
            }
            _ = std::future::ready(()) => Ok(()),
        }
    }

    async fn send(&mut self, mut wire: &[u8]) -> Result<()> {
        while !wire.is_empty() {
            let n = self
                .io
                .output
                .write(self.env, &mut self.stream, wire)
                .await?;
            wire = &wire[n..];
        }
        self.stream.flush().await?;
        Ok(())
    }
}

pub struct Incoming<'a> {
    tcp: &'a Tcp,
    pub(crate) listener: Box<dyn Listener>,
}

pub struct Accepted<'a> {
    tcp: &'a Tcp,
    stream: Stream,
    addr: SocketAddr,
    target: ntcp2::Target,
    slot: OwnedSemaphorePermit,
    inbound: OwnedSemaphorePermit,
    _opening: OwnedSemaphorePermit,
    _source: sources::Source,
    _charge: Charge,
}

impl Tcp {
    pub async fn listen(&self) -> Result<Incoming<'_>> {
        if self.incoming.iter().all(Option::is_none) {
            return Err(Error::Address);
        }
        let route = &self.shared.route;
        let listener = route
            .guard(async {
                let opened = self.net.listen().await?;
                Ok(route.take(opened.ok_or(RouteFault::Down)?)?)
            })
            .await?;
        Ok(Incoming {
            tcp: self,
            listener,
        })
    }

    /// A cached signature remains valid. Age, route and endpoint admission
    /// must be checked again on each dial.
    pub async fn connect_verified(
        &self,
        env: &impl Env,
        remote: &crate::directory::Verified,
        entropy: Entropy,
    ) -> Result<Link> {
        if !crate::directory::fresh(remote.published_ms(), wall(env)?) {
            return Err(Error::Date);
        }
        let peer = record::dial(
            &remote.view(),
            self.network,
            &self.shared.route.caps.borrow(),
        )?;
        self.open(env, entropy, async { Ok(peer) }).await
    }

    pub async fn connect(&self, env: &impl Env, remote: Bytes, entropy: Entropy) -> Result<Link> {
        if remote.len() > ROUTER_INFO_MAX {
            return Err(Error::Signature);
        }
        let route = &self.shared.route;
        self.open(env, entropy, async {
            let network = self.network;
            let now = wall(env)?;
            let caps = route.caps.borrow().clone();
            let result = self
                .workers
                .run(route.generation, 8192, move || {
                    let ri = record::signed(&remote, network, now)?;
                    record::dial(&ri, network, &caps)
                })
                .await?;
            route.take(result)?
        })
        .await
    }

    async fn open(
        &self,
        env: &impl Env,
        entropy: Entropy,
        endpoint: impl Future<Output = Result<record::Endpoint>>,
    ) -> Result<Link> {
        let (slot, _charge) = self.admit(env.now())?;
        let route = &self.shared.route;
        let work = async {
            let peer = endpoint.await?;
            let hash = RouterHash::new(peer.target.hash);
            if hash == self.hash {
                return Err(Error::Identity);
            }
            let stream = route.take(self.net.connect(peer.addr).await?)?;
            let mut socket = Socket {
                stream,
                io: &self.shared,
                env,
            };
            let mut payload = Vec::new();
            frame::encode_confirmed(&self.local.borrow(), None, entropy.pad(1), &mut payload)?;
            let (initiator, first) = Initiator::start(
                peer.target,
                &entropy.secret,
                seconds(env)?,
                entropy.pad(0),
                payload.len(),
            )?;
            socket.send(&first).await?;
            let reply = socket.read(initiator.created_len()).await?;
            let created = initiator.read_created(&reply, seconds(env)?)?;
            let y = *reply.first_chunk::<32>().ok_or(Error::Closed)?;
            self.admission.lock().map_err(|_| Error::Worker)?.remember(
                &self.shared.budget,
                y,
                env.now(),
            )?;
            let pad = socket.read(created.padding_len()).await?;
            socket.end_of_flight().await?;
            let (keys, confirm) = created.confirm(&pad, &self.key, &payload)?;
            socket.send(&confirm).await?;
            Link::open(self.shared.clone(), socket.stream, hash, keys, slot)
        };
        tokio::time::timeout(HANDSHAKE, route.guard(work))
            .await
            .map_err(|_| Error::Expired)?
    }
}

impl<'a> Incoming<'a> {
    pub async fn accept(&self, env: &impl Env) -> Result<Accepted<'a>> {
        self.tcp.accept_on(env, self.listener.as_ref()).await
    }
}
impl Tcp {
    pub(crate) async fn accept_on(
        &self,
        env: &impl Env,
        listener: &dyn Listener,
    ) -> Result<Accepted<'_>> {
        let (stream, addr) = self
            .shared
            .route
            .guard(async {
                listener.accept().await.map_err(|error| match error {
                    AcceptError::Final(error)
                    | AcceptError::Transient(error)
                    | AcceptError::Again(error) => Error::from(error),
                    AcceptError::Route(fault) => Error::Route(fault),
                })
            })
            .await?;
        self.admit_socket(env, stream, addr)
    }

    pub(crate) fn admit_socket(
        &self,
        env: &impl Env,
        stream: Stream,
        addr: std::net::SocketAddr,
    ) -> Result<Accepted<'_>> {
        let target = self.incoming[usize::from(addr.is_ipv6())].ok_or(Error::Address)?;
        let source = sources::Sources::open(&self.sources, addr.ip())?;
        let inbound = self
            .inbound
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Busy)?;
        let opening = self
            .opening
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Busy)?;
        let (slot, charge) = self.admit_direction(env.now(), true)?;
        Ok(Accepted {
            inbound,
            _opening: opening,
            _source: source,
            tcp: self,
            stream,
            addr,
            target,
            slot,
            _charge: charge,
        })
    }
}

impl Accepted<'_> {
    pub async fn establish(self, env: &impl Env, entropy: Entropy) -> Result<Link> {
        let tcp = self.tcp;
        let route = &tcp.shared.route;
        let mut socket = Socket {
            stream: self.stream,
            io: &tcp.shared,
            env,
        };
        let work = async {
            let x = socket
                .read(32)
                .await?
                .try_into()
                .map_err(|_| Error::Closed)?;
            tcp.admission.lock().map_err(|_| Error::Worker)?.remember(
                &tcp.shared.budget,
                x,
                env.now(),
            )?;
            let request = Request::begin(self.target, x)?;
            let first = socket.read(request.remaining_len()).await?;
            let received = request.read(&first, &tcp.key, seconds(env)?)?;
            let pad = socket.read(received.padding_len()).await?;
            socket.end_of_flight().await?;
            let (responder, reply) =
                received.respond(&pad, &entropy.secret, seconds(env)?, entropy.pad(0))?;
            socket.send(&reply).await?;
            let wire = socket.read(responder.confirmed_len()).await?;
            let confirmed = responder.finish(&wire)?;
            let now = wall(env)?;
            let network = tcp.network;
            let result = tcp
                .workers
                .run(route.generation, 8192, move || -> Result<_> {
                    let wire = frame::decode_confirmed(&confirmed.payload)?;
                    let ri = record::signed(wire, network, now)?;
                    let hash = record::bind(&ri, &confirmed.peer_static, Some(self.addr.ip()))?;
                    let signed = crate::directory::Verified::from_checked(ri, now)
                        .map_err(|_| Error::Signature)?;
                    Ok((hash, signed))
                })
                .await?;
            let (peer, signed) = route.take(result)??;
            if peer == tcp.hash {
                return Err(Error::Identity);
            }
            let mut link = Link::open(
                tcp.shared.clone(),
                socket.stream,
                peer,
                confirmed.secrets,
                self.slot,
            )?;
            link.inbound = Some(self.inbound);
            // Handshake scratch ends before the driver can admit the record.
            let record = tcp
                .shared
                .budget
                .charge(Class::Links, signed.wire().len() + 32)?;
            link.confirmed_record = Some((signed, record));
            link.queue(&[frame::Block::RouterInfo {
                flood: false,
                record: &tcp.local.borrow(),
            }])?;
            link.flush(env).await?;
            Ok(link)
        };
        tokio::time::timeout(HANDSHAKE, route.guard(work))
            .await
            .map_err(|_| Error::Expired)?
    }
}
