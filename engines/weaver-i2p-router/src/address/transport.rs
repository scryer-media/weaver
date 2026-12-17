// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Bind the application task to the owner's tunnels. Directory lookups
//! carry one-use reply keys. Their tags are local to this address and
//! replies must return on the selected inbound tunnel.

use super::{
    pump::{Input, Out, Port, Pump},
    sessions::draw,
    *,
};
use crate::{
    Env, RouterHash, UnixSeconds,
    directory::Directory,
    tcp::worker::Workers,
    tunnels::{Owner, Packets, Pool, TunnelId},
};
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant, UNIX_EPOCH},
};
use weaver_i2p_proto::{
    i2np::{Header, Message, MessageType},
    lease::{self, Lease},
    tunnel::Delivery,
};
use zeroize::Zeroizing;

pub struct Requests {
    pub(crate) counts: Arc<crate::driver::metrics::AddressBytes>,
    handle: RouterHandle,
    opens: mpsc::Receiver<Open>,
    workers: Arc<Workers>,
}

impl Requests {
    pub(crate) fn bind(
        budget: Budget,
        caps: watch::Receiver<Capabilities>,
        generation: Generation,
        limit: usize,
        workers: Arc<Workers>,
        running: watch::Receiver<()>,
    ) -> Result<(RouterHandle, Self)> {
        let (mut handle, opens) = RouterHandle::bind(budget, caps, generation, limit)?;
        handle.route.running = Some(running);
        Ok((
            handle.clone(),
            Self {
                counts: Arc::default(),
                handle,
                opens,
                workers,
            },
        ))
    }

    /// Each destination gets an independent source of randomness and a
    /// clock on the router's timeline.
    pub async fn next<E: Env + Sync>(&mut self, env: E) -> Result<Transport> {
        let route = &self.handle.route;
        let open = tokio::select! {biased;_=route.revoked()=>return Err(Error::Down),value=self.opens.recv()=>value.ok_or(Error::Down)?};
        let options = open.options;
        let (pump, port) = Pump::start(open, env, &self.handle, self.workers.clone()).await?;
        let task = tokio::spawn(pump.run());
        Ok(Transport {
            counts: self.counts.clone(),
            port,
            options,
            route: route.clone(),
            budget: self.handle.budget.clone(),
            task,
            inbound: Vec::new(),
            outbound: Vec::new(),
            lookups: HashMap::new(),
            published: None,
        })
    }
}

struct Query {
    key: Zeroizing<[u8; 32]>,
    inbound: TunnelId,
    target: DestHash,
    until: Instant,
}

pub struct Transport {
    counts: Arc<crate::driver::metrics::AddressBytes>,
    port: Port,
    options: Options,
    route: Route,
    budget: Budget,
    task: tokio::task::JoinHandle<()>,
    inbound: Vec<TunnelId>,
    outbound: Vec<TunnelId>,
    lookups: HashMap<[u8; 8], Query>,
    published: Option<(u32, TunnelId, Instant)>,
}

impl Drop for Transport {
    fn drop(&mut self) {
        self.task.abort()
    }
}

pub struct Outgoing {
    via: TunnelId,
    owner: Owner,
    first: RouterHash,
    delivery: Delivery,
    wire: Bytes,
    _charge: Charge,
}

impl Outgoing {
    pub fn first_hop(&self) -> RouterHash {
        self.first
    }
    pub fn packets<'a>(&'a self, pool: &'a Pool, now: Instant) -> Result<Packets<'a>> {
        pool.packets(self.owner, self.via, now, self.delivery, &self.wire)
            .map_err(|_| Error::Unreachable)
    }
}

fn seconds(env: &impl Env) -> Result<u32> {
    env.wall()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Down)?
        .as_secs()
        .try_into()
        .map_err(|_| Error::Down)
}

fn choose(ids: &[TunnelId], env: &mut impl Env) -> Result<TunnelId> {
    let index = ((u64::from(draw(env)) * ids.len() as u64) >> 32) as usize;
    ids.get(index).copied().ok_or(Error::Unreachable)
}

impl Shape {
    fn includes(self, hops: usize) -> bool {
        let base = i16::from(self.length);
        let extra = i16::from(self.variance).abs();
        let lo = if self.variance < 0 {
            base - extra
        } else {
            base
        };
        (lo..=base + extra).contains(&(hops as i16))
    }
}

impl Transport {
    pub fn owner(&self) -> Owner {
        Owner::Address(self.port.owner)
    }
    pub fn options(&self) -> Options {
        self.options
    }

    /// Install a complete replacement together. A malformed or cross-owner
    /// path never replaces a working set, even during renewal.
    pub fn attach(
        &mut self,
        pool: &Pool,
        env: &impl Env,
        inbound: &[TunnelId],
        outbound: &[TunnelId],
    ) -> Result<()> {
        self.route.check()?;
        let now = env.now();
        let wall = seconds(env)?;
        let mut seen = HashSet::new();
        let mut leases = Vec::new();
        for (ids, shape, receiving) in [
            (inbound, self.options.inbound, true),
            (outbound, self.options.outbound, false),
        ] {
            if ids.len() != usize::from(shape.quantity) {
                return Err(Error::Settings);
            }
            for &id in ids {
                let (gateway, until, hops) = pool
                    .details(id, self.owner(), receiving, now)
                    .map_err(|_| Error::Unreachable)?;
                if !shape.includes(hops) || !seen.insert(id) {
                    return Err(Error::Settings);
                }
                if receiving {
                    let expires = wall
                        .checked_add((until - now).as_secs() as u32)
                        .ok_or(Error::Down)?;
                    leases.push(Lease {
                        gateway: gateway.router,
                        tunnel: gateway.tunnel.get().get(),
                        expires,
                    });
                }
            }
        }
        self.port
            .input
            .try_send(Input::Leases(leases))
            .map_err(admission)?;
        self.inbound = inbound.to_vec();
        self.outbound = outbound.to_vec();
        self.published = None;
        Ok(())
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.lookups
            .values()
            .map(|q| q.until)
            .chain(self.published.map(|p| p.2))
            .min()
    }

    pub fn expire(&mut self, now: Instant) -> Result<()> {
        if self.published.is_some_and(|p| p.2 <= now) {
            return Err(Error::Unreachable);
        }
        let expired: Vec<_> = self
            .lookups
            .iter()
            .filter(|(_, q)| q.until <= now)
            .map(|(tag, q)| (*tag, q.target))
            .collect();
        for (tag, peer) in expired {
            self.port
                .input
                .try_send(Input::Lookup(peer, Err(Error::Unreachable)))
                .map_err(admission)?;
            self.lookups.remove(&tag);
        }
        Ok(())
    }

    /// Cancellation safe until an item is returned. All three outbound
    /// message classes are handed to a tunnel, never to a direct link.
    pub async fn next(
        &mut self,
        pool: &Pool,
        dir: &mut Directory,
        env: &mut impl Env,
    ) -> Result<Outgoing> {
        let out = tokio::select! {biased;_=self.route.revoked()=>return Err(Error::Down),item=self.port.out.recv()=>item.ok_or(Error::Down)?};
        self.route.check()?;
        let now = env.now();
        let wall = seconds(env)?;
        let owner = self.owner();
        let via = choose(&self.outbound, env)?;
        let (gateway, _, _) = pool
            .details(via, owner, false, now)
            .map_err(|_| Error::Unreachable)?;
        let first = gateway.router;
        if let Out::Packet(packet, charge) = out {
            let delivery = Delivery::Tunnel {
                gateway: packet.gateway.gateway,
                id: packet.gateway.tunnel,
            };
            self.counts.streams.queued(packet.wire.len());
            return Ok(Outgoing {
                via,
                owner,
                first,
                delivery,
                wire: packet.wire,
                _charge: charge,
            });
        }
        let target = match &out {
            Out::Lookup(peer) => *peer,
            _ => self.port.owner,
        };
        let closest = dir
            .closest(target.as_bytes(), UnixSeconds(u64::from(wall)), 3)
            .map_err(|_| Error::Unreachable)?;
        let inbound = choose(&self.inbound, env)?;
        let back = pool
            .gateway(inbound, owner, now)
            .map_err(|_| Error::Unreachable)?;
        // A Java floodfill that is also the reply gateway dispatches the
        // unwrapped response locally, bypassing one-time reply encryption.
        let router = closest
            .into_iter()
            .find(|r| *r != back.router)
            .ok_or(Error::Unreachable)?;
        let remote = dir.get(&router).ok_or(Error::Unreachable)?;
        let key = *remote.view().encryption_key();
        let tunnel = back.tunnel.get().get();
        let expiration = (u64::from(wall) + 60) * 1000;
        let deadline = now + Duration::from_secs(60);
        let charge = self
            .budget
            .charge(Class::Directory, 16384)
            .map_err(|_| Error::Busy)?;
        let mut ephemeral = Zeroizing::new([0; 32]);
        env.fill(&mut ephemeral[..]);
        let mut pending = None;
        let mut published = None;
        let inner = Zeroizing::new(match out {
            Out::Lookup(peer) => {
                if self.lookups.len() >= PENDING {
                    return Err(Error::Busy);
                }
                let mut tag = [0; 8];
                let mut key = Zeroizing::new([0; 32]);
                env.fill(&mut tag);
                env.fill(&mut key[..]);
                if self.lookups.contains_key(&tag) {
                    return Err(Error::Busy);
                }
                let reply = lease::LookupReply {
                    gateway: back.router,
                    tunnel,
                    key: *key,
                    tag,
                };
                pending = Some((
                    tag,
                    Query {
                        key,
                        inbound,
                        target: peer,
                        until: deadline,
                    },
                ));
                lease::lookup(peer, reply, &[], draw(env), expiration)?
            }
            Out::Store(record) => {
                let token = draw(env);
                let reply = lease::Reply {
                    gateway: back.router,
                    tunnel,
                    token,
                };
                published = Some((token, inbound, deadline));
                lease::store(&record, Some(reply), draw(env), expiration)?
            }
            _ => unreachable!(),
        });
        let padding = [0; 63];
        let wire = lease::wrap(
            &inner,
            &key,
            &ephemeral,
            wall,
            draw(env),
            expiration,
            &padding[..(draw(env) & 63) as usize],
        )?;
        if let Some((tag, request)) = pending {
            self.lookups.insert(tag, request);
        }
        if published.is_some() {
            self.published = published;
        }
        self.counts.directory.queued(wire.len());
        Ok(Outgoing {
            via,
            owner,
            first,
            delivery: Delivery::Router(router),
            wire: wire.into(),
            _charge: charge,
        })
    }

    /// Dispatch only after the tunnel endpoint has authenticated and
    /// reassembled a message and supplied the actual owner and inbound id.
    pub fn receive(
        &mut self,
        env: &impl Env,
        owner: Owner,
        id: TunnelId,
        msg: Message<'_>,
    ) -> Result<()> {
        self.route.check()?;
        if self.owner() != owner || !self.inbound.contains(&id) {
            return Err(Error::Down);
        }
        let now = seconds(env)?;
        if msg.expiration_ms <= u64::from(now) * 1000 {
            return Err(Error::Unreachable);
        }
        if msg.kind == MessageType::DeliveryStatus {
            let (token, path, until) = self.published.ok_or(Error::Unreachable)?;
            if id != path
                || until <= env.now()
                || msg.payload.len() != 12
                || !msg.payload.starts_with(&token.to_be_bytes())
            {
                return Err(Error::Unreachable);
            }
            self.port
                .input
                .try_send(Input::Published)
                .map_err(admission)?;
            self.published = None;
            self.counts
                .directory
                .received(msg.payload.len() + Header::Standard.size());
            return Ok(());
        }
        if msg.kind != MessageType::Garlic {
            return Err(Error::Unreachable);
        }
        let tag: [u8; 8] = msg
            .payload
            .get(4..12)
            .ok_or(Error::Unreachable)?
            .try_into()
            .unwrap();
        if let Some(query) = self.lookups.get(&tag) {
            if id != query.inbound || query.until <= env.now() {
                return Err(Error::Unreachable);
            }
            let decoded = lease::open_reply(&msg, &query.key, &tag, now)?;
            let inner =
                Message::parse(Header::Standard, &decoded, 9216).map_err(|_| Error::Unreachable)?;
            let result = match inner.kind {
                MessageType::DatabaseSearchReply
                    if inner.payload.starts_with(query.target.as_bytes()) =>
                {
                    Err(Error::Unreachable)
                }
                MessageType::DatabaseStore
                    if inner.payload.starts_with(query.target.as_bytes()) =>
                {
                    let record = inner.payload.get(37..).ok_or(Error::Unreachable)?;
                    if record.len() > lease::MAX_BYTES
                        || inner.payload[32] & 15 != 3
                        || inner.payload[33..37] != [0; 4]
                    {
                        return Err(Error::Unreachable);
                    }
                    Ok(Bytes::copy_from_slice(record))
                }
                _ => return Err(Error::Unreachable),
            };
            self.port
                .input
                .try_send(Input::Lookup(query.target, result))
                .map_err(admission)?;
            self.lookups.remove(&tag);
            self.counts
                .directory
                .received(msg.payload.len() + Header::Standard.size());
            return Ok(());
        }
        let charge = self
            .budget
            .charge(Class::Links, msg.payload.len() + 16)
            .map_err(|_| Error::Busy)?;
        let wire = msg
            .encode(Header::Standard, 65535)
            .map_err(|_| Error::Unreachable)?;
        self.port
            .input
            .try_send(Input::Packet(wire.into(), charge))
            .map_err(admission)?;
        self.counts
            .streams
            .received(msg.payload.len() + Header::Standard.size());
        Ok(())
    }
}
