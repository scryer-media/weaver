// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_i2p_proto::build::participate::{self, Forward, Request};

pub(super) const STARTS: usize = 64;
const PER_PEER: usize = 8;
/// The largest build message a relay takes.
const MAX_BUILD: usize = 4352;
/// What opening a request holds on its worker beyond the message and the
/// request (charged with the work): a wrapped request's decrypted body and
/// the record decrypted from it.
const OPEN_SCRATCH: usize = MAX_BUILD + participate::MAX_RECORD;

pub(crate) struct Checked {
    from: RouterHash,
    request: Request,
    direct_bytes: Option<usize>,
    expires: u64,
    memory: Charge,
}

pub(crate) type Job = crate::BoxFuture<'static, Result<Box<Checked>>>;

impl Relay {
    /// The previous hop comes only from the authenticated transport.
    /// Pause for a worker before reserving a tunnel ID, so cancellation
    /// leaves no half-installed tunnel.
    pub async fn request(
        &mut self,
        env: &mut impl Env,
        pool: &mut Pool,
        link: &impl Transport,
        message: &Message<'_>,
    ) -> Result<bool> {
        self.build(env, pool, link, message, false).await
    }
    pub(super) async fn build(
        &mut self,
        env: &mut impl Env,
        pool: &mut Pool,
        link: &impl Transport,
        message: &Message<'_>,
        via_tunnel: bool,
    ) -> Result<bool> {
        let checked = self.prepare(env, pool, link, message, via_tunnel)?.await?;
        self.finish(env, pool, *checked)
    }

    /// Lets the starts that are a second old go, and gives back what the
    /// limiter held for them.
    pub(super) fn end_starts(&mut self, now: Instant) {
        while self.starts.front().is_some_and(|(t, _)| *t <= now) {
            let (_, peer) = self.starts.pop_front().unwrap();
            decrement(&mut self.starting, peer);
        }
        self.starts.shrink();
        // Giving back is never refused.
        let _ = self.settle_starts(0);
    }

    // Charges the start limiter for `more` starts beyond those it holds,
    // or gives back what it no longer holds.
    fn settle_starts(&mut self, more: usize) -> Result<()> {
        let len = self.starts.len() + more;
        // A full queue doubles, to at least four.
        let capacity = if len > self.starts.capacity() {
            (self.starts.capacity() * 2).max(len).max(4)
        } else {
            self.starts.capacity()
        };
        let want = capacity * size_of::<(Instant, RouterHash)>()
            + ordered_bytes::<(RouterHash, usize)>(self.starting.len() + more);
        Ok(self
            .start_bytes
            .settle(&self.shared.budget, Class::Control, want)?)
    }

    pub(crate) fn prepare(
        &mut self,
        env: &impl Env,
        pool: &mut Pool,
        link: &impl Transport,
        message: &Message<'_>,
        via_tunnel: bool,
    ) -> Result<Job> {
        let now = env.now();
        self.tick(pool, now);
        let route = &self.shared.route;
        route.check()?;
        if link.generation() != route.generation {
            return Err(Error::Route);
        }
        if !matches!(
            message.kind,
            MessageType::Garlic
                | MessageType::ShortTunnelBuild
                | MessageType::VariableTunnelBuild
                | MessageType::TunnelBuild
        ) || message.payload.len() > MAX_BUILD
        {
            return Err(Error::Invalid);
        }
        let from = link.peer();
        if self.starts.len() >= STARTS || self.starting.get(&from).copied().unwrap_or(0) >= PER_PEER
        {
            return Err(Error::Full);
        }
        // The wire can wait before the worker runs, and its parsed payload
        // can wait again after worker scratch is released.
        let memory = self
            .shared
            .budget
            .handshake(MAX_BUILD + size_of::<Checked>() + 512)?;
        self.settle_starts(1)?;
        self.starts.push_back((now + Duration::from_secs(1), from));
        *self.starting.entry(from).or_default() += 1;
        let local = self.local;
        let secret = self.key.clone();
        let ms = tcp::wall(env)?;
        let bytes = message
            .encode(Header::Short, MAX_BUILD)
            .map_err(|_| Error::Invalid)?;
        let workers = self.workers.clone();
        let shared = self.shared.clone();
        let expires = message.expiration_ms;
        let direct_bytes = (!via_tunnel).then_some(bytes.len());
        let gateway_only = via_tunnel || message.kind == MessageType::Garlic;
        Ok(Box::pin(async move {
            let route = &shared.route;
            let (request, memory) = route
                .guard_job(workers.run(route.generation, OPEN_SCRATCH, move || {
                    let message = Message::parse(Header::Short, &bytes, MAX_BUILD)
                        .map_err(|_| tcp::Error::Signature)?;
                    Ok::<_, tcp::Error>((Request::open(&message, local, &secret, ms), memory))
                }))
                .await??;
            let request = request.map_err(|_| Error::Invalid)?;
            if gateway_only && request.role() != Role::Gateway {
                return Err(Error::Peer);
            }
            Ok(Box::new(Checked {
                from,
                request,
                direct_bytes,
                expires,
                memory,
            }))
        }))
    }

    pub(crate) fn finish(
        &mut self,
        env: &mut impl Env,
        pool: &mut Pool,
        checked: Checked,
    ) -> Result<bool> {
        let Checked {
            from,
            request,
            direct_bytes,
            expires,
            memory: _memory,
        } = checked;
        let local = self.local;
        let route = &self.shared.route;
        route.check()?;
        if i2np::expired(expires, tcp::wall(env)?) {
            return Err(Error::Invalid);
        }
        let next = request.next();
        if next == local && request.role() != Role::Endpoint
            || next == from && request.role() == Role::Participant
        {
            return Err(Error::Peer);
        }
        let now = env.now();
        // The inner message, gateway body and outer wire can coexist with
        // the forwarded payload. Refuse before consuming the replay key.
        let _scratch = self
            .shared
            .budget
            .charge(Class::Control, 3 * MAX_BUILD + 512)?;
        let token = request.duplicate_key();
        // Both positive and negative replies consume a key. Admission must
        // never produce a different answer to the same build after expiry.
        match self.duplicate.build(env, &token) {
            Err(data::Error::Replay) => return Err(Error::Duplicate),
            other => other?,
        }
        let id = request.receive_id();
        let bandwidth = request.bandwidth();
        // The outer tunnel packets already paid for a nested request.
        // A valid direct build over share can still receive a refusal.
        let within_share = direct_bytes.is_none_or(|n| self.input.admit_build(now, n + 64));
        let mut permit = None;
        if self.policy.is_some_and(|p| {
            let total = usize::from(p.max_tunnels);
            // Allow small private networks to use both directions.
            let per_peer = total.div_ceil(8).clamp(4, 64);
            self.table.len() < total && self.previous.get(&from).copied().unwrap_or(0) < per_peer
        }) && within_share
            && self.shutdown.is_none()
            && request.supported()
            && bandwidth.minimum.unwrap_or(0) <= self.available
            && !self.queues.congested()
            && let Ok(state) = self
                .shared
                .budget
                .charge(Class::Relay, TRANSIT_BYTES + TRANSIT_INDEX)
            && pool.reserve_transit(local, route.generation, id)
        {
            permit = Some(state);
        }
        let mut pad = [0; 199];
        env.fill(&mut pad);
        let accepted = permit.is_some();
        let action = (|| {
            let ms = tcp::wall(env)?;
            let mut forward = request
                .respond_with_bandwidth(
                    if accepted {
                        weaver_i2p_proto::build::Code::Agree
                    } else {
                        weaver_i2p_proto::build::Code::Bandwidth
                    },
                    &pad,
                    ms,
                    self.available,
                )
                .map_err(|_| Error::Invalid)?;
            let bytes = outgoing(env, &forward, ms)?;
            let state = if let Some(charge) = permit {
                let layer = forward.layer.take().ok_or(Error::Invalid)?;
                let hop = data::Hop::new(id, forward.role, next, forward.next_id, layer)?;
                let limit = Bucket::new(now, bandwidth.limit.map(|v| u64::from(v) * BUILD_KB));
                Some(Transit {
                    hop,
                    limit,
                    from,
                    until: now + LIFE,
                    _charge: charge,
                })
            } else {
                None
            };
            if next == local {
                let msg =
                    Message::parse(Header::Short, &bytes, MAX_BUILD).map_err(|_| Error::Invalid)?;
                self.process(env, local, &msg)?;
            } else {
                self.queues.build(now, next, bytes)?;
            }
            if let Some(state) = state {
                self.expiry.insert((state.until, id));
                self.table.insert(id, Box::new(state));
                *self.previous.entry(from).or_default() += 1;
                self.stats.accepted += 1;
            } else {
                self.stats.refused += 1;
            }
            Ok(accepted)
        })();
        if accepted && action.is_err() {
            pool.release_transit(id);
        }
        action
    }
}

fn outgoing(env: &mut impl Env, forward: &Forward, ms: u64) -> Result<Bytes> {
    let expiration_ms = ms.checked_add(30_000).ok_or(Error::Invalid)?;
    let msg = Message {
        kind: forward.kind,
        id: forward.id,
        expiration_ms,
        payload: &forward.payload,
    };
    let wire = if let Some(tunnel) = forward.tunnel {
        let inner = msg
            .encode(Header::Standard, MAX_BUILD)
            .map_err(|_| Error::Invalid)?;
        let mut body = Vec::with_capacity(inner.len() + 6);
        body.extend_from_slice(&tunnel.to_be_bytes());
        body.extend_from_slice(&(inner.len() as u16).to_be_bytes());
        body.extend_from_slice(&inner);
        let mut id = [0; 4];
        env.fill(&mut id);
        Message {
            kind: MessageType::TunnelGateway,
            id: u32::from_be_bytes(id),
            expiration_ms,
            payload: &body,
        }
        .encode(Header::Short, MAX_BUILD)
    } else {
        msg.encode(Header::Short, MAX_BUILD)
    };
    wire.map(Bytes::from).map_err(|_| Error::Invalid)
}
