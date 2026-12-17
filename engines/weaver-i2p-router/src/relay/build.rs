// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_i2p_proto::build::participate::{Forward, Request};

const MAX_RECENT: usize = 16384;
const REPLAY: Duration = Duration::from_secs(14 * 60);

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
        ) || message.payload.len() > 4352
        {
            return Err(Error::Invalid);
        }
        while self.starts.front().is_some_and(|t| *t <= now) {
            self.starts.pop_front();
        }
        if self.starts.len() >= 64 {
            return Err(Error::Full);
        }
        self.starts.push_back(now + Duration::from_secs(1));
        let local = self.local;
        let secret = self.key.clone();
        let ms = tcp::wall(env)?;
        let bytes = message
            .encode(Header::Short, 4352)
            .map_err(|_| Error::Invalid)?;
        let result = route
            .guard(self.workers.run(route.generation, 16384, move || {
                let message = Message::parse(Header::Short, &bytes, 4352)
                    .map_err(|_| tcp::Error::Signature)?;
                Ok(Request::open(&message, local, &secret, ms))
            }))
            .await?;
        let request = route.take(result)?.map_err(|_| Error::Invalid)?;
        if via_tunnel && request.role() != Role::Gateway {
            return Err(Error::Peer);
        }
        let from = link.peer();
        let next = request.next();
        if next == local && request.role() != Role::Endpoint
            || next == from && request.role() == Role::Participant
        {
            return Err(Error::Peer);
        }
        let now = env.now();
        let token = request.duplicate_key();
        if self.duplicate.contains(&token) {
            return Err(Error::Duplicate);
        }
        let id = request.receive_id();
        let bandwidth = request.bandwidth();
        let mut permit = None;
        if self
            .policy
            .is_some_and(|p| self.table.len() < usize::from(p.max_tunnels))
            && self.shutdown.is_none()
            && request.supported()
            && bandwidth.minimum.unwrap_or(0) <= self.available
            && !self.queues.congested()
            && self.recent.len() < MAX_RECENT
            && let Ok(replay) = self.shared.budget.charge(Class::Relay, 192)
            && let Ok(state) = self
                .shared
                .budget
                .charge(Class::Relay, 1536 + std::mem::size_of::<data::Hop>())
            && pool.reserve_transit(local, route.generation, id)
        {
            self.duplicate.insert(token);
            self.recent.push_back((now + REPLAY, token, replay));
            permit = Some(state);
        }
        let mut pad = [0; 199];
        env.fill(&mut pad);
        let accepted = permit.is_some();
        let action = (|| {
            let ms = tcp::wall(env)?;
            let mut forward = request
                .respond_with_bandwidth(if accepted { 0 } else { 30 }, &pad, ms, self.available)
                .map_err(|_| Error::Invalid)?;
            let bytes = outgoing(env, &forward, ms)?;
            let state = if let Some(charge) = permit {
                let layer = forward.layer.take().ok_or(Error::Invalid)?;
                let hop = data::Hop::new(id, forward.role, next, forward.next_id, layer)?;
                let limit = Bucket::new(now, bandwidth.limit.map(|v| u64::from(v) * 1024));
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
                    Message::parse(Header::Short, &bytes, 4352).map_err(|_| Error::Invalid)?;
                self.process(env, local, &msg)?;
            } else {
                self.queues.push(now, Priority::Control, next, bytes)?;
            }
            if let Some(state) = state {
                self.expiry.insert((state.until, id));
                self.table.insert(id, state);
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
            .encode(Header::Standard, 4352)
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
        .encode(Header::Short, 4352)
    } else {
        msg.encode(Header::Short, 4352)
    };
    wire.map(Bytes::from).map_err(|_| Error::Invalid)
}
