// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    directory::Verified,
    tcp::record::{key, number},
    udp::{Limit, Unusable, record},
};
use weaver_i2p_proto::record::Mapping;

#[derive(Clone, Copy)]
pub struct RelayTarget {
    pub peer: Peer,
    pub via: Introducer,
    pub version: u8,
}

fn hidden(ri: &Verified, limit: Limit) -> Result<Mapping<'_>> {
    let family = match limit.family {
        Family::V4 => b'4',
        Family::V6 => b'6',
    };
    let mut options = None;
    for address in ri.view().addresses() {
        let opts = address.options;
        if !matches!(address.transport, b"SSU" | b"SSU2")
            || !opts
                .get(b"v")
                .is_some_and(|v| v.split(|&b| b == b',').any(|item| item == b"2"))
            || opts.get(b"host").is_some()
            || opts.get(b"port").is_some()
            || !opts.get(b"caps").is_some_and(|caps| caps.contains(&family))
        {
            continue;
        }
        let static_key = key::<32>(opts.get(b"s")).map_err(|_| Error::Address)?;
        if static_key[31] & 128 != 0 || static_key == [0; 32] || options.replace(opts).is_some() {
            return Err(Error::Address);
        }
    }
    options.ok_or(Error::Address)
}

impl Peer {
    fn bound(ri: &Verified, intro: [u8; 32], endpoint: Option<SocketAddr>) -> Result<Self> {
        if intro == [0; 32] {
            return Err(Error::Address);
        }
        // Verified requires Ed25519. The signing field ends at offset 384
        // in both padded and unpadded router identities.
        let public = ri.wire()[352..384].try_into().map_err(|_| Error::Address)?;
        Ok(Self {
            hash: ri.hash(),
            public,
            intro,
            endpoint,
            admitted: None,
        })
    }

    pub fn from_verified(
        ri: &Verified,
        limit: Limit,
        observed: Option<SocketAddr>,
    ) -> Result<Self> {
        match (record::endpoint(ri, limit, observed), observed) {
            (Ok(endpoint), _) => Self::bound(ri, endpoint.target.intro, Some(endpoint.addr)),
            // A hidden peer publishes no host: it is reached by its
            // introduction key alone.
            (Err(Unusable::Absent), None) => {
                let intro = key(hidden(ri, limit)?.get(b"i")).map_err(|_| Error::Address)?;
                Self::bound(ri, intro, None)
            }
            (
                Err(cause @ (Unusable::Absent | Unusable::Elsewhere | Unusable::Contradictory)),
                _,
            ) => Err(Error::Endpoint(cause)),
        }
    }
}

impl RelayTarget {
    /// Select only nonexpired, signed SSU2 slots for a single family.
    /// The introducer's network address is resolved from its own record.
    pub fn advertised(ri: &Verified, limit: Limit, now: u32) -> Result<Vec<Self>> {
        let opts = hidden(ri, limit)?;
        let intro = key(opts.get(b"i")).map_err(|_| Error::Address)?;
        let peer = Peer::bound(ri, intro, None)?;
        let limit = if let Some(mtu) = opts.get(b"mtu") {
            limit
                .peer(number(mtu).map_err(|_| Error::Address)?)
                .map_err(|_| Error::Address)?
        } else {
            limit
        };
        let version = limit.version(opts.get(b"pq").unwrap_or_default());
        let mut items = Vec::with_capacity(3);
        for index in b'0'..=b'2' {
            let Some(hash) = opts.get(&[b'i', b'h', index]) else {
                continue;
            };
            let router = RouterHash::new(key(Some(hash)).map_err(|_| Error::Address)?);
            let tag = number(
                opts.get(&[b'i', b't', b'a', b'g', index])
                    .ok_or(Error::Address)?,
            )
            .map_err(|_| Error::Address)?;
            let expires = match opts.get(&[b'i', b'e', b'x', b'p', index]) {
                Some(value) => number(value).map_err(|_| Error::Address)?,
                None => (ri.published_ms() / 1000)
                    .saturating_add(TAG_LIFETIME.as_secs())
                    .min(u64::from(u32::MAX)) as u32,
            };
            if tag != 0 && expires > now && router != peer.hash {
                items.push(Self {
                    peer,
                    via: Introducer {
                        router,
                        tag,
                        expires,
                    },
                    version,
                });
            }
        }
        Ok(items)
    }
}

impl Controller {
    /// Retain at most one issued tag for an authenticated link.
    pub fn issue_tag(
        &mut self,
        env: &mut impl Env,
        generation: Generation,
        peer: Peer,
    ) -> Result<u32> {
        let now = self.clock(env, generation)?.now;
        self.distinct(peer, self.local)?;
        self.issued.retain(|_, v| v.1 > now);
        if let Some((&tag, _)) = self.issued.iter().find(|(_, v)| v.0.hash == peer.hash) {
            self.issued.insert(tag, (peer, now + TAG_LIFETIME));
            return Ok(tag);
        }
        let tag = u32::from_be_bytes(random(env));
        if self.issued.len() >= MAX_ISSUED || tag == 0 || self.issued.contains_key(&tag) {
            return Err(Error::Full);
        }
        self.issued.insert(tag, (peer, now + TAG_LIFETIME));
        Ok(tag)
    }

    /// An introducer is only usable while its authenticated session lives.
    pub fn learn_tag(
        &mut self,
        env: &impl Env,
        generation: Generation,
        via: Peer,
        tag: u32,
    ) -> Result<()> {
        let clock = self.clock(env, generation)?;
        self.distinct(via, self.local)?;
        if tag == 0 {
            return Err(Error::Packet);
        }
        self.learned.retain(|_, v| v.1 > clock.now);
        if self.learned.len() >= MAX_LEARNED && !self.learned.contains_key(&via.hash) {
            return Err(Error::Full);
        }
        let expires = clock.wall.saturating_add(TAG_LIFETIME.as_secs() as u32);
        self.learned.insert(
            via.hash,
            (
                Introducer {
                    router: via.hash,
                    tag,
                    expires,
                },
                clock.now + TAG_LIFETIME,
            ),
        );
        Ok(())
    }

    /// At most three slots may be advertised by one SSU2 address.
    pub fn introducers(&self, now: Instant) -> impl Iterator<Item = Introducer> + '_ {
        self.learned
            .values()
            .filter_map(move |&(entry, end)| (end > now).then_some(entry))
            .take(3)
    }

    pub fn begin_relay(
        &mut self,
        env: &mut impl Env,
        generation: Generation,
        via: Session,
        target: RelayTarget,
        observed: SocketAddr,
    ) -> Result<Vec<Action>> {
        let clock = self.clock(env, generation)?;
        self.established(via)?;
        self.endpoint(observed)?;
        self.distinct(target.peer, via.peer.hash)?;
        if target.via.router != via.peer.hash
            || target.via.tag == 0
            || !(2..=4).contains(&target.version)
        {
            return Err(Error::Unexpected);
        }
        if target.via.expires <= clock.wall {
            return Err(Error::Expired);
        }
        let nonce = u32::from_be_bytes(random(env));
        self.fresh_nonce(clock.now, nonce)?;
        let request = RelayRequest {
            nonce,
            tag: target.via.tag,
            timestamp: clock.wall,
            version: target.version,
            address: observed,
            signature: [0; 64],
        }
        .sign(&self.seed, via.peer.hash, target.peer.hash)?;
        self.remember(
            clock.now,
            nonce,
            Some(Role::Dial {
                introducer: via.peer,
                target: target.peer,
            }),
        );
        Ok(vec![Action::send(
            via.peer.hash,
            Block::RelayRequest(request),
        )])
    }

    pub(super) fn reject_relay(
        &mut self,
        clock: Clock,
        to: RouterHash,
        introducer: RouterHash,
        nonce: u32,
        code: RelayCode,
    ) -> Result<Vec<Action>> {
        if self.fresh_nonce(clock.now, nonce).is_ok() {
            self.remember(clock.now, nonce, None);
        }
        let response = RelayResponse {
            code,
            nonce,
            timestamp: clock.wall,
            version: 2,
            address: None,
            signature: [0; 64],
            token: None,
        }
        .sign(&self.seed, introducer)?;
        Ok(vec![Action::send(to, Block::RelayResponse(response))])
    }

    pub(super) fn forward_request(
        &mut self,
        clock: Clock,
        from: Session,
        request: RelayRequest,
    ) -> Result<Vec<Action>> {
        clock.fresh(request.timestamp)?;
        if request.address != from.remote {
            return Err(Error::Address);
        }
        self.fresh_nonce(clock.now, request.nonce)?;
        let Some(target) = self
            .issued
            .get(&request.tag)
            .filter(|v| v.1 > clock.now)
            .map(|v| v.0)
        else {
            return self.reject_relay(
                clock,
                from.peer.hash,
                self.local,
                request.nonce,
                RelayCode::BobRelayTagNotFound,
            );
        };
        self.distinct(target, from.peer.hash)?;
        request.verify(&from.peer.public, self.local, target.hash)?;
        self.remember(
            clock.now,
            request.nonce,
            Some(Role::ForwardRelay {
                initiator: from.peer.hash,
                target,
            }),
        );
        Ok(vec![Action::Control {
            to: target.hash,
            record: Some(from.peer.hash),
            block: Block::RelayIntro {
                initiator: from.peer.hash,
                request,
            },
        }])
    }

    pub(super) fn answer_request(
        &mut self,
        env: &mut impl Env,
        clock: Clock,
        via: Peer,
        initiator: Peer,
        request: RelayRequest,
        local_address: Option<SocketAddr>,
    ) -> Result<Vec<Action>> {
        self.distinct(initiator, via.hash)?;
        clock.fresh(request.timestamp)?;
        self.fresh_nonce(clock.now, request.nonce)?;
        if !self.learned.get(&via.hash).is_some_and(|(entry, until)| {
            *until > clock.now && entry.tag == request.tag && entry.expires > clock.wall
        }) {
            return Err(Error::Unexpected);
        }
        self.endpoint(request.address)?;
        if initiator
            .endpoint
            .is_some_and(|addr| addr.ip() != request.address.ip())
        {
            return Err(Error::Address);
        }
        request.verify(&initiator.public, via.hash, self.local)?;
        let local = local_address.ok_or(Error::Address)?;
        self.endpoint(local)?;
        self.punch(clock.now, request.address)?;
        let token = u64::from_be_bytes(random(env));
        if token == 0 {
            return Err(Error::Unexpected);
        }
        let response = RelayResponse {
            code: RelayCode::Accept,
            nonce: request.nonce,
            timestamp: clock.wall,
            version: 2,
            address: Some(local),
            signature: [0; 64],
            token: Some(token),
        }
        .sign(&self.seed, via.hash)?;
        let block = Block::RelayResponse(response);
        let punch = Action::probe(
            env,
            initiator,
            request.address,
            request.version,
            &[
                Block::DateTime(clock.wall),
                Block::Address(request.address),
                block,
            ],
        )?;
        self.remember(clock.now, request.nonce, None);
        Ok(vec![
            Action::Grant {
                from: request.address,
                token,
            },
            punch,
            Action::send(via.hash, block),
        ])
    }

    /// Accept the first matching response, either the forwarded data block
    /// or the out-of-session hole punch. Keep its nonce in the replay set.
    pub(super) fn response(
        &mut self,
        clock: Clock,
        from: Option<RouterHash>,
        source: Option<SocketAddr>,
        response: RelayResponse,
    ) -> Result<Vec<Action>> {
        clock.fresh(response.timestamp)?;
        let nonce = response.nonce;
        let actions = match self.role(clock.now, nonce)? {
            Role::ForwardRelay { initiator, target } if from == Some(target.hash) => {
                if response.code.from_introducer() {
                    return Err(Error::Unexpected);
                }
                response.verify(&target.public, self.local)?;
                vec![Action::send(initiator, Block::RelayResponse(response))]
            }
            Role::Dial { introducer, target }
                if from.is_none_or(|hash| hash == introducer.hash) =>
            {
                let signer = if response.code.from_introducer() {
                    introducer
                } else {
                    target
                };
                response.verify(&signer.public, introducer.hash)?;
                if response.code != RelayCode::Accept {
                    Vec::new()
                } else {
                    let token = response.token.filter(|t| *t != 0).ok_or(Error::Packet)?;
                    let claimed = response.address.ok_or(Error::Address)?;
                    self.endpoint(claimed)?;
                    let to = source.unwrap_or(claimed);
                    if to.ip() != claimed.ip()
                        || target.endpoint.is_some_and(|addr| addr.ip() != to.ip())
                    {
                        return Err(Error::Address);
                    }
                    vec![Action::Connect {
                        target: target.hash,
                        to,
                        token,
                    }]
                }
            }
            _ => return Err(Error::Unexpected),
        };
        self.pending.remove(&nonce);
        Ok(actions)
    }
}
