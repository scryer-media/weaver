// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Authenticated link input, nested tunnel messages and worker completions.
use super::*;
use crate::driver::metrics::Discard;

/// Why tunnel data at one of this router's inbound endpoints was refused.
fn endpoint_discard(error: &tunnels::Error) -> Discard {
    match error {
        tunnels::Error::Expired => Discard::EndedTunnel,
        tunnels::Error::Stale => Discard::Expired,
        tunnels::Error::Replay => Discard::Replayed,
        tunnels::Error::Scope => Discard::NotForUs,
        tunnels::Error::Full | tunnels::Error::Budget(_) => Discard::Busy,
        tunnels::Error::Random | tunnels::Error::Clock => Discard::Stopped,
        tunnels::Error::Unknown => Discard::UnknownTunnel,
        tunnels::Error::Path
        | tunnels::Error::Delivery
        | tunnels::Error::Fragment
        | tunnels::Error::TooLong
        | tunnels::Error::Message
        | tunnels::Error::Build(_)
        | tunnels::Error::Codec(_)
        | tunnels::Error::Link(_)
        | tunnels::Error::Datagram(_) => Discard::Malformed,
    }
}

impl StateLoop {
    fn build(
        &mut self,
        a: &mut Active<'_>,
        env: &impl Env,
        port: &Port,
        msg: &Message<'_>,
        nested: bool,
    ) {
        let bytes = msg.payload.len() + Header::Short.size();
        let encrypted = msg.kind == MessageType::Garlic;
        if self.links.builds < 16
            && let Ok(job) = a.relay.prepare(env, &mut a.tunnels, port, msg, nested)
        {
            self.links.builds += 1;
            let tcp = a.tcp.clone();
            self.links.jobs.push(Box::pin(async move {
                let checked = job.await.ok();
                let metrics = &tcp.shared.metrics;
                if checked.is_some() {
                    // Nested builds were counted with their outer tunnel packet.
                    if !nested {
                        metrics.transit.received(bytes);
                    }
                } else if encrypted {
                    metrics.unclassified.discarded(Discard::Build, bytes);
                } else {
                    metrics.transit.discarded(bytes);
                }
                Event::Build(checked)
            }));
        } else {
            let metrics = &a.tcp.shared.metrics;
            if encrypted {
                metrics.unclassified.discarded(Discard::Build, bytes);
            } else {
                metrics.transit.discarded(bytes);
            }
            a.tcp.shared.metrics.discard(msg.payload.len());
        }
    }

    fn forward(&mut self, a: &mut Active<'_>, env: &mut impl Env, port: &Port, msg: &Message<'_>) {
        if let Ok(builds) = a.relay.forward_data(env, port, msg) {
            for wire in builds {
                if let Ok(nested) = Message::parse(Header::Short, &wire, 4352) {
                    self.build(a, env, port, &nested, true);
                }
            }
        }
    }

    pub(super) fn receive(
        &mut self,
        a: &mut Active<'_>,
        env: &mut impl Env,
        port: &Port,
        wire: &[u8],
        mut backlog: Option<&mut address::transport::Backlog>,
    ) -> Result<()> {
        let metrics = &a.tcp.shared.metrics;
        let bytes = wire.len();
        let Ok(msg) = Message::parse(Header::Short, wire, 65535) else {
            metrics.unclassified.discarded(Discard::Malformed, bytes);
            return Ok(());
        };
        let ms = tcp::wall(env)?;
        if weaver_i2p_proto::i2np::expired(msg.expiration_ms, ms) {
            match msg.kind {
                MessageType::DatabaseLookup
                | MessageType::DatabaseStore
                | MessageType::DatabaseSearchReply => metrics.direct_directory.discarded(bytes),
                MessageType::VariableTunnelBuild
                | MessageType::TunnelBuild
                | MessageType::ShortTunnelBuild => a.tunnels.upkeep.discarded(bytes),
                MessageType::DeliveryStatus
                | MessageType::Garlic
                | MessageType::TunnelData
                | MessageType::TunnelGateway
                | MessageType::Data
                | MessageType::TunnelBuildReply
                | MessageType::VariableTunnelBuildReply
                | MessageType::OutboundTunnelBuildReply => {
                    metrics.unclassified.discarded(Discard::Expired, bytes)
                }
            }
            return Ok(());
        }
        match msg.kind {
            // Plan 190 §4.7. Directory contents, even a negative answer,
            // must never be observable through a peer's lookup.
            MessageType::DatabaseLookup => metrics.direct_directory.discarded(bytes),
            MessageType::DatabaseStore | MessageType::DatabaseSearchReply => {
                metrics.direct_directory.received(bytes);
                let Some(key) = msg.payload.first_chunk::<32>() else {
                    metrics.direct_directory.discarded(bytes);
                    return Ok(());
                };
                let target = RouterHash::new(*key);
                let peer = lookup::Peer {
                    hash: port.peer(),
                    generation: a.generation,
                };
                if let Some((request, _, _)) = self.lookups.get_mut(&target)
                    && let Ok(reply) = request.reply(peer, a.hash(), wire, ms)
                {
                    let workers = a.owner.workers.clone();
                    self.links.jobs.push(Box::pin(async move {
                        Event::Lookup(target, bytes, reply.verify(&workers).await.ok())
                    }));
                } else {
                    metrics.direct_directory.discarded(bytes);
                }
            }
            MessageType::Garlic => self.build(a, env, port, &msg, false),
            MessageType::VariableTunnelBuild | MessageType::TunnelBuild => {
                self.build(a, env, port, &msg, false);
            }
            MessageType::ShortTunnelBuild => {
                if matches!(
                    a.tunnels
                        .finish_observed(env, port, None, &msg, |owner, id, peer| {
                            self.owners.changed(owner);
                            if let Some(replies) = peer
                                && let Some(paths) = self.owners.get_mut(&owner)
                            {
                                paths.refused(id, replies);
                            }
                        }),
                    Err(tunnels::Error::Unknown)
                ) {
                    self.build(a, env, port, &msg, false);
                }
            }
            MessageType::TunnelData => {
                let Ok(mut body) = <[u8; 1028]>::try_from(msg.payload) else {
                    metrics.unclassified.discarded(Discard::Malformed, bytes);
                    return Ok(());
                };
                // An unkeyed filter means the source failed: stop.
                let Ok(replay) = a.endpoints.keyed(env) else {
                    return Err(Error::Random);
                };
                let received = a.tunnels.receive_with(
                    env,
                    replay,
                    port,
                    &mut body,
                    |pool, owner, id, item, raw| {
                        if let Some(paths) = self.owners.get_mut(&owner)
                            && paths.received(id, &item, env.now())
                        {
                            env.emit(&crate::events::Event::Tunnel(
                                crate::events::Tunnel::TestPassed,
                            ));
                            pool.maintenance
                                .received(Header::Standard.size() + item.payload.len());
                            return;
                        }
                        if matches!(
                            pool.finish_observed(
                                env,
                                port,
                                Some(id),
                                &item,
                                |owner, build, peer| {
                                    self.owners.changed(owner);
                                    if let Some(replies) = peer
                                        && let Some(paths) = self.owners.get_mut(&owner)
                                    {
                                        paths.refused(build, replies);
                                    }
                                }
                            ),
                            Err(tunnels::Error::Unknown)
                        ) && let Some(addr) =
                            self.owners.get_mut(&owner).and_then(|s| s.address.as_mut())
                        {
                            let size = item.payload.len() + Header::Standard.size();
                            let directory = matches!(
                                item.kind,
                                MessageType::DatabaseSearchReply
                                    | MessageType::DatabaseStore
                                    | MessageType::DeliveryStatus
                            );
                            if let Err(dropped) = addr.receive_packet(
                                env,
                                owner,
                                id,
                                item,
                                Some(raw),
                                backlog.as_deref_mut(),
                            ) {
                                if directory {
                                    a.counts.directory.discarded(size);
                                } else {
                                    metrics.unclassified.discarded(dropped.reason, size);
                                }
                                // A full address, by any of its tables.
                                if matches!(
                                    dropped.error,
                                    address::Error::Busy
                                        | address::Error::Sessions
                                        | address::Error::Records
                                ) {
                                    metrics.discard(size);
                                }
                            }
                        }
                    },
                );
                if matches!(received, Err(tunnels::Error::Unknown)) {
                    self.forward(a, env, port, &msg);
                } else if let Err(error) = received {
                    metrics
                        .unclassified
                        .discarded(endpoint_discard(&error), bytes);
                }
            }
            MessageType::TunnelGateway => {
                self.forward(a, env, port, &msg);
            }
            MessageType::DeliveryStatus => {
                if !matches!(a.relay.acknowledge(env, port, &msg), Ok(true)) {
                    metrics.unclassified.discarded(Discard::Reply, bytes);
                }
            }
            // Replies arrive through tunnels, data only inside garlic.
            MessageType::Data
            | MessageType::TunnelBuildReply
            | MessageType::VariableTunnelBuildReply
            | MessageType::OutboundTunnelBuildReply => {
                metrics.unclassified.discarded(Discard::Unexpected, bytes)
            }
        }
        Ok(())
    }

    pub(super) async fn event<E: Env + Clone + Sync>(
        &mut self,
        a: &mut Active<'_>,
        env: &mut E,
        event: Event,
    ) -> Result<()> {
        let ms = tcp::wall(env)?;
        match event {
            Event::Open(target, result) => {
                if target.is_none() {
                    self.links.inbound -= 1
                }
                match *result {
                    Ok(link) => {
                        if let Some(peer) = target {
                            a.directory
                                .link_worked(&peer, crate::directory::Transport::Ntcp2);
                            self.links
                                .dial_worked(&peer, crate::directory::Transport::Ntcp2, env);
                        }
                        self.connected(link.peer(), env);
                        let _ = self.links.install(a, link, env.clone());
                    }
                    Err(err) => {
                        if let Some(peer) = target {
                            if matches!(
                                err,
                                tcp::Error::Busy | tcp::Error::Budget(_) | tcp::Error::Worker
                            ) {
                                self.links.connecting.remove(&peer);
                            } else if self.links.dial_failed(
                                peer,
                                crate::directory::Transport::Ntcp2,
                                crate::events::LinkError::of_tcp(&err),
                                env,
                            ) {
                                // A dial is not a tunnel. Only build results
                                // shape hop history.
                                self.links.failed(&a.owner.budget, peer, env.now());
                            }
                        }
                    }
                }
            }
            Event::Closed(hash, reason) => {
                env.emit(&crate::events::Event::Link(crate::events::Link::Ended {
                    transport: crate::directory::Transport::Ntcp2,
                    reason,
                }));
                self.links.closed(hash, None);
            }
            Event::Read(peer, mut socket, input) => {
                if let Some(port) = self.links.ports.get(&peer).cloned() {
                    if let Some((frame, _credit)) = input {
                        for block in frame.blocks() {
                            self.turn.spend(env, 1).await;
                            check(&a.caps, a.generation)?;
                            match block {
                                Block::I2np(wire) => {
                                    self.receive(a, env, &port, wire, Some(&mut socket.backlog))?
                                }
                                Block::RouterInfo { record, .. } => {
                                    self.links.verify(a, peer, record, ms)
                                }
                                _ => continue,
                            }
                            socket.last = env.now();
                        }
                    }
                    self.links.resume(socket, env.clone());
                }
            }
            Event::Build(checked) => {
                self.links.builds -= 1;
                if let Some(checked) = checked {
                    let _ = a.relay.finish(env, &mut a.tunnels, *checked);
                }
            }
            Event::Verified(bytes, ri) => {
                use crate::events::{Admission, NetDb, RecordSource, Refusal};
                self.links.checks -= 1;
                let result = match ri.map(|(record, _charge)| a.directory.direct(record)) {
                    Some(Ok(true)) => Admission::Added,
                    Some(Ok(false)) => Admission::Unchanged,
                    Some(Err(error)) => Admission::Refused(Refusal::of(&error)),
                    None => Admission::Refused(Refusal::Record),
                };
                if let Admission::Refused(_) = result {
                    a.tcp.shared.metrics.direct_directory.discarded(bytes);
                }
                env.emit(&crate::events::Event::NetDb(NetDb::Record {
                    source: RecordSource::Direct,
                    result,
                }));
            }
            Event::Lookup(target, bytes, result) => {
                use crate::events::{Lookup, Refusal};
                let Some((request, expires, kind)) = self.lookups.remove(&target) else {
                    a.tcp.shared.metrics.direct_directory.discarded(bytes);
                    return Ok(());
                };
                let outcome = result.ok_or(Refusal::Record).and_then(|reply| {
                    a.directory
                        .finish_lookup(reply, a.generation, ms)
                        .map_err(|error| Refusal::of(&error))
                });
                if outcome.is_ok() {
                    self.answered();
                } else {
                    self.missed(env.now(), 1);
                }
                let ended = match outcome {
                    Ok(lookup::Outcome::Referrals(peers)) => {
                        for hash in peers {
                            if hash != a.hash() && !a.directory.contains(&hash) {
                                self.want(hash)
                            }
                        }
                        Lookup::Referred
                    }
                    Ok(lookup::Outcome::Stored { changed }) => {
                        use crate::events::{Admission, NetDb, RecordSource};
                        env.emit(&crate::events::Event::NetDb(NetDb::Record {
                            source: RecordSource::Lookup,
                            result: if changed {
                                Admission::Added
                            } else {
                                Admission::Unchanged
                            },
                        }));
                        Lookup::Found
                    }
                    Err(refusal) => {
                        a.tcp.shared.metrics.direct_directory.discarded(bytes);
                        let _ = a.directory.cancel_lookup(&request);
                        Lookup::Refused(refusal)
                    }
                };
                env.emit(&super::discovery::lookup_ended(
                    kind,
                    expires,
                    env.now(),
                    ended,
                ));
            }
            Event::Seed(result) => {
                self.seeding = false;
                // A pass's outcome is reported on the next turn, not at the
                // next report period; passes are minutes apart.
                self.report = self.report.min(env.now());
                if a.import_seed(env, result).is_err() {
                    check(&a.caps, a.generation)?;
                    if a.retry.at.is_none() {
                        a.retry.failed(env.now())
                    }
                } else if self.directory_stalled(env.now()) {
                    // A valid import may contain only the same offline
                    // peers; a longer back-off is kept.
                    let stalled = env.now() + Duration::from_secs(300);
                    a.retry.at = a.retry.at.max(Some(stalled));
                }
            }
        }
        Ok(())
    }
}
