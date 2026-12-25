// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Actions from a single controller turn run in order on the owning hub.
//! The caller drives the ordinary hub flush after dispatch.

use super::{Action, Status, random};
use crate::{
    Env, Generation, RouterHash,
    directory::Directory,
    tcp,
    udp::{BATCH, Error, Hub, Result},
};
use bytes::Bytes;
use weaver_i2p_proto::{
    i2np::{Header, Message, MessageType},
    ssu2::packet::{self, Block},
};

fn raw(data: &[u8]) -> Block<'_> {
    Block::RouterInfo {
        flags: 0,
        fragment: 1,
        data,
    }
}

impl Action {
    pub(crate) const MAX_BATCH: usize = BATCH;

    // RelayIntro and PeerTest only forward the authenticated sender's
    // record. Prepare at most one copy per controller turn, on its worker.
    pub(crate) fn prepare_record(actions: &[Self], wire: Bytes) -> Option<(Bytes, Vec<u8>)> {
        if actions.len() > BATCH
            || !actions.iter().any(|action| {
                matches!(action, Self::Control { record: Some(_), block, .. }
                if raw(&wire).wire_len() + block.wire_len() > 1200)
            })
        {
            return None;
        }
        let gzip = packet::gzip_record(&wire).ok()?;
        Some((wire, gzip))
    }
}

impl Hub {
    /// Discard a retired controller's work even if another generation has
    /// established a session with the same router.
    pub async fn dispatch(
        &mut self,
        env: &mut impl Env,
        generation: Generation,
        directory: &Directory,
        actions: Vec<Action>,
    ) -> Result<Option<Status>> {
        self.check_dispatch(generation, actions.len())?;
        let mut status = None;
        for action in actions {
            let gzip = if let Action::Control {
                to,
                block,
                record: Some(hash),
            } = &action
            {
                let id = self.id(*to).ok_or(Error::Handshake)?;
                let room = self.link(id)?.limit().bytes() - 32;
                let wire = directory.get(hash).ok_or(Error::Address)?.wire().clone();
                if raw(&wire).wire_len() + block.wire_len() > room {
                    Some(
                        self.worker(move || {
                            let gzip = packet::gzip_record(&wire).map_err(|_| Error::Packet)?;
                            Ok((wire, gzip))
                        })
                        .await?,
                    )
                } else {
                    None
                }
            } else {
                None
            };
            status = self
                .dispatch_prepared(
                    env,
                    generation,
                    directory,
                    std::iter::once(action),
                    gzip.as_ref(),
                )?
                .or(status);
        }
        Ok(status)
    }

    fn check_dispatch(&self, generation: Generation, count: usize) -> Result<()> {
        if generation != self.generation() {
            return Err(Error::Route(crate::RouteFault::Down));
        }
        if count > BATCH {
            return Err(Error::Full);
        }
        self.check_route()
    }

    /// The driver already owns a completed controller job. Never wait for
    /// another worker while draining its ordered actions.
    pub(crate) fn dispatch_prepared(
        &mut self,
        env: &mut impl Env,
        generation: Generation,
        directory: &Directory,
        actions: impl ExactSizeIterator<Item = Action>,
        gzip: Option<&(Bytes, Vec<u8>)>,
    ) -> Result<Option<Status>> {
        self.check_dispatch(generation, actions.len())?;
        let mut status = None;
        for action in actions {
            self.check_route()?;
            match action {
                Action::Control { to, block, record } => {
                    let id = self.id(to).ok_or(Error::Handshake)?;
                    if let Some(hash) = record {
                        let expected = match block {
                            Block::RelayIntro { initiator, .. } => Some(initiator),
                            Block::PeerTest(test) => test.router,
                            _ => None,
                        };
                        if expected != Some(hash) {
                            return Err(Error::Packet);
                        }
                        let peer = directory.get(&hash).ok_or(Error::Address)?;
                        self.forward_record(env, id, peer, block, gzip)?;
                    } else {
                        self.control(env, id, &[block])?;
                    }
                }
                Action::Grant { from, token } => self.grant(env, from, token)?,
                Action::Probe { to, packet } => self.probe(to, packet.into())?,
                Action::Connect { target, to, token } => {
                    let peer = directory.get(&target).ok_or(Error::Address)?;
                    self.start_connect(env, peer, Some((to, token)))?;
                }
                Action::Status(state) => status = Some(state),
            }
        }
        self.check_route()?;
        Ok(status)
    }

    fn forward_record(
        &mut self,
        env: &mut impl Env,
        id: u64,
        peer: &crate::directory::Verified,
        block: Block<'_>,
        gzip: Option<&(Bytes, Vec<u8>)>,
    ) -> Result<()> {
        // The negotiated limit includes the short header and Poly1305 tag.
        let room = self.link(id)?.limit().bytes() - 32;
        let raw = raw(peer.wire());
        if raw.wire_len() + block.wire_len() <= room {
            return self.control(env, id, &[raw, block]);
        }
        // A newer signed record may have arrived while this job ran.
        let (_, gzip) = gzip
            .filter(|(wire, _)| wire == peer.wire())
            .ok_or(Error::Packet)?;
        let compressed = Block::RouterInfo {
            flags: 2,
            fragment: 1,
            data: gzip,
        };
        let record = if compressed.wire_len() < raw.wire_len() {
            compressed
        } else {
            raw
        };
        if record.wire_len() <= room {
            return finish(record, block, room, |blocks| self.control(env, id, blocks));
        }
        let message = store(env, peer.hash(), gzip)?;
        send_store(&message, block, room, |blocks| {
            self.control(env, id, blocks)
        })
    }
}

fn finish(
    last: Block<'_>,
    control: Block<'_>,
    room: usize,
    mut send: impl FnMut(&[Block<'_>]) -> Result<()>,
) -> Result<()> {
    if last.wire_len() > room || control.wire_len() > room {
        return Err(Error::Full);
    }
    if last.wire_len() + control.wire_len() <= room {
        send(&[last, control])
    } else {
        send(&[last])?;
        send(&[control])
    }
}

// A RouterInfo TLV cannot be split interoperably. Use ordinary I2NP
// fragmentation of a direct DatabaseStore with no reply token instead.
fn store(env: &mut impl Env, hash: RouterHash, gzip: &[u8]) -> Result<Vec<u8>> {
    if gzip.is_empty() || gzip.len() > packet::MAX_PAYLOAD - Header::Short.size() - 39 {
        return Err(Error::Full);
    }
    let mut payload = Vec::with_capacity(39 + gzip.len());
    payload.extend_from_slice(hash.as_bytes());
    payload.extend_from_slice(&[0; 5]);
    payload.extend_from_slice(&(gzip.len() as u16).to_be_bytes());
    payload.extend_from_slice(gzip);
    Message {
        kind: MessageType::DatabaseStore,
        id: u32::from_be_bytes(random(env)),
        expiration_ms: tcp::wall(env)
            .map_err(|_| Error::Expired)?
            .saturating_add(30_000),
        payload: &payload,
    }
    .encode(Header::Short, packet::MAX_PAYLOAD)
    .map_err(|_| Error::Packet)
}

fn send_store(
    message: &[u8],
    control: Block<'_>,
    room: usize,
    mut send: impl FnMut(&[Block<'_>]) -> Result<()>,
) -> Result<()> {
    if room < 1200
        || message.len() <= room
        || message.len() > packet::MAX_PAYLOAD
        || control.wire_len() > room
    {
        return Err(Error::Full);
    }
    let id = u32::from_be_bytes(message[1..5].try_into().unwrap());
    let (first, rest) = message.split_at(room - 3);
    send(&[Block::First(first)])?;
    let pieces = rest.chunks(room - 8);
    let count = pieces.len();
    for (index, data) in pieces.enumerate() {
        let last = index + 1 == count;
        let part = Block::Follow {
            id,
            number: (index + 1) as u8,
            last,
            data,
        };
        if last {
            return finish(part, control, room, send);
        }
        send(&[part])?;
    }
    Err(Error::Packet)
}

#[cfg(test)]
mod tests;
