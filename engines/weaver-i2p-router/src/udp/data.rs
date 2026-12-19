// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One SSU2 session, after authentication. Packet numbers are directional.
//! Only the handshake may retransmit ciphertext: every retry here goes
//! through the same allocator as fresh data and control packets.

use std::time::{Duration, Instant};

use bytes::Bytes;
use weaver_i2p_proto::{
    i2np::{Header, Message},
    ssu2::packet::{self, Block},
};

use crate::budget::{Budget, Charge, Class};
use crate::relay::Priority;

mod ack;
mod assemble;
mod send;
#[cfg(test)]
mod tests;

use ack::Receiver;
use assemble::Assembler;
pub(crate) use assemble::Fragments;
use send::Sender;
pub(crate) use send::send_bytes;

// IPv6 minimum path MTU less the IP and UDP headers. The caller also
// enforces the family minimum and the peer's advertised MTU.
const MIN_UDP: usize = 1280 - 48;
const MAX_UDP: usize = packet::MAX_PACKET;
const OVERHEAD: usize = 16 + 16; // short header and tag
const MAX_MESSAGE: usize = 65535;
const MAX_LIFETIME_MS: u64 = 3 * 60_000;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid UDP payload limit")]
    Limit,
    #[error("SSU2 session packet numbers exhausted")]
    Exhausted,
    #[error("duplicate or old SSU2 packet")]
    Replay,
    #[error("invalid SSU2 block")]
    Block,
    #[error("invalid or expired I2NP message")]
    Message,
    #[error("SSU2 send queue full")]
    Full,
    #[error("SSU2 retransmissions exhausted")]
    Timeout,
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
}

type Result<T> = std::result::Result<T, Error>;

pub struct Output {
    pub(super) resent: bool,
    pub number: u32,
    pub immediate: bool,
    pub payload: Vec<u8>,
    _charge: Option<Charge>,
}

pub struct Inbound {
    /// A validated short-header I2NP message. The permit follows clones.
    pub bytes: Bytes,
}

/// What one authenticated packet delivered.
pub struct Input {
    pub batch: Vec<Inbound>,
    /// Set when an ACK in the packet left a message of ours with no
    /// retries: the owner removes the link for this reason.
    pub ended: Option<Error>,
}

impl Input {
    /// No message was delivered. Says nothing about `ended`.
    pub fn is_empty(&self) -> bool {
        self.batch.is_empty()
    }
}

impl IntoIterator for Input {
    type Item = Inbound;
    type IntoIter = std::vec::IntoIter<Inbound>;
    fn into_iter(self) -> Self::IntoIter {
        self.batch.into_iter()
    }
}

fn message(bytes: &[u8], wall_ms: u64) -> Result<Message<'_>> {
    let msg = Message::parse(Header::Short, bytes, MAX_MESSAGE).map_err(|_| Error::Message)?;
    if weaver_i2p_proto::i2np::expired(msg.expiration_ms, wall_ms)
        || msg.expiration_ms.saturating_sub(wall_ms) > MAX_LIFETIME_MS
    {
        return Err(Error::Message);
    }
    Ok(msg)
}

pub struct Data {
    budget: Budget,
    limit: usize,
    receive: Receiver,
    send: Sender,
    assembly: Assembler,
    hub_scratch: bool,
    _charge: Charge,
}

impl Data {
    pub fn new(
        budget: Budget,
        udp_limit: usize,
        first_send: u32,
        first_receive: u32,
    ) -> Result<Self> {
        if udp_limit < MIN_UDP {
            return Err(Error::Limit);
        }
        // Ring, queues and duplicate ID cache retain their high-water
        // capacity. Fragments and live packet entries are charged separately.
        let charge = budget.charge(Class::Links, 32 * 1024)?;
        Ok(Self {
            budget,
            limit: udp_limit.min(MAX_UDP),
            receive: Receiver::new(first_receive),
            send: Sender::new(first_send),
            assembly: Assembler::default(),
            hub_scratch: false,
            _charge: charge,
        })
    }

    /// A Hub seals one packet at a time into its precharged batch.
    /// Standalone callers can retain output, so each needs a permit.
    pub(crate) fn bind(&mut self, fragments: &Fragments) {
        self.assembly.shared(fragments);
        self.hub_scratch = true;
    }

    fn scratch(&self) -> Result<Option<Charge>> {
        if self.hub_scratch {
            return Ok(None);
        }
        Ok(Some(self.budget.charge(Class::Control, MAX_UDP + 128)?))
    }

    pub fn reduce_limit(&mut self, udp_limit: usize) -> Result<()> {
        if udp_limit < MIN_UDP {
            return Err(Error::Limit);
        }
        if udp_limit < self.limit {
            self.limit = udp_limit;
            self.send.reduce();
        }
        Ok(())
    }

    /// Returns the limit to one this link held before a reduction, once
    /// the path that needed the reduction is settled.
    pub(super) fn restore_limit(&mut self, udp_limit: usize) -> Result<()> {
        if udp_limit < MIN_UDP {
            return Err(Error::Limit);
        }
        self.limit = udp_limit.min(MAX_UDP);
        Ok(())
    }

    pub(super) fn probing(&mut self) -> Duration {
        self.send.reduce();
        self.send.rto()
    }

    pub(super) fn changed_ip(&mut self) {
        self.send.reset_rtt();
    }

    pub fn queue(&mut self, bytes: Bytes, now: Instant, wall_ms: u64) -> Result<()> {
        self.enqueue(&bytes, Priority::Own, now, wall_ms)
    }

    pub(super) fn enqueue(
        &mut self,
        bytes: &[u8],
        priority: Priority,
        now: Instant,
        wall_ms: u64,
    ) -> Result<()> {
        self.queue_frame(bytes, priority, now, wall_ms, None)
    }

    pub(crate) fn queue_frame(
        &mut self,
        bytes: &[u8],
        priority: Priority,
        now: Instant,
        wall_ms: u64,
        reserved: Option<&mut Charge>,
    ) -> Result<()> {
        self.send.queue(
            |class, size| {
                Ok(match reserved {
                    Some(frame) => self.budget.split(class, frame, size)?,
                    None => self.budget.charge(class, size)?,
                })
            },
            message(bytes, wall_ms)?,
            bytes,
            priority,
            now,
            wall_ms,
        )
    }

    /// Authenticate the whole packet first. The owner may handle other
    /// blocks only on success, including path changes and token updates.
    /// A packet that authenticates is used whole: its messages are in the
    /// result even when its ACK ends the link.
    pub fn input(
        &mut self,
        number: u32,
        immediate: bool,
        blocks: &[Block<'_>],
        now: Instant,
        wall_ms: u64,
    ) -> Result<Input> {
        if blocks.len() > packet::MAX_BLOCKS {
            return Err(Error::Block);
        }
        let mut size = 0;
        let mut eliciting = false;
        for block in blocks {
            size += block.wire_len();
            if size > packet::MAX_PAYLOAD || (number != 0 && size > MAX_UDP - OVERHEAD) {
                return Err(Error::Block);
            }
            if let Block::Ack {
                through,
                count,
                ranges,
            } = *block
            {
                self.send.validate_ack(through, count, ranges)?;
            }
            eliciting |= block.ack_eliciting();
        }
        self.receive
            .accept(number, immediate, eliciting, now, self.send.delay())?;
        self.assembly.expire(now);
        let mut out = Vec::new();
        let mut ended = None;
        for block in blocks {
            match *block {
                Block::Ack {
                    through,
                    count,
                    ranges,
                } => {
                    // The packet is already counted as received, so every
                    // block in it is used before an ACK outcome ends the link.
                    if let Err(reason) = self.send.acknowledge(through, count, ranges, now, wall_ms)
                    {
                        ended.get_or_insert(reason);
                    }
                }
                Block::First(_) | Block::Follow { .. } | Block::I2np(_) => {
                    // A malformed or evicted message cannot suppress another
                    // message or a valid ACK in the same datagram.
                    if let Some(msg) = self.assembly.accept(&self.budget, *block, now, wall_ms) {
                        out.push(msg);
                    }
                }
                _ => {}
            }
        }
        Ok(Input { batch: out, ended })
    }

    /// Repeat ACK 0 after an authenticated Session Confirmed retransmit.
    pub fn confirmed(&mut self, now: Instant) {
        self.receive.confirmed(now);
    }

    pub fn discarded(&self) -> u64 {
        self.assembly.discarded().saturating_add(self.send.dropped)
    }

    /// For owner-managed blocks such as path validation and peer tests.
    /// Their response timers and retransmission policy belong to the owner.
    pub fn control(&mut self, blocks: &[Block<'_>], now: Instant) -> Result<Output> {
        if blocks.len() > packet::MAX_BLOCKS
            || blocks.iter().map(Block::wire_len).sum::<usize>() > self.limit - OVERHEAD
        {
            return Err(Error::Limit);
        }
        let charge = self.scratch()?;
        let payload = packet::encode(blocks).map_err(|_| Error::Block)?;
        let immediate = blocks.iter().any(Block::ack_eliciting);
        let number = self.send.issue(now)?;
        Ok(Output {
            resent: false,
            number,
            immediate,
            payload,
            _charge: charge,
        })
    }

    /// The link's last packet: an ACK of what was received, then a
    /// Termination with `reason`. It elicits no ACK and is never resent.
    pub fn terminate(
        &mut self,
        reason: weaver_i2p_proto::termination::Termination,
        now: Instant,
    ) -> Result<Output> {
        let charge = self.scratch()?;
        let received = self.receive.received();
        let end = packet::encode(&[Block::Termination {
            received,
            reason,
            data: &[],
        }])
        .map_err(|_| Error::Block)?;
        let mut payload = Vec::with_capacity(self.limit - OVERHEAD);
        let room = (self.limit - OVERHEAD).saturating_sub(end.len());
        if received > 0 && room >= 8 {
            self.receive.append(&mut payload, room)?;
        }
        payload.extend_from_slice(&end);
        let number = self.send.issue(now)?;
        Ok(Output {
            resent: false,
            number,
            immediate: false,
            payload,
            _charge: charge,
        })
    }

    /// Drain until None after input, local sends and timer expiry.
    pub fn output(&mut self, now: Instant, wall_ms: u64) -> Result<Option<Output>> {
        self.output_with(now, wall_ms, |_, _| true)
    }

    pub(super) fn output_with(
        &mut self,
        now: Instant,
        wall_ms: u64,
        transit_credit: impl FnOnce(usize, Priority) -> bool,
    ) -> Result<Option<Output>> {
        self.assembly.expire(now);
        self.send.expire(now, wall_ms)?;
        let urgent = self.receive.due().is_some_and(|when| when <= now);
        // Do not defer a required ACK behind a full window of fragments.
        let piece = self
            .send
            .front()
            .filter(|(bytes, _)| !urgent || bytes.len() + 8 <= self.limit - OVERHEAD);
        if piece.is_none() && !urgent {
            return Ok(None);
        }
        // A full links pool still has to send ACKs and flush queued data.
        let charge = self.scratch()?;
        let mut payload = Vec::with_capacity(self.limit - OVERHEAD);
        if let Some((bytes, _)) = piece {
            payload.extend_from_slice(bytes);
        }
        let mut reliable = piece.map(|(_, priority)| priority);
        let data_len = payload.len();
        let room = self.limit - OVERHEAD - payload.len();
        if room >= 8 && self.receive.due().is_some() {
            self.receive.append(&mut payload, room)?;
        }
        if let Some(priority) = reliable
            && priority.relayed()
            && !transit_credit(payload.len() + OVERHEAD, priority)
        {
            // Shed the bounded transit backlog before assigning sequence
            // numbers. A piggybacked ACK must still reach the peer.
            self.send.shed_transit();
            payload.drain(..data_len);
            if payload.is_empty() {
                return Ok(None);
            }
            reliable = None;
        }
        let number = self.send.issue(now)?;
        let (immediate, resent) = if let Some(priority) = reliable {
            self.send
                .commit(number, now, payload.len() + OVERHEAD, priority)
        } else {
            (false, false)
        };
        Ok(Some(Output {
            resent,
            number,
            immediate,
            payload,
            _charge: charge,
        }))
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        [self.receive.due(), self.send.due(), self.assembly.due()]
            .into_iter()
            .flatten()
            .min()
    }
}
