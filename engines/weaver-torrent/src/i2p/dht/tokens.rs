// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The tokens we hand out with get_peers replies, kept as both references
//! keep theirs: each 8 random bytes naming the node it went to, since the
//! announce that brings it back comes raw, its sender unknown but for the
//! token (i2psnark `_outgoingTokens`, KRPC.java:1294-1332,1339-1356; i2pd
//! `m_IncomingTokens`, TorrentsDHT.cpp:637-645,688-705).
//!
//! - A token lasts [`TOKEN_LIFETIME`] (i2psnark `MAX_TOKEN_AGE`,
//!   KRPC.java:149; i2pd `DHT_INCOMING_GET_PEERS_TOKEN_EXPIRATION_TIME`,
//!   TorrentsDHT.h:52).
//! - At most [`MAX_ISSUED`] are held, the oldest giving way (i2psnark
//!   `MAX_OUTBOUND_TOKENS`, KRPC.java:151).
//! - A token is taken back only from the node it went to: the announce's id
//!   must be that node's.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use tokio::time::Instant;

use crate::tracker::tracker_comms_udp::Random;

use super::draw::{self, Undrawn};
use super::id::{CompactNode, NodeId};
use super::table::{shrink_deque, shrink_map};

/// The length of a token we hand out (i2psnark `Token`, Token.java:19,25-28;
/// TorrentsDHT.cpp:641, i2pd's `uint64_t`). i2pd reads only the first 8
/// bytes of one it is given (TorrentsDHT.cpp:559-563).
pub(crate) const TOKEN_LEN: usize = 8;

pub(crate) const TOKEN_LIFETIME: Duration = Duration::from_secs(10 * 60);

pub(crate) const MAX_ISSUED: usize = 5000;

/// Draws of a fresh token before giving up on one not already out.
const DRAWS: usize = 4;

pub(crate) type Token = [u8; TOKEN_LEN];

struct Issued {
    node: CompactNode,
    at: Instant,
}

#[derive(Default)]
pub(crate) struct Tokens {
    issued: HashMap<Token, Issued>,
    /// Tokens oldest first.
    order: VecDeque<Token>,
}

impl Tokens {
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.issued.len()
    }

    /// A new token for `node`.
    pub(crate) fn issue(
        &mut self,
        node: CompactNode,
        now: Instant,
        random: &Random,
    ) -> Result<Token, Undrawn> {
        self.expire(now);
        if self.order.len() >= MAX_ISSUED
            && let Some(oldest) = self.order.pop_front()
        {
            self.issued.remove(&oldest);
        }
        for _ in 0..DRAWS {
            let mut token = [0; TOKEN_LEN];
            draw::fill(random, &mut token)?;
            if let Entry::Vacant(slot) = self.issued.entry(token) {
                slot.insert(Issued { node, at: now });
                self.order.push_back(token);
                return Ok(token);
            }
        }
        Err(Undrawn::Taken)
    }

    /// The node `token` went to, when it is ours, still live, and `from`
    /// is that node.
    pub(crate) fn redeem(&self, token: &[u8], from: &NodeId, now: Instant) -> Option<CompactNode> {
        let token = Token::try_from(token).ok()?;
        let issued = self.issued.get(&token)?;
        (issued.at + TOKEN_LIFETIME > now && issued.node.id == *from).then_some(issued.node)
    }

    /// Drops tokens past [`TOKEN_LIFETIME`].
    pub(crate) fn expire(&mut self, now: Instant) {
        while let Some(token) = self.order.front() {
            match self.issued.get(token) {
                Some(issued) if issued.at + TOKEN_LIFETIME > now => break,
                _ => {
                    if let Some(token) = self.order.pop_front() {
                        self.issued.remove(&token);
                    }
                }
            }
        }
        shrink_map(&mut self.issued);
        shrink_deque(&mut self.order);
    }

    /// The bytes held beyond the struct, counted as capacity times entry
    /// size.
    #[cfg(test)]
    pub(crate) fn held_bytes(&self) -> usize {
        use std::mem::size_of;
        self.issued.capacity() * size_of::<(Token, Issued)>()
            + self.order.capacity() * size_of::<Token>()
    }
}

#[cfg(test)]
mod tests;
