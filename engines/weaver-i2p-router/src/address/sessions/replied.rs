// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The handshakes of our openings that were answered, each until its
//! opening's own time. A far end sends every message as a further reply
//! until it reads one of ours on the session, and only the handshake opens
//! those. They are charged to the Directory class, as spent tags are, so
//! none takes room from a session. One that is not kept, at the limit or
//! for want of budget, leaves its tags to the spent ones, without keys.

use super::{SPENT_TAGS, Slot};
use crate::address::spent::Spent;
use crate::budget::{Budget, Class, Storage};
use std::collections::{BTreeMap, HashMap};
use weaver_i2p_proto::{
    lease::Key,
    ratchet::{Initiator, REPLY_TAGS},
};

type Tag = [u8; 8];
// When the opening's time ends, and its session's number.
type Place = (u32, u64);

/// The most handshakes an address keeps.
pub(super) const LIMIT: usize = SPENT_TAGS / REPLY_TAGS;
/// What one handshake holds beside itself: its tags' table entries with
/// the table's growth, and its place in the order with its share of the
/// nodes.
pub(super) const ENTRY_BYTES: usize =
    REPLY_TAGS * 2 * (size_of::<(Tag, Place)>() + 1) + 2 * size_of::<(Place, Handshake)>() + 24;

pub(super) struct Handshake {
    /// The session its first reply set up, which may have ended.
    pub slot: Slot,
    pub remote: Key,
    pub init: Box<Initiator>,
}

impl Handshake {
    fn bytes(&self) -> usize {
        self.init.held_bytes() + ENTRY_BYTES
    }
}

#[derive(Default)]
pub(super) struct Replied {
    tags: HashMap<Tag, Place>,
    order: BTreeMap<Place, Handshake>,
    held: usize,
    charge: Storage,
}

impl Replied {
    /// Keeps `handshake` until `until`. At the limit the one with the least
    /// time left goes to `spent`; without room in the budget this one does.
    pub fn keep(
        &mut self,
        budget: &Budget,
        spent: &mut Spent<u32>,
        handshake: Handshake,
        until: u32,
    ) {
        while self.order.len() >= LIMIT {
            let Some((ends, first)) = self.pop_first() else {
                break;
            };
            spend(budget, spent, &first, ends);
        }
        let held = self.held + handshake.bytes();
        if self.charge.settle(budget, Class::Directory, held).is_err() {
            // Giving bytes back is never refused.
            let _ = self.charge.settle(budget, Class::Directory, self.held);
            return spend(budget, spent, &handshake, until);
        }
        self.held = held;
        let place = (until, handshake.slot.1);
        for tag in handshake.init.tags() {
            self.tags.insert(tag, place);
        }
        self.order.insert(place, handshake);
    }

    /// The handshake that `tag`, not yet used, replies to, and when its
    /// time ends.
    pub fn find(&mut self, tag: &Tag) -> Option<(u32, &mut Handshake)> {
        let place = self.tags.get(tag)?;
        let handshake = self.order.get_mut(place)?;
        Some((place.0, handshake))
    }

    /// `tag` was used.
    pub fn used(&mut self, tag: &Tag) {
        self.tags.remove(tag);
    }

    pub fn deadline(&self) -> Option<u32> {
        self.order.first_key_value().map(|(&(until, _), _)| until)
    }

    pub fn expire(&mut self, budget: &Budget, now: u32) {
        if self.deadline().is_none_or(|until| until > now) {
            return;
        }
        while self.deadline().is_some_and(|until| until <= now) {
            self.pop_first();
        }
        if self.tags.len() * 4 <= self.tags.capacity() {
            self.tags.shrink_to(self.tags.len() * 2);
        }
        // Giving bytes back is never refused.
        let _ = self.charge.settle(budget, Class::Directory, self.held);
    }

    fn pop_first(&mut self) -> Option<(u32, Handshake)> {
        let ((until, _), first) = self.order.pop_first()?;
        for tag in first.init.tags() {
            self.tags.remove(&tag);
        }
        self.held -= first.bytes();
        Some((until, first))
    }

    #[cfg(test)]
    pub fn bytes(&self) -> usize {
        self.charge.bytes()
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.order.len()
    }
}

fn spend(budget: &Budget, spent: &mut Spent<u32>, handshake: &Handshake, until: u32) {
    for tag in handshake.init.tags() {
        spent.keep(budget, SPENT_TAGS, tag, until);
    }
}
