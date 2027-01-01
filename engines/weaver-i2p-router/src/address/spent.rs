// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Reply tags whose request is over: enough to name a late reply to it,
//! with no key to open one. Each is kept until its own time, charged as
//! it is kept to the Directory class, so none takes room from a session,
//! and the one with the least time left goes first at the limit its caller
//! gives.

use crate::budget::{Budget, Class, Storage};
use std::collections::{BTreeSet, HashMap};

type Tag = [u8; 8];

pub(super) struct Spent<T> {
    until: HashMap<Tag, T>,
    order: BTreeSet<(T, Tag)>,
    charge: Storage,
}

impl<T> Default for Spent<T> {
    fn default() -> Self {
        Self {
            until: HashMap::new(),
            order: BTreeSet::new(),
            charge: Storage::default(),
        }
    }
}

impl<T: Copy + Ord> Spent<T> {
    /// What one tag holds: its table entry with the table's growth, and its
    /// place in the order with its share of the nodes.
    pub const ENTRY_BYTES: usize = 2 * (size_of::<(Tag, T)>() + 1) + size_of::<(T, Tag)>() + 24;

    pub fn holds(&self, tag: &Tag) -> bool {
        self.until.contains_key(tag)
    }

    /// Keeps `tag` until `until`, among at most `limit`. Without room in
    /// the budget it is not kept, and a late reply reads as unknown.
    pub fn keep(&mut self, budget: &Budget, limit: usize, tag: Tag, until: T) {
        if self.holds(&tag) {
            return;
        }
        while self.order.len() >= limit.max(1) {
            let Some((_, first)) = self.order.pop_first() else {
                break;
            };
            self.until.remove(&first);
        }
        let want = (self.order.len() + 1) * Self::ENTRY_BYTES;
        if self.charge.settle(budget, Class::Directory, want).is_ok() {
            self.until.insert(tag, until);
            self.order.insert((until, tag));
        }
    }

    pub fn deadline(&self) -> Option<T> {
        self.order.first().map(|&(until, _)| until)
    }

    pub fn expire(&mut self, budget: &Budget, now: T) {
        if self.deadline().is_none_or(|until| until > now) {
            return;
        }
        while let Some(&(until, tag)) = self.order.first()
            && until <= now
        {
            self.order.pop_first();
            self.until.remove(&tag);
        }
        if self.until.len() * 4 <= self.until.capacity() {
            self.until.shrink_to(self.until.len() * 2);
        }
        // Giving bytes back is never refused.
        let want = self.order.len() * Self::ENTRY_BYTES;
        let _ = self.charge.settle(budget, Class::Directory, want);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spent_tags_are_bounded_charged_and_go_at_their_own_time() {
        const LIMIT: usize = 3;
        const ENTRY: usize = Spent::<u32>::ENTRY_BYTES;
        let budget = Budget::new(64).unwrap();
        let mut spent = Spent::default();
        assert_eq!(spent.deadline(), None);
        for (n, until) in [(1, 30), (2, 10), (3, 20)] {
            spent.keep(&budget, LIMIT, [n; 8], until);
        }
        // Kept again, it holds its place and its time.
        spent.keep(&budget, LIMIT, [2; 8], 90);
        assert_eq!((spent.len(), spent.deadline()), (LIMIT, Some(10)));
        assert_eq!(budget.used(Class::Directory), LIMIT * ENTRY);
        // At the limit the one with the least time left goes.
        spent.keep(&budget, LIMIT, [4; 8], 40);
        assert!(!spent.holds(&[2; 8]) && spent.holds(&[3; 8]) && spent.holds(&[4; 8]));
        assert_eq!(budget.used(Class::Directory), LIMIT * ENTRY);
        spent.expire(&budget, 19);
        assert_eq!(spent.len(), LIMIT);
        spent.expire(&budget, 30);
        assert!(!spent.holds(&[1; 8]) && !spent.holds(&[3; 8]) && spent.holds(&[4; 8]));
        assert_eq!(budget.used(Class::Directory), ENTRY);
        // With no room in the budget a tag is not kept.
        let room = budget.limit(Class::Directory) - budget.used(Class::Directory);
        let full = budget.charge(Class::Directory, room).unwrap();
        spent.keep(&budget, LIMIT, [5; 8], 50);
        assert!(!spent.holds(&[5; 8]) && spent.holds(&[4; 8]));
        drop(full);
        spent.expire(&budget, 40);
        assert_eq!((spent.deadline(), spent.bytes()), (None, 0));
        assert_eq!(budget.used(Class::Directory), 0);
    }
}
