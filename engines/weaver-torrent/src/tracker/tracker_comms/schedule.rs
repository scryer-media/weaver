// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//! Announce order and deadlines. Entry slots are stable between replacements.
//! Each group contributes at most one deadline to each global index. A group
//! is the trackers of a tier that stand for it together, or one tracker that
//! stands alone.

use super::{Entry, Instant, Stands, ToldPorts};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Context {
    pub seed: bool,
    pub port: ToldPorts,
}

// Two different prefixes of the group count. An announce walk stops at
// the first working tracker. The timer also stops at a waiting tracker.
#[derive(Clone, Copy, Default)]
struct Summary {
    ready: Option<Ready>,
    wake: Option<Instant>,
    working: bool,
    waiting: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Ready {
    Immediately,
    At(Instant),
}

fn earlier<T: Ord>(a: Option<T>, b: Option<T>) -> Option<T> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

impl Summary {
    fn entry(e: &Entry, cx: Context) -> Self {
        if e.tracker.not_used.is_some() || e.uncarried {
            return Self::default();
        }
        let waiting = e.waits();
        Self {
            ready: (!waiting).then(|| e.ready_at(cx.seed, cx.port)),
            wake: (!waiting).then(|| e.next_announce.max(e.min_announce)),
            working: e.is_working(),
            waiting,
        }
    }

    fn then(self, right: Self) -> Self {
        if self.working {
            return self;
        }
        Self {
            ready: earlier(self.ready, right.ready),
            wake: if self.waiting {
                self.wake
            } else {
                earlier(self.wake, right.wake)
            },
            working: right.working,
            waiting: self.waiting || right.waiting,
        }
    }
}

// A segment tree over the announce order. The root summarizes the entire
// group, so even a group in which every tracker fails needs only a logarithmic
// update per answer. A failure leaves a hole and appends at the tail. Compact
// after at least a group's worth of moves, keeping space linear in live entries.
struct Group {
    order: Vec<Option<usize>>,
    tree: Vec<Summary>,
}

impl Group {
    fn new(slots: Vec<usize>) -> Self {
        let capacity = if slots.len() == 1 {
            1
        } else {
            (slots.len() * 2).next_power_of_two()
        };
        Self {
            order: slots.into_iter().map(Some).collect(),
            tree: vec![Summary::default(); capacity * 2],
        }
    }

    fn base(&self) -> usize {
        self.tree.len() / 2
    }

    fn rebuild(&mut self, entries: &[Entry], cx: Context) {
        let base = self.base();
        self.tree[base..].fill(Summary::default());
        for (j, &slot) in self.order.iter().enumerate() {
            if let Some(i) = slot {
                self.tree[base + j] = Summary::entry(&entries[i], cx);
            }
        }
        for node in (1..base).rev() {
            self.merge(node);
        }
    }

    fn merge(&mut self, node: usize) {
        self.tree[node] = self.tree[node * 2].then(self.tree[node * 2 + 1]);
    }

    fn set(&mut self, j: usize, summary: Summary) {
        let mut node = self.base() + j;
        self.tree[node] = summary;
        while node > 1 {
            node /= 2;
            self.merge(node);
        }
    }

    fn due(&self, node: usize, now: Instant, picked: &mut Vec<usize>) {
        if self.tree[node].ready.is_none_or(|at| at > Ready::At(now)) {
            return;
        }
        if node >= self.base() {
            picked.extend(self.order[node - self.base()]);
            return;
        }
        self.due(node * 2, now, picked);
        if !self.tree[node * 2].working {
            self.due(node * 2 + 1, now, picked);
        }
    }
}

#[derive(Default)]
pub(super) struct Schedule {
    cx: Context,
    groups: Vec<Group>,
    // Stable entry slot -> dense group, position in that group's order.
    positions: Vec<(usize, usize)>,
    ready: BTreeSet<(Ready, usize)>,
    wake: BTreeSet<(Instant, usize)>,
}

impl Schedule {
    pub fn new(entries: &[Entry]) -> Self {
        let mut index = Self::default();
        let mut slots = 0..;
        for tier in entries.chunk_by(|a, b| a.tier == b.tier) {
            // Those that stand for the tier together come first, then each
            // that stands alone.
            let mut together = Vec::new();
            let mut alone = Vec::new();
            for (e, i) in tier.iter().zip(&mut slots) {
                match e.tracker.stands {
                    Stands::ForTier => together.push(i),
                    Stands::Alone => alone.push(vec![i]),
                }
            }
            let together = (!together.is_empty()).then_some(together);
            index
                .groups
                .extend(together.into_iter().chain(alone).map(Group::new));
        }
        index.positions = vec![(0, 0); entries.len()];
        for (g, group) in index.groups.iter().enumerate() {
            for (j, &i) in group.order.iter().flatten().enumerate() {
                index.positions[i] = (g, j);
            }
        }
        index.rebuild(entries, Context::default());
        index
    }

    fn insert(&mut self, g: usize) {
        let root = self.groups[g].tree[1];
        if let Some(at) = root.ready {
            self.ready.insert((at, g));
        }
        if let Some(at) = root.wake {
            self.wake.insert((at, g));
        }
    }

    pub fn rebuild(&mut self, entries: &[Entry], cx: Context) {
        self.cx = cx;
        self.ready.clear();
        self.wake.clear();
        for g in 0..self.groups.len() {
            self.groups[g].rebuild(entries, cx);
            self.insert(g);
        }
    }

    pub fn update(&mut self, entries: &[Entry], i: usize, demote: bool) {
        let (g, mut j) = self.positions[i];
        let group = &mut self.groups[g];
        let root = group.tree[1];
        if let Some(at) = root.ready {
            self.ready.remove(&(at, g));
        }
        if let Some(at) = root.wake {
            self.wake.remove(&(at, g));
        }
        if demote && j + 1 < group.order.len() {
            group.order[j] = None;
            group.set(j, Summary::default());
            if group.order.len() == group.base() {
                group.order.retain(Option::is_some);
                for (k, &slot) in group.order.iter().enumerate() {
                    self.positions[slot.unwrap()] = (g, k);
                }
                group.rebuild(entries, self.cx);
            }
            j = group.order.len();
            group.order.push(Some(i));
            self.positions[i] = (g, j);
        }
        group.set(j, Summary::entry(&entries[i], self.cx));
        self.insert(g);
    }

    pub fn order(&self) -> impl Iterator<Item = usize> + '_ {
        self.groups
            .iter()
            .flat_map(|group| group.order.iter().flatten().copied())
    }

    pub fn next(&self) -> Option<Instant> {
        self.wake.first().map(|&(at, _)| at)
    }

    pub fn due(&mut self, entries: &[Entry], cx: Context, now: Instant) -> Vec<usize> {
        if cx != self.cx {
            self.rebuild(entries, cx);
        }
        let mut groups: Vec<_> = self
            .ready
            .range(..=(Ready::At(now), usize::MAX))
            .map(|&(_, g)| g)
            .collect();
        groups.sort_unstable();
        let mut picked = Vec::new();
        for g in groups {
            self.groups[g].due(1, now, &mut picked);
        }
        picked
    }
}
