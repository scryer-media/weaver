// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Values by where each starts, in order. Most of what is kept this way is
// one value and never more: one run of a member's bytes, one stretch of a
// header. That one is held in place, and a map is made only once a second
// stands beside it. The map then stays, so a value that comes and goes at
// every arrival makes it no more than once.

use std::collections::BTreeMap;
use std::ops::{Bound, RangeBounds};

#[derive(Clone, Debug)]
pub struct Spans<V>(Held<V>);

impl<V> Default for Spans<V> {
    fn default() -> Self {
        Self(Held::None)
    }
}

#[derive(Clone, Debug, Default)]
enum Held<V> {
    #[default]
    None,
    One(u64, V),
    Many(BTreeMap<u64, V>),
}

// One of two iterators, as the two forms give them.
enum Either<A, B> {
    One(A),
    Many(B),
}

impl<T, A: Iterator<Item = T>, B: Iterator<Item = T>> Iterator for Either<A, B> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        match self {
            Either::One(one) => one.next(),
            Either::Many(many) => many.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Either::One(one) => one.size_hint(),
            Either::Many(many) => many.size_hint(),
        }
    }
}

impl<T, A, B> DoubleEndedIterator for Either<A, B>
where
    A: DoubleEndedIterator<Item = T>,
    B: DoubleEndedIterator<Item = T>,
{
    fn next_back(&mut self) -> Option<T> {
        match self {
            Either::One(one) => one.next_back(),
            Either::Many(many) => many.next_back(),
        }
    }
}

impl<V> Spans<V> {
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (u64, &V)> {
        match &self.0 {
            Held::None => Either::One(None.into_iter()),
            Held::One(at, value) => Either::One(Some((*at, value)).into_iter()),
            Held::Many(map) => Either::Many(map.iter().map(|(at, value)| (*at, value))),
        }
    }

    pub fn values(&self) -> impl DoubleEndedIterator<Item = &V> {
        self.iter().map(|(_, value)| value)
    }

    // Those that start in `range`, in order. A range that ends before it
    // starts holds none.
    pub fn range(
        &self,
        range: impl RangeBounds<u64>,
    ) -> impl DoubleEndedIterator<Item = (u64, &V)> {
        match &self.0 {
            Held::One(at, value) if range.contains(at) => {
                Either::One(Some((*at, value)).into_iter())
            }
            Held::Many(map) if !crossed(&range) => {
                Either::Many(map.range(range).map(|(at, value)| (*at, value)))
            }
            _ => Either::One(None.into_iter()),
        }
    }

    // The last that starts at or before `at`.
    pub fn last_to(&self, at: u64) -> Option<(u64, &V)> {
        self.range(..=at).next_back()
    }

    pub fn last_to_mut(&mut self, at: u64) -> Option<(u64, &mut V)> {
        match &mut self.0 {
            Held::One(start, value) if *start <= at => Some((*start, value)),
            Held::Many(map) => map
                .range_mut(..=at)
                .next_back()
                .map(|(start, value)| (*start, value)),
            _ => None,
        }
    }

    pub fn get(&self, at: u64) -> Option<&V> {
        match &self.0 {
            Held::One(start, value) if *start == at => Some(value),
            Held::Many(map) => map.get(&at),
            _ => None,
        }
    }

    // Put a value where it starts, over one that starts there.
    pub fn insert(&mut self, at: u64, value: V) {
        self.0 = match std::mem::take(&mut self.0) {
            Held::One(start, first) if start != at => {
                Held::Many(BTreeMap::from([(start, first), (at, value)]))
            }
            Held::None | Held::One(..) => Held::One(at, value),
            Held::Many(mut map) => {
                map.insert(at, value);
                Held::Many(map)
            }
        };
    }

    pub fn remove(&mut self, at: u64) -> Option<V> {
        if let Held::Many(map) = &mut self.0 {
            return map.remove(&at);
        }
        match std::mem::take(&mut self.0) {
            Held::One(start, value) if start == at => Some(value),
            other => {
                self.0 = other;
                None
            }
        }
    }

    pub fn clear(&mut self) {
        match &mut self.0 {
            Held::Many(map) => map.clear(),
            held => *held = Held::None,
        }
    }

    // How many stand in the map, and so take room beside these.
    pub fn apart(&self) -> usize {
        match &self.0 {
            Held::Many(map) => map.len(),
            Held::None | Held::One(..) => 0,
        }
    }

    // Whether these stand in a map, which one alone never needs.
    #[cfg(any(test, feature = "test-support"))]
    pub fn mapped(&self) -> bool {
        matches!(self.0, Held::Many(_))
    }
}

// Whether a range ends before it starts, which a map refuses to be asked.
fn crossed(range: &impl RangeBounds<u64>) -> bool {
    match (range.start_bound(), range.end_bound()) {
        (Bound::Excluded(start), Bound::Excluded(end)) => start >= end,
        (
            Bound::Included(start) | Bound::Excluded(start),
            Bound::Included(end) | Bound::Excluded(end),
        ) => start > end,
        _ => false,
    }
}

impl<V> IntoIterator for Spans<V> {
    type Item = (u64, V);
    type IntoIter = std::iter::Chain<
        std::option::IntoIter<(u64, V)>,
        std::collections::btree_map::IntoIter<u64, V>,
    >;

    fn into_iter(self) -> Self::IntoIter {
        let (one, many) = match self.0 {
            Held::None => (None, BTreeMap::new()),
            Held::One(at, value) => (Some((at, value)), BTreeMap::new()),
            Held::Many(map) => (None, map),
        };
        one.into_iter().chain(many)
    }
}

// What is held, and not the form it is held in.
impl<V: PartialEq> PartialEq for Spans<V> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

impl<V: Eq> Eq for Spans<V> {}

#[cfg(test)]
mod tests {
    use super::*;

    // Any order of puts, removals and clears answers as a map does.
    #[test]
    fn spans_answer_as_a_map_does() {
        let mut seed = 0x2545_f491_u64;
        let mut next = move |bound: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % bound
        };
        let (mut in_place, mut mapped) = (0, 0);
        for _ in 0..400 {
            let mut spans = Spans::default();
            let mut map = BTreeMap::new();
            for _ in 0..12 {
                let at = next(6);
                match next(8) {
                    0..4 => {
                        let value = next(100);
                        spans.insert(at, value);
                        map.insert(at, value);
                    }
                    4..7 => assert_eq!(spans.remove(at), map.remove(&at)),
                    _ => {
                        spans.clear();
                        map.clear();
                    }
                }
                in_place += usize::from(!spans.mapped() && !map.is_empty());
                mapped += usize::from(spans.mapped());
                assert!(spans.mapped() || map.len() < 2);
                let all: Vec<_> = map.iter().map(|(at, value)| (*at, value)).collect();
                assert_eq!(spans.iter().collect::<Vec<_>>(), all);
                assert_eq!(spans.iter().size_hint(), map.iter().size_hint());
                assert!(spans.iter().rev().eq(all.iter().rev().copied()));
                assert!(spans.values().eq(map.values()));
                for at in 0..7 {
                    assert_eq!(spans.get(at), map.get(&at));
                    let last = map
                        .range(..=at)
                        .next_back()
                        .map(|(at, value)| (*at, *value));
                    assert_eq!(spans.last_to(at).map(|(at, value)| (at, *value)), last);
                    assert_eq!(spans.last_to_mut(at).map(|(at, value)| (at, *value)), last);
                    for end in at..7 {
                        let want = map.range(at..end).map(|(at, value)| (*at, value));
                        assert!(spans.range(at..end).eq(want));
                    }
                }
                assert_eq!(
                    spans
                        .range((Bound::Included(5), Bound::Excluded(2)))
                        .count(),
                    0
                );
                let mut again = Spans::default();
                for (at, value) in &map {
                    again.insert(*at, *value);
                }
                assert_eq!(spans, again);
                assert!(again.into_iter().eq(map.clone()));
            }
        }
        assert!(in_place > 100 && mapped > 100, "{in_place} {mapped}");
    }

    #[test]
    fn a_map_is_made_for_the_second_and_not_the_first() {
        let mut spans = Spans::default();
        spans.insert(4, 'a');
        assert_eq!(spans.remove(4), Some('a'));
        spans.insert(0, 'a');
        spans.insert(0, 'b');
        assert!(!spans.mapped());
        spans.insert(9, 'c');
        assert!(spans.mapped());
        assert_eq!(spans.iter().collect::<Vec<_>>(), [(0, &'b'), (9, &'c')]);
    }
}
