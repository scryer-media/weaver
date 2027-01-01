// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A set of slots as bits, with the k-th member found in logarithmic time.

// Words per counted block: one count per 512 slots.
const BLOCK: usize = 8;

/// Slots as bits. A Fenwick tree over the block counts finds the block that
/// holds the k-th member, and a scan of its eight words finds the bit, so a
/// uniform draw costs about log2(slots / 512) + 8 steps, never a pass over
/// the set.
#[derive(Default)]
pub(crate) struct Bits {
    words: Vec<u64>,
    // 1-based Fenwick tree over the per-block member counts.
    tree: Vec<u32>,
    len: usize,
}

impl Bits {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    #[cfg(test)]
    pub(crate) fn contains(&self, slot: u32) -> bool {
        let (word, bit) = (slot as usize / 64, slot % 64);
        self.words.get(word).is_some_and(|w| w >> bit & 1 == 1)
    }

    pub(crate) fn insert(&mut self, slot: u32) {
        let (word, bit) = (slot as usize / 64, slot % 64);
        if word >= self.words.len() {
            self.grow(word + 1);
        }
        if self.words[word] >> bit & 1 == 0 {
            self.words[word] |= 1 << bit;
            self.len += 1;
            self.add(word / BLOCK, 1);
        }
    }

    pub(crate) fn remove(&mut self, slot: u32) {
        let (word, bit) = (slot as usize / 64, slot % 64);
        if self.words.get(word).is_some_and(|w| w >> bit & 1 == 1) {
            self.words[word] &= !(1 << bit);
            self.len -= 1;
            self.add(word / BLOCK, -1);
        }
    }

    /// The k-th member in slot order, from 0.
    pub(crate) fn select(&self, k: usize) -> Option<u32> {
        if k >= self.len {
            return None;
        }
        let blocks = self.tree.len() - 1;
        let (mut block, mut k) = (0, k);
        let mut step = blocks.next_power_of_two();
        while step > 0 {
            let next = block + step;
            if next <= blocks && (self.tree[next] as usize) <= k {
                block = next;
                k -= self.tree[next] as usize;
            }
            step >>= 1;
        }
        let first = block * BLOCK;
        for (word, &held) in self.words.iter().enumerate().skip(first).take(BLOCK) {
            let mut bits = held;
            let ones = bits.count_ones() as usize;
            if k < ones {
                for _ in 0..k {
                    bits &= bits - 1;
                }
                return Some((word * 64) as u32 + bits.trailing_zeros());
            }
            k -= ones;
        }
        None
    }

    /// Members in slot order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        self.words.iter().enumerate().flat_map(|(i, &word)| {
            let mut bits = word;
            std::iter::from_fn(move || {
                (bits != 0).then(|| {
                    let bit = bits.trailing_zeros();
                    bits &= bits - 1;
                    (i * 64) as u32 + bit
                })
            })
        })
    }

    /// Gives back the words past `slots`, which hold no member.
    pub(crate) fn truncate(&mut self, slots: usize) {
        let blocks = slots.div_ceil(64).div_ceil(BLOCK);
        if blocks * BLOCK >= self.words.len() {
            return;
        }
        debug_assert!(self.words[blocks * BLOCK..].iter().all(|&w| w == 0));
        self.words.truncate(blocks * BLOCK);
        self.words.shrink_to(blocks * BLOCK);
        self.tree = Vec::new();
        self.rebuild(blocks);
    }

    fn add(&mut self, block: usize, delta: i32) {
        let mut i = block + 1;
        while i < self.tree.len() {
            self.tree[i] = self.tree[i].wrapping_add_signed(delta);
            i += i.isolate_lowest_one();
        }
    }

    // Grows by whole blocks, at least doubling, and rebuilds the tree from
    // the words: amortised constant per slot.
    fn grow(&mut self, words: usize) {
        let blocks = words
            .div_ceil(BLOCK)
            .max(self.tree.len().saturating_sub(1) * 2);
        self.words.resize(blocks * BLOCK, 0);
        self.rebuild(blocks);
    }

    fn rebuild(&mut self, blocks: usize) {
        self.tree = vec![0; blocks + 1];
        for block in 0..blocks {
            let count: u32 = self.words[block * BLOCK..(block + 1) * BLOCK]
                .iter()
                .map(|w| w.count_ones())
                .sum();
            // Children come before their parent, so each node is whole
            // when it passes its sum on.
            let i = block + 1;
            self.tree[i] += count;
            let parent = i + i.isolate_lowest_one();
            if parent <= blocks {
                let value = self.tree[i];
                self.tree[parent] += value;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn select_finds_every_member_in_order_across_growth_and_removal() {
        let mut bits = Bits::default();
        let mut model = std::collections::BTreeSet::new();
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        for round in 0..20_000u32 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let slot = (x % 9_000) as u32;
            if round % 3 == 2 {
                bits.remove(slot);
                model.remove(&slot);
            } else {
                bits.insert(slot);
                model.insert(slot);
            }
        }
        assert_eq!(bits.len(), model.len());
        for (k, &slot) in model.iter().enumerate() {
            assert_eq!(bits.select(k), Some(slot));
            assert!(bits.contains(slot));
        }
        assert_eq!(bits.select(model.len()), None);
        assert!(bits.iter().eq(model.iter().copied()));
    }
}
