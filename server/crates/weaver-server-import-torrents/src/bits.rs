// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The bit fields of the resume data.

use std::ops::Range;

/// How a bit is written, by `file-version`.
#[derive(Clone, Copy)]
pub(crate) enum BitFormat {
    /// In the lowest bit of a byte of its own, which `0` and `1` are too.
    OnePerByte,
    /// Eight to a byte, the highest first.
    Packed,
}

#[derive(Clone, Copy)]
pub(crate) struct Bits<'a> {
    pub(crate) bytes: &'a [u8],
    pub(crate) format: BitFormat,
}

impl Bits<'_> {
    fn len(self) -> usize {
        match self.format {
            BitFormat::OnePerByte => self.bytes.len(),
            BitFormat::Packed => self.bytes.len() * 8,
        }
    }

    /// How many of the first `count` bits are set.
    pub(crate) fn set_before(self, count: usize) -> usize {
        let count = count.min(self.len());
        match self.format {
            BitFormat::OnePerByte => self.bytes[..count]
                .iter()
                .filter(|&byte| byte & 1 == 1)
                .count(),
            BitFormat::Packed => {
                let (whole, rest) = (count / 8, count % 8);
                let set: usize = self.bytes[..whole]
                    .iter()
                    .map(|byte| byte.count_ones() as usize)
                    .sum();
                match rest {
                    0 => set,
                    rest => set + (self.bytes[whole] >> (8 - rest)).count_ones() as usize,
                }
            }
        }
    }

    /// Whether every bit of `range` is there and set.
    pub(crate) fn all(self, range: Range<usize>) -> bool {
        range.end <= self.len()
            && self.set_before(range.end) - self.set_before(range.start) == range.len()
    }
}
