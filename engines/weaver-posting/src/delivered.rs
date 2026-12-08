// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which parts of a file the server has taken: one bit per part.
//
// Byte form, for the job's checkpoint: a version byte (1), the part count as
// a little-endian u32, then the bit words as little-endian u64s, part `i` at
// bit `i % 64` of word `i / 64`. Bits past the count are zero.

use thiserror::Error;

const FORMAT_VERSION: u8 = 1;
const HEADER_BYTES: usize = 1 + 4;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DeliveredDecodeError {
    #[error("the record is {len} bytes, shorter than its header")]
    Truncated { len: usize },
    #[error("format version {version} is not {FORMAT_VERSION}")]
    Version { version: u8 },
    #[error("{count} parts need {expected} bytes, the record has {len}")]
    Length {
        count: u32,
        expected: usize,
        len: usize,
    },
    #[error("a part past the {count} the record holds is set")]
    BitPastCount { count: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveredParts {
    parts: u32,
    delivered: u32,
    words: Vec<u64>,
}

impl DeliveredParts {
    // `parts` parts, none delivered.
    pub fn new(parts: u32) -> Self {
        Self {
            parts,
            delivered: 0,
            words: vec![0; words_for(parts)],
        }
    }

    // Mark 0-based part `index` delivered; true if it was not already.
    //
    // # Panics
    //
    // If `index` is not below `parts()`.
    pub fn set(&mut self, index: u32) -> bool {
        assert!(index < self.parts, "part {index} of {}", self.parts);
        let word = &mut self.words[(index / 64) as usize];
        let bit = 1u64 << (index % 64);
        if *word & bit != 0 {
            return false;
        }
        *word |= bit;
        self.delivered += 1;
        true
    }

    // Mark 0-based part `index` not delivered; true if it was.
    //
    // # Panics
    //
    // If `index` is not below `parts()`.
    pub fn clear(&mut self, index: u32) -> bool {
        assert!(index < self.parts, "part {index} of {}", self.parts);
        let word = &mut self.words[(index / 64) as usize];
        let bit = 1u64 << (index % 64);
        if *word & bit == 0 {
            return false;
        }
        *word &= !bit;
        self.delivered -= 1;
        true
    }

    // Whether part `index` is delivered; false past the end.
    pub fn get(&self, index: u32) -> bool {
        index < self.parts && self.words[(index / 64) as usize] & (1u64 << (index % 64)) != 0
    }

    // How many parts the file has.
    pub fn parts(&self) -> u32 {
        self.parts
    }

    // How many parts are delivered.
    pub fn count(&self) -> u32 {
        self.delivered
    }

    pub fn is_complete(&self) -> bool {
        self.delivered == self.parts
    }

    // The first part at or after `from` not yet delivered.
    pub fn next_missing(&self, from: u32) -> Option<u32> {
        if from >= self.parts {
            return None;
        }
        let mut word_index = (from / 64) as usize;
        // Treat the parts before `from` in its word as delivered.
        let mut missing = !self.words[word_index] & (u64::MAX << (from % 64));
        loop {
            if missing != 0 {
                let index = word_index as u32 * 64 + missing.trailing_zeros();
                return (index < self.parts).then_some(index);
            }
            word_index += 1;
            if word_index == self.words.len() {
                return None;
            }
            missing = !self.words[word_index];
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER_BYTES + self.words.len() * 8);
        out.push(FORMAT_VERSION);
        out.extend_from_slice(&self.parts.to_le_bytes());
        for word in &self.words {
            out.extend_from_slice(&word.to_le_bytes());
        }
        out
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, DeliveredDecodeError> {
        let Some((&version, rest)) = bytes.split_first() else {
            return Err(DeliveredDecodeError::Truncated { len: 0 });
        };
        if version != FORMAT_VERSION {
            return Err(DeliveredDecodeError::Version { version });
        }
        let Some((count, body)) = rest.split_first_chunk::<4>() else {
            return Err(DeliveredDecodeError::Truncated { len: bytes.len() });
        };
        let parts = u32::from_le_bytes(*count);
        let expected = HEADER_BYTES + words_for(parts) * 8;
        if bytes.len() != expected {
            return Err(DeliveredDecodeError::Length {
                count: parts,
                expected,
                len: bytes.len(),
            });
        }
        let (chunks, _) = body.as_chunks::<8>();
        let words: Vec<u64> = chunks
            .iter()
            .map(|chunk| u64::from_le_bytes(*chunk))
            .collect();
        if let Some(&last) = words.last() {
            let used = parts % 64;
            if used != 0 && last >> used != 0 {
                return Err(DeliveredDecodeError::BitPastCount { count: parts });
            }
        }
        let delivered = words.iter().map(|word| word.count_ones()).sum();
        Ok(Self {
            parts,
            delivered,
            words,
        })
    }
}

fn words_for(parts: u32) -> usize {
    parts.div_ceil(64) as usize
}

#[cfg(test)]
mod tests;
