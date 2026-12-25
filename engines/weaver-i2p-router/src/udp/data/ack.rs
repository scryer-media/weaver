// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Bit zero marks the newest authenticated packet. Sliding the bitmap
//! clears whole words, even for a jump across a large range of numbers.

use super::*;

const WORDS: usize = 8;
const DEPTH: usize = WORDS * 64;

pub(super) struct Receiver {
    first: u32,
    high: Option<u32>,
    bits: [u64; WORDS],
    due: Option<Instant>,
    confirm: bool,
}

impl Receiver {
    pub fn new(first: u32) -> Self {
        Self {
            first,
            high: None,
            bits: [0; WORDS],
            due: None,
            confirm: false,
        }
    }

    pub fn due(&self) -> Option<Instant> {
        self.due
    }

    /// The receive nonce: one past the newest packet number accepted.
    pub fn received(&self) -> u64 {
        self.high.map_or(0, |high| u64::from(high) + 1)
    }

    pub fn confirmed(&mut self, now: Instant) {
        self.due = Some(now);
        self.confirm = true;
    }

    fn shift(&mut self, distance: usize) {
        if distance >= DEPTH {
            self.bits.fill(0);
            return;
        }
        let words = distance / 64;
        let remainder = distance % 64;
        for i in (words..WORDS).rev() {
            let j = i - words;
            self.bits[i] = self.bits[j] << remainder;
            if remainder != 0 && j > 0 {
                self.bits[i] |= self.bits[j - 1] >> (64 - remainder);
            }
        }
        self.bits[..words].fill(0);
    }

    pub fn accept(
        &mut self,
        number: u32,
        immediate: bool,
        eliciting: bool,
        now: Instant,
        delay: Duration,
    ) -> Result<()> {
        if number < self.first {
            return Err(Error::Replay);
        }
        let expected = self.high.map_or(self.first, |n| n.saturating_add(1));
        let offset = match self.high {
            Some(high) if high >= number => (high - number) as usize,
            Some(high) => {
                self.shift((number - high) as usize);
                0
            }
            None => 0,
        };
        if offset >= DEPTH {
            return Err(Error::Replay);
        }
        let bit = 1 << (offset % 64);
        let word = &mut self.bits[offset / 64];
        if *word & bit != 0 {
            return Err(Error::Replay);
        }
        *word |= bit;
        if offset == 0 {
            self.high = Some(number);
        }
        if eliciting || (number == 0 && immediate) {
            let urgent = immediate || number != expected || self.due.is_some();
            self.due = Some(if urgent { now } else { now + delay });
        }
        Ok(())
    }

    // Count one run, crossing word boundaries without walking every bit.
    fn run(&self, offset: usize, ones: bool, end: usize, limit: usize) -> usize {
        let mut pos = offset;
        let stop = end.min(offset + limit);
        while pos < stop {
            let shift = pos % 64;
            let word = self.bits[pos / 64];
            let bits = if ones { !word } else { word };
            let n = ((bits >> shift).trailing_zeros() as usize).min(64 - shift);
            if n == 0 {
                break;
            }
            pos += n.min(stop - pos);
        }
        pos - offset
    }

    pub fn append(&mut self, payload: &mut Vec<u8>, room: usize) -> Result<()> {
        let through = self.high.unwrap_or(0);
        let mut ranges = [0; DEPTH];
        let mut len = 0;
        let mut count = 0;
        if !self.confirm {
            let end = DEPTH.min((through - self.first).saturating_add(1) as usize);
            let mut pos = self.run(0, true, end, 256);
            count = (pos - 1) as u8;
            let mut committed = 0;
            while pos < end && len + 2 <= ranges.len() && 8 + len + 2 <= room {
                let skip = self.run(pos, false, end, 255);
                pos += skip;
                let ack = self.run(pos, true, end, 255);
                pos += ack;
                ranges[len] = skip as u8;
                ranges[len + 1] = ack as u8;
                len += 2;
                if ack > 0 {
                    committed = len;
                }
            }
            len = committed;
        }
        let ack = Block::Ack {
            through: if self.confirm { 0 } else { through },
            count,
            ranges: &ranges[..len],
        };
        payload.extend_from_slice(&packet::encode(&[ack]).map_err(|_| Error::Block)?);
        // An explicit ACK 0 must not consume pending acknowledgements for
        // newer traffic that arrived concurrently with the retransmission.
        if !self.confirm || through == 0 {
            self.due = None;
        }
        self.confirm = false;
        Ok(())
    }
}
