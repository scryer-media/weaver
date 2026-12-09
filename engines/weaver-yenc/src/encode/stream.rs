// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A yEnc body encoded in pieces, with the same bytes as one call over the
// whole body.
//
// The body encoder carries its column from call to call, but a call that ends
// right at a line's end leaves the next line one or two bytes longer than one
// call would write (see `kernel`). A call that ends in the middle of a line
// hands over exactly. So each call here ends only in the middle of a line:
// the last few bytes of a piece are held back and encoded with the next one,
// and `finish` encodes what is held as the end of the body.

use super::kernel::{EncodeError, MAX_LINE_SIZE, encode_body_append, encode_max_len};

// Most bytes held back between calls.
const HELD: usize = 16;

// Bytes of the next piece encoded together with what is held back, through a
// small buffer, before the rest of the piece is encoded where it lies.
const JOINED: usize = 48;

// The shortest line this encoder takes. Below it the encoder's hand-over
// rule does not hold.
pub const MIN_STREAM_LINE_SIZE: usize = 12;

pub struct BodyEncoder {
    line_size: usize,
    column: usize,
    held: [u8; HELD],
    held_len: usize,
}

impl BodyEncoder {
    // An encoder at the start of a body with lines of `line_size`.
    pub fn new(line_size: usize) -> Result<Self, EncodeError> {
        if !(MIN_STREAM_LINE_SIZE..=MAX_LINE_SIZE).contains(&line_size) {
            return Err(EncodeError::LineSizeOutOfRange { line_size });
        }
        Ok(Self {
            line_size,
            column: 0,
            held: [0; HELD],
            held_len: 0,
        })
    }

    // The most bytes one `encode` of `len` bytes, or a `finish`, appends.
    pub fn max_output(&self, len: usize) -> usize {
        encode_max_len(len + HELD, self.line_size) + encode_max_len(HELD + JOINED, self.line_size)
    }

    // Encode `raw` as the next bytes of the body, appending to `out`. A few
    // bytes may be held back for the next call or `finish`.
    pub fn encode(&mut self, mut raw: &[u8], out: &mut Vec<u8>) -> Result<(), EncodeError> {
        while self.held_len > 0 && !raw.is_empty() {
            let take = raw.len().min(JOINED);
            let mut joined = [0u8; HELD + JOINED];
            let len = self.held_len + take;
            joined[..self.held_len].copy_from_slice(&self.held[..self.held_len]);
            joined[self.held_len..len].copy_from_slice(&raw[..take]);
            raw = &raw[take..];
            self.held_len = 0;
            self.feed(&joined[..len], out)?;
        }
        if !raw.is_empty() {
            self.feed(raw, out)?;
        }
        Ok(())
    }

    // End the body: encode what is held back, ending the body, and start
    // over for the next one.
    pub fn finish(&mut self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        let held = self.held;
        let held_len = std::mem::take(&mut self.held_len);
        let result = encode_body_append(
            self.line_size,
            &mut self.column,
            &held[..held_len],
            out,
            true,
        );
        self.column = 0;
        result.map(|_| ())
    }

    // Encode the longest prefix of `src` that ends in the middle of a line,
    // keeping at least its last byte, and hold the rest back.
    fn feed(&mut self, src: &[u8], out: &mut Vec<u8>) -> Result<(), EncodeError> {
        let start = out.len();
        let column = self.column;
        let longest = src.len() - 1;
        let shortest = src.len().saturating_sub(HELD).max(1);
        let mut cut = longest;
        while cut >= shortest {
            encode_body_append(self.line_size, &mut self.column, &src[..cut], out, false)?;
            if (1..self.line_size - 1).contains(&self.column) {
                return self.hold(&src[cut..]);
            }
            out.truncate(start);
            self.column = column;
            cut -= 1;
        }
        if src.len() <= HELD {
            // Too few bytes to end inside a line: all of them wait for the
            // next call.
            return self.hold(src);
        }
        // No cut inside a line within reach; this one hands over as the
        // encoder does.
        encode_body_append(
            self.line_size,
            &mut self.column,
            &src[..longest],
            out,
            false,
        )?;
        self.hold(&src[longest..])
    }

    fn hold(&mut self, rest: &[u8]) -> Result<(), EncodeError> {
        debug_assert!(rest.len() <= HELD && self.held_len == 0);
        self.held[..rest.len()].copy_from_slice(rest);
        self.held_len = rest.len();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn whole(line_size: usize, raw: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut column = 0;
        encode_body_append(line_size, &mut column, raw, &mut out, true).unwrap();
        out
    }

    fn pieces(line_size: usize, raw: &[u8], cuts: &[usize]) -> Vec<u8> {
        let mut encoder = BodyEncoder::new(line_size).unwrap();
        let mut out = Vec::new();
        let mut at = 0;
        for &cut in cuts.iter().chain(std::iter::once(&raw.len())) {
            let cut = cut.clamp(at, raw.len());
            encoder.encode(&raw[at..cut], &mut out).unwrap();
            at = cut;
        }
        encoder.finish(&mut out).unwrap();
        out
    }

    // Bytes heavy in the ones yEnc escapes, and in TAB, SPACE and dot.
    fn critical(seed: u64, len: usize) -> Vec<u8> {
        let mut state = seed | 1;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                const CRITICAL: [u8; 8] = [214, 224, 227, 19, 0xF6, 0xDF, 0x04, 0x09];
                if state.is_multiple_of(3) {
                    CRITICAL[(state >> 8) as usize % CRITICAL.len()]
                } else {
                    (state >> 16) as u8
                }
            })
            .collect()
    }

    // Every cut point of a body three lines long, one at a time, at every
    // line size class: the pieces give the bytes of one call.
    #[test]
    fn every_single_cut_gives_the_whole_encoding() {
        for line_size in [12usize, 13, 64, 128, 997] {
            let raw = critical(line_size as u64, line_size * 3 + 7);
            let expected = whole(line_size, &raw);
            for cut in 0..=raw.len() {
                assert_eq!(
                    pieces(line_size, &raw, &[cut]),
                    expected,
                    "line {line_size} cut {cut}"
                );
            }
        }
    }

    // A cut exactly at the end of each encoded line, wherever escapes put it.
    #[test]
    fn cuts_at_line_ends_give_the_whole_encoding() {
        for line_size in [12usize, 64, 128] {
            let raw = critical(line_size as u64 * 31, line_size * 20);
            let expected = whole(line_size, &raw);
            // The raw offsets that end an encoded line, and the one before
            // each. Every `=` in the output starts an escape: two encoded
            // bytes for one raw byte.
            let mut ends = Vec::new();
            let mut raw_seen = 0;
            for line in expected.split(|&byte| byte == b'\n') {
                let line = line.strip_suffix(b"\r").unwrap_or(line);
                let escapes = line.iter().filter(|&&byte| byte == b'=').count();
                raw_seen += line.len() - escapes;
                ends.extend([raw_seen - 1, raw_seen]);
            }
            // The last line ends the body, not a piece.
            ends.truncate(ends.len() - 2);
            assert!(ends.len() >= 30, "line {line_size}: {} ends", ends.len());
            assert_eq!(pieces(line_size, &raw, &ends), expected, "line {line_size}");
            for &end in &ends {
                assert_eq!(pieces(line_size, &raw, &[end]), expected);
            }
        }
    }

    // One-byte pieces, and pieces of every small size.
    #[test]
    fn small_pieces_give_the_whole_encoding() {
        for line_size in [12usize, 64, 128] {
            let raw = critical(line_size as u64 * 7, line_size * 4 + 3);
            let expected = whole(line_size, &raw);
            for step in 1..=40usize {
                let cuts: Vec<usize> = (step..raw.len()).step_by(step).collect();
                assert_eq!(
                    pieces(line_size, &raw, &cuts),
                    expected,
                    "line {line_size} step {step}"
                );
            }
        }
    }

    // A piece ending on a byte the encoder escapes, and a body ending on a
    // SPACE or TAB, which only the end of the body escapes.
    #[test]
    fn pieces_ending_on_escaped_or_white_bytes_give_the_whole_encoding() {
        for last in [214u8, 224, 227, 19, 0xF6, 0xDF] {
            for line_size in [64usize, 128] {
                let mut raw = critical(u64::from(last), line_size * 2);
                for cut in [line_size / 2, line_size - 1, line_size, line_size + 1] {
                    raw[cut - 1] = 214;
                    let expected = whole(line_size, &raw);
                    assert_eq!(pieces(line_size, &raw, &[cut]), expected);
                }
                *raw.last_mut().unwrap() = last;
                let expected = whole(line_size, &raw);
                assert_eq!(pieces(line_size, &raw, &[raw.len() - 1]), expected);
            }
        }
    }

    // Large pieces of a body many lines long, as a posting lane sends them.
    #[test]
    fn large_pieces_give_the_whole_encoding() {
        let raw = critical(99, 700_000);
        for line_size in [128usize, 997] {
            let expected = whole(line_size, &raw);
            let cuts: Vec<usize> = (65_536..raw.len()).step_by(65_536).collect();
            assert_eq!(pieces(line_size, &raw, &cuts), expected);
            let encoder = BodyEncoder::new(line_size).unwrap();
            assert!(encoder.max_output(65_536) >= encode_max_len(65_536, line_size));
        }
    }

    #[test]
    fn a_line_below_the_shortest_is_refused() {
        assert!(BodyEncoder::new(MIN_STREAM_LINE_SIZE - 1).is_err());
        assert!(BodyEncoder::new(MIN_STREAM_LINE_SIZE).is_ok());
    }

    // An encoder starts over after `finish`.
    #[test]
    fn finish_starts_a_new_body() {
        let raw = critical(5, 300);
        let mut encoder = BodyEncoder::new(64).unwrap();
        for _ in 0..2 {
            let mut out = Vec::new();
            encoder.encode(&raw, &mut out).unwrap();
            encoder.finish(&mut out).unwrap();
            assert_eq!(out, whole(64, &raw));
        }
    }
}
