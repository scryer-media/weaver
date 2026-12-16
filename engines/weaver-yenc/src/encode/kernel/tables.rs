// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Lookup tables for the scalar encoder, ported from rapidyenc
// src/encoder.cc:13-22 (`escapeLUT`, `escapedLUT`). Built at compile time.
//
// Input byte `n` encodes to `(n + 42) & 0xff`. The bytes it can become that
// matter:
//
//   always escaped:            NUL (n = 214), LF (224), CR (227), '=' (19)
//   escaped at a line edge:    TAB (223), SPACE (246)
//   escaped at a line start:   '.' (4)
//
// An escape is `=` followed by the encoded byte plus 64.

// Source bytes whose encoded form is always escaped, wherever it falls.
pub(super) const ALWAYS_CRITICAL: [u8; 4] = [214, 224, 227, 19];

// The source byte that encodes to '.', escaped only as a line's first byte.
pub(super) const DOT: u8 = b'.'.wrapping_sub(42);

// `ESCAPE[n]` is the encoded byte for `n` in the middle of a line, or 0 when
// `n` must be escaped there (NUL, LF, CR, '='). No byte that needs no escape
// encodes to 0, so 0 is a free marker. (rapidyenc `escapeLUT`.)
pub(super) static ESCAPE: [u8; 256] = build_escape();

// `ESCAPED[n]` is the two-byte escape for `n` when `n` would need escaping
// at the start of a line (NUL, LF, CR, '=', TAB, SPACE, '.'), or `[0, 0]`
// when it never needs one. A real escape always starts with '=', so
// `ESCAPED[n][0] != 0` is the "needs escaping at a line start" test.
// (rapidyenc `escapedLUT`, stored as bytes in output order.)
pub(super) static ESCAPED: [[u8; 2]; 256] = build_escaped();

const fn build_escape() -> [u8; 256] {
    let mut table = [0u8; 256];
    let mut n = 0usize;
    while n < 256 {
        let b = n as u8;
        table[n] = if is_always_critical(b) {
            0
        } else {
            b.wrapping_add(42)
        };
        n += 1;
    }
    table
}

const fn build_escaped() -> [[u8; 2]; 256] {
    let mut table = [[0u8; 2]; 256];
    let mut n = 0usize;
    while n < 256 {
        let b = n as u8;
        let edge = b == b'\t'.wrapping_sub(42) || b == b' '.wrapping_sub(42) || b == DOT;
        if is_always_critical(b) || edge {
            table[n] = [b'=', b.wrapping_add(42 + 64)];
        }
        n += 1;
    }
    table
}

const fn is_always_critical(b: u8) -> bool {
    b == ALWAYS_CRITICAL[0]
        || b == ALWAYS_CRITICAL[1]
        || b == ALWAYS_CRITICAL[2]
        || b == ALWAYS_CRITICAL[3]
}

// rapidyenc `shufLUT` (src/encoder_neon.cc:528-546): for an 8-bit escape
// mask, the `tbx` indices that expand 8 bytes, '=' (61, out of range so `tbx`
// keeps it) before each escaped one. Unused tail entries are `8+p+0x80`.
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
pub(super) static SHUF_LUT: [[u8; 16]; 256] = build_shuf_lut();

#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
const fn build_shuf_lut() -> [[u8; 16]; 256] {
    let mut lut = [[0u8; 16]; 256];
    let mut i = 0;
    while i < 256 {
        let mut k = i;
        let mut p = 0;
        let mut j = 0;
        while j < 8 {
            if k & 1 != 0 {
                lut[i][j + p] = b'=';
                p += 1;
            }
            lut[i][j + p] = j as u8;
            k >>= 1;
            j += 1;
        }
        while p < 8 {
            lut[i][8 + p] = (8 + p + 0x80) as u8;
            p += 1;
        }
        i += 1;
    }
    lut
}

// End-of-line encoding of a source byte (rapidyenc escapes TAB, SPACE and
// the always-critical bytes there, not '.'): low 16 bits the bytes in output
// order, bits 16.. the length.
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
pub(super) static END_ENC: [u32; 256] = build_edge_enc(false);
// Start-of-line encoding: as `END_ENC`, '.' escaped too.
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
pub(super) static START_ENC: [u32; 256] = build_edge_enc(true);

#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
const fn build_edge_enc(start: bool) -> [u32; 256] {
    let mut t = [0u32; 256];
    let mut n = 0;
    while n < 256 {
        let b = n as u8;
        let e = ESCAPED[n];
        let esc = e[0] != 0 && (start || b != DOT);
        t[n] = if esc {
            (e[0] as u32) | ((e[1] as u32) << 8) | (2 << 16)
        } else {
            (b.wrapping_add(42) as u32) | (1 << 16)
        };
        n += 1;
    }
    t
}
