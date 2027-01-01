// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The dense run and the mode decision of the NEON and AVX2 raw kernels
// against the scalar machine: every window shape the dense run must hand
// back, at every byte of a window, and bodies long enough to cross the
// decision in both directions.

use super::*;

// The kernel under test: NEON on aarch64, AVX2 on x86-64 (the scalar machine
// on an x86-64 CPU without it, where the comparison holds trivially).
fn simd_kernel(
    input: &[u8],
    output: &mut [u8],
    state: &mut KernelState,
    search_end: bool,
) -> Result<KernelOutcome, YencError> {
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: NEON is part of the aarch64 base architecture.
        unsafe { decode_kernel_neon(input, output, state, true, true, search_end) }
    }
    #[cfg(target_arch = "x86_64")]
    {
        if avx2_runs() {
            // SAFETY: the CPU has the features the kernel is compiled with.
            unsafe { decode_kernel_avx2(input, output, state, true, true, search_end) }
        } else {
            decode_kernel_scalar(input, output, state, true, true, search_end)
        }
    }
}

#[cfg(target_arch = "x86_64")]
fn avx2_runs() -> bool {
    use std::arch::is_x86_feature_detected as has;
    has!("avx2") && has!("bmi1") && has!("bmi2") && has!("popcnt") && has!("lzcnt")
}

fn run(input: &[u8], start: DecoderState, search_end: bool, simd: bool) -> (String, Vec<u8>) {
    let mut output = vec![0u8; input.len() + 64];
    let mut state = KernelState {
        state: start,
        ..KernelState::body()
    };
    let out = if simd {
        simd_kernel(input, &mut output, &mut state, search_end)
    } else {
        decode_kernel_scalar(input, &mut output, &mut state, true, true, search_end)
    };
    if let Ok(o) = &out {
        output.truncate(o.written);
    }
    (format!("{out:?} {state:?}"), output)
}

fn assert_same(input: &[u8], what: &str) {
    for start in [DecoderState::CrLf, DecoderState::None] {
        for search_end in [false, true] {
            let simd = run(input, start, search_end, true);
            let scalar = run(input, start, search_end, false);
            assert_eq!(simd.0, scalar.0, "{what} {start:?} end={search_end}");
            assert!(
                simd.1 == scalar.1,
                "{what} {start:?} end={search_end}: bytes differ"
            );
        }
    }
}

// Lines of `width` bytes with an escape about every `escape_every` bytes
// (0 for none): above one removed byte in 37 the kernel stays dense,
// below it goes sparse.
fn lines(len: usize, width: usize, escape_every: usize, seed: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(len + width + 4);
    let mut x = seed | 1;
    let mut column = 0;
    while out.len() < len {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        if escape_every != 0 && (x as usize).is_multiple_of(escape_every) {
            out.extend_from_slice(b"=J");
            column += 2;
        } else {
            out.push(b'a' + (x >> 8) as u8 % 26);
            column += 1;
        }
        if column >= width {
            out.extend_from_slice(b"\r\n");
            column = 0;
        }
    }
    out
}

// Shapes the dense run leaves to the general body, and ones it must not
// mistake for them.
const SHAPES: [&[u8]; 16] = [
    b"\r\n..",
    b"\r\n.a",
    b"\r\n.\r\na",
    b"\r\n.=J",
    b"\r\n=J",
    b"\r\n=.",
    b"\ra.",
    b"\n\n.",
    b"\r\r.",
    b"==",
    b"=\r\n",
    b"=\n",
    b"=\r\n..",
    b"===",
    b"\r\n\r\n..",
    b"\r\n..\r\n..",
];

#[test]
fn each_shape_at_every_window_offset_matches_scalar() {
    for shape in SHAPES {
        for at in 0..200 {
            let mut input = lines(at, 128, 30, 7);
            input.truncate(at);
            input.extend_from_slice(shape);
            input.extend_from_slice(&lines(260, 128, 30, 11));
            assert_same(&input, &format!("{shape:?} at {at}"));
        }
    }
}

#[test]
fn end_sequences_in_dense_data_match_scalar() {
    for trailer in [&b"\r\n=yend\r\n"[..], b"\r\n.\r\n", b"\r\n.=yend"] {
        for at in 0..200 {
            let mut input = lines(at, 128, 30, 3);
            input.truncate(at);
            input.extend_from_slice(trailer);
            input.extend_from_slice(&lines(200, 128, 30, 5));
            assert_same(&input, &format!("{trailer:?} at {at}"));
        }
    }
}

// Dense, then sparse for more than two decisions, then dense again, with
// the shapes scattered through each part and the whole body shifted so
// they meet every window offset over the runs.
#[test]
fn bodies_that_cross_the_mode_decision_match_scalar() {
    let part = 700 * 64;
    for shift in [0usize, 1, 2, 3, 31, 61, 62, 63] {
        for with_end in [false, true] {
            let mut input = vec![b'q'; shift];
            for (escape_every, seed) in [(30usize, 1u32), (0, 2), (30, 3), (0, 4)] {
                let mut filled = 0;
                let mut k = 0;
                while filled < part {
                    let run = 900 + 37 * k;
                    input.extend_from_slice(&lines(run, 128, escape_every, seed + k as u32));
                    input.extend_from_slice(SHAPES[k % SHAPES.len()]);
                    filled += run;
                    k += 1;
                }
            }
            if with_end {
                input.extend_from_slice(b"\r\n=yend size=1\r\n");
                input.extend_from_slice(&lines(300, 128, 30, 9));
            }
            assert_same(&input, &format!("shift {shift} end {with_end}"));
        }
    }
}

// The decision itself: escape-rich lines keep the dense run, lines with
// no escapes leave it after the first decision.
#[test]
fn decision_follows_the_removed_share() {
    let removed = |escape_every| {
        let body = lines(64 * 64, 128, escape_every, 21);
        let specials = body.iter().filter(|b| matches!(b, b'=' | b'\r' | b'\n'));
        (specials.count(), body.len())
    };
    let (dense, len) = removed(30);
    assert!(dense * 37 >= len, "escape-rich lines must stay dense");
    let (sparse, len) = removed(0);
    assert!(sparse * 37 < len, "escape-free lines must go sparse");
}
