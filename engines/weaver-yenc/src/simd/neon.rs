// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

// The NEON kernel. A raw call that enters between lines starts in the dense
// loop without the general kernel's set-up: a call that is ordinary windows
// to its end, as a network read of article data mostly is, never enters the
// general kernel. Where the dense loop stops, the general kernel takes the
// rest.
#[cfg(target_arch = "aarch64")]
pub(super) unsafe fn decode_kernel_neon(
    input: &[u8],
    output: &mut [u8],
    state: &mut KernelState,
    dot_unstuffing: bool,
    preserve_pending: bool,
    search_end: bool,
) -> Result<KernelOutcome, YencError> {
    const WIDTH: usize = 64;

    let mut src = 0usize;
    let mut dst = 0usize;
    let mut dense_first = true;
    if dot_unstuffing
        && input.len() > WIDTH * 2
        && output.len() >= input.len()
        && matches!(state.state, DecoderState::None | DecoderState::Eq)
    {
        let esc = (state.state == DecoderState::Eq) as u64;
        let (s, d, esc, left) = unsafe {
            if search_end {
                neon64_dense_front::<true>(input, output, esc)
            } else {
                neon64_dense_front::<false>(input, output, esc)
            }
        };
        (src, dst) = (s, d);
        // The dense loop leaves no line open on a dot or an end sequence.
        state.state = if esc != 0 {
            DecoderState::Eq
        } else {
            DecoderState::None
        };
        dense_first = left != DenseFront::Sparse;
        if left == DenseFront::Done {
            let mode = DecodeStepMode {
                dot_unstuffing,
                preserve_pending,
                search_end,
            };
            return neon64_drain(input, output, state, mode, src, dst);
        }
    }
    let rest = unsafe {
        decode_kernel_neon_general(
            &input[src..],
            &mut output[dst..],
            state,
            dot_unstuffing,
            preserve_pending,
            search_end,
            dense_first,
        )
    }
    .map_err(|err| match err {
        YencError::MalformedEscape(at) => YencError::MalformedEscape(at + src),
        other => other,
    })?;
    Ok(KernelOutcome {
        consumed: src + rest.consumed,
        written: dst + rest.written,
        end: rest.end,
    })
}

// The windows of a raw call through the dense loop while the data stays
// dense (the general kernel's mode decision, made here at the same points),
// and, when they reach the last whole window, the bytes after it. Returns the
// bytes consumed and written, whether the next byte is escaped, and where it
// stopped.
//
// SAFETY (caller): more than 128 input bytes, and the output as long as the
// input.
#[cfg(target_arch = "aarch64")]
#[inline(always)]
#[allow(unsafe_op_in_unsafe_fn)]
unsafe fn neon64_dense_front<const SEARCH_END: bool>(
    input: &[u8],
    output: &mut [u8],
    mut esc: u64,
) -> (usize, usize, u64, DenseFront) {
    const WIDTH: usize = 64;
    // The span of whole windows, as the general kernel takes it.
    let span = (input.len() - (WIDTH - 1 + 4)).div_ceil(WIDTH) * WIDTH;
    let sp = input.as_ptr().add(span);
    let table = compact_table_16();
    let out_base = output.as_mut_ptr();
    let mut i = -(span as isize);
    let mut out = out_base;
    let mut mark_i = i;
    let mut mark_out = out;
    let mut decide_at = i.saturating_add(NEON64_FIRST_DECISION);
    let left = loop {
        let stop = decide_at.min(0);
        (i, out, esc) = neon64_dense_run::<SEARCH_END>(sp, i, stop, out, esc, table);
        if i == 0 {
            break DenseFront::Done;
        }
        if i != stop {
            break DenseFront::Window;
        }
        // The mode decision of the general kernel.
        let seen = (i - mark_i) as usize;
        let written = out.offset_from(mark_out) as usize;
        if !neon64_stays_dense(seen, written) {
            break DenseFront::Sparse;
        }
        mark_i = i;
        mark_out = out;
        decide_at = i + NEON64_DECISION;
    };
    let src = (span as isize + i) as usize;
    let dst = out.offset_from(out_base) as usize;
    if left == DenseFront::Done
        && let Some((src, dst, esc)) =
            neon64_dense_finish::<SEARCH_END>(input, output, src, dst, esc, table)
    {
        return (src, dst, esc, left);
    }
    (src, dst, esc, left)
}

// Where the dense front stopped.
#[cfg(target_arch = "aarch64")]
#[derive(Clone, Copy, PartialEq, Eq)]
enum DenseFront {
    // At the last whole window: what is left is the scalar drain's.
    Done,
    // At a window the dense loop does not take.
    Window,
    // At a mode decision that found few bytes removed.
    Sparse,
}

// The bytes after the last whole window (4 to 67 of them, from `src`), as
// the end of one window with the bytes before `src` dropped: the window that
// ends the input, or, when that one has a `=`, CR or LF in its last three
// bytes, the window that ends three bytes short (an ordinary window is
// settled by the three bytes after it). Returns the new `src` and `dst` and
// whether the next byte is escaped, or `None` when neither window is
// ordinary.
//
// SAFETY (caller): `src >= 64`, `4 <= input.len() - src <= 67`, and `esc` is
// whether the byte at `src` is escaped, with no line open on a dot or an end
// sequence there.
#[cfg(target_arch = "aarch64")]
#[inline(never)]
#[allow(unsafe_op_in_unsafe_fn)]
unsafe fn neon64_dense_finish<const SEARCH_END: bool>(
    input: &[u8],
    output: &mut [u8],
    src: usize,
    dst: usize,
    esc: u64,
    table: &[[u8; 16]; 32768],
) -> Option<(usize, usize, u64)> {
    const WIDTH: usize = 64;
    let len = input.len();
    if dst + WIDTH > output.len() {
        return None;
    }
    let out_base = output.as_mut_ptr();
    let mut took = None;
    if src + WIDTH >= len {
        took = neon64_dense_tail::<SEARCH_END>(
            input.as_ptr().add(len - WIDTH),
            src + WIDTH - len,
            esc,
            true,
            out_base.add(dst),
            table,
        )
        .map(|t| (t, len));
    }
    if took.is_none() {
        let at = len - 3 - WIDTH;
        took = neon64_dense_tail::<SEARCH_END>(
            input.as_ptr().add(at),
            src - at,
            esc,
            false,
            out_base.add(dst),
            table,
        )
        .map(|t| (t, len - 3));
    }
    took.map(|((out, esc), end)| (end, out.offset_from(out_base) as usize, esc))
}

#[cfg(target_arch = "aarch64")]
#[inline(never)]
unsafe fn decode_kernel_neon_general(
    input: &[u8],
    output: &mut [u8],
    state: &mut KernelState,
    dot_unstuffing: bool,
    preserve_pending: bool,
    search_end: bool,
    dense_first: bool,
) -> Result<KernelOutcome, YencError> {
    const WIDTH: usize = 64;

    let mut src = 0usize;
    let mut dst = 0usize;
    let mode = DecodeStepMode {
        dot_unstuffing,
        preserve_pending,
        search_end,
    };

    // Head resolution (search_end only), the analogue of the oracle's
    // `_do_decode_simd` entry switch (decoder_common.h:52-121). A
    // terminator/control sequence that straddles the chunk entry has its
    // `\r\n` in the PREVIOUS chunk, so the flat loop below — which only ever
    // matches raw bytes inside its own window — cannot see it. Resolve those
    // entry shapes with the verified scalar machine first; it runs once per
    // chunk and costs a handful of steps at most.
    if search_end && dot_unstuffing {
        while src < input.len() && state.end == DecodeEnd::None {
            let byte = input[src];
            let needs_scalar = match state.state {
                DecoderState::CrLfDot | DecoderState::CrLfDotCr | DecoderState::CrLfEq => true,
                // `\r\n` + `.`(`\r`|`\n`|`=`) → terminator/control candidate;
                // `\r\n=` → `=y` control candidate.
                DecoderState::CrLf => {
                    (byte == b'.' && matches!(input.get(src + 1), Some(b'\r' | b'\n' | b'=')))
                        || byte == b'='
                }
                // `\r` + `\n`(`.`|`=`) re-enters the two cases above one byte in.
                DecoderState::Cr => {
                    byte == b'\n' && matches!(input.get(src + 1), Some(b'.' | b'='))
                }
                _ => false,
            };
            if !needs_scalar {
                break;
            }
            if !decode_scalar_step(input, &mut src, output, &mut dst, state, mode)? {
                break;
            }
        }
        if state.end != DecodeEnd::None {
            return Ok(KernelOutcome {
                consumed: src,
                written: dst,
                end: state.end.into(),
            });
        }
    }

    // Hot path: faithful port of rapidyenc `do_decode_neon<isRaw=true>`
    // (decoder_neon64.cc) — the flat, register-carried decode loop, mirroring
    // `decode_kernel_avx2_raw` / `decode_kernel_avx512_raw`. Both `searchEnd`
    // instantiations live there; only non-raw, short, or (search_end aside) an
    // entry state the head resolution doesn't cover keep the general
    // scaffolding driver below.
    if dot_unstuffing
        && input.len() - src > WIDTH * 2
        && matches!(
            state.state,
            DecoderState::None | DecoderState::Eq | DecoderState::Cr | DecoderState::CrLf
        )
    {
        // `src`/`dst` are always 0 here unless the search_end head loop ran, so
        // the `::<false>` instantiation sees the untouched full buffers.
        let outcome = if search_end {
            unsafe {
                decode_kernel_neon64_raw::<true>(
                    &input[src..],
                    &mut output[dst..],
                    state,
                    mode,
                    dense_first,
                )
            }
        } else {
            unsafe { decode_kernel_neon64_raw::<false>(input, output, state, mode, dense_first) }
        }
        .map_err(|err| match err {
            // Offsets reported by the sliced kernel are chunk-relative.
            YencError::MalformedEscape(at) => YencError::MalformedEscape(at + src),
            other => other,
        })?;
        return Ok(KernelOutcome {
            consumed: src + outcome.consumed,
            written: dst + outcome.written,
            end: outcome.end,
        });
    }

    // Long-span shape on AArch64: set up constants once,
    // then stay inside the NEON loop until scalar boundary handling is needed.
    let tail_buffer = if dot_unstuffing {
        WIDTH - 1 + 4
    } else {
        WIDTH - 1
    };
    let simd_limit = input.len().saturating_sub(tail_buffer);

    if input.len() > WIDTH * 2 {
        let ctx = Neon64Ctx {
            dot_unstuffing,
            search_end,
            constants: unsafe { Neon64Constants::new() },
            table: compact_table_16(),
        };
        while (!search_end || state.end == DecodeEnd::None) && src + WIDTH <= simd_limit {
            if !matches!(
                state.state,
                DecoderState::None | DecoderState::CrLf | DecoderState::Eq | DecoderState::CrLfEq
            ) || output.len().saturating_sub(dst) < WIDTH
            {
                if !decode_scalar_step(input, &mut src, output, &mut dst, state, mode)? {
                    break;
                }
                continue;
            }

            if state.line_length.is_some()
                && let Some(consumed) = unsafe {
                    try_decode_neon64_line(input, src, output, &mut dst, state, &ctx, simd_limit)?
                }
            {
                src += consumed;
                continue;
            }

            match unsafe {
                decode_neon64_span_block(input, &mut src, output, &mut dst, state, &ctx)?
            } {
                SpanBlockOutcome::Consumed => {}
                SpanBlockOutcome::ScalarThrough(through) => {
                    // Consume the trigger byte with the scalar state machine
                    // so the next SIMD attempt starts past it instead of
                    // re-analyzing the same window once per scalar step.
                    while src <= through && (!search_end || state.end == DecodeEnd::None) {
                        if !decode_scalar_step(input, &mut src, output, &mut dst, state, mode)? {
                            break;
                        }
                    }
                }
            }
        }
    }

    while (!search_end || state.end == DecodeEnd::None) && src < input.len() {
        if !decode_scalar_step(input, &mut src, output, &mut dst, state, mode)? {
            break;
        }
    }

    Ok(KernelOutcome {
        consumed: src,
        written: dst,
        end: state.end.into(),
    })
}

// Faithful port of rapidyenc `do_decode_neon<isRaw=true, searchEnd=SEARCH_END>`
// (decoder_neon64.cc): the flat, register-carried decode loop over 64-byte
// windows (4× `uint8x16`). Structurally a 1:1 clone of
// [`decode_kernel_avx2_raw`](super::x86_avx2) / `decode_kernel_avx512_raw`,
// differing only in the vector ops. The scalar `u64` bit-math (`fix_eq_mask`,
// `escaped`, `esc_first`, `skip`, entry/exit state) is byte-identical to those
// tiers, so all three share the same correctness envelope.
//
// Register-carried state (oracle → here):
// - `escFirst` → `esc_first: u64`
// - `yencOffset` (byte0 = 106 on a carried escape, else 42; lanes 1..15 = 42)
//   → NOT carried. It is a pure function of `esc_first`, so the two arms that
//   need it derive it at the point of use and the clean window touches only
//   the `dup(42)` constant (see the note in the body — the carried form is a
//   measured +56% cliff in the `SEARCH_END = true` instantiation).
// - `nextMask`/`minMask` → `next_mask_mix: uint8x16_t`. Unlike AVX2/VBMI2
//   (which clamp via `min_epu8` + a `min_mask`), NEON keeps `.` OUT of the
//   specials LUT and injects a line-start dot by OR-ing `next_mask_mix` into
//   `cmp_a` after the `vqtbx1q` merge (oracle line 96). It is consumed exactly
//   once per window and recomputed (or zeroed) inside the `\r\n.` sub-branch.
//
// With `SEARCH_END`, the `\r\n.` sub-branch additionally runs the oracle's
// terminator probe (decoder_neon64.cc:126-290) for `\r\n.\r\n`, `\r\n.=y` and
// `\r\n=y`. On a hit the window is NOT consumed: the exit state is set from
// the no-backtrack `decoder_set_nextMask` rule (decoder_common.h:129-132,
// :190-199) and the scalar drain re-scans the window as the authority on the
// exact `end`/`consumed` split — the oracle's `len += i; break;` epilogue.
#[cfg(target_arch = "aarch64")]
#[allow(unsafe_op_in_unsafe_fn)]
unsafe fn decode_kernel_neon64_raw<const SEARCH_END: bool>(
    input: &[u8],
    output: &mut [u8],
    state: &mut KernelState,
    mode: DecodeStepMode,
    dense_first: bool,
) -> Result<KernelOutcome, YencError> {
    use std::arch::aarch64::*;
    const WIDTH: usize = 64;

    // Both are materialised from `i` / the running output pointer once the SIMD
    // loop has run; the loop itself never touches them.
    let mut src: usize;
    let mut dst: usize;
    // +2 dot lookahead loads read up to src+65 on the last window; the tail
    // budget (identical to AVX2/VBMI2 raw) keeps them in bounds.
    let tail = WIDTH - 1 + 4;
    let simd_limit = input.len().saturating_sub(tail);

    let constants = Neon64Constants::new();
    let table = compact_table_16();
    let zero = vdupq_n_u8(0);
    let normal_offset = constants.normal_offset; // dup(42)
    let escaped_offset = constants.escaped_offset; // dup(106)

    // Entry state → escFirst / nextMask (oracle `_do_decode_simd` head switch).
    let mut esc_first: u64 = (state.state == DecoderState::Eq) as u64;
    let entry_next_mask: u16 = match state.state {
        DecoderState::CrLf if input[0] == b'.' => 1,
        DecoderState::Cr if input.len() >= 2 && input[0] == b'\n' && input[1] == b'.' => 2,
        _ => 0,
    };

    // The oracle's `yencOffset` (byte0 = 106 = 42+64 while a `=` straddled in
    // from the previous window, else 42; lanes 1..15 always 42, oracle line 58)
    // is deliberately NOT a loop-carried vector here. It is a pure function of
    // the carried scalar `esc_first`, so the windows that need it — an escape
    // carried into a specials-free window, or an isolated escape resolved this
    // window — derive it where they use it, and the common clean window touches
    // only the `normal_offset` constant. Measured reason (round 3): the carried
    // vector sits exactly at the `SEARCH_END = true` instantiation's register
    // budget; any change that adds one live vector evicts it into a
    // `str q`/`ldr q` pair on the clean window's dependency path (+56% on
    // `clean until_end`). A value that is never carried cannot be evicted; the
    // per-window always-derive form was also measured (+5.3% on clean, from
    // rebuilding it on every window) and is what the gate below avoids.
    //
    // next_mask_mix: a carried line-start dot. Values 1/2 survive the
    // `& bit_weights` reduction at lanes 0/1 (oracle lines 53-57).
    let mut next_mask_mix = match entry_next_mask {
        1 => vsetq_lane_u8::<0>(1, zero),
        2 => vsetq_lane_u8::<1>(2, zero),
        _ => zero,
    };
    // Whether `next_mask_mix` holds a carried dot, as a scalar the loop can
    // branch on.
    let mut mix_live = entry_next_mask != 0;

    // Set when the SEARCH_END probe aborts a window (oracle `len += i; break;`):
    // the window is left unconsumed and the exit state comes from the
    // no-backtrack rule instead of the trailing-bytes lookback.
    let mut broke = false;

    // Negative induction + running pointers — the oracle's loop shape
    // (`for(i = -len; i; i += 64)`, decoder_neon64.cc:62), and the NEON twin of
    // the AVX2 raw kernel's `span`/`sp`/`i` rewrite.
    //
    // The index form (`src`/`dst` counters plus `base + index` per access) costs
    // seven extra instructions on EVERY window — two address adds, `dst += 64`,
    // `src + 64`, `src + 128`, the cursor copy, and a `cmp` the counter form
    // folds into its `subs`. That is the whole clean-path deficit; measured on
    // three microarchitectures it tracks 7 instructions divided by the core's
    // decode width.
    //
    // `span` is the bytes covered by whole windows: `simd_limit` rounded UP to
    // a window, as rapidyenc rounds `dLen` (decoder_common.h:129-131), so the
    // scalar drain sees 4..=67 bytes instead of 67..=130. The deepest read of
    // a window is its byte 67 (the `win + 52` view); the last window starts
    // at most at `len - 68`, so that read is at most byte `len - 1`. Never
    // round further: a second extra window reads past the input.
    let span = if input.len() > WIDTH * 2 {
        simd_limit.div_ceil(WIDTH) * WIDTH
    } else {
        0
    };
    let sp = input.as_ptr().add(span);
    let out_base = output.as_mut_ptr();
    let mut out = out_base;
    let mut i: isize = -(span as isize);

    // Window mode. A window with no `=`, CR or LF can be stored without
    // compaction, but on article data whether a window is that clean depends
    // on where the escapes fall: about one window in five, at random, which
    // the branch predictor cannot learn on data it has not seen. In `dense`
    // mode there is no clean test: `neon64_dense_run` compacts every ordinary
    // window, which decodes a clean one to the same bytes, and returns at a
    // window it leaves to the body below. The mode follows the data (see
    // `neon64_stays_dense`).
    let mut dense = dense_first;
    let mut mark_i = i;
    let mut mark_out = out;
    let mut decide_at = i.saturating_add(if dense_first {
        NEON64_FIRST_DECISION
    } else {
        NEON64_DECISION
    });

    // The general loop below holds its constants and carries in registers, so
    // it must contain no call: the mode decision and the dense run sit out
    // here, and the general loop comes back out for them.
    loop {
        if broke {
            break;
        }
        if i == decide_at {
            let seen = (i - mark_i) as usize;
            let written = out.offset_from(mark_out) as usize;
            dense = neon64_stays_dense(seen, written);
            mark_i = i;
            mark_out = out;
            decide_at = i + NEON64_DECISION;
        }
        if dense && !mix_live && i != 0 {
            // Everything goes in and comes back by value: a local whose
            // address is passed would leave its register in the loop below.
            (i, out, esc_first) =
                neon64_dense_run::<SEARCH_END>(sp, i, decide_at.min(0), out, esc_first, table);
            if i != 0 && i == decide_at {
                continue;
            }
        }

        // Dense mode comes here for the one window the dense run left (and
        // again while a dot is carried); sparse mode runs to the next
        // decision. `dense_bit` folds the mode into the clean test.
        let dense_bit = dense as u64;
        let general_stop = if dense {
            i + (i != 0) as isize * WIDTH as isize
        } else {
            decide_at.min(0)
        };
        while i != general_stop {
            // Anchor every in-window address on the window base. Deriving the
            // +49..+52 lookaheads straight off `sp.offset(i)` lets LLVM's
            // induction-variable rewrite pick the *lookahead* as the loop's
            // base register, which leaves the four window loads at offsets
            // -0x32/-0x22/-0x12/-0x2 — not multiples of 16, so `ldp` cannot
            // form and the window costs four `ldur` instead of two `ldp`.
            let win = sp.offset(i);
            let data = vld1q_u8_x4(win);
            let (a, b, c, d) = (data.0, data.1, data.2, data.3);

            let eq_a = vceqq_u8(a, constants.eq);
            let eq_b = vceqq_u8(b, constants.eq);
            let eq_c = vceqq_u8(c, constants.eq);
            let eq_d = vceqq_u8(d, constants.eq);

            // Fold the CR/LF compares into the `=` compare via one table lookup
            // (oracle lines 71-95). `.` is deliberately absent from the table;
            // stuffed dots enter the mask only via `next_mask_mix` (below) or
            // the scalar `mask |= kill_dots << 2`.
            let mut cmp_a = vqtbx1q_u8(eq_a, constants.crlf_table, a);
            let cmp_b = vqtbx1q_u8(eq_b, constants.crlf_table, b);
            let cmp_c = vqtbx1q_u8(eq_c, constants.crlf_table, c);
            let cmp_d = vqtbx1q_u8(eq_d, constants.crlf_table, d);
            // Inject the carried/straddled line-start dot (oracle line 96). This
            // is the NEON replacement for the AVX2 `min_mask` clamp.
            cmp_a = vorrq_u8(cmp_a, next_mask_mix);

            let any = vorrq_u8(vorrq_u8(cmp_a, cmp_b), vorrq_u8(cmp_c, cmp_d));
            let any_bits = neon64_any_bits(any);
            // Common window: no specials AND no escape carried in. Only the
            // `normal_offset` constant is touched, so no vector value is
            // loop-carried through this path (see the `yencOffset` note above).
            // The `| esc_first` is one scalar `orr` off the vector dependency
            // chain; `esc_first` is already 0 here, so it needs no reset.
            if (any_bits | esc_first | dense_bit) == 0 {
                vst1q_u8_x4(
                    out,
                    uint8x16x4_t(
                        vsubq_u8(a, normal_offset),
                        vsubq_u8(b, normal_offset),
                        vsubq_u8(c, normal_offset),
                        vsubq_u8(d, normal_offset),
                    ),
                );
                out = out.add(WIDTH);
            } else if (any_bits | dense_bit) != 0 {
                // Fused bit-weight reduction: lane 0 → specials mask, lane 1 →
                // `=` mask (oracle lines 102-125).
                let merged = neon64_addp(
                    neon64_addp(
                        neon64_addp(
                            vandq_u8(cmp_a, constants.bit_weights),
                            vandq_u8(cmp_b, constants.bit_weights),
                        ),
                        neon64_addp(
                            vandq_u8(cmp_c, constants.bit_weights),
                            vandq_u8(cmp_d, constants.bit_weights),
                        ),
                    ),
                    neon64_addp(
                        neon64_addp(
                            vandq_u8(eq_a, constants.bit_weights),
                            vandq_u8(eq_b, constants.bit_weights),
                        ),
                        neon64_addp(
                            vandq_u8(eq_c, constants.bit_weights),
                            vandq_u8(eq_d, constants.bit_weights),
                        ),
                    ),
                );
                let mut mask = vgetq_lane_u64::<0>(vreinterpretq_u64_u8(merged));
                let mask_eq = vgetq_lane_u64::<1>(vreinterpretq_u64_u8(merged));

                // Handle `\r\n.` dot-stuffing (oracle lines 129-289, isRaw path).
                // A nonzero `next_mask_mix` always forces `mask != mask_eq` (it
                // adds a dot bit the `=` mask lacks), so this branch is where the
                // carry is consumed and reset — the invariant that keeps a stale
                // carry from double-stripping a dot.
                if mask != mask_eq {
                    // The +2 dot lookahead. The oracle (and this port until now)
                    // derived it under SEARCH_END from a load of the WHOLE next
                    // window, because the terminator probe needed that window
                    // anyway (oracle lines 130-137). With the probe moved into
                    // mask space the next-window load has no unconditional
                    // user, so both instantiations now take the same
                    // overlapping 16-byte load: `vld1q(src+50)` is
                    // bit-identical to `vext::<2>(d, next_data)` and costs one
                    // instruction instead of a load plus an `ext`.
                    // In bounds: the loop bound gives `src + 131 <= len`, and
                    // the deepest such view below reads `src + 67`.
                    let tmp2 = vld1q_u8(win.add(50));
                    let cr_a = vceqq_u8(a, constants.cr);
                    let cr_b = vceqq_u8(b, constants.cr);
                    let cr_c = vceqq_u8(c, constants.cr);
                    let cr_d = vceqq_u8(d, constants.cr);
                    // Whether a stuffed dot can be here, decided in mask space.
                    // The vector test below (`\r` at i, `.` at i+2: 19 vector
                    // instructions) ran on every window with a line break, and
                    // this loop is bound by the vector pipes, not the integer
                    // ones. A `\r\n.` at byte i sets bit i of
                    //     mask & (mask >> 1) & !(mask >> 2)
                    // (`.` is not in `mask`); bytes 64/65 are not in `mask`,
                    // so the top bits count as possible. One candidate is
                    // settled by its byte i+2 (at most `win + 65`, inside the
                    // +67 the loop bound allows); none or one that is not a
                    // `.` means no `\r\n.` here. Otherwise the vector test
                    // runs, and its arm is exact. Entering that arm without a
                    // `\r\n.` was always possible (it keys on `\r` and `.`
                    // only) and decodes the same as the arm below.
                    let dot_cand = mask & ((mask >> 1) | 1 << 63) & (!(mask >> 2) | 3 << 62);
                    let dot_j = (dot_cand | 1 << 63).trailing_zeros() as usize;
                    let dot_maybe = ((dot_cand != 0) & (*win.add(dot_j + 2) == b'.'))
                        | ((dot_cand & dot_cand.wrapping_sub(1)) != 0);
                    if dot_maybe
                        && let m2cr_a = vandq_u8(cr_a, vceqq_u8(vextq_u8::<2>(a, b), constants.dot))
                        && let m2cr_b = vandq_u8(cr_b, vceqq_u8(vextq_u8::<2>(b, c), constants.dot))
                        && let m2cr_c = vandq_u8(cr_c, vceqq_u8(vextq_u8::<2>(c, d), constants.dot))
                        && let m2cr_d = vandq_u8(cr_d, vceqq_u8(tmp2, constants.dot))
                        && neon64_any(vorrq_u8(vorrq_u8(m2cr_a, m2cr_b), vorrq_u8(m2cr_c, m2cr_d)))
                    {
                        let lf_a = vceqq_u8(vextq_u8::<1>(a, b), constants.lf);
                        let lf_b = vceqq_u8(vextq_u8::<1>(b, c), constants.lf);
                        let lf_c = vceqq_u8(vextq_u8::<1>(c, d), constants.lf);
                        let lf_d = vceqq_u8(vld1q_u8(win.add(49)), constants.lf);
                        let m2nldot_a = vandq_u8(m2cr_a, lf_a);
                        let m2nldot_b = vandq_u8(m2cr_b, lf_b);
                        let m2nldot_c = vandq_u8(m2cr_c, lf_c);
                        let m2nldot_d = vandq_u8(m2cr_d, lf_d);

                        // Terminator probe with a stuffed dot in the window
                        // (oracle lines 174-236): `\r\n.\r\n`, `\r\n.=y` and
                        // `\r\n=y`.
                        if SEARCH_END {
                            let y = vdupq_n_u8(b'y');
                            let eq_y = vdupq_n_u16(0x793d);

                            // `\r\n` at lane i.
                            let m1nl_a = vandq_u8(lf_a, cr_a);
                            let m1nl_b = vandq_u8(lf_b, cr_b);
                            let m1nl_c = vandq_u8(lf_c, cr_c);
                            let m1nl_d = vandq_u8(lf_d, cr_d);

                            // `vext::<3|4>(d, next_data)` written as the
                            // equivalent overlapping loads (bytes 51..66 /
                            // 52..67), so no next-window register is needed.
                            let tmp3 = vld1q_u8(win.add(51));
                            let tmp4 = vld1q_u8(win.add(52));

                            // `\r\n` at lane i+3 (closing an article terminator).
                            let m4nl_a = vextq_u8::<3>(m1nl_a, m1nl_b);
                            let m4nl_b = vextq_u8::<3>(m1nl_b, m1nl_c);
                            let m4nl_c = vextq_u8::<3>(m1nl_c, m1nl_d);
                            let m4nl_d = vandq_u8(
                                vceqq_u8(tmp3, constants.cr),
                                vceqq_u8(tmp4, constants.lf),
                            );

                            // `=y` at lane i+4, u16-aligned (even lanes only).
                            let m4eqy_a = vreinterpretq_u8_u16(vceqq_u16(
                                vreinterpretq_u16_u8(vextq_u8::<4>(a, b)),
                                eq_y,
                            ));
                            let m4eqy_b = vreinterpretq_u8_u16(vceqq_u16(
                                vreinterpretq_u16_u8(vextq_u8::<4>(b, c)),
                                eq_y,
                            ));
                            let m4eqy_c = vreinterpretq_u8_u16(vceqq_u16(
                                vreinterpretq_u16_u8(vextq_u8::<4>(c, d)),
                                eq_y,
                            ));
                            let m4eqy_d =
                                vreinterpretq_u8_u16(vceqq_u16(vreinterpretq_u16_u8(tmp4), eq_y));

                            // `=y` at lane i+2.
                            let m2eq_a = vextq_u8::<2>(eq_a, eq_b);
                            let m2eq_b = vextq_u8::<2>(eq_b, eq_c);
                            let m2eq_c = vextq_u8::<2>(eq_c, eq_d);
                            let m2eq_d = vceqq_u8(tmp2, constants.eq);
                            let m3eqy_a = vandq_u8(vceqq_u8(vextq_u8::<3>(a, b), y), m2eq_a);
                            let m3eqy_b = vandq_u8(vceqq_u8(vextq_u8::<3>(b, c), y), m2eq_b);
                            let m3eqy_c = vandq_u8(vceqq_u8(vextq_u8::<3>(c, d), y), m2eq_c);
                            let m3eqy_d = vandq_u8(vceqq_u8(tmp3, y), m2eq_d);

                            // `vsri`(m4eqy, m3eqy, 8) reads "`=y` at lane i+3"
                            // at every lane: odd lanes take the u16-aligned
                            // i+4 match, even lanes take the i+2 match of lane
                            // i+1 shifted down a byte (oracle lines 218-221).
                            let end4_a = vandq_u8(
                                vorrq_u8(m4nl_a, neon64_sri8(m4eqy_a, m3eqy_a)),
                                m2nldot_a,
                            );
                            let end4_b = vandq_u8(
                                vorrq_u8(m4nl_b, neon64_sri8(m4eqy_b, m3eqy_b)),
                                m2nldot_b,
                            );
                            let end4_c = vandq_u8(
                                vorrq_u8(m4nl_c, neon64_sri8(m4eqy_c, m3eqy_c)),
                                m2nldot_c,
                            );
                            let end4_d = vandq_u8(
                                vorrq_u8(m4nl_d, neon64_sri8(m4eqy_d, m3eqy_d)),
                                m2nldot_d,
                            );
                            // `\r\n=y`.
                            let end3_a = vandq_u8(m3eqy_a, m1nl_a);
                            let end3_b = vandq_u8(m3eqy_b, m1nl_b);
                            let end3_c = vandq_u8(m3eqy_c, m1nl_c);
                            let end3_d = vandq_u8(m3eqy_d, m1nl_d);

                            let any_end = vorrq_u8(
                                vorrq_u8(vorrq_u8(end4_a, end4_b), vorrq_u8(end4_c, end4_d)),
                                vorrq_u8(vorrq_u8(end3_a, end3_b), vorrq_u8(end3_c, end3_d)),
                            );
                            if neon64_any(any_end) {
                                state.state = neon64_break_state(
                                    input,
                                    (span as isize + i) as usize,
                                    mask,
                                    esc_first,
                                );
                                broke = true;
                                break;
                            }
                        }

                        // Reduce the `\r\n.` matches to a u64 and strip the
                        // stuffed dot (which sits 2 bytes after the `\r`).
                        let kill_dots = neon64_compare_mask64(
                            [m2nldot_a, m2nldot_b, m2nldot_c, m2nldot_d],
                            constants.bit_weights,
                        );
                        mask |= kill_dots << 2;
                        // Carry a straddling dot (CR at byte 62/63) to the next
                        // window's byte 0/1 (oracle line 252).
                        next_mask_mix = vextq_u8::<14>(m2nldot_d, zero);
                        mix_live = (kill_dots >> 62) != 0;
                    } else {
                        // Terminator probe without a stuffed dot in the window
                        // (oracle lines 253-287): only `\r\n=y` is reachable —
                        // any `\r\n.` shape would have set `m2cr_any`.
                        //
                        // This is the hot branch: on real bodies it runs on
                        // roughly every second window (any window carrying a
                        // line break), while a terminator occurs once per
                        // article. The oracle's shape — build the `=`/`y`/`\n`
                        // views by `vext`-shifting compare vectors, then reduce
                        // — pays ~24 vector instructions on every one of those
                        // windows to answer a question that is almost always
                        // "no". Answer it first in scalar mask space instead,
                        // for the price of a handful of ALU ops, and only run
                        // the vector resolution when a candidate exists.
                        //
                        // `mask` is the specials mask (`=` | `\r` | `\n` | a
                        // carried line-start dot at bits 0/1) and `mask_eq` the
                        // `=` mask, both bit j <-> byte j, with `mask ⊇
                        // mask_eq`. A trailer can only begin where `\r\n` is
                        // immediately followed by `=`, so bit i of
                        //     mask & (mask >> 1) & (mask_eq >> 2)
                        // is a superset of "an end sequence starts at byte i".
                        // The `\r\n.\r\n` / `\r\n.=y` shapes need a `\r` two
                        // bytes ahead of a `.`, which is exactly `m2cr_any` —
                        // false on this branch — so no dot term is required.
                        //
                        // The two shifted terms are OR'd with their vacated top
                        // bits so the same expression also flags the shapes that
                        // run off the end of the window — bit 62 = two adjacent
                        // specials at 62/63, bit 63 = a special at 63 — a sequence
                        // whose `=` and `y` lie past it. One test, one branch,
                        // covering both.
                        //
                        // Being a superset is the point: it also fires on
                        // `\n\r=`, `\r\r=`, `\n\n=` and on a plain line-start
                        // escape, so a hit falls through to the unchanged vector
                        // resolution, which on a false candidate resolves to "no
                        // end" and resumes decoding exactly as before.
                        let cand = if SEARCH_END {
                            mask & ((mask >> 1) | 1 << 63) & ((mask_eq >> 2) | 3 << 62)
                        } else {
                            0
                        };
                        // On bodies with many line-start escapes `cand` fires
                        // on about every other line, so a branch on it is a
                        // coin toss, and with input not in cache each miss
                        // costs the loads behind it.
                        // Settle the usual case, one candidate, without a
                        // branch instead: the four bytes from its `\r` spell
                        // `\r\n=y` or they do not. That covers a sequence that
                        // starts at byte 61..=63 too (the read ends at +66,
                        // inside the +67 the loop bound allows), so no tail
                        // tag is carried to the next window. With no candidate
                        // `j` is 63, and bytes 63..=66 cannot spell `\r\n=y`
                        // then: a `\r` at 63 would have set bit 63. Only a hit
                        // or a second candidate runs the oracle's vector test
                        // (lines 254-284), which is exact and reads the `=`
                        // and `y` of a straddling sequence from the +50 and
                        // +51 views, deciding it in the window that holds its
                        // `\r`, as rapidyenc decides it.
                        let j = (cand | 1 << 63).trailing_zeros() as usize;
                        let at_j = u32::from_le_bytes((win.add(j) as *const [u8; 4]).read());
                        let hit = at_j == u32::from_le_bytes(*b"\r\n=y");
                        let second = (cand & cand.wrapping_sub(1)) != 0;
                        if SEARCH_END && (hit | second) {
                            let y = vdupq_n_u8(b'y');
                            let m2eq_a = vextq_u8::<2>(eq_a, eq_b);
                            let m2eq_b = vextq_u8::<2>(eq_b, eq_c);
                            let m2eq_c = vextq_u8::<2>(eq_c, eq_d);
                            let m2eq_d = vceqq_u8(tmp2, constants.eq);
                            let m3eqy_a = vandq_u8(m2eq_a, vceqq_u8(vextq_u8::<3>(a, b), y));
                            let m3eqy_b = vandq_u8(m2eq_b, vceqq_u8(vextq_u8::<3>(b, c), y));
                            let m3eqy_c = vandq_u8(m2eq_c, vceqq_u8(vextq_u8::<3>(c, d), y));
                            let m3eqy_d = vandq_u8(m2eq_d, vceqq_u8(vld1q_u8(win.add(51)), y));
                            let any_eqy =
                                vorrq_u8(vorrq_u8(m3eqy_a, m3eqy_b), vorrq_u8(m3eqy_c, m3eqy_d));
                            if neon64_any(any_eqy) {
                                let lf_a = vceqq_u8(vextq_u8::<1>(a, b), constants.lf);
                                let lf_b = vceqq_u8(vextq_u8::<1>(b, c), constants.lf);
                                let lf_c = vceqq_u8(vextq_u8::<1>(c, d), constants.lf);
                                let lf_d = vceqq_u8(vld1q_u8(win.add(49)), constants.lf);
                                let match_end = vorrq_u8(
                                    vorrq_u8(
                                        vandq_u8(m3eqy_a, vandq_u8(lf_a, cr_a)),
                                        vandq_u8(m3eqy_b, vandq_u8(lf_b, cr_b)),
                                    ),
                                    vorrq_u8(
                                        vandq_u8(m3eqy_c, vandq_u8(lf_c, cr_c)),
                                        vandq_u8(m3eqy_d, vandq_u8(lf_d, cr_d)),
                                    ),
                                );
                                if neon64_any(match_end) {
                                    state.state = neon64_break_state(
                                        input,
                                        (span as isize + i) as usize,
                                        mask,
                                        esc_first,
                                    );
                                    broke = true;
                                    break;
                                }
                            }
                        }
                        // `\r\n` present but no stuffed dot: reset the carry.
                        next_mask_mix = zero;
                        mix_live = false;
                    }
                }
                // If `mask == mask_eq`, `next_mask_mix` was already zero (a
                // nonzero carry would have forced `mask != mask_eq`), so leaving
                // it untouched matches the oracle.

                // Portable scalar escape bit-math — byte-identical to the AVX2 /
                // VBMI2 raw ports.
                let esc_first_in = esc_first;
                let eq_shift1 = (mask_eq << 1) | esc_first_in;
                let collision = (mask_eq & eq_shift1) != 0;
                let fixed_eq = if collision {
                    fix_eq_mask(mask_eq, eq_shift1)
                } else {
                    mask_eq
                };
                let escaped = (fixed_eq << 1) | esc_first_in;
                esc_first = fixed_eq >> 63;

                let decoded = if collision {
                    // Consecutive `=` run: expand the chain-resolved `escaped`
                    // mask (which already carries esc_first at bit 0) to a
                    // per-lane select (oracle lines 315-354).
                    neon_decode_with_escape_mask([a, b, c, d], escaped, &constants)
                } else {
                    // Isolated escapes: the escaped lanes are exactly the `=`
                    // compares shifted one byte. Lane A uses the oracle's
                    // `vext(dup42, cmpEqA, 15)` + `yencOffset` 42-bit-trick so a
                    // carried escape at byte 0 is applied via `yenc_offset`
                    // (oracle lines 360-391) — derived here from the carried-in
                    // scalar (byte 0 = 106 when an escape carried in, else 42)
                    // instead of rebuilt at window exit and carried: the same
                    // `lsl`/`orr`/`ins` the exit rebuild spent, now off the
                    // loop-carried set and only on the arm that needs it.
                    let yenc_offset =
                        vsetq_lane_u8::<0>(((esc_first_in as u8) << 6) | 42, normal_offset);
                    let sel_a = vextq_u8::<15>(normal_offset, eq_a);
                    let sel_b = vextq_u8::<15>(eq_a, eq_b);
                    let sel_c = vextq_u8::<15>(eq_b, eq_c);
                    let sel_d = vextq_u8::<15>(eq_c, eq_d);
                    [
                        vsubq_u8(a, vbslq_u8(sel_a, escaped_offset, yenc_offset)),
                        vsubq_u8(b, vbslq_u8(sel_b, escaped_offset, normal_offset)),
                        vsubq_u8(c, vbslq_u8(sel_c, escaped_offset, normal_offset)),
                        vsubq_u8(d, vbslq_u8(sel_d, escaped_offset, normal_offset)),
                    ]
                };

                let skip = mask & !escaped;

                {
                    // Four independent LUT-compaction stores; the entry gate +
                    // tail guarantee ≥64 spare output bytes so each 16-byte
                    // store can overwrite ahead.
                    let keeps = per_group_keeps(skip);
                    out = compact_store_16_at(
                        decoded[0],
                        (skip & 0xffff) as u16,
                        keeps.0,
                        table,
                        out,
                    );
                    out = compact_store_16_at(
                        decoded[1],
                        ((skip >> 16) & 0xffff) as u16,
                        keeps.1,
                        table,
                        out,
                    );
                    out = compact_store_16_at(
                        decoded[2],
                        ((skip >> 32) & 0xffff) as u16,
                        keeps.2,
                        table,
                        out,
                    );
                    out = compact_store_16_at(
                        decoded[3],
                        ((skip >> 48) & 0xffff) as u16,
                        keeps.3,
                        table,
                        out,
                    );
                }
            } else {
                // No specials (and no carried dot) but an escape carried in from
                // the previous window's trailing `=` (`esc_first == 1`): byte 0
                // alone decodes with 106, the rest is bulk data, retired with the
                // same single `st1 {v.16b - v.16b}, [x], #64` as the clean window
                // (the oracle's `_vst1q_u8_x4`, decoder_neon64.cc:424-427; with
                // the running `out` pointer this assembles to the
                // post-incrementing form). Rare — a `=`-terminated window
                // followed by a specials-free one — so the byte-0 offset is
                // built here rather than taxing the common clean window with it.
                let first_off = vsetq_lane_u8::<0>(42 + 64, normal_offset);
                vst1q_u8_x4(
                    out,
                    uint8x16x4_t(
                        vsubq_u8(a, first_off),
                        vsubq_u8(b, normal_offset),
                        vsubq_u8(c, normal_offset),
                        vsubq_u8(d, normal_offset),
                    ),
                );
                out = out.add(WIDTH);
                esc_first = 0;
            }
            i += WIDTH as isize;
        }
        if broke || i == 0 {
            break;
        }
    }

    // Materialise the index pair the (cold) epilogue below works in. `i` is in
    // `-span..=0`, so both are in range and the cast cannot wrap.
    src = (span as isize + i) as usize;
    dst = out.offset_from(out_base) as usize;

    // Derive the exit state from the trailing bytes (oracle-equivalent to the
    // AVX2/VBMI2 raw ports' out_next_mask lookback) — but ONLY when the SIMD
    // loop consumed at least one window. With no window consumed (len in
    // {129,130} => simd_limit < WIDTH), `src` is still 0 and the entry state
    // MUST survive untouched for the scalar epilogue, else a carried Cr/CrLf
    // line-start (pending stuffed dot) is clobbered to None and mis-decoded.
    // A SEARCH_END break already set the state from the no-backtrack rule over
    // the unconsumed window, so the (backtracking) lookback must not run.
    if !broke && src > 0 {
        let out_next_mask: u16 = if src >= 2 && src + 1 < input.len() {
            if input[src - 2] == b'\r' && input[src - 1] == b'\n' && input[src] == b'.' {
                1
            } else if input[src - 1] == b'\r' && input[src] == b'\n' && input[src + 1] == b'.' {
                2
            } else {
                0
            }
        } else {
            0
        };

        state.state = if esc_first != 0 {
            DecoderState::Eq
        } else if out_next_mask == 1 {
            DecoderState::CrLf
        } else if out_next_mask == 2 {
            DecoderState::Cr
        } else {
            DecoderState::None
        };
    }

    // The bytes after the last whole window as one more window, where it is
    // an ordinary one. What it leaves is the drain's.
    if !broke
        && src > 0
        && matches!(state.state, DecoderState::None | DecoderState::Eq)
        && let Some((s, d, esc)) =
            neon64_dense_finish::<SEARCH_END>(input, output, src, dst, esc_first, table)
    {
        (src, dst) = (s, d);
        state.state = if esc != 0 {
            DecoderState::Eq
        } else {
            DecoderState::None
        };
    }

    neon64_drain(input, output, state, mode, src, dst)
}

// The scalar drain, rapidyenc's scalar tail (decoder.cc:13-146): the bytes
// from `src` to the end of the input, plain bytes in a tight run, everything
// else one state-machine step at a time.
#[cfg(target_arch = "aarch64")]
#[inline(always)]
fn neon64_drain(
    input: &[u8],
    output: &mut [u8],
    state: &mut KernelState,
    mode: DecodeStepMode,
    mut src: usize,
    mut dst: usize,
) -> Result<KernelOutcome, YencError> {
    while src < input.len() {
        if state.state == DecoderState::None {
            decode_plain_run(input, &mut src, output, &mut dst);
            if src >= input.len() {
                break;
            }
        }
        if !decode_scalar_step(input, &mut src, output, &mut dst, state, mode)? {
            break;
        }
    }
    Ok(KernelOutcome {
        consumed: src,
        written: dst,
        end: state.end.into(),
    })
}

// The mode decision of the raw kernel: made after the first
// `NEON64_FIRST_DECISION` bytes of windows in a call and every
// `NEON64_DECISION` after, dense while at least one input byte in 37 was
// removed since the last one. Line breaks alone remove 2 in 130 and article
// data about 1 in 32.
#[cfg(target_arch = "aarch64")]
const NEON64_FIRST_DECISION: isize = 64 * 64;
#[cfg(target_arch = "aarch64")]
const NEON64_DECISION: isize = 256 * 64;

#[cfg(target_arch = "aarch64")]
#[inline(always)]
fn neon64_stays_dense(seen: usize, written: usize) -> bool {
    const SPARSE_BELOW: usize = 37;
    (seen - written) * SPARSE_BELOW >= seen
}

// The dense loop of [`decode_kernel_neon64_raw`]: windows from `i` up to
// `stop`, every one through the compaction stores, with no test for a window
// that needs none. It takes the ordinary window only: no carried line-start
// dot on entry (the caller checks), no stuffed dot to strip, no end sequence,
// and no escaped `=`, CR or LF. It returns at the first window that is not,
// leaving it unconsumed for the caller's general body, or at `stop`.
//
// A stuffed dot and an end sequence both follow two adjacent line-break
// bytes, so those pairs are the candidates. One candidate is settled by the
// two bytes after it (the deepest read is the window's byte 66, inside the
// 67 the span allows): a `.` or `=y` there is not ordinary, and neither is a
// third line break, which may pair with a fourth. Two candidates leave the
// window to the general body.
//
// The escape select is carried as the previous window's last `=` compare:
// this loop is small enough to keep that vector in a register.
#[cfg(target_arch = "aarch64")]
#[inline(never)]
#[allow(unsafe_op_in_unsafe_fn)]
unsafe fn neon64_dense_run<const SEARCH_END: bool>(
    sp: *const u8,
    mut i: isize,
    stop: isize,
    mut out: *mut u8,
    mut esc: u64,
    table: &[[u8; 16]; 32768],
) -> (isize, *mut u8, u64) {
    use std::arch::aarch64::*;
    const WIDTH: isize = 64;

    let constants = Neon64Constants::new();
    let eq = constants.eq;
    let crlf_table = constants.crlf_table;
    let bit_weights = constants.bit_weights;
    let normal_offset = constants.normal_offset;
    let escaped_offset = constants.escaped_offset;

    // One window examined: its bytes, its `=` compares, the masks (lane 0:
    // `=`, CR and LF; lane 1: `=`), and whether it is not ordinary given
    // `$esc`, whether its first byte is escaped.
    macro_rules! examine {
        ($at:expr, $esc:expr) => {{
            let win = sp.offset($at);
            let data = vld1q_u8_x4(win);
            let (a, b, c, d) = (data.0, data.1, data.2, data.3);
            let eq_a = vceqq_u8(a, eq);
            let eq_b = vceqq_u8(b, eq);
            let eq_c = vceqq_u8(c, eq);
            let eq_d = vceqq_u8(d, eq);
            let cmp_a = vqtbx1q_u8(eq_a, crlf_table, a);
            let cmp_b = vqtbx1q_u8(eq_b, crlf_table, b);
            let cmp_c = vqtbx1q_u8(eq_c, crlf_table, c);
            let cmp_d = vqtbx1q_u8(eq_d, crlf_table, d);
            let merged = neon64_addp(
                neon64_addp(
                    neon64_addp(vandq_u8(cmp_a, bit_weights), vandq_u8(cmp_b, bit_weights)),
                    neon64_addp(vandq_u8(cmp_c, bit_weights), vandq_u8(cmp_d, bit_weights)),
                ),
                neon64_addp(
                    neon64_addp(vandq_u8(eq_a, bit_weights), vandq_u8(eq_b, bit_weights)),
                    neon64_addp(vandq_u8(eq_c, bit_weights), vandq_u8(eq_d, bit_weights)),
                ),
            );
            let mask = vgetq_lane_u64::<0>(vreinterpretq_u64_u8(merged));
            let mask_eq = vgetq_lane_u64::<1>(vreinterpretq_u64_u8(merged));

            // Bit i: line-break bytes at i and i + 1. A line break in the
            // last byte counts as a pair with the byte past the window,
            // unless the byte before it makes it the second of a pair in
            // the window.
            let breaks = mask & !mask_eq;
            let pairs = breaks & ((breaks >> 1) | ((!breaks << 1) & (1 << 63)));
            let j = (pairs | 1 << 63).trailing_zeros() as usize;
            let after = (u32::from_le_bytes((win.add(j) as *const [u8; 4]).read()) >> 16) as u16;
            let line_maybe = ((pairs != 0)
                & (neon64_opens_line(after as u8)
                    | (SEARCH_END & (after == u16::from_le_bytes(*b"=y")))))
                | ((pairs & pairs.wrapping_sub(1)) != 0);
            // Bit i: byte i follows an unescaped `=`, while no escaped byte
            // is a special.
            let escaped = (mask_eq << 1) | $esc;
            (
                [a, b, c, d],
                [eq_a, eq_b, eq_c, eq_d],
                merged,
                mask,
                mask_eq,
                line_maybe | ((mask & escaped) != 0),
            )
        }};
    }
    // An examined ordinary window decoded and stored.
    macro_rules! store {
        ($w:expr, $carry_eq:expr) => {{
            let ([a, b, c, d], [eq_a, eq_b, eq_c, eq_d], merged, mask, _, _) = $w;
            let dec_a = vsubq_u8(
                a,
                vbslq_u8(
                    vextq_u8::<15>($carry_eq, eq_a),
                    escaped_offset,
                    normal_offset,
                ),
            );
            let dec_b = vsubq_u8(
                b,
                vbslq_u8(vextq_u8::<15>(eq_a, eq_b), escaped_offset, normal_offset),
            );
            let dec_c = vsubq_u8(
                c,
                vbslq_u8(vextq_u8::<15>(eq_b, eq_c), escaped_offset, normal_offset),
            );
            let dec_d = vsubq_u8(
                d,
                vbslq_u8(vextq_u8::<15>(eq_c, eq_d), escaped_offset, normal_offset),
            );
            // Bytes kept in each group of 16: `mask` is all that is removed,
            // so the counts come from the vector that already holds it.
            let removed = vget_lane_u64::<0>(vreinterpret_u64_u8(vcnt_u8(vget_low_u8(merged))));
            let mut kept = 0x0808_0808_0808_0808u64 - removed;
            kept += kept >> 8;
            out = compact_store_16_at(
                dec_a,
                (mask & 0xffff) as u16,
                (kept & 0xff) as usize,
                table,
                out,
            );
            out = compact_store_16_at(
                dec_b,
                ((mask >> 16) & 0xffff) as u16,
                ((kept >> 16) & 0xff) as usize,
                table,
                out,
            );
            out = compact_store_16_at(
                dec_c,
                ((mask >> 32) & 0xffff) as u16,
                ((kept >> 32) & 0xff) as usize,
                table,
                out,
            );
            out = compact_store_16_at(
                dec_d,
                ((mask >> 48) & 0xffff) as u16,
                ((kept >> 48) & 0xff) as usize,
                table,
                out,
            );
        }};
    }

    if i == stop {
        return (i, out, esc);
    }
    // The loop runs one window ahead: the next window is read and examined
    // before the current one is stored, so its loads do not wait on the
    // addresses of those stores.
    let mut carry_eq = vdupq_n_u8((esc as u8).wrapping_neg());
    let mut cur = examine!(i, esc);
    loop {
        if cur.5 {
            break;
        }
        let after = cur.4 >> 63;
        i += WIDTH;
        if i == stop {
            store!(cur, carry_eq);
            esc = after;
            break;
        }
        let next = examine!(i, after);
        store!(cur, carry_eq);
        carry_eq = cur.1[3];
        esc = after;
        cur = next;
    }
    (i, out, esc)
}

// Whether the byte after a pair of line breaks may open a line the dense
// loop does not take: a `.`, or another line break.
#[cfg(target_arch = "aarch64")]
#[inline(always)]
fn neon64_opens_line(byte: u8) -> bool {
    const SET: u64 = 1 << b'.' | 1 << b'\r' | 1 << b'\n';
    byte < 64 && (SET >> byte) & 1 != 0
}

// One window of [`neon64_dense_run`] whose first `from` bytes are already
// consumed: they are read and dropped. `esc` is whether the byte at `from`
// is escaped. Returns the advanced output pointer and whether the byte after
// the window is escaped, or `None`, with nothing written that counts, when
// the window is not ordinary.
//
// SAFETY (caller): 64 readable bytes at `win` with `to_end`, 67 without; 64
// writable at `out`; `from < 64`.
#[cfg(target_arch = "aarch64")]
#[inline(always)]
#[allow(unsafe_op_in_unsafe_fn)]
unsafe fn neon64_dense_tail<const SEARCH_END: bool>(
    win: *const u8,
    from: usize,
    esc: u64,
    to_end: bool,
    mut out: *mut u8,
    table: &[[u8; 16]; 32768],
) -> Option<(*mut u8, u64)> {
    use std::arch::aarch64::*;

    let constants = Neon64Constants::new();
    let eq = constants.eq;
    let crlf_table = constants.crlf_table;
    let bit_weights = constants.bit_weights;
    let normal_offset = constants.normal_offset;
    let escaped_offset = constants.escaped_offset;

    let data = vld1q_u8_x4(win);
    let (a, b, c, d) = (data.0, data.1, data.2, data.3);
    let eq_a = vceqq_u8(a, eq);
    let eq_b = vceqq_u8(b, eq);
    let eq_c = vceqq_u8(c, eq);
    let eq_d = vceqq_u8(d, eq);
    let cmp_a = vqtbx1q_u8(eq_a, crlf_table, a);
    let cmp_b = vqtbx1q_u8(eq_b, crlf_table, b);
    let cmp_c = vqtbx1q_u8(eq_c, crlf_table, c);
    let cmp_d = vqtbx1q_u8(eq_d, crlf_table, d);
    let merged = neon64_addp(
        neon64_addp(
            neon64_addp(vandq_u8(cmp_a, bit_weights), vandq_u8(cmp_b, bit_weights)),
            neon64_addp(vandq_u8(cmp_c, bit_weights), vandq_u8(cmp_d, bit_weights)),
        ),
        neon64_addp(
            neon64_addp(vandq_u8(eq_a, bit_weights), vandq_u8(eq_b, bit_weights)),
            neon64_addp(vandq_u8(eq_c, bit_weights), vandq_u8(eq_d, bit_weights)),
        ),
    );
    let mask = vgetq_lane_u64::<0>(vreinterpretq_u64_u8(merged));
    let mask_eq = vgetq_lane_u64::<1>(vreinterpretq_u64_u8(merged));

    // The candidates of the dense run, over the dropped bytes too: a line
    // break among them can open a line the kept bytes continue. A window
    // that ends the input has no byte after it to read, so a `=`, CR or LF
    // in its last three bytes leaves it to the caller.
    if to_end && (mask >> 61) != 0 {
        return None;
    }
    let breaks = mask & !mask_eq;
    let pairs = breaks & ((breaks >> 1) | ((!breaks << 1) & (1 << 63)));
    if pairs != 0 {
        let j = pairs.trailing_zeros() as usize;
        let after = (u32::from_le_bytes((win.add(j) as *const [u8; 4]).read()) >> 16) as u16;
        if (pairs & (pairs - 1)) != 0
            || neon64_opens_line(after as u8)
            || (SEARCH_END && after == u16::from_le_bytes(*b"=y"))
        {
            return None;
        }
    }
    // The window reads "escaped" off the byte before; at `from` that has to
    // agree with `esc` (it does not after an escaped `=`).
    let live = u64::MAX << from;
    let escaped = (mask_eq << 1) | (esc & (from == 0) as u64);
    if ((mask & escaped & live) != 0) | (((escaped >> from) & 1) != esc) {
        return None;
    }

    let carry_eq = vdupq_n_u8((escaped as u8 & 1).wrapping_neg());
    let dec_a = vsubq_u8(
        a,
        vbslq_u8(
            vextq_u8::<15>(carry_eq, eq_a),
            escaped_offset,
            normal_offset,
        ),
    );
    let dec_b = vsubq_u8(
        b,
        vbslq_u8(vextq_u8::<15>(eq_a, eq_b), escaped_offset, normal_offset),
    );
    let dec_c = vsubq_u8(
        c,
        vbslq_u8(vextq_u8::<15>(eq_b, eq_c), escaped_offset, normal_offset),
    );
    let dec_d = vsubq_u8(
        d,
        vbslq_u8(vextq_u8::<15>(eq_c, eq_d), escaped_offset, normal_offset),
    );

    let skip = mask | !live;
    let (k0, k1, k2, k3) = per_group_keeps(skip);
    out = compact_store_16_at(dec_a, skip as u16, k0, table, out);
    out = compact_store_16_at(dec_b, (skip >> 16) as u16, k1, table, out);
    out = compact_store_16_at(dec_c, (skip >> 32) as u16, k2, table, out);
    out = compact_store_16_at(dec_d, (skip >> 48) as u16, k3, table, out);
    Some((out, mask_eq >> 63))
}

// "Is any lane of `v` nonzero?" — the oracle's `neon_vect_is_nonzero`
// (decoder_neon64.cc:33-35), byte for byte.
//
// The obvious spelling, `vmaxvq_u8(v) != 0`, lowers to `umaxv` — a full
// cross-lane horizontal max whose latency dominates the dependent branch. The
// oracle instead narrows the 2×u64 view saturating to 2×u32 (`uqxtn`, which is
// nonzero iff some source lane was) and reads the resulting 64-bit D register
// out with one `fmov`. Same predicate, materially cheaper: saturating
// narrowing keeps a nonzero u64 half nonzero (it clamps to `u32::MAX`, never
// to 0), so the packed pair is zero exactly when `v` is.
#[cfg(target_arch = "aarch64")]
#[inline(always)]
unsafe fn neon64_any(v: std::arch::aarch64::uint8x16_t) -> bool {
    unsafe { neon64_any_bits(v) != 0 }
}

// The scalar behind [`neon64_any`]: the `uqxtn`-narrowed 64-bit view of `v`,
// nonzero iff some lane of `v` is. Exposed so a caller can fold another
// scalar predicate into the same zero test (`(bits | x) == 0`) with one `orr`
// instead of a second compare-and-branch.
#[cfg(target_arch = "aarch64")]
#[inline(always)]
unsafe fn neon64_any_bits(v: std::arch::aarch64::uint8x16_t) -> u64 {
    use std::arch::aarch64::*;

    unsafe { vget_lane_u64::<0>(vreinterpret_u64_u32(vqmovn_u64(vreinterpretq_u64_u8(v)))) }
}

// The oracle's `vpaddq_u8` (decoder_neon64.cc:102-125, 240-250), which clang
// emits as a single `addp.16b`.
//
// Rust's `core::arch::aarch64::vpaddq_u8` is *generic IR* (two shufflevectors
// plus an add), not the `llvm.aarch64.neon.addp` intrinsic; the AArch64 backend
// pattern-matches `add(uzp1(a,b), uzp2(a,b))` back into `addp`. Every use in
// this file feeds it `cmp & bit_weights` operands, whose set bits are provably
// disjoint, so InstCombine rewrites the `add` into an `or disjoint` — and the
// backend has no `or(uzp1, uzp2)` pattern. The result is a 3-instruction
// `uzp1`/`uzp2`/`orr` expansion of every pairwise add: 21 instructions where
// the oracle emits 7, on every window that contains a special character.
// Verified in the emitted asm for both `SEARCH_END` instantiations.
//
// Spelling it as `asm!` restores the oracle's instruction exactly. `pure` +
// `nomem` keeps it CSE-able and hoistable, so scheduling is unaffected.
#[cfg(target_arch = "aarch64")]
#[inline(always)]
unsafe fn neon64_addp(
    a: std::arch::aarch64::uint8x16_t,
    b: std::arch::aarch64::uint8x16_t,
) -> std::arch::aarch64::uint8x16_t {
    let out: std::arch::aarch64::uint8x16_t;
    unsafe {
        std::arch::asm!(
            "addp {out:v}.16b, {a:v}.16b, {b:v}.16b",
            out = lateout(vreg) out,
            a = in(vreg) a,
            b = in(vreg) b,
            options(pure, nomem, nostack, preserves_flags),
        );
    }
    out
}

// `vsriq_n_u16::<8>` on byte vectors: per 16-bit lane, keep `hi`'s high byte
// and take `lo`'s high byte as the low byte (oracle decoder_neon64.cc:220).
#[cfg(target_arch = "aarch64")]
#[inline(always)]
unsafe fn neon64_sri8(
    hi: std::arch::aarch64::uint8x16_t,
    lo: std::arch::aarch64::uint8x16_t,
) -> std::arch::aarch64::uint8x16_t {
    use std::arch::aarch64::*;

    unsafe {
        vreinterpretq_u8_u16(vsriq_n_u16::<8>(
            vreinterpretq_u16_u8(hi),
            vreinterpretq_u16_u8(lo),
        ))
    }
}

// Exit state for a window the SEARCH_END probe aborted, via the oracle's
// no-backtrack `decoder_set_nextMask` (decoder_common.h:190-199) plus the
// driver's `escFirst`-wins mapping (decoder_common.h:129-132). `esc_first` is
// the PRE-window carry: the aborted window is never consumed, so its own
// escape bookkeeping has not run yet.
//
// `src + 1 < input.len()` is guaranteed by the loop bound (`src + 131 <=
// input.len()`).
#[cfg(target_arch = "aarch64")]
#[inline(always)]
fn neon64_break_state(input: &[u8], src: usize, mask: u64, esc_first: u64) -> DecoderState {
    if esc_first != 0 {
        return DecoderState::Eq;
    }
    if input[src] == b'.' {
        if mask & 1 != 0 {
            return DecoderState::CrLf;
        }
    } else if input[src + 1] == b'.' && mask & 2 != 0 {
        return DecoderState::Cr;
    }
    DecoderState::None
}

#[cfg(target_arch = "aarch64")]
#[derive(Clone, Copy)]
pub(super) struct Neon64Constants {
    eq: std::arch::aarch64::uint8x16_t,
    cr: std::arch::aarch64::uint8x16_t,
    lf: std::arch::aarch64::uint8x16_t,
    dot: std::arch::aarch64::uint8x16_t,
    // Table-lookup rows marking '\n' (10) and '\r' (13) so one vqtbx1q merges
    // the CR/LF compares into the '=' compare (the specials gate).
    crlf_table: std::arch::aarch64::uint8x16_t,
    bit_weights: std::arch::aarch64::uint8x16_t,
    selector: std::arch::aarch64::uint8x16_t,
    normal_offset: std::arch::aarch64::uint8x16_t,
    escaped_offset: std::arch::aarch64::uint8x16_t,
}

#[cfg(target_arch = "aarch64")]
impl Neon64Constants {
    #[inline(always)]
    pub(super) unsafe fn new() -> Self {
        use std::arch::aarch64::*;

        Self {
            eq: unsafe { vdupq_n_u8(b'=') },
            cr: unsafe { vdupq_n_u8(b'\r') },
            lf: unsafe { vdupq_n_u8(b'\n') },
            dot: unsafe { vdupq_n_u8(b'.') },
            crlf_table: unsafe {
                vld1q_u8([0u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255, 0, 0, 255, 0, 0].as_ptr())
            },
            bit_weights: unsafe {
                vld1q_u8([1u8, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128].as_ptr())
            },
            selector: unsafe {
                vld1q_u8([0u8, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1].as_ptr())
            },
            normal_offset: unsafe { vdupq_n_u8(42) },
            escaped_offset: unsafe { vdupq_n_u8(106) },
        }
    }
}

// Result of one 64-byte SIMD block attempt.
#[cfg(target_arch = "aarch64")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SpanBlockOutcome {
    // The whole 64-byte window was consumed and decoded.
    Consumed,
    // A control/terminator candidate needs the scalar state machine; the
    // driver must consume through this absolute source index before
    // re-entering SIMD so the trigger is behind the next window.
    ScalarThrough(usize),
}

// Immutable per-kernel-call context for the 64-byte NEON block.
#[cfg(target_arch = "aarch64")]
pub(super) struct Neon64Ctx<'a> {
    pub(super) dot_unstuffing: bool,
    pub(super) search_end: bool,
    pub(super) constants: Neon64Constants,
    pub(super) table: &'a [[u8; 16]; 32768],
}

// Per-16-bit-group keep counts for a 64-bit skip mask, via one SWAR popcount
// pass (stays in the scalar domain where the mask already lives).
#[cfg(target_arch = "aarch64")]
#[inline(always)]
pub(super) fn per_group_keeps(skip: u64) -> (usize, usize, usize, usize) {
    let x = skip - ((skip >> 1) & 0x5555_5555_5555_5555);
    let x = (x & 0x3333_3333_3333_3333) + ((x >> 2) & 0x3333_3333_3333_3333);
    let x = (x + (x >> 4)) & 0x0f0f_0f0f_0f0f_0f0f;
    let sums = x + (x >> 8);
    (
        16 - (sums & 0x1f) as usize,
        16 - ((sums >> 16) & 0x1f) as usize,
        16 - ((sums >> 32) & 0x1f) as usize,
        16 - ((sums >> 48) & 0x1f) as usize,
    )
}

#[cfg(target_arch = "aarch64")]
#[inline(always)]
pub(super) unsafe fn neon64_compare_mask64(
    vectors: [std::arch::aarch64::uint8x16_t; 4],
    bit_weights: std::arch::aarch64::uint8x16_t,
) -> u64 {
    use std::arch::aarch64::*;

    let merged = unsafe {
        neon64_addp(
            neon64_addp(
                neon64_addp(
                    vandq_u8(vectors[0], bit_weights),
                    vandq_u8(vectors[1], bit_weights),
                ),
                neon64_addp(
                    vandq_u8(vectors[2], bit_weights),
                    vandq_u8(vectors[3], bit_weights),
                ),
            ),
            vdupq_n_u8(0),
        )
    };
    unsafe { vgetq_lane_u64::<0>(vreinterpretq_u64_u8(merged)) }
}

#[cfg(target_arch = "aarch64")]
#[inline(always)]
pub(super) unsafe fn try_decode_neon64_line(
    input: &[u8],
    src: usize,
    output: &mut [u8],
    dst: &mut usize,
    state: &mut KernelState,
    ctx: &Neon64Ctx<'_>,
    simd_limit: usize,
) -> Result<Option<usize>, YencError> {
    use std::arch::aarch64::*;

    const WIDTH: usize = 64;
    const MAX_LINE_CHUNKS: usize = 16;
    const LAST: u64 = 1u64 << 63;

    let Some(line_length) = state.line_length else {
        return Ok(None);
    };
    if state.state != DecoderState::CrLf
        || line_length < WIDTH
        || !line_length.is_multiple_of(WIDTH)
        || line_length / WIDTH > MAX_LINE_CHUNKS
    {
        return Ok(None);
    }

    let line_end = src.saturating_add(line_length);
    let after_crlf = line_end.saturating_add(2);
    if after_crlf > input.len() || after_crlf > simd_limit {
        return Ok(None);
    }
    if input[line_end] != b'\r' || input[line_end + 1] != b'\n' {
        return Ok(None);
    }
    if ctx.dot_unstuffing && input[src] == b'.' {
        return Ok(None);
    }
    if ctx.search_end && ctx.dot_unstuffing && input[src] == b'=' && input[src + 1] == b'y' {
        return Ok(None);
    }
    if input[line_end - 1] == b'=' || output.len().saturating_sub(*dst) < line_length {
        return Ok(None);
    }

    // Single pass; the '=' at line_end-1 guard above already excludes a
    // dangling escape at line end, and a raw CR/LF mid-line rewinds the
    // output cursor and hands the line back to the general path.
    let constants = &ctx.constants;
    let chunks = line_length / WIDTH;
    let dst_start = *dst;
    let mut esc_first = 0u64;
    for chunk_idx in 0..chunks {
        let chunk_src = src + chunk_idx * WIDTH;
        let vectors = [
            unsafe { vld1q_u8(input.as_ptr().add(chunk_src)) },
            unsafe { vld1q_u8(input.as_ptr().add(chunk_src + 16)) },
            unsafe { vld1q_u8(input.as_ptr().add(chunk_src + 32)) },
            unsafe { vld1q_u8(input.as_ptr().add(chunk_src + 48)) },
        ];
        let eq_vecs = [
            unsafe { vceqq_u8(vectors[0], constants.eq) },
            unsafe { vceqq_u8(vectors[1], constants.eq) },
            unsafe { vceqq_u8(vectors[2], constants.eq) },
            unsafe { vceqq_u8(vectors[3], constants.eq) },
        ];
        let crlf = [
            unsafe {
                vorrq_u8(
                    vceqq_u8(vectors[0], constants.cr),
                    vceqq_u8(vectors[0], constants.lf),
                )
            },
            unsafe {
                vorrq_u8(
                    vceqq_u8(vectors[1], constants.cr),
                    vceqq_u8(vectors[1], constants.lf),
                )
            },
            unsafe {
                vorrq_u8(
                    vceqq_u8(vectors[2], constants.cr),
                    vceqq_u8(vectors[2], constants.lf),
                )
            },
            unsafe {
                vorrq_u8(
                    vceqq_u8(vectors[3], constants.cr),
                    vceqq_u8(vectors[3], constants.lf),
                )
            },
        ];
        if unsafe { neon64_compare_mask64(crlf, constants.bit_weights) } != 0 {
            *dst = dst_start;
            return Ok(None);
        }
        let eq = unsafe { neon64_compare_mask64(eq_vecs, constants.bit_weights) };
        let fixed_eq = fix_eq_mask(eq, (eq << 1) | esc_first);
        let escaped = (fixed_eq << 1) | esc_first;
        let skip = fixed_eq;

        if skip == 0 && escaped == 0 {
            unsafe {
                vst1q_u8(
                    output.as_mut_ptr().add(*dst),
                    vsubq_u8(vectors[0], constants.normal_offset),
                );
                vst1q_u8(
                    output.as_mut_ptr().add(*dst + 16),
                    vsubq_u8(vectors[1], constants.normal_offset),
                );
                vst1q_u8(
                    output.as_mut_ptr().add(*dst + 32),
                    vsubq_u8(vectors[2], constants.normal_offset),
                );
                vst1q_u8(
                    output.as_mut_ptr().add(*dst + 48),
                    vsubq_u8(vectors[3], constants.normal_offset),
                );
            }
            *dst += WIDTH;
        } else {
            let decoded = if esc_first == 0 && eq & (eq << 1) == 0 {
                // No adjacent '=' and no carried-in escape: escaped positions
                // are exactly the '=' compares shifted one lane, so the
                // offset select never leaves the vector domain (same shortcut
                // as the span block).
                let zero = unsafe { vdupq_n_u8(0) };
                let sel_a = unsafe { vextq_u8::<15>(zero, eq_vecs[0]) };
                let sel_b = unsafe { vextq_u8::<15>(eq_vecs[0], eq_vecs[1]) };
                let sel_c = unsafe { vextq_u8::<15>(eq_vecs[1], eq_vecs[2]) };
                let sel_d = unsafe { vextq_u8::<15>(eq_vecs[2], eq_vecs[3]) };
                [
                    unsafe {
                        vsubq_u8(
                            vectors[0],
                            vbslq_u8(sel_a, constants.escaped_offset, constants.normal_offset),
                        )
                    },
                    unsafe {
                        vsubq_u8(
                            vectors[1],
                            vbslq_u8(sel_b, constants.escaped_offset, constants.normal_offset),
                        )
                    },
                    unsafe {
                        vsubq_u8(
                            vectors[2],
                            vbslq_u8(sel_c, constants.escaped_offset, constants.normal_offset),
                        )
                    },
                    unsafe {
                        vsubq_u8(
                            vectors[3],
                            vbslq_u8(sel_d, constants.escaped_offset, constants.normal_offset),
                        )
                    },
                ]
            } else {
                unsafe { neon_decode_with_escape_mask(vectors, escaped, constants) }
            };
            let keeps = per_group_keeps(skip);
            unsafe {
                compact_store_16(
                    decoded[0],
                    (skip & 0xffff) as u16,
                    keeps.0,
                    ctx.table,
                    output,
                    dst,
                );
                compact_store_16(
                    decoded[1],
                    ((skip >> 16) & 0xffff) as u16,
                    keeps.1,
                    ctx.table,
                    output,
                    dst,
                );
                compact_store_16(
                    decoded[2],
                    ((skip >> 32) & 0xffff) as u16,
                    keeps.2,
                    ctx.table,
                    output,
                    dst,
                );
                compact_store_16(
                    decoded[3],
                    ((skip >> 48) & 0xffff) as u16,
                    keeps.3,
                    ctx.table,
                    output,
                    dst,
                );
            }
        }

        esc_first = (fixed_eq & LAST != 0) as u64;
    }

    debug_assert_eq!(esc_first, 0);
    state.state = DecoderState::CrLf;
    Ok(Some(line_length + 2))
}

#[cfg(target_arch = "aarch64")]
#[inline(always)]
pub(super) unsafe fn decode_neon64_span_block(
    input: &[u8],
    src: &mut usize,
    output: &mut [u8],
    dst: &mut usize,
    state: &mut KernelState,
    ctx: &Neon64Ctx<'_>,
) -> Result<SpanBlockOutcome, YencError> {
    use std::arch::aarch64::*;

    let dot_unstuffing = ctx.dot_unstuffing;
    let search_end = ctx.search_end;
    let constants = &ctx.constants;
    let table = ctx.table;

    let block_src = *src;
    debug_assert!(input.len().saturating_sub(block_src) > 64);
    debug_assert!(output.len().saturating_sub(*dst) >= 64);

    // Escape carried in from the previous window's trailing '=' (the escFirst
    // bit): bit 0 of this window is the escaped partner byte.
    let esc_first = matches!(state.state, DecoderState::Eq | DecoderState::CrLfEq);
    if esc_first
        && search_end
        && dot_unstuffing
        && state.state == DecoderState::CrLfEq
        && input[block_src] == b'y'
    {
        // Line-start "=y…" control candidate; the scalar machine resolves it.
        return Ok(SpanBlockOutcome::ScalarThrough(block_src));
    }

    // A line-start dot at the window's first byte is invisible to the
    // specials gate below; resolve its lookahead here. Terminator/control
    // shapes go to the scalar state machine, a plain stuffed dot is recorded
    // for the vector paths.
    let dot0 = dot_unstuffing && state.state == DecoderState::CrLf && input[block_src] == b'.';
    if dot0 {
        let next = input[block_src + 1];
        if next == b'\r' || next == b'\n' || next == b'=' {
            return Ok(SpanBlockOutcome::ScalarThrough(block_src));
        }
    }

    let a = unsafe { vld1q_u8(input.as_ptr().add(block_src)) };
    let b = unsafe { vld1q_u8(input.as_ptr().add(block_src + 16)) };
    let c = unsafe { vld1q_u8(input.as_ptr().add(block_src + 32)) };
    let d = unsafe { vld1q_u8(input.as_ptr().add(block_src + 48)) };
    let eq_a = unsafe { vceqq_u8(a, constants.eq) };
    let eq_b = unsafe { vceqq_u8(b, constants.eq) };
    let eq_c = unsafe { vceqq_u8(c, constants.eq) };
    let eq_d = unsafe { vceqq_u8(d, constants.eq) };
    // One table lookup folds the '\r'/'\n' compares into the '=' compare, so
    // "does this window contain any special byte?" costs a single reduce.
    let cmp_a = unsafe { vqtbx1q_u8(eq_a, constants.crlf_table, a) };
    let cmp_b = unsafe { vqtbx1q_u8(eq_b, constants.crlf_table, b) };
    let cmp_c = unsafe { vqtbx1q_u8(eq_c, constants.crlf_table, c) };
    let cmp_d = unsafe { vqtbx1q_u8(eq_d, constants.crlf_table, d) };
    let any = unsafe { vorrq_u8(vorrq_u8(cmp_a, cmp_b), vorrq_u8(cmp_c, cmp_d)) };
    let has_specials = unsafe { vmaxvq_u8(any) } != 0;

    if !has_specials && !dot0 && !esc_first {
        unsafe {
            vst1q_u8(
                output.as_mut_ptr().add(*dst),
                vsubq_u8(a, constants.normal_offset),
            );
            vst1q_u8(
                output.as_mut_ptr().add(*dst + 16),
                vsubq_u8(b, constants.normal_offset),
            );
            vst1q_u8(
                output.as_mut_ptr().add(*dst + 32),
                vsubq_u8(c, constants.normal_offset),
            );
            vst1q_u8(
                output.as_mut_ptr().add(*dst + 48),
                vsubq_u8(d, constants.normal_offset),
            );
        }
        *src += 64;
        *dst += 64;
        state.state = DecoderState::None;
        return Ok(SpanBlockOutcome::Consumed);
    }

    // Fold the specials mask and the '=' mask in one combined reduction:
    // lane 0 of `merged` holds the specials bits, lane 1 the '=' bits.
    let (mask, eq) = if has_specials {
        let merged = unsafe {
            neon64_addp(
                neon64_addp(
                    neon64_addp(
                        vandq_u8(cmp_a, constants.bit_weights),
                        vandq_u8(cmp_b, constants.bit_weights),
                    ),
                    neon64_addp(
                        vandq_u8(cmp_c, constants.bit_weights),
                        vandq_u8(cmp_d, constants.bit_weights),
                    ),
                ),
                neon64_addp(
                    neon64_addp(
                        vandq_u8(eq_a, constants.bit_weights),
                        vandq_u8(eq_b, constants.bit_weights),
                    ),
                    neon64_addp(
                        vandq_u8(eq_c, constants.bit_weights),
                        vandq_u8(eq_d, constants.bit_weights),
                    ),
                ),
            )
        };
        (
            unsafe { vgetq_lane_u64::<0>(vreinterpretq_u64_u8(merged)) },
            unsafe { vgetq_lane_u64::<1>(vreinterpretq_u64_u8(merged)) },
        )
    } else {
        (0, 0)
    };

    let esc_first = esc_first as u64;
    let fixed_eq = fix_eq_mask(eq, (eq << 1) | esc_first);
    let escaped = (fixed_eq << 1) | esc_first;

    let entry_line_start = (state.state == DecoderState::CrLf) as u64;
    let (raw_cr, escaped_cr, raw_breaks, crlf, line_start, dot_start);
    if mask == eq {
        // No line breaks in the window; the only possible line start (and
        // stripped dot) is at bit 0, carried in through the entry state.
        raw_cr = 0;
        escaped_cr = 0;
        raw_breaks = 0;
        crlf = 0;
        line_start = entry_line_start;
        dot_start = dot0 as u64;
    } else {
        // Breaks present: fold '\r' and '.' the same combined way and derive
        // '\n' from the specials mask.
        let cr_a = unsafe { vceqq_u8(a, constants.cr) };
        let cr_b = unsafe { vceqq_u8(b, constants.cr) };
        let cr_c = unsafe { vceqq_u8(c, constants.cr) };
        let cr_d = unsafe { vceqq_u8(d, constants.cr) };
        let dot_a = unsafe { vceqq_u8(a, constants.dot) };
        let dot_b = unsafe { vceqq_u8(b, constants.dot) };
        let dot_c = unsafe { vceqq_u8(c, constants.dot) };
        let dot_d = unsafe { vceqq_u8(d, constants.dot) };
        let merged = unsafe {
            neon64_addp(
                neon64_addp(
                    neon64_addp(
                        vandq_u8(cr_a, constants.bit_weights),
                        vandq_u8(cr_b, constants.bit_weights),
                    ),
                    neon64_addp(
                        vandq_u8(cr_c, constants.bit_weights),
                        vandq_u8(cr_d, constants.bit_weights),
                    ),
                ),
                neon64_addp(
                    neon64_addp(
                        vandq_u8(dot_a, constants.bit_weights),
                        vandq_u8(dot_b, constants.bit_weights),
                    ),
                    neon64_addp(
                        vandq_u8(dot_c, constants.bit_weights),
                        vandq_u8(dot_d, constants.bit_weights),
                    ),
                ),
            )
        };
        let cr = unsafe { vgetq_lane_u64::<0>(vreinterpretq_u64_u8(merged)) };
        let dot_mask = unsafe { vgetq_lane_u64::<1>(vreinterpretq_u64_u8(merged)) };
        let lf = mask & !eq & !cr;
        raw_cr = cr & !escaped;
        escaped_cr = cr & escaped;
        let raw_lf = lf & !escaped;
        raw_breaks = raw_cr | raw_lf;
        // NNTP line boundaries exist in the raw stream even when yEnc escaped
        // the '\r' (the scalar machine re-enters Cr after an escaped CR when
        // dot-unstuffing), so pair detection uses the unmasked '\r' bits.
        let pair_cr = if dot_unstuffing { cr } else { raw_cr };
        crlf = pair_cr & (lf >> 1);
        line_start = entry_line_start | (crlf << 2);
        dot_start = if dot_unstuffing {
            (dot_mask & !escaped & line_start) | dot0 as u64
        } else {
            0
        };
    }

    // '=' at a line start is a potential control line ("=y…"). Confirm with a
    // one-byte lookahead and fall back only for a real control line (once per
    // article, at the =yend trailer).
    if search_end && dot_unstuffing {
        let mut line_start_eq = fixed_eq & line_start;
        while line_start_eq != 0 {
            let bit = line_start_eq.trailing_zeros() as usize;
            if input[block_src + bit + 1] == b'y' {
                return Ok(SpanBlockOutcome::ScalarThrough(block_src + bit));
            }
            line_start_eq &= line_start_eq - 1;
        }
    }

    if dot_start != 0 {
        // A line-start dot immediately before a break or '=' needs
        // terminator/control lookahead; hand it to the scalar state machine.
        let hazards = dot_start & ((raw_breaks >> 1) | (eq >> 1));
        if hazards != 0 {
            return Ok(SpanBlockOutcome::ScalarThrough(
                block_src + hazards.trailing_zeros() as usize,
            ));
        }
    }

    let skip = fixed_eq | raw_breaks | dot_start;

    let decoded = if escaped == 0 {
        [
            unsafe { vsubq_u8(a, constants.normal_offset) },
            unsafe { vsubq_u8(b, constants.normal_offset) },
            unsafe { vsubq_u8(c, constants.normal_offset) },
            unsafe { vsubq_u8(d, constants.normal_offset) },
        ]
    } else if esc_first == 0 && eq & (eq << 1) == 0 {
        // No adjacent '=' and no carried-in escape: escaped positions are
        // exactly the '=' compares shifted one lane, so the offset select
        // never leaves the vector domain (the shortcut path).
        let zero = unsafe { vdupq_n_u8(0) };
        let sel_a = unsafe { vextq_u8::<15>(zero, eq_a) };
        let sel_b = unsafe { vextq_u8::<15>(eq_a, eq_b) };
        let sel_c = unsafe { vextq_u8::<15>(eq_b, eq_c) };
        let sel_d = unsafe { vextq_u8::<15>(eq_c, eq_d) };
        [
            unsafe {
                vsubq_u8(
                    a,
                    vbslq_u8(sel_a, constants.escaped_offset, constants.normal_offset),
                )
            },
            unsafe {
                vsubq_u8(
                    b,
                    vbslq_u8(sel_b, constants.escaped_offset, constants.normal_offset),
                )
            },
            unsafe {
                vsubq_u8(
                    c,
                    vbslq_u8(sel_c, constants.escaped_offset, constants.normal_offset),
                )
            },
            unsafe {
                vsubq_u8(
                    d,
                    vbslq_u8(sel_d, constants.escaped_offset, constants.normal_offset),
                )
            },
        ]
    } else {
        // Invalid '=' chains ("==", "==="): expand the chain-resolved mask
        // through the table path.
        unsafe { neon_decode_with_escape_mask([a, b, c, d], escaped, constants) }
    };

    let keeps = per_group_keeps(skip);
    unsafe {
        compact_store_16(
            decoded[0],
            (skip & 0xffff) as u16,
            keeps.0,
            table,
            output,
            dst,
        );
        compact_store_16(
            decoded[1],
            ((skip >> 16) & 0xffff) as u16,
            keeps.1,
            table,
            output,
            dst,
        );
        compact_store_16(
            decoded[2],
            ((skip >> 32) & 0xffff) as u16,
            keeps.2,
            table,
            output,
            dst,
        );
        compact_store_16(
            decoded[3],
            ((skip >> 48) & 0xffff) as u16,
            keeps.3,
            table,
            output,
            dst,
        );
    }

    let mut next_state = final_state_after_block(raw_breaks, raw_cr, crlf << 1, !skip);
    if fixed_eq & (1 << 63) != 0 {
        // Escape at the window's last byte: its partner is in the next
        // window; carry through the state machine (the escFirst bit).
        next_state = if dot_unstuffing && line_start & (1 << 63) != 0 {
            DecoderState::CrLfEq
        } else {
            DecoderState::Eq
        };
    } else if dot_start & (1 << 63) != 0 {
        // Line-start dot at the last byte: it is stripped either way; the
        // state machine resolves terminator vs stuffed data on the next byte.
        next_state = DecoderState::CrLfDot;
    } else if dot_unstuffing && escaped_cr & (1 << 63) != 0 {
        // Escaped CR at the last byte still opens an NNTP line boundary.
        next_state = DecoderState::Cr;
    }
    state.state = next_state;
    *src += 64;
    Ok(SpanBlockOutcome::Consumed)
}

#[cfg(target_arch = "aarch64")]
// NEON64 maskEqTemp/vqtbl escaped-byte offset path.
#[inline(always)]
pub(super) unsafe fn neon_decode_with_escape_mask(
    vectors: [std::arch::aarch64::uint8x16_t; 4],
    escaped: u64,
    constants: &Neon64Constants,
) -> [std::arch::aarch64::uint8x16_t; 4] {
    use std::arch::aarch64::*;

    let mut mask = unsafe { vreinterpretq_u8_u64(vdupq_n_u64(escaped)) };
    let mask_a = unsafe { vtstq_u8(vqtbl1q_u8(mask, constants.selector), constants.bit_weights) };
    mask = unsafe { vextq_u8::<2>(mask, mask) };
    let mask_b = unsafe { vtstq_u8(vqtbl1q_u8(mask, constants.selector), constants.bit_weights) };
    mask = unsafe { vextq_u8::<2>(mask, mask) };
    let mask_c = unsafe { vtstq_u8(vqtbl1q_u8(mask, constants.selector), constants.bit_weights) };
    mask = unsafe { vextq_u8::<2>(mask, mask) };
    let mask_d = unsafe { vtstq_u8(vqtbl1q_u8(mask, constants.selector), constants.bit_weights) };

    [
        unsafe {
            vsubq_u8(
                vectors[0],
                vbslq_u8(mask_a, constants.escaped_offset, constants.normal_offset),
            )
        },
        unsafe {
            vsubq_u8(
                vectors[1],
                vbslq_u8(mask_b, constants.escaped_offset, constants.normal_offset),
            )
        },
        unsafe {
            vsubq_u8(
                vectors[2],
                vbslq_u8(mask_c, constants.escaped_offset, constants.normal_offset),
            )
        },
        unsafe {
            vsubq_u8(
                vectors[3],
                vbslq_u8(mask_d, constants.escaped_offset, constants.normal_offset),
            )
        },
    ]
}

#[cfg(target_arch = "aarch64")]
#[inline(always)]
pub(super) unsafe fn compact_store_16(
    decoded: std::arch::aarch64::uint8x16_t,
    skip_mask: u16,
    keep: usize,
    table: &[[u8; 16]; 32768],
    output: &mut [u8],
    dst: &mut usize,
) {
    use std::arch::aarch64::*;

    // The caller guarantees 64 spare output bytes per block, so each of the
    // four stores can write a full 16-byte vector; bytes past `keep` are
    // overwritten by the next store.
    debug_assert!(output.len().saturating_sub(*dst) >= 16);
    debug_assert_eq!(keep, 16 - skip_mask.count_ones() as usize);
    let shuffle = unsafe { vld1q_u8(table[(skip_mask & 0x7fff) as usize].as_ptr()) };
    let packed = unsafe { vqtbl1q_u8(decoded, shuffle) };
    unsafe { vst1q_u8(output.as_mut_ptr().add(*dst), packed) };
    *dst += keep;
}

// [`compact_store_16`] against a running output pointer instead of a
// `(&mut [u8], &mut usize)` pair, returning the advanced cursor.
//
// Same store, same LUT row, same overwrite-ahead contract — the caller still
// guarantees 64 spare output bytes per window. The pair form makes LLVM
// re-derive `base + index` for every one of the four lane stores; the pointer
// form carries one register through, which is the shape the oracle uses
// (`p += counts & 0xff`, decoder_neon64.cc:396-419).
#[cfg(target_arch = "aarch64")]
#[inline(always)]
pub(super) unsafe fn compact_store_16_at(
    decoded: std::arch::aarch64::uint8x16_t,
    skip_mask: u16,
    keep: usize,
    table: &[[u8; 16]; 32768],
    out: *mut u8,
) -> *mut u8 {
    use std::arch::aarch64::*;

    debug_assert_eq!(keep, 16 - skip_mask.count_ones() as usize);
    let shuffle = unsafe { vld1q_u8(table[(skip_mask & 0x7fff) as usize].as_ptr()) };
    let packed = unsafe { vqtbl1q_u8(decoded, shuffle) };
    unsafe { vst1q_u8(out, packed) };
    unsafe { out.add(keep) }
}

// NEON implementation for aarch64: process 16 bytes at a time.
#[cfg(target_arch = "aarch64")]
pub(super) unsafe fn decode_normal_run_neon(
    input: &[u8],
    start: usize,
    output: &mut [u8],
    dst_start: usize,
) -> (usize, usize) {
    use std::arch::aarch64::*;

    let mut src = start;
    let mut dst = dst_start;

    unsafe {
        let special_eq = vdupq_n_u8(b'=');
        let special_cr = vdupq_n_u8(b'\r');
        let special_lf = vdupq_n_u8(b'\n');
        let sub42 = vdupq_n_u8(42u8.wrapping_neg());

        while src + 16 <= input.len() && dst + 16 <= output.len() {
            let chunk = vld1q_u8(input.as_ptr().add(src));

            let eq_mask = vceqq_u8(chunk, special_eq);
            let cr_mask = vceqq_u8(chunk, special_cr);
            let lf_mask = vceqq_u8(chunk, special_lf);
            let any_special = vorrq_u8(vorrq_u8(eq_mask, cr_mask), lf_mask);

            let max_val = vmaxvq_u8(any_special);
            if max_val != 0 {
                let mask64 = vreinterpretq_u64_u8(any_special);
                let low = vgetq_lane_u64(mask64, 0);
                let high = vgetq_lane_u64(mask64, 1);
                let count = if low != 0 {
                    (low.trailing_zeros() / 8) as usize
                } else {
                    8 + (high.trailing_zeros() / 8) as usize
                };

                if count > 0 {
                    let decoded = vaddq_u8(chunk, sub42);
                    let mut tmp = [0u8; 16];
                    vst1q_u8(tmp.as_mut_ptr(), decoded);
                    output[dst..dst + count].copy_from_slice(&tmp[..count]);
                    src += count;
                    dst += count;
                }
                break;
            }

            let decoded = vaddq_u8(chunk, sub42);
            vst1q_u8(output.as_mut_ptr().add(dst), decoded);
            src += 16;
            dst += 16;
        }
    }

    let (extra_src, extra_dst) = decode_normal_run_scalar(input, src, output, dst);
    (src - start + extra_src, dst - dst_start + extra_dst)
}

// The window kernel against the scalar machine, at the boundaries this file
// sets: the span rounded up to whole windows (so every length from the first
// one the kernel takes reaches the drain with 4..=67 bytes), the one-candidate
// end probe with an end sequence at every byte of a window, and windows that
// hold two candidates.
#[cfg(all(test, target_arch = "aarch64"))]
mod window_boundary_tests {
    use super::*;

    fn run(
        input: &[u8],
        start: DecoderState,
        search_end: bool,
        neon: bool,
    ) -> (Result<KernelOutcome, YencError>, Vec<u8>, KernelState) {
        let mut output = vec![0u8; input.len() + 64];
        let mut state = KernelState {
            state: start,
            ..KernelState::body()
        };
        let out = if neon {
            unsafe { decode_kernel_neon(input, &mut output, &mut state, true, true, search_end) }
        } else {
            decode_kernel_scalar(input, &mut output, &mut state, true, true, search_end)
        };
        if let Ok(o) = &out {
            output.truncate(o.written);
        }
        (out, output, state)
    }

    fn assert_same(input: &[u8], what: &str) {
        for start in [DecoderState::CrLf, DecoderState::None] {
            for search_end in [false, true] {
                let (no, nb, ns) = run(input, start, search_end, true);
                let (so, sb, ss) = run(input, start, search_end, false);
                assert_eq!(
                    format!("{no:?}"),
                    format!("{so:?}"),
                    "{what} {start:?} end={search_end}"
                );
                assert_eq!(nb, sb, "{what} {start:?} end={search_end}");
                assert_eq!(ns, ss, "{what} {start:?} end={search_end}");
            }
        }
    }

    // A body that cycles plain bytes, escapes and line breaks, so lengths
    // and offsets land on every byte class.
    fn body(len: usize, seed: u8) -> Vec<u8> {
        const PIECES: [&[u8]; 6] = [b"abc", b"=}", b"\r\n", b"=J", b"xyz0", b"\r\n=@"];
        let mut out = Vec::with_capacity(len + 8);
        let mut k = seed as usize;
        while out.len() < len {
            out.extend_from_slice(PIECES[k % PIECES.len()]);
            k = k.wrapping_mul(7).wrapping_add(3);
        }
        out.truncate(len);
        out
    }

    #[test]
    fn every_length_around_the_first_windows_matches_scalar() {
        for len in 120..=340 {
            for seed in 0..6 {
                assert_same(&body(len, seed), &format!("len {len} seed {seed}"));
            }
        }
    }

    #[test]
    fn end_sequence_at_every_offset_matches_scalar() {
        for trailer in [&b"\r\n=yend\r\n"[..], b"\r\n.\r\n", b"\r\n.=yend"] {
            for at in 0..200 {
                let mut input = vec![b'q'; at];
                input.extend_from_slice(trailer);
                input.extend_from_slice(&[b'z'; 140]);
                assert_same(&input, &format!("{trailer:?} at {at}"));
            }
        }
    }

    // Near-misses of `\r\n=y` across a window boundary: each sets a tail
    // tag that the next window (or the exit) must reject, and a real end
    // right after one must still be found.
    #[test]
    fn tail_near_misses_across_a_boundary_match_scalar() {
        let shapes: [&[u8]; 9] = [
            b"\r\n=A",
            b"\r\nA",
            b"\rA",
            b"\n\n=y",
            b"\r\r=y",
            b"\n\r=y",
            b"==\r\n=y",
            b"=\r\n=y",
            b"\r\n\r\n=y",
        ];
        for shape in shapes {
            for at in 110..200 {
                for tail in [&b""[..], b"\r\n=yend"] {
                    let mut input = vec![b'q'; at];
                    input.extend_from_slice(shape);
                    input.extend_from_slice(tail);
                    input.extend_from_slice(&[b'z'; 3]);
                    assert_same(&input, &format!("{shape:?} at {at} tail {tail:?}"));
                    input.extend_from_slice(&[b'z'; 140]);
                    assert_same(&input, &format!("{shape:?} at {at} tail {tail:?} long"));
                }
            }
        }
    }

    // Line-start escapes (`\r\n=`) are candidates that are not ends; put
    // one or two of them in the same window as a real end, before and after
    // it, so the probe sees a miss, a hit, and a second candidate.
    #[test]
    fn two_candidates_in_one_window_match_scalar() {
        for first in 0..60 {
            for gap in [4usize, 5, 9, 17, 33] {
                for real_second in [false, true] {
                    let mut input = vec![b'q'; 64 + first];
                    input.extend_from_slice(b"\r\n=A");
                    input.extend_from_slice(&vec![b'k'; gap]);
                    input.extend_from_slice(if real_second {
                        b"\r\n=yend"
                    } else {
                        b"\r\n=B__"
                    });
                    input.extend_from_slice(&[b'z'; 150]);
                    assert_same(
                        &input,
                        &format!("first {first} gap {gap} real {real_second}"),
                    );
                }
            }
        }
    }
}
