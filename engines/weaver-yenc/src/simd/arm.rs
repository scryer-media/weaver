// 32-bit ARM NEON decode tier.
//
// The same flat, register-carried loop as the AArch64 raw kernel
// (`decode_kernel_neon64_raw`), over 32-byte windows (two Q registers) so
// every per-window mask is one 32-bit register. The loop is assembly: stable
// Rust has no 32-bit ARM NEON intrinsics. It serves the raw (dot-unstuffing)
// and the plain body decode alike; a plain body takes no dot arm and no end
// probe.
//
// Under end search a window that holds `\r\n=y`, `\r\n.\r\n` or `\r\n.=y`
// is handed back unconsumed, and the exit state comes from the same
// no-backtrack rule the AArch64 loop applies.

use super::*;

// NEON on this CPU, as the encoder's tier selection reads it (AT_HWCAP).
// Other 32-bit ARM systems report none and take the scalar path.
pub(crate) fn neon_available() -> bool {
    crate::encode::kernel::arm_neon_available()
}

// The FPU state the build itself assembles for, restored after each kernel
// so the `.fpu neon` a kernel selects does not reach later code.
#[cfg(target_feature = "neon")]
macro_rules! fpu_restore {
    () => {
        ".fpu neon"
    };
}
#[cfg(all(not(target_feature = "neon"), target_feature = "d32"))]
macro_rules! fpu_restore {
    () => {
        ".fpu vfpv3"
    };
}
#[cfg(all(not(target_feature = "neon"), not(target_feature = "d32")))]
macro_rules! fpu_restore {
    () => {
        ".fpu vfpv3-d16"
    };
}

const WIDTH: usize = 32;

// Kernel arguments and results, read and written by `arm_decode_span`.
// The field offsets are part of the assembly below.
#[repr(C, align(16))]
struct SpanCtx {
    // 0: carried line-start dot marker (lanes 0/1), q13 in the loop.
    nmm: [u8; 16],
    // 16: next window.
    cur: *const u8,
    // 20: end of the whole windows.
    end: *const u8,
    // 24: output cursor.
    out: *mut u8,
    // 28: escape carried into the next window (0 or 1).
    esc_first: u32,
    // 32: the 32768 x 16 compaction table.
    table: *const u8,
    // 36: bit 0 raw (dot-unstuffing), bit 1 end search.
    flags: u32,
    // 40: specials mask of the window handed back.
    mask: u32,
    // 44: 0 all windows done, 1 a window that holds an end, at `cur`.
    kind: u32,
    // 48: CR/LF tbx table, then the bit weights.
    consts: *const u8,
    // 52: 0x5555_5555, for the escape-chain fix.
    k55: u32,
}

const FLAG_RAW: u32 = 1;
const FLAG_SEARCH: u32 = 2;

#[repr(C, align(16))]
struct Consts([u8; 32]);

// tbx row: CR (13) and LF (10) -> 0xff, any byte >= 16 keeps the `=`
// compare; then the per-lane bit weights.
static CONSTS: Consts = Consts([
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0, 0, 0xff, 0, 0, //
    1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128,
]);

// Scalar `\r\n=y` test at every candidate of a window, exiting with the
// window unconsumed on a hit. A candidate at byte 30 or 31 runs into the
// next window, whose bytes the word load reads (a window may read to its
// byte 35). Candidates:
//   mask & (mask >> 1 | 1 << 31) & (eq >> 2 | 3 << 30)
// r6 mask, r7 `=` mask, r1 window; clobbers r9, r11, r12.
macro_rules! end_candidate {
    ($done:literal, $next:literal) => {
        concat!(
            "lsr r9, r6, #1\n",
            "orr r9, r9, #0x80000000\n",
            "and r9, r9, r6\n",
            "lsr r11, r7, #2\n",
            "orr r11, r11, #0xC0000000\n",
            "ands r9, r9, r11\n",
            "beq ",
            $done,
            "f\n",
            "movw r12, #0x0a0d\n",
            "movt r12, #0x793d\n",
            $next,
            ":\n",
            "rbit r11, r9\n",
            "clz r11, r11\n",
            "ldr r11, [r1, r11]\n",
            "cmp r11, r12\n",
            "beq 80f\n",
            "sub r11, r9, #1\n",
            "ands r9, r9, r11\n",
            "bne ",
            $next,
            "b\n",
            $done,
            ":\n",
        )
    };
}

// Decode whole 32-byte windows from `ctx.cur` to `ctx.end`.
//
// Registers: r0 ctx, r1 window, r2 end, r3 output, r4 carried escape,
// r5 table, r6 specials mask, r7 `=` mask, lr flags. q0/q1 the window,
// q2/q3 its `=` compares, q8 `=`, q9 CR/LF tbx row, q10 bit weights,
// q11 42, q12 106, q13 carried dot marker.
#[unsafe(naked)]
unsafe extern "C" fn arm_decode_span(ctx: *mut SpanCtx) {
    core::arch::naked_asm!(
        ".fpu neon",
        "push {{r4-r11, lr}}",
        "vpush {{d8-d15}}",
        "ldr r12, [r0, #48]",
        "vld1.8 {{d18-d21}}, [r12]",
        "vmov.i8 q8, #0x3d",
        "vmov.i8 q11, #0x2a",
        "vmov.i8 q12, #0x6a",
        "vld1.8 {{d26-d27}}, [r0]",
        "ldr r1, [r0, #16]",
        "ldr r2, [r0, #20]",
        "ldr r3, [r0, #24]",
        "ldr r4, [r0, #28]",
        "ldr r5, [r0, #32]",
        "ldr lr, [r0, #36]",
        "movs r8, #0",
        "str r8, [r0, #44]",
        "cmp r1, r2",
        "beq 90f",
        // ---- window: `=` compares, CR/LF folded in by tbx, any special?
        "1:",
        "vld1.8 {{d0-d3}}, [r1]",
        "vceq.i8 q2, q0, q8",
        "vceq.i8 q3, q1, q8",
        "vmov q4, q2",
        "vmov q5, q3",
        "vtbx.8 d8, {{d18-d19}}, d0",
        "vtbx.8 d9, {{d18-d19}}, d1",
        "vtbx.8 d10, {{d18-d19}}, d2",
        "vtbx.8 d11, {{d18-d19}}, d3",
        "vorr q4, q4, q13",
        "vorr q6, q4, q5",
        "vorr d12, d12, d13",
        "vmov r8, r9, d12",
        "orrs r8, r8, r9",
        "orrs r9, r8, r4",
        "bne 3f",
        // ---- clean window
        "vsub.i8 q0, q0, q11",
        "vsub.i8 q1, q1, q11",
        "vst1.8 {{d0-d3}}, [r3]!",
        "add r1, r1, #32",
        "cmp r1, r2",
        "bne 1b",
        "b 90f",
        // ---- no specials, escape carried in: byte 0 takes 106
        "3:",
        "cmp r8, #0",
        "bne 4f",
        "vmov q14, q11",
        "movs r9, #0x6a",
        "vmov.8 d28[0], r9",
        "vsub.i8 q0, q0, q14",
        "vsub.i8 q1, q1, q11",
        "vst1.8 {{d0-d3}}, [r3]!",
        "movs r4, #0",
        "add r1, r1, #32",
        "cmp r1, r2",
        "bne 1b",
        "b 90f",
        // ---- specials: bit-weight reduce to r6 (specials) and r7 (`=`)
        "4:",
        "vand q6, q4, q10",
        "vand q7, q5, q10",
        "vand q14, q2, q10",
        "vand q15, q3, q10",
        "vpadd.i8 d12, d12, d13",
        "vpadd.i8 d13, d14, d15",
        "vpadd.i8 d14, d28, d29",
        "vpadd.i8 d15, d30, d31",
        "vpadd.i8 d12, d12, d13",
        "vpadd.i8 d13, d14, d15",
        "vpadd.i8 d12, d12, d13",
        "vmov r6, r7, d12",
        "cmp r6, r7",
        "beq 20f",
        "tst lr, #1",
        "beq 20f",
        // ---- raw window with line breaks: can a `\r\n.` be here?
        //   dot_cand = mask & (mask >> 1 | 1 << 31) & (~(mask >> 2) | 3 << 30)
        // None: no. One: its byte +2 decides. Two or more: the vector test.
        "lsr r8, r6, #1",
        "orr r8, r8, #0x80000000",
        "and r8, r8, r6",
        "mvn r9, r6, lsr #2",
        "orr r9, r9, #0xC0000000",
        "ands r8, r8, r9",
        "beq 15f",
        "sub r9, r8, #1",
        "tst r8, r9",
        "bne 12f",
        "rbit r9, r8",
        "clz r9, r9",
        "add r9, r1, r9",
        "ldrb r9, [r9, #2]",
        "cmp r9, #0x2e",
        "bne 15f",
        // ---- vector test: `\r` at i and `.` at i + 2
        "12:",
        "vmov.i8 q4, #0x2e",
        "vmov.i8 q5, #0x0d",
        "vext.8 q14, q0, q1, #2",
        "add r9, r1, #18",
        "vld1.8 {{d30-d31}}, [r9]",
        "vceq.i8 q14, q14, q4",
        "vceq.i8 q15, q15, q4",
        "vceq.i8 q6, q0, q5",
        "vceq.i8 q7, q1, q5",
        "vand q6, q6, q14",
        "vand q7, q7, q15",
        "vorr q14, q6, q7",
        "vorr d28, d28, d29",
        "vmov r9, r10, d28",
        "orrs r9, r9, r10",
        "beq 15f",
        // ---- `\r\n.` matches (q6/q7) and their mask (r10)
        "vmov.i8 q5, #0x0a",
        "vext.8 q14, q0, q1, #1",
        "add r9, r1, #17",
        "vld1.8 {{d30-d31}}, [r9]",
        "vceq.i8 q14, q14, q5",
        "vceq.i8 q15, q15, q5",
        "vand q6, q6, q14",
        "vand q7, q7, q15",
        "vand q14, q6, q10",
        "vand q15, q7, q10",
        "vpadd.i8 d28, d28, d29",
        "vpadd.i8 d29, d30, d31",
        "vpadd.i8 d28, d28, d29",
        "vpadd.i8 d28, d28, d28",
        "vmov.32 r10, d28[0]",
        // End search: a `\r\n.` whose byte +3 is special (or past the
        // window) is tested for `\r\n.\r\n` and `\r\n.=y` by its bytes +3
        // and +4 (at most byte 35).
        "tst lr, #2",
        "beq 13f",
        "lsr r9, r6, #3",
        "orr r9, r9, #0xE0000000",
        "ands r9, r10, r9",
        "beq 23f",
        "22:",
        "rbit r11, r9",
        "clz r11, r11",
        "add r11, r1, r11",
        "ldrh r11, [r11, #3]",
        "movw r12, #0x0a0d",
        "cmp r11, r12",
        "beq 80f",
        "movw r12, #0x793d",
        "cmp r11, r12",
        "beq 80f",
        "sub r11, r9, #1",
        "ands r9, r9, r11",
        "bne 22b",
        "23:",
        end_candidate!("13", "17"),
        // Strip the stuffed dots; carry one whose `\r` is at byte 30/31.
        "orr r6, r6, r10, lsl #2",
        "vmov.i8 q14, #0",
        "vext.8 q13, q7, q14, #14",
        "b 20f",
        // ---- raw window with breaks but no stuffed dot
        "15:",
        "tst lr, #2",
        "beq 16f",
        end_candidate!("16", "18"),
        "vmov.i8 q13, #0",
        // ---- escapes: r8 = eq << 1 | carried, collision when they meet
        "20:",
        "orr r8, r4, r7, lsl #1",
        "ands r9, r7, r8",
        "bne 30f",
        // Isolated escapes: the escaped lanes are the `=` compares moved up
        // one lane; lane 0 takes 106 when an escape was carried in.
        "mov r10, r8",
        "lsl r11, r4, #6",
        "orr r11, r11, #0x2a",
        "lsr r4, r7, #31",
        "vmov.i8 q14, #0",
        "vext.8 q14, q14, q2, #15",
        "vext.8 q15, q2, q3, #15",
        "vbsl q14, q12, q11",
        "vbsl q15, q12, q11",
        "vmov.8 d28[0], r11",
        "vsub.i8 q0, q0, q14",
        "vsub.i8 q1, q1, q15",
        "b 40f",
        // `=` runs: resolve the chain, then expand the escaped bits to lanes.
        "30:",
        "ldr r12, [r0, #52]",
        "bic r9, r7, r8",
        "and r9, r9, r12",
        "add r9, r9, r7",
        "eor r9, r9, r12",
        "and r9, r9, r7",
        "orr r10, r4, r9, lsl #1",
        "lsr r4, r9, #31",
        "vmov d28, r10, r10",
        "vdup.8 d12, d28[0]",
        "vdup.8 d13, d28[1]",
        "vdup.8 d14, d28[2]",
        "vdup.8 d15, d28[3]",
        "vtst.8 q6, q6, q10",
        "vtst.8 q7, q7, q10",
        "vbsl q6, q12, q11",
        "vbsl q7, q12, q11",
        "vsub.i8 q0, q0, q6",
        "vsub.i8 q1, q1, q7",
        // ---- compaction: skip = mask & ~escaped, two 16-lane table stores
        "40:",
        "bic r10, r6, r10",
        "vmov d28, r10, r10",
        "vcnt.8 d28, d28",
        "vpaddl.u8 d28, d28",
        "vmov r11, r12, d28",
        "ubfx r8, r10, #0, #15",
        "add r8, r5, r8, lsl #4",
        "vld1.8 {{d28-d29}}, [r8]",
        "vtbl.8 d30, {{d0-d1}}, d28",
        "vtbl.8 d31, {{d0-d1}}, d29",
        "vst1.8 {{d30-d31}}, [r3]",
        "uxth r8, r11",
        "rsb r8, r8, #16",
        "add r3, r3, r8",
        "ubfx r8, r10, #16, #15",
        "add r8, r5, r8, lsl #4",
        "vld1.8 {{d28-d29}}, [r8]",
        "vtbl.8 d30, {{d2-d3}}, d28",
        "vtbl.8 d31, {{d2-d3}}, d29",
        "vst1.8 {{d30-d31}}, [r3]",
        "lsr r8, r11, #16",
        "rsb r8, r8, #16",
        "add r3, r3, r8",
        "add r1, r1, #32",
        "cmp r1, r2",
        "bne 1b",
        "b 90f",
        // ---- a window that holds an end: hand it back unconsumed
        "80:",
        "str r6, [r0, #40]",
        "movs r8, #1",
        "str r8, [r0, #44]",
        "90:",
        "str r1, [r0, #16]",
        "str r3, [r0, #24]",
        "str r4, [r0, #28]",
        "vst1.8 {{d26-d27}}, [r0]",
        "vpop {{d8-d15}}",
        "pop {{r4-r11, pc}}",
        fpu_restore!(),
    )
}

// Whether an end sequence (`\r\n=y`, `\r\n.\r\n`, `\r\n.=y`) opens at one of
// the window's 32 bytes; `win` holds the window and the 4 bytes after it.
// Checks the kernel's hand-back in debug builds.
fn window_has_end(win: &[u8]) -> bool {
    (0..WIDTH).any(|i| {
        let at = &win[i..];
        at.starts_with(b"\r\n=y") || at.starts_with(b"\r\n.\r\n") || at.starts_with(b"\r\n.=y")
    })
}

// Exit state for a window the end search stopped at: the no-backtrack rule
// of the AArch64 loop (`neon64_break_state`). `esc_first` is the carry into
// the unconsumed window; `mask` bits 0/1 are a carried line-start dot.
fn break_state(input: &[u8], src: usize, mask: u32, esc_first: u32) -> DecoderState {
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

// The 32-bit ARM NEON decode kernel. Same entry points, state machine and
// results as the AArch64 `decode_kernel_neon`.
//
// # Safety
// The CPU must have NEON ([`neon_available`]) and `output` must hold at
// least `input.len()` bytes.
pub(super) unsafe fn decode_kernel_neon(
    input: &[u8],
    output: &mut [u8],
    state: &mut KernelState,
    dot_unstuffing: bool,
    preserve_pending: bool,
    search_end: bool,
) -> Result<KernelOutcome, YencError> {
    debug_assert!(output.len() >= input.len());
    let mut src = 0usize;
    let mut dst = 0usize;
    let mode = DecodeStepMode {
        dot_unstuffing,
        preserve_pending,
        search_end,
    };

    // Head resolution under end search, as the AArch64 kernel does it: an
    // end sequence whose `\r\n` is in the previous chunk.
    if search_end && dot_unstuffing {
        while src < input.len() && state.end == DecodeEnd::None {
            let byte = input[src];
            let needs_scalar = match state.state {
                DecoderState::CrLfDot | DecoderState::CrLfDotCr | DecoderState::CrLfEq => true,
                DecoderState::CrLf => {
                    (byte == b'.' && matches!(input.get(src + 1), Some(b'\r' | b'\n' | b'=')))
                        || byte == b'='
                }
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

    // The state machine settles any state other than None, Eq, Cr or CrLf;
    // then a body of over two windows, raw or plain, takes the flat loop.
    while src < input.len()
        && !matches!(
            state.state,
            DecoderState::None | DecoderState::Eq | DecoderState::Cr | DecoderState::CrLf
        )
    {
        if !decode_scalar_step(input, &mut src, output, &mut dst, state, mode)? {
            break;
        }
    }
    if state.end == DecodeEnd::None && input.len() - src > WIDTH * 2 {
        let outcome = unsafe { decode_flat(&input[src..], &mut output[dst..], state, mode) }
            .map_err(|err| shift_escape_error(err, src))?;
        return Ok(KernelOutcome {
            consumed: src + outcome.consumed,
            written: dst + outcome.written,
            end: outcome.end,
        });
    }

    while src < input.len() && state.end == DecodeEnd::None {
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

// The flat loop over whole windows, then the scalar drain. `input.len()` is
// over two windows and the state is None, Eq, Cr or CrLf.
unsafe fn decode_flat(
    input: &[u8],
    output: &mut [u8],
    state: &mut KernelState,
    mode: DecodeStepMode,
) -> Result<KernelOutcome, YencError> {
    let raw = mode.dot_unstuffing;
    // The deepest read of a window is its byte 35 (the end test); the last
    // window starts at most at `len - 36`, and the drain sees 4..=35 bytes.
    let simd_limit = input.len().saturating_sub(WIDTH - 1 + 4);
    let span = simd_limit.div_ceil(WIDTH) * WIDTH;

    let mut nmm = [0u8; 16];
    if raw {
        match state.state {
            DecoderState::CrLf if input[0] == b'.' => nmm[0] = 1,
            DecoderState::Cr if input[0] == b'\n' && input[1] == b'.' => nmm[1] = 2,
            _ => {}
        }
    }
    let base = input.as_ptr();
    let out_base = output.as_mut_ptr();
    let mut ctx = SpanCtx {
        nmm,
        cur: base,
        end: unsafe { base.add(span) },
        out: out_base,
        esc_first: (state.state == DecoderState::Eq) as u32,
        table: compact_table_16().as_ptr() as *const u8,
        flags: 0,
        mask: 0,
        kind: 0,
        consts: CONSTS.0.as_ptr(),
        k55: 0x5555_5555,
    };
    let flags = if raw { FLAG_RAW } else { 0 }
        | if mode.search_end && raw {
            FLAG_SEARCH
        } else {
            0
        };
    ctx.flags = flags;
    // SAFETY: NEON is present (the caller's contract); every window read
    // stays below `input.len()` by the span bound above, and every store
    // below `output.len()` since output never passes input.
    unsafe { arm_decode_span(&mut ctx) };
    // A window is handed back only at an end sequence it holds.
    let broke = ctx.kind != 0;
    if broke {
        let at = ctx.cur as usize - base as usize;
        debug_assert!(window_has_end(&input[at..at + WIDTH + 4]));
        state.state = break_state(input, at, ctx.mask, ctx.esc_first);
    }

    let mut src = ctx.cur as usize - base as usize;
    let mut dst = ctx.out as usize - out_base as usize;

    // Exit state from the trailing bytes, as the AArch64 loop derives it, once
    // a window was consumed. A plain body leaves only the carried escape; the
    // drain's first bytes settle any line state.
    if !broke && src > 0 {
        let out_next_mask: u8 = if raw && src + 1 < input.len() {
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
        state.state = if ctx.esc_first != 0 {
            DecoderState::Eq
        } else if out_next_mask == 1 {
            DecoderState::CrLf
        } else if out_next_mask == 2 {
            DecoderState::Cr
        } else {
            DecoderState::None
        };
    }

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

// Decode whole 16-byte chunks while none holds `=`, CR or LF; returns the
// bytes done. r0 source, r1 destination, r2 chunks.
#[unsafe(naked)]
unsafe extern "C" fn arm_normal_run(src: *const u8, dst: *mut u8, chunks: usize) -> usize {
    core::arch::naked_asm!(
        ".fpu neon",
        "mov r3, r0",
        "movs r0, #0",
        "cmp r2, #0",
        "beq 9f",
        "vmov.i8 q8, #0x3d",
        "vmov.i8 q9, #0x0d",
        "vmov.i8 q10, #0x0a",
        "vmov.i8 q11, #0x2a",
        "1:",
        "vld1.8 {{d0-d1}}, [r3]!",
        "vceq.i8 q1, q0, q8",
        "vceq.i8 q2, q0, q9",
        "vceq.i8 q3, q0, q10",
        "vorr q1, q1, q2",
        "vorr q1, q1, q3",
        "vorr d2, d2, d3",
        "vpmax.u8 d2, d2, d2",
        "vmov.32 r12, d2[0]",
        "cmp r12, #0",
        "bne 9f",
        "vsub.i8 q0, q0, q11",
        "vst1.8 {{d0-d1}}, [r1]!",
        "add r0, r0, #16",
        "subs r2, r2, #1",
        "bne 1b",
        "9:",
        "bx lr",
        fpu_restore!(),
    )
}

// `decode_normal_run` on NEON: clean 16-byte chunks in the loop above, the
// chunk with the special byte and the tail in the scalar run.
//
// # Safety
// The CPU must have NEON ([`neon_available`]).
pub(super) unsafe fn decode_normal_run_neon(
    input: &[u8],
    start: usize,
    output: &mut [u8],
    dst_start: usize,
) -> (usize, usize) {
    let room = input
        .len()
        .saturating_sub(start)
        .min(output.len().saturating_sub(dst_start));
    // SAFETY: NEON is present; `room / 16` chunks fit both buffers.
    let done = unsafe {
        arm_normal_run(
            input.as_ptr().add(start),
            output.as_mut_ptr().add(dst_start),
            room / 16,
        )
    };
    let (extra_src, extra_dst) =
        decode_normal_run_scalar(input, start + done, output, dst_start + done);
    (done + extra_src, done + extra_dst)
}
