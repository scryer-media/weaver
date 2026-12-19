// NEON encode tier (32-bit ARM).
//
// The AArch64 tuned kernel's block loop (`neon::main_loop`) in assembly:
// stable Rust has no 32-bit ARM NEON intrinsics. Each 32-byte block is
// classified, its width taken from the escape count, and, while the line has
// room, written in the middle of the line: straight when it holds no escape,
// else through the same `SHUF_LUT` expansion, one 8-byte group per `vtbx`
// pair. A block the line ends in is planned as the AArch64 kernel plans it
// (the line's last byte, CRLF and the next line's first byte at the exact
// output column) and the next block starts after that first byte. The
// AArch64 kernel keeps its 32-byte grid by shifting the block's registers
// with 48-byte table lookups; `vtbl` here reaches 32 bytes at 8 lanes a time,
// and keeping the grid measured slower than restarting the block.

use super::scalar::{self, scalar_step};
use super::tables::{END_ENC, SHUF_LUT, START_ENC};

// NEON on this CPU (AT_HWCAP bit 12), read once. Other 32-bit ARM systems
// report none.
pub(crate) fn neon_available() -> bool {
    use std::sync::OnceLock;
    static NEON: OnceLock<bool> = OnceLock::new();
    *NEON.get_or_init(|| hwcap() & (1 << 12) != 0)
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn hwcap() -> u32 {
    const AT_HWCAP: std::ffi::c_ulong = 16;
    unsafe extern "C" {
        fn getauxval(kind: std::ffi::c_ulong) -> std::ffi::c_ulong;
    }
    // SAFETY: `getauxval` takes a plain number and reads no caller memory.
    unsafe { getauxval(AT_HWCAP) as u32 }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn hwcap() -> u32 {
    0
}

// The FPU state the build assembles for, restored after the kernel so its
// `.fpu neon` does not reach later code.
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

#[repr(C, align(16))]
struct Consts([u8; 32]);

// `vtbx` row for `data + 42` below 16: NUL, LF and CR escape, any other
// byte keeps the `=` compare; then the per-lane bit weights.
static CONSTS: Consts = Consts([
    255, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255, 0, 0, 255, 0, 0, //
    1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128,
]);

// Kernel arguments and results. The field offsets are part of the assembly.
#[repr(C)]
struct LoopCtx {
    // 0: next block.
    s: *const u8,
    // 4: last block start with 64 input bytes left.
    last: *const u8,
    // 8: output cursor.
    p: *mut u8,
    // 12: output column.
    c: u32,
    // 16: line size - 1.
    limit: u32,
    // 20: `SHUF_LUT`.
    shuf: *const u8,
    // 24: `END_ENC`.
    end_enc: *const u32,
    // 28: `START_ENC`.
    start_enc: *const u32,
    // 32: `CONSTS`.
    consts: *const u8,
    // 36: 0 every block done, 1 a block the planned break does not cover.
    kind: u32,
}

// The block loop. r0 ctx, r1 block, r2 last, r3 output, r4 column, r5 limit,
// r6 escape mask (bit j = byte j), r7 `SHUF_LUT`; q0/q1 the encoded block,
// q2/q3 its escapes, q8 the escape row, q9 bit weights, q10 19 (encodes to
// `=`), q11 42, q12 64.
#[unsafe(naked)]
unsafe extern "C" fn arm_encode_blocks(ctx: *mut LoopCtx) {
    core::arch::naked_asm!(
        ".fpu neon",
        "push {{r4-r11, lr}}",
        "ldr r12, [r0, #32]",
        "vld1.8 {{d16-d19}}, [r12]",
        "vmov.i8 q10, #19",
        "vmov.i8 q11, #42",
        "vmov.i8 q12, #64",
        "ldr r1, [r0, #0]",
        "ldr r2, [r0, #4]",
        "ldr r3, [r0, #8]",
        "ldr r4, [r0, #12]",
        "ldr r5, [r0, #16]",
        "ldr r7, [r0, #20]",
        "movs r12, #0",
        "str r12, [r0, #36]",
        // ---- classify a block: escapes, `+42`, `+64` on the escaped bytes
        "1:",
        "cmp r1, r2",
        "bhi 90f",
        "vld1.8 {{d0-d3}}, [r1]",
        "vceq.i8 q2, q0, q10",
        "vceq.i8 q3, q1, q10",
        "vadd.i8 q0, q0, q11",
        "vadd.i8 q1, q1, q11",
        "vtbx.8 d4, {{d16-d17}}, d0",
        "vtbx.8 d5, {{d16-d17}}, d1",
        "vtbx.8 d6, {{d16-d17}}, d2",
        "vtbx.8 d7, {{d16-d17}}, d3",
        "vand q14, q2, q12",
        "vand q15, q3, q12",
        "vadd.i8 q0, q0, q14",
        "vadd.i8 q1, q1, q15",
        // Escape mask and per-group escape counts.
        "vand q14, q2, q9",
        "vand q15, q3, q9",
        "vpadd.i8 d28, d28, d29",
        "vpadd.i8 d29, d30, d31",
        "vpadd.i8 d28, d28, d29",
        "vpadd.i8 d28, d28, d28",
        "vmov.32 r6, d28[0]",
        "vcnt.8 d29, d28",
        "vmov.32 r8, d29[0]",
        // Block width: 32 + escapes.
        "add r9, r8, r8, lsr #16",
        "add r9, r9, r9, lsr #8",
        "and r9, r9, #0xff",
        "add r9, r9, #32",
        "add r10, r4, r9",
        "cmp r10, r5",
        "bhi 20f",
        // ---- the block fits the line
        "mov r4, r10",
        "add r1, r1, #32",
        "cmp r6, #0",
        "bne 10f",
        "vst1.8 {{d0-d3}}, [r3]!",
        "b 1b",
        "10:",
        "bl 50f",
        "b 1b",
        // ---- the line ends in this block
        "20:",
        "sub r9, r5, r4",
        "cmp r9, #63",
        "bhi 80f",
        // Walk the bytes to column r - 1: r10 column, r11 escapes passed,
        // r12 byte, lr = r - 1 (-1 when the line ends at this block's first
        // byte, so the compares are signed). Whole 8-byte groups first, by
        // their escape counts (r8), while a group ends short of r - 1; r4 is
        // free until the next line's column is set below.
        "sub lr, r9, #1",
        "movs r10, #0",
        "movs r11, #0",
        "movs r12, #0",
        "29:",
        "uxtb r4, r8",
        "add r4, r4, r10",
        "add r4, r4, #8",
        "cmp r4, lr",
        "bgt 21f",
        "mov r10, r4",
        "uxtab r11, r11, r8",
        "lsr r8, r8, #8",
        "add r12, r12, #8",
        "b 29b",
        "21:",
        "cmp r10, lr",
        "bge 22f",
        "lsr r8, r6, r12",
        "and r8, r8, #1",
        "add r11, r11, r8",
        "add r10, r10, r8",
        "add r10, r10, #1",
        "add r12, r12, #1",
        "b 21b",
        // has_last (r12): column r - 1 does not hold an `=`.
        "22:",
        "cmp r10, lr",
        "bne 23f",
        "lsr r12, r6, r12",
        "and r12, r12, #1",
        "eor r12, r12, #1",
        "b 28f",
        "23:",
        "movs r12, #1",
        "28:",
        // kk (r11) = r - escapes passed; the block's middle at the cursor.
        "sub r11, r9, r11",
        "cmp r6, #0",
        "bne 24f",
        "vst1.8 {{d0-d3}}, [r3]",
        "b 25f",
        "24:",
        "vmov.32 r8, d29[0]",
        "push {{r3}}",
        "bl 50f",
        "pop {{r3}}",
        "25:",
        // Cursor at column r (r + 1 when the last column is an `=`).
        "add r3, r3, r9",
        "cmp r12, #0",
        "bne 26f",
        "add r3, r3, #1",
        "b 27f",
        // The line's last byte, `END_ENC[s[kk]]`.
        "26:",
        "ldrb r10, [r1, r11]",
        "ldr lr, [r0, #24]",
        "ldr r10, [lr, r10, lsl #2]",
        "strh r10, [r3]",
        "add r3, r3, r10, lsr #16",
        "27:",
        // CRLF, then the next line's first byte `START_ENC[s[f]]`,
        // f = kk + has_last.
        "movw r10, #0x0a0d",
        "strh r10, [r3], #2",
        "add r11, r11, r12",
        "ldrb r10, [r1, r11]",
        "ldr lr, [r0, #28]",
        "ldr r10, [lr, r10, lsl #2]",
        "strh r10, [r3]",
        "lsr r4, r10, #16",
        "add r3, r3, r4",
        "add r1, r1, r11",
        "add r1, r1, #1",
        "b 1b",
        // ---- expand the block's four 8-byte groups at the cursor
        "50:",
        "uxtb r10, r6",
        "add r10, r7, r10, lsl #4",
        "vld1.8 {{d28-d29}}, [r10]",
        "vtbx.8 d28, {{d0}}, d28",
        "vtbx.8 d29, {{d0}}, d29",
        "vst1.8 {{d28-d29}}, [r3]",
        "uxtb r10, r8",
        "add r3, r3, r10",
        "add r3, r3, #8",
        "ubfx r10, r6, #8, #8",
        "add r10, r7, r10, lsl #4",
        "vld1.8 {{d28-d29}}, [r10]",
        "vtbx.8 d28, {{d1}}, d28",
        "vtbx.8 d29, {{d1}}, d29",
        "vst1.8 {{d28-d29}}, [r3]",
        "ubfx r10, r8, #8, #8",
        "add r3, r3, r10",
        "add r3, r3, #8",
        "ubfx r10, r6, #16, #8",
        "add r10, r7, r10, lsl #4",
        "vld1.8 {{d28-d29}}, [r10]",
        "vtbx.8 d28, {{d2}}, d28",
        "vtbx.8 d29, {{d2}}, d29",
        "vst1.8 {{d28-d29}}, [r3]",
        "ubfx r10, r8, #16, #8",
        "add r3, r3, r10",
        "add r3, r3, #8",
        "lsr r10, r6, #24",
        "add r10, r7, r10, lsl #4",
        "vld1.8 {{d28-d29}}, [r10]",
        "vtbx.8 d28, {{d3}}, d28",
        "vtbx.8 d29, {{d3}}, d29",
        "vst1.8 {{d28-d29}}, [r3]",
        "lsr r10, r8, #24",
        "add r3, r3, r10",
        "add r3, r3, #8",
        "bx lr",
        // ---- hand back
        "80:",
        "movs r12, #1",
        "str r12, [r0, #36]",
        "90:",
        "str r1, [r0, #0]",
        "str r3, [r0, #8]",
        "str r4, [r0, #12]",
        "pop {{r4-r11, pc}}",
        fpu_restore!(),
    )
}

// NEON encode: rapidyenc's frame around the main loop.
//
// # Safety
//
// The `RawEncodeFn` contract in `mod.rs`; the CPU has NEON.
pub(super) unsafe fn encode_raw(
    line_size: usize,
    column: &mut usize,
    src: *const u8,
    len: usize,
    dst: *mut u8,
    is_end: bool,
) -> usize {
    // SAFETY: forwarded contract.
    unsafe {
        scalar::encode_simd_frame(
            line_size,
            column,
            src,
            len,
            dst,
            is_end,
            |ls, col, s, n, d| main_loop(ls, col, s, n, d),
        )
    }
}

// The main loop. Returns (consumed, written).
#[inline(always)]
unsafe fn main_loop(
    line_size: usize,
    column: &mut usize,
    src: *const u8,
    len: usize,
    dst: *mut u8,
) -> (usize, usize) {
    // A line of at least 64 holds the bytes after a break in the block
    // without a second break, as in the AArch64 kernel.
    if line_size < 64 || len < 64 + 3 {
        return (0, 0);
    }
    let ls = line_size as isize;
    let limit = ls - 1;
    // SAFETY, whole body: a block at `s` runs only while 64 input bytes
    // remain at `s`; it reads `s..s+32` and the edge bytes at `s+kk` and
    // `s+f` with `f <= 32`. Output: a block stores at most 72 bytes past its
    // cursor and the edge 6 past the line's end; the 64 input bytes still
    // left at `s` have a budget of at least 192 bytes.
    unsafe {
        let mut p = dst;
        let mut a = 0usize;
        let mut c = *column as isize;
        // Entry: settle into the middle of a line.
        if c == 0 {
            let e = START_ENC[*src as usize];
            p.cast::<u16>().write_unaligned(e as u16);
            p = p.add((e >> 16) as usize);
            c = (e >> 16) as isize;
            a = 1;
        }
        if c >= limit {
            scalar_step(ls, &mut c, src, &mut a, &mut p);
        }

        let last = src.add(len - 64);
        let mut ctx = LoopCtx {
            s: src.add(a),
            last,
            p,
            c: c as u32,
            limit: limit as u32,
            shuf: SHUF_LUT.as_ptr().cast(),
            end_enc: END_ENC.as_ptr(),
            start_enc: START_ENC.as_ptr(),
            consts: CONSTS.0.as_ptr(),
            kind: 0,
        };
        loop {
            arm_encode_blocks(&mut ctx);
            if ctx.kind == 0 {
                break;
            }
            // The planned break needs the line's end within the block's 64
            // columns; anything else takes 32 scalar steps.
            let mut c = ctx.c as isize;
            let mut p = ctx.p;
            let mut i = ctx.s.offset_from(src) as usize;
            let end = i + 32;
            while i < end {
                scalar_step(ls, &mut c, src, &mut i, &mut p);
            }
            ctx.s = src.add(i);
            ctx.p = p;
            ctx.c = c as u32;
        }
        *column = ctx.c as usize;
        (
            ctx.s.offset_from(src) as usize,
            ctx.p.offset_from(dst) as usize,
        )
    }
}
