// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// SIMD and lookup-table accelerated yEnc decoding.
//
// The decoder keeps the public streaming state in `decode.rs`, but normalizes it
// here so the same fast path can serve full-body and chunked decode.
//
// Line-aware SIMD yEnc decode, validated tier-by-tier against a scalar reference
// (Public Domain/CC0), especially `decoder.cc`, `decoder_common.h`,
// `decoder_avx2_base.h`, and `decoder_neon64.cc`.

use crate::decode::{DecodeState, RapidyencDecodeEnd, RapidyencDecodeState};
use crate::error::YencError;

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
type DecodeRunFn = fn(&[u8], usize, &mut [u8], usize) -> (usize, usize);

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
type DecodeKernelFn = unsafe fn(
    &[u8],
    &mut [u8],
    &mut KernelState,
    bool,
    bool,
    bool,
) -> Result<KernelOutcome, YencError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DecoderState {
    CrLf,
    Eq,
    Cr,
    None,
    CrLfDot,
    CrLfDotCr,
    CrLfEq,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DecodeEnd {
    None,
    Article,
    Control,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct KernelState {
    state: DecoderState,
    end: DecodeEnd,
    line_length: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KernelOutcome {
    pub(crate) consumed: usize,
    pub(crate) written: usize,
    pub(crate) end: RapidyencDecodeEnd,
}

#[derive(Debug, Clone, Copy)]
struct DecodeStepMode {
    dot_unstuffing: bool,
    preserve_pending: bool,
    search_end: bool,
}

impl From<DecodeEnd> for RapidyencDecodeEnd {
    fn from(end: DecodeEnd) -> Self {
        match end {
            DecodeEnd::None => Self::None,
            DecodeEnd::Article => Self::Article,
            DecodeEnd::Control => Self::Control,
        }
    }
}

impl KernelState {
    #[cfg(test)]
    fn body() -> Self {
        Self::body_with_line_length(None)
    }

    fn body_with_line_length(line_length: Option<u32>) -> Self {
        Self {
            state: DecoderState::CrLf,
            end: DecodeEnd::None,
            line_length: sanitize_line_length(line_length),
        }
    }

    fn from_decode_state(state: &DecodeState) -> Self {
        let decoder_state = if state.cr_pending && state.dot_pending {
            DecoderState::CrLfDotCr
        } else if state.cr_pending {
            DecoderState::Cr
        } else if state.escape_pending && state.at_line_start {
            DecoderState::CrLfEq
        } else if state.escape_pending {
            DecoderState::Eq
        } else if state.dot_pending {
            DecoderState::CrLfDot
        } else if state.at_line_start {
            DecoderState::CrLf
        } else {
            DecoderState::None
        };

        Self {
            state: decoder_state,
            end: DecodeEnd::None,
            line_length: state.line_length_hint,
        }
    }

    fn from_rapidyenc_state(state: RapidyencDecodeState) -> Self {
        let state = match state {
            RapidyencDecodeState::CrLf => DecoderState::CrLf,
            RapidyencDecodeState::Eq => DecoderState::Eq,
            RapidyencDecodeState::Cr => DecoderState::Cr,
            RapidyencDecodeState::None => DecoderState::None,
            RapidyencDecodeState::CrLfDot => DecoderState::CrLfDot,
            RapidyencDecodeState::CrLfDotCr => DecoderState::CrLfDotCr,
            RapidyencDecodeState::CrLfEq => DecoderState::CrLfEq,
        };
        Self {
            state,
            end: DecodeEnd::None,
            line_length: None,
        }
    }

    fn write_back(self, state: &mut DecodeState) {
        state.escape_pending = matches!(self.state, DecoderState::Eq | DecoderState::CrLfEq);
        state.dot_pending = matches!(self.state, DecoderState::CrLfDot | DecoderState::CrLfDotCr);
        state.cr_pending = matches!(self.state, DecoderState::Cr | DecoderState::CrLfDotCr);
        state.at_line_start = matches!(
            self.state,
            DecoderState::CrLf
                | DecoderState::CrLfDot
                | DecoderState::CrLfDotCr
                | DecoderState::CrLfEq
        );
        state.line_length_hint = self.line_length;
    }

    fn write_back_rapidyenc(self, state: &mut RapidyencDecodeState) {
        *state = match self.state {
            DecoderState::CrLf => RapidyencDecodeState::CrLf,
            DecoderState::Eq => RapidyencDecodeState::Eq,
            DecoderState::Cr => RapidyencDecodeState::Cr,
            DecoderState::None => RapidyencDecodeState::None,
            DecoderState::CrLfDot => RapidyencDecodeState::CrLfDot,
            DecoderState::CrLfDotCr => RapidyencDecodeState::CrLfDotCr,
            DecoderState::CrLfEq => RapidyencDecodeState::CrLfEq,
        };
    }
}

#[inline]
fn sanitize_line_length(line_length: Option<u32>) -> Option<usize> {
    line_length
        .and_then(|value| usize::try_from(value).ok())
        .filter(|&value| value > 0)
}

// Decode a complete body buffer with the SIMD-capable internal kernel.
#[cfg(test)]
pub(crate) fn decode_body_into(
    input: &[u8],
    output: &mut [u8],
    dot_unstuffing: bool,
) -> Result<usize, YencError> {
    decode_body_into_with_line_length(input, output, dot_unstuffing, None)
}

pub(crate) fn decode_body_into_with_line_length(
    input: &[u8],
    output: &mut [u8],
    dot_unstuffing: bool,
    line_length: Option<u32>,
) -> Result<usize, YencError> {
    let mut state = KernelState::body_with_line_length(line_length);
    Ok(decode_kernel(input, output, &mut state, dot_unstuffing, false, false)?.written)
}

// Input bytes decoded between CRC folds by [`decode_raw_body_until_end_crc`].
//
// A stretch's input and output together stay inside one core's share of a
// shared L2 (512 KiB where four cores share 2 MiB), and a typical article
// takes about three stretches, so the extra kernel and fold calls cost the
// cores whose private L2 already holds the output almost nothing.
const CRC_FOLD_STRETCH: usize = 256 * 1024;

// Decode a whole raw (dot-stuffed) body, stopping where the kernel's end
// detection stops (the first `=y` at a line start, or the NNTP terminator),
// with the CRC of the decoded bytes folded into `crc`.
//
// Where the bounded raw kernel exists the body is decoded in stretches of
// about [`CRC_FOLD_STRETCH`] input bytes and each stretch's output is folded
// while it is still in L2. Folding the whole output after one decode call
// reads it back from L3 or memory once an article outgrows L2, which costs
// most where L2 is shared and small.
// The stretches end on 64-byte boundaries with the kernel's lookahead still
// in view, so the result is byte-for-byte that of one whole-body call.
pub(crate) fn decode_raw_body_until_end_crc(
    input: &[u8],
    output: &mut [u8],
    line_length: Option<u32>,
    crc: &mut crate::crc::Crc32,
) -> Result<KernelOutcome, YencError> {
    decode_raw_body_until_end_crc_in(input, output, line_length, crc, CRC_FOLD_STRETCH)
}

fn decode_raw_body_until_end_crc_in(
    input: &[u8],
    output: &mut [u8],
    line_length: Option<u32>,
    crc: &mut crate::crc::Crc32,
    stretch: usize,
) -> Result<KernelOutcome, YencError> {
    let mut state = KernelState::body_with_line_length(line_length);
    let (consumed, written) = decode_raw_stretches(input, output, &mut state, crc, stretch)?;
    let outcome = if state.end == DecodeEnd::None {
        decode_kernel(
            &input[consumed..],
            &mut output[written..],
            &mut state,
            true,
            false,
            true,
        )
        .map_err(|err| shift_escape_error(err, consumed))?
    } else {
        KernelOutcome {
            consumed: 0,
            written: 0,
            end: state.end.into(),
        }
    };
    if outcome.written > 0 {
        crc.update(&output[written..written + outcome.written]);
    }
    Ok(KernelOutcome {
        consumed: consumed + outcome.consumed,
        written: written + outcome.written,
        end: outcome.end,
    })
}

// The bounded stretches of [`decode_raw_body_until_end_crc`], each folded
// into `crc`; returns the (consumed, written) cursors the tail resumes from.
#[cfg(target_arch = "x86_64")]
fn decode_raw_stretches(
    input: &[u8],
    output: &mut [u8],
    state: &mut KernelState,
    crc: &mut crate::crc::Crc32,
    stretch: usize,
) -> Result<(usize, usize), YencError> {
    // Bytes a bounded call must still see past its limit: the span's
    // lookahead reserve, with room to spare.
    const LOOKAHEAD: usize = 128;
    let (mut consumed, mut written) = (0usize, 0usize);
    if output.len() < input.len() || x86_tier() != X86Tier::Avx2 {
        return Ok((consumed, written));
    }
    let base = input.as_ptr() as usize;
    while consumed.saturating_add(stretch).saturating_add(LOOKAHEAD) <= input.len() {
        let limit = ((base + consumed + stretch) & !63) - base;
        // SAFETY: the Avx2 tier was detected on this CPU.
        let Some(outcome) = (unsafe {
            decode_raw_bounded_avx2(
                &input[consumed..],
                &mut output[written..],
                state,
                limit - consumed,
            )
        }) else {
            break;
        };
        let outcome = outcome.map_err(|err| shift_escape_error(err, consumed))?;
        crc.update(&output[written..written + outcome.written]);
        consumed += outcome.consumed;
        written += outcome.written;
        if state.end != DecodeEnd::None || outcome.consumed == 0 {
            break;
        }
    }
    Ok((consumed, written))
}

#[cfg(not(target_arch = "x86_64"))]
fn decode_raw_stretches(
    _input: &[u8],
    _output: &mut [u8],
    _state: &mut KernelState,
    _crc: &mut crate::crc::Crc32,
    _stretch: usize,
) -> Result<(usize, usize), YencError> {
    Ok((0, 0))
}

// Rebase a sliced kernel's `MalformedEscape` offset onto the whole input.
fn shift_escape_error(err: YencError, by: usize) -> YencError {
    match err {
        YencError::MalformedEscape(at) => YencError::MalformedEscape(at + by),
        other => other,
    }
}

// Decode one streaming body chunk with carry state preserved across calls.
pub(crate) fn decode_chunk_into(
    input: &[u8],
    output: &mut [u8],
    state: &mut DecodeState,
    dot_unstuffing: bool,
) -> Result<usize, YencError> {
    let mut kernel_state = KernelState::from_decode_state(state);
    let written = decode_kernel(
        input,
        output,
        &mut kernel_state,
        dot_unstuffing,
        true,
        false,
    )?
    .written;
    kernel_state.write_back(state);
    Ok(written)
}

pub(crate) fn decode_chunk_until_end_into(
    input: &[u8],
    output: &mut [u8],
    state: &mut DecodeState,
    dot_unstuffing: bool,
) -> Result<KernelOutcome, YencError> {
    let mut kernel_state = KernelState::from_decode_state(state);
    let outcome = decode_kernel(input, output, &mut kernel_state, dot_unstuffing, true, true)?;
    kernel_state.write_back(state);
    Ok(outcome)
}

// Decode a chunk carrying an explicit decoder state; `is_raw` toggles dot-unstuffing.
pub(crate) fn decode_rapidyenc_into(
    input: &[u8],
    output: &mut [u8],
    is_raw: bool,
    state: &mut RapidyencDecodeState,
) -> Result<usize, YencError> {
    if input.is_empty() {
        return Ok(0);
    }

    let initial_state = match (is_raw, *state) {
        (false, RapidyencDecodeState::Eq) => RapidyencDecodeState::Eq,
        (false, _) => RapidyencDecodeState::None,
        (
            true,
            RapidyencDecodeState::CrLfDot
            | RapidyencDecodeState::CrLfDotCr
            | RapidyencDecodeState::CrLfEq,
        ) => RapidyencDecodeState::None,
        (true, state) => state,
    };
    let suppress_pending_raw_cr =
        is_raw && initial_state == RapidyencDecodeState::Eq && matches!(input, b"\r" | b"\r\n");
    let mut kernel_state = KernelState::from_rapidyenc_state(initial_state);
    let mut written = decode_kernel(input, output, &mut kernel_state, is_raw, true, false)?.written;
    if suppress_pending_raw_cr {
        written = 0;
    }
    if is_raw {
        *state = match kernel_state.state {
            DecoderState::CrLfEq => RapidyencDecodeState::Eq,
            DecoderState::CrLfDot => RapidyencDecodeState::None,
            _ => {
                kernel_state.write_back_rapidyenc(state);
                *state
            }
        };
    } else {
        *state = if kernel_state.state == DecoderState::Eq {
            RapidyencDecodeState::Eq
        } else {
            RapidyencDecodeState::None
        };
    }
    Ok(written)
}

// Incremental decode that stops and reports at a yEnc/NNTP end marker.
pub(crate) fn decode_rapidyenc_incremental_into(
    input: &[u8],
    output: &mut [u8],
    state: &mut RapidyencDecodeState,
) -> Result<KernelOutcome, YencError> {
    let mut kernel_state = KernelState::from_rapidyenc_state(*state);
    let outcome = decode_kernel(input, output, &mut kernel_state, true, true, true)?;
    kernel_state.write_back_rapidyenc(state);
    Ok(outcome)
}

fn decode_kernel(
    input: &[u8],
    output: &mut [u8],
    state: &mut KernelState,
    dot_unstuffing: bool,
    preserve_pending: bool,
    search_end: bool,
) -> Result<KernelOutcome, YencError> {
    // The rapidyenc-derived SIMD kernels deliberately use full-width stores
    // and require destination capacity at least as large as the encoded input.
    // Keep those branch-free hot loops for callers with that headroom, while
    // preserving this crate's stronger safe-API contract for compact buffers.
    //
    // This fallback is a documented, deliberate ~10x slowdown, not a hidden
    // one: the whole-article entry points (`decode`, `decode_nntp`,
    // `decode_with_options`) reject an undersized `output` with a typed
    // `BufferTooSmall` before they ever reach here, so the only way to land on
    // this branch is to call `decode_body`/`decode_chunk` directly, whose docs
    // spell the trade-off out. See `crate::decode::max_decoded_len`.
    if output.len() < input.len() {
        return decode_kernel_scalar(
            input,
            output,
            state,
            dot_unstuffing,
            preserve_pending,
            search_end,
        );
    }

    // Exactly one of the four blocks below survives `cfg` on any given target,
    // and it is this function's tail expression there.
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        unsafe {
            dispatch_x86_decode_kernel()(
                input,
                output,
                state,
                dot_unstuffing,
                preserve_pending,
                search_end,
            )
        }
    }

    #[cfg(target_arch = "aarch64")]
    {
        unsafe {
            decode_kernel_neon(
                input,
                output,
                state,
                dot_unstuffing,
                preserve_pending,
                search_end,
            )
        }
    }

    #[cfg(target_arch = "arm")]
    {
        if arm::neon_available() {
            // SAFETY: NEON was detected, and `output` holds the input's length.
            unsafe {
                decode_kernel_neon(
                    input,
                    output,
                    state,
                    dot_unstuffing,
                    preserve_pending,
                    search_end,
                )
            }
        } else {
            decode_kernel_scalar(
                input,
                output,
                state,
                dot_unstuffing,
                preserve_pending,
                search_end,
            )
        }
    }

    #[cfg(not(any(
        target_arch = "x86",
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "arm"
    )))]
    {
        decode_kernel_scalar(
            input,
            output,
            state,
            dot_unstuffing,
            preserve_pending,
            search_end,
        )
    }
}

// The SIMD decode tier the production dispatcher selected on this host, as
// reported by [`selected_decoder_tier`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SelectedDecoderTier {
    Avx512Vbmi2,
    Avx2,
    Avx,
    Sse41,
    Ssse3,
    Sse2,
    Neon,
    Scalar,
}

impl SelectedDecoderTier {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Avx512Vbmi2 => "avx512-vbmi2",
            Self::Avx2 => "avx2",
            Self::Avx => "avx",
            Self::Sse41 => "sse4.1",
            Self::Ssse3 => "ssse3",
            Self::Sse2 => "sse2",
            Self::Neon => "neon",
            Self::Scalar => "scalar",
        }
    }
}

// The x86 decode tier this CPU dispatches to.
//
// Split out of [`dispatch_x86_decode_kernel`] so the tier decision has one
// home: the dispatcher and the [`selected_decoder_tier`] reporting surface
// read the same answer and cannot drift.
#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum X86Tier {
    #[cfg(target_arch = "x86_64")]
    Vbmi2,
    Avx2,
    Avx,
    Sse41,
    Ssse3,
    Sse2,
    Scalar,
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
fn x86_tier() -> X86Tier {
    // The AVX-512 tier is built for x86-64 only.
    #[cfg(target_arch = "x86_64")]
    if vbmi2_tier_available() {
        return X86Tier::Vbmi2;
    }
    if is_x86_feature_detected!("avx2")
        // decode_kernel_avx2's attribute already carries the BMI sets;
        // its gate must too, or a CPUID-masked host demoted out of the
        // VBMI2 arm above would land on a kernel emitting andn/popcnt
        // it never verified.
        && is_x86_feature_detected!("bmi1")
        && is_x86_feature_detected!("bmi2")
        && is_x86_feature_detected!("popcnt")
        && is_x86_feature_detected!("lzcnt")
    {
        X86Tier::Avx2
    } else if is_x86_feature_detected!("avx")
        && is_x86_feature_detected!("popcnt")
        && is_x86_feature_detected!("sse4.1")
        && is_x86_feature_detected!("ssse3")
        && !x86_prefers_ssse3_over_sse41()
        && !x86_prefers_sse2_over_ssse3()
    {
        X86Tier::Avx
    } else if is_x86_feature_detected!("sse4.1")
        && is_x86_feature_detected!("ssse3")
        && !x86_prefers_ssse3_over_sse41()
        && !x86_prefers_sse2_over_ssse3()
    {
        X86Tier::Sse41
    } else if is_x86_feature_detected!("ssse3") && !x86_prefers_sse2_over_ssse3() {
        X86Tier::Ssse3
    } else if is_x86_feature_detected!("sse2") {
        X86Tier::Sse2
    } else {
        X86Tier::Scalar
    }
}

// Return the exact SIMD tier selected by the production decoder dispatcher.
pub fn selected_decoder_tier() -> SelectedDecoderTier {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        match x86_tier() {
            #[cfg(target_arch = "x86_64")]
            X86Tier::Vbmi2 => SelectedDecoderTier::Avx512Vbmi2,
            X86Tier::Avx2 => SelectedDecoderTier::Avx2,
            X86Tier::Avx => SelectedDecoderTier::Avx,
            X86Tier::Sse41 => SelectedDecoderTier::Sse41,
            X86Tier::Ssse3 => SelectedDecoderTier::Ssse3,
            X86Tier::Sse2 => SelectedDecoderTier::Sse2,
            X86Tier::Scalar => SelectedDecoderTier::Scalar,
        }
    }

    #[cfg(target_arch = "aarch64")]
    {
        SelectedDecoderTier::Neon
    }

    #[cfg(target_arch = "arm")]
    {
        if arm::neon_available() {
            SelectedDecoderTier::Neon
        } else {
            SelectedDecoderTier::Scalar
        }
    }

    #[cfg(not(any(
        target_arch = "x86",
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "arm"
    )))]
    {
        SelectedDecoderTier::Scalar
    }
}

#[cfg(test)]
mod selected_decoder_tier_tests {
    use super::*;

    #[test]
    fn labels_are_stable_and_complete() {
        let labels = [
            SelectedDecoderTier::Avx512Vbmi2.as_str(),
            SelectedDecoderTier::Avx2.as_str(),
            SelectedDecoderTier::Avx.as_str(),
            SelectedDecoderTier::Sse41.as_str(),
            SelectedDecoderTier::Ssse3.as_str(),
            SelectedDecoderTier::Sse2.as_str(),
            SelectedDecoderTier::Neon.as_str(),
            SelectedDecoderTier::Scalar.as_str(),
        ];
        let unique = labels.into_iter().collect::<std::collections::HashSet<_>>();
        assert_eq!(unique.len(), labels.len());
        assert!(unique.contains(selected_decoder_tier().as_str()));
    }
}

// Resolve the x86 decode tier once per process, not once per call.
//
// The `is_x86_feature_detected!` chain is cheap but not free (an atomic load
// plus mask tests per feature), and the two guardrail helpers each issue a raw
// `CPUID` — a serializing instruction, and on some hypervisors a VM exit. Run
// on every `decode_kernel` call, that is once per decoded chunk. Memoized
// behind a `OnceLock` (same shape as
// [`dispatch_x86_decode_normal_run`]), it runs once and the steady state is a
// single acquire load plus an indirect call.
//
// Argument-dependent routing (the compact-output scalar fallback) stays at the
// call site — only the CPU-feature decision is cached here.
#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[inline]
fn dispatch_x86_decode_kernel() -> DecodeKernelFn {
    use std::sync::OnceLock;

    static DISPATCH: OnceLock<DecodeKernelFn> = OnceLock::new();
    *DISPATCH.get_or_init(|| match x86_tier() {
        #[cfg(target_arch = "x86_64")]
        X86Tier::Vbmi2 => decode_kernel_avx512_vbmi2 as DecodeKernelFn,
        X86Tier::Avx2 => decode_kernel_avx2 as DecodeKernelFn,
        X86Tier::Avx => decode_kernel_avx as DecodeKernelFn,
        X86Tier::Sse41 => decode_kernel_sse41 as DecodeKernelFn,
        X86Tier::Ssse3 => decode_kernel_ssse3 as DecodeKernelFn,
        X86Tier::Sse2 => decode_kernel_sse2 as DecodeKernelFn,
        X86Tier::Scalar => decode_kernel_scalar as DecodeKernelFn,
    })
}

// The complete feature set the AVX-512 VBMI2 decode tier requires.
//
// This is the single source of truth for "the VBMI2 tier is usable here": the
// dispatcher above gates on it, and the per-tier differential tests gate their
// VBMI2 legs on the same predicate, so a tier that CI thinks it exercised can
// never be one the dispatcher would have declined (or vice versa).
//
// It is wider than the AVX-512 subsets the kernels name in `#[target_feature]`
// because those kernels also compile their scalar mask math with the
// BMI/POPCNT/LZCNT sets. Every VBMI2-capable CPU has them, but the portable
// build otherwise leaves ~20% on the table versus the same build with the
// features enabled globally (measured 45.6 -> 36.6 us realshape on Zen 4).
// Detecting them keeps the unsafe contract honest rather than
// architecture-implied.
#[cfg(target_arch = "x86_64")]
pub(crate) fn vbmi2_tier_available() -> bool {
    is_x86_feature_detected!("avx512vbmi2")
        && is_x86_feature_detected!("avx512vl")
        && is_x86_feature_detected!("avx512bw")
        && is_x86_feature_detected!("avx512f")
        && is_x86_feature_detected!("avx2")
        && is_x86_feature_detected!("bmi1")
        && is_x86_feature_detected!("bmi2")
        && is_x86_feature_detected!("popcnt")
        && is_x86_feature_detected!("lzcnt")
}

// Bit hack that resolves consecutive '=' escape runs. Inlined explicitly: this
// and `final_state_after_block` are called once per 64-byte block from every
// tier kernel, so leaving them to fat LTO made the BMI-widening win a
// link-time-configuration accident rather than a property of the code.
#[cfg(any(target_arch = "x86", target_arch = "x86_64", target_arch = "aarch64"))]
#[inline]
fn fix_eq_mask(mask: u64, mask_shift1: u64) -> u64 {
    let start = mask & !mask_shift1;
    let even = 0x5555_5555_5555_5555u64;
    let odd_groups = mask.wrapping_add(start & even);
    (odd_groups ^ even) & mask
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64", target_arch = "aarch64"))]
#[inline]
fn final_state_after_block(
    raw_breaks: u64,
    raw_cr: u64,
    crlf_lf: u64,
    output_mask: u64,
) -> DecoderState {
    if raw_breaks == 0 {
        return DecoderState::None;
    }

    let last_break = 63 - raw_breaks.leading_zeros() as usize;
    let later_output_mask = if last_break == 63 {
        0
    } else {
        output_mask & (!0u64 << (last_break + 1))
    };

    if later_output_mask != 0 {
        DecoderState::None
    } else if raw_cr & (1u64 << last_break) != 0 {
        DecoderState::Cr
    } else if crlf_lf & (1u64 << last_break) != 0 {
        DecoderState::CrLf
    } else {
        DecoderState::None
    }
}

#[cfg(any(
    target_arch = "x86",
    target_arch = "x86_64",
    target_arch = "aarch64",
    target_arch = "arm"
))]
fn compact_table_16() -> &'static [[u8; 16]; 32768] {
    use std::sync::OnceLock;

    static TABLE: OnceLock<Box<[[u8; 16]; 32768]>> = OnceLock::new();
    TABLE
        .get_or_init(|| {
            let mut table = [[0x80u8; 16]; 32768];
            for (mask, row) in table.iter_mut().enumerate() {
                let mut out = 0usize;
                for lane in 0..16usize {
                    if mask & (1 << lane) == 0 {
                        row[out] = lane as u8;
                        out += 1;
                    }
                }
            }
            Box::new(table)
        })
        .as_ref()
}

#[inline]
fn write_decoded(output: &mut [u8], dst: &mut usize, byte: u8) -> Result<(), YencError> {
    if *dst >= output.len() {
        return Err(YencError::BufferTooSmall {
            needed: *dst + 1,
            available: output.len(),
        });
    }
    output[*dst] = byte;
    *dst += 1;
    Ok(())
}

// Decode a run of "normal" yEnc bytes (no special characters) by subtracting 42.
//
// Scans `input` from position `start`, decoding bytes into `output` at position
// `dst_start`. Stops at the first special character (`=`, `\r`, `\n`) or end of input.
//
// Returns `(bytes_consumed_from_input, bytes_written_to_output)`.
#[inline]
pub fn decode_normal_run(
    input: &[u8],
    start: usize,
    output: &mut [u8],
    dst_start: usize,
) -> (usize, usize) {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        return dispatch_x86_decode_normal_run()(input, start, output, dst_start);
    }

    #[cfg(target_arch = "aarch64")]
    {
        return unsafe { decode_normal_run_neon(input, start, output, dst_start) };
    }

    #[cfg(target_arch = "arm")]
    if arm::neon_available() {
        // SAFETY: NEON was detected.
        return unsafe { decode_normal_run_neon(input, start, output, dst_start) };
    }

    #[cfg(target_arch = "riscv64")]
    {
        return decode_normal_run_riscv64(input, start, output, dst_start);
    }

    #[allow(unreachable_code)]
    decode_normal_run_scalar(input, start, output, dst_start)
}

mod scalar;

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
mod x86_avx2;
#[cfg(target_arch = "x86_64")]
mod x86_avx512;
#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
mod x86_common;
#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
mod x86_sse;

#[cfg(target_arch = "aarch64")]
mod neon;

#[cfg(target_arch = "arm")]
pub(crate) mod arm;

#[cfg(test)]
mod tests;

// Per-tier entry points for decode-bench only; absent from every other build.
#[cfg(weaver_yenc_bench)]
#[doc(hidden)]
pub mod bench;
#[cfg(all(test, any(target_arch = "aarch64", target_arch = "x86_64")))]
mod dense_tests;

// Forced-tier entry points for the fuzz targets (`--cfg fuzzing`) and the
// crate's own unit tests; absent from every other build.
#[cfg(any(fuzzing, test))]
#[doc(hidden)]
pub mod fuzzing;

// Guard-page bounds and state regressions for every decode tier.
#[cfg(test)]
mod bounds_tests;

// Whether the AVX2 raw path runs the frozen `asm!` kernel: the build's
// `cfg(weaver_yenc_raw_asm)`, which a fuzz or test build can override.
#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn avx2_raw_asm() -> bool {
    #[cfg(any(fuzzing, test))]
    if let Some(on) = fuzzing::avx2_raw_asm_override() {
        return on;
    }
    cfg!(weaver_yenc_raw_asm)
}

#[cfg(target_arch = "arm")]
use arm::{decode_kernel_neon, decode_normal_run_neon};
#[cfg(target_arch = "aarch64")]
use neon::*;
use scalar::*;
#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
use x86_avx2::*;
#[cfg(target_arch = "x86_64")]
use x86_avx512::*;
#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
use x86_common::*;
#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
use x86_sse::*;
