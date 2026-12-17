// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::decode::DecodeState;

fn scalar_body_with_state(
    input: &[u8],
    initial_state: DecoderState,
    dot_unstuffing: bool,
) -> (Vec<u8>, KernelState) {
    let mut output = vec![0u8; input.len() + 64];
    let mut state = KernelState {
        state: initial_state,
        ..KernelState::body()
    };
    let outcome =
        decode_kernel_scalar(input, &mut output, &mut state, dot_unstuffing, false, true).unwrap();
    output.truncate(outcome.written);
    (output, state)
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
unsafe fn sse2_block_with_state(
    input: &[u8],
    initial_state: DecoderState,
    dot_unstuffing: bool,
) -> Option<(Vec<u8>, KernelState)> {
    let mut output = vec![0u8; input.len() + 64];
    let mut dst = 0usize;
    let mut state = KernelState {
        state: initial_state,
        ..KernelState::body()
    };
    let consumed = unsafe {
        try_decode_sse2_block(
            input,
            0,
            &mut output,
            &mut dst,
            &mut state,
            dot_unstuffing,
            true,
        )
        .unwrap()
    }
    .expect("sse2 block should consume");
    assert_eq!(consumed, 64);
    output.truncate(dst);
    Some((output, state))
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
unsafe fn ssse3_block_with_state(
    input: &[u8],
    initial_state: DecoderState,
    dot_unstuffing: bool,
) -> Option<(Vec<u8>, KernelState)> {
    if !is_x86_feature_detected!("ssse3") {
        return None;
    }

    let mut output = vec![0u8; input.len() + 64];
    let mut dst = 0usize;
    let mut state = KernelState {
        state: initial_state,
        ..KernelState::body()
    };
    let consumed = unsafe {
        try_decode_ssse3_block(
            input,
            0,
            &mut output,
            &mut dst,
            &mut state,
            dot_unstuffing,
            true,
        )
        .unwrap()
    }
    .expect("ssse3 block should consume");
    assert_eq!(consumed, 64);
    output.truncate(dst);
    Some((output, state))
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
unsafe fn sse41_block_with_state(
    input: &[u8],
    initial_state: DecoderState,
    dot_unstuffing: bool,
) -> Option<(Vec<u8>, KernelState)> {
    if !(is_x86_feature_detected!("sse4.1") && is_x86_feature_detected!("ssse3")) {
        return None;
    }

    let mut output = vec![0u8; input.len() + 64];
    let mut dst = 0usize;
    let mut state = KernelState {
        state: initial_state,
        ..KernelState::body()
    };
    let consumed = unsafe {
        try_decode_sse41_block(
            input,
            0,
            &mut output,
            &mut dst,
            &mut state,
            dot_unstuffing,
            true,
        )
        .unwrap()
    }
    .expect("sse4.1 block should consume");
    assert_eq!(consumed, 64);
    output.truncate(dst);
    Some((output, state))
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
unsafe fn avx_block_with_state(
    input: &[u8],
    initial_state: DecoderState,
    dot_unstuffing: bool,
) -> Option<(Vec<u8>, KernelState)> {
    if !(is_x86_feature_detected!("avx")
        && is_x86_feature_detected!("popcnt")
        && is_x86_feature_detected!("sse4.1")
        && is_x86_feature_detected!("ssse3"))
    {
        return None;
    }

    let mut output = vec![0u8; input.len() + 64];
    let mut dst = 0usize;
    let mut state = KernelState {
        state: initial_state,
        ..KernelState::body()
    };
    let consumed = unsafe {
        try_decode_avx_block(
            input,
            0,
            &mut output,
            &mut dst,
            &mut state,
            dot_unstuffing,
            true,
        )
        .unwrap()
    }
    .expect("avx block should consume");
    assert_eq!(consumed, 64);
    output.truncate(dst);
    Some((output, state))
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
unsafe fn avx2_block_with_state(
    input: &[u8],
    initial_state: DecoderState,
    dot_unstuffing: bool,
) -> Option<(Vec<u8>, KernelState)> {
    if !is_x86_feature_detected!("avx2") {
        return None;
    }

    let mut output = vec![0u8; input.len() + 64];
    let mut state = KernelState {
        state: initial_state,
        ..KernelState::body()
    };
    // `preserve_pending` must be set: this helper stands in for a mid-stream
    // 64-byte block, so a window that ends on `=` carries the escape as
    // pending state instead of failing as a truncated escape. The other tiers'
    // `try_decode_*_block` primitives preserve pending state unconditionally.
    let outcome =
        unsafe { decode_kernel_avx2(input, &mut output, &mut state, dot_unstuffing, true, true) }
            .expect("active avx2 kernel should decode");
    assert_eq!(outcome.consumed, 64);
    output.truncate(outcome.written);
    Some((output, state))
}

#[cfg(target_arch = "x86_64")]
unsafe fn avx512_vbmi2_block_with_state(
    input: &[u8],
    initial_state: DecoderState,
    dot_unstuffing: bool,
) -> Option<(Vec<u8>, KernelState)> {
    if !vbmi2_tier_available() {
        return None;
    }

    let mut output = vec![0u8; input.len() + 64];
    let mut dst = 0usize;
    let mut state = KernelState {
        state: initial_state,
        ..KernelState::body()
    };
    let consumed = unsafe {
        try_decode_avx512_vbmi2_block(
            input,
            0,
            &mut output,
            &mut dst,
            &mut state,
            dot_unstuffing,
            true,
        )
        .unwrap()
    }
    .expect("avx512-vbmi2 block should consume");
    assert_eq!(consumed, 64);
    output.truncate(dst);
    Some((output, state))
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
unsafe fn assert_x86_blocks_produce(
    input: &[u8; 64],
    initial_state: DecoderState,
    dot_unstuffing: bool,
    expected_output: &[u8],
    expected_state: DecoderState,
) {
    let expected_state = KernelState {
        state: expected_state,
        ..KernelState::body()
    };

    let check = |name: &str, result: Option<(Vec<u8>, KernelState)>| {
        if let Some((actual_output, actual_state)) = result {
            assert_eq!(actual_output, expected_output, "{name} output");
            assert_eq!(actual_state, expected_state, "{name} state");
        }
    };

    check("sse2", unsafe {
        sse2_block_with_state(input, initial_state, dot_unstuffing)
    });
    check("ssse3", unsafe {
        ssse3_block_with_state(input, initial_state, dot_unstuffing)
    });
    check("sse4.1", unsafe {
        sse41_block_with_state(input, initial_state, dot_unstuffing)
    });
    check("avx", unsafe {
        avx_block_with_state(input, initial_state, dot_unstuffing)
    });
    check("avx2", unsafe {
        avx2_block_with_state(input, initial_state, dot_unstuffing)
    });
    #[cfg(target_arch = "x86_64")]
    check("avx512-vbmi2", unsafe {
        avx512_vbmi2_block_with_state(input, initial_state, dot_unstuffing)
    });
}

#[cfg(target_arch = "aarch64")]
unsafe fn neon_block_with_state(
    input: &[u8],
    initial_state: DecoderState,
    dot_unstuffing: bool,
) -> Option<(Vec<u8>, KernelState)> {
    // The block reads one byte past the 64-byte window for control-line
    // lookahead; give it the same slack the kernel driver guarantees.
    let mut padded = input.to_vec();
    padded.extend_from_slice(&[b'A'; 8]);
    let mut output = vec![0u8; input.len() + 64];
    let mut dst = 0usize;
    let mut state = KernelState {
        state: initial_state,
        ..KernelState::body()
    };
    let mut src = 0usize;
    let ctx = Neon64Ctx {
        dot_unstuffing,
        search_end: true,
        constants: unsafe { Neon64Constants::new() },
        table: compact_table_16(),
    };
    match unsafe {
        decode_neon64_span_block(&padded, &mut src, &mut output, &mut dst, &mut state, &ctx)
            .unwrap()
    } {
        SpanBlockOutcome::Consumed => {}
        SpanBlockOutcome::ScalarThrough(_) => return None,
    }
    assert_eq!(src, 64);
    output.truncate(dst);
    Some((output, state))
}

#[test]
fn scalar_normal_run_basic() {
    let input = b"hello world";
    let mut output = vec![0u8; 64];
    let (consumed, written) = decode_normal_run_scalar(input, 0, &mut output, 0);
    assert_eq!(consumed, 11);
    assert_eq!(written, 11);
    for i in 0..11 {
        assert_eq!(output[i], input[i].wrapping_sub(42));
    }
}

#[test]
fn scalar_stops_at_equals() {
    let input = b"AB=CD";
    let mut output = vec![0u8; 64];
    let (consumed, written) = decode_normal_run_scalar(input, 0, &mut output, 0);
    assert_eq!(consumed, 2);
    assert_eq!(written, 2);
}

#[test]
fn scalar_stops_at_cr() {
    let input = b"AB\r\nCD";
    let mut output = vec![0u8; 64];
    let (consumed, written) = decode_normal_run_scalar(input, 0, &mut output, 0);
    assert_eq!(consumed, 2);
    assert_eq!(written, 2);
}

#[test]
fn scalar_stops_at_lf() {
    let input = b"AB\nCD";
    let mut output = vec![0u8; 64];
    let (consumed, written) = decode_normal_run_scalar(input, 0, &mut output, 0);
    assert_eq!(consumed, 2);
    assert_eq!(written, 2);
}

#[test]
fn decode_normal_run_dispatches() {
    let input: Vec<u8> = (0..256u16)
        .filter(|&b| b != b'=' as u16 && b != b'\r' as u16 && b != b'\n' as u16)
        .map(|b| b as u8)
        .collect();
    let mut output = vec![0u8; 256];
    let (consumed, written) = decode_normal_run(&input, 0, &mut output, 0);
    assert_eq!(consumed, input.len());
    assert_eq!(written, input.len());
    for i in 0..written {
        assert_eq!(output[i], input[i].wrapping_sub(42));
    }
}

#[test]
fn normal_run_empty() {
    let input = b"";
    let mut output = vec![0u8; 64];
    let (consumed, written) = decode_normal_run(input, 0, &mut output, 0);
    assert_eq!(consumed, 0);
    assert_eq!(written, 0);
}

#[test]
fn normal_run_starts_with_special() {
    let input = b"=AB";
    let mut output = vec![0u8; 64];
    let (consumed, written) = decode_normal_run(input, 0, &mut output, 0);
    assert_eq!(consumed, 0);
    assert_eq!(written, 0);
}

#[test]
fn normal_run_long_input() {
    let input: Vec<u8> = vec![b'A'; 1000];
    let mut output = vec![0u8; 1000];
    let (consumed, written) = decode_normal_run(&input, 0, &mut output, 0);
    assert_eq!(consumed, 1000);
    assert_eq!(written, 1000);
    assert!(output.iter().all(|&b| b == b'A'.wrapping_sub(42)));
}

#[test]
fn body_kernel_handles_escape_crlf_and_dot_unstuffing() {
    let input = b"AB=C\r\n..D";
    let mut output = vec![0u8; 64];
    let written = decode_body_into(input, &mut output, true).unwrap();

    assert_eq!(
        &output[..written],
        &[
            b'A'.wrapping_sub(42),
            b'B'.wrapping_sub(42),
            b'C'.wrapping_sub(106),
            b'.'.wrapping_sub(42),
            b'D'.wrapping_sub(42),
        ]
    );
}

fn encoded_body_for(input: &[u8], line_length: usize) -> Vec<u8> {
    let mut article = Vec::new();
    crate::encode::encode(input, &mut article, line_length, "line-aware.bin").unwrap();
    let parsed = crate::header::parse_headers(&article).unwrap();
    article[parsed.data_start..parsed.data_end].to_vec()
}

fn assert_line_hint_matches_general(body: &[u8], line_length: u32, dot_unstuffing: bool) {
    let mut general = vec![0u8; body.len() + 128];
    let general_written = decode_body_into(body, &mut general, dot_unstuffing).unwrap();
    general.truncate(general_written);

    let mut hinted = vec![0u8; body.len() + 128];
    let hinted_written =
        decode_body_into_with_line_length(body, &mut hinted, dot_unstuffing, Some(line_length))
            .unwrap();
    hinted.truncate(hinted_written);

    assert_eq!(hinted, general);
}

#[test]
fn line_hint_matches_general_for_128_column_article() {
    let input: Vec<u8> = (0..32_768)
        .map(|idx| ((idx * 31 + 17) & 0xff) as u8)
        .collect();
    let body = encoded_body_for(&input, 128);

    assert_line_hint_matches_general(&body, 128, false);
}

#[test]
fn line_hint_matches_general_for_escape_heavy_lines() {
    let input = vec![0x13; 512];
    let body = encoded_body_for(&input, 128);

    assert_line_hint_matches_general(&body, 128, false);
}

#[test]
fn line_hint_handles_escape_at_predicted_boundary() {
    let mut input = vec![b'A'; 126];
    input.push(0x13);
    input.extend((0..512).map(|idx| ((idx * 19 + 3) & 0xff) as u8));
    let body = encoded_body_for(&input, 128);

    assert_eq!(&body[126..128], b"=}");
    assert_eq!(&body[128..130], b"\r\n");
    assert_line_hint_matches_general(&body, 128, false);
}

#[test]
fn line_hint_falls_back_on_wrong_line_length() {
    let input: Vec<u8> = (0..4096)
        .map(|idx| ((idx * 13 + 91) & 0xff) as u8)
        .collect();
    let body = encoded_body_for(&input, 128);

    assert_line_hint_matches_general(&body, 64, false);
}

#[test]
fn line_hint_falls_back_on_dot_stuffed_line() {
    let mut body = Vec::new();
    body.push(b'.');
    body.extend(std::iter::repeat_n(b'A', 128));
    body.extend_from_slice(b"\r\n");
    body.extend(std::iter::repeat_n(b'B', 128));

    assert_line_hint_matches_general(&body, 128, true);
}

#[test]
fn chunk_kernel_preserves_pending_escape() {
    let mut state = DecodeState::new();
    let mut output = vec![0u8; 64];
    let n1 = decode_chunk_into(b"AB=", &mut output, &mut state, false).unwrap();
    assert_eq!(n1, 2);
    assert!(state.escape_pending);

    let n2 = decode_chunk_into(b"C", &mut output[n1..], &mut state, false).unwrap();
    assert_eq!(n2, 1);
    assert!(!state.escape_pending);
    assert_eq!(output[n1], b'C'.wrapping_sub(106));
}

#[test]
fn chunk_kernel_preserves_line_start_escape_control_boundary() {
    let mut state = DecodeState::new();
    let mut output = vec![0u8; 64];
    let n1 = decode_chunk_into(b"AB\r\n=", &mut output, &mut state, true).unwrap();
    assert_eq!(n1, 2);
    assert!(state.escape_pending);
    assert!(state.at_line_start);

    let n2 = decode_chunk_into(b"yignored", &mut output[n1..], &mut state, true).unwrap();
    assert_eq!(n2, 8);
    assert!(!state.escape_pending);
    assert_eq!(
        &output[..n1 + n2],
        &[
            b'A'.wrapping_sub(42),
            b'B'.wrapping_sub(42),
            b'y'.wrapping_sub(106),
            b'i'.wrapping_sub(42),
            b'g'.wrapping_sub(42),
            b'n'.wrapping_sub(42),
            b'o'.wrapping_sub(42),
            b'r'.wrapping_sub(42),
            b'e'.wrapping_sub(42),
            b'd'.wrapping_sub(42),
        ]
    );
}

#[test]
fn chunk_kernel_preserves_bare_cr_pending() {
    let input = b"AB\r.CD";
    let mut whole = vec![0u8; 64];
    let whole_written = decode_body_into(input, &mut whole, true).unwrap();

    let mut state = DecodeState::new();
    let mut chunked = vec![0u8; 64];
    let n1 = decode_chunk_into(&input[..3], &mut chunked, &mut state, true).unwrap();
    let n2 = decode_chunk_into(&input[3..], &mut chunked[n1..], &mut state, true).unwrap();

    assert_eq!(&chunked[..n1 + n2], &whole[..whole_written]);
}

#[test]
fn chunk_kernel_preserves_dot_cr_pending() {
    let input = b"AB\r\n.\r.CD";
    let mut whole = vec![0u8; 64];
    let whole_written = decode_body_into(input, &mut whole, true).unwrap();

    let mut state = DecodeState::new();
    let mut chunked = vec![0u8; 64];
    let n1 = decode_chunk_into(&input[..6], &mut chunked, &mut state, true).unwrap();
    let n2 = decode_chunk_into(&input[6..], &mut chunked[n1..], &mut state, true).unwrap();

    assert_eq!(&chunked[..n1 + n2], &whole[..whole_written]);
}

#[test]
fn normal_run_does_not_mutate_past_written_prefix() {
    let input = b"AB=DEFGHIJKLMNOPQRST";
    let mut output = [0xaau8; 64];
    let (consumed, written) = decode_normal_run(input, 0, &mut output, 0);

    assert_eq!(consumed, 2);
    assert_eq!(written, 2);
    assert_eq!(
        &output[..2],
        &[b'A'.wrapping_sub(42), b'B'.wrapping_sub(42)]
    );
    assert!(output[2..32].iter().all(|&byte| byte == 0xaa));
}

#[test]
fn body_kernel_reports_trailing_escape() {
    let mut output = vec![0u8; 64];
    let result = decode_body_into(b"AB=", &mut output, false);
    assert!(matches!(result, Err(YencError::MalformedEscape(2))));
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn fix_eq_mask_keeps_alternating_escape_starts() {
    assert_eq!(fix_eq_mask(0b1111, 0b11110), 0b0101);
    assert_eq!(fix_eq_mask(0b1110, 0b11100), 0b1010);
    assert_eq!(fix_eq_mask(0b1010, 0b10100), 0b1010);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn x86_dispatch_guardrails_match_reference_model_lists() {
    for model in [
        0x1c, 0x26, 0x27, 0x35, 0x36, 0x37, 0x4a, 0x4c, 0x4d, 0x5a, 0x5d,
    ] {
        assert!(x86_family_model_prefers_sse2_over_ssse3(6, model));
    }
    for model in [0, 1, 2] {
        assert!(x86_family_model_prefers_sse2_over_ssse3(0x5f, model));
    }
    for model in [0x5c, 0x5f, 0x7a, 0x9c] {
        assert!(x86_family_model_prefers_ssse3_over_sse41(6, model));
        assert!(!x86_family_model_prefers_sse2_over_ssse3(6, model));
    }
    assert!(!x86_family_model_prefers_sse2_over_ssse3(6, 0x3c));
    assert!(!x86_family_model_prefers_ssse3_over_sse41(6, 0x3c));
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn x86_cpu_family_model_uses_extended_amd_family_bits() {
    let eax = (0xf << 8) | (0x5 << 20);
    assert_eq!(x86_cpu_family_model_from_eax(eax), (0x5f, 0));
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn x86_blocks_consume_clean_window() {
    let input = [b'A'; 64];
    let expected = vec![b'A'.wrapping_sub(42); 64];

    unsafe {
        assert_x86_blocks_produce(
            &input,
            DecoderState::None,
            false,
            &expected,
            DecoderState::None,
        );
    }
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn x86_blocks_carry_trailing_escape() {
    let mut input = [b'A'; 64];
    input[63] = b'=';
    let expected = vec![b'A'.wrapping_sub(42); 63];

    unsafe {
        assert_x86_blocks_produce(
            &input,
            DecoderState::None,
            false,
            &expected,
            DecoderState::Eq,
        );
    }
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn x86_blocks_carry_line_start_trailing_escape() {
    let mut input = [b'A'; 64];
    input[61] = b'\r';
    input[62] = b'\n';
    input[63] = b'=';
    let expected = vec![b'A'.wrapping_sub(42); 61];

    unsafe {
        assert_x86_blocks_produce(
            &input,
            DecoderState::None,
            true,
            &expected,
            DecoderState::CrLfEq,
        );
    }
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn x86_blocks_carry_line_start_trailing_dot() {
    let mut input = [b'A'; 64];
    input[61] = b'\r';
    input[62] = b'\n';
    input[63] = b'.';
    let expected = vec![b'A'.wrapping_sub(42); 61];

    unsafe {
        assert_x86_blocks_produce(
            &input,
            DecoderState::None,
            true,
            &expected,
            DecoderState::CrLfDot,
        );
    }
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn x86_blocks_decode_entry_escape_carry() {
    let input = [b'C'; 64];
    let mut expected = vec![b'C'.wrapping_sub(42); 64];
    expected[0] = b'C'.wrapping_sub(106);

    unsafe {
        assert_x86_blocks_produce(
            &input,
            DecoderState::Eq,
            false,
            &expected,
            DecoderState::None,
        );
    }
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn avx2_block_compacts_escapes_and_line_breaks() {
    let mut input = [b'A'; 64];
    input[3] = b'=';
    input[4] = b'C';
    input[10] = b'\r';
    input[11] = b'\n';
    input[20] = b'=';
    input[21] = b'=';
    input[22] = b'B';
    input[37] = b'\n';
    input[52] = b'=';
    input[53] = b'Z';

    let Some((avx2, avx_state)) =
        (unsafe { avx2_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(avx2, scalar);
    assert_eq!(avx_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn sse2_block_compacts_escapes_and_line_breaks() {
    let mut input = [b'A'; 64];
    input[3] = b'=';
    input[4] = b'C';
    input[10] = b'\r';
    input[11] = b'\n';
    input[20] = b'=';
    input[21] = b'=';
    input[22] = b'B';
    input[37] = b'\n';
    input[52] = b'=';
    input[53] = b'Z';

    let Some((sse2, sse_state)) =
        (unsafe { sse2_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(sse2, scalar);
    assert_eq!(sse_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn sse2_block_handles_dot_stuffed_line_start() {
    let mut input = [b'A'; 64];
    input[0] = b'.';
    input[1] = b'.';
    input[16] = b'\r';
    input[17] = b'\n';
    input[18] = b'.';
    input[19] = b'.';

    let Some((sse2, sse_state)) =
        (unsafe { sse2_block_with_state(&input, DecoderState::CrLf, true) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::CrLf, true);

    assert_eq!(sse2, scalar);
    assert_eq!(sse_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn sse2_block_preserves_trailing_cr_state() {
    let mut input = [b'A'; 64];
    input[63] = b'\r';

    let Some((sse2, sse_state)) =
        (unsafe { sse2_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(sse2, scalar);
    assert_eq!(sse_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn ssse3_block_compacts_escapes_and_line_breaks() {
    let mut input = [b'A'; 64];
    input[3] = b'=';
    input[4] = b'C';
    input[10] = b'\r';
    input[11] = b'\n';
    input[20] = b'=';
    input[21] = b'=';
    input[22] = b'B';
    input[37] = b'\n';
    input[52] = b'=';
    input[53] = b'Z';

    let Some((ssse3, ssse3_state)) =
        (unsafe { ssse3_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(ssse3, scalar);
    assert_eq!(ssse3_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn ssse3_block_handles_dot_stuffed_line_start() {
    let mut input = [b'A'; 64];
    input[0] = b'.';
    input[1] = b'.';
    input[16] = b'\r';
    input[17] = b'\n';
    input[18] = b'.';
    input[19] = b'.';

    let Some((ssse3, ssse3_state)) =
        (unsafe { ssse3_block_with_state(&input, DecoderState::CrLf, true) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::CrLf, true);

    assert_eq!(ssse3, scalar);
    assert_eq!(ssse3_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn ssse3_block_preserves_trailing_cr_state() {
    let mut input = [b'A'; 64];
    input[63] = b'\r';

    let Some((ssse3, ssse3_state)) =
        (unsafe { ssse3_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(ssse3, scalar);
    assert_eq!(ssse3_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn sse41_block_compacts_escapes_and_line_breaks() {
    let mut input = [b'A'; 64];
    input[3] = b'=';
    input[4] = b'C';
    input[10] = b'\r';
    input[11] = b'\n';
    input[20] = b'=';
    input[21] = b'=';
    input[22] = b'B';
    input[37] = b'\n';
    input[52] = b'=';
    input[53] = b'Z';

    let Some((sse41, sse41_state)) =
        (unsafe { sse41_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(sse41, scalar);
    assert_eq!(sse41_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn sse41_block_handles_dot_stuffed_line_start() {
    let mut input = [b'A'; 64];
    input[0] = b'.';
    input[1] = b'.';
    input[16] = b'\r';
    input[17] = b'\n';
    input[18] = b'.';
    input[19] = b'.';

    let Some((sse41, sse41_state)) =
        (unsafe { sse41_block_with_state(&input, DecoderState::CrLf, true) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::CrLf, true);

    assert_eq!(sse41, scalar);
    assert_eq!(sse41_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn sse41_block_preserves_trailing_cr_state() {
    let mut input = [b'A'; 64];
    input[63] = b'\r';

    let Some((sse41, sse41_state)) =
        (unsafe { sse41_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(sse41, scalar);
    assert_eq!(sse41_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn avx_block_compacts_escapes_and_line_breaks() {
    let mut input = [b'A'; 64];
    input[3] = b'=';
    input[4] = b'C';
    input[10] = b'\r';
    input[11] = b'\n';
    input[20] = b'=';
    input[21] = b'=';
    input[22] = b'B';
    input[37] = b'\n';
    input[52] = b'=';
    input[53] = b'Z';

    let Some((avx, avx_state)) =
        (unsafe { avx_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(avx, scalar);
    assert_eq!(avx_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn avx_block_handles_dot_stuffed_line_start() {
    let mut input = [b'A'; 64];
    input[0] = b'.';
    input[1] = b'.';
    input[16] = b'\r';
    input[17] = b'\n';
    input[18] = b'.';
    input[19] = b'.';

    let Some((avx, avx_state)) =
        (unsafe { avx_block_with_state(&input, DecoderState::CrLf, true) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::CrLf, true);

    assert_eq!(avx, scalar);
    assert_eq!(avx_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn avx_block_preserves_trailing_cr_state() {
    let mut input = [b'A'; 64];
    input[63] = b'\r';

    let Some((avx, avx_state)) =
        (unsafe { avx_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(avx, scalar);
    assert_eq!(avx_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn avx2_block_handles_dot_stuffed_line_start() {
    let mut input = [b'A'; 64];
    input[0] = b'.';
    input[1] = b'.';
    input[16] = b'\r';
    input[17] = b'\n';
    input[18] = b'.';
    input[19] = b'.';

    let Some((avx2, avx_state)) =
        (unsafe { avx2_block_with_state(&input, DecoderState::CrLf, true) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::CrLf, true);

    assert_eq!(avx2, scalar);
    assert_eq!(avx_state, scalar_state);
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn avx2_block_preserves_trailing_cr_state() {
    let mut input = [b'A'; 64];
    input[63] = b'\r';

    let Some((avx2, avx_state)) =
        (unsafe { avx2_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(avx2, scalar);
    assert_eq!(avx_state, scalar_state);
}

#[cfg(target_arch = "x86_64")]
#[test]
fn avx512_vbmi2_block_compacts_escapes_and_line_breaks() {
    let mut input = [b'A'; 64];
    input[3] = b'=';
    input[4] = b'C';
    input[10] = b'\r';
    input[11] = b'\n';
    input[20] = b'=';
    input[21] = b'=';
    input[22] = b'B';
    input[37] = b'\n';
    input[52] = b'=';
    input[53] = b'Z';

    let Some((vbmi2, vbmi2_state)) =
        (unsafe { avx512_vbmi2_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(vbmi2, scalar);
    assert_eq!(vbmi2_state, scalar_state);
}

#[cfg(target_arch = "x86_64")]
#[test]
fn avx512_vbmi2_block_handles_dot_stuffed_line_start() {
    let mut input = [b'A'; 64];
    input[0] = b'.';
    input[1] = b'.';
    input[16] = b'\r';
    input[17] = b'\n';
    input[18] = b'.';
    input[19] = b'.';

    let Some((vbmi2, vbmi2_state)) =
        (unsafe { avx512_vbmi2_block_with_state(&input, DecoderState::CrLf, true) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::CrLf, true);

    assert_eq!(vbmi2, scalar);
    assert_eq!(vbmi2_state, scalar_state);
}

#[cfg(target_arch = "x86_64")]
#[test]
fn avx512_vbmi2_block_preserves_trailing_cr_state() {
    let mut input = [b'A'; 64];
    input[63] = b'\r';

    let Some((vbmi2, vbmi2_state)) =
        (unsafe { avx512_vbmi2_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(vbmi2, scalar);
    assert_eq!(vbmi2_state, scalar_state);
}

#[cfg(target_arch = "aarch64")]
#[test]
fn neon_block_compacts_escapes_and_line_breaks() {
    let mut input = [b'A'; 64];
    input[3] = b'=';
    input[4] = b'C';
    input[10] = b'\r';
    input[11] = b'\n';
    input[20] = b'=';
    input[21] = b'=';
    input[22] = b'B';
    input[37] = b'\n';
    input[52] = b'=';
    input[53] = b'Z';

    let Some((neon, neon_state)) =
        (unsafe { neon_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(neon, scalar);
    assert_eq!(neon_state, scalar_state);
}

#[cfg(target_arch = "aarch64")]
#[test]
fn neon_block_handles_dot_stuffed_line_start() {
    let mut input = [b'A'; 64];
    input[0] = b'.';
    input[1] = b'.';
    input[16] = b'\r';
    input[17] = b'\n';
    input[18] = b'.';
    input[19] = b'.';

    let Some((neon, neon_state)) =
        (unsafe { neon_block_with_state(&input, DecoderState::CrLf, true) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::CrLf, true);

    assert_eq!(neon, scalar);
    assert_eq!(neon_state, scalar_state);
}

#[cfg(target_arch = "aarch64")]
#[test]
fn neon_block_preserves_trailing_cr_state() {
    let mut input = [b'A'; 64];
    input[63] = b'\r';

    let Some((neon, neon_state)) =
        (unsafe { neon_block_with_state(&input, DecoderState::None, false) })
    else {
        return;
    };
    let (scalar, scalar_state) = scalar_body_with_state(&input, DecoderState::None, false);

    assert_eq!(neon, scalar);
    assert_eq!(neon_state, scalar_state);
}

#[test]
fn scalar_kernel_detects_control_boundaries() {
    let (output, state) = scalar_body_with_state(b"A\r\n=yignored", DecoderState::CrLf, true);
    assert_eq!(output, vec![b'A'.wrapping_sub(42)]);
    assert_eq!(state.end, DecodeEnd::Control);

    let (output, state) = scalar_body_with_state(b"A\r\n.=yignored", DecoderState::CrLf, true);
    assert_eq!(output, vec![b'A'.wrapping_sub(42)]);
    assert_eq!(state.end, DecodeEnd::Control);
}

fn lcg(seed: &mut u64) -> u64 {
    *seed = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *seed >> 33
}

// Build an adversarial raw NNTP/yEnc stream: normal runs interleaved
// with escapes, chains, malformed escapes, bare breaks, line-start dots
// and escapes, and (rarely) control/terminator shapes.
fn adversarial_stream(seed: &mut u64, len_target: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len_target + 16);
    while out.len() < len_target {
        match lcg(seed) % 20 {
            0..=7 => {
                let run = (lcg(seed) % 90) as usize + 1;
                for _ in 0..run {
                    let byte = (lcg(seed) % 256) as u8;
                    if !matches!(byte, b'=' | b'\r' | b'\n') {
                        out.push(byte);
                    }
                }
            }
            8..=10 => out.extend_from_slice(b"\r\n"),
            11 => {
                out.push(b'=');
                out.push((lcg(seed) % 256) as u8);
            }
            12 => out.extend_from_slice(b"=\r"),
            13 => out.extend_from_slice(b"=\n"),
            14 => out.extend_from_slice(b"=="),
            15 => out.extend_from_slice(b"==="),
            16 => out.extend_from_slice(b"\r\n."),
            17 => out.extend_from_slice(b"\r\n.."),
            18 => out.extend_from_slice(b"\r\n=J"),
            19 => match lcg(seed) % 6 {
                0 => out.extend_from_slice(b"\r"),
                1 => out.extend_from_slice(b"\n"),
                2 => out.extend_from_slice(b"\r\r"),
                3 => out.extend_from_slice(b"\n\n"),
                4 => out.extend_from_slice(b"\r\n.\r\n"),
                _ => out.extend_from_slice(b"\r\n=y"),
            },
            _ => unreachable!(),
        }
    }
    // Avoid a trailing escape so non-preserving modes do not error and
    // every mode combination can run over the same stream.
    while matches!(out.last(), Some(b'=')) {
        out.pop();
    }
    out
}

#[allow(clippy::type_complexity)]
fn run_kernel_whole(
    input: &[u8],
    dot_unstuffing: bool,
    preserve_pending: bool,
    search_end: bool,
    scalar: bool,
    line_length: Option<u32>,
) -> Result<(Vec<u8>, usize, RapidyencDecodeEnd, KernelState), YencError> {
    let mut output = vec![0u8; input.len() + 64];
    let mut state = KernelState::body_with_line_length(line_length);
    let outcome = if scalar {
        decode_kernel_scalar(
            input,
            &mut output,
            &mut state,
            dot_unstuffing,
            preserve_pending,
            search_end,
        )?
    } else {
        decode_kernel(
            input,
            &mut output,
            &mut state,
            dot_unstuffing,
            preserve_pending,
            search_end,
        )?
    };
    output.truncate(outcome.written);
    Ok((output, outcome.consumed, outcome.end, state))
}

#[allow(clippy::type_complexity)]
fn run_kernel_chunked(
    input: &[u8],
    chunk_len: usize,
    dot_unstuffing: bool,
    search_end: bool,
    scalar: bool,
    line_length: Option<u32>,
) -> (Vec<u8>, usize, RapidyencDecodeEnd, KernelState) {
    let mut output = vec![0u8; input.len() + 64];
    let mut state = KernelState::body_with_line_length(line_length);
    let mut consumed = 0usize;
    let mut written = 0usize;
    let mut end = RapidyencDecodeEnd::None;
    while consumed < input.len() && end == RapidyencDecodeEnd::None {
        let chunk_end = (consumed + chunk_len).min(input.len());
        let chunk = &input[consumed..chunk_end];
        let outcome = if scalar {
            decode_kernel_scalar(
                chunk,
                &mut output[written..],
                &mut state,
                dot_unstuffing,
                true,
                search_end,
            )
        } else {
            decode_kernel(
                chunk,
                &mut output[written..],
                &mut state,
                dot_unstuffing,
                true,
                search_end,
            )
        }
        .expect("chunked decode with preserve_pending cannot error");
        written += outcome.written;
        end = outcome.end;
        if outcome.consumed == 0 && outcome.end == RapidyencDecodeEnd::None {
            break;
        }
        consumed += outcome.consumed;
    }
    output.truncate(written);
    (output, consumed, end, state)
}

#[test]
fn dispatch_kernel_matches_scalar_on_adversarial_streams() {
    let mut seed = 0x00c0ffee_d15ea5e5u64;
    for round in 0..64 {
        let len = 256 + (lcg(&mut seed) % 4096) as usize;
        let input = adversarial_stream(&mut seed, len);
        for &hint in &[None, Some(128u32)] {
            for &(dot, preserve, search) in &[
                (true, true, true),
                (true, true, false),
                (true, false, true),
                (false, true, false),
                (false, false, false),
            ] {
                let simd = run_kernel_whole(&input, dot, preserve, search, false, hint);
                let reference = run_kernel_whole(&input, dot, preserve, search, true, hint);
                match (simd, reference) {
                    (Ok(simd), Ok(reference)) => {
                        assert_eq!(
                            simd, reference,
                            "round {round} hint={hint:?} dot={dot} preserve={preserve} \
                                 search={search}"
                        );
                    }
                    (Err(simd), Err(reference)) => {
                        assert_eq!(
                            simd.to_string(),
                            reference.to_string(),
                            "round {round} hint={hint:?} dot={dot} preserve={preserve} \
                                 search={search}"
                        );
                    }
                    (simd, reference) => panic!(
                        "kernel disagreement round {round} hint={hint:?} dot={dot} \
                             preserve={preserve} search={search}: simd={simd:?} \
                             reference={reference:?}"
                    ),
                }
            }
        }
    }
}

#[test]
fn dispatch_kernel_matches_scalar_across_chunk_splits() {
    let mut seed = 0xfeedface_0badf00du64;
    for round in 0..12 {
        let len = 1024 + (lcg(&mut seed) % 2048) as usize;
        let input = adversarial_stream(&mut seed, len);
        for &chunk_len in &[1usize, 2, 3, 63, 64, 65, 127, 128, 129, 130, 257] {
            for &hint in &[None, Some(128u32)] {
                for &(dot, search) in &[(true, true), (true, false), (false, false)] {
                    let simd = run_kernel_chunked(&input, chunk_len, dot, search, false, hint);
                    let reference = run_kernel_chunked(&input, chunk_len, dot, search, true, hint);
                    assert_eq!(
                        simd, reference,
                        "round {round} chunk={chunk_len} hint={hint:?} dot={dot} \
                             search={search}"
                    );
                }
            }
        }
    }
}

#[test]
fn dispatch_zero_window_preserves_crlf_entry_state() {
    // Regression: an input of length 129 or 130 passes the flat raw-kernel gate
    // (len > 128) but the SIMD loop consumes ZERO windows (simd_limit = len - 67
    // < WIDTH = 64), leaving src == 0. The kernel must NOT clobber the CrLf entry
    // state on that zero-window exit — body_with_line_length starts at CrLf, so a
    // leading '.' is a stuffed dot that must be stripped. Before the fix the exit
    // overwrote state to None and the scalar epilogue kept the '.' as data.
    // Runs against whichever tier the CPU dispatches (AVX2 / AVX-512 / SSE / NEON).
    for len in [129usize, 130] {
        let mut input = vec![b'x'; len - 2];
        input[0] = b'.'; // stuffed dot at the carried CrLf line start
        input.extend_from_slice(b"\r\n");
        assert_eq!(input.len(), len);
        let simd = run_kernel_whole(&input, true, false, false, false, None).unwrap();
        let reference = run_kernel_whole(&input, true, false, false, true, None).unwrap();
        assert_eq!(simd, reference, "zero-window CrLf clobber at len={len}");
    }
}

#[test]
fn raw_kernel_span_bound_matches_scalar_at_every_length() {
    // Covers the SIMD span bound. The raw x86 kernels drive their window loop
    // off a precomputed span (`(simd_limit / WIDTH) * WIDTH`) plus a negative
    // induction variable, rather than re-testing `src + WIDTH <= simd_limit`
    // each window. That rewrite is only correct if the span consumes EXACTLY the
    // windows the bound test admitted — one window too many reads past the tail
    // reserve, one too few silently shifts work into the scalar epilogue and
    // changes nothing observable, so only a dense length sweep pins it.
    //
    // Sweeps every length across four window boundaries with a body that keeps
    // specials (and therefore the compaction path) live right up to the tail.
    for len in 120usize..=460 {
        let mut input = Vec::with_capacity(len);
        let mut col = 0usize;
        while input.len() < len {
            // '=' escapes and CRLF breaks interleaved so the final admitted
            // window is a specials window, not a clean one.
            if col == 40 {
                // Line break, then a stuffed dot at the new line start on every
                // other line: the `\r\n.` merge is the most span-sensitive
                // shape in the kernel (it feeds `min_mask` into the NEXT
                // window), so it must be live across the sweep.
                input.extend_from_slice(b"\r\n");
                if input.len().is_multiple_of(3) {
                    input.push(b'.');
                    col = 1;
                } else {
                    col = 0;
                }
            } else if col % 7 == 3 {
                input.push(b'=');
                input.push(b'J');
                col += 2;
            } else {
                input.push(b'M');
                col += 1;
            }
        }
        input.truncate(len);
        // `truncate` can cut an escape pair in half; a dangling trailing '=' is
        // a malformed escape by contract (both tiers agree, but the reference
        // call would return Err before the comparison). Keep the tail valid.
        if input[len - 1] == b'=' || input[len - 1] == b'\r' {
            input[len - 1] = b'M';
        }
        for &(dot, preserve, search) in &[
            (true, false, false),
            (true, false, true),
            (true, true, true),
            (false, false, false),
        ] {
            let simd = run_kernel_whole(&input, dot, preserve, search, false, None).unwrap();
            let reference = run_kernel_whole(&input, dot, preserve, search, true, None).unwrap();
            assert_eq!(
                simd, reference,
                "span bound diverged at len={len} dot={dot} preserve={preserve} search={search}"
            );
        }
    }
}

#[test]
fn compaction_cursor_matches_scalar_at_every_lane_position() {
    // Covers the 4-lane LUT compaction cursor. Each 64-byte window compacts as
    // four 16-byte lanes whose table offset and store-cursor advance come from a
    // different slice of the skip mask; the x86 tiers compute those slices with
    // shared shifts and position-invariant popcounts (rapidyenc's scheme), so a
    // wrong shift or a popcount taken over the wrong 16-bit field corrupts only
    // the lanes downstream of it. Walking a single escape through all 64 lane
    // positions of a window exercises every slice boundary, and the second and
    // third windows make a cursor drift visible rather than self-cancelling.
    for pos in 0..64usize {
        for extra in [0usize, 1] {
            let mut input = vec![b'M'; 192];
            // Escape pair at `pos` (and optionally a second one a lane apart, so
            // masks with two set bits in different 16-bit fields are covered).
            input[pos] = b'=';
            input[pos + 1] = b'J';
            if extra == 1 && pos + 20 < 190 {
                input[pos + 18] = b'=';
                input[pos + 19] = b'J';
            }
            // A CRLF break in the third window keeps a non-escape special in the
            // skip mask too.
            input[150] = b'\r';
            input[151] = b'\n';
            for &(dot, search) in &[(true, false), (true, true), (false, false)] {
                let simd = run_kernel_whole(&input, dot, false, search, false, None).unwrap();
                let reference = run_kernel_whole(&input, dot, false, search, true, None).unwrap();
                assert_eq!(
                    simd, reference,
                    "compaction diverged at escape pos={pos} extra={extra} dot={dot} search={search}"
                );
            }
        }
    }
}

// Deterministic windows that pin the block-boundary carries: escapes,
// line-start escapes and dots, and escaped CRs at the 64-byte edge, plus
// control lines and terminators mid-window. Shared by the differential
// assertion and the divergence-dump diagnostic.
fn boundary_special_cases() -> Vec<Vec<u8>> {
    let mut cases: Vec<Vec<u8>> = Vec::new();

    // '=' as the final byte of the first 64-byte window.
    let mut case = vec![b'A'; 63];
    case.push(b'=');
    case.extend_from_slice(b"J then more data follows here");
    case.extend_from_slice(&[b'B'; 96]);
    cases.push(case);

    // Line-start '=' at the window edge: "\r\n" at 61..63, '=' at 63.
    let mut case = vec![b'A'; 61];
    case.extend_from_slice(b"\r\n=");
    case.extend_from_slice(b"Jrest-of-line");
    case.extend_from_slice(&[b'C'; 96]);
    cases.push(case);

    // Line-start '=y' split across the window edge (control line).
    let mut case = vec![b'A'; 61];
    case.extend_from_slice(b"\r\n=");
    case.extend_from_slice(b"yend size=128");
    case.extend_from_slice(&[b'D'; 96]);
    cases.push(case);

    // Line-start dot at the window edge, stuffed-data continuation.
    let mut case = vec![b'A'; 61];
    case.extend_from_slice(b"\r\n.");
    case.extend_from_slice(b".data-after-stuffed-dot");
    case.extend_from_slice(&[b'E'; 96]);
    cases.push(case);

    // Line-start dot at the window edge, terminator continuation.
    let mut case = vec![b'A'; 61];
    case.extend_from_slice(b"\r\n.");
    case.extend_from_slice(b"\r\nignored-after-terminator");
    case.extend_from_slice(&[b'F'; 96]);
    cases.push(case);

    // Escaped CR at the window edge, dot-stuffed continuation.
    let mut case = vec![b'A'; 62];
    case.extend_from_slice(b"=\r");
    case.extend_from_slice(b"\n.more-data");
    case.extend_from_slice(&[b'G'; 96]);
    cases.push(case);

    // Escaped CR mid-window opening a line boundary ("=\r\n." strips).
    let mut case = vec![b'H'; 32];
    case.extend_from_slice(b"=\r\n.stuffed");
    case.extend_from_slice(&[b'I'; 128]);
    cases.push(case);

    // '=' chains crossing the window edge.
    let mut case = vec![b'J'; 62];
    case.extend_from_slice(b"===");
    case.extend_from_slice(b"KLMNOP");
    case.extend_from_slice(&[b'K'; 96]);
    cases.push(case);

    // Control line "=y" mid-window with a line-start escape before it.
    let mut case = vec![b'L'; 20];
    case.extend_from_slice(b"\r\n=Mescaped-line-start\r\n=yend trailer");
    case.extend_from_slice(&[b'M'; 96]);
    cases.push(case);

    // Plain terminator mid-window.
    let mut case = vec![b'N'; 40];
    case.extend_from_slice(b"\r\n.\r\nleftover");
    case.extend_from_slice(&[b'O'; 96]);
    cases.push(case);

    // Dot-stuffed control terminator "\r\n.=y" (CrLfDot→=y path).
    let mut case = vec![b'P'; 40];
    case.extend_from_slice(b"\r\n.=yend after dot-stuffed control");
    case.extend_from_slice(&[b'Q'; 96]);
    cases.push(case);

    // Escaped LF "=\n" at the window edge (data, not a break).
    let mut case = vec![b'R'; 62];
    case.extend_from_slice(b"=\n");
    case.extend_from_slice(b"continues-same-line");
    case.extend_from_slice(&[b'S'; 96]);
    cases.push(case);

    // Pending escape as the final byte of the whole stream.
    let mut case = vec![b'T'; 130];
    case.push(b'=');
    cases.push(case);

    // Pending CR as the final byte of the whole stream.
    let mut case = vec![b'U'; 130];
    case.push(b'\r');
    cases.push(case);

    // "\r\n." exactly at the window/simd-limit tail edge.
    let mut case = vec![b'V'; 125];
    case.extend_from_slice(b"\r\n.tail");
    cases.push(case);

    // Terminator "\r\n=y" with "\r\n" at window bytes 62/63: the candidate
    // is straddle-only (cand<<2 == 0), so ONLY the pending-tail carry can see
    // it (classify PEND_CRLF, resume-hit next window).
    let mut case = vec![b'A'; 62];
    case.extend_from_slice(b"\r\n=yignored-after-terminator");
    case.extend_from_slice(&[b'W'; 96]);
    cases.push(case);

    // Terminator with only "\r" at window byte 63 (PEND_CR classify + hit).
    let mut case = vec![b'A'; 63];
    case.extend_from_slice(b"\r\n=yignored-after-terminator");
    case.extend_from_slice(&[b'X'; 96]);
    cases.push(case);

    // Same straddle shape, non-terminator continuation (classify + miss).
    let mut case = vec![b'A'; 62];
    case.extend_from_slice(b"\r\nnormal-line-continues");
    case.extend_from_slice(&[b'Y'; 96]);
    cases.push(case);

    cases
}

#[test]
fn dispatch_kernel_handles_boundary_specials_like_scalar() {
    let cases = boundary_special_cases();
    for (idx, input) in cases.iter().enumerate() {
        for &hint in &[None, Some(64u32)] {
            for &(dot, preserve, search) in &[
                (true, true, true),
                (true, true, false),
                (true, false, true),
                (false, true, false),
            ] {
                let simd = run_kernel_whole(input, dot, preserve, search, false, hint);
                let reference = run_kernel_whole(input, dot, preserve, search, true, hint);
                match (simd, reference) {
                    (Ok(simd), Ok(reference)) => assert_eq!(
                        simd, reference,
                        "case {idx} hint={hint:?} dot={dot} preserve={preserve} \
                             search={search}"
                    ),
                    (Err(simd), Err(reference)) => assert_eq!(
                        simd.to_string(),
                        reference.to_string(),
                        "case {idx} hint={hint:?} dot={dot} preserve={preserve} \
                             search={search}"
                    ),
                    (simd, reference) => panic!(
                        "kernel disagreement case {idx} hint={hint:?} dot={dot} \
                             preserve={preserve} search={search}: simd={simd:?} \
                             reference={reference:?}"
                    ),
                }
            }
        }
    }
}

// Diagnostic (run with `--ignored --nocapture`): dumps the first byte
// where the AVX2 kernel diverges from the scalar oracle across the same
// boundary corpus, with surrounding context, to pinpoint port bugs.
#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
#[ignore = "diagnostic; run explicitly"]
fn dump_avx2_divergence() {
    if !is_x86_feature_detected!("avx2") {
        eprintln!("no avx2; skipping");
        return;
    }
    let cases = boundary_special_cases();
    for (idx, input) in cases.iter().enumerate() {
        for &hint in &[None, Some(64u32)] {
            for &(dot, preserve, search) in &[
                (true, true, true),
                (true, true, false),
                (true, false, true),
                (false, true, false),
            ] {
                let simd = run_kernel_whole(input, dot, preserve, search, false, hint);
                let reference = run_kernel_whole(input, dot, preserve, search, true, hint);
                if let (Ok(s), Ok(r)) = (&simd, &reference)
                    && s.0 != r.0
                {
                    let at =
                        s.0.iter()
                            .zip(&r.0)
                            .position(|(a, b)| a != b)
                            .unwrap_or(s.0.len().min(r.0.len()));
                    let lo = at.saturating_sub(4);
                    eprintln!(
                        "DIVERGE case={idx} hint={hint:?} dot={dot} preserve={preserve} search={search}\n  \
                             inlen={} first_diff_out={at} simd_len={} ref_len={}\n  \
                             simd_out[{lo}..]={:?}\n  ref_out [{lo}..]={:?}\n  \
                             simd_state={:?} ref_state={:?} simd_end={:?} ref_end={:?}",
                        input.len(),
                        s.0.len(),
                        r.0.len(),
                        &s.0[lo..(at + 8).min(s.0.len())],
                        &r.0[lo..(at + 8).min(r.0.len())],
                        s.3.state,
                        r.3.state,
                        s.2,
                        r.2,
                    );
                }
            }
        }
    }
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
#[ignore = "requires an AVX2 CPU or Intel SDE"]
fn avx2_active_kernel_required_matches_scalar() {
    assert!(
        is_x86_feature_detected!("avx2"),
        "the AVX2-required lane must expose AVX2 instead of self-skipping"
    );

    let payload: Vec<u8> = (0..4096)
        .map(|index| ((index * 31 + 17) & 0xff) as u8)
        .collect();
    let body = encoded_body_for(&payload, 128);
    for hint in [None, Some(128u32), Some(64)] {
        let mut reference = vec![0u8; body.len() + 64];
        let mut reference_state = KernelState::body_with_line_length(hint);
        let reference_outcome = decode_kernel_scalar(
            &body,
            &mut reference,
            &mut reference_state,
            true,
            false,
            false,
        )
        .unwrap();
        reference.truncate(reference_outcome.written);

        let mut output = vec![0u8; body.len() + 64];
        let mut state = KernelState::body_with_line_length(hint);
        let outcome =
            unsafe { decode_kernel_avx2(&body, &mut output, &mut state, true, false, false) }
                .unwrap();
        output.truncate(outcome.written);

        assert_eq!(
            (output, outcome.consumed, outcome.end, state),
            (
                reference.clone(),
                reference_outcome.consumed,
                reference_outcome.end,
                reference_state,
            ),
            "active AVX2 kernel hint={hint:?}"
        );
    }
}

// Marker printed when the VBMI2 tier really is the dispatched one. The SDE
// lane greps stdout for this exact string, so a host (or an emulator profile)
// that silently stops exposing the VBMI2 feature set fails CI instead of
// turning the tripwire into a no-op skip.
//
// The lane MUST pass `--nocapture`: libtest swallows a passing test's output
// otherwise and the grep can never match.
#[cfg(target_arch = "x86_64")]
const VBMI2_TRIPWIRE_ACTIVE: &str =
    "vbmi2-tripwire: VBMI2 tier ACTIVE (dispatcher selected the VBMI2 kernel)";

#[cfg(target_arch = "x86_64")]
const VBMI2_TRIPWIRE_SKIPPED: &str =
    "vbmi2-tripwire: SKIPPED (host does not expose the full VBMI2 tier feature set)";

// VBMI2 analogue of [`avx2_active_kernel_required_matches_scalar`].
//
// Two failures this catches that a per-tier differential test cannot:
//
//  * the feature set says the VBMI2 tier is usable but `decode_kernel` routes
//    to a lower tier — a dispatch regression that leaves every VBMI2 box
//    running AVX2 while all the forced-tier tests stay green;
//  * the SDE lane stops emulating one of the nine gating features, which would
//    otherwise downgrade this test to a silent skip (the lane's `--nocapture`
//    grep for [`VBMI2_TRIPWIRE_ACTIVE`] is what turns that into a failure).
//
// On a host without the tier this is a visible skip, matching the crate's
// existing skip-visibility convention.
#[cfg(target_arch = "x86_64")]
#[test]
fn vbmi2_active_kernel_required_matches_scalar() {
    if !vbmi2_tier_available() {
        eprintln!("{VBMI2_TRIPWIRE_SKIPPED}");
        return;
    }

    assert!(
        std::ptr::fn_addr_eq(
            dispatch_x86_decode_kernel(),
            decode_kernel_avx512_vbmi2 as DecodeKernelFn,
        ),
        "the VBMI2 tier is available on this host but the dispatcher selected a \
         different kernel"
    );

    let payload: Vec<u8> = (0..4096)
        .map(|index| ((index * 31 + 17) & 0xff) as u8)
        .collect();
    let body = encoded_body_for(&payload, 128);
    for hint in [None, Some(128u32), Some(64)] {
        for &(dot, preserve, search_end) in &[(true, false, false), (true, true, true)] {
            let mut reference = vec![0u8; body.len() + 64];
            let mut reference_state = KernelState::body_with_line_length(hint);
            let reference_outcome = decode_kernel_scalar(
                &body,
                &mut reference,
                &mut reference_state,
                dot,
                preserve,
                search_end,
            )
            .unwrap();
            reference.truncate(reference_outcome.written);

            // Deliberately the *dispatched* kernel, not `decode_kernel_avx512_vbmi2`
            // directly: this is the tripwire's whole point.
            let mut output = vec![0u8; body.len() + 64];
            let mut state = KernelState::body_with_line_length(hint);
            let outcome = unsafe {
                dispatch_x86_decode_kernel()(
                    &body,
                    &mut output,
                    &mut state,
                    dot,
                    preserve,
                    search_end,
                )
            }
            .unwrap();
            output.truncate(outcome.written);

            assert_eq!(
                (output, outcome.consumed, outcome.end, state),
                (
                    reference.clone(),
                    reference_outcome.consumed,
                    reference_outcome.end,
                    reference_state,
                ),
                "active VBMI2 kernel hint={hint:?} dot={dot} preserve={preserve} \
                 search_end={search_end}"
            );
        }
    }

    eprintln!("{VBMI2_TRIPWIRE_ACTIVE}");
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
fn forced_tier_kernels_match_scalar_with_line_hints() {
    // Every x86 tier kernel (not just the one dispatch picks on this
    // machine) against the scalar oracle, hint-less and hinted, so the
    // per-tier line-aware paths keep differential coverage. Tiers whose
    // features are missing self-skip.
    type KernelFn = unsafe fn(
        &[u8],
        &mut [u8],
        &mut KernelState,
        bool,
        bool,
        bool,
    ) -> Result<KernelOutcome, YencError>;
    let tiers: &[(&str, bool, KernelFn)] = &[
        (
            "ssse3",
            is_x86_feature_detected!("ssse3"),
            decode_kernel_ssse3 as KernelFn,
        ),
        (
            "sse4.1",
            is_x86_feature_detected!("sse4.1") && is_x86_feature_detected!("ssse3"),
            decode_kernel_sse41 as KernelFn,
        ),
        (
            "avx",
            is_x86_feature_detected!("avx")
                && is_x86_feature_detected!("popcnt")
                && is_x86_feature_detected!("sse4.1")
                && is_x86_feature_detected!("ssse3"),
            decode_kernel_avx as KernelFn,
        ),
        (
            "avx2",
            is_x86_feature_detected!("avx2"),
            decode_kernel_avx2 as KernelFn,
        ),
        #[cfg(target_arch = "x86_64")]
        (
            "avx512-vbmi2",
            vbmi2_tier_available(),
            decode_kernel_avx512_vbmi2 as KernelFn,
        ),
    ];

    let mut seed = 0x71e2_ca5e_0b5e_55edu64;
    for round in 0..8 {
        let len = 1024 + (lcg(&mut seed) % 4096) as usize;
        let payload: Vec<u8> = (0..len).map(|_| (lcg(&mut seed) % 256) as u8).collect();
        let body = encoded_body_for(&payload, 128);
        for &hint in &[None, Some(128u32), Some(64)] {
            let mut reference = vec![0u8; body.len() + 64];
            let mut reference_state = KernelState::body_with_line_length(hint);
            let reference_outcome = decode_kernel_scalar(
                &body,
                &mut reference,
                &mut reference_state,
                true,
                false,
                false,
            )
            .unwrap();
            reference.truncate(reference_outcome.written);

            for &(name, available, kernel) in tiers {
                if !available {
                    continue;
                }
                let mut output = vec![0u8; body.len() + 64];
                let mut state = KernelState::body_with_line_length(hint);
                let outcome =
                    unsafe { kernel(&body, &mut output, &mut state, true, false, false) }.unwrap();
                output.truncate(outcome.written);
                assert_eq!(
                    (output, outcome.consumed, outcome.end, state),
                    (
                        reference.clone(),
                        reference_outcome.consumed,
                        reference_outcome.end,
                        reference_state,
                    ),
                    "tier {name} round {round} hint={hint:?}"
                );
            }
        }
    }
}

#[test]
fn dispatch_kernel_matches_scalar_on_hinted_encoded_streams() {
    // Well-formed fixed-column articles decoded WITH the line hint set, so
    // the line-aware fast path actually engages (the adversarial streams
    // above mostly bail out of it). Right and wrong hints, whole and
    // chunked, against the scalar oracle carrying the same hint.
    let mut seed = 0x5eed_1a7e_c0de_beefu64;
    for round in 0..24 {
        let len = 512 + (lcg(&mut seed) % 8192) as usize;
        let payload: Vec<u8> = (0..len).map(|_| (lcg(&mut seed) % 256) as u8).collect();
        let body = encoded_body_for(&payload, 128);
        for &hint in &[Some(128u32), Some(64), Some(256)] {
            for &(dot, preserve, search) in &[
                (true, true, true),
                (true, false, false),
                (false, true, false),
            ] {
                let simd = run_kernel_whole(&body, dot, preserve, search, false, hint);
                let reference = run_kernel_whole(&body, dot, preserve, search, true, hint);
                assert_eq!(
                    simd.as_ref().map_err(ToString::to_string),
                    reference.as_ref().map_err(ToString::to_string),
                    "round {round} hint={hint:?} dot={dot} preserve={preserve} \
                         search={search}"
                );
            }
            for &chunk_len in &[63usize, 128, 130, 257, 1024] {
                let simd = run_kernel_chunked(&body, chunk_len, true, false, false, hint);
                let reference = run_kernel_chunked(&body, chunk_len, true, false, true, hint);
                assert_eq!(
                    simd, reference,
                    "round {round} chunk={chunk_len} hint={hint:?}"
                );
            }
        }
    }
}

// Line-structured, special-free payload for the NEON search-end differentials:
// `line_length` columns of data separated by raw `\r\n`, containing no `=`,
// `.`, `\r` or `\n` outside those breaks, so any terminator in a case body is
// exactly the one the test spliced in.
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
fn search_end_body(len: usize, line_length: usize) -> Vec<u8> {
    let mut body = Vec::with_capacity(len + 2);
    let mut col = 0usize;
    let mut i = 0usize;
    while body.len() < len {
        if col == line_length {
            body.extend_from_slice(b"\r\n");
            col = 0;
            continue;
        }
        body.push(b'A' + (i % 26) as u8);
        col += 1;
        i += 1;
    }
    body.truncate(len);
    body
}

#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
fn splice_at(body: &[u8], at: usize, seq: &[u8]) -> Vec<u8> {
    let mut out = body.to_vec();
    out[at..at + seq.len()].copy_from_slice(seq);
    out
}

// Decode `input` as exactly two chunks split at `split`, carrying state
// across the boundary (the shape that drives the search-end head resolution).
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
#[allow(clippy::type_complexity)]
fn run_kernel_split_once(
    input: &[u8],
    split: usize,
    scalar: bool,
) -> (Vec<u8>, usize, RapidyencDecodeEnd, KernelState) {
    let mut output = vec![0u8; input.len() + 64];
    let mut state = KernelState::body_with_line_length(None);
    let mut consumed = 0usize;
    let mut written = 0usize;
    let mut end = RapidyencDecodeEnd::None;
    for (start, stop) in [(0usize, split), (split, input.len())] {
        if end != RapidyencDecodeEnd::None {
            break;
        }
        let outcome = if scalar {
            decode_kernel_scalar(
                &input[start..stop],
                &mut output[written..],
                &mut state,
                true,
                true,
                true,
            )
        } else {
            decode_kernel(
                &input[start..stop],
                &mut output[written..],
                &mut state,
                true,
                true,
                true,
            )
        }
        .expect("chunked decode with preserve_pending cannot error");
        written += outcome.written;
        consumed = start + outcome.consumed;
        end = outcome.end;
    }
    output.truncate(written);
    (output, consumed, end, state)
}

// The search-end flat kernel must agree with the scalar oracle for a
// terminator/control sequence placed anywhere around a 64-byte window edge.
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
#[test]
fn neon_search_end_matches_scalar_around_window_boundaries() {
    let base = search_end_body(4096, 128);
    let cases: [(&[u8], RapidyencDecodeEnd); 3] = [
        (b"\r\n=y", RapidyencDecodeEnd::Control),
        (b"\r\n.\r\n", RapidyencDecodeEnd::Article),
        (b"\r\n.=y", RapidyencDecodeEnd::Control),
    ];
    for (seq, expected_end) in cases {
        for boundary in [64usize, 128, 256, 1024, 2048, 3968] {
            for delta in -4i64..=4 {
                let at = (boundary as i64 + delta) as usize;
                let input = splice_at(&base, at, seq);
                let simd = run_kernel_whole(&input, true, true, true, false, None).unwrap();
                let reference = run_kernel_whole(&input, true, true, true, true, None).unwrap();
                assert_eq!(
                    reference.2, expected_end,
                    "reference end for seq={seq:?} boundary={boundary} delta={delta}"
                );
                assert_eq!(
                    simd, reference,
                    "seq={seq:?} boundary={boundary} delta={delta}"
                );
            }
        }
    }
}

// Short escaped lines put several `\r\n=` starts in every window, one of
// them often across the window's last bytes; the one `\r\n=y` among them
// must be found at every offset.
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
#[test]
fn neon_search_end_finds_the_end_among_many_line_starts() {
    let base: Vec<u8> = b"=J=M=}\r\n".iter().copied().cycle().take(1024).collect();
    for at in 64..64 + 96 {
        let input = splice_at(&base, at, b"\r\n=y");
        let simd = run_kernel_whole(&input, true, true, true, false, None).unwrap();
        let reference = run_kernel_whole(&input, true, true, true, true, None).unwrap();
        assert_eq!(
            reference.2,
            RapidyencDecodeEnd::Control,
            "reference end at {at}"
        );
        assert_eq!(simd, reference, "at {at}");
    }
}

// `=y` inside a data line is an escaped `y`, never a control boundary: the
// in-kernel probe must not fire without a preceding `\r\n`.
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
#[test]
fn neon_search_end_ignores_mid_line_eq_y() {
    let base = search_end_body(4096, 128);
    for boundary in [64usize, 128, 256, 1024, 2048, 3968] {
        for delta in -4i64..=4 {
            let at = (boundary as i64 + delta) as usize;
            // The two leading data bytes guarantee the `=` is not at a line
            // start whatever the surrounding structure is.
            let input = splice_at(&base, at, b"QQ=yQQ");
            let simd = run_kernel_whole(&input, true, true, true, false, None).unwrap();
            let reference = run_kernel_whole(&input, true, true, true, true, None).unwrap();
            assert_eq!(
                reference.2,
                RapidyencDecodeEnd::None,
                "mid-line `=y` must not end at boundary={boundary} delta={delta}"
            );
            assert_eq!(simd, reference, "boundary={boundary} delta={delta}");
        }
    }
}

// An escape at the last byte of a window carries `escFirst` into the window
// the probe aborts; the break state must be `Eq` so the scalar rescan
// unescapes the terminator's `\r` before resolving the boundary.
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
#[test]
fn neon_search_end_handles_escape_at_window_edge() {
    let base = search_end_body(4096, 128);
    let cases: [(&[u8], RapidyencDecodeEnd); 3] = [
        (b"\r\n=y", RapidyencDecodeEnd::Control),
        (b"\r\n.\r\n", RapidyencDecodeEnd::Article),
        (b"\r\n.=y", RapidyencDecodeEnd::Control),
    ];
    for (seq, expected_end) in cases {
        for boundary in [128usize, 256, 1024, 2048] {
            let mut input = splice_at(&base, boundary, seq);
            input[boundary - 1] = b'=';
            let simd = run_kernel_whole(&input, true, true, true, false, None).unwrap();
            let reference = run_kernel_whole(&input, true, true, true, true, None).unwrap();
            assert_eq!(
                reference.2, expected_end,
                "reference end for seq={seq:?} boundary={boundary}"
            );
            assert_eq!(simd, reference, "seq={seq:?} boundary={boundary}");
        }
    }
}

// Terminator sequences straddling a chunk entry: the leading `\r\n` lands in
// chunk 1, so only the head resolution can see it. Covers chunk-1 tails of
// `\r`, `\r\n`, `\r\n.`, `\r\n=` and `\r\n.\r`.
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
#[test]
fn neon_search_end_head_resolution_matches_scalar_across_chunk_entry() {
    let base = search_end_body(4096, 128);
    let cases: [(&[u8], RapidyencDecodeEnd); 4] = [
        (b"\r\n=y", RapidyencDecodeEnd::Control),
        (b"\r\n.\r\n", RapidyencDecodeEnd::Article),
        (b"\r\n.=y", RapidyencDecodeEnd::Control),
        (b"\r\n.data", RapidyencDecodeEnd::None),
    ];
    for (seq, expected_end) in cases {
        for at in [1024usize, 1088, 1091] {
            let input = splice_at(&base, at, seq);
            for cut in 1..=seq.len() {
                let split = at + cut;
                let simd = run_kernel_split_once(&input, split, false);
                let reference = run_kernel_split_once(&input, split, true);
                assert_eq!(
                    reference.2, expected_end,
                    "reference end for seq={seq:?} at={at} cut={cut}"
                );
                assert_eq!(simd, reference, "seq={seq:?} at={at} cut={cut}");
            }
        }
    }
}

// The four ways a `\r\n=y` control sequence can sit relative to a 64-byte
// window edge, expressed as the splice offset relative to the boundary.
//
// The SEARCH_END probe answers "does a trailer start in this window?" from the
// window's own 64 bytes; the last three shapes below run off the end of it and
// are only resolvable by the tail carry, tested against the *next* window.
// `-8` is the control: entirely inside one window.
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
const WINDOW_EDGE_OFFSETS: [(i64, &str); 5] = [
    (-8, "\\r\\n=y| entirely within the window"),
    (-4, "\\r\\n=y| ending exactly on the boundary"),
    (-3, "\\r\\n=|y  — `y` in the next window"),
    (-2, "\\r\\n|=y  — `=y` in the next window"),
    (-1, "\\r|\\n=y  — `\\n=y` in the next window"),
];

// A control sequence straddling a 64-byte window edge at every alignment must
// still be found, and a *false* candidate at the same alignments (a line-start
// escape that is not `=y`) must resolve and resume decoding byte-identically.
//
// `=\r\n=y` is included because an `=`-escaped CR still opens a line
// (`Eq` + `\r` -> `Cr`), so the tail classification has to stay byte-literal
// rather than vetoing escaped bytes.
//
// Boundary 3968 is past the last window the flat loop can take on a 4096-byte
// body (`simd_limit` is 4029), so it exercises the post-loop carry flush.
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
#[test]
fn neon_search_end_carry_resolves_trailer_at_every_window_alignment() {
    let base = search_end_body(4096, 128);
    let cases: [(&[u8], RapidyencDecodeEnd); 3] = [
        (b"\r\n=y", RapidyencDecodeEnd::Control),
        // Legitimate line-start escape: a candidate that must NOT end.
        (b"\r\n=Q", RapidyencDecodeEnd::None),
        // Escaped CR still opens the line, so this IS a control sequence.
        (b"=\r\n=y", RapidyencDecodeEnd::Control),
    ];
    let mut covered = 0usize;
    for (seq, expected_end) in cases {
        for boundary in [128usize, 192, 256, 320, 1024, 2048, 3968] {
            for (delta, label) in WINDOW_EDGE_OFFSETS {
                // Anchor on the trailing `\r\n=y`, so the `=\r\n=y` case lines
                // its `\r` up with the boundary the same way the others do.
                let at = (boundary as i64 + delta - (seq.len() as i64 - 4)) as usize;
                let input = splice_at(&base, at, seq);
                let simd = run_kernel_whole(&input, true, true, true, false, None).unwrap();
                let reference = run_kernel_whole(&input, true, true, true, true, None).unwrap();
                assert_eq!(
                    reference.2, expected_end,
                    "reference end for seq={seq:?} boundary={boundary} ({label})"
                );
                assert_eq!(simd, reference, "seq={seq:?} boundary={boundary} ({label})");
                covered += 1;
            }
        }
    }
    assert_eq!(covered, 3 * 7 * 5);
}

// The same window-edge alignments driven through the chunked entry, so the
// carry has to survive a kernel call boundary landing anywhere in or around
// the control sequence (each split also re-phases every later window).
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
#[test]
fn neon_search_end_carry_survives_chunked_entry_at_every_split() {
    let base = search_end_body(4096, 128);
    let cases: [(&[u8], RapidyencDecodeEnd); 3] = [
        (b"\r\n=y", RapidyencDecodeEnd::Control),
        (b"\r\n=Q", RapidyencDecodeEnd::None),
        (b"=\r\n=y", RapidyencDecodeEnd::Control),
    ];
    for (seq, expected_end) in cases {
        for boundary in [1024usize, 2048] {
            for (delta, label) in WINDOW_EDGE_OFFSETS {
                let at = (boundary as i64 + delta - (seq.len() as i64 - 4)) as usize;
                let input = splice_at(&base, at, seq);
                // Splits immediately around the sequence, plus coarse splits
                // that re-phase the windows by every residue mod 64.
                let splits = (at.saturating_sub(6)..=at + seq.len() + 6)
                    .chain((1..64).map(|k| 512 + k * 8))
                    .filter(|&s| s < input.len());
                for split in splits {
                    let simd = run_kernel_split_once(&input, split, false);
                    let reference = run_kernel_split_once(&input, split, true);
                    assert_eq!(
                        reference.2, expected_end,
                        "reference end for seq={seq:?} boundary={boundary} split={split} ({label})"
                    );
                    assert_eq!(
                        simd, reference,
                        "seq={seq:?} boundary={boundary} split={split} ({label})"
                    );
                }
            }
        }
    }
}

// Every line of this body opens with a legitimate `=X` escape, so the scalar
// candidate test fires on essentially every window. Each one must resolve to
// "not an end" and resume the SIMD loop with byte-identical output — the shape
// that would silently fall back to the scalar drain if a false candidate broke
// out of the window loop.
#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
#[test]
fn neon_search_end_line_start_escapes_are_not_trailers() {
    fn line_start_escape_body(lines: usize, columns: usize) -> Vec<u8> {
        let mut body = Vec::with_capacity(lines * (columns + 2));
        for line in 0..lines {
            // `=X` with X in `A..=Z`: never `y`, `=`, `.`, CR or LF.
            body.push(b'=');
            body.push(b'A' + (line % 26) as u8);
            for col in 2..columns {
                body.push(b'a' + ((line + col) % 26) as u8);
            }
            body.extend_from_slice(b"\r\n");
        }
        body
    }

    for columns in [40usize, 63, 64, 65, 128] {
        let body = line_start_escape_body(96, columns);
        let simd = run_kernel_whole(&body, true, true, true, false, None).unwrap();
        let reference = run_kernel_whole(&body, true, true, true, true, None).unwrap();
        assert_eq!(
            reference.2,
            RapidyencDecodeEnd::None,
            "line-start escapes must not end the article (columns={columns})"
        );
        assert_eq!(simd, reference, "columns={columns}");

        // Same body, but really terminated: the run of false candidates must
        // not have disturbed the state the real trailer is found from.
        let mut terminated = body.clone();
        terminated.extend_from_slice(b"=ybegin line=128\r\n");
        let simd = run_kernel_whole(&terminated, true, true, true, false, None).unwrap();
        let reference = run_kernel_whole(&terminated, true, true, true, true, None).unwrap();
        assert_eq!(
            reference.2,
            RapidyencDecodeEnd::Control,
            "terminated body must report Control (columns={columns})"
        );
        assert_eq!(simd, reference, "terminated columns={columns}");
    }
}

// Special-free, line-structured body for the production-shape forced-tier
// differential: `columns` data bytes per line separated by `\r\n`, with no
// `=`, `.`, CR or LF outside those breaks, so the only escape or terminator in
// a body is the one the case splices in.
//
// Deliberately a crate-local restatement of the SIMD-reaching shapes in
// `tests/rapidyenc_decode_diff.rs`: an integration test cannot be imported
// from inside the crate, and this one must also build on x86_64, where
// `search_end_body` above is `cfg`-ed out.
fn production_line_body(len: usize, columns: usize) -> Vec<u8> {
    const DATA: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/-*";
    let mut body = Vec::with_capacity(len + 2);
    let mut col = 0usize;
    let mut idx = 0usize;
    while body.len() < len {
        if col == columns {
            body.extend_from_slice(b"\r\n");
            col = 0;
            continue;
        }
        body.push(DATA[idx % DATA.len()]);
        col += 1;
        idx += 1;
    }
    body.truncate(len);
    body
}

fn production_splice_at(body: &[u8], at: usize, seq: &[u8]) -> Vec<u8> {
    assert!(at + seq.len() <= body.len(), "splice past end of body");
    let mut out = body.to_vec();
    out[at..at + seq.len()].copy_from_slice(seq);
    out
}

// Bodies for the production-shape forced-tier differential: no-end bodies,
// each end/control form swept across a 64-byte window edge (bytes 62..=66 of
// the window starting at 192), a mid-line `=y` that must NOT end, dot-stuffed
// line starts, escapes at the window edge and dense escape runs. Every body
// clears the 128-byte flat-kernel gate.
fn production_shape_bodies() -> Vec<(String, Vec<u8>)> {
    const WINDOW_EDGE: [usize; 5] = [254, 255, 256, 257, 258];
    let base = production_line_body(1024, 128);
    let mut bodies: Vec<(String, Vec<u8>)> = Vec::new();

    // Realistic escape-bearing article bodies, with and without a trailer.
    let payload: Vec<u8> = (0..4096)
        .map(|idx| ((idx * 31 + 17) & 0xff) as u8)
        .collect();
    let encoded = encoded_body_for(&payload, 128);
    bodies.push(("encoded-no-end".to_string(), encoded.clone()));
    let mut with_trailer = encoded;
    with_trailer.extend_from_slice(b"\r\n=yend size=4096 part=1 pcrc32=deadbeef");
    bodies.push(("encoded-yend-trailer".to_string(), with_trailer));
    bodies.push(("clean-no-end".to_string(), base.clone()));

    // Control terminator, article end and the dot-stuffed control form, each
    // swept across the window edge.
    for seq in [b"\r\n=y".as_slice(), b"\r\n.\r\n", b"\r\n.=y"] {
        for at in WINDOW_EDGE {
            bodies.push((
                format!("end{seq:?}@{at}"),
                production_splice_at(&base, at, seq),
            ));
        }
    }

    // `=y` inside a data line is an escaped `y`, never a boundary.
    for at in WINDOW_EDGE {
        bodies.push((
            format!("mid-line-eq-y@{at}"),
            production_splice_at(&base, at, b"QQ=yQQ"),
        ));
    }

    // Escape as the last byte of a window with the terminator opening the next.
    for seq in [b"\r\n=y".as_slice(), b"\r\n.\r\n", b"\r\n.=y"] {
        for boundary in [256usize, 320, 512] {
            let mut body = production_splice_at(&base, boundary, seq);
            body[boundary - 1] = b'=';
            bodies.push((format!("esc-edge{seq:?}@{boundary}"), body));
        }
    }

    // Dot-stuffed line starts, on and off the window edge.
    for at in [128usize, 190, 254, 255, 256, 257] {
        bodies.push((
            format!("dot-stuffed@{at}"),
            production_splice_at(&base, at, b"\r\n..x"),
        ));
    }

    // Dense escape runs straddling the window edge.
    for at in [60usize, 250, 254, 255, 256] {
        bodies.push((
            format!("escape-run@{at}"),
            production_splice_at(&base, at, b"========"),
        ));
    }

    bodies
}

type TierKernelFn = unsafe fn(
    &[u8],
    &mut [u8],
    &mut KernelState,
    bool,
    bool,
    bool,
) -> Result<KernelOutcome, YencError>;

// Every tier kernel the dispatcher can select on this target, with its
// runtime availability gate. Tiers whose features are missing self-skip, so
// the x86 legs compile (and stay meaningful under SDE/Rosetta/CI) on a machine
// that can only run the NEON leg, and vice versa.
fn forced_tier_kernels() -> Vec<(&'static str, bool, TierKernelFn)> {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        vec![
            (
                "sse2",
                is_x86_feature_detected!("sse2"),
                decode_kernel_sse2 as TierKernelFn,
            ),
            (
                "ssse3",
                is_x86_feature_detected!("ssse3"),
                decode_kernel_ssse3 as TierKernelFn,
            ),
            (
                "sse4.1",
                is_x86_feature_detected!("sse4.1") && is_x86_feature_detected!("ssse3"),
                decode_kernel_sse41 as TierKernelFn,
            ),
            (
                "avx",
                is_x86_feature_detected!("avx")
                    && is_x86_feature_detected!("popcnt")
                    && is_x86_feature_detected!("sse4.1")
                    && is_x86_feature_detected!("ssse3"),
                decode_kernel_avx as TierKernelFn,
            ),
            (
                "avx2",
                is_x86_feature_detected!("avx2"),
                decode_kernel_avx2 as TierKernelFn,
            ),
            #[cfg(target_arch = "x86_64")]
            (
                "avx512-vbmi2",
                vbmi2_tier_available(),
                decode_kernel_avx512_vbmi2 as TierKernelFn,
            ),
        ]
    }
    #[cfg(target_arch = "aarch64")]
    {
        vec![("neon", true, decode_kernel_neon as TierKernelFn)]
    }
    #[cfg(target_arch = "arm")]
    {
        vec![(
            "neon",
            arm::neon_available(),
            decode_kernel_neon as TierKernelFn,
        )]
    }
    #[cfg(not(any(
        target_arch = "x86",
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "arm"
    )))]
    {
        Vec::new()
    }
}

// Every tier kernel against the scalar oracle in the PRODUCTION decode shape
// — `dot_unstuffing`, `preserve_pending` and `search_end` all set, which is
// exactly what `decode_rapidyenc_incremental_into` drives — plus the
// `search_end=false` leg of the same preserving shape.
//
// `forced_tier_kernels_match_scalar_with_line_hints` only ever drives
// `(dot=true, preserve=false, search_end=false)`, so no tier's end-detecting
// path had per-tier differential coverage before this.
#[test]
fn forced_tier_kernels_match_scalar_in_production_shape() {
    let tiers = forced_tier_kernels();
    let bodies = production_shape_bodies();

    for (label, body) in &bodies {
        for &hint in &[None, Some(128u32), Some(64)] {
            for &(dot, preserve, search_end) in &[(true, true, true), (true, true, false)] {
                let mut reference = vec![0u8; body.len() + 64];
                let mut reference_state = KernelState::body_with_line_length(hint);
                let reference_outcome = decode_kernel_scalar(
                    body.as_slice(),
                    &mut reference,
                    &mut reference_state,
                    dot,
                    preserve,
                    search_end,
                )
                .unwrap();
                reference.truncate(reference_outcome.written);
                let mut reference_decode_state = DecodeState::new();
                reference_state.write_back(&mut reference_decode_state);

                for &(name, available, kernel) in &tiers {
                    if !available {
                        continue;
                    }
                    let mut output = vec![0u8; body.len() + 64];
                    let mut state = KernelState::body_with_line_length(hint);
                    let outcome = unsafe {
                        kernel(
                            body.as_slice(),
                            &mut output,
                            &mut state,
                            dot,
                            preserve,
                            search_end,
                        )
                    }
                    .unwrap();
                    output.truncate(outcome.written);

                    assert_eq!(
                        (output, outcome.consumed, outcome.end, state),
                        (
                            reference.clone(),
                            reference_outcome.consumed,
                            reference_outcome.end,
                            reference_state,
                        ),
                        "tier {name} body {label} hint={hint:?} dot={dot} \
                             preserve={preserve} search_end={search_end}"
                    );

                    let mut decode_state = DecodeState::new();
                    state.write_back(&mut decode_state);
                    assert_eq!(
                        (
                            decode_state.escape_pending,
                            decode_state.at_line_start,
                            decode_state.dot_pending,
                            decode_state.cr_pending,
                            decode_state.line_length_hint,
                        ),
                        (
                            reference_decode_state.escape_pending,
                            reference_decode_state.at_line_start,
                            reference_decode_state.dot_pending,
                            reference_decode_state.cr_pending,
                            reference_decode_state.line_length_hint,
                        ),
                        "tier {name} DecodeState body {label} hint={hint:?} dot={dot} \
                             preserve={preserve} search_end={search_end}"
                    );
                }
            }
        }
    }
}

// Every tier kernel against the scalar oracle with the input placed at every
// offset from a 64-byte boundary and entered in every decoder state, in the
// end-detecting shape. The AVX2 end search head-aligns its span with scalar
// steps, so the bytes those steps cover (stuffed dots, escapes, `=y` and
// terminators straddling the alignment point) must decode exactly as the
// scalar machine decodes them. Each boundary sequence is spliced at every
// position around the alignment point, and random bodies dense in the bytes
// the boundary rules read cover the remaining orderings.
#[test]
fn forced_tier_end_search_matches_scalar_at_every_alignment() {
    const ALPHABET: &[u8] = b"\r\n.=yAB";
    const SEQUENCES: [&[u8]; 9] = [
        b"\r\n=y",
        b"\r\n.=y",
        b"\r\n.\r\n",
        b"\r\n..",
        b"\r\n.",
        b"\r\n=",
        b"=\r\n",
        b"==",
        b"\r\r\n",
    ];
    const STATES: [DecoderState; 7] = [
        DecoderState::None,
        DecoderState::Eq,
        DecoderState::Cr,
        DecoderState::CrLf,
        DecoderState::CrLfDot,
        DecoderState::CrLfDotCr,
        DecoderState::CrLfEq,
    ];
    let tiers = forced_tier_kernels();
    let mut seed = 0x6a09_e667_f3bc_c909u64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let mut bodies: Vec<(usize, Vec<u8>)> = Vec::new();
    for offset in 0..64usize {
        // The first byte the aligned span starts on, relative to the input.
        let align_at = (64 - offset) % 64;
        for seq in SEQUENCES {
            for shift in 0..9usize {
                let Some(at) = (align_at + shift).checked_sub(5) else {
                    continue;
                };
                let mut body = production_line_body(320, 128);
                body[at..at + seq.len()].copy_from_slice(seq);
                bodies.push((offset, body));
            }
        }
    }
    for round in 0..600usize {
        let len = 129 + (next() % 700) as usize;
        let spacing = 1 + (next() % 24);
        let body = (0..len)
            .map(|_| {
                if next().is_multiple_of(spacing) {
                    ALPHABET[(next() % ALPHABET.len() as u64) as usize]
                } else {
                    b'A' + (next() % 20) as u8
                }
            })
            .collect();
        bodies.push((round % 64, body));
    }

    let mut backing = vec![0u8; 1024 + 128];
    let base = backing.as_ptr().align_offset(64);
    for (offset, body) in &bodies {
        let len = body.len();
        backing[base + offset..base + offset + len].copy_from_slice(body);
        let input = &backing[base + offset..base + offset + len];
        for entry in STATES {
            for preserve in [true, false] {
                let mut reference = vec![0u8; len + 64];
                let mut reference_state = KernelState {
                    state: entry,
                    ..KernelState::body()
                };
                let reference_outcome = decode_kernel_scalar(
                    input,
                    &mut reference,
                    &mut reference_state,
                    true,
                    preserve,
                    true,
                );
                for &(name, available, kernel) in &tiers {
                    if !available {
                        continue;
                    }
                    let mut output = vec![0u8; len + 64];
                    let mut state = KernelState {
                        state: entry,
                        ..KernelState::body()
                    };
                    let outcome =
                        unsafe { kernel(input, &mut output, &mut state, true, preserve, true) };
                    let context = || {
                        format!(
                            "tier {name} offset {offset} entry {entry:?} preserve {preserve} \
                             body {:?}",
                            String::from_utf8_lossy(input)
                        )
                    };
                    match (&reference_outcome, outcome) {
                        (Ok(expected), Ok(actual)) => {
                            assert_eq!(
                                (
                                    &output[..actual.written],
                                    actual.consumed,
                                    actual.end,
                                    state
                                ),
                                (
                                    &reference[..expected.written],
                                    expected.consumed,
                                    expected.end,
                                    reference_state,
                                ),
                                "{}",
                                context()
                            );
                        }
                        (expected, actual) => {
                            assert_eq!(
                                format!("{:?}", expected.as_ref().map(|_| ())),
                                format!("{:?}", actual.map(|_| ())),
                                "{}",
                                context()
                            );
                        }
                    }
                }
            }
        }
    }
}

// One raw end-searching decode of `body` in `stretch`-byte bounded calls:
// the outcome or error, the bytes written, and the folded CRC.
fn raw_stretched(body: &[u8], stretch: usize) -> (Result<KernelOutcome, String>, Vec<u8>, u32) {
    let mut output = vec![0u8; body.len() + 64];
    let mut crc = crate::crc::Crc32::new();
    let outcome = decode_raw_body_until_end_crc_in(body, &mut output, Some(128), &mut crc, stretch)
        .map_err(|err| format!("{err:?}"));
    let written = outcome.as_ref().map_or(0, |outcome| outcome.written);
    output.truncate(written);
    // A failed decode discards whatever the CRC had folded.
    let crc = if outcome.is_ok() { crc.finalize() } else { 0 };
    (outcome, output, crc)
}

// Folding the CRC behind bounded stretches decodes exactly what one
// whole-body call does, for stretches ending at every kind of byte: inside
// escapes, line breaks, stuffed dots, and `=y` or terminator candidates
// straddling the limit, at every input alignment.
#[test]
fn raw_stretches_match_one_whole_call() {
    const ALPHABET: &[u8] = b"\r\n.=yea";
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut below = |n: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % n as u64) as usize
    };
    for case in 0..30_000 {
        let lead = below(64);
        let mut buffer = vec![b'A'; lead];
        let len = 200 + below(3_000);
        let spacing = 1 + below(if case % 3 == 0 { 2 } else { 40 });
        for _ in 0..len {
            if below(spacing) == 0 {
                buffer.push(ALPHABET[below(ALPHABET.len())]);
            } else {
                buffer.push(b'*' + below(80) as u8);
            }
        }
        // End markers placed anywhere, so many straddle a stretch limit.
        if case % 2 == 0 {
            let at = lead + below(len);
            let marker: &[u8] = match below(4) {
                0 => b"\r\n=yend size=1\r\n",
                1 => b"\r\n.\r\n",
                2 => b"=\r\n=yend size=1\r\n",
                _ => b"\r\n.=yend size=1\r\n",
            };
            buffer.splice(at..at, marker.iter().copied());
        }
        let body = &buffer[lead..];
        let whole = raw_stretched(body, usize::MAX);
        for stretch in [64, 128, 192, 320, 1_024] {
            assert_eq!(
                raw_stretched(body, stretch),
                whole,
                "stretch {stretch} lead {lead} body {:?}",
                String::from_utf8_lossy(body)
            );
        }
    }
}

// Escape-dense stream: every byte drawn from the specials and their
// neighbours, so windows hold `=` chains, bare and escaped breaks, stuffed
// dots and end-sequence near misses at every offset.
fn escape_dense_stream(seed: &mut u64, len: usize) -> Vec<u8> {
    const ALPHABET: &[u8] = b"==\r\n.yA\xd6\x2a\x00\xff";
    (0..len)
        .map(|_| ALPHABET[(lcg(seed) % ALPHABET.len() as u64) as usize])
        .collect()
}

// One forced-tier call against the scalar kernel at a given source and
// destination alignment, comparing output, consumption, end and state.
fn sweep_case(
    label: &str,
    kernel: TierKernelFn,
    body: &[u8],
    src_align: usize,
    dst_align: usize,
    entry: DecoderState,
    mode: (bool, bool, bool),
) {
    let (dot, preserve, search) = mode;
    let mut src_buf = vec![0u8; body.len() + 32];
    src_buf[src_align..src_align + body.len()].copy_from_slice(body);
    let input = &src_buf[src_align..src_align + body.len()];

    let run = |simd: bool| {
        let mut out_buf = vec![0u8; body.len() + 48];
        let mut state = KernelState {
            state: entry,
            ..KernelState::body()
        };
        let output = &mut out_buf[dst_align..];
        let outcome = if simd {
            // SAFETY: the tier's availability gate was checked by the caller,
            // and `output` is longer than `input`.
            unsafe { kernel(input, output, &mut state, dot, preserve, search) }
        } else {
            decode_kernel_scalar(input, output, &mut state, dot, preserve, search)
        };
        outcome
            .map(|o| {
                let written = output[..o.written].to_vec();
                (written, o.consumed, o.end, state)
            })
            .map_err(|err| err.to_string())
    };
    let simd = run(true);
    let scalar = run(false);
    assert_eq!(
        simd,
        scalar,
        "{label}: len={} src_align={src_align} dst_align={dst_align} entry={entry:?} mode={mode:?} body={body:?}",
        body.len()
    );
}

// Every tier against scalar at every length from 0 through well past two
// windows beyond the flat loop's entry (64-byte windows enter above 128
// bytes, 32-byte windows above 64), at every source and destination
// alignment 0..15, over random, adversarial and escape-dense bytes, in every
// mode and the entry states the loop takes.
#[test]
fn forced_tier_kernels_match_scalar_at_every_length_and_alignment() {
    let tiers: Vec<_> = forced_tier_kernels()
        .into_iter()
        .filter(|(_, available, _)| *available)
        .collect();
    if tiers.is_empty() {
        return;
    }
    const MAX_LEN: usize = 330;
    let modes = [
        (true, true, true),
        (true, true, false),
        (false, true, false),
        (false, true, true),
    ];
    let entries = [
        DecoderState::CrLf,
        DecoderState::None,
        DecoderState::Eq,
        DecoderState::Cr,
    ];
    let mut seed = 0x5eed_a11a_u64;
    let adversarial = adversarial_stream(&mut seed, MAX_LEN + 64);
    let dense = escape_dense_stream(&mut seed, MAX_LEN);
    let random: Vec<u8> = (0..MAX_LEN).map(|_| lcg(&mut seed) as u8).collect();
    let sources: [(&str, &[u8]); 3] = [
        ("adversarial", &adversarial[..MAX_LEN]),
        ("escape-dense", &dense),
        ("random", &random),
    ];

    for (tier, _, kernel) in &tiers {
        for (name, source) in sources {
            let label = format!("{tier}/{name}");
            for len in 0..=MAX_LEN {
                // Every source alignment at every length; the destination
                // alignment and entry state rotate with it.
                for src_align in 0..16 {
                    let dst_align = (src_align * 7 + len) % 16;
                    let entry = entries[(len + src_align) % entries.len()];
                    let mode = modes[(len / 3 + src_align) % modes.len()];
                    sweep_case(
                        &label,
                        *kernel,
                        &source[..len],
                        src_align,
                        dst_align,
                        entry,
                        mode,
                    );
                }
            }
            // Every source x destination alignment pair at lengths around the
            // window and loop boundaries, in every mode.
            for len in [31usize, 32, 33, 63, 64, 65, 66, 97, 128, 129, 130, 161, 257] {
                for src_align in 0..16 {
                    for dst_align in 0..16 {
                        for mode in modes {
                            sweep_case(
                                &label,
                                *kernel,
                                &source[..len],
                                src_align,
                                dst_align,
                                DecoderState::CrLf,
                                mode,
                            );
                        }
                    }
                }
            }
        }
    }
}

// On 32-bit ARM the dispatcher selects the NEON tier exactly when the CPU
// reports NEON, and that tier is the assembly kernel, not the scalar one.
#[cfg(target_arch = "arm")]
#[test]
fn arm_dispatch_selects_neon_when_the_cpu_has_it() {
    let neon = arm::neon_available();
    eprintln!(
        "arm: neon_available={neon} tier={}",
        selected_decoder_tier().as_str()
    );
    let expected = if neon {
        SelectedDecoderTier::Neon
    } else {
        SelectedDecoderTier::Scalar
    };
    assert_eq!(selected_decoder_tier(), expected);
}
