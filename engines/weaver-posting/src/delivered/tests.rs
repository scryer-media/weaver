// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

#[test]
fn set_get_and_count_track_each_part_once() {
    let mut parts = DeliveredParts::new(130);
    assert_eq!(parts.parts(), 130);
    assert_eq!(parts.count(), 0);
    assert!(parts.set(0));
    assert!(parts.set(129));
    assert!(!parts.set(129));
    assert!(parts.get(0) && parts.get(129));
    assert!(!parts.get(1) && !parts.get(130) && !parts.get(u32::MAX));
    assert_eq!(parts.count(), 2);
    assert!(!parts.is_complete());
    for index in 0..130 {
        parts.set(index);
    }
    assert_eq!(parts.count(), 130);
    assert!(parts.is_complete());
    assert_eq!(parts.next_missing(0), None);
}

#[test]
fn next_missing_skips_whole_words() {
    let mut parts = DeliveredParts::new(200);
    for index in 0..150 {
        parts.set(index);
    }
    parts.set(151);
    assert_eq!(parts.next_missing(0), Some(150));
    assert_eq!(parts.next_missing(151), Some(152));
    assert_eq!(parts.next_missing(64), Some(150));
    for index in 150..200 {
        parts.set(index);
    }
    assert_eq!(parts.next_missing(0), None);
    assert_eq!(parts.next_missing(500), None);
    // A count that ends inside a word: the spare bits are not parts.
    let mut short = DeliveredParts::new(3);
    short.set(0);
    short.set(1);
    short.set(2);
    assert_eq!(short.next_missing(0), None);
    assert_eq!(DeliveredParts::new(0).next_missing(0), None);
    assert!(DeliveredParts::new(0).is_complete());
}

#[test]
#[should_panic(expected = "part 3 of 3")]
fn setting_a_part_past_the_end_panics() {
    DeliveredParts::new(3).set(3);
}

#[test]
fn bytes_round_trip() {
    for count in [0u32, 1, 63, 64, 65, 1_000] {
        let mut parts = DeliveredParts::new(count);
        for index in (0..count).step_by(3) {
            parts.set(index);
        }
        let bytes = parts.to_bytes();
        assert_eq!(bytes.len(), 5 + count.div_ceil(64) as usize * 8);
        assert_eq!(bytes[0], 1);
        assert_eq!(&bytes[1..5], &count.to_le_bytes());
        assert_eq!(DeliveredParts::from_bytes(&bytes), Ok(parts));
    }
}

#[test]
fn bad_records_are_refused() {
    let mut parts = DeliveredParts::new(70);
    parts.set(69);
    let good = parts.to_bytes();

    assert_eq!(
        DeliveredParts::from_bytes(&[]),
        Err(DeliveredDecodeError::Truncated { len: 0 })
    );
    assert_eq!(
        DeliveredParts::from_bytes(&good[..3]),
        Err(DeliveredDecodeError::Truncated { len: 3 })
    );
    let mut version = good.clone();
    version[0] = 2;
    assert_eq!(
        DeliveredParts::from_bytes(&version),
        Err(DeliveredDecodeError::Version { version: 2 })
    );
    assert_eq!(
        DeliveredParts::from_bytes(&good[..good.len() - 1]),
        Err(DeliveredDecodeError::Length {
            count: 70,
            expected: 21,
            len: 20,
        })
    );
    let mut long = good.clone();
    long.push(0);
    assert!(matches!(
        DeliveredParts::from_bytes(&long),
        Err(DeliveredDecodeError::Length { .. })
    ));
    let mut past = good.clone();
    // Part 70 is bit 6 of the second word, past the count.
    past[5 + 8] |= 1 << 6;
    assert_eq!(
        DeliveredParts::from_bytes(&past),
        Err(DeliveredDecodeError::BitPastCount { count: 70 })
    );
}

// Every prefix of a good record, and a run of arbitrary records, decode or
// refuse without panicking.
#[test]
fn truncated_and_garbage_records_never_panic() {
    let mut parts = DeliveredParts::new(300);
    for index in (0..300).step_by(7) {
        parts.set(index);
    }
    let good = parts.to_bytes();
    for len in 0..good.len() {
        assert!(DeliveredParts::from_bytes(&good[..len]).is_err(), "{len}");
    }

    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for _ in 0..5_000 {
        let len = (next() % 64) as usize;
        let mut bytes: Vec<u8> = (0..len).map(|_| next() as u8).collect();
        if let Some(first) = bytes.first_mut()
            && next() % 2 == 0
        {
            *first = 1;
        }
        if let Ok(decoded) = DeliveredParts::from_bytes(&bytes) {
            assert_eq!(decoded.to_bytes(), bytes);
            assert!(decoded.count() <= decoded.parts());
        }
    }
    // A huge count with no words is refused on length, not allocated.
    let mut huge = vec![1];
    huge.extend_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        DeliveredParts::from_bytes(&huge),
        Err(DeliveredDecodeError::Length { .. })
    ));
}
