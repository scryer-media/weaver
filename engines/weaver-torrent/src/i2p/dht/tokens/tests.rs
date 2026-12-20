// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::i2p::dht::id::testing::node_with_id;

/// Draws counting up from 1, so every token differs.
fn counting() -> Random {
    let next = Arc::new(AtomicU64::new(1));
    Arc::new(move |bytes: &mut [u8]| {
        let n = next.fetch_add(1, Ordering::Relaxed).to_be_bytes();
        bytes.copy_from_slice(&n[..bytes.len()]);
        Ok(())
    })
}

#[test]
fn a_token_is_taken_back_only_from_its_node_within_its_lifetime() {
    let now = Instant::now();
    let random = counting();
    let mut tokens = Tokens::default();
    let node = node_with_id([1; 20], 6891, 1);
    let other = node_with_id([2; 20], 6891, 2);
    let token = tokens.issue(node, now, &random).unwrap();
    assert_eq!(tokens.redeem(&token, &node.id, now), Some(node));
    assert_eq!(
        tokens.redeem(
            &token,
            &node.id,
            now + TOKEN_LIFETIME - Duration::from_secs(1)
        ),
        Some(node)
    );
    assert_eq!(tokens.redeem(&token, &other.id, now), None);
    assert_eq!(tokens.redeem(&token, &node.id, now + TOKEN_LIFETIME), None);
    assert_eq!(tokens.redeem(&token[..7], &node.id, now), None);
    assert_eq!(tokens.redeem(&[0; 8], &node.id, now), None);
}

#[test]
fn at_most_max_issued_are_held_the_oldest_giving_way() {
    let now = Instant::now();
    let random = counting();
    let mut tokens = Tokens::default();
    let node = node_with_id([1; 20], 6891, 1);
    let first = tokens.issue(node, now, &random).unwrap();
    for _ in 0..MAX_ISSUED {
        tokens.issue(node, now, &random).unwrap();
    }
    assert_eq!(tokens.len(), MAX_ISSUED);
    assert_eq!(tokens.redeem(&first, &node.id, now), None);
}

#[test]
fn expired_tokens_are_dropped_and_their_room_given_back() {
    let now = Instant::now();
    let random = counting();
    let mut tokens = Tokens::default();
    let node = node_with_id([1; 20], 6891, 1);
    for _ in 0..1000 {
        tokens.issue(node, now, &random).unwrap();
    }
    let kept = tokens
        .issue(node, now + Duration::from_secs(1), &random)
        .unwrap();
    tokens.expire(now + TOKEN_LIFETIME);
    assert_eq!(tokens.len(), 1);
    assert!(tokens.issued.capacity() < 1000);
    assert!(tokens.order.capacity() < 1000);
    assert_eq!(
        tokens.redeem(&kept, &node.id, now + TOKEN_LIFETIME),
        Some(node)
    );
    tokens.expire(now + TOKEN_LIFETIME + Duration::from_secs(1));
    assert_eq!(tokens.len(), 0);
}

#[test]
fn no_token_without_the_random_source() {
    let failing: Random = Arc::new(|_: &mut [u8]| Err(getrandom::Error::UNEXPECTED));
    let mut tokens = Tokens::default();
    let node = node_with_id([1; 20], 6891, 1);
    assert_eq!(
        tokens.issue(node, Instant::now(), &failing),
        Err(Undrawn::Random)
    );
    assert_eq!(tokens.len(), 0);
    // A source that keeps drawing a token already out gives none either.
    let same: Random = Arc::new(|bytes: &mut [u8]| {
        bytes.fill(7);
        Ok(())
    });
    tokens.issue(node, Instant::now(), &same).unwrap();
    assert_eq!(
        tokens.issue(node, Instant::now(), &same),
        Err(Undrawn::Taken)
    );
    assert_eq!(tokens.len(), 1);
}
