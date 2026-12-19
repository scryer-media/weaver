// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

const MIB: usize = 1024 * 1024;
const GIB: u64 = 1024 * 1024 * 1024;

#[test]
fn an_uncapped_host_sizes_as_the_four_to_eight_gib_tier() {
    let uncapped = BacklogSizing::for_runtime_memory(32 * GIB, None);
    assert_eq!(uncapped.base_bytes, 144 * MIB);
    assert_eq!(uncapped.pending_writes_per_file, 16);
}

#[test]
fn a_container_sizes_from_its_memory_limit() {
    let capped = BacklogSizing::for_runtime_memory(32 * GIB, Some(1536 * 1024 * 1024));
    assert_eq!(capped.base_bytes, 48 * MIB);
    assert_eq!(capped.pending_writes_per_file, 4);

    // A limit above the free memory still names the tier.
    let large = BacklogSizing::for_runtime_memory(GIB, Some(64 * GIB));
    assert_eq!(large.base_bytes, 384 * MIB);
    assert_eq!(large.pending_writes_per_file, 16);
}

// A limit bounds a size up to the address space and no further.
#[test]
fn a_limit_past_the_address_space_bounds_nothing() {
    assert_eq!(at_most(5, 4 * GIB), 5);
    assert_eq!(at_most(5 * MIB, MIB as u64), MIB);
    #[cfg(target_pointer_width = "64")]
    assert_eq!(at_most(usize::MAX, 4 * GIB), 4 << 30);
    #[cfg(target_pointer_width = "32")]
    assert_eq!(at_most(usize::MAX, 4 * GIB), usize::MAX);
}

// The decode backlog is capped at 4 GiB where that is addressable, and by
// its memory ceiling everywhere.
#[test]
fn the_decode_backlog_cap_holds_on_every_width() {
    #[cfg(target_pointer_width = "64")]
    assert_eq!(
        decode_backlog_bytes(usize::MAX, 144 * MIB, 144 * MIB),
        4 << 30
    );

    // A 32-bit ceiling is never above 3 GiB.
    let three_gib = usize::try_from(3 * GIB).unwrap();
    assert_eq!(
        decode_backlog_bytes(three_gib, 144 * MIB, 144 * MIB),
        three_gib / 8
    );
    assert_eq!(
        decode_backlog_bytes(three_gib, 96 * MIB, 384 * MIB),
        three_gib / 8
    );
}
