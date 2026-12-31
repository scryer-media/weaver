// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

#[test]
fn repeated_build_failures_back_off_without_accelerating_idle_or_overflowing() {
    let mut paths = Paths::new(None, Instant::now());
    let retry = Duration::from_secs(2);
    for expected in [2, 2, 4, 4, 4, 8, 8, 8, 16, 16, 16, 32] {
        assert_eq!(paths.failed_build(retry).as_secs(), expected);
    }
    for _ in 0..300 {
        assert_eq!(paths.failed_build(retry).as_secs(), 32);
    }
    paths.failures = 0;
    assert_eq!(paths.failed_build(Duration::from_secs(15)).as_secs(), 15);
}

#[test]
fn a_build_credits_every_hop_a_refusal_one_hop_and_silence_a_share_of_each() {
    use recovery::Outcome;
    let [a, b, c] = [1, 2, 3].map(|n| RouterHash::new([n; 32]));
    let mut build = Build {
        id: TunnelId::fixture(1),
        inbound: true,
        started: Instant::now(),
        slot: Slot::Held,
        hops: vec![a, b, c],
        refused: None,
        near: crate::events::Near::Dialled,
    };
    use recovery::Decline::{Bandwidth, Critical};
    let built = Outcome::Built { ms: 40 };
    assert_eq!(
        build.outcomes(true, 40),
        [(a, built), (b, built), (c, built)]
    );
    let silent = Outcome::Silent {
        hops: std::num::NonZeroU8::new(3).unwrap(),
    };
    assert_eq!(
        build.outcomes(false, 40),
        [(a, silent), (b, silent), (c, silent)]
    );
    assert_eq!(build.declined(false).count(), 0);
    // Hops 1 and 3 refuse with different classes; hop 2 agreed.
    let codes = {
        use weaver_i2p_proto::build::{Code, Replies};
        Replies::from_codes(&[Code::Bandwidth, Code::Agree, Code::Critical])
    };
    build.refused = Some(recovery::Replies::of(&build.hops, &codes));
    let agreed = Outcome::Agreed { ms: 40 };
    assert_eq!(
        build.outcomes(false, 40),
        [(a, Outcome::Refused), (b, agreed), (c, Outcome::Refused)]
    );
    assert_eq!(
        build.declined(false).collect::<Vec<_>>(),
        [(a, Bandwidth), (c, Critical)]
    );
    assert_eq!(build.declined(true).count(), 0);
    // A built tunnel credits every hop, even after a stale refusal.
    assert_eq!(
        build.outcomes(true, 40),
        [(a, built), (b, built), (c, built)]
    );
}

#[test]
fn a_failed_inbound_tunnel_leaves_the_live_set_and_drains_while_an_outbound_one_is_removed() {
    let [i1, i2, o1, o2] = [1, 2, 3, 4].map(TunnelId::fixture);
    let mut live = [vec![i1, i2], vec![o1, o2]];
    let mut seen = (Vec::new(), Vec::new());
    assert!(retire(
        &mut live,
        &[i1, o1],
        &mut seen,
        |(drained, _), id| {
            drained.push(id);
            true
        },
        |(_, removed), id| removed.push(id),
        |_, _| {},
    ));
    // The next lease set is built from the live set alone.
    assert!(live == [vec![i2], vec![o2]]);
    assert!(seen == (vec![i1], vec![o1]));
    // With no room to drain, or no address, it is removed.
    let mut removed = Vec::new();
    assert!(retire(
        &mut live,
        &[i2],
        &mut removed,
        |_, _| false,
        |removed, id| removed.push(id),
        |_, _| {},
    ));
    assert!(removed == [i2]);
}
