// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::time::Duration;

use super::*;

const CAP: u64 = 10_000_000;
const EGRESS: u32 = 1;

// Seeding's grant with no posting lane open is the limit itself, for every
// limit, use and history: what seeding was given before posting existed.
#[test]
fn seeding_keeps_the_whole_limit_while_no_posting_lane_is_open() {
    let caps = [
        None,
        Some(0),
        Some(1),
        Some(7),
        Some(CAP),
        Some(u64::MAX / 4),
    ];
    let uses = [0, 1, 2_000_000, CAP, 3 * CAP];
    let upload = PostingUpload::default();
    // A lane that opened and closed again leaves nothing behind.
    upload.lane(EGRESS, true);
    upload.lane(EGRESS, false);
    for cap in caps {
        for used in uses {
            for seeding in [true, false] {
                // The old rate, as the pipeline gave it: the global limit.
                let old = cap;
                assert_eq!(upload.share_global(cap, seeding, used), old);
                let entries = [
                    EgressUpload {
                        egress_id: EGRESS,
                        allowance: cap,
                        seeding_used: used,
                    },
                    EgressUpload {
                        egress_id: 2,
                        allowance: None,
                        seeding_used: used,
                    },
                ];
                // The old per-egress rate: the egress's allowance.
                assert_eq!(upload.share_egresses(&entries), vec![cap, None]);
            }
        }
        upload.sample();
    }
}

// A run of measured ticks: posting sends all it is given, seeding sends what
// it wants up to what it is given. Returns the last grants, seeding's first.
async fn run_global(upload: &PostingUpload, seeding_wants: u64) -> (u64, u64) {
    let mut seeding_used = 0;
    let mut grants = (0, 0);
    for _ in 0..8 {
        upload.sample();
        let seeding = upload.share_global(Some(CAP), true, seeding_used).unwrap();
        let posting = upload.global_grant().unwrap();
        assert!(seeding + posting <= CAP, "{seeding} + {posting}");
        upload.charge(EGRESS, posting);
        seeding_used = seeding_wants.min(seeding);
        tokio::time::advance(Duration::from_secs(1)).await;
        grants = (seeding, posting);
    }
    grants
}

// Plan 21.5 test 6, globally. Seeding wanting 2 MB/s of a 10 MB/s limit keeps
// what it uses and a fifth more (the predicate's headroom, so it does not
// press next tick), so posting gets 7.6 MB/s; both wanting all get 5 each.
#[tokio::test(start_paused = true)]
async fn seeding_and_posting_share_the_global_limit_evenly_and_lend_what_they_leave() {
    let upload = PostingUpload::default();
    upload.lane(EGRESS, true);
    upload.article(EGRESS, true);
    assert_eq!(run_global(&upload, 2_000_000).await, (2_400_000, 7_600_000));
    assert_eq!(run_global(&upload, CAP).await, (5_000_000, 5_000_000));
    // Posting idle: seeding has the limit back.
    upload.article(EGRESS, false);
    upload.lane(EGRESS, false);
    upload.sample();
    assert_eq!(upload.share_global(Some(CAP), true, CAP), Some(CAP));
}

// Plan 21.5 test 6, on one egress.
#[tokio::test(start_paused = true)]
async fn seeding_and_posting_share_an_egress_evenly_and_lend_what_they_leave() {
    let upload = PostingUpload::default();
    upload.lane(EGRESS, true);
    upload.article(EGRESS, true);
    let run = async |wants: u64| {
        let mut seeding_used = 0;
        let mut grants = (0, 0);
        for _ in 0..8 {
            upload.sample();
            let seeding = upload.share_egresses(&[EgressUpload {
                egress_id: EGRESS,
                allowance: Some(CAP),
                seeding_used,
            }])[0]
                .unwrap();
            let posting = upload.egress_grant(EGRESS).unwrap();
            assert!(seeding + posting <= CAP, "{seeding} + {posting}");
            upload.charge(EGRESS, posting);
            seeding_used = wants.min(seeding);
            tokio::time::advance(Duration::from_secs(1)).await;
            grants = (seeding, posting);
        }
        grants
    };
    assert_eq!(run(2_000_000).await, (2_400_000, 7_600_000));
    assert_eq!(run(CAP).await, (5_000_000, 5_000_000));
    // Seeding gone from the egress: posting's grant there is lifted.
    upload.share_egresses(&[]);
    assert_eq!(upload.egress_grant(EGRESS), None);
}

// Without torrents, posting has the whole global limit; a limit of zero
// closes it and rings its holders, and opening it rings them again.
#[test]
fn posting_alone_has_the_whole_limit_and_a_zero_limit_rings() {
    let upload = PostingUpload::default();
    upload.lane(EGRESS, true);
    let mut changes = upload.subscribe();
    assert_eq!(upload.share_global(Some(CAP), false, 0), Some(CAP));
    assert_eq!(upload.global_grant(), Some(CAP));
    assert!(!changes.has_changed().unwrap());
    upload.share_global(Some(0), false, 0);
    assert_eq!(upload.global_grant(), Some(0));
    assert!(changes.has_changed().unwrap());
    changes.mark_unchanged();
    upload.share_global(Some(0), false, 0);
    assert!(!changes.has_changed().unwrap());
    upload.share_global(None, false, 0);
    assert_eq!(upload.global_grant(), None);
    assert!(changes.has_changed().unwrap());
}

#[test]
fn charges_count_per_egress_and_names_fall_back_to_the_id() {
    let upload = PostingUpload::default();
    upload.set_names([(EGRESS, "Home".to_string())]);
    upload.charge(EGRESS, 10);
    upload.charge(EGRESS, 5);
    assert_eq!(upload.sent(EGRESS), 15);
    assert_eq!(upload.sent(2), 0);
    assert_eq!(upload.name(EGRESS), "Home");
    assert_eq!(upload.name(2), "2");
}

// An open lane with no article in flight holds a hundredth of the limit and
// seeding the rest. An article starting takes posting's grant at once, and
// the shares give it that until a measurement shows posting sending. Once
// its last article ends, with none started since the last measurement, the
// lane is back to the hundredth, however much it sent before.
#[tokio::test(start_paused = true)]
async fn an_open_lane_holds_a_hundredth_and_an_article_takes_its_grant_when_it_starts() {
    let upload = PostingUpload::default();
    upload.sample();
    upload.lane(EGRESS, true);
    assert_eq!(
        upload.share_global(Some(CAP), true, CAP),
        Some(CAP - CAP / 100)
    );
    assert_eq!(upload.global_grant(), Some(CAP / 100));

    upload.article(EGRESS, true);
    assert_eq!(upload.global_grant(), Some(5_000_000));
    assert_eq!(upload.share_global(Some(CAP), true, CAP), Some(5_000_000));
    assert_eq!(upload.global_grant(), Some(5_000_000));

    // Measured sending, it keeps its share.
    upload.charge(EGRESS, 5_000_000);
    tokio::time::advance(Duration::from_secs(1)).await;
    upload.sample();
    assert_eq!(upload.share_global(Some(CAP), true, CAP), Some(5_000_000));

    // Its article ended, none started since the measurement: the lane is
    // idle, though it sent its whole share over the last one.
    upload.article(EGRESS, false);
    assert_eq!(
        upload.share_global(Some(CAP), true, CAP),
        Some(CAP - CAP / 100)
    );
    assert_eq!(upload.global_grant(), Some(CAP / 100));

    // An article started and ended between two measurements counts until
    // the next one.
    upload.article(EGRESS, true);
    upload.article(EGRESS, false);
    assert_eq!(upload.share_global(Some(CAP), true, CAP), Some(5_000_000));
    tokio::time::advance(Duration::from_secs(1)).await;
    upload.sample();
    assert_eq!(
        upload.share_global(Some(CAP), true, CAP),
        Some(CAP - CAP / 100)
    );
}

// The same on one egress seeding runs on; another egress is left alone.
#[tokio::test(start_paused = true)]
async fn an_open_lane_on_an_egress_holds_a_hundredth_until_an_article_starts_there() {
    let upload = PostingUpload::default();
    upload.sample();
    upload.lane(EGRESS, true);
    upload.lane(2, true);
    let entries = |used: u64| {
        [
            EgressUpload {
                egress_id: EGRESS,
                allowance: Some(CAP),
                seeding_used: used,
            },
            EgressUpload {
                egress_id: 2,
                allowance: Some(CAP),
                seeding_used: used,
            },
        ]
    };
    let idle = Some(CAP - CAP / 100);
    assert_eq!(upload.share_egresses(&entries(CAP)), vec![idle, idle]);
    assert_eq!(upload.egress_grant(EGRESS), Some(CAP / 100));

    upload.article(EGRESS, true);
    assert_eq!(upload.egress_grant(EGRESS), Some(5_000_000));
    assert_eq!(upload.egress_grant(2), Some(CAP / 100));
    assert_eq!(
        upload.share_egresses(&entries(CAP)),
        vec![Some(5_000_000), idle]
    );

    upload.article(EGRESS, false);
    upload.charge(EGRESS, 5_000_000);
    tokio::time::advance(Duration::from_secs(1)).await;
    upload.sample();
    assert_eq!(upload.share_egresses(&entries(CAP)), vec![idle, idle]);
    assert_eq!(upload.egress_grant(EGRESS), Some(CAP / 100));
}

// Seeding wanting less than its share leaves posting the rest at the start
// of an article, and a grant of no limit or a zero limit is left as it is.
#[tokio::test(start_paused = true)]
async fn an_article_starting_takes_what_seeding_leaves_and_keeps_no_limit_and_zero() {
    let upload = PostingUpload::default();
    upload.sample();
    upload.lane(EGRESS, true);
    upload.share_global(Some(CAP), true, 2_000_000);
    tokio::time::advance(Duration::from_secs(1)).await;
    upload.sample();
    upload.share_global(Some(CAP), true, 2_000_000);
    assert_eq!(upload.global_grant(), Some(CAP / 100));
    upload.article(EGRESS, true);
    assert_eq!(upload.global_grant(), Some(7_600_000));
    upload.article(EGRESS, false);

    for cap in [None, Some(0)] {
        tokio::time::advance(Duration::from_secs(1)).await;
        upload.sample();
        upload.share_global(cap, true, CAP);
        upload.article(EGRESS, true);
        assert_eq!(upload.global_grant(), cap);
        upload.article(EGRESS, false);
    }
}

// Seeding sending nothing on an egress: an idle lane leaves it all but the
// hundredth, and an article starting there takes all but seeding's probe.
#[test]
fn an_article_on_an_egress_seeding_leaves_idle_takes_all_but_its_probe() {
    let upload = PostingUpload::default();
    let entry = [EgressUpload {
        egress_id: EGRESS,
        allowance: Some(1_000_000),
        seeding_used: 0,
    }];
    upload.lane(EGRESS, true);
    assert_eq!(upload.share_egresses(&entry), vec![Some(990_000)]);
    assert_eq!(upload.egress_grant(EGRESS), Some(10_000));
    upload.article(EGRESS, true);
    assert_eq!(upload.egress_grant(EGRESS), Some(990_000));
    assert_eq!(upload.share_egresses(&entry), vec![Some(10_000)]);
    upload.article(EGRESS, false);
    upload.lane(EGRESS, false);
    upload.sample();
    assert_eq!(upload.share_egresses(&entry), vec![Some(1_000_000)]);
}
