// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

const JOBS: u64 = 25;

async fn paged() -> Rig {
    rig(Seed {
        jobs: (101..=100 + JOBS)
            .map(|id| job(id, JobStatus::Queued))
            .collect(),
        history: (201..=200 + JOBS)
            .map(|id| finished(id, HistoryStatus::Complete))
            .collect(),
        ..Seed::default()
    })
    .await
}

// `build_queue`, api.py:1787-1813: the totals are the queue's, not the
// page's, and `index` is a job's place in the queue.
#[tokio::test]
async fn a_queue_page_is_a_slice_with_the_queues_totals() {
    let rig = paged().await;
    let whole = slot_ids(&rig.queue(&[("start", "0"), ("limit", "0")]).await);
    assert_eq!(whole.len(), 25);
    for (start, expected) in [(0, &whole[..10]), (10, &whole[10..20]), (20, &whole[20..])] {
        let queue = rig
            .queue(&[("start", &start.to_string()), ("limit", "10")])
            .await;
        assert_eq!(slot_ids(&queue), expected, "{start}");
        assert_eq!(slots(&queue)[0]["index"], start);
        assert_eq!(queue["start"], start);
        assert_eq!(queue["limit"], 10);
        assert_eq!(queue["finish"], start + 10);
        assert_eq!(queue["noofslots"], 25);
        assert_eq!(queue["noofslots_total"], 25);
        assert_eq!(queue["mb"], "2500.00");
        assert_eq!(queue["mbleft"], "1875.00");
    }
    let past = rig.queue(&[("start", "50"), ("limit", "10")]).await;
    assert_eq!(past["slots"], json!([]));
    assert_eq!(past["noofslots"], 25);
}

// Sonarr SabnzbdProxy.cs GetQueue, L116: no limit is every job. Scryer
// sabnzbd.rs queue_items reads fewer slots than `noofslots` as a cut reply.
#[tokio::test]
async fn a_queue_read_without_a_limit_is_whole() {
    let rig = paged().await;
    let unlimited: [&[(&str, &str)]; 2] = [&[], &[("start", "0"), ("limit", "0")]];
    for params in unlimited {
        let queue = rig.queue(params).await;
        assert_eq!(slots(&queue).len(), 25);
        assert_eq!(queue["noofslots"], 25);
    }
}

// Sonarr SabnzbdProxy.cs GetHistory, L130: the newest `limit`;
// `fetch_history`, database.py:445-505, counts every match.
#[tokio::test]
async fn a_history_page_is_the_newest_with_the_whole_count() {
    let rig = paged().await;
    let newest_first: Vec<u64> = (201..=225).rev().collect();
    for (start, expected) in [
        (0, &newest_first[..10]),
        (10, &newest_first[10..20]),
        (20, &newest_first[20..]),
    ] {
        let history = rig
            .history(&[
                ("start", &start.to_string()),
                ("limit", "10"),
                ("category", "tv"),
            ])
            .await;
        assert_eq!(slot_ids(&history), expected, "{start}");
        assert_eq!(history["noofslots"], 25);
    }
    // Scryer sabnzbd.rs completed_download_for_source: an empty page ends
    // its search.
    let past = rig.history(&[("start", "50"), ("limit", "10")]).await;
    assert_eq!(past["slots"], json!([]));
    assert_eq!(past["noofslots"], 25);
}

// `build_history`, api.py:2128-2198: jobs in post-processing fill the first
// page before any ended job, and count.
#[tokio::test]
async fn a_history_page_runs_on_from_post_processing_into_the_ended_jobs() {
    let rig = rig(Seed {
        jobs: vec![
            job(101, JobStatus::Extracting),
            job(102, JobStatus::Repairing),
            job(103, JobStatus::Verifying),
        ],
        history: (201..=205)
            .map(|id| finished(id, HistoryStatus::Complete))
            .collect(),
        ..Seed::default()
    })
    .await;
    let whole = slot_ids(&rig.history(&[("start", "0"), ("limit", "60")]).await);
    assert_eq!(whole.len(), 8);
    assert!(whole[..3].iter().all(|id| (101..=103).contains(id)));
    assert_eq!(whole[3..], [205, 204, 203, 202, 201]);
    for start in [0, 2, 4, 6] {
        let page = rig
            .history(&[("start", &start.to_string()), ("limit", "2")])
            .await;
        assert_eq!(slot_ids(&page), whole[start..start + 2], "{start}");
        assert_eq!(page["noofslots"], 8);
        assert_eq!(page["ppslots"], 3);
    }
}
