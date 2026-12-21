// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An article a server refuses goes back to its place in the queue, so the
// next server asks for it before the articles behind it. A post whose files
// each kept their first article and whose every other article every server
// refuses is booked lost from its first articles on, and given up well
// before the servers have walked the whole of it.

use std::sync::atomic::Ordering;
use weaver_server_composition::JobId;
use weaver_server_pipeline::DownloadWork;
use weaver_server_pipeline::pipeline::tests::{
    dispatch_fixture::DispatchFixture, segmented_job_spec,
};

const FILES: u32 = 20;
const ARTICLES: u32 = 200;

// A post of `files` files of `articles` articles each, its first articles
// landed.
async fn post(
    temp_dir: &tempfile::TempDir,
    levels: &[(u32, bool)],
    files: u32,
    articles: u32,
) -> (DispatchFixture, JobId) {
    let mut pipeline = DispatchFixture::ladder(temp_dir, levels).await;
    let mut spec = segmented_job_spec("Stuck Post", "f00.mkv", &vec![128; articles as usize]);
    let template = spec.files[0].clone();
    spec.files = (0..files)
        .map(|file| {
            let mut spec = template.clone();
            spec.filename = format!("f{file:02}.mkv");
            for segment in &mut spec.segments {
                segment.message_ids = weaver_server_pipeline::jobs::MessageIds::new(vec![format!(
                    "f{file}-s{}@example.com",
                    segment.ordinal
                )]);
            }
            spec
        })
        .collect();
    spec.total_bytes *= u64::from(files);
    let job_id = JobId(157_001);
    pipeline.start_pass(job_id, spec).await;
    pipeline.land_first_articles(job_id);
    (pipeline, job_id)
}

// Every server is handed as many articles as it has connections each round
// and refuses each one. Returns how many answers a whole walk takes and how
// many had come in when the probe was first armed; checks the probe is
// never armed while the booked health is at or above 98%, and that the post
// is given up.
async fn refused_everywhere(levels: &[(u32, bool)], conns: &[usize]) -> (usize, usize) {
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, job_id) = post(&temp_dir, levels, FILES, ARTICLES).await;
    let whole_walk = (FILES * (ARTICLES - 1)) as usize * levels.len();
    let mut replies = 0;
    let mut armed_at = None;
    loop {
        let handed: Vec<(usize, DownloadWork)> = (0..levels.len())
            .flat_map(|server| {
                pipeline
                    .ask(server, conns[server])
                    .into_iter()
                    .map(move |work| (server, work))
            })
            .collect();
        assert!(!handed.is_empty(), "the post was given up");
        for (server, work) in handed {
            replies += 1;
            pipeline.answer_not_found(server, work).await;
            let stand = pipeline.feed_stand(job_id);
            if armed_at.is_none() && stand.rounds > 0 {
                assert!(stand.health < 980, "armed at {} health", stand.health);
                armed_at = Some(replies);
            }
            if stand.dead {
                return (whole_walk, armed_at.expect("armed before it was given up"));
            }
        }
    }
}

// The probe arms within the first fifth of a whole walk, whatever the
// backups' tiers and rates.
async fn arms_early(levels: &[(u32, bool)], conns: &[usize]) {
    let (whole_walk, armed_at) = refused_everywhere(levels, conns).await;
    assert!(
        armed_at * 5 < whole_walk,
        "armed after {armed_at} of {whole_walk} answers"
    );
}

#[tokio::test]
async fn a_post_refused_everywhere_arms_early_with_slow_backups_in_one_tier() {
    let levels = [(0, false), (1, false), (1, false), (1, false), (1, false)];
    arms_early(&levels, &[8, 1, 1, 1, 1]).await;
}

#[tokio::test]
async fn a_post_refused_everywhere_arms_early_with_slower_backups_in_one_tier() {
    let levels = [(0, false), (1, false), (1, false), (1, false), (1, false)];
    arms_early(&levels, &[16, 1, 1, 1, 1]).await;
}

#[tokio::test]
async fn a_post_refused_everywhere_arms_early_with_a_backfill_tier() {
    let levels = [(0, false), (1, true), (1, true), (1, true), (1, true)];
    arms_early(&levels, &[8, 1, 1, 1, 1]).await;
}

#[tokio::test]
async fn a_post_refused_everywhere_arms_early_with_backups_in_tiers_of_their_own() {
    let levels = [(0, false), (1, false), (2, false), (3, false), (4, false)];
    arms_early(&levels, &[8, 1, 1, 1, 1]).await;
}

// The main server refuses the post and the backups hold it: each backup
// keeps what it is handed. Every article reaches a backup once, in file
// order, and none is booked lost.
#[tokio::test]
async fn a_post_the_backups_hold_reaches_them_in_file_order() {
    let levels = [(0, false), (1, false), (1, false)];
    let conns = [8, 1, 1];
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, job_id) = post(&temp_dir, &levels, 4, 50).await;
    let mut kept = Vec::new();
    loop {
        let mut any = false;
        for (server, want) in conns.into_iter().enumerate() {
            for work in pipeline.ask(server, want) {
                any = true;
                if server == 0 {
                    pipeline.answer_not_found(0, work).await;
                } else {
                    assert_eq!(work.exclude_servers, [0]);
                    kept.push((
                        work.segment_id.file_id.file_index,
                        work.segment_id.segment_number,
                    ));
                }
            }
        }
        if !any {
            break;
        }
    }
    let mut in_order = kept.clone();
    in_order.sort_unstable();
    in_order.dedup();
    assert_eq!(kept, in_order, "once each, in file order");
    assert_eq!(kept.len(), 4 * 49);
    assert_eq!(pipeline.lost_articles(), 0);
    assert_eq!(pipeline.feed_stand(job_id).rounds, 0);
}

// Thousands of articles the main server refused sit at the front of the
// queue. What it reads of the queue to be handed its next articles stays
// bounded: it starts past them, not at the head.
#[tokio::test]
async fn refused_articles_at_the_front_cost_a_server_no_walk() {
    const ROUNDS: usize = 400;
    const WANT: usize = 8;
    let levels = [(0, false), (1, false)];
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, _job_id) = post(&temp_dir, &levels, 20, 300).await;
    let skipped = |pipeline: &DispatchFixture| {
        pipeline
            .metrics()
            .download_scheduler_scan_items_skipped_total
            .load(Ordering::Relaxed)
    };
    let mut most = 0;
    for _ in 0..ROUNDS {
        let before = skipped(&pipeline);
        let works = pipeline.ask(0, WANT);
        most = most.max(skipped(&pipeline) - before);
        assert_eq!(works.len(), WANT);
        for work in works {
            pipeline.answer_not_found(0, work).await;
        }
    }
    // Each refusal put back below the server's floor is read at most once.
    assert!(
        most <= WANT as u64,
        "an ask read {most} refused articles with {} at the front",
        ROUNDS * WANT
    );
}

// What the servers read of the queue while the main server refuses what it
// is handed and the backups take it. Server 0 is handed 8 articles a round
// and answers "not found" for them one at a time, in order or last first.
// After each answer every other server asks for `ask` articles: one in
// `keeps` keeps what it is handed, any other answers "not found" at once.
// Returns the items every server read without taking them, and the articles
// handed out. A debug build checks each idle answer with a whole walk, which
// is taken out of the count.
async fn skips_while_backups_take(
    levels: &[(u32, bool)],
    keeps: &[bool],
    ask: usize,
    files: u32,
    last_first: bool,
) -> (u64, u64) {
    const ROUNDS: usize = 100;
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, job_id) = post(&temp_dir, levels, files, 150).await;
    let skipped = |pipeline: &DispatchFixture| {
        pipeline
            .metrics()
            .download_scheduler_scan_items_skipped_total
            .load(Ordering::Relaxed)
    };
    let queued = |pipeline: &DispatchFixture| {
        pipeline
            .job(job_id)
            .articles
            .download_queue()
            .map_or(0, weaver_server_pipeline::DownloadQueue::len) as u64
    };
    let mut read = 0;
    let mut handed = 0;
    for _ in 0..ROUNDS {
        let before = skipped(&pipeline);
        let mut works = pipeline.ask(0, 8);
        read += skipped(&pipeline) - before;
        handed += works.len() as u64;
        if last_first {
            works.reverse();
        }
        for work in works {
            pipeline.answer_not_found(0, work).await;
            for (server, keeps) in keeps.iter().enumerate().skip(1) {
                let before = skipped(&pipeline);
                let backup = pipeline.ask(server, ask);
                let checked = if backup.is_empty() && cfg!(debug_assertions) {
                    queued(&pipeline)
                } else {
                    0
                };
                read += skipped(&pipeline) - before - checked;
                handed += backup.len() as u64;
                if !keeps {
                    for work in backup {
                        pipeline.answer_not_found(server, work).await;
                    }
                }
            }
        }
    }
    (read, handed)
}

// Each shape at two queue sizes, the refusals in order and last first: what
// is read stays within a small multiple of the queue's length and the
// articles handed out, so no server walks the queue again per article.
async fn reads_stay_linear(levels: &[(u32, bool)], keeps: &[bool], ask: usize) {
    for files in [20u32, 40] {
        for last_first in [false, true] {
            let (read, handed) =
                skips_while_backups_take(levels, keeps, ask, files, last_first).await;
            let queue = u64::from(files) * 149;
            assert!(
                read <= 4 * (queue + handed),
                "{files} files, last first {last_first}: read {read} with {queue} queued and {handed} handed out"
            );
        }
    }
}

#[tokio::test]
async fn a_backup_that_keeps_up_reads_the_queue_once() {
    reads_stay_linear(&[(0, false), (1, false)], &[false, true], 2).await;
}

#[tokio::test]
async fn two_backups_in_one_tier_read_the_queue_once() {
    reads_stay_linear(
        &[(0, false), (1, false), (1, false)],
        &[false, true, true],
        1,
    )
    .await;
}

#[tokio::test]
async fn backups_in_tiers_of_their_own_read_the_queue_once() {
    reads_stay_linear(
        &[(0, false), (1, false), (2, false)],
        &[false, false, true],
        2,
    )
    .await;
}

// A server every queued article is refused to reads the queue once, then
// nothing on each ask while articles are put back at their places.
#[tokio::test]
async fn a_fully_refused_server_reads_nothing_on_its_later_asks() {
    let levels = [(0, false), (1, false), (2, true)];
    let temp_dir = tempfile::tempdir().unwrap();
    let (mut pipeline, job_id) = post(&temp_dir, &levels, 20, 150).await;
    let skipped = |pipeline: &DispatchFixture| {
        pipeline
            .metrics()
            .download_scheduler_scan_items_skipped_total
            .load(Ordering::Relaxed)
    };
    let refused_ask = |pipeline: &mut DispatchFixture| {
        let before = skipped(pipeline);
        assert!(pipeline.ask(2, 8).is_empty());
        let queued = pipeline
            .job(job_id)
            .articles
            .download_queue()
            .map_or(0, weaver_server_pipeline::DownloadQueue::len) as u64;
        let checked = if cfg!(debug_assertions) { queued } else { 0 };
        skipped(pipeline) - before - checked
    };
    assert_eq!(refused_ask(&mut pipeline), 20 * 149);
    let mut later = 0;
    for _ in 0..50 {
        for work in pipeline.ask(0, 8) {
            pipeline.answer_not_found(0, work).await;
            later += refused_ask(&mut pipeline);
            // The backup keeps one, so the backfill server stays refused.
            assert_eq!(pipeline.ask(1, 1).len(), 1);
            later += refused_ask(&mut pipeline);
        }
    }
    assert_eq!(later, 0);
}
