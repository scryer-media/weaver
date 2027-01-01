// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What abandoning a dead post's files costs, and what it leaves. Every
// queued article of a file that lost one is refused to the root, and each
// refusal tells the feed the post lost an article again; the feed weighs
// the post once for all of them, not once per refusal.

use std::collections::BTreeSet;

use super::harness::{ARTICLE, Post, Scenario, par2_set, payload};
use weaver_server_pipeline::pipeline::tests::engines::feed_fixtures::{
    AbandonWork, Ended, abandon,
};

// One file of `articles` articles: the post an NZB of one file makes.
fn alone(articles: usize) -> Scenario {
    Scenario::new(vec![Post::plain(
        "lantern.mkv",
        payload(articles * ARTICLE, 7),
    )])
}

// The file beside another of as many articles, still queued and whole.
fn beside(articles: usize) -> Scenario {
    Scenario::new(vec![
        Post::plain("lantern.mkv", payload(articles * ARTICLE, 7)),
        Post::plain("beacon.mkv", payload(articles * ARTICLE, 8)),
    ])
}

// Sixty articles beside a PAR2 set of fifteen blocks, whose articles stay
// queued behind the abandoned file: the index and the volume's first
// article as work to download, the volume's body held back by its name.
fn covered() -> Scenario {
    let bytes = payload(60 * ARTICLE, 7);
    let mut posts = vec![Post::plain("lantern.mkv", bytes.clone())];
    posts.extend(par2_set(
        "lantern",
        &[("lantern.mkv", bytes.as_slice())],
        15,
    ));
    Scenario::new(posts)
}

// The file's first article refused, then every other article of it
// abandoned, each once, in the order it was queued.
fn refused(articles: u32) -> Vec<(u32, u32, String)> {
    std::iter::once((0, 0, "Missing".into()))
        .chain((1..articles).map(|ordinal| (0, ordinal, "Abandoned".into())))
        .collect()
}

// What each post below ended with before the feed weighed the post once
// per batch of refusals rather than once per refusal.
fn ended(articles: u32, queued: (usize, usize), events: Vec<String>) -> Ended {
    // The one article every server refused is all that failed: the rest was
    // never asked for.
    let lost = ARTICLE as u64;
    Ended {
        booked: refused(articles),
        failed_bytes: lost,
        derived_failed_bytes: lost,
        missing_bytes: lost,
        abandoned_bytes: u64::from(articles - 1) * lost,
        abandoned_files: Some(BTreeSet::from([0])),
        queued: Some(queued),
        status: "Some(Downloading)".into(),
        events,
    }
}

#[tokio::test]
async fn abandoning_a_dead_posts_file_ends_as_it_did_when_each_refusal_weighed_the_post() {
    let (_, alone_ended) = abandon(&alone(40), false).await;
    assert_eq!(alone_ended, ended(40, (0, 0), Vec::new()));
    let (_, beside_ended) = abandon(&beside(40), false).await;
    assert_eq!(beside_ended, ended(40, (40, 0), Vec::new()));
    let (_, covered_ended) = abandon(&covered(), false).await;
    assert_eq!(covered_ended, ended(60, (26, 126), Vec::new()));
    let (_, draining) = abandon(&alone(40), true).await;
    assert_eq!(
        draining,
        ended(40, (0, 0), DRAINED.map(String::from).to_vec())
    );
}

const DRAINED: [&str; 1] =
    ["DownloadFinished { job_id: JobId(93001), finalization_pending: false }"];

// Abandoning a file walks the queues twice, once to take its articles and
// once after their refusals, whatever its size: the work grows with the
// queue, not with the queue times the file.
#[tokio::test]
async fn abandoning_a_file_walks_the_queues_once_more_not_once_per_article() {
    for articles in [2_000, 20_000] {
        let (work, ended) = abandon(&alone(articles), false).await;
        assert_eq!(ended.booked.len(), articles);
        assert_eq!(
            work,
            AbandonWork {
                passes: 2,
                scanned: articles,
                lost_files: 2,
                checkpoints: 1,
            },
            "alone {articles}"
        );
        let (work, ended) = abandon(&beside(articles), false).await;
        assert_eq!(ended.booked.len(), articles);
        assert_eq!(
            work,
            AbandonWork {
                passes: 2,
                scanned: 3 * articles,
                lost_files: 2,
                checkpoints: 1,
            },
            "beside {articles}"
        );
    }
}
