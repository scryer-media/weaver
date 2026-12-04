// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The par2-column-repair e2e scenario in small: a file posted in articles
// shorter than its PAR2 slices and not aligned to them, under one volume of
// two recovery blocks, with two articles lost. Each lost article straddles a
// slice boundary and damages the tail of one slice and the head of the next,
// so four slices are damaged and a whole-slice repair needs four blocks. No
// column is damaged in more than two slices, so rebuilding the damaged
// columns needs two: the job completes only by repairing columns.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use weaver_graph::recovery::RepairOutcome;

use super::harness::{ARTICLE, Post, Scenario, par2_volumes_sliced, payload, run};

// Slices of 1.5 articles: article 10 covers bytes 640..704, the last third
// of slice 6 and the first third of slice 7; article 40 the same of slices
// 26 and 27.
const SLICE: u64 = 96;
const LOST: [u32; 2] = [10, 40];

fn posted() -> (Vec<u8>, Vec<Post>) {
    let data = payload(60 * ARTICLE + 37, 94);
    let mut posts = vec![Post::plain("test-media.mkv", data.clone())];
    posts.extend(par2_volumes_sliced(
        "test-media.mkv",
        &[("test-media.mkv", &data)],
        SLICE,
        2,
        1,
    ));
    (data, posts)
}

// The set needs columns, not merely prefers them: par2-rs prices the loss
// at two blocks by columns and four by whole slices, and the set has two.
#[test]
fn the_loss_needs_columns() {
    let (_, posts) = posted();
    let volumes: Vec<&[u8]> = posts[1..]
        .iter()
        .map(|post| post.bytes.as_slice())
        .collect();
    let set = par2_rs::Par2FileSet::from_files(&volumes).unwrap();
    let file = set.recovery_file_ids[0];
    let mut damage = par2_rs::DamageMap::new();
    for article in LOST {
        let start = u64::from(article) * ARTICLE as u64;
        damage.add_range(file, start..start + ARTICLE as u64);
    }
    let need = par2_rs::column_repair_need(&set, &damage).unwrap();
    assert_eq!(set.recovery_block_count(), 2);
    assert_eq!((need.recovery_blocks, need.damaged_slices), (2, 4));
}

// The job repairs the four slices from two blocks and delivers the file
// whole, in either order the articles land.
#[tokio::test]
async fn two_blocks_rebuild_four_slices_lost_across_their_boundaries() {
    let mut short = Vec::new();
    for backwards in [false, true] {
        let (data, posts) = posted();
        let repairs = Arc::new(AtomicU64::new(0));
        let seen = Arc::clone(&repairs);
        let mut scenario = Scenario::new(posts).on_repair(move |_| {
            seen.fetch_add(1, Ordering::Relaxed);
        });
        for article in LOST {
            scenario = scenario.lost(0, article);
        }
        if backwards {
            scenario = scenario.backwards();
        }
        let graph = run(&scenario).await;
        let repairs = repairs.load(Ordering::Relaxed);
        let rebuilt = graph
            .graph()
            .rulings
            .iter()
            .any(|(_, ruling)| *ruling == Some(RepairOutcome::Repaired { slices: 4 }));
        if !graph.completed()
            || repairs == 0
            || !rebuilt
            || graph.files.values().collect::<Vec<_>>() != [&data]
        {
            short.push(format!(
                "backwards {backwards} repairs {repairs}: {:?} {:?} {:?}",
                graph.status,
                graph.failure,
                graph.graph().rulings
            ));
        }
    }
    assert!(short.is_empty(), "{short:#?}");
}
