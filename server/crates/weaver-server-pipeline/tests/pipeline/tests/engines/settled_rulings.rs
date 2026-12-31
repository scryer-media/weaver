// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Recovery sets over the same members settle: a set's return delivers again
// bytes the namespace already held, under its verdict, cut wherever the read
// back cuts them, and that never takes another set's ruling back. Members
// here are larger than one read back and their slices do not divide it, so
// every return's bytes reach the other sets in pieces no block folds whole.
// An SFV listing beside parity that can rule stands aside, and rules alone
// only where no parity can.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use weaver_graph::recovery::RepairOutcome;

use super::harness::{
    Outcome, Post, Scenario, par2_volumes_sliced, par3_set_sized, payload, try_run,
};
use super::sfv::{assert_twin, crc, listing};
use weaver_server_pipeline::jobs::model::JobStatus;

// Articles larger than a read back's piece of a slice, as a real post's are.
const FRAME: usize = 384_000;
// Three articles to a slice: a read back cuts every few slices mid-slice.
const SLICE: u64 = 3 * FRAME as u64;
// A PAR3 block that neither a read back nor a PAR2 slice divides.
const PAR3_BLOCK: u64 = 256_000;

// Runs the scenario, failing the moment repairs outrun `bound`: a set that
// keeps being made due again repairs without end.
async fn settled(scenario: Scenario, bound: u64) -> (Outcome, u64) {
    let repairs = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&repairs);
    let scenario = scenario.framed(FRAME).on_repair(move |node| {
        let count = seen.fetch_add(1, Ordering::Relaxed) + 1;
        assert!(
            count <= bound,
            "repair {count} of node {} past {bound}: the sets do not settle",
            node.0
        );
    });
    let outcome = try_run(&scenario).await.unwrap_or_else(|stall| {
        panic!("the job stalled at {:?}", stall.status);
    });
    (outcome, repairs.load(Ordering::Relaxed))
}

fn body(articles: usize, seed: u8) -> Vec<u8> {
    payload(articles * FRAME - 1000, seed)
}

fn impossible(ruling: &Option<RepairOutcome>) -> bool {
    matches!(ruling, Some(RepairOutcome::Impossible { .. }))
}

fn failed(outcome: &Outcome) -> bool {
    matches!(outcome.status, Some(JobStatus::Failed { .. }))
}

fn kinds(outcome: &Outcome) -> Vec<&str> {
    outcome
        .graph()
        .rulings
        .iter()
        .map(|(kind, _)| kind.as_str())
        .collect()
}

// The posts with every PAR2 volume after the index renamed by `rename`, given
// its ordinal among the volumes.
fn volumes_renamed(posts: Vec<Post>, rename: impl Fn(usize) -> String) -> Vec<Post> {
    let mut volume = 0;
    posts
        .into_iter()
        .map(|post| {
            if !post.name.contains(".vol") {
                return post;
            }
            let name = rename(volume);
            volume += 1;
            Post {
                bytes: post.bytes,
                ..Post::plain(&name, Vec::new())
            }
        })
        .collect()
}

// A short PAR2 set beside a listing whose volumes are named so that the
// name says nothing of the blocks they hold.
fn short_set_named(rename: impl Fn(usize) -> String, seed: u8) -> Scenario {
    let release = body(12, seed);
    let mut posts = vec![
        Post::plain("fixture.release.mkv", release.clone()),
        listing(
            "fixture.release.sfv",
            &[("fixture.release.mkv", crc(&release))],
        ),
    ];
    let volumes = par2_volumes_sliced(
        "fixture.release",
        &[("fixture.release.mkv", &release)],
        SLICE,
        1,
        1,
    );
    posts.extend(volumes_renamed(volumes, rename));
    Scenario::new(posts)
        .damaged(0, 0)
        .damaged(0, 4)
        .damaged(0, 7)
}

// A listing beside a PAR2 set over the same file, the listing itself one of
// the set's files, and more damage than the set has blocks for.
#[tokio::test]
async fn a_listing_inside_a_short_par2_set_settles_once() {
    let release = body(12, 141);
    let sfv = listing(
        "fixture.release.sfv",
        &[("fixture.release.mkv", crc(&release))],
    );
    let listed = sfv.bytes.clone();
    let mut posts = vec![Post::plain("fixture.release.mkv", release.clone()), sfv];
    posts.extend(par2_volumes_sliced(
        "fixture.release",
        &[
            ("fixture.release.mkv", &release),
            ("fixture.release.sfv", &listed),
        ],
        SLICE,
        1,
        1,
    ));
    let scenario = Scenario::new(posts)
        .damaged(0, 0)
        .damaged(0, 4)
        .damaged(0, 7);
    let (outcome, repairs) = settled(scenario, 2).await;
    assert!(failed(&outcome), "{:?}", outcome.status);
    assert_eq!(kinds(&outcome), ["par2"], "the listing stands aside");
    assert!(
        outcome
            .graph()
            .rulings
            .iter()
            .all(|(_, ruling)| impossible(ruling))
    );
    assert!(repairs >= 1);
}

// The same with enough blocks: the set repairs, and the listing takes no
// part in it.
#[tokio::test]
async fn a_listing_beside_par2_that_repairs_stands_aside() {
    let release = body(12, 142);
    let mut posts = vec![
        Post::plain("fixture.release.mkv", release.clone()),
        listing(
            "fixture.release.sfv",
            &[("fixture.release.mkv", crc(&release))],
        ),
    ];
    posts.extend(par2_volumes_sliced(
        "fixture.release",
        &[("fixture.release.mkv", &release)],
        SLICE,
        4,
        2,
    ));
    let scenario = Scenario::new(posts)
        .damaged(0, 0)
        .damaged(0, 4)
        .damaged(0, 7);
    let (outcome, repairs) = settled(scenario, 2).await;
    assert!(outcome.completed(), "{:?}", outcome.status);
    assert_eq!(
        outcome.graph().rulings,
        [(
            "par2".to_string(),
            Some(RepairOutcome::Repaired { slices: 3 })
        )]
    );
    assert!(repairs >= 1);
}

// Volumes named in ranges, `vol00-01`, and volumes whose names carry no
// block count at all settle as `+` names do.
#[tokio::test]
async fn volumes_named_without_a_count_settle() {
    for scenario in [
        short_set_named(
            |volume| format!("fixture.release.vol{volume:02}-{:02}.par2", volume + 1),
            148,
        ),
        short_set_named(|volume| format!("fixture.release.extra{volume}.par2"), 149),
    ] {
        let (outcome, repairs) = settled(scenario, 2).await;
        assert!(failed(&outcome), "{:?}", outcome.status);
        assert_eq!(kinds(&outcome), ["par2"]);
        assert!(
            outcome
                .graph()
                .rulings
                .iter()
                .all(|(_, ruling)| impossible(ruling))
        );
        assert!(repairs >= 1);
    }
}

// Two PAR2 sets over the same file, each short of blocks, read as one PAR2
// object: it rules once over both.
#[tokio::test]
async fn two_short_par2_sets_over_one_file_settle() {
    let release = body(12, 143);
    let mut posts = vec![Post::plain("fixture.release.mkv", release.clone())];
    posts.extend(par2_volumes_sliced(
        "fixture.first",
        &[("fixture.release.mkv", &release)],
        SLICE,
        1,
        1,
    ));
    posts.extend(par2_volumes_sliced(
        "fixture.second",
        &[("fixture.release.mkv", &release)],
        SLICE / 3 * 2,
        1,
        1,
    ));
    let scenario = Scenario::new(posts)
        .damaged(0, 0)
        .damaged(0, 4)
        .damaged(0, 7);
    let (outcome, repairs) = settled(scenario, 2).await;
    assert!(failed(&outcome), "{:?}", outcome.status);
    assert_eq!(kinds(&outcome), ["par2"]);
    assert!(
        outcome
            .graph()
            .rulings
            .iter()
            .all(|(_, ruling)| impossible(ruling))
    );
    assert!(repairs >= 1);
}

// A PAR2 set and a PAR3 set over the same file, each short of blocks: each
// rules once, and neither's return makes the other rule again.
#[tokio::test]
async fn a_par2_and_a_par3_set_over_one_file_settle() {
    let release = body(12, 150);
    let mut posts = vec![Post::plain("fixture.release.mkv", release.clone())];
    posts.extend(par2_volumes_sliced(
        "fixture.release",
        &[("fixture.release.mkv", &release)],
        SLICE,
        1,
        1,
    ));
    posts.extend(par3_set_sized(
        "fixture.release.p3",
        &[("fixture.release.mkv", &release)],
        PAR3_BLOCK,
        1,
    ));
    let scenario = Scenario::new(posts)
        .damaged(0, 0)
        .damaged(0, 4)
        .damaged(0, 7);
    let (outcome, repairs) = settled(scenario, 4).await;
    assert!(failed(&outcome), "{:?}", outcome.status);
    let mut ruled = kinds(&outcome);
    ruled.sort_unstable();
    assert_eq!(ruled, ["par2", "par3"]);
    assert!(
        outcome
            .graph()
            .rulings
            .iter()
            .all(|(_, ruling)| impossible(ruling))
    );
    assert!(repairs >= 2);
}

// Three sets over the same file, a PAR2, a PAR3 and a listing: the parity
// sets settle and the listing stands aside.
#[tokio::test]
async fn two_parity_sets_and_a_listing_settle() {
    let release = body(12, 151);
    let mut posts = vec![
        Post::plain("fixture.release.mkv", release.clone()),
        listing(
            "fixture.release.sfv",
            &[("fixture.release.mkv", crc(&release))],
        ),
    ];
    posts.extend(par2_volumes_sliced(
        "fixture.release",
        &[("fixture.release.mkv", &release)],
        SLICE,
        1,
        1,
    ));
    posts.extend(par3_set_sized(
        "fixture.release.p3",
        &[("fixture.release.mkv", &release)],
        PAR3_BLOCK,
        1,
    ));
    let scenario = Scenario::new(posts)
        .damaged(0, 0)
        .damaged(0, 4)
        .damaged(0, 7);
    let (outcome, repairs) = settled(scenario, 4).await;
    assert!(failed(&outcome), "{:?}", outcome.status);
    let mut ruled = kinds(&outcome);
    ruled.sort_unstable();
    assert_eq!(ruled, ["par2", "par3"]);
    assert!(
        outcome
            .graph()
            .rulings
            .iter()
            .all(|(_, ruling)| impossible(ruling))
    );
    assert!(repairs >= 2);
}

// Two PAR2 sets over overlapping files, one a set over the sample alone,
// and a listing over both: they settle, and the listing stands aside. The
// sample's two lost articles share a column of its own set's slices, so
// not even a repair by columns rebuilds them from its one block.
#[tokio::test]
async fn two_par2_sets_and_a_listing_settle() {
    let (posts, _, _) = two_sets_and_a_listing();
    let scenario = Scenario::new(posts)
        .damaged(0, 0)
        .damaged(0, 4)
        .damaged(1, 1)
        .damaged(1, 3);
    let (outcome, repairs) = settled(scenario, 2).await;
    assert!(failed(&outcome), "{:?}", outcome.status);
    assert_eq!(kinds(&outcome), ["par2"]);
    assert!(
        outcome
            .graph()
            .rulings
            .iter()
            .all(|(_, ruling)| impossible(ruling))
    );
    assert!(repairs >= 1);
}

// As above, but the sample's lost articles lie in different columns of its
// own set's slices: that set rebuilds both from its one block, by columns,
// in the same repair in which the set over both files rules short. The
// short set names only the bytes no article vouched for, so saying them
// again takes no ruling back: the sets settle, the sample is delivered
// whole, and the release, which its set cannot rebuild over the sample it
// gave up, is delivered as it came.
#[tokio::test]
async fn a_set_rebuilding_by_columns_beside_a_short_set_settles() {
    let (posts, release, extra) = two_sets_and_a_listing();
    let scenario = Scenario::new(posts)
        .damaged(0, 0)
        .damaged(0, 4)
        .damaged(1, 1)
        .damaged(1, 4);
    let (outcome, repairs) = settled(scenario, 2).await;
    assert!(
        matches!(outcome.status, Some(JobStatus::Partial)),
        "{:?}",
        outcome.status
    );
    assert_eq!(repairs, 1);
    let delivered = |name: &str| {
        outcome
            .files
            .iter()
            .find(|(path, _)| path.ends_with(&format!("/{name}")))
            .map(|(_, bytes)| bytes)
    };
    assert!(delivered("fixture.release-sample.mkv") == Some(&extra));
    let release_came = delivered("fixture.release.mkv").expect("the release is delivered");
    assert_eq!(release_came.len(), release.len());
    assert!(release_came != &release, "the release stays as it came");
}

// A release and its sample, an SFV listing over both, a PAR2 set over both
// and one over the sample alone at two thirds the slice, each with one
// recovery block. The posts, then the release and the sample.
fn two_sets_and_a_listing() -> (Vec<Post>, Vec<u8>, Vec<u8>) {
    let release = body(9, 144);
    let extra = body(6, 145);
    let mut posts = vec![
        Post::plain("fixture.release.mkv", release.clone()),
        Post::plain("fixture.release-sample.mkv", extra.clone()),
        listing(
            "fixture.release.sfv",
            &[
                ("fixture.release.mkv", crc(&release)),
                ("fixture.release-sample.mkv", crc(&extra)),
            ],
        ),
    ];
    posts.extend(par2_volumes_sliced(
        "fixture.release",
        &[
            ("fixture.release.mkv", &release),
            ("fixture.release-sample.mkv", &extra),
        ],
        SLICE,
        1,
        1,
    ));
    posts.extend(par2_volumes_sliced(
        "fixture.release-sample",
        &[("fixture.release-sample.mkv", &extra)],
        SLICE / 3 * 2,
        1,
        1,
    ));
    (posts, release, extra)
}

// RAR volumes a store reads, covered by a listing and a short PAR2 set: the
// volumes the store consumes settle under the set as loose files do.
#[tokio::test]
async fn archive_volumes_under_a_short_set_settle() {
    let release = payload(3 * 3 * FRAME - 7, 146);
    let set = crate::pipeline::tests::direct_store::single_member_store_set(
        "fixture.release.mkv",
        &release,
        3,
    );
    let named: Vec<(String, u32)> = set
        .iter()
        .map(|(name, bytes)| (name.clone(), crc(bytes)))
        .collect();
    let entries: Vec<(&str, u32)> = named
        .iter()
        .map(|(name, crc)| (name.as_str(), *crc))
        .collect();
    let covered: Vec<(&str, &[u8])> = set
        .iter()
        .map(|(name, bytes)| (name.as_str(), bytes.as_slice()))
        .collect();
    let mut posts = super::rar::posts(set.clone());
    posts.push(listing("fixture.release.sfv", &entries));
    posts.extend(par2_volumes_sliced(
        "fixture.release",
        &covered,
        SLICE,
        1,
        1,
    ));
    let scenario = Scenario::new(posts)
        .damaged(0, 0)
        .damaged(0, 2)
        .damaged(1, 1)
        .damaged(2, 2);
    let (outcome, repairs) = settled(scenario, 2).await;
    assert!(failed(&outcome), "{:?}", outcome.status);
    assert_eq!(kinds(&outcome), ["par2"]);
    assert!(
        outcome
            .graph()
            .rulings
            .iter()
            .all(|(_, ruling)| impossible(ruling))
    );
    assert!(repairs >= 1);
}

// A PAR2 index that never arrives describes nothing, and the listing
// beside it stands aside all the same: nothing rules, and the job ends as
// the same posts without the listing.
#[tokio::test]
async fn a_listing_beside_a_par2_index_that_never_arrives_rules_nothing() {
    let release = body(6, 147);
    let posts = |listed: bool| {
        let mut posts = vec![Post::plain("fixture.release.mkv", release.clone())];
        if listed {
            posts.push(listing(
                "fixture.release.sfv",
                &[("fixture.release.mkv", crc(&release))],
            ));
        }
        let mut par2 = par2_volumes_sliced(
            "fixture.release",
            &[("fixture.release.mkv", &release)],
            SLICE,
            1,
            1,
        );
        // The index alone: its volume is not posted.
        par2.truncate(1);
        let index_articles = par2[0].bytes.len().div_ceil(FRAME) as u32;
        let index = posts.len() as u32;
        posts.extend(par2);
        let mut scenario = Scenario::new(posts).damaged(0, 2);
        for article in 0..index_articles {
            scenario = scenario.lost(index, article);
        }
        scenario
    };
    let (outcome, _) = settled(posts(true), 2).await;
    assert!(failed(&outcome), "{:?}", outcome.status);
    assert!(outcome.graph().rulings.is_empty());
    let (twin, _) = settled(posts(false), 2).await;
    assert_twin(&outcome, &twin);
}

// RAR volumes beside a listing over them, the RAR volumes carrying the
// recovery the case gives them: `.rev` files beside them, or a record
// inside each. `damaged` are (volume, article) pairs.
fn listed_rar(revs: bool, damaged: &[(u32, u32)]) -> Scenario {
    listed_rar_of(revs, true, damaged)
}

// The same, with the listing posted or not as `listed` says.
fn listed_rar_of(revs: bool, listed: bool, damaged: &[(u32, u32)]) -> Scenario {
    let volumes = match revs {
        true => crate::pipeline::tests::direct_store::single_member_store_set(
            "beacon.bin",
            &super::rar_rev::body(),
            4,
        ),
        false => crate::pipeline::tests::direct_store::protected_store_set(
            "beacon.bin",
            &payload(11 * super::harness::ARTICLE + 33, 61),
            4,
            1,
        ),
    };
    let named: Vec<(String, u32)> = volumes
        .iter()
        .map(|(name, bytes)| (name.clone(), crc(bytes)))
        .collect();
    let entries: Vec<(&str, u32)> = named
        .iter()
        .map(|(name, crc)| (name.as_str(), *crc))
        .collect();
    let mut posts = super::rar::posts(volumes.clone());
    if listed {
        posts.push(listing("silver.horizon.sfv", &entries));
    }
    if revs {
        let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
        posts.extend(super::rar_rev::rar5_revs("silver.horizon", &bytes, 1));
    }
    damaged
        .iter()
        .fold(Scenario::new(posts), |scenario, &(file, ordinal)| {
            scenario.damaged(file, ordinal)
        })
}

// A listing beside RAR recovery volumes over the same volumes stands aside
// as it does beside PAR2: the `.rev` set rules alone, repairs what it can,
// and a job it cannot save fails on its ruling only.
#[tokio::test]
async fn a_listing_beside_rar_recovery_volumes_stands_aside() {
    let outcome = try_run(&listed_rar(true, &[(1, 1)]))
        .await
        .unwrap_or_else(|stall| panic!("the job stalled at {:?}", stall.status));
    assert!(outcome.completed(), "{:?}", outcome.status);
    assert_eq!(
        outcome.graph().rulings,
        [(
            "rar_recovery".to_string(),
            Some(RepairOutcome::Repaired { slices: 1 })
        )]
    );

    let outcome = try_run(&listed_rar(true, &[(1, 1), (2, 1)]))
        .await
        .unwrap_or_else(|stall| panic!("the job stalled at {:?}", stall.status));
    assert!(failed(&outcome), "{:?}", outcome.status);
    assert_eq!(
        kinds(&outcome),
        ["rar_recovery"],
        "the listing stands aside"
    );
    assert_eq!(outcome.failure.as_deref(), Some(REV_SHORT));
}

const REV_SHORT: &str = "RAR_RECOVERY recovery failed for 1 set(s): silver.horizon.part1.rev \
     (silver.horizon.part02.rar, silver.horizon.part03.rar): not repairable: 2 damaged slices, \
     only 1 recovery blocks reachable";

// A listing beside volumes that each carry their own record stands aside
// as it does everywhere: the records rule alone. A volume whose record is
// lost is not marked by the listing: the job ends as the same posts
// without it.
#[tokio::test]
async fn a_listing_beside_rar_records_stands_aside() {
    let outcome = try_run(&listed_rar(false, &[(1, 1)]))
        .await
        .unwrap_or_else(|stall| panic!("the job stalled at {:?}", stall.status));
    assert!(outcome.completed(), "{:?}", outcome.status);
    assert_eq!(
        kinds(&outcome),
        ["rar_record", "rar_record", "rar_record", "rar_record"]
    );

    let lost = [(1, 1), (1, 2), (1, 3), (1, 4)];
    let outcome = try_run(&listed_rar(false, &lost))
        .await
        .unwrap_or_else(|stall| panic!("the job stalled at {:?}", stall.status));
    assert!(failed(&outcome), "{:?}", outcome.status);
    let twin = try_run(&listed_rar_of(false, false, &lost))
        .await
        .unwrap_or_else(|stall| panic!("the twin stalled at {:?}", stall.status));
    assert_twin(&outcome, &twin);
}
