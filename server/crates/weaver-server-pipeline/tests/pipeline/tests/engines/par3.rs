// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// PAR3 sets posted as their own files,: beside plain
// files clean, damaged, lost and short of blocks, under obfuscated names
// clean and damaged,
// beside a stored RAR5 set and a stored 7z, beside a PAR2 set describing
// the same file, and over a member it cannot repair beside a clean one;
// under graph, over a file the post withholds, under FFT in one cohort and
// in two uneven ones, carrying its input as Data packets, and beside a
// second set of the other code.

use super::harness::{
    ARTICLE, Claim, Outcome, Post, Scenario, assert_fetched_once, par2_set, par3_set,
    par3_set_with, payload, repair_and_terminal_events, run, run_holding,
};
use super::rar::{delivered, posts};
use super::recovery_fixtures::par3::{assert_delivers, assert_repaired_and_announced};
use crate::jobs::job_failure::JobFailureCode;
use crate::pipeline::tests::direct_store::single_member_store_set;
use par3_rs::creation::{CreationCodec, CreationOptions};
use sevenz_turbo::{ArchiveEntry, ArchiveWriter, EncoderConfiguration, EncoderMethod};
use std::collections::BTreeMap;
use std::io::Cursor;
use weaver_graph::recovery::RepairOutcome;
use weaver_server_pipeline::jobs::model::JobStatus;
use weaver_server_pipeline::pipeline::tests::engines::disk_reserve::disk_with_room;

// Plain files followed by one PAR3 set over them, the index then the
// volumes; the files are numbered as listed, the set after.
fn covered(files: &[(&str, Vec<u8>)], blocks: u64) -> Vec<Post> {
    let described: Vec<(&str, &[u8])> = files
        .iter()
        .map(|(name, bytes)| (*name, bytes.as_slice()))
        .collect();
    let mut posts: Vec<Post> = files
        .iter()
        .map(|(name, bytes)| Post::plain(name, bytes.clone()))
        .collect();
    posts.extend(par3_set("lantern", &described, blocks));
    posts
}

fn claims_all(claims: &BTreeMap<String, Claim>, expected: Claim) -> bool {
    !claims.is_empty() && claims.values().all(|claim| *claim == expected)
}

// `blocks` is what the set had reached when it ruled, as its ruling says:
// the repair runs in the stream as soon as a block per damaged slice is in
// hand, so a one-slice repair rules on one block whatever the set posted.
fn assert_repaired_once(graph: &Outcome, blocks: u64) {
    let view = graph.graph();
    assert_eq!(
        view.outcomes,
        vec![Some(RepairOutcome::Repaired { slices: 1 })]
    );
    assert_eq!(view.blocks_reachable, blocks);
    assert!(graph.reads > 0, "the repair read nothing back");
    assert!(graph.refetched().is_empty(), "{:?}", graph.refetched());
}

// PAR3 checks a block by its BLAKE3 fingerprint, which the segment
// checksums cannot vouch for, so the graph reads each bound member back
// once to rule it clean: unlike a clean PAR2 job, the reads are not zero.
// Nothing beyond the volumes' heads is fetched for it, and those heads are
// all that holds a block, so none is reachable.
// A file posted short of the length its set describes, its last article
// ending early and arriving clean. The set finds the last block wrong and
// rebuilds it to the described length, and the member is that length: the
// file is delivered whole, every described byte in it.
#[tokio::test]
async fn a_file_posted_short_of_its_description_is_rebuilt_to_the_described_length() {
    let data = payload(4 * ARTICLE, 63);
    let described = [("lantern.bin", data.as_slice())];
    let mut posts = vec![Post::plain("lantern.bin", data[..data.len() - 24].to_vec())];
    posts.extend(par3_set("lantern", &described, 2));
    let graph = run(&Scenario::new(posts)).await;
    assert_fetched_once(&graph);
    assert!(graph.completed(), "{:?}", graph.failure);
    assert_eq!(
        graph.graph().outcomes,
        vec![Some(RepairOutcome::Repaired { slices: 1 })]
    );
    assert!(claims_all(&graph.graph().claims, Claim::Complete));
    assert_eq!(graph.files.values().next(), Some(&data));
}

#[tokio::test]
async fn plain_files_beside_a_clean_par3_set_complete_and_graph_reads_each_member_back_once() {
    let lantern = payload(3 * ARTICLE, 61);
    let beacon = payload(2 * ARTICLE - 9, 62);
    let scenario = Scenario::new(covered(
        &[
            ("lantern.bin", lantern.clone()),
            ("beacon.dat", beacon.clone()),
        ],
        2,
    ));
    let graph = run(&scenario).await;
    assert_fetched_once(&graph);
    assert_delivers(
        &graph,
        &[("lantern.bin", &lantern), ("beacon.dat", &beacon)],
    );
    assert!(claims_all(&graph.graph().claims, Claim::Complete));
    assert_eq!(graph.reads, 2, "one read back per member");
    let view = graph.graph();
    assert_eq!(view.outcomes, vec![Some(RepairOutcome::Clean)]);
    assert_eq!(view.blocks_reachable, 0);
}

#[tokio::test]
async fn one_damaged_article_under_par3_is_repaired() {
    let data = payload(4 * ARTICLE, 63);
    let scenario = Scenario::new(covered(&[("lantern.bin", data.clone())], 2)).damaged(0, 1);
    let graph = run(&scenario).await;
    assert_fetched_once(&graph);
    assert_delivers(&graph, &[("lantern.bin", &data)]);
    assert!(claims_all(&graph.graph().claims, Claim::Complete));
    assert_repaired_once(&graph, 1);
}

#[tokio::test]
async fn a_lost_article_under_par3_is_repaired_with_its_blocks_reported() {
    let data = payload(4 * ARTICLE, 64);
    let scenario = Scenario::new(covered(&[("lantern.bin", data.clone())], 2)).lost(0, 1);
    let graph = run(&scenario).await;
    assert_fetched_once(&graph);
    assert_delivers(&graph, &[("lantern.bin", &data)]);
    assert!(claims_all(&graph.graph().claims, Claim::Complete));
    assert_repaired_once(&graph, 1);
}

// Two damaged slices and one recovery block. The graph fails the repair
// with the shortfall named and leaves the member a damaged leaf.
#[tokio::test]
async fn recovery_short_of_blocks_under_par3_fails_as_repair() {
    let data = payload(4 * ARTICLE, 65);
    let scenario = Scenario::new(covered(&[("lantern.bin", data.clone())], 1))
        .damaged(0, 1)
        .damaged(0, 2);
    let graph = run(&scenario).await;
    assert!(graph.refetched().is_empty());
    assert!(graph.files.is_empty(), "{:?}", graph.files.keys());

    assert_eq!(graph.failure_cause, Some(JobFailureCode::RepairFailed));
    assert_eq!(
        graph.failure.as_deref(),
        Some(
            "PAR3 recovery failed for 1 set(s): lantern.par3 (lantern.bin): not repairable: \
             2 damaged slices, only 1 recovery blocks reachable"
        )
    );
    let view = graph.graph();
    assert_eq!(view.blocks_reachable, 1);
    assert_eq!(
        view.outcomes,
        vec![Some(RepairOutcome::Impossible {
            damaged: 2,
            reachable: 1
        })]
    );
    assert_eq!(view.claims["lantern.bin"], Claim::Damaged, "a damaged leaf");
}

// `lantern.bin` posted with `zeroed` of its blocks already zeroed, so every
// article arrives with a good checksum and only the set's block
// fingerprints can see the damage, against a set of `recovery` blocks
// described over the bytes before the zeroing.
fn zeroed_under_par3(blocks: usize, zeroed: std::ops::Range<usize>, recovery: u64) -> Scenario {
    let original = payload(blocks * ARTICLE, 0);
    let mut posted = original.clone();
    posted[zeroed.start * ARTICLE..zeroed.end * ARTICLE].fill(0);
    let mut posts = vec![Post::plain("lantern.bin", posted)];
    posts.extend(par3_set("lantern", &[("lantern.bin", &original)], recovery));
    Scenario::new(posts)
}

// The read-back finds the zeroed blocks, the set rules the repair
// impossible with both counts and reports the ranges it proved bad, so the
// member is a damaged leaf the failed set covers: unrepaired, not
// delivered, and the job fails as a repair failure.
fn assert_fails_short_of_blocks(reachable: u64, graph: Outcome) {
    let damaged = 12;
    assert!(graph.refetched().is_empty());
    assert!(
        matches!(graph.status, Some(JobStatus::Failed { .. })),
        "{:?}",
        graph.status
    );
    assert!(graph.files.is_empty(), "{:?}", graph.files.keys());

    let view = graph.graph();
    assert_eq!(graph.failure_cause, Some(JobFailureCode::RepairFailed));
    assert_eq!(
        view.outcomes,
        vec![Some(RepairOutcome::Impossible { damaged, reachable })]
    );
    assert_eq!(view.blocks_reachable, reachable);
    assert_eq!(
        graph.failure.as_deref(),
        Some(
            format!(
                "PAR3 recovery failed for 1 set(s): lantern.par3 (lantern.bin): not repairable: \
                 {damaged} damaged slices, only {reachable} recovery blocks reachable"
            )
            .as_str()
        )
    );
    assert_eq!(view.claims["lantern.bin"], Claim::Damaged, "a damaged leaf");
    assert_eq!(view.delivery.unrepaired, ["lantern.bin"]);
    assert!(view.delivery.whole.is_empty(), "{:?}", view.delivery);
}

// Twelve zeroed blocks against one recovery block, every article one block.
#[tokio::test]
async fn zeroed_blocks_in_clean_articles_short_of_par3_recovery_fail_as_repair() {
    const RECOVERY: u64 = 1;
    let scenario = zeroed_under_par3(40, 20..32, RECOVERY);
    assert_eq!(scenario.posts.len(), 3, "an index and one volume");
    assert_fails_short_of_blocks(RECOVERY, run(&scenario).await);
}

// The same shortfall with four recovery blocks spread over three volumes
// (1 + 2 + 1, as the creator lays them out) and articles of eleven and a
// fraction blocks each, so the zeroed run straddles two articles at neither
// edge of either.
#[tokio::test]
async fn zeroed_blocks_short_of_par3_recovery_over_three_volumes_fail_as_repair() {
    const RECOVERY: u64 = 4;
    let scenario = zeroed_under_par3(96, 20..32, RECOVERY).framed(11 * ARTICLE + 46);
    assert_eq!(scenario.posts.len(), 5, "an index and three volumes");
    assert_fails_short_of_blocks(RECOVERY, run(&scenario).await);
}

// Hex names in place of the described ones, then the set under a hex name.
fn obfuscated(files: &[(&str, Vec<u8>)], blocks: u64) -> Vec<Post> {
    const HEX: [&str; 2] = ["3f9a0c71e25b84d6", "a07d5e19c4b26f83"];
    let described: Vec<(&str, &[u8])> = files
        .iter()
        .map(|(name, bytes)| (*name, bytes.as_slice()))
        .collect();
    let mut posts: Vec<Post> = files
        .iter()
        .zip(HEX)
        .map(|((_, bytes), hex)| Post::plain(hex, bytes.clone()))
        .collect();
    posts.extend(par3_set("e81b6d3f0a4c9725", &described, blocks));
    posts
}

// The hex-named files are bound by their bytes and renamed from the set;
// the graph reads each back to identify it.
#[tokio::test]
async fn obfuscated_names_are_renamed_by_par3() {
    let lantern = payload(3 * ARTICLE, 66);
    let beacon = payload(2 * ARTICLE + 7, 67);
    let files = [
        ("lantern.bin", lantern.clone()),
        ("beacon.bin", beacon.clone()),
    ];
    let graph = run(&Scenario::new(obfuscated(&files, 2))).await;
    assert_fetched_once(&graph);
    let expected = [("lantern.bin", &lantern[..]), ("beacon.bin", &beacon[..])];
    assert_delivers(&graph, &expected);
    let view = graph.graph();
    assert_eq!(
        view.claims.keys().collect::<Vec<_>>(),
        ["beacon.bin", "lantern.bin"],
        "the namespace renamed both members"
    );
    assert!(claims_all(&view.claims, Claim::Complete));
    assert_eq!(view.outcomes, vec![Some(RepairOutcome::Clean)]);
    assert!(graph.reads > 0, "identifying a member reads it back");
}

// A folder posted with a PAR3 set over it: the set describes each file by
// its path below the folder, and each arrives under that path with its
// separators made `_`, as ingest names it. Each is known by its bytes and
// delivered at its described path, folders and all.
#[tokio::test]
async fn files_posted_from_folders_are_delivered_at_their_described_paths() {
    let large = payload(3 * ARTICLE, 68);
    let readme = payload(2 * ARTICLE + 7, 69);
    let described: [(&str, &[u8]); 2] = [
        ("set/big/large.log", &large),
        ("set/docs/deeper/nested/readme.txt", &readme),
    ];
    let mut posts = vec![
        Post::plain("set_big_large.log", large.clone()),
        Post::plain("set_docs_deeper_nested_readme.txt", readme.clone()),
    ];
    posts.extend(par3_set("set", &described, 2));
    let graph = run(&Scenario::new(posts)).await;
    assert_fetched_once(&graph);
    assert_delivers(&graph, &described);
    let view = graph.graph();
    assert_eq!(
        view.claims.keys().collect::<Vec<_>>(),
        ["set/big/large.log", "set/docs/deeper/nested/readme.txt"],
        "the namespace renamed both members"
    );
    assert!(claims_all(&view.claims, Claim::Complete));
    assert_eq!(view.outcomes, vec![Some(RepairOutcome::Clean)]);
}

// A file the set describes under a folder, posted under its bare name: it
// is bound by that name and delivered at its described path, folders and
// all.
#[tokio::test]
async fn a_file_posted_under_its_bare_name_is_delivered_at_its_described_path() {
    let notes = payload(2 * ARTICLE + 11, 70);
    let described: [(&str, &[u8]); 1] = [("set/b/notes.txt", &notes)];
    let mut posts = vec![Post::plain("notes.txt", notes.clone())];
    posts.extend(par3_set("set", &described, 2));
    let graph = run(&Scenario::new(posts)).await;
    assert_fetched_once(&graph);
    assert_delivers(&graph, &described);
    let view = graph.graph();
    assert_eq!(
        view.claims.keys().collect::<Vec<_>>(),
        ["set/b/notes.txt"],
        "the namespace renamed the member"
    );
    assert!(claims_all(&view.claims, Claim::Complete));
    assert_eq!(view.outcomes, vec![Some(RepairOutcome::Clean)]);
}

// A damaged article inside a hex-named file: the one interior block that
// fails leaves the rest of it to name it, and the set repairs it.
#[tokio::test]
async fn a_damaged_obfuscated_member_under_par3_is_repaired_and_renamed() {
    let lantern = payload(4 * ARTICLE, 72);
    let beacon = payload(2 * ARTICLE + 7, 73);
    let files = [
        ("lantern.bin", lantern.clone()),
        ("beacon.bin", beacon.clone()),
    ];
    let scenario = Scenario::new(obfuscated(&files, 2)).damaged(0, 1);
    let graph = run(&scenario).await;
    assert_fetched_once(&graph);
    let expected = [("lantern.bin", &lantern[..]), ("beacon.bin", &beacon[..])];
    assert_delivers(&graph, &expected);
    let view = graph.graph();
    assert_eq!(
        view.outcomes,
        vec![Some(RepairOutcome::Repaired { slices: 1 })]
    );
    assert!(claims_all(&view.claims, Claim::Complete));
}

// A hex name that ends in a piece number reads as a piece of a split set
// until the set names the member: then nothing holds it as a piece, and it
// is repaired and delivered under the name the set gives it.
#[tokio::test]
async fn an_obfuscated_member_named_like_a_split_piece_is_repaired_and_renamed() {
    let lantern = payload(4 * ARTICLE, 74);
    let described = [("lantern.mkv", lantern.as_slice())];
    let mut posts = vec![Post::plain(
        "51273aad56a8b904e96928935278a627.201",
        lantern.clone(),
    )];
    posts.extend(par3_set("lantern", &described, 2));
    let graph = run(&Scenario::new(posts).damaged(0, 1)).await;
    assert_delivers(&graph, &[("lantern.mkv", &lantern[..])]);
    assert_eq!(
        graph.graph().outcomes,
        vec![Some(RepairOutcome::Repaired { slices: 1 })]
    );
}

// The same lone piece, whole, posted before its set and after it: the
// member is delivered under the name the set gives it, fetched once,
// whichever came first.
#[tokio::test]
async fn a_lone_piece_numbered_from_above_one_is_delivered_under_the_name_its_set_gives() {
    let lantern = payload(4 * ARTICLE, 75);
    let described = [("lantern.mkv", lantern.as_slice())];
    for set_first in [false, true] {
        let piece = Post::plain("51273aad56a8b904e96928935278a627.201", lantern.clone());
        let mut posts = par3_set("lantern", &described, 2);
        if set_first {
            posts.push(piece);
        } else {
            posts.insert(0, piece);
        }
        let graph = run(&Scenario::new(posts)).await;
        assert_delivers(&graph, &[("lantern.mkv", &lantern[..])]);
        assert_fetched_once(&graph);
        assert_eq!(
            graph.graph().outcomes,
            vec![Some(RepairOutcome::Clean)],
            "set first {set_first}"
        );
    }
}

// As beside PAR2: the volume is repaired in the stream and the member
// delivered.
#[tokio::test]
async fn a_two_volume_rar5_set_beside_par3_with_a_damaged_article_is_repaired_in_the_stream() {
    let body = payload(7 * ARTICLE + 13, 68);
    let volumes = single_member_store_set("beacon.bin", &body, 2);
    let described: Vec<(&str, &[u8])> = volumes
        .iter()
        .map(|(name, bytes)| (name.as_str(), bytes.as_slice()))
        .collect();
    let set = par3_set("silver.horizon", &described, 2);
    let mut all = posts(volumes.clone());
    all.extend(set);
    let scenario = Scenario::new(all).damaged(0, 2);
    let graph = run(&scenario).await;
    assert_delivers(&graph, &[("beacon.bin", &body)]);
    assert_repaired_once(&graph, 1);
    assert!(claims_all(&graph.graph().claims, Claim::Complete));
}

fn stored_7z() -> (Vec<u8>, Vec<(&'static str, Vec<u8>)>) {
    let members = vec![
        ("ember.bin", payload(5 * ARTICLE + 11, 41)),
        ("quill.bin", payload(3 * ARTICLE - 3, 42)),
    ];
    let mut writer = ArchiveWriter::new(Cursor::new(Vec::new())).unwrap();
    writer.set_content_methods(vec![EncoderConfiguration::new(EncoderMethod::COPY)]);
    for (name, bytes) in &members {
        let mut entry = ArchiveEntry::new_file(name);
        entry.size = bytes.len() as u64;
        writer
            .push_archive_entry(entry, Some(Cursor::new(bytes.clone())))
            .unwrap();
    }
    (writer.finish().unwrap().into_inner(), members)
}

// As beside PAR2: the volume is repaired in the stream.
#[tokio::test]
async fn a_damaged_stored_7z_beside_par3_is_repaired() {
    let (archive, members) = stored_7z();
    let mut posts = vec![Post::plain("lantern.7z", archive.clone())];
    posts.extend(par3_set("lantern", &[("lantern.7z", &archive)], 2));
    // The second article is member bytes: the signature header is the
    // first article's, and the map is at the tail.
    let scenario = Scenario::new(posts).damaged(0, 1);
    let graph = run(&scenario).await;
    let expected: Vec<(&str, &[u8])> = members
        .iter()
        .map(|(name, bytes)| (*name, bytes.as_slice()))
        .collect();
    assert_delivers(&graph, &expected);
    assert_repaired_once(&graph, 1);
    assert_eq!(graph.graph().claims["lantern.7z"], Claim::Complete);
}

// `ember.bin` is described by a PAR2 set, posted first, and a PAR3 set.
// The PAR2 set repairs the slice; the PAR3 set then reads the member back
// clean and repairs nothing.
#[tokio::test]
async fn a_member_a_par2_and_a_par3_set_describe_is_repaired_once() {
    let ember = payload(3 * ARTICLE, 69);
    let mut posts = vec![Post::plain("ember.bin", ember.clone())];
    posts.extend(par2_set("lantern", &[("ember.bin", &ember)], 2));
    posts.extend(par3_set("beacon", &[("ember.bin", &ember)], 2));
    let scenario = Scenario::new(posts).damaged(0, 1);
    let graph = run(&scenario).await;
    assert_fetched_once(&graph);
    assert_delivers(&graph, &[("ember.bin", &ember)]);
    assert!(claims_all(&graph.graph().claims, Claim::Complete));
    assert_eq!(
        graph.graph().outcomes,
        vec![
            Some(RepairOutcome::Repaired { slices: 1 }),
            Some(RepairOutcome::Clean)
        ]
    );
}

// `ember.bin` arrives clean under a PAR2 set and a PAR3 set. The PAR2 set
// rules it clean from the articles' checksums, and the PAR3 set, which those
// cannot vouch for, rules clean on its word: nothing is read back. Its own
// ruling, with no PAR2 set beside it, reads the member back.
#[tokio::test]
async fn a_clean_member_a_par2_set_vouched_for_is_not_read_back_for_par3() {
    let ember = payload(3 * ARTICLE, 69);
    let mut posts = vec![Post::plain("ember.bin", ember.clone())];
    posts.extend(par2_set("lantern", &[("ember.bin", &ember)], 2));
    posts.extend(par3_set("beacon", &[("ember.bin", &ember)], 2));
    let graph = run(&Scenario::new(posts)).await;
    assert_fetched_once(&graph);
    assert_delivers(&graph, &[("ember.bin", &ember)]);
    assert_eq!(
        graph.graph().outcomes,
        vec![Some(RepairOutcome::Clean), Some(RepairOutcome::Clean)]
    );
    assert_eq!(graph.reads, 0, "the PAR3 set read the member back");

    let alone = run(&Scenario::new(covered(&[("ember.bin", ember.clone())], 2))).await;
    assert_eq!(alone.graph().outcomes, vec![Some(RepairOutcome::Clean)]);
    assert_eq!(
        alone.reads, 1,
        "one read back for the PAR3 set's own ruling"
    );
}

// A PAR3 set over two clean files, a PAR2 set over one of them: the PAR2
// set vouches for that one only, so the PAR3 set reads both back to rule.
#[tokio::test]
async fn a_par3_set_par2_vouches_for_in_part_reads_every_member_back() {
    let ember = payload(3 * ARTICLE, 69);
    let flint = payload(2 * ARTICLE - 5, 71);
    let mut posts = vec![
        Post::plain("ember.bin", ember.clone()),
        Post::plain("flint.bin", flint.clone()),
    ];
    posts.extend(par2_set("lantern", &[("ember.bin", &ember)], 2));
    posts.extend(par3_set(
        "beacon",
        &[("ember.bin", &ember), ("flint.bin", &flint)],
        2,
    ));
    let graph = run(&Scenario::new(posts)).await;
    assert_fetched_once(&graph);
    assert_delivers(&graph, &[("ember.bin", &ember), ("flint.bin", &flint)]);
    assert_eq!(
        graph.graph().outcomes,
        vec![Some(RepairOutcome::Clean), Some(RepairOutcome::Clean)]
    );
    assert_eq!(graph.reads, 2, "one read back per member of the PAR3 set");
}

// `ember.bin` as a PAR2 set describes it, and the same name and length
// with its second slice different, as a PAR3 set describes it.
fn disagreeing() -> (Vec<u8>, Vec<u8>) {
    let par2 = payload(3 * ARTICLE, 69);
    let mut par3 = par2.clone();
    par3[ARTICLE..2 * ARTICLE].copy_from_slice(&payload(ARTICLE, 70));
    (par2, par3)
}

// `posted` as `ember.bin`, then a PAR2 set over `par2` and a PAR3 set over
// `par3`, each of `blocks` recovery blocks, the PAR3 set first when
// `par3_first` says so.
fn both_sets(
    posted: &[u8],
    (par2, par2_blocks): (&[u8], u32),
    (par3, par3_blocks): (&[u8], u64),
    par3_first: bool,
) -> Vec<Post> {
    let mut sets = vec![
        par2_set("lantern", &[("ember.bin", par2)], par2_blocks),
        par3_set("beacon", &[("ember.bin", par3)], par3_blocks),
    ];
    if par3_first {
        sets.reverse();
    }
    let mut posts = vec![Post::plain("ember.bin", posted.to_vec())];
    posts.extend(sets.into_iter().flatten());
    posts
}

fn assert_completes(graph: &Outcome) {
    assert!(
        graph.completed(),
        "{:?} {:?} {:?}",
        graph.status,
        graph.graph().outcomes,
        repair_and_terminal_events(graph)
    );
}

// Posted as the PAR2 set describes it. The PAR2 set rules first and finds
// it clean from the articles' checksums, and the PAR3 set rules clean on its
// word: nothing is rewritten, and the member ends as the PAR2 set describes
// it, whichever set is posted first.
#[tokio::test]
async fn a_par3_set_disagreeing_with_a_posted_file_par2_holds_whole_loses_to_it() {
    let (par2, par3) = disagreeing();
    for par3_first in [false, true] {
        let posts = both_sets(&par2, (&par2, 2), (&par3, 2), par3_first);
        let graph = run(&Scenario::new(posts)).await;
        assert_fetched_once(&graph);
        assert_completes(&graph);
        assert_eq!(
            repair_and_terminal_events(&graph),
            ["JobCompleted"],
            "PAR3 first: {par3_first}"
        );
        assert_delivers(&graph, &[("ember.bin", &par2)]);
    }
}

// Posted as the PAR3 set describes it, the PAR2 set able to rebuild its own
// version: the PAR2 set rewrites the slice once and stands.
#[tokio::test]
async fn a_posted_file_par3_holds_whole_ends_as_the_par2_set_describes_it() {
    let (par2, par3) = disagreeing();
    for par3_first in [false, true] {
        let posts = both_sets(&par3, (&par2, 2), (&par3, 2), par3_first);
        let graph = run(&Scenario::new(posts)).await;
        assert_fetched_once(&graph);
        assert_completes(&graph);
        assert_eq!(
            repair_and_terminal_events(&graph),
            ["RepairComplete 1", "JobCompleted"],
            "PAR3 first: {par3_first}"
        );
        assert_delivers(&graph, &[("ember.bin", &par2)]);
    }
}

// The slice the sets disagree on arrives damaged, and each set can rebuild
// it its own way: the member ends as the PAR2 set describes it.
#[tokio::test]
async fn a_damaged_slice_two_sets_rebuild_differently_ends_as_the_par2_set_describes_it() {
    let (par2, par3) = disagreeing();
    for par3_first in [false, true] {
        let posts = both_sets(&par2, (&par2, 2), (&par3, 2), par3_first);
        let graph = run(&Scenario::new(posts).damaged(0, 1)).await;
        assert_fetched_once(&graph);
        assert_completes(&graph);
        assert_eq!(
            repair_and_terminal_events(&graph),
            ["RepairComplete 1", "JobCompleted"],
            "PAR3 first: {par3_first}"
        );
        assert_delivers(&graph, &[("ember.bin", &par2)]);
    }
}

// The PAR2 set disagrees on two slices and holds one recovery block, so it
// cannot make its version; the PAR3 set repairs the damaged first slice they
// agree on. The member ends as the PAR3 set describes it and the job
// completes.
#[tokio::test]
async fn a_par2_set_short_of_its_version_leaves_the_par3_repair_standing() {
    let par3 = payload(3 * ARTICLE, 69);
    let mut par2 = par3.clone();
    par2[ARTICLE..].copy_from_slice(&payload(2 * ARTICLE, 70));
    for par3_first in [false, true] {
        let posts = both_sets(&par3, (&par2, 1), (&par3, 2), par3_first);
        let graph = run(&Scenario::new(posts).damaged(0, 0)).await;
        assert_fetched_once(&graph);
        assert_completes(&graph);
        assert_eq!(
            repair_and_terminal_events(&graph),
            ["RepairComplete 1", "JobCompleted"],
            "PAR3 first: {par3_first}"
        );
        assert_delivers(&graph, &[("ember.bin", &par3)]);
    }
}

// `beacon.bin` takes two damaged slices against one recovery block;
// `lantern.bin` beside it arrives whole. The partial-delivery invariant
// (2026-10-18) keeps the whole member delivered and ends the job Partial,
// with `beacon.bin` left a damaged leaf.
#[tokio::test]
async fn a_member_par3_cannot_repair_beside_a_whole_one_ends_partial() {
    let lantern = payload(3 * ARTICLE, 70);
    let beacon = payload(4 * ARTICLE, 71);
    let mut posts = vec![
        Post::plain("lantern.mkv", lantern.clone()),
        Post::plain("beacon.mkv", beacon.clone()),
    ];
    posts.extend(par3_set(
        "lantern",
        &[("lantern.mkv", &lantern), ("beacon.mkv", &beacon)],
        1,
    ));
    let scenario = Scenario::new(posts).damaged(1, 1).damaged(1, 2);
    let graph = run(&scenario).await;
    assert!(graph.refetched().is_empty());

    let view = graph.graph();
    assert_eq!(view.claims["lantern.mkv"], Claim::Complete);
    assert_eq!(view.claims["beacon.mkv"], Claim::Damaged);
    assert_eq!(
        view.outcomes,
        vec![Some(RepairOutcome::Impossible {
            damaged: 2,
            reachable: 1
        })]
    );
    assert_eq!(
        graph.status,
        Some(JobStatus::Partial),
        "{:?}",
        graph.failure
    );
    // The repair that could not rebuild the member is what left it short.
    assert_eq!(graph.failure_cause, Some(JobFailureCode::RepairFailed));
    assert!(
        graph.files[&delivered("lantern.mkv")] == lantern,
        "{:?}",
        graph.files.keys()
    );
}

// `ember.bin` under a PAR2 set and `beacon.bin` under a PAR3 set, one
// damaged article each: both sets repair, and the graph announces each
// set's repair once, as it comes back, before the job completes.
#[tokio::test]
async fn a_par2_and_a_par3_set_repairing_different_members_are_announced_once() {
    let ember = payload(3 * ARTICLE, 72);
    let beacon = payload(3 * ARTICLE, 73);
    let mut posts = vec![
        Post::plain("ember.bin", ember.clone()),
        Post::plain("beacon.bin", beacon.clone()),
    ];
    posts.extend(par2_set("ember", &[("ember.bin", &ember)], 2));
    posts.extend(par3_set("beacon", &[("beacon.bin", &beacon)], 2));
    let scenario = Scenario::new(posts).damaged(0, 1).damaged(1, 2);
    let graph = run(&scenario).await;
    assert!(
        graph.completed(),
        "{:?} {:?} {:?} {:?}",
        graph.status,
        graph.graph().outcomes,
        graph.claims,
        repair_and_terminal_events(&graph)
    );
    assert_eq!(
        graph.graph().outcomes,
        vec![
            Some(RepairOutcome::Repaired { slices: 1 }),
            Some(RepairOutcome::Repaired { slices: 1 })
        ]
    );
    assert_eq!(
        repair_and_terminal_events(&graph),
        ["RepairComplete 1", "RepairComplete 1", "JobCompleted"]
    );
}

// `lantern.bin` under a PAR2 set of one recovery block and a PAR3 set of
// four, two articles damaged: the PAR2 set rules short, the PAR3 set
// rebuilds the member, and the PAR2 set then finds it whole, whichever set
// read it first. The graph announces the repair once, with the slices the
// PAR3 set rebuilt, before the job completes.
#[tokio::test]
async fn a_par3_set_repairing_what_a_par2_set_is_short_for_is_announced_once() {
    let lantern = payload(4 * ARTICLE, 74);
    let mut posts = vec![Post::plain("lantern.bin", lantern.clone())];
    posts.extend(par2_set("lantern", &[("lantern.bin", &lantern)], 1));
    posts.extend(par3_set("lantern", &[("lantern.bin", &lantern)], 4));
    let scenario = Scenario::new(posts).damaged(0, 1).damaged(0, 2);
    let graph = run(&scenario).await;
    assert_delivers(&graph, &[("lantern.bin", &lantern)]);
    assert!(graph.refetched().is_empty(), "{:?}", graph.refetched());
    assert_eq!(
        graph.graph().outcomes,
        vec![
            Some(RepairOutcome::Clean),
            Some(RepairOutcome::Repaired { slices: 2 })
        ]
    );
    assert_eq!(
        repair_and_terminal_events(&graph),
        vec!["RepairComplete 2".to_string(), "JobCompleted".to_string()]
    );
}

// A PAR3 set over `files` built with `codec`, `recovery` blocks.
fn par3_coded(
    base: &str,
    files: &[(&str, &[u8])],
    codec: CreationCodec,
    recovery: u64,
) -> Vec<Post> {
    let options = CreationOptions {
        codec,
        recovery_count: recovery,
        ..CreationOptions::default()
    };
    par3_set_with(base, files, options)
}

// `beacon.bin` is described by the set and never posted: the set announces
// it absent, and the repair writes it whole beside `lantern.bin`.
#[tokio::test]
async fn a_file_a_par3_set_describes_and_the_post_withholds_is_rebuilt() {
    let lantern = payload(3 * ARTICLE, 80);
    let beacon = payload(2 * ARTICLE, 81);
    let mut posts = vec![Post::plain("lantern.bin", lantern.clone())];
    posts.extend(par3_set(
        "lantern",
        &[("lantern.bin", &lantern), ("beacon.bin", &beacon)],
        3,
    ));
    let graph = run(&Scenario::new(posts)).await;
    assert_delivers(
        &graph,
        &[("lantern.bin", &lantern), ("beacon.bin", &beacon)],
    );
    assert_repaired_and_announced(&graph, &[RepairOutcome::Repaired { slices: 2 }], 2);
}

// A set written under FFT Reed-Solomon, one cohort, two adjacent articles
// damaged: the FFT recovery blocks the two rows need are fetched, and
// rebuild them.
#[tokio::test]
async fn two_damaged_articles_under_an_fft_par3_set_are_repaired() {
    let lantern = payload(6 * ARTICLE, 82);
    let mut posts = vec![Post::plain("lantern.bin", lantern.clone())];
    let fft = CreationCodec::Fft {
        capacity_log2: 2,
        interleave: 0,
    };
    posts.extend(par3_coded("lantern", &[("lantern.bin", &lantern)], fft, 4));
    let scenario = Scenario::new(posts).damaged(0, 1).damaged(0, 2);
    let graph = run(&scenario).await;
    assert_delivers(&graph, &[("lantern.bin", &lantern)]);
    assert_eq!(graph.graph().blocks_reachable, 2);
    assert_repaired_and_announced(&graph, &[RepairOutcome::Repaired { slices: 2 }], 2);
}

// FFT over two interleaved cohorts of uneven size, nine blocks the last a
// short tail, with damage in both cohorts: each cohort rebuilds its own.
#[tokio::test]
async fn damage_in_both_uneven_cohorts_of_an_interleaved_fft_par3_set_is_repaired() {
    let lantern = payload(8 * ARTICLE + 123, 83);
    let mut posts = vec![Post::plain("lantern.bin", lantern.clone())];
    let fft = CreationCodec::Fft {
        capacity_log2: 1,
        interleave: 1,
    };
    posts.extend(par3_coded("lantern", &[("lantern.bin", &lantern)], fft, 4));
    let scenario = Scenario::new(posts)
        .damaged(0, 1)
        .damaged(0, 4)
        .damaged(0, 8);
    let graph = run(&scenario).await;
    assert_delivers(&graph, &[("lantern.bin", &lantern)]);
    assert_repaired_and_announced(&graph, &[RepairOutcome::Repaired { slices: 3 }], 3);
}

// A set that carries its input as Data packets, posted without the payload
// and without its recovery volumes: the set writes the payload whole from
// the input it carries.
#[tokio::test]
async fn a_par3_set_carrying_its_input_rebuilds_the_unposted_payload() {
    let lantern = payload(3 * ARTICLE, 84);
    let options = CreationOptions {
        store_data: true,
        recovery_count: 1,
        ..CreationOptions::default()
    };
    let posts: Vec<Post> = par3_set_with("lantern", &[("lantern.bin", &lantern)], options)
        .into_iter()
        .filter(|post| !post.name.contains(".vol"))
        .collect();
    assert!(
        posts.len() > 1,
        "{:?}",
        posts.iter().map(|post| &post.name).collect::<Vec<_>>()
    );
    let graph = run(&Scenario::new(posts)).await;
    assert_delivers(&graph, &[("lantern.bin", &lantern)]);
    assert_eq!(graph.graph().blocks_reachable, 0);
    assert_repaired_and_announced(&graph, &[RepairOutcome::Repaired { slices: 3 }], 3);
}

// Two independent sets in one post, one Cauchy and one FFT, each over its
// own damaged member. Every PAR3 file is a volume of the one object, so its
// outcome adds both sets' slices, and the job announces them once.
#[tokio::test]
async fn a_cauchy_and_an_fft_par3_set_each_repair_their_own_member() {
    let lantern = payload(4 * ARTICLE, 85);
    let beacon = payload(5 * ARTICLE + 9, 86);
    let mut posts = vec![
        Post::plain("lantern.bin", lantern.clone()),
        Post::plain("beacon.bin", beacon.clone()),
    ];
    posts.extend(par3_set("lantern", &[("lantern.bin", &lantern)], 2));
    let fft = CreationCodec::Fft {
        capacity_log2: 2,
        interleave: 0,
    };
    posts.extend(par3_coded("beacon", &[("beacon.bin", &beacon)], fft, 4));
    let scenario = Scenario::new(posts)
        .damaged(0, 1)
        .damaged(1, 2)
        .damaged(1, 3);
    let graph = run(&scenario).await;
    assert_delivers(
        &graph,
        &[("lantern.bin", &lantern), ("beacon.bin", &beacon)],
    );
    assert_repaired_and_announced(&graph, &[RepairOutcome::Repaired { slices: 3 }], 3);
}

// `beacon.mkv` is described by the set and never posted, and `lantern.mkv`
// arrives with an article damaged; the set holds blocks enough for both.
// With room on the disk for `beacon.mkv` the set rebuilds it and repairs
// `lantern.mkv`, and the job completes. On a disk with no room over its
// reserve the job fails nothing: it waits and asks for a reading, and once
// one shows room it goes on, rebuilds `beacon.mkv`, repairs `lantern.mkv`
// and completes the same.
#[tokio::test]
async fn a_job_on_a_disk_with_no_room_waits_and_completes_once_a_reading_shows_room() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const PLENTY: u64 = 1 << 30;
    let lantern = payload(3 * ARTICLE, 85);
    let beacon = payload(2 * ARTICLE, 86);
    let posts = || {
        let mut posts = vec![Post::plain("lantern.mkv", lantern.clone())];
        posts.extend(par3_set(
            "lantern",
            &[("lantern.mkv", &lantern), ("beacon.mkv", &beacon)],
            4,
        ));
        posts
    };

    let readings = Arc::new(AtomicUsize::new(0));
    let room = disk_with_room(posts(), PLENTY, PLENTY, Arc::clone(&readings)).damaged(0, 1);
    let graph = run(&room).await;
    assert_delivers(
        &graph,
        &[("lantern.mkv", &lantern), ("beacon.mkv", &beacon)],
    );
    assert_repaired_and_announced(&graph, &[RepairOutcome::Repaired { slices: 3 }], 3);
    assert_eq!(readings.load(Ordering::Acquire), 3, "no job waited");

    let readings = Arc::new(AtomicUsize::new(0));
    let short = disk_with_room(posts(), 0, PLENTY, Arc::clone(&readings)).damaged(0, 1);
    let graph = run(&short).await;
    assert!(
        readings.load(Ordering::Acquire) > 3,
        "the job waited and asked for a reading"
    );
    assert_delivers(
        &graph,
        &[("lantern.mkv", &lantern), ("beacon.mkv", &beacon)],
    );
    assert_repaired_and_announced(&graph, &[RepairOutcome::Repaired { slices: 3 }], 3);
}

// The server holds every article of the PAR3 set's one volume and serves
// the rest. The payload lands with a block the set does not vouch for, and
// the set, which took the volume by its posted name, waits on the blocks
// it names rather than ruling short: while the volume is held the job
// reads as fetching repair data, the root still downloading and the post
// lane idle. Once the server lets the volume go the job repairs, no longer
// fetching, and hands the file over whole.
#[tokio::test]
async fn par3_held_recovery_volume_reads_as_fetching_repair_data() {
    let data = payload(8 * ARTICLE, 71);
    let mut damaged = data.clone();
    damaged[2 * ARTICLE..3 * ARTICLE].fill(0);
    let mut posted = vec![Post::plain("lantern.bin", damaged)];
    posted.extend(par3_set("lantern", &[("lantern.bin", &data)], 1));
    assert_eq!(posted.len(), 3, "the file, the index, one volume");
    assert!(posted[2].name.contains(".vol"), "{}", posted[2].name);
    let held = run_holding(&Scenario::new(posted), 2).await;
    assert_eq!(held.outcomes, vec![Some(RepairOutcome::Waiting)]);
    assert_eq!(held.report.status, JobStatus::Downloading);
    assert_eq!(
        held.report.post_state,
        weaver_server_composition::PostState::Idle
    );
    assert!(held.report.fetching_repair_data, "not fetching while held");
    assert!(
        held.after.iter().all(|(_, fetching)| !fetching),
        "still fetching once the volume came: {:?}",
        held.after
    );
    assert_eq!(held.status, Some(JobStatus::Complete));
    assert!(
        held.files[&delivered("lantern.bin")] == data,
        "not repaired"
    );
}

// A set of 128 blocks dealt round two FFT cohorts, 15 rows of recovery cut
// into volumes of 1, 2, 4 and 8 rows, and one article of the payload
// damaged: the repair is one block short in one cohort, one row, so the
// job fetches the volume of one row whole, and of every other volume only
// the head it samples.
#[tokio::test]
async fn a_damaged_article_fetches_only_the_recovery_volume_its_rows_need() {
    let lantern = payload(128 * ARTICLE, 87);
    let mut posts = vec![Post::plain("lantern.bin", lantern.clone())];
    let fft = CreationCodec::Fft {
        capacity_log2: 5,
        interleave: 1,
    };
    posts.extend(par3_coded("lantern", &[("lantern.bin", &lantern)], fft, 30));
    let names: Vec<String> = posts.iter().map(|post| post.name.clone()).collect();
    assert_eq!(posts.len(), 6, "{names:?}");
    let scenario = Scenario::new(posts).damaged(0, 10);
    let graph = run(&scenario).await;
    assert_fetched_once(&graph);
    assert_delivers(&graph, &[("lantern.bin", &lantern)]);
    assert_repaired_and_announced(&graph, &[RepairOutcome::Repaired { slices: 1 }], 1);
    // Articles fetched of each recovery volume, and how many it has.
    let fetched: Vec<(&str, usize, usize)> = scenario
        .posts
        .iter()
        .enumerate()
        .filter(|(_, post)| post.name.contains(".vol"))
        .map(|(file, post)| {
            let asked = graph
                .requests
                .keys()
                .filter(|(at, _)| *at == file as u32)
                .count();
            (
                post.name.as_str(),
                asked,
                post.bytes.len().div_ceil(ARTICLE),
            )
        })
        .collect();
    let whole: Vec<&str> = fetched
        .iter()
        .filter(|(_, asked, articles)| asked == articles)
        .map(|(name, ..)| *name)
        .collect();
    assert_eq!(whole.len(), 1, "{fetched:?}");
    assert!(whole[0].contains(".vol0+1."), "{fetched:?}");
    let parked: usize = fetched
        .iter()
        .filter(|(name, ..)| !name.contains(".vol0+1."))
        .map(|(_, asked, _)| asked)
        .sum();
    assert!(parked <= 3, "{fetched:?}");
}
