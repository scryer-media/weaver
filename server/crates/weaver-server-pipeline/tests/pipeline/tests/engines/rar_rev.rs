// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Standalone RAR recovery volumes: a RAR5 or RAR4 set
// posted without some of its data volumes, beside `.rev` files that can
// rebuild them, or too few that cannot. The set is stored, so the member is
// whole only when every volume is.

use super::archive_scenario_fixtures::rar_rev::{
    MEMBER, crc, posted, rar5_set, rar30_revs, records_and_recovery_volumes_rebuild,
};
pub(super) use super::archive_scenario_fixtures::rar_rev::{assert_lz_four_rebuilt, rar3_rev};
use super::harness::{ARTICLE, Outcome, Post, Scenario, payload, run};
use super::harness::{run_holding, run_holding_where};
use super::rar::{delivered, posts};
pub(super) use super::rar_fixtures::{body, lz_four, rar5_revs};
use crate::pipeline::tests::direct_store::protected_rar4_store_set;
use crate::pipeline::tests::direct_store::scenarios::{HeaderCheck, header_encrypted_store_set};
use crate::pipeline::tests::direct_store::{protected_store_set, single_member_store_set};
use crate::pipeline::tests::{
    single_member_rar4_old_numbering_set, single_member_rar4_old_numbering_set_ending,
    single_recovery_volume_for_rar4_set, with_rar4_header_crcs,
};
use weaver_graph::recovery::RepairOutcome;
use weaver_server_pipeline::jobs::model::JobStatus;

const SECRET: &str = "quill-ember-secret";

// The member alone, every byte as written, after one ruling that rebuilt
// the absent volumes: the `.rev` files are spent and never delivered.
fn assert_rebuilt(outcome: &Outcome, body: &[u8], volumes: u64) {
    assert_eq!(
        outcome.graph().outcomes,
        vec![Some(RepairOutcome::Repaired { slices: volumes })]
    );
    assert!(
        outcome.completed(),
        "{:?} {:?}",
        outcome.status,
        outcome.failure
    );
    assert_eq!(
        outcome.files.keys().cloned().collect::<Vec<_>>(),
        vec![delivered(MEMBER)],
        "delivered names",
    );
    assert!(outcome.files[&delivered(MEMBER)] == body, "member bytes",);
}

#[tokio::test]
async fn rar_rev_rebuilds_one_absent_rar5_volume_from_one_recovery_volume() {
    let (body, scenario) = rar5_set(&[1], 1);
    assert_rebuilt(&run(&scenario).await, &body, 1);
}

// A volume posted short of the size the set's table gives, its last
// article ending early and arriving clean. The volume takes the table's
// size, the set rebuilds it to that size, and the member is delivered
// whole.
#[tokio::test]
async fn rar_rev_rebuilds_a_rar5_volume_posted_short_of_its_table_to_its_size() {
    let body = body();
    let mut volumes = single_member_store_set(MEMBER, &body, 4);
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let revs = rar5_revs("silver.horizon", &bytes, 1);
    let short = volumes[3].1.len() - 24;
    volumes[3].1.truncate(short);
    let scenario = Scenario::new(posted(volumes, &[], revs));
    assert_rebuilt(&run(&scenario).await, &body, 1);
}

// A volume posted one article past the size the set's table gives, every
// byte arriving clean: the stray bytes do not stop the set or the unpack,
// and the member is delivered whole.
#[tokio::test]
async fn rar_rev_delivers_a_rar5_volume_posted_long_of_its_table() {
    let body = body();
    let mut volumes = single_member_store_set(MEMBER, &body, 4);
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let revs = rar5_revs("silver.horizon", &bytes, 1);
    volumes[1].1.extend_from_slice(&[0x5a; ARTICLE]);
    let scenario = Scenario::new(posted(volumes, &[], revs));
    let outcome = run(&scenario).await;
    assert!(
        outcome.completed(),
        "{:?} {:?} {:?}",
        outcome.status,
        outcome.failure,
        outcome.graph().outcomes
    );
    assert_eq!(
        outcome.files.keys().cloned().collect::<Vec<_>>(),
        vec![delivered(MEMBER)],
        "delivered names",
    );
    assert!(outcome.files[&delivered(MEMBER)] == body, "member bytes");
}

#[tokio::test]
async fn rar_rev_rebuilds_two_absent_rar5_volumes_from_two_recovery_volumes() {
    let (body, scenario) = rar5_set(&[1, 3], 2);
    assert_rebuilt(&run(&scenario).await, &body, 2);
}

// What is wrong with the first recovery volume of a set as it was posted.
#[derive(Clone, Copy, Debug)]
enum First {
    Good,
    // A byte of its parity changed before it was posted: every article
    // clean.
    Torn,
    // The article at this ordinal comes damaged.
    Damaged(u32),
    // The article at this ordinal comes whole under a wrong checksum.
    CrcWrong(u32),
    // The article at this ordinal never comes.
    Lost(u32),
}

// The volumes but the ones at `absent`, then `revs`, `first` befalling the
// first of them.
fn first_is(
    first: First,
    volumes: Vec<(String, Vec<u8>)>,
    absent: &[usize],
    mut revs: Vec<Post>,
) -> Scenario {
    let file = (volumes.len() - absent.len()) as u32;
    if let First::Torn = first {
        let at = revs[0].bytes.len() - 12;
        revs[0].bytes[at] ^= 0x01;
    }
    let scenario = Scenario::new(posted(volumes, absent, revs));
    match first {
        First::Good | First::Torn => scenario,
        First::Damaged(ordinal) => scenario.damaged(file, ordinal),
        First::CrcWrong(ordinal) => scenario.crc_wrong(file, ordinal),
        First::Lost(ordinal) => scenario.lost(file, ordinal),
    }
}

// The same volume posted again under another name.
fn copy_of(rev: &Post, name: &str) -> Post {
    Post {
        name: name.to_owned(),
        ..rev.clone()
    }
}

fn rar5_volumes(body: &[u8]) -> (Vec<(String, Vec<u8>)>, Vec<Post>) {
    let volumes = single_member_store_set(MEMBER, body, 4);
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let revs = rar5_revs("silver.horizon", &bytes, 2);
    (volumes, revs)
}

// A RAR3 set and its two recovery volumes, each ending in a footer that
// states its place.
fn rar3_volumes(body: &[u8]) -> (Vec<(String, Vec<u8>)>, Vec<Post>) {
    let volumes =
        single_member_rar4_old_numbering_set_ending("silver.horizon", MEMBER, body, 4, None);
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let revs = rar30_revs("silver.horizon", &bytes, 2)
        .into_iter()
        .enumerate()
        .map(|(at, rev)| {
            let mut bytes = rev.bytes;
            bytes.truncate(bytes.len() - 7);
            bytes.extend_from_slice(&[volumes.len() as u8 - 1, 1, at as u8]);
            let sum = crc(&bytes).to_le_bytes();
            bytes.extend_from_slice(&sum);
            Post::plain(&format!("silver.horizon{}.rev", at + 1), bytes)
        })
        .collect();
    (volumes, revs)
}

// One volume absent and the first recovery volume bad: the set is rebuilt
// from the next, a copy of it or another of its own place, whichever way the
// first is bad, and from the first itself when its bytes are whole.
#[tokio::test]
async fn rar_rev_rebuilds_from_the_next_recovery_volume_when_the_first_is_bad() {
    let body = body();
    for set in [rar5_volumes, rar3_volumes] {
        let (volumes, revs) = set(&body);
        let copy = copy_of(&revs[0], "silver.horizon3.rev");
        let last = revs[0].articles(ARTICLE).count() as u32 - 1;
        for next in [&copy, &revs[1]] {
            for first in [
                First::Good,
                First::Torn,
                First::Damaged(0),
                First::Damaged(1),
                First::Damaged(last - 1),
                First::Damaged(last),
                First::CrcWrong(1),
                First::Lost(1),
            ] {
                let revs = vec![revs[0].clone(), next.clone()];
                let outcome = run(&first_is(first, volumes.clone(), &[1], revs)).await;
                assert!(
                    outcome.completed(),
                    "{first:?} then {}: {:?} {:?} {:?}",
                    next.name,
                    outcome.status,
                    outcome.failure,
                    outcome.graph().outcomes
                );
                assert_rebuilt(&outcome, &body, 1);
            }
        }
    }
}

// The first recovery volume's footer was torn before it was posted, every
// article clean, and counts five data volumes too many: the set is the one
// the other footers state, and is rebuilt.
#[tokio::test]
async fn rar_rev_is_not_described_by_a_torn_footer_that_counts_too_many_volumes() {
    let body = body();
    let (volumes, mut revs) = rar3_volumes(&body);
    let good = copy_of(&revs[0], "silver.horizon3.rev");
    let footer = revs[0].bytes.len() - 7;
    revs[0].bytes[footer] += 5;
    revs.push(good);
    for absent in [&[1][..], &[0, 2]] {
        let outcome = run(&Scenario::new(posted(
            volumes.clone(),
            absent,
            revs.clone(),
        )))
        .await;
        assert_rebuilt(&outcome, &body, absent.len() as u64);
    }
}

// The same, the torn footer being all the set knows of itself while the
// other recovery volumes, or the articles their footers are in, are still
// out: no volume it alone counts is taken for one of the set's.
#[tokio::test]
async fn rar_rev_names_no_volume_a_torn_footer_alone_counts_while_others_are_out() {
    let body = body();
    let (volumes, mut revs) = rar3_volumes(&body);
    let good = copy_of(&revs[0], "silver.horizon3.rev");
    let footer = revs[0].bytes.len() - 7;
    revs[0].bytes[footer] += 5;
    revs.push(good);
    let last = revs[0].articles(ARTICLE).count() as u32 - 1;
    for absent in [&[1][..], &[0, 2]] {
        let torn = (volumes.len() - absent.len()) as u32;
        for from in [0, last] {
            let scenario = Scenario::new(posted(volumes.clone(), absent, revs.clone()));
            let held = run_holding_where(
                &scenario,
                |(file, ordinal)| file > torn && ordinal >= from,
                |_| {},
            )
            .await;
            assert_eq!(
                (held.status, held.files.keys().cloned().collect::<Vec<_>>()),
                (Some(JobStatus::Complete), vec![delivered(MEMBER)]),
                "{absent:?} absent, the others held from article {from}"
            );
            assert!(held.files[&delivered(MEMBER)] == body, "member bytes");
        }
    }
}

// Every copy of the one recovery volume is torn: each is fetched and set
// aside, and the set is impossible.
#[tokio::test]
async fn rar_rev_of_torn_copies_alone_is_impossible() {
    let body = body();
    for set in [rar5_volumes, rar3_volumes] {
        let (volumes, revs) = set(&body);
        let mut torn = revs[0].clone();
        let at = torn.bytes.len() - 12;
        torn.bytes[at] ^= 0x01;
        let copies = (1..=4)
            .map(|at| copy_of(&torn, &format!("silver.horizon{at}.rev")))
            .collect();
        let outcome = run(&Scenario::new(posted(volumes, &[1], copies))).await;
        assert_eq!(
            outcome.graph().outcomes,
            vec![Some(RepairOutcome::Impossible {
                damaged: 1,
                reachable: 0
            })]
        );
        assert!(!outcome.completed());
    }
}

// Copies of one recovery volume cover one absent volume, however many are in
// hand: with two absent the one of another place is fetched and the set is
// rebuilt, and two copies in hand together rebuild the one absent.
#[tokio::test]
async fn rar_rev_counts_copies_of_a_recovery_volume_as_one() {
    let body = body();
    for set in [rar5_volumes, rar3_volumes] {
        let (volumes, revs) = set(&body);
        let copy = copy_of(&revs[0], "silver.horizon3.rev");
        for (absent, revs) in [
            (
                &[0, 2][..],
                vec![revs[0].clone(), copy.clone(), revs[1].clone()],
            ),
            (&[1], vec![revs[0].clone(), copy.clone()]),
        ] {
            // In articles of the harness's size, and each file in one.
            for article in [ARTICLE, 1 << 20] {
                let mut scenario = Scenario::new(posted(volumes.clone(), absent, revs.clone()));
                scenario.article = article;
                assert_rebuilt(&run(&scenario).await, &body, absent.len() as u64);
            }
        }
    }
}

// A RAR 3.0 recovery volume states no checksum. With an article damaged it is
// passed by for the other one, and used when it is the only one: its bytes
// may be whole all the same.
#[tokio::test]
async fn rar_rev_uses_a_damaged_rar_3_0_recovery_volume_only_for_want_of_another() {
    let body = body();
    let volumes: Vec<(String, Vec<u8>)> =
        single_member_rar4_old_numbering_set("silver.horizon", MEMBER, &body, 4)
            .into_iter()
            .map(|(name, bytes)| (name, with_rar4_header_crcs(bytes)))
            .collect();
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let revs = rar30_revs("silver.horizon", &bytes, 2);
    for (first, others, rebuilt) in [
        (First::Damaged(1), true, true),
        (First::CrcWrong(1), true, true),
        (First::CrcWrong(1), false, true),
        (First::Damaged(1), false, false),
    ] {
        let revs = revs[..1 + usize::from(others)].to_vec();
        let outcome = run(&first_is(first, volumes.clone(), &[1], revs)).await;
        if rebuilt {
            assert_rebuilt(&outcome, &body, 1);
        } else {
            // Neither it nor the volume it rebuilds states a checksum: the
            // member's own is what finds the bytes wrong.
            assert!(
                matches!(outcome.status, Some(JobStatus::Failed { .. })),
                "{:?} {:?}",
                outcome.status,
                outcome.failure
            );
            assert!(outcome.files.is_empty(), "nothing is delivered");
        }
    }
}

#[tokio::test]
async fn rar5_records_and_recovery_volumes_rebuild_damage_and_an_absent_volume() {
    // The recovery-record headers require four more payload bytes to keep
    // this set's longest volume even for RAR5 recovery-volume parity words.
    let body = payload(11 * ARTICLE + 33, 61);
    let volumes = protected_store_set(MEMBER, &body, 4, 1);
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let revs = rar5_revs("silver.horizon", &bytes, 1);
    records_and_recovery_volumes_rebuild(Scenario::new(posted(volumes, &[2], revs)), &body).await;
}

// A RAR5 archive posted under a recovery volume's name, after another
// archive. The other archive is founded first, and the `.rev` name, its
// bytes not yet come, founds a recovery set. Its front then signs an
// archive: bytes outrank names, so it leaves the set, opens as the archive
// it is and delivers its member.
#[tokio::test]
async fn rar_rev_named_member_whose_bytes_are_an_archive_opens_as_one() {
    let body = body();
    let other = payload(3 * ARTICLE + 7, 67);
    let mut posted: Vec<(String, Vec<u8>)> = single_member_store_set("other.bin", &other, 1)
        .into_iter()
        .map(|(_, bytes)| ("other.rar".to_owned(), bytes))
        .collect();
    posted.extend(
        single_member_store_set(MEMBER, &body, 1)
            .into_iter()
            .map(|(_, bytes)| ("x.part1.rev".to_owned(), bytes)),
    );
    let outcome = run(&Scenario::new(posts(posted))).await;
    assert!(
        outcome.completed(),
        "{:?} {:?}",
        outcome.status,
        outcome.failure
    );
    let mut names = outcome.files.keys().cloned().collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, vec![delivered(MEMBER), delivered("other.bin")]);
    assert!(outcome.files[&delivered(MEMBER)] == body, "member bytes");
    assert!(
        outcome.files[&delivered("other.bin")] == other,
        "other bytes"
    );
}

// A whole two-volume RAR5 set beside its one real recovery volume,
// `.part1.rev`, and a `.part2.rev` of the same stem whose bytes are a RAR4
// archive of their own, which the RAR5 set's store does not claim. The recovery set, founded by the real one, is
// offered the second by its name, but its front signs an archive: bytes
// outrank names, so the set keeps only the first and rules clean, and the
// second opens as the archive it is and delivers its member.
#[tokio::test]
async fn rar_rev_set_refuses_a_same_stem_member_whose_bytes_are_an_archive() {
    let body = body();
    let volumes = single_member_store_set(MEMBER, &body, 2);
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let revs = rar5_revs("silver.horizon", &bytes, 1);
    assert!(revs[0].name.ends_with(".part1.rev"));
    let other = payload(3 * ARTICLE + 7, 73);
    let archive = single_member_rar4_old_numbering_set("other", "other.bin", &other, 1)
        .into_iter()
        .map(|(_, bytes)| Post::plain("silver.horizon.part2.rev", with_rar4_header_crcs(bytes)));
    let mut posted = posted(volumes, &[], revs);
    posted.extend(archive);
    let outcome = run(&Scenario::new(posted)).await;
    assert!(
        outcome.completed(),
        "{:?} {:?}",
        outcome.status,
        outcome.failure
    );
    assert_eq!(
        outcome.graph().rulings,
        vec![("rar_recovery".to_owned(), Some(RepairOutcome::Clean))]
    );
    let mut names = outcome.files.keys().cloned().collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, vec![delivered(MEMBER), delivered("other.bin")]);
    assert!(outcome.files[&delivered(MEMBER)] == body, "member bytes");
    assert!(
        outcome.files[&delivered("other.bin")] == other,
        "other bytes"
    );
}

#[tokio::test]
async fn rar_rev_rebuilds_one_absent_rar4_volume_from_its_recovery_volume() {
    let body = body();
    let volumes: Vec<(String, Vec<u8>)> =
        single_member_rar4_old_numbering_set("silver.horizon", MEMBER, &body, 4)
            .into_iter()
            .map(|(name, bytes)| (name, with_rar4_header_crcs(bytes)))
            .collect();
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let rev = Post::plain(
        "silver.horizon1.rev",
        single_recovery_volume_for_rar4_set(&bytes),
    );
    let scenario = Scenario::new(posted(volumes, &[2], vec![rev]));
    assert_rebuilt(&run(&scenario).await, &body, 1);
}

// A RAR 3.0 set, whose recovery volumes end in parity and are described by
// their names alone: whole, it is delivered with nothing rebuilt; short of a
// volume, the last included, or of two, it is rebuilt.
#[tokio::test]
async fn rar_rev_takes_a_rar_3_0_set_by_its_recovery_volumes_names() {
    for absent in [&[][..], &[1], &[3], &[0, 2]] {
        let body = body();
        let volumes: Vec<(String, Vec<u8>)> =
            single_member_rar4_old_numbering_set("silver.horizon", MEMBER, &body, 4)
                .into_iter()
                .map(|(name, bytes)| (name, with_rar4_header_crcs(bytes)))
                .collect();
        let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
        let revs = rar30_revs("silver.horizon", &bytes, 2);
        for rev in &revs {
            assert!(rev.bytes.ends_with(&[0]) && !rev.bytes.ends_with(&[0; 7]));
        }
        let outcome = run(&Scenario::new(posted(volumes, absent, revs))).await;
        if !absent.is_empty() {
            assert_rebuilt(&outcome, &body, absent.len() as u64);
            continue;
        }
        assert_eq!(outcome.graph().outcomes, vec![Some(RepairOutcome::Clean)]);
        assert!(
            outcome.completed(),
            "{:?} {:?}",
            outcome.status,
            outcome.failure
        );
        assert_eq!(
            outcome.files.keys().cloned().collect::<Vec<_>>(),
            vec![delivered(MEMBER)]
        );
        assert!(outcome.files[&delivered(MEMBER)] == body, "member bytes");
    }
}

// A set as RAR 3.1 to 3.3 write it, its volumes stating no number: its
// recovery volume ends in a footer, which is what describes it.
#[tokio::test]
async fn rar_rev_rebuilds_an_absent_volume_of_a_rar_3_1_set() {
    let body = body();
    let volumes =
        single_member_rar4_old_numbering_set_ending("silver.horizon", MEMBER, &body, 4, None);
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let rev = Post::plain("silver.horizon1.rev", rar3_rev(&bytes));
    let scenario = Scenario::new(posted(volumes, &[2], vec![rev]));
    assert_rebuilt(&run(&scenario).await, &body, 1);
}

// A compressed RAR4 set as RAR writes it, under part numbering, its third
// volume never posted, beside the one RAR3 recovery volume RAR names
// `.part1.rev`. Its fronts state no volume number, so the fourth volume is
// placed by its name, not beside the second it would link to across the
// hole, and the rebuilt third takes the place its name gives it.
#[tokio::test]
async fn rar_rev_rebuilds_an_absent_volume_of_a_compressed_part_numbered_rar4_set() {
    let volumes = lz_four();
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let rev = Post::plain("silver.horizon.part1.rev", rar3_rev(&bytes));
    let mut scenario = Scenario::new(posted(volumes, &[2], vec![rev]));
    // Each volume over a few articles, as a post carries it: the fourth
    // volume's front reaches the engine before the third is rebuilt.
    scenario.article = 4096;
    assert_lz_four_rebuilt(&run(&scenario).await);
}

#[tokio::test]
async fn rar_rev_rebuilds_two_absent_header_encrypted_volumes() {
    let body = payload(11 * ARTICLE, 61);
    let volumes = header_encrypted_store_set(MEMBER, &body, 5, SECRET, HeaderCheck::For(SECRET));
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let revs = rar5_revs("silver.horizon", &bytes, 2);
    let scenario = Scenario::new(posted(volumes, &[1, 2], revs)).password(SECRET);
    assert_rebuilt(&run(&scenario).await, &body, 2);
}

// Five volumes of an `-hp` set, its member's checksum keyed, as the set was
// made.
fn header_encrypted_set(body: &[u8]) -> Vec<(String, Vec<u8>)> {
    header_encrypted_store_set(MEMBER, body, 5, SECRET, HeaderCheck::For(SECRET))
}

// The volumes, the one at `altered` changed after the set was made: 16
// bytes in its middle, every article consistent with what was posted.
fn altered(mut volumes: Vec<(String, Vec<u8>)>, altered: usize) -> Vec<(String, Vec<u8>)> {
    let middle = volumes[altered].1.len() / 2;
    volumes[altered].1[middle..middle + 16]
        .iter_mut()
        .for_each(|byte| *byte ^= 0x5a);
    volumes
}

// With no recovery posted, the member fails its keyed checksum and nothing
// is delivered whole, as unrar reports the file's CRC failed: in a middle
// volume, whose part's own check fails, and in the last, which only the
// file's checksum covers.
#[tokio::test]
async fn an_altered_header_encrypted_set_without_recovery_fails_its_keyed_checksum() {
    let body = payload(45 * ARTICLE, 61);
    for volume in [1, 4] {
        let set = altered(header_encrypted_set(&body), volume);
        let graph = run(&Scenario::new(posts(set)).password(SECRET)).await;
        assert!(
            matches!(graph.status, Some(JobStatus::Failed { .. })),
            "volume {volume}: {:?} {:?}",
            graph.status,
            graph.failure
        );
        assert!(
            !graph.files.values().any(|bytes| *bytes == body),
            "volume {volume}: {:?}",
            graph.files.keys()
        );
    }
}

// Beside a recovery volume made with the set, the altered volume is rebuilt,
// and it alone, and the member comes out whole.
#[tokio::test]
async fn rar_rev_rebuilds_a_header_encrypted_volume_altered_after_the_set_was_made() {
    let body = payload(45 * ARTICLE, 61);
    let made = header_encrypted_set(&body);
    let bytes: Vec<&[u8]> = made.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    for volume in [1, 4] {
        let revs = rar5_revs("silver.horizon", &bytes, 1);
        let set = posted(altered(made.clone(), volume), &[], revs);
        assert_rebuilt(&run(&Scenario::new(set).password(SECRET)).await, &body, 1);
    }
}

// The same with nothing enciphered, the member's checksum its CRC32.
#[tokio::test]
async fn rar_rev_rebuilds_a_rar5_volume_altered_after_the_set_was_made() {
    let body = body();
    let made = single_member_store_set(MEMBER, &body, 4);
    let bytes: Vec<&[u8]> = made.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    for volume in [1, 3] {
        let revs = rar5_revs("silver.horizon", &bytes, 1);
        let set = posted(altered(made.clone(), volume), &[], revs);
        assert_rebuilt(&run(&Scenario::new(set)).await, &body, 1);
    }
}

#[tokio::test]
async fn rar_rev_short_of_recovery_volumes_fails_the_job_and_delivers_nothing() {
    let (_, scenario) = rar5_set(&[1, 2], 1);
    let graph = run(&scenario).await;
    assert!(
        matches!(graph.status, Some(JobStatus::Failed { .. })),
        "{:?} {:?}",
        graph.status,
        graph.failure
    );
    assert!(graph.files.is_empty(), "{:?}", graph.files.keys());
    let delivery = &graph.graph().delivery;
    assert!(delivery.whole.is_empty(), "{delivery:?}");
    assert!(matches!(
        graph.graph().outcomes.as_slice(),
        [Some(RepairOutcome::Impossible {
            damaged: 2,
            reachable: 1
        })]
    ));
}

#[tokio::test]
async fn rar4_records_and_recovery_volumes_rebuild_damage_and_an_absent_volume() {
    let body = body();
    let volumes = protected_rar4_store_set(MEMBER, &body, 4, 8);
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let rev = Post::plain(
        "silver.horizon.part1.rev",
        single_recovery_volume_for_rar4_set(&bytes),
    );
    records_and_recovery_volumes_rebuild(Scenario::new(posted(volumes, &[2], vec![rev])), &body)
        .await;
}

// Two data volumes never posted and two recovery volumes, the server
// holding the second's every article. The set, founded by the first, took
// the second by its posted name and counts it as coming: one volume in hand
// is short of the two it needs, so it waits rather than ruling short, and
// the job reads as fetching repair data until the server lets it go.
#[tokio::test]
async fn rar_rev_held_recovery_volume_reads_as_fetching_repair_data() {
    let (body, scenario) = rar5_set(&[1, 3], 2);
    let last = scenario.posts.len() as u32 - 1;
    assert!(scenario.posts[last as usize].name.ends_with(".part2.rev"));
    let held = run_holding(&scenario, last).await;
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
    assert!(held.files[&delivered(MEMBER)] == body, "member bytes");
}

// A two-volume RAR5 set, its second volume damaged, beside the one
// recovery volume RAR wrote for it, the server holding that volume's every
// article. None of its bytes have come, so once the archive is founded the
// `.rev` founds its own recovery set by its posted name, and that set counts
// it as coming: it waits rather than ruling short, and the job reads as
// fetching repair data until the server lets the volume go and the set
// rebuilds the damaged volume.
#[tokio::test]
async fn rar_rev_lone_held_recovery_volume_reads_as_fetching_repair_data() {
    let body = body();
    let volumes = single_member_store_set(MEMBER, &body, 2);
    let bytes: Vec<&[u8]> = volumes.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let revs = rar5_revs("silver.horizon", &bytes, 1);
    let scenario = Scenario::new(posted(volumes, &[], revs)).damaged(1, 1);
    let last = scenario.posts.len() as u32 - 1;
    assert_eq!(last, 2);
    assert!(scenario.posts[last as usize].name.ends_with(".part1.rev"));
    let held = run_holding(&scenario, last).await;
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
    assert!(held.files[&delivered(MEMBER)] == body, "member bytes");
}
