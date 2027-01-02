// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod bind_due;
mod bind_members;
mod carriers;
mod columns;
mod countless_names;
mod cross_sets;
mod early_refusals;
mod facts;
mod hashing;
#[cfg(unix)]
mod measure;
mod past_hole;
mod per_call;
mod range_names;
mod recovery_contracts;
mod side_by_side;
mod verdicts;

use weaver_graph::recovery::RepairOutcome;
use weaver_graph::{
    ByteRange, MemberId, Object, ObjectId, Provenance, Recovery, SliceVerdict, VolumeIndex,
};

use super::Par2;
use crate::testing::{Job, par2_set, par2_set_from, payload, segments};

const OWN: ObjectId = ObjectId(7);
const BLOCK: u64 = 512;
const ARTICLE: u64 = 700;

// A namespace holding the recovery files of `sets`, the first one building
// the object, every file delivered in article-sized pieces.
fn job(files: &[(String, Vec<u8>)]) -> Job<Par2> {
    let mut job = Job::new(Par2::new(OWN), OWN);
    for (name, bytes) in files {
        job.volume(name, bytes, ARTICLE as usize, false);
    }
    job
}

fn bind(job: &mut Job<Par2>) -> Vec<MemberId> {
    let mut renamed = Vec::new();
    job.object.bind(&mut job.namespace, &mut renamed);
    renamed
}

// Recovery blocks reachable across the sets, as their rulings say.
fn reachable(object: &Par2) -> u64 {
    let mut sets = Vec::new();
    object.sets(&mut sets);
    sets.iter().map(|set| set.blocks_reachable).sum()
}

// What the namespace feeds: every piece verified unless it touches `bad`.
fn feed(job: &mut Job<Par2>, member: MemberId, bytes: &[u8], bad: Option<ByteRange>) {
    let mut pieces = segments(0, bytes, ARTICLE, BLOCK, true);
    for piece in &mut pieces {
        piece.verified = bad.is_none_or(|bad| piece.range.intersect(bad).is_none());
    }
    job.object.feed(member, &pieces);
}

fn verdicts(job: &Job<Par2>, member: MemberId) -> Vec<SliceVerdict> {
    let mut out = Vec::new();
    job.object.verdicts(member, &mut out);
    out
}

// A member whose bytes at `at` arrived wrong and failed their checksum.
fn damaged_member(
    job: &mut Job<Par2>,
    name: &str,
    bytes: &[u8],
    at: usize,
) -> (MemberId, ByteRange) {
    let mut wrong = bytes.to_vec();
    wrong[at] ^= 0x5A;
    let member = job.member(name, &wrong);
    let article = ByteRange::at(at as u64 / ARTICLE * ARTICLE, ARTICLE)
        .intersect(ByteRange::new(0, bytes.len() as u64));
    let article = article.expect("inside");
    job.arrive(
        member,
        article.start,
        &wrong[article.as_range().start as usize..article.end as usize],
        Provenance::Damaged,
    );
    (member, article)
}

// Descriptions arrive before IFSC, either in the same carrier or another.
// Only two slices are wrong: whole-file fallback would exhaust the two
// recovery blocks before the metadata that identifies those slices arrives.
#[test]
fn delayed_slice_checksums_repair_with_only_the_needed_blocks() {
    for later_carrier in [false, true] {
        let data = payload(1, 5000);
        let mut files = par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1);
        let mut checksums = None;
        for (_, bytes) in &mut files {
            let mut kept = Vec::new();
            let mut at = 0;
            while at < bytes.len() {
                let len = u64::from_le_bytes(*bytes[at + 8..at + 16].as_array().unwrap()) as usize;
                assert!(len >= 64 && at + len <= bytes.len());
                let packet = &bytes[at..at + len];
                if packet[48..64].starts_with(b"PAR 2.0\0IFSC") {
                    checksums.get_or_insert_with(|| packet.to_vec());
                } else {
                    kept.extend_from_slice(packet);
                }
                at += len;
            }
            *bytes = kept;
        }
        let checksums = checksums.expect("fixture carries IFSC");
        let delayed = if later_carrier { files.len() - 1 } else { 0 };
        let boundary = files[delayed].1.len();
        files[delayed].1.extend_from_slice(&checksums);
        let mut job = Job::new(Par2::new(OWN), OWN);
        let mut wrong = data.clone();
        wrong[7] ^= 0x5a;
        wrong[BLOCK as usize + 7] ^= 0x5a;
        let member = job.member("payload.bin", &wrong);
        let bad = ByteRange::new(0, 2 * BLOCK);
        job.arrive(member, 0, &wrong[..bad.end as usize], Provenance::Damaged);
        let volumes: Vec<_> = files
            .iter()
            .map(|(name, bytes)| job.name(name, bytes))
            .collect();
        for (index, (_, bytes)) in files.iter().enumerate() {
            let end = if index == delayed {
                boundary
            } else {
                bytes.len()
            };
            job.object.deliver(
                weaver_graph::Delivery {
                    volume: volumes[index],
                    offset: 0,
                    bytes: &weaver_graph::Evidenced::from(bytes[..end].to_vec()),
                    provenance: Provenance::Fresh,
                },
                &mut |_, _| false,
                &mut Vec::new(),
            );
            if index != delayed {
                job.object.volume_closed(volumes[index], &mut Vec::new());
            }
        }
        bind(&mut job);
        feed(&mut job, member, &wrong, Some(bad));
        assert_eq!(
            job.object
                .repair(&mut job.store, weaver_graph::Budget::default()),
            RepairOutcome::Waiting
        );
        assert_eq!(job.store.members[&member], wrong);
        let mut wants = Vec::new();
        Recovery::wants(&job.object, &mut wants);
        assert!(!wants.is_empty());
        job.object.deliver(
            weaver_graph::Delivery {
                volume: volumes[delayed],
                offset: boundary as u64,
                bytes: &weaver_graph::Evidenced::from(checksums.to_vec()),
                provenance: Provenance::Fresh,
            },
            &mut |_, _| false,
            &mut Vec::new(),
        );
        job.object.volume_closed(volumes[delayed], &mut Vec::new());
        bind(&mut job);
        assert!(matches!(
            job.object
                .repair(&mut job.store, weaver_graph::Budget::default()),
            RepairOutcome::Repaired { .. }
        ));
        assert_eq!(job.store.members[&member], data);
    }
}

#[test]
fn binds_by_its_described_name_without_renaming() {
    let data = payload(1, 5000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    let member = job.member("payload.bin", &data);
    assert!(bind(&mut job).is_empty());
    assert!(job.object.covers(member));
}

#[test]
fn binds_by_a_folded_name_and_keeps_its_own() {
    let data = payload(2, 5000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    let member = job.member("PAYLOAD.BIN", &data);
    assert!(bind(&mut job).is_empty());
    assert!(job.object.covers(member));
    assert_eq!(job.namespace.get(member).unwrap().name, "PAYLOAD.BIN");
}

#[test]
fn binds_by_prefix_and_renames_through_the_namespace() {
    let data = payload(3, 40_000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    let member = job.member("a8f3c1e09b", &data);
    assert_eq!(bind(&mut job), vec![member]);
    assert!(job.object.covers(member));
    assert_eq!(job.namespace.get(member).unwrap().name, "payload.bin");
    // Bound now by name, it is not renamed again.
    assert!(bind(&mut job).is_empty());
}

#[test]
fn unique_content_outranks_another_files_exact_name() {
    let a = payload(31, 5000);
    let b = payload(32, 5000);
    let mut job = job(&par2_set(
        "set",
        &[("a.bin", &a), ("b.bin", &b)],
        BLOCK,
        2,
        1,
    ));
    let member = job.member("b.bin", &a);
    assert_eq!(bind(&mut job), vec![member]);
    assert!(job.object.covers(member));
    assert_eq!(job.namespace.get(member).unwrap().name, "a.bin");
}

#[test]
fn identical_files_bind_to_their_exact_described_names_without_repair() {
    let data = payload(33, 5000);
    let mut job = job(&par2_set(
        "set",
        &[("a.bin", &data), ("b.bin", &data)],
        BLOCK,
        2,
        1,
    ));
    let a = job.member("a.bin", &data);
    let b = job.member("b.bin", &data);
    assert!(bind(&mut job).is_empty());
    for member in [a, b] {
        assert!(job.object.covers(member));
        feed(&mut job, member, &data, None);
        assert!(
            verdicts(&job, member)
                .iter()
                .all(|v| *v == SliceVerdict::Intact)
        );
    }
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    assert_eq!(job.store.writes, 0);
}

#[test]
fn a_content_tie_requires_an_exact_name_among_the_matching_descriptions() {
    let data = payload(33, 5000);
    let other = payload(34, 5000);
    let mut job = job(&par2_set(
        "set",
        &[("a.bin", &data), ("b.bin", &data), ("c.bin", &other)],
        BLOCK,
        2,
        1,
    ));
    for name in ["obfuscated", "A.BIN", "c.bin"] {
        let member = job.member(name, &data);
        assert!(bind(&mut job).is_empty());
        assert!(
            !job.object.covers(member),
            "{name} must not resolve the tie"
        );
    }
}

#[test]
fn an_exact_name_resolves_a_prefix_tie_without_hiding_later_damage() {
    let a = payload(35, 40_000);
    let mut b = a.clone();
    b[20_000] ^= 0x5A;
    let mut job = job(&par2_set(
        "set",
        &[("a.bin", &a), ("b.bin", &b)],
        BLOCK,
        2,
        1,
    ));
    let member = job.member("b.bin", &a);
    assert!(bind(&mut job).is_empty());
    assert!(job.object.covers(member));
    feed(&mut job, member, &a, None);
    let seen = verdicts(&job, member);
    assert!(seen.contains(&SliceVerdict::Damaged));
    assert!(!seen.contains(&SliceVerdict::Intact));
}

// A member its producer started over and announced again under the name it
// was posted with has lost the front it was known by, so nothing binds it by
// that name; once its front arrives again it is known by its content and
// renamed a second time.
#[test]
fn a_member_announced_again_under_its_posted_name_is_renamed_again_by_its_front() {
    let data = payload(3, 40_000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    let member = job.member("a8f3c1e09b", &data);
    assert_eq!(bind(&mut job), vec![member]);
    job.namespace.retract(member);
    job.namespace.rename(member, "a8f3c1e09b");
    job.namespace.get_mut(member).unwrap().length = Some(data.len() as u64);
    assert!(bind(&mut job).is_empty());
    assert!(!job.object.covers(member));
    job.arrive(member, 0, &data, Provenance::Fresh);
    assert_eq!(bind(&mut job), vec![member]);
    assert!(job.object.covers(member));
    assert_eq!(job.namespace.get(member).unwrap().name, "payload.bin");
}

#[test]
fn two_members_claiming_one_description_bind_neither() {
    let data = payload(4, 5000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    let first = job.member("x1", &data);
    let second = job.member("x2", &data);
    assert!(bind(&mut job).is_empty());
    assert!(!job.object.covers(first) && !job.object.covers(second));
}

#[test]
fn a_name_matching_two_members_binds_neither() {
    let data = payload(5, 5000);
    let other = payload(6, 5000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    // Neither carries the described content, and both fold to the name.
    let first = job.member("PAYLOAD.BIN", &other);
    let second = job.member("Payload.Bin", &other);
    bind(&mut job);
    assert!(!job.object.covers(first) && !job.object.covers(second));
}

#[test]
fn a_clean_set_repairs_with_zero_reads() {
    let data = payload(7, 5000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    let member = job.member("payload.bin", &data);
    bind(&mut job);
    feed(&mut job, member, &data, None);
    assert!(
        verdicts(&job, member)
            .iter()
            .all(|verdict| *verdict == SliceVerdict::Intact)
    );
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    assert_eq!((job.store.reads, job.store.volume_reads), (0, 0));
}

#[test]
fn an_unfed_clean_member_is_read_back_and_found_clean() {
    let data = payload(8, 5000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    job.member("payload.bin", &data);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    // Read through the namespace or through a handle it lent.
    let shared = job
        .store
        .shared
        .0
        .load(std::sync::atomic::Ordering::Relaxed);
    assert!(job.store.reads + shared > 0);
    assert_eq!(job.store.writes, 0);
}

#[test]
fn a_damaged_slice_vetoes_every_arm() {
    let data = payload(9, 5000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    let mut wrong = data.clone();
    wrong[1300] ^= 0x01;
    let member = job.member("payload.bin", &wrong);
    bind(&mut job);
    // Every piece claims to be verified, but one slice folds wrong.
    feed(&mut job, member, &wrong, None);
    let seen = verdicts(&job, member);
    assert_eq!(seen[2], SliceVerdict::Damaged);
    assert_eq!(
        seen.iter()
            .filter(|verdict| **verdict == SliceVerdict::Damaged)
            .count(),
        1
    );
    assert!(!seen.contains(&SliceVerdict::Intact));
}

// Evidence folded piece by piece, as articles arrive after the member is
// bound and last first, says what one fold of the whole grid says, clean
// or with one slice wrong.
#[test]
fn evidence_fed_piece_by_piece_says_what_one_fold_of_the_whole_does() {
    let data = payload(13, 5000);
    let mut wrong = data.clone();
    wrong[2300] ^= 0x01;
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1);
    for (bytes, damaged) in [(&data, false), (&wrong, true)] {
        let mut piecewise = job(&files);
        let member = piecewise.member("payload.bin", bytes);
        bind(&mut piecewise);
        for piece in segments(0, bytes, ARTICLE, BLOCK, true).iter().rev() {
            piecewise.object.feed(member, std::slice::from_ref(piece));
        }
        let mut whole = job(&files);
        let other = whole.member("payload.bin", bytes);
        bind(&mut whole);
        feed(&mut whole, other, bytes, None);
        // Every verdict thrown away and folded afresh from the grid.
        let key = whole.object.order[0];
        whole.object.fold_set(key);
        let seen = verdicts(&piecewise, member);
        assert_eq!(seen, verdicts(&whole, other));
        assert_eq!(seen.contains(&SliceVerdict::Damaged), damaged);
        assert_eq!(
            seen.iter().all(|verdict| *verdict == SliceVerdict::Intact),
            !damaged
        );
    }
}

#[test]
fn a_damaged_member_is_repaired_through_member_access() {
    let data = payload(10, 5000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    let (member, bad) = damaged_member(&mut job, "payload.bin", &data, 2100);
    bind(&mut job);
    let wrong = job.store.members[&member].clone();
    feed(&mut job, member, &wrong, Some(bad));
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { slices } if slices >= 1),
        "{outcome:?}"
    );
    assert!(job.store.members[&member] == data);
    assert!(job.store.writes > 0 && job.store.volume_reads > 0);
    // Each slice it writes is counted twice: staged, then placed into the
    // member while the staged output still stands.
    let RepairOutcome::Repaired { slices } = outcome else {
        unreachable!()
    };
    assert_eq!(job.store.will_write, 2 * slices * BLOCK);
}

// A member that arrived with its bytes shifted along by three, so three
// longer than described, is rebuilt, and the bind after recognises it at the
// described length: what is left is the file, its whole-file hash the
// description's.
#[test]
fn a_repaired_member_longer_than_described_is_recognised_at_its_length() {
    let data = payload(12, 5000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 12, 1));
    let mut shifted = vec![0x9b, 0x7d, 0x1f];
    shifted.extend_from_slice(&data);
    let member = job.member("payload.bin", &shifted);
    assert!(bind(&mut job).is_empty());
    feed(&mut job, member, &shifted, None);
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { .. }),
        "{outcome:?}"
    );
    assert_eq!(bind(&mut job), vec![member]);
    let record = job.namespace.get(member).unwrap();
    assert_eq!(record.name, "payload.bin");
    assert_eq!(record.length, Some(data.len() as u64));
    assert!(record.is_complete());
    let described = job
        .object
        .sets
        .values()
        .find_map(|state| {
            let file = state
                .members()
                .iter()
                .find_map(|(file, bound)| (*bound == member).then_some(*file))?;
            state.usable()?.file_description(&file).cloned()
        })
        .expect("the set describes the member");
    assert_eq!(described.length, data.len() as u64);
    let repaired = &job.store.members[&member][..data.len()];
    assert_eq!(par2_rs::checksum::md5(repaired), described.hash_full);
    // Recognised once, it is not again.
    assert!(bind(&mut job).is_empty());
}

// A member none of whose bytes came, booked at more than the described
// length for the articles it lost, is rebuilt at the described length and
// takes it: what was booked never arrived, and keeps its name. The bind
// lists it, as it lists every member it settles at another length.
#[test]
fn a_repaired_member_booked_longer_than_described_takes_the_described_length() {
    let data = payload(13, 5000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 12, 1));
    let booked = data.len() as u64 + 300;
    let member = job.namespace.announce("payload.bin", Some(booked));
    job.store.members.insert(member, Vec::new());
    assert!(bind(&mut job).is_empty());
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { .. }),
        "{outcome:?}"
    );
    assert_eq!(bind(&mut job), vec![member]);
    let record = job.namespace.get(member).unwrap();
    assert_eq!(record.name, "payload.bin");
    assert_eq!(record.length, Some(data.len() as u64));
}

#[test]
fn two_sets_in_one_namespace_bind_and_repair_apart() {
    let one = payload(11, 5000);
    let two = payload(12, 6000);
    let mut files = par2_set("first", &[("one.bin", &one)], BLOCK, 2, 1);
    files.extend(par2_set("second", &[("two.bin", &two)], 1024, 2, 1));
    let mut job = job(&files);
    let first = job.member("one.bin", &one);
    let (second, bad) = damaged_member(&mut job, "two.bin", &two, 4500);
    bind(&mut job);
    assert!(job.object.covers(first) && job.object.covers(second));
    feed(&mut job, first, &one, None);
    let wrong = job.store.members[&second].clone();
    feed(&mut job, second, &wrong, Some(bad));
    assert_eq!(verdicts(&job, first).len(), 10);
    assert_eq!(verdicts(&job, second).len(), 6);
    assert!(matches!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { .. }
    ));
    assert!(job.store.members[&second] == two);
    assert!(job.store.members[&first] == one);
}

// Each member's evidence is kept on the slices of the set that binds it,
// and on no other set's: sets of other slice sizes cost it nothing.
#[test]
fn a_member_is_recorded_on_the_slices_of_its_own_set_alone() {
    let one = payload(41, 5000);
    let two = payload(42, 6000);
    let mut files = par2_set("first", &[("one.bin", &one)], BLOCK, 2, 1);
    files.extend(par2_set("second", &[("two.bin", &two)], 1024, 2, 1));
    let mut job = job(&files);
    let first = job.member("one.bin", &one);
    let second = job.member("two.bin", &two);
    bind(&mut job);
    feed(&mut job, first, &one, None);
    feed(&mut job, second, &two, None);
    assert_eq!(
        job.object.grid.sizes(first),
        vec![BLOCK, crate::grid::WHOLE]
    );
    assert_eq!(
        job.object.grid.sizes(second),
        vec![1024, crate::grid::WHOLE]
    );
    for member in [first, second] {
        assert!(
            verdicts(&job, member)
                .iter()
                .all(|verdict| *verdict == SliceVerdict::Intact)
        );
    }
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    assert_eq!((job.store.reads, job.store.volume_reads), (0, 0));
}

// A member two sets describe is recorded on the slices of both, so the
// set that cannot rebuild it gives it to one that already holds what
// arrived: nothing is asked for again, and nothing is unknown to it.
#[test]
fn a_member_that_moves_to_a_set_of_other_slices_takes_its_evidence_along() {
    let shared = payload(43, 5000);
    let mut files = par2_set("first", &[("shared.bin", &shared)], BLOCK, 1, 1);
    files.extend(par2_set("second", &[("shared.bin", &shared)], 1024, 4, 1));
    let mut job = job(&files);
    let member = job.member("shared.bin", &shared);
    bind(&mut job);
    let (first, second) = (job.object.order[0], job.object.order[1]);
    assert!(job.object.sets[&first].bound(member).is_some());
    // Two of the first set's slices at the same bytes of each, so its one
    // block rebuilds neither even by columns, and one of the second's.
    let lost = [ByteRange::new(100, 200), ByteRange::new(612, 712)];
    let mut pieces = segments(0, &shared, ARTICLE, BLOCK, true);
    for piece in &mut pieces {
        piece.verified = lost
            .iter()
            .all(|lost| piece.range.intersect(*lost).is_none());
    }
    // Cut at the first set's slices, which the second's are made of.
    job.object.feed(member, &pieces);
    assert_eq!(
        job.object.grid.sizes(member),
        vec![BLOCK, 1024, crate::grid::WHOLE]
    );
    for lost in lost {
        Recovery::refused(&mut job.object, member, lost);
    }
    assert!(job.object.sets[&first].bound(member).is_none());
    assert!(job.object.sets[&second].bound(member).is_some());
    let mut unfed = Vec::new();
    job.object.unfed(&mut unfed);
    assert!(unfed.is_empty(), "the second set holds what arrived");
    let said = verdicts(&job, member);
    assert_eq!(said.len(), 5);
    assert!(
        said[1..]
            .iter()
            .all(|verdict| *verdict == SliceVerdict::Intact)
    );
}

// A set whose index comes after a member's bytes describes a member the
// first set binds. What arrived was recorded on the first set's slices
// alone, so the member is asked for again, once, and said again it is
// recorded on the later set's slices too.
#[test]
fn a_set_that_comes_to_describe_a_member_asks_for_what_came_before() {
    let shared = payload(44, 5000);
    let first = par2_set("first", &[("shared.bin", &shared)], BLOCK, 1, 1);
    let second = par2_set("second", &[("shared.bin", &shared)], 1024, 4, 1);
    let mut job = job(&first);
    let member = job.member("shared.bin", &shared);
    bind(&mut job);
    feed(&mut job, member, &shared, None);
    assert_eq!(
        job.object.grid.sizes(member),
        vec![BLOCK, crate::grid::WHOLE]
    );
    let mut unfed = Vec::new();
    job.object.unfed(&mut unfed);
    assert!(unfed.is_empty(), "one set describes it");
    for (name, bytes) in &second {
        job.volume(name, bytes, ARTICLE as usize, false);
    }
    bind(&mut job);
    assert!(job.object.moved());
    job.object.unfed(&mut unfed);
    assert_eq!(unfed, vec![member]);
    job.object
        .feed(member, &segments(0, &shared, ARTICLE, 1024, true));
    assert_eq!(
        job.object.grid.sizes(member),
        vec![BLOCK, 1024, crate::grid::WHOLE]
    );
    unfed.clear();
    job.object.unfed(&mut unfed);
    assert!(unfed.is_empty(), "asked for once");
    assert!(!job.object.moved());
}

#[test]
fn a_shared_recovery_file_feeds_both_sets() {
    let one = payload(13, 5000);
    let two = payload(14, 5000);
    let first = par2_set("first", &[("one.bin", &one)], BLOCK, 2, 1);
    let second = par2_set("second", &[("two.bin", &two)], BLOCK, 2, 1);
    // Each set's index alone, and one file carrying both sets' blocks.
    let mut shared = first[1].1.clone();
    shared.extend_from_slice(&second[1].1);
    let files = vec![
        first[0].clone(),
        second[0].clone(),
        ("shared.vol00+04.par2".to_owned(), shared),
    ];
    let mut job = job(&files);
    let (left, left_bad) = damaged_member(&mut job, "one.bin", &one, 600);
    let (right, right_bad) = damaged_member(&mut job, "two.bin", &two, 3000);
    bind(&mut job);
    assert!(job.object.covers(left) && job.object.covers(right));
    let wrong = job.store.members[&left].clone();
    feed(&mut job, left, &wrong, Some(left_bad));
    let wrong = job.store.members[&right].clone();
    feed(&mut job, right, &wrong, Some(right_bad));
    assert_eq!(reachable(&job.object), 4);
    assert!(matches!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { .. }
    ));
    assert!(job.store.members[&left] == one);
    assert!(job.store.members[&right] == two);
}

#[test]
fn blocks_reachable_drops_when_a_volume_is_lost() {
    let data = payload(15, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 2);
    assert_eq!(files.len(), 3);
    let mut job = job(&files);
    job.member("payload.bin", &data);
    bind(&mut job);
    let before = reachable(&job.object);
    assert_eq!(before, 4);
    let lost = files[2].1.len() as u64;
    let mut out = Vec::new();
    job.object.volume_lost(
        weaver_graph::VolumeIndex(2),
        ByteRange::new(0, lost),
        &mut out,
    );
    assert!(reachable(&job.object) < before);
}

// Two losses told apart, then told again as the one run they make, as a
// restore tells them: the blocks they take from what the open volume is
// asked to bring are counted once.
#[test]
fn a_loss_told_again_as_one_run_costs_its_blocks_once() {
    let data = payload(15, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 16, 2);
    let mut job = job(&files[..2]);
    job.member("payload.bin", &data);
    let later = named_volume(&mut job, &files[files.len() - 1]);
    bind(&mut job);
    let coming = |object: &Par2| object.volumes[later.0 as usize].coming(object.smallest_packet());
    let whole = coming(&job.object);
    let mut out = Vec::new();
    job.object
        .volume_lost(later, ByteRange::new(0, 1), &mut out);
    job.object
        .volume_lost(later, ByteRange::new(1, 2), &mut out);
    let lost = coming(&job.object);
    assert!(lost < whole, "the losses cost blocks");
    job.object
        .volume_lost(later, ByteRange::new(0, 2), &mut out);
    job.object
        .volume_lost(later, ByteRange::new(1, 2), &mut out);
    assert_eq!(coming(&job.object), lost);
}

#[test]
fn a_repair_short_of_blocks_reports_counts() {
    let data = payload(16, 5000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    let mut wrong = data.clone();
    for at in [100, 1100, 2100] {
        wrong[at] ^= 0x33;
    }
    let member = job.member("payload.bin", &wrong);
    job.arrive(member, 0, &wrong[..2800], Provenance::Damaged);
    bind(&mut job);
    feed(&mut job, member, &wrong, Some(ByteRange::new(0, 2800)));
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 3,
            reachable: 2
        }
    );
    assert_eq!(job.store.writes, 0);
}

// A set short of blocks names to the namespace only the bytes of each bad
// slice no article vouched for, as it locates damage for a repair by
// columns: an article that arrived whole stays vouched for, so a later
// repair, once another set rebuilt what this one shares, can still locate
// the damage. A slice every article of which arrived whole and still
// failed is named whole.
#[test]
fn a_short_set_names_only_the_unvouched_bytes_of_its_bad_slices() {
    let data = payload(16, 5000);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    let mut wrong = data.clone();
    for at in [100, 1100, 2100, 3700] {
        wrong[at] ^= 0x33;
    }
    let member = job.member("payload.bin", &wrong);
    // The articles holding bytes 100, 1100 and 2100 failed their own
    // checksums; the one holding 3700 passed it, wrong as posted.
    let bad = [
        ByteRange::new(0, 700),
        ByteRange::new(700, 1400),
        ByteRange::new(2100, 2800),
    ];
    for range in bad {
        job.arrive(
            member,
            range.start,
            &wrong[range.start as usize..range.end as usize],
            Provenance::Damaged,
        );
    }
    bind(&mut job);
    let mut pieces = segments(0, &wrong, ARTICLE, BLOCK, true);
    for piece in &mut pieces {
        piece.verified = bad.iter().all(|bad| piece.range.intersect(*bad).is_none());
    }
    job.object.feed(member, &pieces);
    assert!(matches!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible { damaged: 4, .. }
    ));
    let mut found = job.store.found.clone();
    found.sort_by_key(|(_, range)| range.start);
    assert_eq!(
        found,
        [
            (member, ByteRange::new(0, 512)),
            (member, ByteRange::new(1024, 1400)),
            (member, ByteRange::new(2100, 2560)),
            (member, ByteRange::new(3584, 4096)),
        ]
    );
}

#[test]
fn wants_asks_for_recovery_while_short() {
    let data = payload(17, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 2);
    let mut job = Job::new(Par2::new(OWN), OWN);
    job.volume(&files[0].0, &files[0].1, ARTICLE as usize, false);
    // A volume named but not yet arrived.
    let volume = job.name(&files[1].0, &files[1].1);
    let (member, bad) = damaged_member(&mut job, "payload.bin", &data, 300);
    bind(&mut job);
    let wrong = job.store.members[&member].clone();
    feed(&mut job, member, &wrong, Some(bad));
    let mut seeks = Vec::new();
    Recovery::wants(&job.object, &mut seeks);
    assert!(!seeks.is_empty());
    assert!(
        seeks
            .iter()
            .all(|seek| seek.volume == volume && seek.purpose == weaver_graph::Purpose::Recovery)
    );
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
}

// The PAR2 file with every packet of the given types left out: an index
// posted without the descriptions, which ride in the volumes instead.
fn without_packets(bytes: &[u8], kinds: &[&[u8; 16]]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut at = 0;
    while at + 64 <= bytes.len() {
        let length = u64::from_le_bytes(*bytes[at + 8..at + 16].as_array().unwrap()) as usize;
        if !kinds.iter().any(|kind| bytes[at + 48..at + 64] == kind[..]) {
            out.extend_from_slice(&bytes[at..at + length]);
        }
        at += length;
    }
    out
}

const FILE_DESC: &[u8; 16] = b"PAR 2.0\0FileDesc";
const IFSC: &[u8; 16] = b"PAR 2.0\0IFSC\0\0\0\0";

// An index read through with no description in it, one recovery volume
// named and not yet in, and the member the set protects.
fn undescribed(seed: u64, damaged: bool) -> (Job<Par2>, VolumeIndex, MemberId) {
    let data = payload(seed, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 2);
    let mut job = Job::new(Par2::new(OWN), OWN);
    let index = without_packets(&files[0].1, &[FILE_DESC, IFSC]);
    job.volume(&files[0].0, &index, ARTICLE as usize, false);
    let volume = job.name(&files[1].0, &files[1].1);
    let member = if damaged {
        damaged_member(&mut job, "payload.bin", &data, 300).0
    } else {
        job.member("payload.bin", &data)
    };
    bind(&mut job);
    assert!(!job.object.sets.is_empty());
    assert!(
        job.object
            .sets
            .values()
            .all(|state| state.usable().is_none())
    );
    (job, volume, member)
}

fn asked(job: &Job<Par2>) -> Vec<VolumeIndex> {
    let mut seeks = Vec::new();
    Recovery::wants(&job.object, &mut seeks);
    seeks
        .iter()
        .filter(|seek| seek.purpose == weaver_graph::Purpose::Recovery)
        .map(|seek| seek.volume)
        .collect()
}

// A set whose index carries no description reads a volume for one only
// once the namespace shows damage it may cover. On a whole post it checks
// nothing and asks for nothing: no recovery byte is spent on it. Damage
// that shows after it ruled so, a range refused or bytes held damaged,
// makes it due again.
#[test]
fn an_undescribed_set_asks_for_a_volume_only_once_damage_shows() {
    let (mut job, volume, member) = undescribed(23, false);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Unread
    );
    assert!(asked(&job).is_empty());
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Unread));
    Recovery::refused(&mut job.object, member, ByteRange::new(0, 700));
    assert_eq!(job.object.outcome(), None);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    assert_eq!(asked(&job), vec![volume]);

    let (mut job, volume, _) = undescribed(23, true);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    let wanted = asked(&job);
    assert!(!wanted.is_empty());
    assert!(wanted.iter().all(|asked| *asked == volume));
}

// A set that ruled it checked nothing, with no volume left to describe
// it, is tried again when a volume binds: the descriptions may be in it.
// A file lost whole is refused, never fed; the refusal is the damage.
#[test]
fn a_volume_bound_after_an_unread_ruling_reopens_the_set() {
    let data = payload(24, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 2);
    let mut job = Job::new(Par2::new(OWN), OWN);
    let index = without_packets(&files[0].1, &[FILE_DESC, IFSC]);
    job.volume(&files[0].0, &index, ARTICLE as usize, false);
    let member = job
        .namespace
        .announce("payload.bin", Some(data.len() as u64));
    Recovery::refused(
        &mut job.object,
        member,
        ByteRange::new(0, data.len() as u64),
    );
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Unread
    );
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Unread));
    let (name, bytes) = &files[1];
    let volume = job.name(name, bytes);
    assert_eq!(job.object.outcome(), None);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    assert_eq!(asked(&job), vec![volume]);
    let mut out = Vec::new();
    for (at, piece) in bytes.chunks(ARTICLE as usize).enumerate() {
        job.object.deliver(
            weaver_graph::Delivery {
                volume,
                offset: at as u64 * ARTICLE,
                bytes: &weaver_graph::Evidenced::from(piece.to_vec()),
                provenance: Provenance::Fresh,
            },
            &mut |_, _| false,
            &mut out,
        );
    }
    job.object.volume_closed(volume, &mut out);
    assert!(
        job.object
            .sets
            .values()
            .all(|state| state.usable().is_some())
    );
    assert_eq!(job.object.outcome(), None);
}

// A set short of recovery blocks waits while the pieces that bring none
// arrive, and is due again in the step the block it needs is in hand: no
// repair and no close between.
#[test]
fn a_short_set_waits_until_the_blocks_it_needs_are_in_hand() {
    let data = payload(18, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 2);
    let mut job = Job::new(Par2::new(OWN), OWN);
    job.volume(&files[0].0, &files[0].1, ARTICLE as usize, false);
    let (name, bytes) = &files[1];
    let volume = job.name(name, bytes);
    let (member, bad) = damaged_member(&mut job, "payload.bin", &data, 300);
    bind(&mut job);
    let wrong = job.store.members[&member].clone();
    feed(&mut job, member, &wrong, Some(bad));
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    let held = |job: &Job<Par2>| -> usize {
        job.object
            .sets
            .values()
            .map(|state| state.recovery.len())
            .sum()
    };
    let mut out = Vec::new();
    for (index, piece) in bytes.chunks(ARTICLE as usize).enumerate() {
        assert_eq!(job.object.outcome(), Some(RepairOutcome::Waiting));
        job.object.deliver(
            weaver_graph::Delivery {
                volume,
                offset: index as u64 * ARTICLE,
                bytes: &weaver_graph::Evidenced::from(piece.to_vec()),
                provenance: Provenance::Fresh,
            },
            &mut |_, _| false,
            &mut out,
        );
        assert_eq!(job.object.outcome().is_none(), held(&job) > 0);
        if held(&job) > 0 {
            break;
        }
    }
    assert_eq!(held(&job), 1);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 1 }
    );
    assert_eq!(
        job.object.outcome(),
        Some(RepairOutcome::Repaired { slices: 1 })
    );
    assert!(job.store.members[&member] == data);
}

// An object that has found no set has not ruled while its volume's bytes
// may still hold one: the front of an index is only a packet header. Once
// the volume is read through with no set in it, nothing was checked: it is
// Unread, no verdict on any member, not due again every step, and a set
// found later makes it due once.
#[test]
fn an_object_with_no_sets_rules_unread_once_a_volume_is_read_through() {
    let data = payload(18, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 2);
    let mut job = Job::new(Par2::new(OWN), OWN);
    assert_eq!(job.object.outcome(), None);
    let (name, bytes) = &files[0];
    let header = &bytes[..par2_rs::packet::HEADER_SIZE];
    let volume = job.name(name, header);
    let mut out = Vec::new();
    job.object.deliver(
        weaver_graph::Delivery {
            volume,
            offset: 0,
            bytes: &weaver_graph::Evidenced::from(header.to_vec()),
            provenance: Provenance::Fresh,
        },
        &mut |_, _| false,
        &mut out,
    );
    assert!(job.object.sets.is_empty());
    assert_eq!(job.object.outcome(), None);
    job.object.volume_closed(volume, &mut out);
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Unread));
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Unread
    );
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Unread));
    job.volume(&files[1].0, &files[1].1, ARTICLE as usize, false);
    assert_eq!(job.object.outcome(), None);
}

// An object with no set says its index never arrived while no volume is read
// through, and that it found no set once one is read through with none in it.
#[test]
fn an_object_with_no_sets_says_why() {
    use weaver_graph::recovery::{Recovery, Unbound, UnboundReason};
    let data = payload(18, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 2);
    let mut job = Job::new(Par2::new(OWN), OWN);
    let reasons = |object: &Par2| {
        let mut unbound = Vec::new();
        object.unbound(&mut unbound);
        unbound
    };
    let undescribed = vec![Unbound {
        id: None,
        reason: UnboundReason::Undescribed,
    }];
    assert_eq!(reasons(&job.object), undescribed);
    let (name, bytes) = &files[0];
    let header = &bytes[..par2_rs::packet::HEADER_SIZE];
    let volume = job.name(name, header);
    let mut out = Vec::new();
    job.object.deliver(
        weaver_graph::Delivery {
            volume,
            offset: 0,
            bytes: &weaver_graph::Evidenced::from(header.to_vec()),
            provenance: Provenance::Fresh,
        },
        &mut |_, _| false,
        &mut out,
    );
    assert_eq!(reasons(&job.object), undescribed);
    job.object.volume_closed(volume, &mut out);
    assert_eq!(
        reasons(&job.object),
        vec![Unbound {
            id: None,
            reason: UnboundReason::NoSet,
        }]
    );
}

// The front of a volume walk steps over a lost article and resyncs on the
// next packet, so every recovery packet clear of the loss is still found.
#[test]
fn a_lost_article_inside_a_volume_keeps_the_packets_past_it() {
    let data = payload(17, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 1);
    assert_eq!(files.len(), 2);
    let mut job = job(&files[..1]);
    job.member("payload.bin", &data);
    let (name, bytes) = &files[1];
    let volume = job
        .object
        .claim(name, (&bytes[..64]).into(), None)
        .last()
        .copied()
        .expect("a PAR2 volume");
    let lost = ByteRange::at(ARTICLE, ARTICLE);
    let mut out = Vec::new();
    for (index, piece) in bytes.chunks(ARTICLE as usize).enumerate() {
        let offset = index as u64 * ARTICLE;
        if offset == lost.start {
            continue;
        }
        job.object.deliver(
            weaver_graph::Delivery {
                volume,
                offset,
                bytes: &weaver_graph::Evidenced::from(piece.to_vec()),
                provenance: Provenance::Fresh,
            },
            &mut |_, _| false,
            &mut out,
        );
    }
    job.object.volume_lost(volume, lost, &mut out);
    job.object.volume_closed(volume, &mut out);
    bind(&mut job);
    // Recovery packets wholly outside the lost article.
    let mut clear = 0;
    let mut at = 0usize;
    while at + 64 <= bytes.len() {
        let length = u64::from_le_bytes(*bytes[at + 8..at + 16].as_array().expect("8 bytes"));
        let packet = ByteRange::at(at as u64, length);
        if &bytes[at + 48..at + 64] == b"PAR 2.0\0RecvSlic" && packet.intersect(lost).is_none() {
            clear += 1;
        }
        at += length as usize;
    }
    assert!(clear >= 2, "the fixture keeps packets past the loss");
    assert_eq!(reachable(&job.object), clear);
}

// A set's volume named but not yet arrived: claimed from its front, so
// nothing of it is walked and it may be any set's.
fn named_volume(job: &mut Job<Par2>, file: &(String, Vec<u8>)) -> weaver_graph::VolumeIndex {
    job.name(&file.0, &file.1)
}

fn wanted(job: &mut Job<Par2>) -> Vec<weaver_graph::VolumeIndex> {
    let mut seeks = Vec::new();
    Recovery::wants(&job.object, &mut seeks);
    let mut volumes: Vec<_> = seeks.iter().map(|seek| seek.volume).collect();
    volumes.dedup();
    volumes
}

// No index and no set found yet: the volume read for the set's
// descriptions is lost whole. Closed over a loss, it was never read
// through, so another volume is read in its place.
#[test]
fn a_volume_lost_whole_is_not_read_through_and_another_is_read_for_the_set() {
    let data = payload(24, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 8, 3);
    let mut job = Job::new(Par2::new(OWN), OWN);
    for file in &files[1..] {
        named_volume(&mut job, file);
    }
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    let first = wanted(&mut job);
    assert_eq!(first.len(), 1, "one volume is read for the descriptions");
    let mut out = Vec::new();
    let length = job.store.volumes[&first[0]].len() as u64;
    job.object
        .volume_lost(first[0], ByteRange::new(0, length), &mut out);
    job.object.volume_closed(first[0], &mut out);
    let next = wanted(&mut job);
    assert_eq!(next.len(), 1, "another volume is read in its place");
    assert_ne!(next, first);
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Waiting));
}

// The first set's blocks in hand do not cover the second set's damage.
#[test]
fn two_sets_each_ask_for_their_own_shortfall() {
    let one = payload(18, 5000);
    let two = payload(19, 5000);
    let first = par2_set("first", &[("one.bin", &one)], BLOCK, 2, 1);
    let second = par2_set("second", &[("two.bin", &two)], BLOCK, 2, 1);
    let mut job = job(&[first[0].clone(), first[1].clone(), second[0].clone()]);
    let later = named_volume(&mut job, &second[1]);
    let (left, left_bad) = damaged_member(&mut job, "one.bin", &one, 600);
    let (right, right_bad) = damaged_member(&mut job, "two.bin", &two, 3000);
    bind(&mut job);
    let wrong = job.store.members[&left].clone();
    feed(&mut job, left, &wrong, Some(left_bad));
    let wrong = job.store.members[&right].clone();
    feed(&mut job, right, &wrong, Some(right_bad));
    assert_eq!(wanted(&mut job), vec![later]);
}

// One damaged slice of a member both sets describe is one slice short, the
// first set's, and the first set's block covers it.
#[test]
fn a_shared_members_damage_counts_once() {
    let shared = payload(20, 5000);
    let first = par2_set("first", &[("shared.bin", &shared)], BLOCK, 1, 1);
    let second = par2_set("second", &[("shared.bin", &shared)], BLOCK, 2, 1);
    let mut job = job(&[first[0].clone(), first[1].clone(), second[0].clone()]);
    named_volume(&mut job, &second[1]);
    let (member, bad) = damaged_member(&mut job, "shared.bin", &shared, 1300);
    bind(&mut job);
    assert!(
        job.object
            .sets
            .values()
            .all(|state| state.bound(member).is_some()),
        "described alike, the member is bound in both sets"
    );
    let wrong = job.store.members[&member].clone();
    feed(&mut job, member, &wrong, Some(bad));
    assert!(wanted(&mut job).is_empty());
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 1 }
    );
    assert!(job.store.members[&member] == shared);
}

// The member is the first set's file to the byte, but the second set
// describes other bytes under its name: it answers in both, and is the
// first set's alone.
#[test]
fn a_name_two_sets_describe_is_the_first_sets() {
    let quill = payload(21, 5000);
    let other = payload(22, 5000);
    let mut files = par2_set("first", &[("quill.bin", &quill)], BLOCK, 2, 1);
    files.extend(par2_set("second", &[("quill.bin", &other)], BLOCK, 2, 1));
    let mut job = job(&files);
    let member = job.member("quill.bin", &quill);
    bind(&mut job);
    let bound: Vec<bool> = job
        .object
        .ordered()
        .iter()
        .map(|key| job.object.sets[key].bound(member).is_some())
        .collect();
    assert_eq!(bound, [true, false]);
    feed(&mut job, member, &quill, None);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    assert_eq!(job.store.writes, 0);
}

// An index whose files no member answers to yet: nothing to repair, and no
// blocks to ask for.
#[test]
fn a_set_covering_nothing_asks_for_nothing() {
    let data = payload(23, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1);
    let mut job = job(&files[..1]);
    named_volume(&mut job, &files[1]);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    assert!(wanted(&mut job).is_empty());
    assert_eq!(job.store.volume_reads, 0);
}

// A described file no member carries is named once, by name and length,
// until the namespace announces it; bound then with every slice missing,
// the repair writes it whole.
#[test]
fn a_described_file_no_member_carries_is_named_and_rebuilt_whole() {
    let carried = payload(31, 5000);
    let absent = payload(32, 3 * BLOCK as usize - 12);
    let files = par2_set(
        "set",
        &[("carried.bin", &carried), ("absent.bin", &absent)],
        BLOCK,
        4,
        1,
    );
    let mut job = job(&files);
    let member = job.member("carried.bin", &carried);
    bind(&mut job);
    feed(&mut job, member, &carried, None);
    let mut named = Vec::new();
    job.object.absent(&mut named);
    assert_eq!(named, vec![("absent.bin".to_string(), absent.len() as u64)]);

    // Announced and closed with nothing written, as the namespace does.
    let rebuilt = job
        .namespace
        .announce("absent.bin", Some(absent.len() as u64));
    job.store.members.insert(rebuilt, vec![0; absent.len()]);
    bind(&mut job);
    assert!(job.object.covers(rebuilt));
    named.clear();
    job.object.absent(&mut named);
    assert!(named.is_empty(), "{named:?}");

    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 3 }
    );
    assert!(job.store.members[&rebuilt] == absent);
    assert!(job.store.members[&member] == carried);
}

// Naming what no member carries asks once per such file whether it was
// listed, whatever the list already holds: of forty described files, one
// carried and one listed by the caller, the thirty-nine others are each
// asked once and the thirty-eight not listed are named, in set order.
#[test]
fn naming_absent_files_asks_once_per_file() {
    let payloads: Vec<(String, Vec<u8>)> = (0..40u8)
        .map(|at| {
            (
                format!("f{at:02}.bin"),
                payload(40 + u64::from(at), 600 + usize::from(at)),
            )
        })
        .collect();
    let described: Vec<(&str, &[u8])> = payloads
        .iter()
        .map(|(name, bytes)| (name.as_str(), bytes.as_slice()))
        .collect();
    let files = par2_set("set", &described, BLOCK, 4, 1);
    let mut job = job(&files);
    let member = job.member("f00.bin", &payloads[0].1);
    bind(&mut job);
    feed(&mut job, member, &payloads[0].1, None);
    let seeded = ("f01.bin".to_string(), payloads[1].1.len() as u64);
    let mut named = vec![seeded.clone()];
    super::ABSENT_PROBES.with(|probes| probes.set(0));
    job.object.absent(&mut named);
    assert_eq!(super::ABSENT_PROBES.with(std::cell::Cell::get), 39);
    let mut expected = vec![seeded];
    // In the set's own order.
    let key = job.object.ordered()[0];
    let index = job.object.sets[&key].usable().unwrap();
    expected.extend(
        index
            .recovery_file_ids
            .iter()
            .filter_map(|file| index.file_description(file))
            .map(|described| (described.filename.clone(), described.length))
            .filter(|(name, _)| name != "f00.bin" && name != "f01.bin"),
    );
    assert_eq!(named.len(), 39);
    assert_eq!(named, expected);
}

// Whether a set covers a member the namespace lists asks only the members
// it covers, up to the first one listed: of forty bound, one asks one; with
// the first gone from the namespace, two; with all gone, forty, and none
// answers.
#[test]
fn covering_a_listed_member_asks_the_covered_members_only() {
    let payloads: Vec<(String, Vec<u8>)> = (0..40u8)
        .map(|at| {
            let bytes = payload(90 + u64::from(at), 600 + usize::from(at));
            (format!("f{at:02}.bin"), bytes)
        })
        .collect();
    let described: Vec<(&str, &[u8])> = payloads
        .iter()
        .map(|(name, bytes)| (name.as_str(), bytes.as_slice()))
        .collect();
    let files = par2_set("set", &described, BLOCK, 4, 1);
    let mut job = job(&files);
    let members: Vec<MemberId> = payloads
        .iter()
        .map(|(name, bytes)| job.member(name, bytes))
        .collect();
    bind(&mut job);
    let probed = |job: &Job<Par2>| {
        super::COVER_PROBES.with(|probes| probes.set(0));
        let covers = job.object.covers_any_of(&job.namespace);
        (covers, super::COVER_PROBES.with(std::cell::Cell::get))
    };
    assert!(members.iter().all(|member| job.object.covers(*member)));
    assert_eq!(probed(&job), (true, 1));
    job.namespace.remove(members[0]);
    assert_eq!(probed(&job), (true, 2));
    for member in &members[1..] {
        job.namespace.remove(*member);
    }
    assert_eq!(probed(&job), (false, 40));
}

// A posted file under a name no description answers to, its first article
// lost: its front names nothing, so its slices do. It is not announced
// again beside itself; the repair knows it by a slice it reads back and
// mends it in place, and the bind after names it what the set describes.
#[test]
fn a_member_whose_front_was_lost_is_known_by_its_slices_and_mended_in_place() {
    let file = payload(33, 6 * BLOCK as usize - 40);
    let files = par2_set("set", &[("described.bin", &file)], BLOCK, 4, 1);
    let mut job = job(&files);
    let posted = job.member("5f0c9e2ab1d74c6e", &file);
    let lost = vec![0; ARTICLE as usize];
    job.arrive(posted, 0, &lost, Provenance::Damaged);
    job.store.members.get_mut(&posted).expect("posted")[..lost.len()].copy_from_slice(&lost);
    assert!(bind(&mut job).is_empty());
    assert!(!job.object.covers(posted));
    let mut named = Vec::new();
    job.object.absent(&mut named);
    assert!(named.is_empty(), "{named:?}");

    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 2 }
    );
    assert!(job.store.members[&posted] == file);
    assert!(job.object.covers(posted));

    // The namespace delivers the mended front as repaired bytes.
    job.arrive(posted, 0, &file[..lost.len()], Provenance::Repaired);
    assert_eq!(bind(&mut job), vec![posted]);
    assert!(job.object.covers(posted));
    assert_eq!(
        job.namespace.get(posted).expect("posted").name,
        "described.bin"
    );
}

// A posted file under a name no description answers to, every byte of it
// lost: no front and no slice can say what it is, and the post's encoded
// size only bounds its length, so it is what is left, the one free file it
// could be. The repair mends it in place and the bind after recognises it,
// name and length.
#[test]
fn a_member_with_no_intact_byte_binds_by_elimination_and_is_mended_in_place() {
    let file = payload(34, 3 * BLOCK as usize - 24);
    let files = par2_set("set", &[("described.bin", &file)], BLOCK, 4, 1);
    let mut job = job(&files);
    let lost = vec![0; file.len() + 100];
    let posted = job.member("5f0c9e2ab1d74c6e", &lost);
    job.arrive(posted, 0, &lost, Provenance::Damaged);
    assert!(bind(&mut job).is_empty());
    let mut named = Vec::new();
    job.object.absent(&mut named);
    assert!(named.is_empty(), "{named:?}");

    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 3 }
    );
    assert!(job.store.members[&posted][..file.len()] == file);
    assert!(job.object.covers(posted));

    job.arrive(posted, 0, &file, Provenance::Repaired);
    assert_eq!(bind(&mut job), vec![posted]);
    let record = job.namespace.get(posted).expect("posted");
    assert_eq!(record.name, "described.bin");
    assert_eq!(record.length, Some(file.len() as u64));
    assert!(record.is_complete());
}

// An all-lost member that could be either of two free files is neither
// while the other file's member is still to come: elimination binds it only
// once that member has named itself, and then to the one file left, which
// the repair mends in place.
#[test]
fn elimination_waits_for_the_members_still_to_come() {
    let first = payload(35, 3 * BLOCK as usize - 24);
    let second = payload(36, 4 * BLOCK as usize - 8);
    let files = par2_set(
        "set",
        &[
            ("first.bin", first.as_slice()),
            ("second.bin", second.as_slice()),
        ],
        BLOCK,
        4,
        1,
    );
    let mut job = job(&files);
    let lost = vec![0; second.len() + 100];
    let posted = job.member("5f0c9e2ab1d74c6e", &lost);
    job.arrive(posted, 0, &lost, Provenance::Damaged);
    let coming = job
        .namespace
        .announce("a91d07e4c3b25f86", Some(second.len() as u64));
    assert!(bind(&mut job).is_empty());

    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    assert!(!job.object.covers(posted));
    assert!(job.store.members[&posted] == lost);

    job.arrive(coming, 0, &second, Provenance::Fresh);
    job.store.members.insert(coming, second.clone());
    assert_eq!(bind(&mut job), vec![coming]);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 3 }
    );
    assert!(job.object.covers(posted));
    assert!(job.store.members[&posted][..first.len()] == first);
    assert!(job.store.members[&coming] == second);
}

// A recovery packet whose payload fails its hash is dropped at the scan, so
// it is never counted as a block in hand.
#[test]
fn a_recovery_packet_failing_its_hash_is_dropped_at_the_scan() {
    let data = payload(33, 5000);
    let mut files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 1);
    let volume = &mut files[1].1;
    let at = volume
        .array_windows::<16>()
        .position(|window| window == b"PAR 2.0\0RecvSlic")
        .expect("a recovery packet");
    // Past the type and the exponent, inside the payload.
    volume[at + 16 + 4 + 10] ^= 0x01;
    let mut job = job(&files);
    job.member("payload.bin", &data);
    bind(&mut job);
    assert_eq!(reachable(&job.object), 3);
}

// A set describing more than a job may hold is refused: it binds nothing
// and names nothing to rebuild.
#[test]
fn a_set_past_the_output_limit_is_refused() {
    let data = payload(34, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1);
    for (limit, admitted) in [(data.len() as u64 - 1, false), (data.len() as u64, true)] {
        let mut object = Par2::new(OWN);
        object.output_limit = limit;
        let mut job = Job::new(object, OWN);
        for (name, bytes) in &files {
            job.volume(name, bytes, ARTICLE as usize, false);
        }
        let member = job.member("payload.bin", &data);
        bind(&mut job);
        assert_eq!(job.object.covers(member), admitted);
        let mut named = Vec::new();
        job.object.absent(&mut named);
        assert!(named.is_empty());
    }
}

// A set refused at the output limit names itself as unreadable; the same set
// within the limit binds its file and names nothing.
#[test]
fn a_set_past_the_output_limit_reports_an_unreadable_index() {
    use weaver_graph::recovery::{Recovery, UnboundReason};
    let data = payload(34, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1);
    for (limit, reason) in [
        (data.len() as u64 - 1, Some(UnboundReason::Unreadable)),
        (data.len() as u64, None),
    ] {
        let mut object = Par2::new(OWN);
        object.output_limit = limit;
        let mut job = Job::new(object, OWN);
        for (name, bytes) in &files {
            job.volume(name, bytes, ARTICLE as usize, false);
        }
        job.member("payload.bin", &data);
        bind(&mut job);
        let mut unbound = Vec::new();
        job.object.unbound(&mut unbound);
        let reasons: Vec<_> = unbound.iter().map(|set| set.reason).collect();
        assert_eq!(reasons, reason.into_iter().collect::<Vec<_>>());
        assert!(unbound.iter().all(|set| set.id.is_some()));
    }
}

// The namespace face with the largest single read it was asked for.
struct Widest<'a> {
    store: &'a mut crate::testing::Store,
    widest: u64,
}

impl weaver_graph::recovery::MemberAccess for Widest<'_> {
    fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.widest = self.widest.max(range.len());
        self.store.read(member, range, into)
    }

    fn write_repaired(&mut self, member: MemberId, offset: u64, bytes: &[u8]) {
        self.store.write_repaired(member, offset, bytes);
    }

    fn length(&self, member: MemberId) -> Option<u64> {
        self.store.length(member)
    }

    fn read_volume(
        &mut self,
        volume: weaver_graph::VolumeIndex,
        range: ByteRange,
        into: &mut Vec<u8>,
    ) -> bool {
        self.store.read_volume(volume, range, into)
    }
}

// A member several times the repair memory limit is repaired reading one
// slice at a time.
#[test]
fn a_repair_larger_than_the_memory_limit_reads_one_slice_at_a_time() {
    const SLICE: u64 = 4096;
    const LIMIT: usize = 64 * 1024;
    let data = payload(35, 64 * SLICE as usize);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], SLICE, 2, 1));
    job.object.memory_limit = LIMIT;
    let (member, bad) = damaged_member(&mut job, "payload.bin", &data, 100_000);
    bind(&mut job);
    let wrong = job.store.members[&member].clone();
    feed(&mut job, member, &wrong, Some(bad));
    let mut access = Widest {
        store: &mut job.store,
        widest: 0,
    };
    let outcome = job
        .object
        .repair(&mut access, weaver_graph::Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { slices } if slices >= 1),
        "{outcome:?}"
    );
    assert!(access.widest <= SLICE, "{}", access.widest);
    assert!(job.store.members[&member] == data);
}

// The memory a repair is granted is its one limit, above the object's own
// allowance as well as below it; the allowance is what it holds to only
// when it is granted none.
#[test]
fn a_repair_holds_to_the_memory_it_was_granted_not_the_objects_own() {
    let mut object = Par2::new(OWN);
    object.memory_limit = 64 * 1024;
    let granted = |memory_bytes| weaver_graph::Budget {
        memory_bytes,
        threads: 1,
        ..Default::default()
    };
    assert_eq!(object.workspace(granted(Some(1 << 30))), 1 << 30);
    assert_eq!(object.workspace(granted(Some(4096))), 4096);
    assert_eq!(object.workspace(granted(None)), 64 * 1024);
}

// A recovery volume whose first article arrived, the rest still to come.
fn head(job: &mut Job<Par2>, file: &(String, Vec<u8>)) -> weaver_graph::VolumeIndex {
    let volume = job.name(&file.0, &file.1);
    let end = (ARTICLE as usize).min(file.1.len());
    job.object.deliver(
        weaver_graph::Delivery {
            volume,
            offset: 0,
            bytes: &weaver_graph::Evidenced::from(file.1[..end].to_vec()),
            provenance: Provenance::Fresh,
        },
        &mut |_, _| false,
        &mut Vec::new(),
    );
    volume
}

fn seeks(object: &Par2) -> Vec<weaver_graph::Seek> {
    let mut out = Vec::new();
    Recovery::wants(object, &mut out);
    out
}

// The head of a recovery volume arrives before any damage: what it showed
// says the volume carries blocks, and the rest of it is deferred.
#[test]
fn a_recovery_volume_whose_head_arrived_before_damage_is_deferred() {
    let data = payload(40, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 2);
    let mut job = job(&files[..1]);
    let volume = head(&mut job, &files[1]);
    job.member("payload.bin", &data);
    bind(&mut job);
    assert_eq!(
        seeks(&job.object),
        vec![weaver_graph::Seek::deferred(
            volume,
            ByteRange::new(ARTICLE, u64::MAX)
        )]
    );
}

const DAMAGED: [usize; 4] = [100, 1100, 2100, 3100];

// Damage appears: four slices bad, three blocks in hand from the heads. The
// one block short is wanted from the volume named for the fewest blocks,
// whole, and the others stay deferred.
#[test]
fn damage_raises_the_smallest_volumes_its_shortfall_needs_and_defers_the_rest() {
    let data = payload(41, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 8, 3);
    let mut volumes: Vec<_> = files[1..].to_vec();
    let blocks = |name: &str| crate::recovery_volume::named_blocks(name, ".par2").unwrap_or(0);
    volumes.sort_by_key(|(name, _)| std::cmp::Reverse(blocks(name)));
    let mut job = job(&files[..1]);
    let sampled: Vec<_> = volumes.iter().map(|file| head(&mut job, file)).collect();
    let mut wrong = data.clone();
    for at in DAMAGED {
        wrong[at] ^= 0x33;
    }
    let bad = ByteRange::new(0, 3500);
    let member = job.member("payload.bin", &wrong);
    job.arrive(member, 0, &wrong[..3500], Provenance::Damaged);
    bind(&mut job);
    feed(&mut job, member, &wrong, Some(bad));
    let wanted = seeks(&job.object);
    let names: Vec<_> = volumes.iter().map(|(name, _)| name.as_str()).collect();
    let now: Vec<_> = wanted
        .iter()
        .filter(|seek| seek.when == weaver_graph::When::Now)
        .map(|seek| seek.volume)
        .collect();
    let later: Vec<_> = wanted
        .iter()
        .filter(|seek| seek.when == weaver_graph::When::Deferred)
        .map(|seek| seek.volume)
        .collect();
    let smallest = *sampled.last().unwrap();
    assert_eq!(now, vec![smallest], "{names:?} {later:?}");
    assert!(later.iter().all(|volume| *volume != smallest));
    assert_eq!(later.len(), sampled.len() - 1);
    assert!(
        wanted
            .iter()
            .filter(|seek| seek.when == weaver_graph::When::Now)
            .all(|seek| seek.purpose == weaver_graph::Purpose::Recovery
                && seek.range == ByteRange::new(ARTICLE, u64::MAX))
    );
}

// One recovery packet past the hold cap, every piece but its first article
// arriving first: the hold fills to just under the cap, and the first
// article, which would take it over, lands at the front, so it is walked
// and the held bytes drain into the packet.
#[test]
fn the_article_that_closes_the_gap_is_walked_with_the_hold_full() {
    use par2_rs::FileHashState;
    use par2_rs::packet::{HEADER_SIZE, MAGIC};

    use super::walker::{Found, Walker};

    let data = payload(9, 8 * 1024 * 1024);
    let length = (HEADER_SIZE + 4 + data.len()) as u64;
    let mut packet = Vec::with_capacity(length as usize);
    packet.extend_from_slice(MAGIC);
    packet.extend_from_slice(&length.to_le_bytes());
    packet.extend_from_slice(&[0; 16]);
    packet.extend_from_slice(&[7; 16]);
    packet.extend_from_slice(b"PAR 2.0\0RecvSlic");
    packet.extend_from_slice(&3u32.to_le_bytes());
    packet.extend_from_slice(&data);
    let mut hasher = FileHashState::new();
    hasher.update(&packet[32..]);
    let hash = hasher.finalize();
    packet[16..32].copy_from_slice(&hash);

    let first = 4096;
    let mut walker = Walker::default();
    let mut found = Vec::new();
    for (index, piece) in packet[first..].chunks(64 * 1024).enumerate() {
        walker.deliver((first + index * 64 * 1024) as u64, piece, &mut found);
    }
    assert!(found.is_empty(), "nothing walks before the front arrives");
    walker.deliver(0, &packet[..first], &mut found);
    assert!(
        matches!(
            found.as_slice(),
            [Found::Recovery { exponent: 3, range, .. }] if *range == ByteRange::new(0, length)
        ),
        "{found:?}"
    );
    assert_eq!(walker.front(), length);
}

// Every packet of a PAR2 file, by where it lies and whether it carries a
// recovery block.
fn packets_of(bytes: &[u8]) -> Vec<(ByteRange, bool)> {
    let mut out = Vec::new();
    let mut at = 0usize;
    while at + 64 <= bytes.len() {
        let length = u64::from_le_bytes(*bytes[at + 8..at + 16].as_array().expect("8 bytes"));
        let recovery = &bytes[at + 48..at + 64] == b"PAR 2.0\0RecvSlic";
        out.push((ByteRange::at(at as u64, length), recovery));
        at += length as usize;
    }
    out
}

// The articles of a volume, delivered in order, those inside `damaged`
// with every byte wrong.
fn deliver_articles(
    object: &mut Par2,
    volume: weaver_graph::VolumeIndex,
    bytes: &[u8],
    damaged: Option<ByteRange>,
) {
    for (index, piece) in bytes.chunks(ARTICLE as usize).enumerate() {
        let offset = index as u64 * ARTICLE;
        let mut piece = piece.to_vec();
        let range = ByteRange::at(offset, piece.len() as u64);
        let provenance = match damaged.and_then(|damaged| damaged.intersect(range)) {
            Some(_) => {
                piece.iter_mut().for_each(|byte| *byte ^= 0x5A);
                Provenance::Damaged
            }
            None => Provenance::Fresh,
        };
        object.deliver(
            weaver_graph::Delivery {
                volume,
                offset,
                bytes: &weaver_graph::Evidenced::from(piece.to_vec()),
                provenance,
            },
            &mut |_, _| false,
            &mut Vec::new(),
        );
    }
}

// The articles covering the first recovery packet whose articles end before
// the volume does, so the walk goes on past them.
fn passed_articles(bytes: &[u8]) -> ByteRange {
    packets_of(bytes)
        .into_iter()
        .filter(|(_, recovery)| *recovery)
        .map(|(packet, _)| {
            ByteRange::new(
                packet.start / ARTICLE * ARTICLE,
                packet.end.div_ceil(ARTICLE) * ARTICLE,
            )
        })
        .find(|articles| articles.end < bytes.len() as u64)
        .expect("a recovery packet clear of the last article")
}

// Recovery packets the walk can find once `range` came again: every one
// that does not straddle its edges, whose bytes before or after it do not
// come again.
fn findable(bytes: &[u8], range: ByteRange) -> u64 {
    packets_of(bytes)
        .into_iter()
        .filter(|(packet, recovery)| {
            *recovery && (range.covers(*packet) || packet.intersect(range).is_none())
        })
        .count() as u64
}

fn redeliver(object: &mut Par2, volume: weaver_graph::VolumeIndex, bytes: &[u8], range: ByteRange) {
    object.deliver(
        weaver_graph::Delivery {
            volume,
            offset: range.start,
            bytes: &weaver_graph::Evidenced::from(
                bytes[range.start as usize..range.end as usize].to_vec(),
            ),
            provenance: Provenance::Fresh,
        },
        &mut |_, _| false,
        &mut Vec::new(),
    );
}

// A recovery volume's articles arrive damaged and the walk goes on past
// them; their bytes come again correct, and every packet wholly inside them
// is found from what came, each counted once.
#[test]
fn articles_the_walk_read_damaged_are_walked_again_when_they_come_again() {
    let data = payload(50, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 1);
    assert_eq!(files.len(), 2);
    let mut job = job(&files[..1]);
    job.member("payload.bin", &data);
    let (name, bytes) = &files[1];
    let volume = job.name(name, bytes);
    let range = passed_articles(bytes);
    deliver_articles(&mut job.object, volume, bytes, Some(range));
    bind(&mut job);
    let in_hand = |object: &Par2| {
        object
            .sets
            .values()
            .map(|state| state.recovery.len() as u64)
            .sum::<u64>()
    };
    let missed = in_hand(&job.object);
    job.object.unposted(volume, range);
    redeliver(&mut job.object, volume, bytes, range);
    let named = job.object.volumes[volume.0 as usize].named_blocks;
    let walked = job.object.volumes[volume.0 as usize].walked_blocks;
    job.object.volume_closed(volume, &mut Vec::new());
    bind(&mut job);
    let expected = findable(bytes, range);
    assert_eq!(reachable(&job.object), expected);
    assert!(expected > missed, "the damaged articles held a packet");
    assert_eq!(walked, expected, "every block found is counted once");
    assert_eq!(named, Some(4));
}

// The same, the bytes coming again before and after a checkpoint taken
// between: the checkpoint resumes at the start of the range, steps over
// what the walk read past it, and the replay of every byte finds each
// packet once.
#[test]
fn a_walk_checkpointed_after_its_range_is_unposted_resumes_at_the_range() {
    let data = payload(51, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 1);
    let mut job = job(&files[..1]);
    job.member("payload.bin", &data);
    let (name, bytes) = &files[1];
    let volume = job.name(name, bytes);
    let range = passed_articles(bytes);
    deliver_articles(&mut job.object, volume, bytes, Some(range));
    job.object.unposted(volume, range);
    let walk = &job.object.volumes[volume.0 as usize].walker;
    assert_eq!(walk.front(), range.start, "the checkpoint's front");
    assert!(
        walk.lost()
            .contains(&ByteRange::new(range.end, bytes.len() as u64)),
        "{:?}",
        walk.lost()
    );
    let mut restored = super::facts::par2(&job.object.facts()).expect("restores");
    deliver_articles(&mut restored, volume, bytes, None);
    let walked = restored.volumes[volume.0 as usize].walked_blocks;
    restored.volume_closed(volume, &mut Vec::new());
    job.object = restored;
    bind(&mut job);
    assert_eq!(reachable(&job.object), findable(bytes, range));
    assert_eq!(walked, findable(bytes, range));
}

// A restored object calls each set what it did: by the volume that carries
// it, whose name its facts keep.
#[test]
fn a_restored_object_names_its_sets_as_it_did() {
    let data = payload(52, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 4, 1);
    let job = job(&files[..1]);
    let key = *job.object.sets.keys().next().expect("the index's set");
    let named = job.object.set_name(&key);
    assert_eq!(named.as_deref(), Some(files[0].0.as_str()));
    let restored = super::facts::par2(&job.object.facts()).expect("restores");
    assert_eq!(restored.set_name(&key), named);
}

// A recovery packet built by hand: header, exponent and payload, its hash
// over everything past the hash.
fn recovery_packet(exponent: u32, payload: &[u8]) -> Vec<u8> {
    use par2_rs::FileHashState;
    use par2_rs::packet::{HEADER_SIZE, MAGIC};

    let length = (HEADER_SIZE + 4 + payload.len()) as u64;
    let mut packet = Vec::with_capacity(length as usize);
    packet.extend_from_slice(MAGIC);
    packet.extend_from_slice(&length.to_le_bytes());
    packet.extend_from_slice(&[0; 16]);
    packet.extend_from_slice(&[7; 16]);
    packet.extend_from_slice(b"PAR 2.0\0RecvSlic");
    packet.extend_from_slice(&exponent.to_le_bytes());
    packet.extend_from_slice(payload);
    let mut hasher = FileHashState::new();
    hasher.update(&packet[32..]);
    let hash = hasher.finalize();
    packet[16..32].copy_from_slice(&hash);
    packet
}

fn recovered(found: &[super::walker::Found]) -> Vec<(u32, ByteRange)> {
    found
        .iter()
        .filter_map(|found| match found {
            super::walker::Found::Recovery {
                exponent, range, ..
            } => Some((*exponent, *range)),
            _ => None,
        })
        .collect()
}

// A recovery packet streamed when the range it is read from is unposted is
// dropped, its hash having read the bytes that were there, and found again
// from the bytes that come. One streamed past a range behind the front is
// not touched: the walk past the range goes on.
#[test]
fn a_streamed_packet_in_an_unposted_range_is_dropped_and_found_again() {
    use super::walker::Walker;

    let first = recovery_packet(1, &payload(52, 4000));
    let second = recovery_packet(2, &payload(53, 4000));
    let mut volume = first.clone();
    volume.extend_from_slice(&second);
    let one = ByteRange::at(0, first.len() as u64);
    let two = ByteRange::at(one.end, second.len() as u64);

    // Inside the range: the front stands in it, and starts again from it.
    let mut walker = Walker::default();
    let mut found = Vec::new();
    let mut wrong = volume[..2000].to_vec();
    wrong[1000] ^= 0x01;
    walker.deliver(0, &wrong, &mut found);
    assert!(walker.reading_recovery());
    walker.unposted(ByteRange::new(0, 2000), &mut found);
    assert_eq!(walker.front(), 0);
    walker.deliver(0, &volume[..2000], &mut found);
    walker.deliver(2000, &volume[2000..], &mut found);
    assert_eq!(recovered(&found), vec![(1, one), (2, two)]);

    // Behind the front: the first packet is walked again on its own while
    // the second streams on.
    let mut walker = Walker::default();
    let mut found = Vec::new();
    let mut wrong = volume[..one.end as usize].to_vec();
    wrong[1000] ^= 0x01;
    walker.deliver(0, &wrong, &mut found);
    walker.deliver(
        one.end,
        &volume[one.end as usize..two.start as usize + 2000],
        &mut found,
    );
    assert!(recovered(&found).is_empty(), "the first failed its hash");
    walker.unposted(one, &mut found);
    assert_eq!(walker.front(), 0, "a checkpoint resumes at the range");
    assert!(walker.lost().is_empty(), "the second starts where it ends");
    walker.deliver(0, &volume[..one.end as usize], &mut found);
    assert_eq!(recovered(&found), vec![(1, one)]);
    assert_eq!(walker.front(), two.start, "the second still streams");
    walker.deliver(
        two.start + 2000,
        &volume[two.start as usize + 2000..],
        &mut found,
    );
    assert_eq!(recovered(&found), vec![(1, one), (2, two)]);
    assert_eq!(walker.front(), two.end);
}

// A packet whose bytes fail its hash, or whose header claims past the
// volume's end, was none. The walk reads what it took for the packet again
// from the volume, from the first magic past its own, so a valid copy that
// lies within those bytes is found, whether the volume's length was known
// before the bytes came or only at its close.
#[test]
fn a_packet_that_was_none_is_read_again_from_the_next_magic() {
    use super::walker::{Found, Walker};

    let valid = recovery_packet(1, &payload(54, 4000));
    // Its length field claims eight bytes more: into the valid copy.
    let mut longer = valid.clone();
    longer[8] ^= 0x08;
    // Cut to its magic: the header read with it is the valid copy's front.
    let magic = valid[..8].to_vec();
    for bad in [longer, magic] {
        for sized_first in [true, false] {
            let mut volume = bad.clone();
            volume.extend_from_slice(&valid);
            let length = volume.len() as u64;
            let copy = ByteRange::at(bad.len() as u64, valid.len() as u64);
            let context = format!("bad of {} bytes, sized_first={sized_first}", bad.len());
            let mut walker = Walker::default();
            let mut found = Vec::new();
            if sized_first {
                walker.sized(length, &mut found);
            }
            walker.deliver(0, &volume, &mut found);
            if !sized_first {
                walker.sized(length, &mut found);
            }
            let again: Vec<ByteRange> = found
                .iter()
                .filter_map(|found| match found {
                    Found::Again(range) => Some(*range),
                    _ => None,
                })
                .collect();
            for range in again {
                assert_eq!(range.start, copy.start, "{context}: at the copy's magic");
                assert_eq!(
                    walker.front(),
                    copy.start,
                    "{context}: the walk starts there"
                );
                walker.deliver(
                    range.start,
                    &volume[range.start as usize..range.end as usize],
                    &mut found,
                );
            }
            assert_eq!(recovered(&found), vec![(1, copy)], "{context}");
            assert_eq!(walker.front(), length, "{context}");
        }
    }
}

// A packet that was none, in whose bytes no magic begins, is read again
// only where a magic could still begin: its last bytes, short of a whole
// magic. Its payload is not read twice, however long it is.
#[test]
fn a_packet_that_was_none_reads_again_only_where_a_packet_can_begin() {
    use super::walker::{Found, Walker};
    use par2_rs::packet::MAGIC;

    let valid = recovery_packet(1, &payload(55, 64 * 1024));
    let mut bad = valid.clone();
    let last = bad.len() - 1;
    bad[last] ^= 0x01;
    let mut volume = bad.clone();
    volume.extend_from_slice(&valid);
    let copy = ByteRange::at(bad.len() as u64, valid.len() as u64);
    let mut walker = Walker::default();
    let mut found = Vec::new();
    walker.deliver(0, &volume, &mut found);
    let again: Vec<ByteRange> = found
        .iter()
        .filter_map(|found| match found {
            Found::Again(range) => Some(*range),
            _ => None,
        })
        .collect();
    assert_eq!(
        again,
        vec![ByteRange::new(
            copy.start + 1 - MAGIC.len() as u64,
            copy.start
        )]
    );
    for range in again {
        walker.deliver(
            range.start,
            &volume[range.start as usize..range.end as usize],
            &mut found,
        );
    }
    assert_eq!(recovered(&found), vec![(1, copy)]);
    assert_eq!(walker.front(), volume.len() as u64);
}

// A volume of `fakes` recovery headers one after another, each claiming to
// end where the valid packet after them ends, each hash wrong: each is read
// as a packet that was none, and the walk starts again at the next. The
// range of the valid packet.
fn nested_fakes(fakes: usize) -> (Vec<u8>, ByteRange) {
    let valid = recovery_packet(1, &payload(56, 4000));
    let stride = recovery_packet(2, &[]).len();
    let end = (fakes * stride + valid.len()) as u64;
    let mut volume = Vec::with_capacity(end as usize);
    for at in 0..fakes {
        let mut fake = recovery_packet(2, &[]);
        let length = end - (at * stride) as u64;
        fake[8..16].copy_from_slice(&length.to_le_bytes());
        volume.extend_from_slice(&fake);
    }
    let copy = ByteRange::at(volume.len() as u64, valid.len() as u64);
    volume.extend_from_slice(&valid);
    (volume, copy)
}

// The volume delivered whole, then each range the object asks for again
// said again as the tree says it, until it asks for none: how many it
// asked for.
fn walk_asked_again(object: &mut Par2, volume: &[u8]) -> usize {
    use weaver_graph::{Delivery, Emit, Evidenced};

    let deliver = |object: &mut Par2, offset: u64, bytes: &[u8], out: &mut Vec<Emit>| {
        object.deliver(
            Delivery {
                volume: VolumeIndex(0),
                offset,
                bytes: &Evidenced::from(bytes.to_vec()),
                provenance: Provenance::Fresh,
            },
            &mut |_, _| false,
            out,
        );
    };
    let mut out = Vec::new();
    deliver(object, 0, volume, &mut out);
    let mut asked = 0;
    while let Some(at) = out
        .iter()
        .position(|emit| matches!(emit, Emit::Again { .. }))
    {
        let Emit::Again {
            volume: index,
            range,
        } = out.remove(at)
        else {
            unreachable!();
        };
        asked += 1;
        object.unposted(index, range);
        deliver(
            object,
            range.start,
            &volume[range.start as usize..range.end as usize],
            &mut out,
        );
    }
    asked
}

// Each packet that was none is examined, and charged as one: a volume of
// nested fakes costs a packet for each, and the valid packet they all claim
// to hold is still found.
#[test]
fn a_packet_that_was_none_is_charged_as_examined() {
    const FAKES: usize = 16;
    let (volume, copy) = nested_fakes(FAKES);
    let mut object = Par2::new(OWN);
    let asked = walk_asked_again(&mut object, &volume);
    assert_eq!(asked, FAKES);
    assert!(!object.refused);
    assert_eq!(object.meter.examined(), FAKES as u64 + 1);
    assert_eq!(object.volumes[0].walked_blocks, 1);
    let found: Vec<ByteRange> = object
        .sets
        .values()
        .flat_map(|set| set.recovery.values().map(|at| at.range))
        .collect();
    assert_eq!(found, vec![copy]);
}

// Nested fakes past the examined limit refuse the object, as too many
// packets do, and it asks for nothing more once refused.
#[test]
fn nested_packets_that_were_none_refuse_past_the_examined_limit() {
    const LEFT: u64 = 10;
    let (volume, _) = nested_fakes(64);
    let mut object = Par2::new(OWN);
    let most = super::walker::MAX_EXAMINED;
    object.meter = super::walker::Meter::spent(most - LEFT);
    let asked = walk_asked_again(&mut object, &volume);
    assert!(object.refused);
    assert_eq!(
        asked as u64, LEFT,
        "each fake within the limit was read again"
    );
    assert_eq!(object.meter.examined(), most + 1);
    assert_eq!(object.volumes[0].walked_blocks, 0);
}

// An object refused at the packet limit before it found a set says so, with
// no set id to name.
#[test]
fn an_object_refused_before_any_set_reports_too_many_packets() {
    use weaver_graph::recovery::{Recovery, Unbound, UnboundReason};
    let (volume, _) = nested_fakes(64);
    let mut object = Par2::new(OWN);
    object.meter = super::walker::Meter::spent(super::walker::MAX_EXAMINED - 10);
    walk_asked_again(&mut object, &volume);
    assert!(object.refused);
    let mut unbound = Vec::new();
    object.unbound(&mut unbound);
    assert_eq!(
        unbound,
        vec![Unbound {
            id: None,
            reason: UnboundReason::TooLarge,
        }]
    );
}

// An article of nothing but magics, no two of them a packet: the walk steps
// over each, charged for each, and moves the article's bytes no more than
// once after they came. A packet behind them is still found.
#[test]
fn an_article_of_magics_is_stepped_over_without_moving_it_each_time() {
    use super::walker::Walker;
    use par2_rs::packet::MAGIC;

    let article = |places: usize| {
        let mut article = MAGIC.repeat(places);
        let valid = recovery_packet(1, &payload(59, 4000));
        let copy = ByteRange::at(article.len() as u64, valid.len() as u64);
        article.extend_from_slice(&valid);
        (article, copy)
    };
    let (long, copy) = article(8 * 1024 * 1024 / MAGIC.len());
    let mut walker = Walker::default();
    let mut found = Vec::new();
    walker.sized(long.len() as u64, &mut found);
    walker.deliver(0, &long, &mut found);
    assert_eq!(recovered(&found), vec![(1, copy)]);
    assert_eq!(walker.front(), long.len() as u64);
    assert!(found.len() < 4, "{}", found.len());
    let copied = walker.copied();
    assert!(copied < 3 * long.len() as u64, "{copied}");

    let places = 100_000;
    let (article, copy) = article(places as usize);
    // Within what is left of the job's meter it is charged a place at a
    // time; past it the object is refused.
    let object = |spent: u64| {
        let mut object = Par2::new(OWN);
        object.meter = super::walker::Meter::spent(spent);
        object.sized(VolumeIndex(0), article.len() as u64, &mut Vec::new());
        walk_asked_again(&mut object, &article);
        object
    };
    let within = object(super::walker::MAX_EXAMINED - places - 1);
    assert!(!within.refused);
    assert_eq!(within.meter.examined(), super::walker::MAX_EXAMINED);
    assert_eq!(found_ranges(&within), vec![(1, copy)]);
    assert!(object(super::walker::MAX_EXAMINED - places).refused);
}

fn found_ranges(object: &Par2) -> Vec<(u32, ByteRange)> {
    let mut found: Vec<(u32, ByteRange)> = object
        .sets
        .values()
        .flat_map(|set| {
            set.recovery
                .iter()
                .map(|(exponent, at)| (*exponent, at.range))
        })
        .collect();
    found.sort_by_key(|(_, range)| range.start);
    found
}

// Nested fakes whose spans are most of the volume read again only what the
// volume may: then a fake is read past as holding no packet, the walk
// reaches the volume's end, the valid packet past every fake's span is
// found, and nothing is refused.
#[test]
fn a_volume_reads_again_no_more_than_its_budget() {
    const FAKES: usize = 64;
    let stride = recovery_packet(2, &[]).len();
    // Bytes inside every fake's span with no magic in them.
    let filler = payload(57, 60_000);
    let span_end = (FAKES * stride + filler.len()) as u64;
    let mut volume = Vec::new();
    for at in 0..FAKES {
        let mut fake = recovery_packet(2, &[]);
        let length = span_end - (at * stride) as u64;
        fake[8..16].copy_from_slice(&length.to_le_bytes());
        volume.extend_from_slice(&fake);
    }
    volume.extend_from_slice(&filler);
    let after = recovery_packet(1, &payload(58, 4000));
    let copy = ByteRange::at(volume.len() as u64, after.len() as u64);
    volume.extend_from_slice(&after);
    let length = volume.len() as u64;
    let budget = super::walker::REREAD_VOLUMES * length;

    let mut object = Par2::new(OWN);
    object.sized(VolumeIndex(0), length, &mut Vec::new());
    let asked = walk_asked_again(&mut object, &volume);
    let reread = object.volumes[0].walker.reread();
    // The fake after the last one read again is read past: its span did not
    // fit what was left.
    let next_span = span_end - ((asked + 1) * stride) as u64;
    assert!(asked > 0 && asked < FAKES, "{asked}");
    assert!(reread <= budget, "{reread} > {budget}");
    assert!(reread + next_span > budget, "{reread} + {next_span}");
    assert_eq!(object.volumes[0].walker.front(), length);
    assert_eq!(found_ranges(&object), vec![(1, copy)]);
    assert!(!object.refused);
    // Every fake walked is charged, the one read past as well.
    assert_eq!(object.meter.examined(), asked as u64 + 1 + 1);
}

// Damage reads again what it does today, far inside the budget: a packet
// whose payload is wrong reads again only its tail, and one whose length
// field claims the next two packets reads them again and finds them. Both
// with the volume's length known before the bytes and not.
#[test]
fn a_damaged_volume_finds_what_it_did_inside_its_budget() {
    let packets: Vec<Vec<u8>> = (0..6)
        .map(|exponent| recovery_packet(exponent, &payload(60 + u64::from(exponent), 1000)))
        .collect();
    let size = packets[0].len();
    let mut volume: Vec<u8> = packets.concat();
    // A payload byte of the second packet.
    volume[size + 500] ^= 0x01;
    // The fourth packet's length claims the fifth and sixth as well.
    let claimed = (3 * size) as u64;
    volume[3 * size + 8..3 * size + 16].copy_from_slice(&claimed.to_le_bytes());
    let length = volume.len() as u64;
    let at = |index: usize| ByteRange::at((index * size) as u64, size as u64);
    for sized_first in [true, false] {
        let mut object = Par2::new(OWN);
        if sized_first {
            object.sized(VolumeIndex(0), length, &mut Vec::new());
        }
        let asked = walk_asked_again(&mut object, &volume);
        assert_eq!(asked, 2, "sized_first={sized_first}");
        assert_eq!(
            found_ranges(&object),
            vec![(0, at(0)), (2, at(2)), (4, at(4)), (5, at(5))],
            "sized_first={sized_first}"
        );
        let reread = object.volumes[0].walker.reread();
        assert_eq!(
            reread,
            (MAGIC_TAIL + 2 * size) as u64,
            "sized_first={sized_first}"
        );
        assert!(reread < length, "sized_first={sized_first}");
        assert!(!object.refused);
    }
}

// The bytes short of a whole magic a packet with none in it reads again.
const MAGIC_TAIL: usize = par2_rs::packet::MAGIC.len() - 1;

// A refused slice is held only by a twin that is neither refused nor came
// damaged: the first two slices of one file came damaged and the other
// file was refused whole, so four slices lack their bytes and the one
// recovery block cannot rebuild them.
#[test]
fn a_refused_slice_whose_twin_came_damaged_is_lost() {
    let data = payload(41, 5000);
    let files = par2_set(
        "set",
        &[("first.bin", &data), ("again.bin", &data)],
        BLOCK,
        1,
        1,
    );
    let mut job = job(&files);
    let mut wrong = data.clone();
    wrong[0] ^= 0x5A;
    wrong[600] ^= 0x5A;
    let first = job.member("first.bin", &wrong);
    let again = job.namespace.announce("again.bin", Some(data.len() as u64));
    job.store.members.insert(again, vec![0; data.len()]);
    Recovery::refused(&mut job.object, again, ByteRange::new(0, data.len() as u64));
    bind(&mut job);
    feed(&mut job, first, &wrong, Some(ByteRange::new(0, ARTICLE)));
    assert_eq!(
        verdicts(&job, first)[..2],
        [SliceVerdict::Damaged, SliceVerdict::Damaged]
    );
    assert_eq!(
        job.object.outcome(),
        Some(RepairOutcome::Impossible {
            damaged: 2,
            reachable: 1
        })
    );
}

// A loss inside a recovery volume still open costs at most the packets it
// touches: the set is not ruled short on the most the loss could cost, and
// once the volume closes its walk says what it held.
#[test]
fn a_loss_in_an_open_volume_rules_nothing_short_before_it_closes() {
    let data = payload(43, 5000);
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 8, 1);
    assert_eq!(files.len(), 2);
    let bytes = &files[1].1;
    let lost = ByteRange::at(2 * ARTICLE, ARTICLE);
    let hit = packets_of(bytes)
        .into_iter()
        .filter(|(packet, recovery)| *recovery && packet.intersect(lost).is_some())
        .count() as u64;
    assert!(hit > 0, "the loss lies among the recovery packets");
    let damaged = 8 - hit;
    let mut job = job(&files[..1]);
    let mut short = data.clone();
    short[..(damaged * BLOCK) as usize].fill(0);
    let member = job
        .namespace
        .announce("payload.bin", Some(data.len() as u64));
    job.store.members.insert(member, short);
    Recovery::refused(&mut job.object, member, ByteRange::new(0, damaged * BLOCK));
    let volume = named_volume(&mut job, &files[1]);
    bind(&mut job);
    let mut out = Vec::new();
    redeliver(&mut job.object, volume, bytes, ByteRange::new(0, ARTICLE));
    job.object.volume_lost(volume, lost, &mut out);
    assert_eq!(job.object.outcome(), None, "the loss costs {hit} blocks");
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    redeliver(
        &mut job.object,
        volume,
        bytes,
        ByteRange::new(ARTICLE, lost.start),
    );
    redeliver(
        &mut job.object,
        volume,
        bytes,
        ByteRange::new(lost.end, bytes.len() as u64),
    );
    job.object.volume_closed(volume, &mut out);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: damaged }
    );
    assert!(job.store.members[&member] == data);
}

// Not every choice of as many blocks as slices are damaged rebuilds them.
// The constants of slices 0 and 8 have equal 4369th powers, so blocks 0
// and 4369 cannot tell those two slices apart. The repair reads another
// block, and rebuilds both.
#[test]
fn a_repair_reads_another_block_when_those_read_do_not_rebuild() {
    let constants = par2_rs::input_slice_constants(9);
    assert_eq!(
        par2_rs::gf_pow(constants[0], 4369),
        par2_rs::gf_pow(constants[8], 4369)
    );
    let data = payload(44, 9 * BLOCK as usize);
    let described = [("payload.bin", data.as_slice())];
    let low = par2_set_from("set", &described, BLOCK, 0, 1, 1);
    let high = par2_set_from("set", &described, BLOCK, 4369, 2, 1);
    let files = [low[0].clone(), low[1].clone(), high[1].clone()];
    let mut wrong = data.clone();
    for slice in [0, 8] {
        wrong[(slice * BLOCK) as usize] ^= 0x5A;
    }
    let mut job = job(&files);
    let member = job.member("payload.bin", &wrong);
    for slice in [0, 8] {
        let at = slice * BLOCK / ARTICLE * ARTICLE;
        let article = ByteRange::new(at, (at + ARTICLE).min(data.len() as u64));
        job.arrive(
            member,
            article.start,
            &wrong[article.start as usize..article.end as usize],
            Provenance::Damaged,
        );
    }
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 2 }
    );
    assert!(job.store.members[&member] == data);
}

// Blocks 0, 4369, 8738 and 13107 all fail to tell slices 0 and 8 apart, so
// the repair checks five blocks to rebuild two. It holds none of their
// payloads, so a memory limit no larger than the two slices makes the same
// repair, reading the payloads in smaller pieces. Either way it reads each
// of the five packets once to check it, and each byte of the two payloads
// it spends once more: seven volume reads when a payload is one piece.
#[test]
fn blocks_checked_past_those_spent_make_the_same_repair_under_a_tight_limit() {
    use weaver_graph::recovery::MemberAccess;
    // The store, with the volume reads and their bytes counted.
    struct Counted {
        store: crate::testing::Store,
        reads: u64,
        bytes: u64,
    }
    impl MemberAccess for Counted {
        fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
            self.store.read(member, range, into)
        }
        fn write_repaired(&mut self, member: MemberId, offset: u64, bytes: &[u8]) {
            self.store.write_repaired(member, offset, bytes);
        }
        fn length(&self, member: MemberId) -> Option<u64> {
            self.store.length(member)
        }
        fn arrived(&self, member: MemberId, range: ByteRange, out: &mut Vec<ByteRange>) {
            self.store.arrived(member, range, out);
        }
        fn read_volume(
            &mut self,
            volume: weaver_graph::VolumeIndex,
            range: ByteRange,
            into: &mut Vec<u8>,
        ) -> bool {
            self.reads += 1;
            self.bytes += range.len();
            self.store.read_volume(volume, range, into)
        }
    }
    // Large enough for the repair's own workspace under the tight limit.
    const SLICE: u64 = 16 * 1024;
    let constants = par2_rs::input_slice_constants(9);
    for exponent in [8738, 13107] {
        assert_eq!(
            par2_rs::gf_pow(constants[0], exponent),
            par2_rs::gf_pow(constants[8], exponent)
        );
    }
    let data = payload(45, 9 * SLICE as usize);
    let described = [("payload.bin", data.as_slice())];
    let mut files = par2_set_from("set", &described, SLICE, 0, 1, 1);
    for (first, count) in [(4369, 1), (8738, 1), (13107, 2)] {
        files.push(par2_set_from("set", &described, SLICE, first, count, 1)[1].clone());
    }
    let mut wrong = data.clone();
    for slice in [0, 8] {
        wrong[(slice * SLICE) as usize] ^= 0x5A;
    }
    let repaired = |budget: weaver_graph::Budget| {
        let mut job = job(&files);
        let member = job.member("payload.bin", &wrong);
        for slice in [0, 8] {
            let at = slice * SLICE / ARTICLE * ARTICLE;
            let article = ByteRange::new(at, (at + ARTICLE).min(data.len() as u64));
            job.arrive(
                member,
                article.start,
                &wrong[article.start as usize..article.end as usize],
                Provenance::Damaged,
            );
        }
        bind(&mut job);
        let mut access = Counted {
            store: std::mem::take(&mut job.store),
            reads: 0,
            bytes: 0,
        };
        let outcome = job.object.repair(&mut access, budget);
        assert!(access.store.members[&member] == data, "{outcome:?}");
        (outcome, access.reads, access.bytes)
    };
    // A packet is its header, its exponent and one slice.
    let packet = par2_rs::packet::HEADER_SIZE as u64 + 4 + SLICE;
    let read = 5 * packet + 2 * SLICE;
    let whole = repaired(weaver_graph::Budget::default());
    assert_eq!(whole, (RepairOutcome::Repaired { slices: 2 }, 5 + 2, read));
    let tight = weaver_graph::Budget {
        memory_bytes: Some(2 * SLICE),
        ..weaver_graph::Budget::default()
    };
    // How small the pieces are is the repair's to choose under its limit;
    // the bytes are the same, in more reads.
    let (outcome, reads, bytes) = repaired(tight);
    assert_eq!((outcome, bytes), (whole.0, read));
    assert!(reads > whole.1, "{reads}");
}

// A file refused whole beside another the set describes with the same
// bytes: every slice of it is held, so it needs no recovery block, and the
// repair copies them from the file that holds them.
#[test]
fn a_file_refused_whole_is_copied_from_the_file_holding_its_slices() {
    let data = payload(41, 5000);
    let files = par2_set(
        "set",
        &[("first.bin", &data), ("again.bin", &data)],
        BLOCK,
        1,
        1,
    );
    let mut job = job(&files);
    let first = job.member("first.bin", &data);
    let again = job.namespace.announce("again.bin", Some(data.len() as u64));
    job.store.members.insert(again, vec![0; data.len()]);
    Recovery::refused(&mut job.object, again, ByteRange::new(0, data.len() as u64));
    bind(&mut job);
    assert!(job.object.covers(again));
    feed(&mut job, first, &data, None);
    assert_eq!(job.object.outcome(), None, "nothing it lacks is lost");
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 10 }
    );
    assert!(job.store.members[&again] == data);
    assert!(job.store.members[&first] == data);
}
#[test]
fn staged_copy_remains_a_readable_rs_donor() {
    use weaver_graph::recovery::MemberAccess;
    struct Staged {
        original: crate::testing::Store,
        writes: Vec<(MemberId, u64, Vec<u8>)>,
    }
    impl MemberAccess for Staged {
        fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
            self.original.read(member, range, into)
        }
        fn write_repaired(&mut self, member: MemberId, offset: u64, bytes: &[u8]) {
            self.writes.push((member, offset, bytes.to_vec()));
        }
        fn length(&self, member: MemberId) -> Option<u64> {
            self.original.length(member)
        }
        fn arrived(&self, member: MemberId, range: ByteRange, out: &mut Vec<ByteRange>) {
            self.original.arrived(member, range, out);
        }
        fn read_volume(
            &mut self,
            volume: VolumeIndex,
            range: ByteRange,
            into: &mut Vec<u8>,
        ) -> bool {
            self.original.read_volume(volume, range, into)
        }
    }
    let twin = payload(91, BLOCK as usize);
    let distinct = payload(92, BLOCK as usize);
    let data = [twin.as_slice(), twin.as_slice(), distinct.as_slice()].concat();
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 1, 1);
    let mut job = job(&files);
    let mut wrong = data.clone();
    wrong[BLOCK as usize..].fill(0);
    let member = job.member("payload.bin", &wrong);
    bind(&mut job);
    job.store
        .holes
        .insert(member, vec![ByteRange::new(BLOCK, 3 * BLOCK)]);
    let mut access = Staged {
        original: job.store,
        writes: Vec::new(),
    };
    assert_eq!(
        job.object
            .repair(&mut access, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 2 }
    );
    assert_eq!(
        access.original.members[&member], wrong,
        "writes remain staged"
    );
    for (member, offset, bytes) in access.writes {
        access.original.write_repaired(member, offset, &bytes);
    }
    assert_eq!(access.original.members[&member], data);
}

#[test]
fn changed_input_invalidates_clean_par2_ruling() {
    let data = payload(93, 4 * BLOCK as usize);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    let member = job.member("payload.bin", &data);
    bind(&mut job);
    feed(&mut job, member, &data, None);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    feed(&mut job, member, &data, None);
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Clean));
    job.object.feed(
        member,
        &segments(
            BLOCK,
            &data[BLOCK as usize..2 * BLOCK as usize],
            ARTICLE,
            BLOCK,
            true,
        ),
    );
    assert_eq!(
        job.object.outcome(),
        Some(RepairOutcome::Clean),
        "aligned duplicate retains existing slice evidence"
    );
    job.store
        .members
        .get_mut(&member)
        .unwrap()
        .extend_from_slice(b"tail");
    job.object.feed(
        member,
        &[weaver_graph::Segment {
            range: ByteRange::at(data.len() as u64, 4),
            crc32: crate::grid::crc32(b"tail"),
            verified: true,
        }],
    );
    assert_eq!(
        job.object.outcome(),
        Some(RepairOutcome::Clean),
        "a changed suffix does not retract the described prefix proof"
    );
    let mut wrong = data.clone();
    wrong[BLOCK as usize + 3] ^= 0x5a;
    job.store.members.insert(member, wrong.clone());
    feed(&mut job, member, &wrong, None);
    assert!(verdicts(&job, member).contains(&SliceVerdict::Damaged));
    assert_ne!(job.object.outcome(), Some(RepairOutcome::Clean));
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 1 }
    );
    assert_eq!(job.store.members[&member], data);
    let repaired = job.object.outcome();
    job.object
        .feed_proven(member, &segments(0, &data, ARTICLE, BLOCK, true));
    assert_eq!(job.object.outcome(), repaired);
    feed(&mut job, member, &data, None);
    assert_eq!(
        job.object.outcome(),
        repaired,
        "the bytes it proved, said again, keep the proof"
    );
    feed(
        &mut job,
        member,
        &data,
        Some(ByteRange::new(BLOCK, 2 * BLOCK)),
    );
    assert_eq!(
        job.object.outcome(),
        None,
        "a range said again damaged takes the proof back"
    );
}

// A set under the tree that repaired a member, as a restart finds it: the
// set's node, the member, and its bytes as the repair left them.
fn repaired_under_tree() -> (weaver_graph::Tree, weaver_graph::NodeId, MemberId, Vec<u8>) {
    use bytes::Bytes;
    use weaver_graph::{NodeId, Posted, Tree};
    let data = payload(97, 4 * BLOCK as usize);
    let mut tree = Tree::new();
    let mut effects = Vec::new();
    let mut store = crate::testing::Store::default();
    let mut post = |tree: &mut Tree, name: &str, bytes: &[u8]| {
        let member = tree.announce_root(name, Some(bytes.len() as u64), &mut effects);
        tree.deliver(
            NodeId::ROOT,
            member,
            Posted {
                offset: 0,
                bytes: Bytes::copy_from_slice(bytes).into(),
                provenance: Provenance::Fresh,
            },
            &mut crate::Objects::default(),
            &mut effects,
        );
        member
    };
    let mut set = None;
    for (name, bytes) in &par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1) {
        let volume = post(&mut tree, name, bytes);
        let (node, index) = tree.child_of(NodeId::ROOT, volume).expect("a set volume");
        set = Some(node);
        store.volumes.insert(index, bytes.clone());
    }
    let set = set.expect("a set");
    let mut wrong = data.clone();
    wrong[BLOCK as usize + 3] ^= 0x5a;
    let member = post(&mut tree, "payload.bin", &wrong);
    store.members.insert(member, wrong.clone());
    tree.with_recovery(set, |recovery, namespace| {
        recovery.bind(namespace, &mut Vec::new());
    });
    let bad = ByteRange::new(0, ARTICLE);
    let mut pieces = segments(0, &wrong, ARTICLE, BLOCK, true);
    for piece in &mut pieces {
        piece.verified = piece.range.intersect(bad).is_none();
    }
    tree.feed(set, member, &pieces);
    assert_eq!(
        tree.with_recovery(set, |recovery, _| {
            recovery.repair(&mut store, weaver_graph::Budget::default())
        }),
        Some(RepairOutcome::Repaired { slices: 1 })
    );
    assert_eq!(store.members[&member], data);
    tree.feed_proven(set, member, &segments(0, &data, ARTICLE, BLOCK, true));
    (tree, set, member, data)
}

#[test]
fn a_restore_that_says_its_posted_bytes_again_keeps_the_par2_ruling_it_applied() {
    let (mut tree, set, member, data) = repaired_under_tree();
    let repaired = Some(RepairOutcome::Repaired { slices: 1 });
    let outcome = |tree: &weaver_graph::Tree| tree.recovery(set).and_then(|set| set.outcome());
    tree.uncover(
        weaver_graph::NodeId::ROOT,
        VolumeIndex(member.0),
        ByteRange::new(0, data.len() as u64),
    );
    assert_eq!(outcome(&tree), repaired, "unknown input says nothing");
    tree.feed(set, member, &segments(0, &data, ARTICLE, BLOCK, true));
    assert_eq!(outcome(&tree), repaired, "the same bytes said again");
}

#[test]
fn execution_error_reports_its_operation_and_original_cause() {
    use weaver_graph::recovery::{MemberAccess, RepairDiagnostic, RepairOperation};
    struct Unreadable {
        store: crate::testing::Store,
        diagnostics: Vec<RepairDiagnostic>,
        fail_reads: bool,
    }
    impl MemberAccess for Unreadable {
        fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
            !self.fail_reads && self.store.read(member, range, into)
        }
        fn write_repaired(&mut self, member: MemberId, offset: u64, bytes: &[u8]) {
            self.store.write_repaired(member, offset, bytes);
        }
        fn length(&self, member: MemberId) -> Option<u64> {
            self.store.length(member)
        }
        fn arrived(&self, member: MemberId, range: ByteRange, out: &mut Vec<ByteRange>) {
            self.store.arrived(member, range, out);
        }
        fn read_volume(
            &mut self,
            volume: VolumeIndex,
            range: ByteRange,
            into: &mut Vec<u8>,
        ) -> bool {
            let read = self.store.read_volume(volume, range, into);
            // Parity is fetched after verification. Inject failure into
            // subsequent source reads, in execution rather than planning.
            self.fail_reads = true;
            read
        }
        fn repair_error(
            &mut self,
            operation: RepairOperation,
            context: &str,
            error: &dyn std::error::Error,
        ) {
            self.diagnostics
                .push(RepairDiagnostic::capture(operation, context, error));
        }
    }
    let data = payload(95, 4 * BLOCK as usize);
    let mut job = job(&par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1));
    let mut wrong = data;
    wrong[BLOCK as usize + 3] ^= 0x5a;
    let member = job.member("payload.bin", &wrong);
    bind(&mut job);
    feed(
        &mut job,
        member,
        &wrong,
        Some(ByteRange::new(BLOCK, 2 * BLOCK)),
    );
    let mut access = Unreadable {
        store: job.store,
        diagnostics: Vec::new(),
        fail_reads: false,
    };
    let outcome = job
        .object
        .repair(&mut access, weaver_graph::Budget::default());
    assert!(matches!(outcome, RepairOutcome::Impossible { .. }));
    let [diagnostic] = access.diagnostics.as_slice() else {
        panic!("one execution diagnostic");
    };
    assert_eq!(diagnostic.operation, RepairOperation::Execute);
    assert!(!diagnostic.context.is_empty());
    assert!(
        std::iter::once(&diagnostic.error)
            .chain(&diagnostic.causes)
            .any(|message| message.contains("the namespace could not read the member")),
        "{diagnostic:?}"
    );
}

// A volume past the hold whose articles land last first, as the fetches of
// many workers do, the first article after all the rest: what arrived past
// the hold is read again from the volume once the front reaches it, so
// every block it carries is walked and counted before it is closed.
#[test]
fn a_volume_that_arrives_past_the_hold_is_walked_to_its_end() {
    const MIB: u64 = 1024 * 1024;
    let data = payload(3, 12 * MIB as usize);
    let files = par2_set("big", &[("payload.bin", &data)], MIB, 12, 1);
    let mut job = Job::new(Par2::new(OWN), OWN);
    for (name, bytes) in &files {
        job.volume(name, bytes, 750 * 1024, true);
    }
    assert!(
        files[1].1.len() > 8 * MIB as usize,
        "the volume runs past the hold"
    );
    assert_eq!(reachable(&job.object), 12);
}

// A repair works in the memory its grant names, whatever the profile that
// sized it, and in its own 128 MiB only when it is granted none, as PAR3.
#[test]
fn a_repair_works_in_the_memory_its_grant_names() {
    let object = Par2::new(OWN);
    for granted in [32 << 20, 128 << 20, 512 << 20, 1 << 30] {
        let budget = weaver_graph::Budget {
            memory_bytes: Some(granted),
            ..weaver_graph::Budget::default()
        };
        assert_eq!(object.workspace(budget) as u64, granted);
    }
    assert_eq!(
        object.workspace(weaver_graph::Budget::default()),
        super::REPAIR_MEMORY_LIMIT
    );
    assert_eq!(super::REPAIR_MEMORY_LIMIT, 128 << 20);
}

// The set over one file, beside that file at the root and a tar holding
// another of its name; when `share`, the tar's is given the id of the
// root's.
fn moving(share: bool) -> crate::testing::Moving {
    let body = payload(313, 3 * BLOCK as usize);
    let sets = par2_set("set", &[("payload.bin", &body)], BLOCK, 2, 1);
    let fillers = if share { sets.len() } else { 0 };
    crate::testing::set_beside_tar(&sets, "payload.bin", &body, fillers)
}

// A set moved into another namespace binds that namespace's members, even
// when its generation is the one the set last saw where it was posted.
#[test]
fn a_set_moved_into_a_namespace_at_the_same_generation_binds_its_members() {
    let mut job = moving(false);
    assert_ne!(job.posted, job.moved);
    job.bind_then_move(false);
    assert_eq!(job.covered(), vec![job.moved]);
}

// A set moved while it is out on loan hears it as it is taken back, and
// its next bind reads the new namespace whole.
#[test]
fn a_set_moved_while_lent_binds_its_new_namespace_whole_once_back() {
    let mut job = moving(false);
    assert_ne!(job.posted, job.moved);
    job.bind_then_move(true);
    assert_eq!(job.covered(), vec![job.moved]);
}

// A set whose namespace goes is homed where it was posted again, and binds
// that namespace's members, even at the generation it last saw.
#[test]
fn a_set_whose_namespace_goes_binds_where_it_was_posted_again() {
    let mut job = moving(false);
    assert_ne!(job.posted, job.moved);
    let at = job.tree.namespace(job.store).expect("the tar").generation();
    let seen = job.bind_at(at, job.posted);
    job.tree.move_recovery(job.set, job.store);
    let moved = job.moved;
    let seen = job.bind_at(seen + 100, moved);
    assert_eq!(job.covered(), vec![job.moved]);
    job.retract_tar();
    let posted = job.posted;
    assert_eq!(job.bind_at(seen, posted), seen, "the generations meet");
    assert_eq!(job.covered(), vec![job.posted]);
}

// A refusal of a member where the set was posted does not count against
// the member of the same id where it moved.
#[test]
fn a_refusal_where_the_set_was_posted_does_not_count_where_it_moved() {
    let mut job = moving(true);
    assert_eq!(job.posted, job.moved, "the two files share an id");
    let posted = job.posted;
    job.bind_at(0, posted);
    job.tree
        .refuse(job.set, posted, ByteRange::new(0, 3 * BLOCK));
    let outcome = |job: &crate::testing::Moving| {
        job.tree
            .recovery(job.set)
            .expect("a recovery object")
            .outcome()
    };
    assert!(
        matches!(outcome(&job), Some(RepairOutcome::Impossible { .. })),
        "{:?}",
        outcome(&job)
    );
    job.tree.move_recovery(job.set, job.store);
    let moved = job.moved;
    job.bind_at(0, moved);
    assert_eq!(job.covered(), vec![job.moved]);
    assert!(
        !matches!(outcome(&job), Some(RepairOutcome::Impossible { .. })),
        "{:?}",
        outcome(&job)
    );
}
