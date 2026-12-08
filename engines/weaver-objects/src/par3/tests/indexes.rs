// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Binding, listing what is absent, telling which members a set covers and
// identifying members by content each look at every file and member a
// bounded number of times: work that does not grow with the files times the
// members.

use std::collections::{BTreeMap, BTreeSet};

use par3_rs::Fingerprint;
use par3_rs::layout::{BlockLayout, FileLayout};
use par3_rs::runtime::ExecutionOptions;
use weaver_graph::recovery::MemberAccess;
use weaver_graph::{ByteRange, Member, MemberId, Namespace, ObjectId, Provenance};

use super::super::identity::{self, Eligible, eligible};
use super::super::{ByName, Described, Fitting, Par3, Unnamed, absent, by_name, scan, sets};
use crate::testing::{Store, par3_set, payload};

// A small deterministic generator, so every shape is the same on every run.
struct Seeded(u64);

impl Seeded {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % bound.max(1)
    }
}

fn as_described(files: &[(String, String, u64)]) -> Vec<Described<'_>> {
    files
        .iter()
        .map(|(path, name, size)| Described {
            path,
            name,
            size: *size,
        })
        .collect()
}

const OWN: ObjectId = ObjectId(11);

fn others<'n>(namespace: &'n Namespace) -> impl Fn() -> std::vec::IntoIter<&'n Member> + 'n {
    move || {
        namespace
            .members()
            .filter(|member| member.bound_to != Some(OWN))
            .collect::<Vec<_>>()
            .into_iter()
    }
}

// With as many members as files, each named by a file's path, by its bare
// name or by neither, those named are bound, and the index looks at each
// file and member a bounded number of times.
#[test]
fn par3_binding_by_name_grows_with_the_files_and_members_not_their_product() {
    let case = |n: u64| {
        let files: Vec<(String, String, u64)> = (0..n)
            .map(|at| (format!("d/{at}.bin"), format!("{at}.bin"), 100 + at % 5))
            .collect();
        let mut namespace = Namespace::new();
        for at in 0..n {
            let name = match at % 3 {
                0 => format!("d/{at}.bin"),
                1 => format!("{at}.bin"),
                _ => format!("{at:016x}"),
            };
            let member = namespace.announce(&name, Some(100 + at % 7));
            let record = namespace.get_mut(member).expect("announced");
            record
                .coverage
                .write(ByteRange::new(0, 100 + at % 7), Provenance::Fresh);
        }
        let described = as_described(&files);
        let mut work = 0;
        let ByName { bound, .. } = by_name(&described, others(&namespace), &mut work);
        assert_eq!(
            bound.len() as u64,
            (0..n).filter(|at| at % 3 != 2).count() as u64
        );
        work
    };
    let small_work = case(64);
    let large_work = case(256);
    // Four times the files and members: the index takes four times the
    // looks.
    assert!(large_work <= 4 * small_work, "{small_work} -> {large_work}");
    // Thousands of files and members none of whose names answer: each is
    // looked at no more than twice: each file once for the names it
    // answers to and once to bind, each member once for its name and once
    // to find it unnamed.
    let n = 4_096;
    let files: Vec<(String, String, u64)> = (0..n)
        .map(|at| (format!("{at}.bin"), format!("{at}.bin"), 100))
        .collect();
    let mut namespace = Namespace::new();
    for at in 0..n {
        namespace.announce(&format!("{at:016x}"), Some(100));
    }
    let mut work = 0;
    by_name(&as_described(&files), others(&namespace), &mut work);
    assert_eq!(work, 4 * n, "{work} looks for {n} files and members");
}

// With as many unnamed members as files, none of them fitting, every file
// is listed absent and the index looks at each once.
#[test]
fn par3_absent_files_grow_with_the_files_and_members_not_their_product() {
    let case = |n: u64| {
        let files: Vec<(String, u64)> =
            (0..n).map(|at| (format!("{at}.bin"), 1_000 + at)).collect();
        let unnamed: BTreeMap<MemberId, Unnamed> = (0..n)
            .map(|at| {
                let unnamed = Unnamed {
                    length: 10 + at,
                    intact: at.is_multiple_of(2),
                    complete: true,
                };
                (MemberId(at as u32), unnamed)
            })
            .collect();
        let identified = BTreeMap::new();
        let files = || files.iter().map(|(path, size)| (path.as_str(), *size));
        let mut work = 0;
        let mut indexed = Vec::new();
        absent(
            files(),
            (&unnamed, &identified),
            |_| true,
            &mut indexed,
            &mut work,
        );
        assert_eq!(indexed.len() as u64, n);
        work
    };
    let small_work = case(64);
    let large_work = case(256);
    assert_eq!(large_work, 4 * small_work);
    assert_eq!(small_work, 2 * 64);
}

// Whether a member is covered is what a scan of the bound paths says, for
// every member, bound or not, and across a restore of the facts.
#[test]
fn par3_covered_members_are_those_a_scan_of_the_bound_paths_finds() {
    for seed in 0..2_000 {
        let mut random = Seeded(seed);
        let mut bound = BTreeMap::new();
        for at in 0..random.below(12) {
            bound.insert(format!("{at}.bin"), MemberId(random.below(10) as u32));
        }
        let mut par3 = Par3::new(OWN);
        par3.described = bound.keys().map(|path| (path.clone(), true)).collect();
        par3.set_bound(bound.clone());
        let restored =
            super::super::facts::par3(&super::super::facts::of(&par3)).expect("restored");
        for id in 0..12 {
            let member = MemberId(id);
            let scanned = bound.values().any(|bound| *bound == member);
            assert_eq!(par3.covered.contains(&member), scanned, "seed {seed}");
            assert_eq!(restored.covered.contains(&member), scanned, "seed {seed}");
        }
    }
}

// Whether an unnamed member still arriving may be a file of some length is
// what a scan of those members says, for every length.
#[test]
fn par3_members_still_arriving_fit_as_a_scan_finds() {
    for seed in 0..5_000 {
        let mut random = Seeded(seed);
        let members: Vec<Unnamed> = (0..random.below(10))
            .map(|_| Unnamed {
                length: random.below(8) * 100,
                intact: random.below(2) == 0,
                complete: random.below(2) == 0,
            })
            .collect();
        let mut arriving = Fitting::default();
        for member in members.iter().filter(|member| !member.complete) {
            arriving.add(*member);
        }
        for long in 0..900 {
            let scanned = members
                .iter()
                .any(|member| !member.complete && member.bound().fits(long));
            assert_eq!(arriving.fits(long), scanned, "seed {seed} length {long}");
        }
    }
}

// The files of a set's layouts, as a repair gathers them.
fn layouts(volumes: &[(String, Vec<u8>)]) -> Vec<BlockLayout> {
    let mut packets = Vec::new();
    for (_, bytes) in volumes {
        scan(bytes, &mut packets);
    }
    sets(packets)
        .iter()
        .filter_map(|set| BlockLayout::new(set, &ExecutionOptions::default()).ok())
        .collect()
}

// Many free files of one length, two of one content under different paths,
// and members that are whole copies of them, copies with a block changed,
// strangers of that length, and two copies of one file. Whole copies are
// named after their file, each with one look.
#[test]
fn par3_identifying_by_content_names_whole_copies_with_one_look() {
    const LEN: usize = 2_048;
    const FILES: u64 = 24;
    let contents: Vec<(String, Vec<u8>)> = (0..FILES)
        .map(|at| (format!("file-{at}.bin"), payload(100 + at, LEN)))
        .chain([
            ("dup-a.bin".to_owned(), payload(900, LEN)),
            ("dup-b.bin".to_owned(), payload(900, LEN)),
        ])
        .collect();
    let inputs: Vec<(&str, &[u8])> = contents
        .iter()
        .map(|(name, bytes)| (name.as_str(), bytes.as_slice()))
        .collect();
    let volumes = par3_set("set", &inputs, 1024, 2);
    let layouts = layouts(&volumes);
    let files: Vec<&FileLayout> = layouts.iter().flat_map(BlockLayout::files).collect();
    let fingerprints: BTreeSet<Fingerprint> = files.iter().map(|file| file.fingerprint).collect();
    let len = LEN as u64;
    let free: Vec<&FileLayout> = files
        .iter()
        .copied()
        .filter(|file| eligible(file, len))
        .collect();
    assert_eq!(free.len() as u64, FILES + 2);
    let indexed_files = Eligible::new(free);
    let mut store = Store::default();
    let mut random = Seeded(7);
    let mut members = Vec::new();
    for at in 0..200u32 {
        let member = MemberId(at);
        let bytes = match random.below(5) {
            0 => payload(5_000 + u64::from(at), LEN),
            1 => {
                let mut changed = contents[random.below(FILES) as usize].1.clone();
                changed[random.below(len) as usize] ^= 0x5A;
                changed
            }
            2 => contents[FILES as usize + random.below(2) as usize]
                .1
                .clone(),
            _ => contents[random.below(FILES) as usize].1.clone(),
        };
        store.members.insert(member, bytes);
        members.push(member);
    }
    let run = |members: &[MemberId]| {
        let mut access = Store {
            members: store.members.clone(),
            ..Store::default()
        };
        let (mut read, mut work) = (0, 0);
        let found: Vec<Option<Vec<String>>> = members
            .iter()
            .map(|&member| {
                identity::identify(
                    &indexed_files,
                    &fingerprints,
                    &mut access as &mut dyn MemberAccess,
                    member,
                    len,
                    &mut read,
                    &mut work,
                )
                .map(|paths| paths.iter().map(|path| (*path).to_owned()).collect())
            })
            .collect();
        (found, work)
    };
    let (found, _) = run(&members);
    // Whole copies and changed copies are named, copies of the two alike
    // are named after both, strangers are not named.
    assert!(found.iter().filter(|found| found.is_some()).count() > 100);
    assert!(found.iter().any(Option::is_none));
    let both = Some(vec!["dup-a.bin".to_owned(), "dup-b.bin".to_owned()]);
    let alike: Vec<&Option<Vec<String>>> = members
        .iter()
        .zip(&found)
        .filter(|(member, _)| store.members[*member] == contents[FILES as usize].1)
        .map(|(_, found)| found)
        .collect();
    assert!(!alike.is_empty());
    assert!(alike.iter().all(|found| **found == both), "{alike:?}");
    // Members that are whole copies: each is named after its file, with
    // one look.
    let whole: Vec<(MemberId, &str)> = members
        .iter()
        .filter_map(|member| {
            let bytes = &store.members[member];
            contents[..FILES as usize]
                .iter()
                .find(|(_, content)| content == bytes)
                .map(|(path, _)| (*member, path.as_str()))
        })
        .collect();
    assert!(whole.len() > 50);
    let ids: Vec<MemberId> = whole.iter().map(|(member, _)| *member).collect();
    let (found, work) = run(&ids);
    let expected: Vec<Option<Vec<String>>> = whole
        .iter()
        .map(|(_, path)| Some(vec![(*path).to_owned()]))
        .collect();
    assert_eq!(found, expected);
    assert_eq!(work, whole.len() as u64);
}
