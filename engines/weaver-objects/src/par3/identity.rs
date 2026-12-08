// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which described file a member is, by its bytes, when no described name
// answers to it. The member's whole fingerprint names the free descriptions
// that carry it; failing that, as a PAR2 member is known by a slice it
// holds, the free descriptions of its length one of whose blocks it holds
// intact at that block's place, when they are all of one content. A hole or
// damage elsewhere in the member does not hide what it is. A described path
// may run through folders, as PAR2's may: the name ledger places it. Files
// of one content under several paths are each a match, and the object pairs
// them with the members of that content one to one. A match proposes a name
// only; the set still verifies and repairs the member as any other it binds.

use std::collections::{BTreeMap, BTreeSet};

use par3_rs::Fingerprint;
use par3_rs::hash::FingerprintHasher;
use par3_rs::layout::{ExtentKind, FileLayout};
use weaver_graph::recovery::MemberAccess;
use weaver_graph::{ByteRange, MemberId};

// What one pass may read beyond the whole-file fingerprints.
pub(super) const READ_LIMIT: u64 = 1 << 30;
const CHUNK: u64 = 64 << 10;

// What a member can be identified as among every file the sets describe,
// gathered once for all the members a repair reads back.
pub(super) struct Candidates<'a> {
    // The free files a member can be identified as, by length, each length's
    // in the sets' order.
    eligible: BTreeMap<u64, Eligible<'a>>,
    // The whole-file fingerprint of every described file, free or not.
    fingerprints: BTreeSet<Fingerprint>,
}

// The free files of one length a member can be identified as.
#[derive(Default)]
pub(super) struct Eligible<'a> {
    // In the sets' order.
    files: Vec<&'a FileLayout>,
    // Their bytes together, what reading each for a block may cost.
    total: u64,
    // What a member whose whole fingerprint is one of theirs may be: every
    // distinct path of a file of that fingerprint, in the sets' order.
    by_fingerprint: BTreeMap<Fingerprint, Vec<&'a str>>,
    // The positions in `files` of those with a fingerprinted block, the
    // only ones a block read can match.
    with_blocks: Vec<usize>,
}

impl<'a> Eligible<'a> {
    pub(super) fn new(files: Vec<&'a FileLayout>) -> Self {
        let total = files.iter().map(|file| file.len).sum::<u64>();
        let mut grouped: BTreeMap<Fingerprint, Vec<&'a FileLayout>> = BTreeMap::new();
        for &file in &files {
            grouped.entry(file.fingerprint).or_default().push(file);
        }
        let by_fingerprint = grouped
            .into_iter()
            .map(|(fingerprint, files)| (fingerprint, paths(&files)))
            .collect();
        let with_blocks = files
            .iter()
            .enumerate()
            .filter(|(_, file)| fingerprinted_blocks(file).next().is_some())
            .map(|(at, _)| at)
            .collect();
        Self {
            files,
            total,
            by_fingerprint,
            with_blocks,
        }
    }
}

impl<'a> Candidates<'a> {
    // Over `files`, every file the sets describe, where `free` says which
    // paths no member carries.
    pub(super) fn new(files: &[&'a FileLayout], free: impl Fn(&str) -> bool) -> Self {
        let mut by_length: BTreeMap<u64, Vec<&'a FileLayout>> = BTreeMap::new();
        for &file in files {
            if eligible(file, file.len) && free(&file.path) {
                by_length.entry(file.len).or_default().push(file);
            }
        }
        let fingerprints = files.iter().map(|file| file.fingerprint).collect();
        Self {
            eligible: by_length
                .into_iter()
                .map(|(len, files)| (len, Eligible::new(files)))
                .collect(),
            fingerprints,
        }
    }

    // The described paths the member of `len` bytes may be, each of one
    // content, in the sets' order.
    pub(super) fn identify(
        &self,
        access: &mut dyn MemberAccess,
        member: MemberId,
        len: u64,
        read: &mut u64,
    ) -> Option<&[&'a str]> {
        let eligible = self.eligible.get(&len)?;
        identify(
            eligible,
            &self.fingerprints,
            access,
            member,
            len,
            read,
            &mut 0,
        )
    }
}

// The paths of `eligible`, the free files of the member's length it can be
// identified as, that the member may be: those of the one content it is.
// Each file looked at is counted in `work`: one look for a whole-file
// match, one per file tried for a block.
pub(super) fn identify<'e, 'a>(
    eligible: &'e Eligible<'a>,
    fingerprints: &BTreeSet<Fingerprint>,
    access: &mut dyn MemberAccess,
    member: MemberId,
    len: u64,
    read: &mut u64,
    work: &mut u64,
) -> Option<&'e [&'a str]> {
    if eligible.files.is_empty() {
        return None;
    }
    let whole = fingerprint(access, member, ByteRange::new(0, len), read);
    match whole {
        Some(whole) if fingerprints.contains(&whole) => {
            *work += 1;
            eligible.by_fingerprint.get(&whole).map(Vec::as_slice)
        }
        _ => {
            if eligible.total > READ_LIMIT.saturating_sub(*read) {
                // An unexamined candidate is not a negative match.
                return None;
            }
            // A file with no fingerprinted block reads nothing and matches
            // nothing, so only those with one are tried, and every one is.
            let matched: Vec<&FileLayout> = eligible
                .with_blocks
                .iter()
                .map(|&at| eligible.files[at])
                .inspect(|_| *work += 1)
                .filter(|file| holds_block_of(access, member, file, read))
                .collect();
            // Files that differ may share a block, so a block held says
            // which file only when every file holding it is one path or of
            // one content.
            let (first, rest) = matched.split_first()?;
            if rest.iter().any(|other| other.path != first.path)
                && rest
                    .iter()
                    .any(|other| other.fingerprint != first.fingerprint)
            {
                return None;
            }
            eligible
                .by_fingerprint
                .get(&first.fingerprint)
                .map(Vec::as_slice)
        }
    }
}

// The distinct paths of `files`, in their order: a path two sets describe
// is one file.
fn paths<'a>(files: &[&'a FileLayout]) -> Vec<&'a str> {
    let mut seen = BTreeSet::new();
    files
        .iter()
        .map(|file| file.path.as_str())
        .filter(|path| seen.insert(*path))
        .collect()
}

// A description a member can be identified as: its length, content that
// can be fingerprinted, and every byte of it protected. Its path may run
// through folders.
pub(super) fn eligible(file: &FileLayout, len: u64) -> bool {
    file.len == len
        && file.len != 0
        && file.fingerprint != [0; 16]
        && !file
            .extents
            .iter()
            .any(|extent| matches!(extent.kind, ExtentKind::Unprotected))
}

// Whether the member holds one of the file's fingerprinted blocks intact at
// its place: read back in order until one checks. A block that does not
// read back proves nothing and the reading carries on past it.
pub(super) fn holds_block_of(
    access: &mut dyn MemberAccess,
    member: MemberId,
    file: &FileLayout,
    read: &mut u64,
) -> bool {
    fingerprinted_blocks(file)
        .any(|(range, expected)| fingerprint(access, member, range, read) == Some(expected))
}

// The file's non-empty block extents that carry a fingerprint, in order,
// each as its range and that fingerprint.
fn fingerprinted_blocks(file: &FileLayout) -> impl Iterator<Item = (ByteRange, Fingerprint)> + '_ {
    file.extents.iter().filter_map(|extent| {
        let ExtentKind::Block {
            fingerprint: Some(expected),
            ..
        } = extent.kind
        else {
            return None;
        };
        let range = ByteRange::new(extent.range.start, extent.range.end);
        (!range.is_empty()).then_some((range, expected))
    })
}

// The fingerprint of a range of the member, read back a chunk at a time.
pub(super) fn fingerprint(
    access: &mut dyn MemberAccess,
    member: MemberId,
    range: ByteRange,
    read: &mut u64,
) -> Option<Fingerprint> {
    let mut hash = FingerprintHasher::new();
    let mut bytes = Vec::new();
    let mut offset = range.start;
    while offset < range.end {
        let end = range.end.min(offset.saturating_add(CHUNK));
        bytes.clear();
        if !access.read(member, ByteRange::new(offset, end), &mut bytes)
            || bytes.len() as u64 != end - offset
        {
            return None;
        }
        *read = read.saturating_add(bytes.len() as u64);
        hash.update(&bytes);
        offset = end;
    }
    Some(hash.finalize())
}
