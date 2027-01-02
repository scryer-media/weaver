// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Repairing one set through the namespace. Slices the grid proved are taken
// as they are; slices it could not prove are read back and checked by
// par2-rs against the set's own slice checksums, and those that pass are
// kept, within the repair memory limit, as the repair's input; recovery
// packets are read from the volumes the namespace kept, their hashes checked
// again, and spent through par2-rs under the repair memory limit. Nothing
// here touches a file: every byte goes through the namespace's access, or
// through a handle it lends.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io;
use std::sync::{Mutex, PoisonError};

use par2_rs::packet::{HEADER_SIZE, MAGIC, PacketHeader, PacketType};
use par2_rs::verify::{
    FileAccess, FileRangeReader, verify_selected_file_ids_parallel_with_options,
};
use par2_rs::{
    DamageMap, FileHashState, FileId, FileStatus, FileVerification, Par2Error, Par2FileSet,
    ReadStrategy, RecoveryBlockCheck, RecoverySlice, RecoverySliceData, RepairOptions,
    Repairability, SliceChecksumState, VerificationResult, VerifyOptions, column_repair_need,
    execute_column_repair, execute_repair_with_options, plan_column_repair,
    plan_repair_with_memory_limit, verify_selected_file_ids_with_options,
};
use weaver_graph::recovery::{
    MemberAccess, RepairOperation, RepairOutcome, RepairStep, SharedRead,
};
use weaver_graph::{ByteRange, MemberId, SliceVerdict, Storage};

use super::evidence::Evidence;
use super::hashing::{Hashers, Ruled};
use super::sets::{Length, Location, SetState};
use crate::elimination::by_elimination;
use crate::grid::Grid;

// Why the files handed to par2-rs refused it. It takes an `io::Error`, which
// carries this as its cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum RepairIo {
    #[error("a file not checked here")]
    Unchecked,
    #[error("a check writes nothing")]
    CheckWrites,
    #[error("a check reads no recovery block, not {exponent}")]
    CheckReadsRecovery { exponent: u32 },
    #[error("a check reads members one slice at a time")]
    CheckReadsMany,
    #[error("no member is this file")]
    NoMember,
    #[error("the namespace could not read the member")]
    MemberUnread,
    #[error("a repair reads members one slice at a time")]
    RepairReadsMany,
    #[error("no such recovery block")]
    NoRecovery,
    #[error("the read reaches past the recovery payload")]
    PastRecovery,
    #[error("the namespace could not read the volume")]
    VolumeUnread,
}

// The piece a sweep reads at a time when it holds nothing whole, the least
// a copy reads at a time, and the most a recovery read asks of a volume.
const CHUNK: u64 = 1 << 20;

// Where a recovery packet's payload starts: past its header and exponent.
const PAYLOAD: usize = HEADER_SIZE + 4;

// What one set's repair came to.
#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub(super) struct SetRepair {
    pub(super) outcome: RepairOutcome,
    // Damaged slices it found, for the recovery it asks for while waiting.
    pub(super) damaged: u64,
    // It read member bytes back to rule: what the grid proved was not
    // enough. A clean ruling without a read is the grid's alone.
    #[serde(default)]
    pub(super) read: bool,
    // The recovery blocks it must hold before it is tried again: as many as
    // the slices it found damaged, and more than it held.
    pub(super) needed: u64,
}

impl SetRepair {
    // Waiting on a description, not on blocks.
    pub(super) fn waiting() -> Self {
        Self {
            outcome: RepairOutcome::Waiting,
            damaged: 0,
            read: false,
            needed: 0,
        }
    }

    pub(super) fn unread() -> Self {
        Self {
            outcome: RepairOutcome::Unread,
            damaged: 0,
            read: false,
            needed: 0,
        }
    }

    fn clean(read: bool) -> Self {
        Self {
            outcome: RepairOutcome::Clean,
            damaged: 0,
            read,
            needed: 0,
        }
    }
}

// A described file no member is bound to may be an unnamed member its
// front could not name: the first whose slice reads back as the file's is
// it, and the repair mends it in place, front and all, so the bind after
// names it. A described file no post carries is announced by the namespace
// before the repair, so it is a member here with every slice missing, and
// the rebuild writes it whole.
#[cfg(test)]
thread_local! {
    // What the last repair on this thread kept and handed par2-rs to
    // rebuild in.
    static HANDED: std::cell::Cell<Option<(usize, usize)>> = const { std::cell::Cell::new(None) };
    // How the last repair on this thread rebuilt: by columns, with the
    // writes and source slice reads it made, or `None` by whole slices.
    pub(super) static COLUMNS: std::cell::Cell<Option<(u32, u32)>> = const { std::cell::Cell::new(None) };
    // Rebuild whole slices only, for comparing the two.
    pub(super) static WHOLE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    // Column repairs the last repair on this thread ran, whatever came of them.
    pub(super) static TRIED: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    // Members the last repair on this thread checked side by side.
    pub(super) static SIDE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    // The workers the last check on this thread spread over.
    pub(super) static WORKERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    // Slices read back and checked by their MD5 on this thread.
    pub(super) static MD5_SLICES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Whether a test asked for whole-slice repair only.
#[cfg(test)]
fn whole_only() -> bool {
    WHOLE.with(Cell::get)
}

#[cfg(not(test))]
fn whole_only() -> bool {
    false
}

// What the members' articles ruled of their slices as they were decoded,
// for the set `key`.
#[derive(Clone, Copy)]
pub(super) struct Decoded<'a> {
    hashers: &'a Hashers,
    key: [u8; 16],
}

impl<'a> Decoded<'a> {
    pub(super) fn of(hashers: &'a Hashers, key: [u8; 16]) -> Self {
        Self { hashers, key }
    }

    fn ruled(self, member: MemberId) -> Option<&'a Ruled> {
        self.hashers.ruled(&self.key, member)
    }
}

// The slice verdicts of `file`, bound to `member`: the checksums', with what
// decoding ruled over them, and whether that proves every slice intact.
fn verdicts_of(
    evidence: &Evidence,
    decoded: Option<Decoded<'_>>,
    member: MemberId,
) -> (Vec<SliceVerdict>, bool) {
    let mut verdicts: Vec<SliceVerdict> = evidence.vetoed().collect();
    match decoded.and_then(|decoded| decoded.ruled(member)) {
        Some(ruled) => {
            ruled.over(&mut verdicts);
            let proven = evidence.exact
                && verdicts
                    .iter()
                    .all(|verdict| *verdict == SliceVerdict::Intact);
            (verdicts, proven)
        }
        None => (verdicts, evidence.is_proven()),
    }
}

pub(super) fn repair_set(
    (state, decoded): (&mut SetState, Option<Decoded<'_>>),
    grid: &Grid,
    coming: u64,
    memory_limit: usize,
    storage: Storage,
    access: &mut dyn MemberAccess,
    narrow: &crate::verify_pool::Narrow,
) -> SetRepair {
    let mut read = false;
    let began = std::time::Instant::now();
    for (file, member) in known_by_slices(state, access, &mut read) {
        state.know(file, member);
    }
    let bound = began.elapsed();
    let Some(index) = state.usable() else {
        return SetRepair::clean(read);
    };
    let slice_size = index.slice_size;
    // The slices the bytes proved bad, which a repair that cannot rebuild
    // them reports to the namespace, so the members' coverage says what the
    // set found: damage only the set's checksums can see arrived marked
    // clean.
    let mut proven = Vec::new();
    // The limit holds everything the repair does. The slices the
    // verification keeps take at most half of it; the check works in the
    // rest beside them, and par2-rs rebuilds in what the kept slices leave:
    // a smaller working area costs it more passes over every source slice,
    // never more memory than was granted.
    let mut kept = Kept::new(memory_limit / 2);
    let checking = memory_limit - kept.limit;
    let began = std::time::Instant::now();
    let mut side_by_side = check_side_by_side(
        index,
        (state, decoded),
        grid,
        (storage, checking),
        access,
        &mut kept,
        narrow,
    );
    let mut validity: Vec<(FileId, Vec<bool>)> = index
        .recovery_file_ids
        .iter()
        .map(|file| {
            let mut reading = Reading {
                access: &mut *access,
                read: &mut read,
                proven: &mut proven,
                kept: &mut kept,
                storage,
                checking,
                checked: &mut side_by_side,
                narrow,
                decoded,
                blake3: state.blake3().map(|index| &**index),
            };
            (
                *file,
                slice_validity(index, state, grid, *file, &mut reading),
            )
        })
        .collect();
    let verified = began.elapsed();
    // Every slice of a bound member that is not valid is written, copied or
    // rebuilt, so that many slices is what this repair writes: once into
    // its staged output, and once more into the member while the staged
    // output still stands, since a missing slice is a hole in the member.
    let writes = validity
        .iter()
        .filter(|(file, _)| state.members().contains_key(file))
        .map(|(_, valid)| valid.iter().filter(|valid| !**valid).count() as u64)
        .sum::<u64>();
    if writes > 0 {
        access.will_write(writes.saturating_mul(slice_size).saturating_mul(2));
    }
    // What the kept slices leave of the limit is the copies' to read in, and
    // once they are done, par2-rs's to rebuild in.
    let working = memory_limit.saturating_sub(kept.bytes);
    #[cfg(test)]
    HANDED.with(|handed| handed.set(Some((kept.bytes, working))));
    let mut donors = BTreeMap::new();
    let began = std::time::Instant::now();
    let copied = copy_held(state, index, &mut validity, working, access, &mut donors);
    let copying = began.elapsed();
    proven.retain(|(member, range)| {
        !copied.iter().any(|(into, slice)| {
            into == member && slice.start <= range.start && range.end <= slice.end
        })
    });
    let invalid = |valid: &Vec<bool>| valid.iter().filter(|valid| !**valid).count() as u64;
    // Only damage in a bound member starts a repair; a described file no
    // member is bound to yet is missing in the arithmetic of one that does.
    let own: u64 = validity
        .iter()
        .filter(|(file, _)| state.members().contains_key(file))
        .map(|(_, valid)| invalid(valid))
        .sum();
    if own == 0 {
        return match copied.len() as u64 {
            0 => SetRepair::clean(read),
            slices => SetRepair {
                outcome: RepairOutcome::Repaired { slices },
                damaged: 0,
                read: true,
                needed: 0,
            },
        };
    }
    let damaged: u64 = validity.iter().map(|(_, valid)| invalid(valid)).sum();
    let Some(index) = state.usable() else {
        return SetRepair::clean(read);
    };
    let mut set = Par2FileSet {
        recovery_slices: BTreeMap::new(),
        ..index.clone()
    };
    let members: BTreeMap<FileId, MemberId> = state.members().clone();
    let options = RepairOptions {
        memory_limit: Some(working),
        ..Default::default()
    };
    let mut spending = std::time::Duration::ZERO;
    let mut planning = std::time::Duration::ZERO;
    let mut told = false;
    #[cfg(test)]
    COLUMNS.with(|columns| columns.set(None));
    #[cfg(test)]
    TRIED.with(|tried| tried.set(0));
    // The damage located to the bytes the articles did not vouch for is
    // rebuilt by columns where that needs fewer blocks than the slices it
    // spans, or costs less than rebuilding them whole: par2-rs plans both
    // and says which. A column repair writes nothing unless every slice it
    // rebuilds checks, so one that cannot finish leaves the slices to the
    // whole-slice repair below.
    let damage = located_damage(&set, &members, grid, &validity);
    let column_need = column_repair_need(&set, &damage)
        .ok()
        .map(|need| u64::from(need.recovery_blocks))
        .filter(|need| *need > 0);
    let mut by_columns = column_need.filter(|_| !whole_only());
    let mut missed = false;
    while let Some(need) = by_columns.take() {
        let began = std::time::Instant::now();
        spend(state, &mut set, need, access);
        spending += began.elapsed();
        if (set.recovery_slices.len() as u64) < need {
            break;
        }
        let began = std::time::Instant::now();
        let planned = plan_column_repair(&set, &damage, Some(working));
        planning += began.elapsed();
        let plan = match planned {
            Ok(plan) => plan,
            Err(Par2Error::InsufficientRecoveryData { deficit, .. }) => {
                by_columns = Some(set.recovery_slices.len() as u64 + u64::from(deficit));
                continue;
            }
            Err(error) => {
                access.repair_error(
                    RepairOperation::PlanColumns,
                    &format!("{:02x?}", set.recovery_set_id),
                    &error,
                );
                break;
            }
        };
        // Whole slices only where the plan prices them no dearer and the
        // set holds a block for every damaged slice.
        if plan.cost_estimate(Some(working)).ordinary_cheaper
            && state.recovery.len() as u64 >= damaged
        {
            break;
        }
        if !told {
            told = true;
            access.planned(&[
                (RepairStep::Bind, bound),
                (RepairStep::Verify, verified),
                (RepairStep::Copy, copying),
                (RepairStep::Spend, spending),
                (RepairStep::Plan, planning),
            ]);
        }
        let mut files = Files {
            access: RefCell::new(&mut *access),
            members: &members,
            set: &set,
            donors: &donors,
            kept: &kept,
            recovery: &state.recovery,
            piece: RefCell::new(Vec::new()),
            unread: Cell::new(None),
        };
        #[cfg(test)]
        TRIED.with(|tried| tried.set(tried.get() + 1));
        let error = match execute_column_repair(&plan, &set, &mut files, &options) {
            Ok(_outcome) => {
                #[cfg(test)]
                COLUMNS.with(|columns| {
                    columns.set(Some((_outcome.writes, _outcome.source_slices_read)));
                });
                return SetRepair {
                    outcome: RepairOutcome::Repaired {
                        slices: damaged + copied.len() as u64,
                    },
                    damaged,
                    read,
                    needed: 0,
                };
            }
            Err(error) => error,
        };
        let unread = files.unread.take();
        access.repair_error(
            RepairOperation::ExecuteColumns,
            &format!("{:02x?}", set.recovery_set_id),
            &error,
        );
        // A block that did not read is forgotten and the columns planned
        // again from the rest; damage the map missed, or anything else,
        // goes to the whole-slice repair.
        if let Some(exponent) = unread {
            state.recovery.remove(&exponent);
            set.recovery_slices.remove(&exponent);
            by_columns = Some(need);
        } else {
            missed = true;
        }
    }
    // Short with every block it holds read, or with enough that would not
    // rebuild: another has to come before it is worth trying again. A
    // repair by columns may need fewer blocks than slices are damaged,
    // unless one has already failed on this damage.
    let needed = column_need
        .filter(|_| !missed)
        .unwrap_or(damaged)
        .min(damaged)
        .max(state.recovery.len() as u64 + 1);
    let short = |reachable: u64, access: &mut dyn MemberAccess| {
        if coming > 0 {
            return SetRepair {
                outcome: RepairOutcome::Waiting,
                damaged,
                read,
                needed,
            };
        }
        // Only the bytes of each slice no article vouched for are named, as
        // the damage is located for a repair by columns: naming the whole
        // slice would have the namespace say again bytes that arrived
        // vouched for, as unvouched, and a later repair, once another set
        // rebuilt what this one shares, could no longer locate the damage.
        let mut vouched = Vec::new();
        for &(member, range) in &proven {
            unvouched(grid, member, slice_size, range, &mut vouched, |bad| {
                access.found_damaged(member, bad);
            });
        }
        SetRepair {
            outcome: RepairOutcome::Impossible { damaged, reachable },
            damaged,
            read,
            needed,
        }
    };
    // As many blocks as slices are damaged, and more while those read do
    // not solve for them: not every choice of blocks does. A block whose
    // payload does not read while the repair spends it is forgotten, as one
    // that fails its check is, and the plan made again from the blocks
    // left: each time round there is one block fewer.
    let mut wanted = damaged;
    loop {
        let plan = loop {
            let began = std::time::Instant::now();
            spend(state, &mut set, wanted, access);
            spending += began.elapsed();
            let available = set.recovery_slices.len() as u64;
            if available < wanted {
                return short(available, access);
            }
            let began = std::time::Instant::now();
            let verification = verification(&set, &validity, damaged);
            let planned = plan_repair_with_memory_limit(&set, &verification, Some(working));
            planning += began.elapsed();
            match planned {
                Ok(plan) => break plan,
                Err(Par2Error::InsufficientRecoveryData { deficit, .. }) => {
                    wanted = available + u64::from(deficit);
                }
                Err(error) => {
                    access.repair_error(
                        RepairOperation::Plan,
                        &format!("{:02x?}", set.recovery_set_id),
                        &error,
                    );
                    return short(available, access);
                }
            }
        };
        if !told {
            told = true;
            access.planned(&[
                (RepairStep::Bind, bound),
                (RepairStep::Verify, verified),
                (RepairStep::Copy, copying),
                (RepairStep::Spend, spending),
                (RepairStep::Plan, planning),
            ]);
        }
        let mut files = Files {
            access: RefCell::new(&mut *access),
            members: &members,
            set: &set,
            donors: &donors,
            kept: &kept,
            recovery: &state.recovery,
            piece: RefCell::new(Vec::new()),
            unread: Cell::new(None),
        };
        let Err(error) = execute_repair_with_options(&plan, &set, &mut files, &options) else {
            break;
        };
        let unread = files.unread.take();
        access.repair_error(
            RepairOperation::Execute,
            &format!("{:02x?}", set.recovery_set_id),
            &error,
        );
        let Some(exponent) = unread else {
            return short(set.recovery_slices.len() as u64, access);
        };
        state.recovery.remove(&exponent);
        set.recovery_slices.remove(&exponent);
    }
    SetRepair {
        outcome: RepairOutcome::Repaired {
            slices: damaged + copied.len() as u64,
        },
        damaged,
        read,
        needed,
    }
}

// A slice is its bytes: an invalid slice of a bound member whose checksums
// an intact slice of the set shares is those bytes, copied from it, and
// needs no recovery block. Each is marked valid, and its member range
// returned. Equal checksums are equal bytes once padded to the slice size,
// so a copy longer than the slice it fills ends in that padding. A copy
// reads in pieces of what the kept slices leave of the limit.
fn copy_held(
    state: &SetState,
    index: &Par2FileSet,
    validity: &mut [(FileId, Vec<bool>)],
    working: usize,
    access: &mut dyn MemberAccess,
    donors: &mut BTreeMap<(FileId, u64), (MemberId, ByteRange)>,
) -> Vec<(MemberId, ByteRange)> {
    let intact = |validity: &[(FileId, Vec<bool>)], file: FileId, slice: u64| {
        validity
            .iter()
            .find(|(described, _)| *described == file)
            .and_then(|(_, valid)| valid.get(slice as usize).copied())
            .unwrap_or(false)
    };
    let held: Vec<(usize, u64, FileId, u64)> = validity
        .iter()
        .enumerate()
        .filter(|(_, (file, _))| state.members().contains_key(file))
        .flat_map(|(at, (file, valid))| {
            valid
                .iter()
                .enumerate()
                .filter(|(_, valid)| !**valid)
                .map(move |(slice, _)| (at, *file, slice as u64))
        })
        .filter_map(|(at, file, slice)| {
            let &(from, from_slice) = state
                .alike(file, slice)
                .iter()
                .find(|&&(other, other_slice)| intact(validity, other, other_slice))?;
            Some((at, slice, from, from_slice))
        })
        .collect();
    let mut copied = Vec::new();
    let mut buffer = Vec::new();
    let piece = (working as u64).max(CHUNK);
    for (at, slice, from, from_slice) in held {
        let file = validity[at].0;
        let (Some(&into), Some(&holder), Some(target), Some(source)) = (
            state.members().get(&file),
            state.members().get(&from),
            described_slice(index, file, slice),
            described_slice(index, from, from_slice),
        ) else {
            continue;
        };
        if !copy_slice(access, (holder, source), (into, target), piece, &mut buffer) {
            continue;
        }
        validity[at].1[slice as usize] = true;
        // The destination remains staged until acknowledgment. Keep the
        // original verified source for any later Reed-Solomon reads.
        donors.insert((file, slice), (holder, source));
        copied.push((into, target));
    }
    copied
}

// Copy the source range over the target range, a piece of at most `piece`
// bytes at a time: the source's bytes, then zeros to the target's length,
// cut at its end. A slice no longer than a piece is one read and one write.
// Every byte of the source is read, as a copy taken whole reads them, and
// the copy fails when any piece does not read; the pieces before it are
// written by then.
fn copy_slice(
    access: &mut dyn MemberAccess,
    (holder, source): (MemberId, ByteRange),
    (into, target): (MemberId, ByteRange),
    piece: u64,
    buffer: &mut Vec<u8>,
) -> bool {
    let piece = piece.max(1);
    let span = source.len().max(target.len());
    let mut at = 0;
    while at < span {
        let end = (at + piece).min(span);
        buffer.clear();
        let from = ByteRange::new(
            source.start + at.min(source.len()),
            source.start + end.min(source.len()),
        );
        if !from.is_empty()
            && (!access.read(holder, from, buffer) || buffer.len() as u64 != from.len())
        {
            return false;
        }
        if at < target.len() {
            buffer.resize((end.min(target.len()) - at) as usize, 0);
            access.write_repaired(into, target.start + at, buffer);
        }
        at = end;
    }
    true
}

// One slice's share of the described file.
fn described_slice(index: &Par2FileSet, file: FileId, slice: u64) -> Option<ByteRange> {
    let described = index.file_description(&file)?.length;
    let start = slice * index.slice_size;
    let end = (start + index.slice_size).min(described);
    (start < end).then(|| ByteRange::new(start, end))
}

// Which slices of a described file are good, reading back only the ones the
// evidence did not settle; `read` says one was. The member range of each
// slice its bytes proved bad, by the evidence or the read, goes in `proven`;
// one that could not be read is not proven anything. A file the set carries
// no slice checksums for is checked whole, against the hash its description
// carries: every slice is good when it matches, and none is known good
// otherwise, so the set rebuilds them all. What the reads prove good is
// kept for the repair to take as its input.
//
// The slices left to read are checked by par2-rs, told which the evidence
// proved intact, so it reads only the rest, hashing as the set's own index
// says to. A slice the evidence proved damaged stays damaged and is never
// read.
fn slice_validity(
    index: &Par2FileSet,
    state: &SetState,
    grid: &Grid,
    file: FileId,
    reading: &mut Reading<'_>,
) -> Vec<bool> {
    let Reading {
        access,
        read,
        proven,
        kept,
        storage,
        checking,
        checked,
        narrow,
        decoded,
        blake3,
    } = reading;
    let count = index.file_description(&file).map_or(0, |description| {
        index.slice_count_for_file(description.length)
    }) as usize;
    let Some(member) = state.members().get(&file).copied() else {
        return vec![false; count];
    };
    if index.file_checksums(&file).is_none() {
        **read = true;
        let whole = whole_file_matches(index, file, member, *access, kept);
        if whole == Some(false)
            && let Some(described) = index.file_description(&file).map(|d| d.length)
            && described > 0
        {
            proven.push((member, ByteRange::new(0, described)));
        }
        return vec![whole == Some(true); count];
    }
    let evidence = Evidence::of(
        grid,
        index,
        state.whole(file),
        file,
        member,
        access.length(member),
    );
    let (verdicts, intact) = verdicts_of(&evidence, *decoded, member);
    if intact {
        return vec![true; count];
    }
    let checked = if let Some(found) = checked.remove(&file) {
        found
    } else if index
        .file_checksums(&file)
        .is_some_and(|checksums| checksums.len() == count)
    {
        check_slices(
            index,
            (file, *blake3),
            member,
            &verdicts,
            (*storage, *checking, narrow),
            *access,
            kept,
        )
    } else {
        // A file short of a checksum for every slice is read a slice at a
        // time: those without one cannot be proven either way.
        one_slice_at_a_time(index, (file, *blake3), member, &verdicts, *access, kept)
    };
    if (0..count).any(|slice| {
        !matches!(
            verdicts.get(slice),
            Some(SliceVerdict::Intact | SliceVerdict::Damaged)
        )
    }) {
        **read = true;
    }
    checked
        .into_iter()
        .enumerate()
        .map(|(slice, good)| {
            if good == Some(false)
                && let Some(range) = slice_range(index, file, slice, access.length(member))
            {
                proven.push((member, range));
            }
            good == Some(true)
        })
        .collect()
}

// Each described file no member is bound to that an unnamed member holds a
// slice of, to the first that does: the repair knows it by its content. What
// no slice named has no intact byte to say what it is, so it is what is
// left once nothing still to come can be it: longest file first, each takes
// the unnamed member it fits most tightly, and the repair makes every byte
// of it over.
fn known_by_slices(
    state: &SetState,
    access: &mut dyn MemberAccess,
    read: &mut bool,
) -> Vec<(FileId, MemberId)> {
    let Some(index) = state.usable() else {
        return Vec::new();
    };
    let mut unnamed = state.unnamed().to_vec();
    let mut known = Vec::new();
    for file in &index.recovery_file_ids {
        if !state.members().contains_key(file)
            && let Some(at) = unnamed.iter().position(|&candidate| {
                let blake3 = state.blake3().map(|index| &**index);
                holds_slice_of((index, blake3), *file, candidate, access, read)
            })
        {
            known.push((*file, unnamed.swap_remove(at).0));
        }
    }
    if unnamed.is_empty() {
        return known;
    }
    let taken: BTreeSet<FileId> = known.iter().map(|(file, _)| *file).collect();
    let free: Vec<(FileId, u64)> = index
        .recovery_file_ids
        .iter()
        .filter(|file| !state.members().contains_key(file) && !taken.contains(file))
        .filter_map(|file| Some((*file, index.file_description(file)?.length)))
        .collect();
    let mut work = 0;
    known.extend(by_elimination(&free, unnamed, &mut work));
    known
}

// Whether the member, as long as the described file, holds one of its
// slices: read back in order until one checks, so `read` says one was.
fn holds_slice_of(
    (index, blake3): (&Par2FileSet, Option<&par2_rs::Blake3Index>),
    file: FileId,
    (member, length): (MemberId, Length),
    access: &mut dyn MemberAccess,
    read: &mut bool,
) -> bool {
    let mut buffer = Vec::new();
    index
        .file_description(&file)
        .filter(|description| length == Length::Exact(description.length))
        .is_some_and(|description| {
            (0..index.slice_count_for_file(description.length) as usize).any(|slice| {
                *read = true;
                read_slice((index, blake3), file, member, slice, access, &mut buffer) == Some(true)
            })
        })
}

// The member range of one slice: its share of the described file, as far
// as the member reaches.
fn slice_range(
    index: &Par2FileSet,
    file: FileId,
    slice: usize,
    length: Option<u64>,
) -> Option<ByteRange> {
    let described = index.file_description(&file)?.length;
    let start = slice as u64 * index.slice_size;
    let end = (start + index.slice_size).min(described).min(length?);
    (start < end).then(|| ByteRange::new(start, end))
}

// Read the member back whole and check it against the described file's
// hash: `None` when it is not the described length or could not be read,
// so nothing is proven of it. The sweep is the repair's input too: its
// slices are kept as it reads them, and let go again unless it matches.
fn whole_file_matches(
    index: &Par2FileSet,
    file: FileId,
    member: MemberId,
    access: &mut dyn MemberAccess,
    kept: &mut Kept,
) -> Option<bool> {
    let description = index.file_description(&file)?;
    if access.length(member) != Some(description.length) {
        return None;
    }
    let slice = index.slice_size.max(1);
    // A slice the store cannot hold is not kept, so the sweep need not read
    // whole slices: it reads a bounded chunk at a time and keeps nothing.
    let keeping = slice <= kept.limit as u64;
    let chunk = if keeping {
        (CHUNK / slice).max(1) * slice
    } else {
        CHUNK
    };
    let mut hasher = FileHashState::new();
    let mut buffer = Vec::new();
    let mut at = 0;
    while at < description.length {
        let end = (at + chunk).min(description.length);
        buffer.clear();
        if !access.read(member, ByteRange::new(at, end), &mut buffer)
            || buffer.len() as u64 != end - at
        {
            kept.forget(file);
            return None;
        }
        hasher.update(&buffer);
        if keeping {
            for (step, piece) in buffer.chunks(slice as usize).enumerate() {
                kept.keep(file, at / slice + step as u64, piece.to_vec());
            }
        }
        at = end;
    }
    let matches = hasher.finalize() == description.hash_full;
    if !matches {
        kept.forget(file);
    }
    Some(matches)
}

// Where a set's verification reads, and what it leaves for the repair.
struct Reading<'a> {
    access: &'a mut dyn MemberAccess,
    read: &'a mut bool,
    proven: &'a mut Vec<(MemberId, ByteRange)>,
    kept: &'a mut Kept,
    // What the members sit on, which says how par2-rs reads them.
    storage: Storage,
    // The memory a check may work in beside what is kept: the limit less
    // the most the kept slices may hold.
    checking: usize,
    // What a check of the members side by side already found, by file.
    checked: &'a mut BTreeMap<FileId, Vec<Option<bool>>>,
    // The job's pool for checks narrower than the pool the repair runs in.
    narrow: &'a crate::verify_pool::Narrow,
    // What decoding ruled of the members' slices.
    decoded: Option<Decoded<'a>>,
    // The set's authenticated BLAKE3 index, which checks a slice read back
    // in place of its MD5.
    blake3: Option<&'a par2_rs::Blake3Index>,
}

// The slices the verification read back and proved good, by file and
// index, for the repair to take as its input instead of reading them again:
// on an encrypted store every read enciphers its bytes again. At most
// `limit` bytes, half the repair's memory limit: past it the earliest kept go
// first, and the repair reads those again. A slice proved bad is never
// kept, and nothing is kept past one set's repair.
struct Kept {
    slices: BTreeMap<(FileId, u64), Vec<u8>>,
    order: VecDeque<(FileId, u64)>,
    bytes: usize,
    limit: usize,
}

impl Kept {
    fn new(limit: usize) -> Self {
        Self {
            slices: BTreeMap::new(),
            order: VecDeque::new(),
            bytes: 0,
            limit,
        }
    }

    fn keep(&mut self, file: FileId, slice: u64, bytes: Vec<u8>) {
        if bytes.len() > self.limit {
            return;
        }
        while self.bytes + bytes.len() > self.limit
            && let Some(earliest) = self.order.pop_front()
        {
            self.bytes -= self.slices.remove(&earliest).map_or(0, |gone| gone.len());
        }
        self.bytes += bytes.len();
        if let Some(was) = self.slices.insert((file, slice), bytes) {
            self.bytes -= was.len();
        } else {
            self.order.push_back((file, slice));
        }
    }

    // Every slice of `file` let go: it was not proved after all.
    fn forget(&mut self, file: FileId) {
        let gone: Vec<(FileId, u64)> = self
            .slices
            .range((file, 0)..=(file, u64::MAX))
            .map(|(key, _)| *key)
            .collect();
        for key in gone {
            self.bytes -= self.slices.remove(&key).map_or(0, |bytes| bytes.len());
        }
        self.order.retain(|(of, _)| *of != file);
    }

    fn get(&self, file: FileId, slice: u64) -> Option<&[u8]> {
        self.slices.get(&(file, slice)).map(Vec::as_slice)
    }
}

// Read one slice back and check it: against the set's authenticated BLAKE3
// index when it has one, otherwise against both of its checksums. `None`
// when it could not be read, so nothing is proven of it.
fn read_slice(
    (index, blake3): (&Par2FileSet, Option<&par2_rs::Blake3Index>),
    file: FileId,
    member: MemberId,
    slice: usize,
    access: &mut dyn MemberAccess,
    buffer: &mut Vec<u8>,
) -> Option<bool> {
    let description = index.file_description(&file)?;
    let expected = index
        .file_checksums(&file)
        .and_then(|checksums| checksums.get(slice))?;
    let block = index.slice_size;
    let start = slice as u64 * block;
    let end = (start + block).min(description.length);
    if access.length(member).is_none_or(|length| length < end) {
        return None;
    }
    buffer.clear();
    if !access.read(member, ByteRange::new(start, end), buffer)
        || buffer.len() as u64 != end - start
    {
        return None;
    }
    // A BLAKE3 match proves the slice. A mismatch is no verdict by itself:
    // the slice checksums rule it.
    if blake3.is_some_and(|blake3| blake3.slice_matches(&file, slice, buffer)) {
        return Some(true);
    }
    #[cfg(test)]
    MD5_SLICES.with(|count| count.set(count.get() + 1));
    let mut state = SliceChecksumState::new();
    state.update(buffer);
    let (crc32, md5) = state.finalize(Some(block));
    Some(crc32 == expected.crc32 && md5 == expected.md5)
}

// The most one par2-rs 0.15 verify worker stages at once: a lane batch where
// some of the file's slices are attested, a span where none is. par2-rs
// takes no limit for it, so the check counts it here and charges it to the
// repair's memory.
const STAGED_ATTESTED: usize = 4 << 20;
const STAGED_SPANS: usize = 16 << 20;

// How the open slices of a member are checked inside `room` bytes, and what
// is left of it to hold the slices read for the repair to keep.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    // par2-rs across `workers` workers, each staging its own batch: the
    // pool's, or as many of them as the room holds the staging of.
    SideBySide { capture: usize, workers: usize },
    // par2-rs on this thread, read through the namespace, which copies what
    // it stages once more.
    InOrder { capture: usize },
    // A slice read and hashed at a time, here, kept as the store holds it.
    SliceAtATime,
}

// What par2-rs stages takes at most half of `room`, a quarter of the
// repair's grant; what it reads is held in the rest. Side by side on as
// many of the `width` workers of the pool as that half holds the staging
// of, when it holds two or more; in order when it holds one worker's, a
// slice at a time when not even that.
fn check_shape(room: usize, width: usize, attested: bool) -> Shape {
    let staged = if attested {
        STAGED_ATTESTED
    } else {
        STAGED_SPANS
    };
    let workers = crate::verify_pool::workers((room / 2) as u64, staged as u64, width);
    let side = workers.saturating_mul(staged);
    if workers > 1 && side <= room / 2 {
        return Shape::SideBySide {
            capture: room - side,
            workers,
        };
    }
    let order = 2 * staged;
    if order <= room / 2 {
        return Shape::InOrder {
            capture: room - order,
        };
    }
    Shape::SliceAtATime
}

// Each slice of `file` the verdicts left open read back and checked alone,
// one buffer at a time; what checks good is kept as far as the store holds
// it.
fn one_slice_at_a_time(
    index: &Par2FileSet,
    (file, blake3): (FileId, Option<&par2_rs::Blake3Index>),
    member: MemberId,
    verdicts: &[SliceVerdict],
    access: &mut dyn MemberAccess,
    kept: &mut Kept,
) -> Vec<Option<bool>> {
    let count = index.file_description(&file).map_or(0, |description| {
        index.slice_count_for_file(description.length)
    }) as usize;
    let mut buffer = Vec::new();
    (0..count)
        .map(|slice| match verdicts.get(slice) {
            Some(SliceVerdict::Intact) => Some(true),
            Some(SliceVerdict::Damaged) => Some(false),
            _ => {
                let good = read_slice((index, blake3), file, member, slice, access, &mut buffer);
                if good == Some(true) {
                    kept.keep(file, slice as u64, std::mem::take(&mut buffer));
                }
                good
            }
        })
        .collect()
}

// A file's slices as its verdicts left them: the intact and the damaged
// settled, and the runs of the rest open to a check.
struct Open {
    file: FileId,
    member: MemberId,
    length: u64,
    size: u64,
    intact: Vec<bool>,
    damaged: Vec<bool>,
    runs: Vec<ByteRange>,
}

impl Open {
    fn of(
        index: &Par2FileSet,
        file: FileId,
        member: MemberId,
        verdicts: &[SliceVerdict],
    ) -> Option<Self> {
        let length = index.file_description(&file)?.length;
        let size = index.slice_size.max(1);
        let count = index.slice_count_for_file(length) as usize;
        let intact: Vec<bool> = (0..count)
            .map(|slice| matches!(verdicts.get(slice), Some(SliceVerdict::Intact)))
            .collect();
        let damaged: Vec<bool> = (0..count)
            .map(|slice| matches!(verdicts.get(slice), Some(SliceVerdict::Damaged)))
            .collect();
        let mut runs: Vec<ByteRange> = Vec::new();
        for slice in (0..count).filter(|&slice| !intact[slice] && !damaged[slice]) {
            let range =
                ByteRange::new(slice as u64 * size, ((slice as u64 + 1) * size).min(length));
            match runs.last_mut() {
                Some(last) if last.end == range.start => last.end = range.end,
                _ => runs.push(range),
            }
        }
        Some(Self {
            file,
            member,
            length,
            size,
            intact,
            damaged,
            runs,
        })
    }

    fn settled(&self, slice: usize) -> Option<bool> {
        if self.intact[slice] {
            Some(true)
        } else if self.damaged[slice] {
            Some(false)
        } else {
            None
        }
    }

    fn attested(&self) -> bool {
        self.intact.contains(&true)
    }

    // Per slice, whether it is good once par2-rs found the open ones `valid`:
    // `None` for one a read failed on. The good ones read whole are kept.
    fn conclude(
        &self,
        valid: Option<Vec<bool>>,
        failed: &[ByteRange],
        captured: &mut Kept,
        kept: &mut Kept,
    ) -> Vec<Option<bool>> {
        let count = self.intact.len();
        let valid = valid.filter(|valid| valid.len() == count);
        let failed = merged(failed);
        (0..count)
            .map(|slice| {
                if let Some(settled) = self.settled(slice) {
                    return Some(settled);
                }
                let start = slice as u64 * self.size;
                let range = ByteRange::new(start, (start + self.size).min(self.length));
                if touches(&failed, range) {
                    return None;
                }
                let good = valid.as_ref()?[slice];
                if good && let Some(bytes) = captured.slices.remove(&(self.file, slice as u64)) {
                    kept.keep(self.file, slice as u64, bytes);
                }
                Some(good)
            })
            .collect()
    }
}

// `ranges` in order with those that overlap or touch joined, the empty ones
// left out: a member's failed reads, one a slice, made ready for `touches`.
pub(super) fn merged(ranges: &[ByteRange]) -> Vec<ByteRange> {
    let mut sorted: Vec<ByteRange> = ranges
        .iter()
        .copied()
        .filter(|range| range.start < range.end)
        .collect();
    sorted.sort_unstable_by_key(|range| (range.start, range.end));
    let mut joined: Vec<ByteRange> = Vec::with_capacity(sorted.len());
    for range in sorted {
        match joined.last_mut() {
            Some(last) if range.start <= last.end => last.end = last.end.max(range.end),
            _ => joined.push(range),
        }
    }
    joined
}

// Whether `range` shares a byte with one of `merged`'s ranges, found without
// walking them: every slice of a member is asked about.
fn touches(merged: &[ByteRange], range: ByteRange) -> bool {
    let at = merged.partition_point(|gone| gone.end <= range.start);
    merged
        .get(at)
        .is_some_and(|gone| gone.intersect(range).is_some())
}

// Each part of `within` one of `merged`'s ranges covers, in order, found
// without walking them: every refused slice of a member is asked about.
pub(super) fn covered(merged: &[ByteRange], within: ByteRange, mut each: impl FnMut(ByteRange)) {
    let from = merged.partition_point(|range| range.end <= within.start);
    for range in &merged[from..] {
        if range.start >= within.end {
            break;
        }
        if let Some(part) = range.intersect(within).filter(|part| !part.is_empty()) {
            each(part);
        }
    }
}

// How par2-rs reads a member on `storage`: ahead, in order, on a spinning
// disk; at its positions, from several threads at once, anywhere else, and
// where the kind is not known.
fn read_strategy(storage: Storage) -> ReadStrategy {
    match storage {
        Storage::Rotating => ReadStrategy::prefetch(),
        _ => ReadStrategy::positioned(),
    }
}

// Check the slices of `file` its verdicts left open, through par2-rs: per
// slice, whether it is good, or `None` for one that could not be read, which
// proves nothing. The intact slices are attested to par2-rs and not read; the
// damaged ones stay damaged and are not read either: par2-rs is handed zeros
// for them, and its verdict on them is set aside. A member whose open slices
// all arrived is lent as a shared handle and read from the threads of the
// pool the repair runs in, in file order by one reader at a time on rotating
// storage; any other is read through the namespace, in order. Open slices
// read whole and found good are kept, as far as the store holds them. What
// par2-rs stages and what is held for keeping stay inside `room`: where the
// pool's staging does not fit, the check runs in order, and where one
// worker's does not, a slice at a time (`check_shape`).
fn check_slices(
    index: &Par2FileSet,
    (file, blake3): (FileId, Option<&par2_rs::Blake3Index>),
    member: MemberId,
    verdicts: &[SliceVerdict],
    (storage, room, narrow): (Storage, usize, &crate::verify_pool::Narrow),
    access: &mut dyn MemberAccess,
    kept: &mut Kept,
) -> Vec<Option<bool>> {
    let Some(open) = Open::of(index, file, member, verdicts) else {
        return Vec::new();
    };
    if open.runs.is_empty() {
        return (0..open.intact.len())
            .map(|slice| open.settled(slice))
            .collect();
    }
    let attested = open.attested();
    let mut shape = check_shape(room, crate::verify_pool::width(), attested);
    #[cfg(test)]
    if let Shape::SideBySide { workers, .. } = shape {
        WORKERS.with(|chosen| chosen.set(workers));
    }
    let shared = match shape {
        Shape::SideBySide { .. } => access.shared(member, &open.runs),
        _ => None,
    };
    if shared.is_none() && matches!(shape, Shape::SideBySide { .. }) {
        shape = check_shape(room, 1, attested);
    }
    let (capture, workers) = match shape {
        Shape::SideBySide { capture, workers } => (capture, workers),
        Shape::InOrder { capture } => (capture, 1),
        Shape::SliceAtATime => {
            return one_slice_at_a_time(index, (file, blake3), member, verdicts, access, kept);
        }
    };
    let mut options = VerifyOptions::default();
    options.proven_slices = HashMap::from([(file, open.intact.clone())]);
    options.read_strategy = read_strategy(storage);
    let (length, size) = (open.length, open.size);
    let (result, failed, captured) = match shared {
        Some(handle) => {
            let checking = Checking::new(file, length, size, &open.damaged, capture, handle);
            // On the pool's workers, or on this job's narrower pool when the
            // room holds fewer workers' staging than the pool has; in order
            // here when no such pool could be built.
            let result = narrow
                .install(workers, || {
                    verify_selected_file_ids_parallel_with_options(
                        index,
                        &checking,
                        &[file],
                        &options,
                    )
                })
                .unwrap_or_else(|| {
                    verify_selected_file_ids_with_options(index, &checking, &[file], &options)
                });
            (result, checking.failed, checking.captured)
        }
        None => {
            let through = Through {
                access: RefCell::new(access),
                member,
                buffer: RefCell::default(),
            };
            let checking = Checking::new(file, length, size, &open.damaged, capture, through);
            let result = verify_selected_file_ids_with_options(index, &checking, &[file], &options);
            (result, checking.failed, checking.captured)
        }
    };
    let failed = failed.into_inner().unwrap_or_else(PoisonError::into_inner);
    let mut captured = captured
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner);
    let valid = result
        .files
        .into_iter()
        .find(|verified| verified.file_id == file)
        .map(|verified| verified.valid_slices);
    open.conclude(valid, &failed, &mut captured, kept)
}

// On flash, inside a pool of more than one thread, the members of the set
// whose open slices all arrived are checked side by side: par2-rs takes a
// file to a worker, each read through the handle the namespace lent, as
// many at once as the pool has threads and `room` holds their staging. Per
// file, what `check_slices` would find; a file left out is checked on its
// own as before. Every member's open slices are read once either way.
fn check_side_by_side(
    index: &Par2FileSet,
    (state, decoded): (&SetState, Option<Decoded<'_>>),
    grid: &Grid,
    (storage, room): (Storage, usize),
    access: &mut dyn MemberAccess,
    kept: &mut Kept,
    narrow: &crate::verify_pool::Narrow,
) -> BTreeMap<FileId, Vec<Option<bool>>> {
    let mut checked = BTreeMap::new();
    let width = crate::verify_pool::width();
    if storage != Storage::Flash || width < 2 {
        return checked;
    }
    let mut opens = Vec::new();
    for &file in &index.recovery_file_ids {
        let Some(member) = state.members().get(&file).copied() else {
            continue;
        };
        let count = index.file_description(&file).map_or(0, |description| {
            index.slice_count_for_file(description.length)
        }) as usize;
        if !index
            .file_checksums(&file)
            .is_some_and(|checksums| checksums.len() == count)
        {
            continue;
        }
        let evidence = Evidence::of(
            grid,
            index,
            state.whole(file),
            file,
            member,
            access.length(member),
        );
        let (verdicts, intact) = verdicts_of(&evidence, decoded, member);
        if intact {
            continue;
        }
        if let Some(open) = Open::of(index, file, member, &verdicts)
            && !open.runs.is_empty()
        {
            opens.push(open);
        }
    }
    let staged = if opens.iter().any(Open::attested) {
        STAGED_ATTESTED
    } else {
        STAGED_SPANS
    };
    // A worker to a member, as many as the room holds the staging of.
    let workers =
        crate::verify_pool::workers((room / 2) as u64, staged as u64, width.min(opens.len()));
    let side = workers.saturating_mul(staged);
    if opens.len() < 2 || workers < 2 || side > room / 2 {
        return checked;
    }
    // Only now is a handle asked for, so none is opened for nothing.
    let mut lent = Vec::with_capacity(opens.len());
    for open in opens {
        if let Some(handle) = access.shared(open.member, &open.runs) {
            lent.push((open, handle));
        }
    }
    if lent.is_empty() {
        return checked;
    }
    let capture = (room - side) / lent.len();
    let mut options = VerifyOptions::default();
    options.proven_slices = lent
        .iter()
        .map(|(open, _)| (open.file, open.intact.clone()))
        .collect();
    options.read_strategy = read_strategy(storage);
    let (opens, handles): (Vec<Open>, Vec<Box<dyn SharedRead>>) = lent.into_iter().unzip();
    let several = Several(
        opens
            .iter()
            .zip(handles)
            .map(|(open, handle)| {
                let checking = Checking::new(
                    open.file,
                    open.length,
                    open.size,
                    &open.damaged,
                    capture,
                    handle,
                );
                (open.file, checking)
            })
            .collect(),
    );
    let ids: Vec<FileId> = opens.iter().map(|open| open.file).collect();
    #[cfg(test)]
    {
        SIDE.with(|side| side.set(ids.len()));
        WORKERS.with(|chosen| chosen.set(workers));
    }
    // On the pool's workers, or on this job's narrower pool when the room
    // holds fewer workers' staging than the pool has; one member at a time
    // here when no such pool could be built.
    let result = narrow
        .install(workers, || {
            verify_selected_file_ids_parallel_with_options(index, &several, &ids, &options)
        })
        .unwrap_or_else(|| verify_selected_file_ids_with_options(index, &several, &ids, &options));
    let mut valid: HashMap<FileId, Vec<bool>> = result
        .files
        .into_iter()
        .map(|verified| (verified.file_id, verified.valid_slices))
        .collect();
    let Several(mut checkings) = several;
    for open in &opens {
        let Some(checking) = checkings.remove(&open.file) else {
            continue;
        };
        let failed = checking
            .failed
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        let mut captured = checking
            .captured
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        let verdict = open.conclude(valid.remove(&open.file), &failed, &mut captured, kept);
        checked.insert(open.file, verdict);
    }
    checked
}

// Several members' checks as one access, each file read through its own.
struct Several<'a>(BTreeMap<FileId, Checking<'a, Box<dyn SharedRead>>>);

impl Several<'_> {
    fn of(&self, file: &FileId) -> io::Result<&Checking<'_, Box<dyn SharedRead>>> {
        self.0
            .get(file)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, RepairIo::Unchecked))
    }
}

impl FileAccess for Several<'_> {
    fn read_file_range(&self, file: &FileId, offset: u64, len: u64) -> io::Result<Vec<u8>> {
        self.of(file)?.read_file_range(file, offset, len)
    }

    fn read_file_range_into(
        &self,
        file: &FileId,
        offset: u64,
        dst: &mut [u8],
    ) -> io::Result<usize> {
        self.of(file)?.read_file_range_into(file, offset, dst)
    }

    // Each file is read through its own checking access, by range.
    fn open_sequential_reader(&self, _file: &FileId) -> io::Result<Option<Box<dyn io::Read>>> {
        Ok(None)
    }

    fn open_range_reader(&self, _file: &FileId) -> io::Result<Option<Box<dyn FileRangeReader>>> {
        Ok(None)
    }

    fn positioned_reads(&self, file: &FileId) -> bool {
        self.of(file)
            .is_ok_and(|checking| checking.positioned_reads(file))
    }

    fn advise(&self, file: &FileId, offset: u64, len: u64) -> io::Result<bool> {
        self.of(file)?.advise(file, offset, len)
    }

    fn file_exists(&self, file: &FileId) -> bool {
        self.0.contains_key(file)
    }

    fn file_length(&self, file: &FileId) -> Option<u64> {
        self.of(file).ok()?.file_length(file)
    }

    fn read_file(&self, file: &FileId) -> io::Result<Vec<u8>> {
        self.of(file)?.read_file(file)
    }

    fn write_file_range(&mut self, _file: &FileId, _offset: u64, _data: &[u8]) -> io::Result<()> {
        Err(io::Error::other(RepairIo::CheckWrites))
    }

    fn read_recovery_range_into(
        &self,
        exponent: u32,
        _offset: u64,
        _dst: &mut [u8],
    ) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            RepairIo::CheckReadsRecovery { exponent },
        ))
    }
}

// Where `Checking` reads a member's bytes: a handle the namespace lent, from
// any thread, or the namespace itself, from this one.
trait ReadAt {
    fn read_at(&self, offset: u64, into: &mut [u8]) -> bool;
    // Whether it reads from several threads at once.
    fn positioned(&self) -> bool;
    // Ask the storage to start reading `len` bytes from `offset`, without
    // waiting; whether it was asked.
    fn advise(&self, offset: u64, len: u64) -> bool;
}

impl ReadAt for Box<dyn SharedRead> {
    fn read_at(&self, offset: u64, into: &mut [u8]) -> bool {
        (**self).read_at(offset, into)
    }

    fn positioned(&self) -> bool {
        true
    }

    fn advise(&self, offset: u64, len: u64) -> bool {
        (**self).advise(offset, len)
    }
}

struct Through<'a> {
    access: RefCell<&'a mut dyn MemberAccess>,
    member: MemberId,
    buffer: RefCell<Vec<u8>>,
}

impl ReadAt for Through<'_> {
    fn read_at(&self, offset: u64, into: &mut [u8]) -> bool {
        let mut buffer = self.buffer.borrow_mut();
        buffer.clear();
        let range = ByteRange::at(offset, into.len() as u64);
        let read = self
            .access
            .borrow_mut()
            .read(self.member, range, &mut buffer)
            && buffer.len() == into.len();
        if read {
            into.copy_from_slice(&buffer);
        }
        read
    }

    fn positioned(&self) -> bool {
        false
    }

    // par2-rs reads a member that does not read positioned in order, with
    // no advice.
    fn advise(&self, _offset: u64, _len: u64) -> bool {
        false
    }
}

// par2-rs's view of one member while its slices are checked: the described
// file, read through `reader`, with the damaged slices zeros that are never
// read. What did not read is noted, and what read as whole slices is held, at
// most as much as the store keeps, for the repair to keep if par2-rs finds it
// good.
struct Checking<'a, R> {
    file: FileId,
    length: u64,
    size: u64,
    damaged: &'a [bool],
    reader: R,
    failed: Mutex<Vec<ByteRange>>,
    captured: Mutex<Kept>,
}

impl<'a, R: ReadAt> Checking<'a, R> {
    fn new(
        file: FileId,
        length: u64,
        size: u64,
        damaged: &'a [bool],
        room: usize,
        reader: R,
    ) -> Self {
        Self {
            file,
            length,
            size,
            damaged,
            reader,
            failed: Mutex::default(),
            captured: Mutex::new(Kept::new(room)),
        }
    }

    fn damaged(&self, at: u64) -> bool {
        self.damaged
            .get((at / self.size) as usize)
            .copied()
            .unwrap_or(false)
    }

    // Fill `into` with the file's bytes from `offset`: a run of slices alike
    // at a time, the damaged as zeros. A run that does not read is read a
    // slice at a time, so each slice that does read is judged by its bytes;
    // one that does not is zeros, and noted.
    fn fill(&self, offset: u64, into: &mut [u8]) {
        let end = offset + into.len() as u64;
        let mut at = offset;
        while at < end {
            let damaged = self.damaged(at);
            let mut until = ((at / self.size + 1) * self.size).min(end);
            while until < end && self.damaged(until) == damaged {
                until = (until + self.size).min(end);
            }
            let piece = &mut into[(at - offset) as usize..(until - offset) as usize];
            if damaged {
                piece.fill(0);
            } else if self.reader.read_at(at, piece) {
                self.capture(at, piece);
            } else if (until - 1) / self.size > at / self.size {
                let mut from = at;
                while from < until {
                    let to = ((from / self.size + 1) * self.size).min(until);
                    let slice = &mut into[(from - offset) as usize..(to - offset) as usize];
                    if self.reader.read_at(from, slice) {
                        self.capture(from, slice);
                    } else {
                        slice.fill(0);
                        self.lost(ByteRange::new(from, to));
                    }
                    from = to;
                }
            } else {
                piece.fill(0);
                self.lost(ByteRange::new(at, until));
            }
            at = until;
        }
    }

    fn lost(&self, range: ByteRange) {
        self.failed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(range);
    }

    // Hold each whole slice `bytes` read, as the store keeps them: past its
    // bound the earliest held go first.
    fn capture(&self, offset: u64, bytes: &[u8]) {
        let end = offset + bytes.len() as u64;
        let mut start = offset.div_ceil(self.size) * self.size;
        while start < end {
            let stop = (start + self.size).min(self.length);
            if stop > end {
                return;
            }
            let whole = &bytes[(start - offset) as usize..(stop - offset) as usize];
            self.captured
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .keep(self.file, start / self.size, whole.to_vec());
            start = stop;
        }
    }
}

impl<R: ReadAt> FileAccess for Checking<'_, R> {
    fn read_file_range(&self, _file: &FileId, offset: u64, len: u64) -> io::Result<Vec<u8>> {
        let end = offset.saturating_add(len).min(self.length);
        let mut bytes = vec![0; end.saturating_sub(offset) as usize];
        self.fill(offset, &mut bytes);
        Ok(bytes)
    }

    fn read_file_range_into(
        &self,
        _file: &FileId,
        offset: u64,
        dst: &mut [u8],
    ) -> io::Result<usize> {
        let take = self.length.saturating_sub(offset).min(dst.len() as u64) as usize;
        self.fill(offset, &mut dst[..take]);
        Ok(take)
    }

    // The member is read by range, through the handle or the namespace.
    fn open_sequential_reader(&self, _file: &FileId) -> io::Result<Option<Box<dyn io::Read>>> {
        Ok(None)
    }

    fn open_range_reader(&self, _file: &FileId) -> io::Result<Option<Box<dyn FileRangeReader>>> {
        Ok(None)
    }

    fn positioned_reads(&self, _file: &FileId) -> bool {
        self.reader.positioned()
    }

    fn advise(&self, _file: &FileId, offset: u64, len: u64) -> io::Result<bool> {
        Ok(self
            .reader
            .advise(offset, len.min(self.length.saturating_sub(offset))))
    }

    fn file_exists(&self, _file: &FileId) -> bool {
        true
    }

    fn file_length(&self, _file: &FileId) -> Option<u64> {
        Some(self.length)
    }

    fn read_file(&self, _file: &FileId) -> io::Result<Vec<u8>> {
        Err(io::Error::other(RepairIo::CheckReadsMany))
    }

    fn write_file_range(&mut self, _file: &FileId, _offset: u64, _data: &[u8]) -> io::Result<()> {
        Err(io::Error::other(RepairIo::CheckWrites))
    }

    fn read_recovery_range_into(
        &self,
        exponent: u32,
        _offset: u64,
        _dst: &mut [u8],
    ) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            RepairIo::CheckReadsRecovery { exponent },
        ))
    }
}

// Check recovery packets again in the volumes, in exponent order, until
// `wanted` pass their hash, on from the last already checked. The scan
// checked it; the volume is read again here, so it is checked again. One
// that fails is forgotten. A packet is read a piece at a time and nothing
// of it is held: the repair reads its payload from the volume as it needs it.
//
// `set` is the set the repair solves, which the blocks spent join: a block
// is checked as par2-rs checks it for that set, by its packet hash or by the
// index the set carries.
fn spend(state: &mut SetState, set: &mut Par2FileSet, wanted: u64, access: &mut dyn MemberAccess) {
    let slice_size = set.slice_size;
    let mut bad = Vec::new();
    let mut buffer = Vec::new();
    let from = set
        .recovery_slices
        .last_key_value()
        .map_or(0, |(&exponent, _)| exponent + 1);
    for (&exponent, location) in state.recovery.range(from..) {
        if set.recovery_slices.len() as u64 >= wanted {
            break;
        }
        if recovery_passes(access, set, location, exponent, &mut buffer) {
            let data = RecoverySliceData::provided(slice_size as usize);
            set.recovery_slices
                .insert(exponent, RecoverySlice { exponent, data });
        } else {
            bad.push(exponent);
        }
    }
    for exponent in bad {
        state.recovery.remove(&exponent);
    }
}

// Whether the packet at `location` is still recovery block `exponent` of
// `set` with a payload of a slice: its header says so and the block passes
// par2-rs's check, its payload read a piece at a time.
fn recovery_passes(
    access: &mut dyn MemberAccess,
    set: &Par2FileSet,
    location: &Location,
    exponent: u32,
    buffer: &mut Vec<u8>,
) -> bool {
    let range = location.range;
    if range.len() != PAYLOAD as u64 + set.slice_size {
        return false;
    }
    let mut check = None;
    let mut at = range.start;
    while at < range.end {
        // A piece is never shorter than a header and an exponent, so the
        // first holds both.
        let end = (at + CHUNK).min(range.end);
        buffer.clear();
        if !access.read_volume(location.volume, ByteRange::new(at, end), buffer)
            || buffer.len() as u64 != end - at
        {
            return false;
        }
        let mut piece = &buffer[..];
        let check = match check.as_mut() {
            Some(check) => check,
            None => {
                let Some(header) = (piece[..MAGIC.len()] == MAGIC[..])
                    .then(|| PacketHeader::parse(piece, at).ok())
                    .flatten()
                else {
                    return false;
                };
                if header.length != range.len()
                    || !matches!(header.packet_type, PacketType::RecoverySlice)
                    || header.recovery_set_id != set.recovery_set_id
                    || piece[HEADER_SIZE..PAYLOAD] != exponent.to_le_bytes()
                {
                    return false;
                }
                piece = &piece[PAYLOAD..];
                check.insert(RecoveryBlockCheck::new(set, exponent, header.packet_hash))
            }
        };
        check.update(piece);
        at = end;
    }
    check.is_some_and(RecoveryBlockCheck::matches)
}

// The damage of every slice the verification left invalid, located as
// closely as the articles allow: in a bound member, the bytes of the slice
// no article's own checksum vouched for, or the whole slice when every
// byte of it was vouched for and it still failed; a file no member is bound
// to is missing whole. Bytes an article vouched for are on the member as
// they arrived, so naming the rest never under-reports what the articles
// know; damage they did not see, the column repair's own check finds.
fn located_damage(
    set: &Par2FileSet,
    members: &BTreeMap<FileId, MemberId>,
    grid: &Grid,
    validity: &[(FileId, Vec<bool>)],
) -> DamageMap {
    let size = set.slice_size;
    let mut damage = DamageMap::new();
    let mut vouched = Vec::new();
    for (file, valid) in validity {
        let Some(&member) = members.get(file) else {
            if valid.iter().any(|valid| !*valid) {
                damage.add_missing_file(*file);
            }
            continue;
        };
        let length = set
            .file_description(file)
            .map_or(0, |description| description.length);
        for slice in (0..valid.len()).filter(|slice| !valid[*slice]) {
            let start = slice as u64 * size;
            let end = start.saturating_add(size).min(length);
            if !located(
                grid,
                member,
                size,
                slice as u64,
                start..end,
                &mut vouched,
                |bad| {
                    damage.add_range(*file, bad.start..bad.end);
                },
            ) {
                damage.add_slice(*file, slice as u32);
            }
        }
    }
    damage
}

// The bytes of `range`, within slice `slice` of the member, that no
// article's own checksum vouched for, each run handed to `each`; whether
// there was any.
fn located(
    grid: &Grid,
    member: MemberId,
    size: u64,
    slice: u64,
    range: std::ops::Range<u64>,
    vouched: &mut Vec<ByteRange>,
    mut each: impl FnMut(ByteRange),
) -> bool {
    let std::ops::Range { start, end } = range;
    vouched.clear();
    grid.vouched(member, size, slice, vouched);
    let (mut at, mut found) = (start, false);
    for run in vouched.iter() {
        let from = run.start.clamp(at, end);
        if from > at {
            each(ByteRange::new(at, from));
            found = true;
        }
        at = at.max(run.end.min(end));
    }
    if at < end {
        each(ByteRange::new(at, end));
        found = true;
    }
    found
}

// The bytes of `range` of the member that no article vouched for, slice by
// slice of `size`, each run handed to `each`: the whole of a slice's part
// of the range when every byte of it was vouched for, since the slice
// failed all the same.
fn unvouched(
    grid: &Grid,
    member: MemberId,
    size: u64,
    range: ByteRange,
    vouched: &mut Vec<ByteRange>,
    mut each: impl FnMut(ByteRange),
) {
    if size == 0 || range.is_empty() {
        each(range);
        return;
    }
    for slice in range.start / size..=(range.end - 1) / size {
        let start = (slice * size).max(range.start);
        let end = slice.saturating_add(1).saturating_mul(size).min(range.end);
        if !located(grid, member, size, slice, start..end, vouched, &mut each) {
            each(ByteRange::new(start, end));
        }
    }
}

fn verification(
    set: &Par2FileSet,
    validity: &[(FileId, Vec<bool>)],
    damaged: u64,
) -> VerificationResult {
    let available = set.recovery_slices.len() as u32;
    let files = validity
        .iter()
        .map(|(file, valid)| {
            let missing = valid.iter().filter(|valid| !**valid).count() as u32;
            FileVerification {
                file_id: *file,
                filename: set
                    .file_description(file)
                    .map_or_default(|description| description.filename.clone()),
                status: if missing == 0 {
                    FileStatus::Complete
                } else {
                    FileStatus::Damaged(missing)
                },
                valid_slices: valid.clone(),
                missing_slice_count: missing,
            }
        })
        .collect();
    VerificationResult {
        files,
        recovery_blocks_available: available,
        total_missing_blocks: damaged as u32,
        repairable: Repairability::Repairable {
            blocks_needed: damaged as u32,
            blocks_available: available,
        },
    }
}

// par2-rs's view of the members: files by id, read and written through the
// namespace. A file no member is bound to was not announced, as when the
// namespace refused to, so what is rebuilt for it is dropped.
struct Files<'a> {
    access: RefCell<&'a mut dyn MemberAccess>,
    members: &'a BTreeMap<FileId, MemberId>,
    set: &'a Par2FileSet,
    donors: &'a BTreeMap<(FileId, u64), (MemberId, ByteRange)>,
    kept: &'a Kept,
    // Where each recovery packet is, its payload read from the volume a
    // piece at a time into `piece` as the repair asks for it.
    recovery: &'a BTreeMap<u32, Location>,
    piece: RefCell<Vec<u8>>,
    // The recovery block whose payload did not read, if one did not.
    unread: Cell<Option<u32>>,
}

impl Files<'_> {
    fn member(&self, file: &FileId) -> io::Result<MemberId> {
        self.members
            .get(file)
            .copied()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, RepairIo::NoMember))
    }

    fn length(&self, file: &FileId) -> Option<u64> {
        self.member(file).ok()?;
        self.set
            .file_description(file)
            .map(|description| description.length)
    }
}

// Reads `range` of `member` onto `bytes`. A repair by columns reads a
// damaged slice whole to check it once rebuilt, holes and all: the bytes
// that never came are damage the repair names and rebuilds, so they read
// as zeros, and the runs that came are read as they are. Ranges that
// arrived whole read in one call, as before.
fn read_arrived(
    access: &mut dyn MemberAccess,
    member: MemberId,
    range: ByteRange,
    bytes: &mut Vec<u8>,
) -> bool {
    let before = bytes.len();
    if access.read(member, range, bytes) && bytes.len() - before == range.len() as usize {
        return true;
    }
    bytes.truncate(before);
    let mut arrived = Vec::new();
    access.arrived(member, range, &mut arrived);
    if arrived.first() == Some(&range) {
        return false;
    }
    for run in arrived {
        let run = ByteRange::new(
            run.start.clamp(range.start, range.end),
            run.end.clamp(range.start, range.end),
        );
        bytes.resize(before + (run.start - range.start) as usize, 0);
        let at = bytes.len();
        if !run.is_empty()
            && (!access.read(member, run, bytes) || bytes.len() - at != run.len() as usize)
        {
            bytes.truncate(before);
            return false;
        }
    }
    bytes.resize(before + range.len() as usize, 0);
    true
}

impl FileAccess for Files<'_> {
    fn read_file_range(&self, file: &FileId, offset: u64, len: u64) -> io::Result<Vec<u8>> {
        let member = self.member(file)?;
        let end = offset
            .saturating_add(len)
            .min(self.length(file).unwrap_or(0));
        let mut bytes = Vec::new();
        if offset >= end {
            return Ok(bytes);
        }
        let mut access = self.access.borrow_mut();
        let mut append = |bytes: &mut Vec<u8>, source, range: ByteRange, length| {
            let before = bytes.len();
            if !range.is_empty() && !read_arrived(&mut **access, source, range, bytes) {
                return Err(io::Error::other(RepairIo::MemberUnread));
            }
            bytes.resize(before + length as usize, 0);
            Ok(())
        };
        // A copied slice reads from its donor, a kept one from what the
        // verification kept; the member is read in one span between them.
        let size = self.set.slice_size;
        let (mut at, mut from) = (offset, offset);
        while at < end {
            let slice = at / size;
            let base = slice * size;
            let until = end.min(base.saturating_add(size));
            let donor = self.donors.get(&(*file, slice));
            let kept = self.kept.get(*file, slice);
            if donor.is_some() || kept.is_some() {
                append(&mut bytes, member, ByteRange::new(from, at), at - from)?;
                from = until;
            }
            if let Some(&(source, range)) = donor {
                let start = range.start + (at - base).min(range.len());
                let stop = range.start + (until - base).min(range.len());
                append(&mut bytes, source, ByteRange::new(start, stop), until - at)?;
            } else if let Some(kept) = kept {
                bytes.extend_from_slice(&kept[(at - base) as usize..(until - base) as usize]);
            }
            at = until;
        }
        append(&mut bytes, member, ByteRange::new(from, end), end - from)?;
        Ok(bytes)
    }

    // Assembled as `read_file_range` assembles it, then copied: a range
    // may join a member's bytes with a donor's and with kept slices.
    fn read_file_range_into(
        &self,
        file: &FileId,
        offset: u64,
        dst: &mut [u8],
    ) -> io::Result<usize> {
        let bytes = self.read_file_range(file, offset, dst.len() as u64)?;
        let read = bytes.len().min(dst.len());
        dst[..read].copy_from_slice(&bytes[..read]);
        Ok(read)
    }

    // A repair's reads go through the namespace on the repair's thread, a
    // slice at a time, so none is read side by side or ahead.
    fn open_sequential_reader(&self, _file: &FileId) -> io::Result<Option<Box<dyn io::Read>>> {
        Ok(None)
    }

    fn open_range_reader(&self, _file: &FileId) -> io::Result<Option<Box<dyn FileRangeReader>>> {
        Ok(None)
    }

    fn positioned_reads(&self, _file: &FileId) -> bool {
        false
    }

    fn advise(&self, _file: &FileId, _offset: u64, _len: u64) -> io::Result<bool> {
        Ok(false)
    }

    fn file_exists(&self, file: &FileId) -> bool {
        self.members.contains_key(file)
    }

    fn file_length(&self, file: &FileId) -> Option<u64> {
        self.length(file)
    }

    // A repair reads slices, never a whole member.
    fn read_file(&self, _file: &FileId) -> io::Result<Vec<u8>> {
        Err(io::Error::other(RepairIo::RepairReadsMany))
    }

    fn write_file_range(&mut self, file: &FileId, offset: u64, data: &[u8]) -> io::Result<()> {
        let Ok(member) = self.member(file) else {
            return Ok(());
        };
        let described = self
            .set
            .file_description(file)
            .map_or(0, |description| description.length);
        let end = offset.saturating_add(data.len() as u64).min(described);
        if offset < end {
            let take = (end - offset) as usize;
            self.access
                .get_mut()
                .write_repaired(member, offset, &data[..take]);
        }
        Ok(())
    }

    fn read_recovery_range_into(
        &self,
        exponent: u32,
        offset: u64,
        dst: &mut [u8],
    ) -> io::Result<()> {
        let location = self
            .recovery
            .get(&exponent)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, RepairIo::NoRecovery))?;
        let start = location.range.start + PAYLOAD as u64 + offset;
        if start + dst.len() as u64 > location.range.end {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                RepairIo::PastRecovery,
            ));
        }
        let mut access = self.access.borrow_mut();
        let mut piece = self.piece.borrow_mut();
        for (step, dst) in dst.chunks_mut(CHUNK as usize).enumerate() {
            let at = start + step as u64 * CHUNK;
            piece.clear();
            if !access.read_volume(
                location.volume,
                ByteRange::new(at, at + dst.len() as u64),
                &mut piece,
            ) || piece.len() != dst.len()
            {
                self.unread.set(Some(exponent));
                return Err(io::Error::other(RepairIo::VolumeUnread));
            }
            dst.copy_from_slice(&piece);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::par2::Par2;
    use crate::testing::{Job, Store, par2_set, payload};
    use weaver_graph::{Budget, ObjectId, Recovery, VolumeIndex};

    const BLOCK: u64 = 512;

    fn file_id(at: u32) -> FileId {
        let mut bytes = [0; 16];
        bytes[..4].copy_from_slice(&at.to_le_bytes());
        FileId::from_bytes(bytes)
    }

    // Elimination by margins binds each member to the file only it can be,
    // longest file first, and leaves unbound what more files could be:
    // lengths each their own, a shared length one member short with shorter
    // files below it, members bounded only, one whose bound reaches a
    // shorter exact member's length, and nothing to match.
    #[test]
    fn elimination_by_margins_binds_what_only_one_file_can_be() {
        let ids = |lengths: &[u64]| -> Vec<(FileId, u64)> {
            lengths
                .iter()
                .enumerate()
                .map(|(at, long)| (file_id(at as u32), *long))
                .collect()
        };
        let members = |lengths: &[Length]| -> Vec<(MemberId, Length)> {
            lengths
                .iter()
                .enumerate()
                .map(|(at, length)| (MemberId(at as u32), *length))
                .collect()
        };
        let pairs = |pairs: &[(u32, u32)]| -> Vec<(FileId, MemberId)> {
            pairs
                .iter()
                .map(|(file, member)| (file_id(*file), MemberId(*member)))
                .collect()
        };
        let shapes = [
            (
                ids(&[300, 100, 200]),
                members(&[Length::Exact(200), Length::Exact(100), Length::Exact(300)]),
                pairs(&[(0, 2), (2, 0), (1, 1)]),
            ),
            (
                ids(&[900, 900, 900, 10, 20, 30]),
                members(&[
                    Length::Exact(900),
                    Length::Exact(900),
                    Length::Exact(30),
                    Length::Exact(20),
                    Length::Exact(10),
                ]),
                pairs(&[(5, 2), (4, 3), (3, 4)]),
            ),
            (
                ids(&[500, 400, 400, 100]),
                members(&[
                    Length::AtMost(450),
                    Length::AtMost(600),
                    Length::AtMost(400),
                    Length::Exact(100),
                ]),
                pairs(&[(3, 3), (1, 2), (2, 0), (0, 1)]),
            ),
            (
                ids(&[100, 200]),
                members(&[Length::AtMost(150), Length::Exact(100)]),
                pairs(&[(0, 1)]),
            ),
            (ids(&[100, 200]), members(&[Length::Exact(50)]), Vec::new()),
            (ids(&[]), members(&[Length::Exact(50)]), Vec::new()),
            (ids(&[100]), members(&[]), Vec::new()),
        ];
        for (free, unnamed, expected) in shapes {
            let mut work = 0;
            let margins = by_elimination(&free, unnamed.clone(), &mut work);
            assert_eq!(margins, expected, "free {free:?} unnamed {unnamed:?}");
        }
    }

    // k files of one length with k-1 members of it, and s shorter files
    // with one member each: the margins take a number of steps that grows
    // with their sum, not their product.
    #[test]
    fn elimination_by_margins_grows_with_the_files_not_their_product() {
        let case = |k: u32, s: u32| {
            let mut free = Vec::new();
            let mut unnamed = Vec::new();
            for at in 0..k {
                free.push((file_id(at), 1_000_000));
            }
            for at in 0..k - 1 {
                unnamed.push((MemberId(at), Length::Exact(1_000_000)));
            }
            for at in 0..s {
                free.push((file_id(k + at), 1 + u64::from(at)));
                unnamed.push((MemberId(k + at), Length::Exact(1 + u64::from(at))));
            }
            let mut work = 0;
            let margins = by_elimination(&free, unnamed, &mut work);
            assert_eq!(margins.len(), s as usize);
            work
        };
        let small_work = case(20, 20);
        let large_work = case(80, 80);
        // Four times the files: the margins take less than eight times the
        // steps.
        assert!(large_work < 8 * small_work, "{small_work} -> {large_work}");
        // At the finding's size the margins stay a few steps per file.
        let mut free = Vec::new();
        let mut unnamed = Vec::new();
        let (k, s) = (1_000u32, 1_000u32);
        for at in 0..k {
            free.push((file_id(at), 1_000_000));
        }
        for at in 0..k - 1 {
            unnamed.push((MemberId(at), Length::Exact(1_000_000)));
        }
        for at in 0..s {
            free.push((file_id(k + at), 1 + u64::from(at)));
            unnamed.push((MemberId(k + at), Length::Exact(1 + u64::from(at))));
        }
        let mut work = 0;
        let margins = by_elimination(&free, unnamed, &mut work);
        assert_eq!(margins.len(), s as usize);
        assert!(work < 64 * u64::from(k + s), "{work} steps");
    }

    // A held slice copied a piece at a time writes the bytes a copy taken
    // whole writes, the source's then zeros, cut at the target's end, and
    // reads every byte of the source once; no read or write is longer than
    // a piece, and a slice no longer than one is one read and one write.
    #[test]
    fn a_held_slice_is_copied_a_piece_at_a_time() {
        struct Pieces {
            bytes: Vec<u8>,
            fail_from: u64,
            reads: Vec<ByteRange>,
            writes: Vec<(u64, Vec<u8>)>,
        }
        impl MemberAccess for Pieces {
            fn read(&mut self, _: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
                self.reads.push(range);
                if range.end > self.fail_from {
                    return false;
                }
                into.extend_from_slice(&self.bytes[range.start as usize..range.end as usize]);
                true
            }
            fn write_repaired(&mut self, _: MemberId, offset: u64, bytes: &[u8]) {
                self.writes.push((offset, bytes.to_vec()));
            }
            fn length(&self, _: MemberId) -> Option<u64> {
                Some(self.bytes.len() as u64)
            }
        }
        let bytes = payload(98, 64);
        let (holder, into) = (MemberId(1), MemberId(2));
        for (source_len, target_len) in [(5, 23), (23, 23), (23, 5)] {
            let source = ByteRange::new(10, 10 + source_len);
            let target = ByteRange::new(100, 100 + target_len);
            let mut whole = bytes[10..(10 + source_len) as usize].to_vec();
            whole.resize(target_len as usize, 0);
            for piece in [1, 4, 7, u64::MAX] {
                let mut access = Pieces {
                    bytes: bytes.clone(),
                    fail_from: u64::MAX,
                    reads: Vec::new(),
                    writes: Vec::new(),
                };
                let mut buffer = Vec::new();
                assert!(copy_slice(
                    &mut access,
                    (holder, source),
                    (into, target),
                    piece,
                    &mut buffer
                ));
                let mut written = Vec::new();
                for (offset, piece_bytes) in &access.writes {
                    assert_eq!(*offset, target.start + written.len() as u64);
                    assert!(piece_bytes.len() as u64 <= piece);
                    written.extend_from_slice(piece_bytes);
                }
                assert_eq!(written, whole);
                let mut next = source.start;
                for read in &access.reads {
                    assert_eq!(read.start, next);
                    assert!(read.len() <= piece);
                    next = read.end;
                }
                assert_eq!(next, source.end);
                if piece == u64::MAX {
                    assert_eq!((access.reads.len(), access.writes.len()), (1, 1));
                }
            }
        }
        // A piece that does not read fails the copy.
        let mut access = Pieces {
            bytes,
            fail_from: 18,
            reads: Vec::new(),
            writes: Vec::new(),
        };
        assert!(!copy_slice(
            &mut access,
            (holder, ByteRange::new(10, 33)),
            (into, ByteRange::new(100, 123)),
            4,
            &mut Vec::new()
        ));
        assert_eq!(access.writes.len(), 2);
    }

    struct Staged {
        original: Store,
        writes: Vec<(MemberId, u64, Vec<u8>)>,
    }

    impl Staged {
        fn publish(&mut self) {
            for (member, offset, bytes) in std::mem::take(&mut self.writes) {
                self.original.write_repaired(member, offset, &bytes);
            }
        }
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

    fn fixture(files: &[(String, Vec<u8>)], wrong: &[u8]) -> (Job<Par2>, MemberId) {
        let id = ObjectId(7);
        let mut job = Job::new(Par2::new(id), id);
        for (name, bytes) in files {
            job.volume(name, bytes, 700, false);
        }
        let member = job.member("payload.bin", wrong);
        job.object.bind(&mut job.namespace, &mut Vec::new());
        // The copied twin is physically readable, with old wrong bytes.
        // Only the distinct block is unavailable to source reads.
        job.store
            .holes
            .insert(member, vec![ByteRange::new(2 * BLOCK, 3 * BLOCK)]);
        (job, member)
    }

    #[test]
    fn source_reads_split_only_at_donors_in_the_requested_range() {
        let data = payload(98, 32 * BLOCK as usize);
        let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 1, 1);
        for donor_slice in [None, Some(24), Some(8)] {
            let (mut job, member) = fixture(&files, &data);
            job.store.holes.clear();
            job.store.reads = 0;
            let state = job.object.sets.values().next().unwrap();
            let set = state.usable().unwrap();
            let file = set.recovery_file_ids[0];
            let members = state.members();
            let mut donors = BTreeMap::new();
            if let Some(slice) = donor_slice {
                donors.insert((file, slice), (member, ByteRange::new(0, BLOCK)));
            }
            let offset = 97;
            let end = 16 * BLOCK + 19;
            let actual = Files {
                access: RefCell::new(&mut job.store),
                members,
                set,
                donors: &donors,
                kept: &Kept::new(0),
                recovery: &BTreeMap::new(),
                piece: RefCell::new(Vec::new()),
                unread: Cell::new(None),
            }
            .read_file_range(&file, offset, end - offset)
            .unwrap();
            let mut expected = data[offset as usize..end as usize].to_vec();
            if donor_slice == Some(8) {
                let into = (8 * BLOCK - offset) as usize;
                expected[into..into + BLOCK as usize].copy_from_slice(&data[..BLOCK as usize]);
            }
            assert_eq!(actual, expected);
            assert_eq!(job.store.reads, if donor_slice == Some(8) { 3 } else { 1 });
        }
    }

    #[test]
    fn readable_old_copy_target_never_becomes_an_rs_source() {
        let twin = payload(96, BLOCK as usize);
        let distinct = payload(97, BLOCK as usize);
        let data = [twin.as_slice(), twin.as_slice(), distinct.as_slice()].concat();
        let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 1, 1);
        let mut wrong = data.clone();
        wrong[BLOCK as usize..].fill(0);

        // Keep the repair plan and staged writes identical. Clearing only
        // the original donor map recreates the old readable source view.
        for use_donors in [false, true] {
            let (mut job, member) = fixture(&files, &wrong);
            let state = job.object.sets.values_mut().next().unwrap();
            let index = state.usable().unwrap().clone();
            let file = index.recovery_file_ids[0];
            let mut access = Staged {
                original: job.store,
                writes: Vec::new(),
            };
            let mut read = false;
            let mut proven = Vec::new();
            let mut kept = Kept::new(usize::MAX);
            let mut reading = Reading {
                access: &mut access,
                read: &mut read,
                proven: &mut proven,
                kept: &mut kept,
                storage: Storage::Unknown,
                checking: usize::MAX,
                checked: &mut BTreeMap::new(),
                narrow: &crate::verify_pool::Narrow::default(),
                decoded: None,
                blake3: None,
            };
            let valid = slice_validity(&index, state, &job.object.grid, file, &mut reading);
            assert_eq!(valid, [true, false, false]);
            let mut validity = vec![(file, valid)];
            let mut donors = BTreeMap::new();
            let copied = copy_held(
                state,
                &index,
                &mut validity,
                usize::MAX,
                &mut access,
                &mut donors,
            );
            assert_eq!(copied, [(member, ByteRange::new(BLOCK, 2 * BLOCK))]);
            assert_eq!(validity[0].1, [true, true, false]);
            let mut old_target = Vec::new();
            assert!(access.read(member, copied[0].1, &mut old_target));
            assert_ne!(
                old_target, twin,
                "the readable destination still contains old bytes"
            );
            let mut set = index;
            set.recovery_slices.clear();
            spend(state, &mut set, 1, &mut access);
            assert_eq!(set.recovery_slices.len(), 1);
            let verified = verification(&set, &validity, 1);
            let plan = plan_repair_with_memory_limit(&set, &verified, None).unwrap();
            let members = state.members().clone();
            if !use_donors {
                donors.clear();
            }
            let executed = {
                let mut view = Files {
                    access: RefCell::new(&mut access),
                    members: &members,
                    set: &set,
                    donors: &donors,
                    kept: &Kept::new(0),
                    recovery: &state.recovery,
                    piece: RefCell::new(Vec::new()),
                    unread: Cell::new(None),
                };
                execute_repair_with_options(&plan, &set, &mut view, &RepairOptions::default())
            };
            access.publish();
            if use_donors {
                executed.unwrap();
                assert_eq!(access.original.members[&member], data);
            } else {
                executed
                    .expect("old readable donor arithmetic must complete for this counterfactual");
                assert_ne!(
                    access.original.members[&member], data,
                    "successful old arithmetic must expose wrong reconstructed bytes"
                );
            }
        }

        // Exercise the production entry with the same readable wrong twin.
        let (mut job, member) = fixture(&files, &wrong);
        let mut access = Staged {
            original: job.store,
            writes: Vec::new(),
        };
        assert_eq!(
            job.object.repair(&mut access, Budget::default()),
            RepairOutcome::Repaired { slices: 2 }
        );
        assert_eq!(
            access.original.members[&member], wrong,
            "publication remains actor-owned"
        );
        access.publish();
        assert_eq!(access.original.members[&member], data);
    }

    // An encrypted RAR set as a namespace keeps one: each volume's header
    // and the plaintext that came out of its cipher, so what PAR2 reads of a
    // volume is sealed again from that plaintext, as the store does. The
    // scale of a real post, shrunk: slices of 1 MiB over articles of 750 KiB
    // become 16 KiB over 12,000 bytes, and five volumes of 32 slices.
    mod encrypted {
        use super::*;
        use crate::crypt::{Cbc, Frontier, Padding, Plain, block_ceil, sealed};
        use crate::testing::segments;
        use unrar_rs::MemberCipherKey;
        use weaver_graph::{Coverage, Provenance};

        const KEY: [u8; 32] = [7; 32];
        const IV: [u8; 16] = [9; 16];
        pub(super) const SLICE: u64 = 16 * 1024;
        pub(super) const ARTICLE: u64 = 12_000;
        const HEADER: usize = 77;
        pub(super) const VOLUMES: usize = 5;
        pub(super) const SLICES: u64 = 32;

        // One volume as the store holds it.
        struct Volume {
            header: Vec<u8>,
            cbc: Cbc,
            frontier: Frontier,
            plain: Vec<u8>,
            coverage: Coverage,
            padding: Padding,
        }

        // The namespace's face over the volumes: reads of a volume seal its
        // plaintext again; repaired bytes are staged, as the owner stages
        // them until it accepts the repair.
        pub(super) struct Sealing {
            volumes: BTreeMap<MemberId, Volume>,
            pub(super) store: Store,
            pub(super) writes: Vec<(MemberId, u64, Vec<u8>)>,
            pub(super) reads: Vec<(MemberId, ByteRange)>,
        }

        impl MemberAccess for Sealing {
            fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
                self.reads.push((member, range));
                let Some(volume) = self.volumes.get(&member) else {
                    return self.store.read(member, range, into);
                };
                let start = into.len();
                let header = volume.header.len() as u64;
                if range.start < header {
                    into.extend_from_slice(
                        &volume.header[range.start as usize..range.end.min(header) as usize],
                    );
                }
                if range.end > header {
                    let stream =
                        ByteRange::new(range.start.max(header) - header, range.end - header);
                    let plain = &volume.plain;
                    let mut read = |wanted: ByteRange, buffer: &mut Vec<u8>| {
                        buffer
                            .extend_from_slice(&plain[wanted.start as usize..wanted.end as usize]);
                        true
                    };
                    if !volume.cbc.seal_on(
                        &volume.frontier,
                        &volume.coverage,
                        &volume.padding,
                        stream,
                        &mut read,
                        into,
                    ) {
                        into.truncate(start);
                        return false;
                    }
                }
                true
            }
            fn write_repaired(&mut self, member: MemberId, offset: u64, bytes: &[u8]) {
                self.writes.push((member, offset, bytes.to_vec()));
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
                self.store.read_volume(volume, range, into)
            }
        }

        // What befalls a post: a byte flipped before it was posted, so its
        // article carries the flipped byte's checksum, or an article that
        // never came.
        #[derive(Clone, Copy)]
        pub(super) enum Fault {
            Flipped { volume: usize, at: usize },
            Lost { volume: usize, article: u64 },
            // Arrived with a byte wrong, its CRC failed by the decoder.
            Garbled { volume: usize, article: u64 },
        }

        // The volumes as written, each its header and its cipher stream,
        // and their plaintext.
        fn written(seed: u64) -> Vec<(String, Vec<u8>, Vec<u8>)> {
            (0..VOLUMES)
                .map(|index| {
                    let length = (SLICES * SLICE) as usize - 1000 * index - 3;
                    let header = payload(seed + 100 + index as u64, HEADER);
                    let plain_len = length - HEADER - 5;
                    let plain = payload(seed + index as u64, plain_len);
                    let mut cipher = plain.clone();
                    cipher.resize(block_ceil(plain_len as u64) as usize, 0xA5);
                    MemberCipherKey::Aes256(KEY)
                        .encrypt_range(&IV, &mut cipher)
                        .unwrap();
                    let posted = [header, cipher].concat();
                    (format!("set.part{}.rar", index + 1), plain, posted)
                })
                .collect()
        }

        // The PAR2 files without their slice checksums.
        fn without_slice_checksums(files: &mut [(String, Vec<u8>)]) {
            for (_, bytes) in files {
                let mut kept = Vec::new();
                let mut at = 0;
                while at < bytes.len() {
                    let len =
                        u64::from_le_bytes(*bytes[at + 8..at + 16].as_array().unwrap()) as usize;
                    let packet = &bytes[at..at + len];
                    if !packet[48..64].starts_with(b"PAR 2.0\0IFSC") {
                        kept.extend_from_slice(packet);
                    }
                    at += len;
                }
                *bytes = kept;
            }
        }

        pub(super) struct Post {
            pub(super) job: Job<Par2>,
            pub(super) access: Sealing,
            pub(super) members: Vec<MemberId>,
            // The volumes as they were written.
            pub(super) written: Vec<Vec<u8>>,
        }

        impl Post {
            pub(super) fn new(faults: &[Fault], recovery: u32, slice_checksums: bool) -> Self {
                let written = written(41);
                let sources: Vec<(&str, &[u8])> = written
                    .iter()
                    .map(|(name, _, posted)| (name.as_str(), posted.as_slice()))
                    .collect();
                let mut files = par2_set("set", &sources, SLICE, recovery, 1);
                if !slice_checksums {
                    without_slice_checksums(&mut files);
                }
                let id = ObjectId(7);
                let mut job = Job::new(Par2::new(id), id);
                for (name, bytes) in &files {
                    job.volume(name, bytes, 700, false);
                }
                let mut volumes = BTreeMap::new();
                let mut members = Vec::new();
                let mut delivered = Vec::new();
                for (index, (name, plain, posted)) in written.iter().enumerate() {
                    let mut posted = posted.clone();
                    for fault in faults {
                        if let Fault::Flipped { volume, at } = *fault
                            && volume == index
                        {
                            posted[at] ^= 0x5A;
                        }
                    }
                    let length = posted.len() as u64;
                    let member = job.namespace.announce(name, Some(length));
                    let cipher_len = length - HEADER as u64;
                    let mut volume = Volume {
                        header: posted[..HEADER].to_vec(),
                        cbc: Cbc::new(&KEY, IV, cipher_len, plain.len() as u64).unwrap(),
                        frontier: Frontier::default(),
                        plain: vec![0; plain.len()],
                        coverage: Coverage::new(),
                        padding: Padding::default(),
                    };
                    let mut holes = Vec::new();
                    let mut articles = Vec::new();
                    for article in 0..length.div_ceil(ARTICLE) {
                        let range = ByteRange::new(
                            article * ARTICLE,
                            ((article + 1) * ARTICLE).min(length),
                        );
                        let lost = faults.iter().any(|fault| {
                            matches!(*fault, Fault::Lost { volume, article: lost }
                                if volume == index && lost == article)
                        });
                        if lost {
                            holes.push(range);
                            continue;
                        }
                        let garbled = faults.iter().any(|fault| {
                            matches!(*fault, Fault::Garbled { volume, article: garbled }
                                if volume == index && garbled == article)
                        });
                        let provenance = if garbled {
                            posted[(range.start + range.len() / 2) as usize] ^= 0x5A;
                            Provenance::Damaged
                        } else {
                            Provenance::Fresh
                        };
                        let bytes = &posted[range.start as usize..range.end as usize];
                        job.arrive(member, range.start, bytes, provenance);
                        articles.push((range, !garbled));
                        let header = HEADER as u64;
                        if range.end > header {
                            let stream = ByteRange::new(range.start.max(header), range.end);
                            let cipher = &posted[stream.start as usize..stream.end as usize];
                            let mut plains: Vec<Plain> = Vec::new();
                            let placed = volume.plain.clone();
                            volume.cbc.deliver(
                                &volume.coverage,
                                &mut volume.padding,
                                (stream.start - header, cipher, provenance),
                                &mut |wanted, buffer| {
                                    buffer.extend_from_slice(
                                        &placed[wanted.start as usize..wanted.end as usize],
                                    );
                                    true
                                },
                                &mut plains,
                            );
                            for plain in plains {
                                let at = plain.offset as usize;
                                volume.plain[at..at + plain.bytes.len()]
                                    .copy_from_slice(&plain.bytes);
                                volume.coverage.write(
                                    ByteRange::at(plain.offset, plain.bytes.len() as u64),
                                    plain.provenance,
                                );
                            }
                        }
                    }
                    job.store.members.insert(member, posted.clone());
                    job.store.holes.insert(member, holes);
                    volumes.insert(member, volume);
                    members.push(member);
                    delivered.push((member, posted, articles));
                }
                job.object.bind(&mut job.namespace, &mut Vec::new());
                for (member, posted, articles) in &delivered {
                    for &(range, verified) in articles {
                        let bytes = &posted[range.start as usize..range.end as usize];
                        let pieces = segments(range.start, bytes, ARTICLE, SLICE, verified);
                        job.object.feed(*member, &pieces);
                    }
                }
                let store = std::mem::take(&mut job.store);
                Self {
                    job,
                    access: Sealing {
                        volumes,
                        store,
                        writes: Vec::new(),
                        reads: Vec::new(),
                    },
                    members,
                    written: written.into_iter().map(|(_, _, posted)| posted).collect(),
                }
            }

            // Repairs the set under `memory`, and gives the outcome and the
            // bytes sealed again doing it.
            pub(super) fn repair(&mut self, memory: Option<u64>) -> (RepairOutcome, u64) {
                sealed();
                let budget = Budget {
                    memory_bytes: memory,
                    ..Budget::default()
                };
                let outcome = self.job.object.repair(&mut self.access, budget);
                (outcome, sealed())
            }

            // Each volume as the staged repair leaves it.
            pub(super) fn repaired(&self) -> Vec<Vec<u8>> {
                self.members
                    .iter()
                    .map(|member| {
                        let mut bytes = self.access.store.members[member].clone();
                        for (into, offset, written) in &self.access.writes {
                            if into == member {
                                let at = *offset as usize;
                                bytes[at..at + written.len()].copy_from_slice(written);
                            }
                        }
                        bytes
                    })
                    .collect()
            }

            pub(super) fn total(&self) -> u64 {
                self.written.iter().map(|bytes| bytes.len() as u64).sum()
            }
        }
    }

    // What the verification of `post` reads back and keeps, file by file,
    // as `repair_set` runs it, under a bound of `limit` bytes.
    fn verified(post: &mut encrypted::Post, limit: usize) -> (Vec<(MemberId, Vec<bool>)>, Kept) {
        let state = post.job.object.sets.values_mut().next().unwrap();
        let index = state.usable().unwrap().clone();
        let (mut read, mut proven, mut kept) = (false, Vec::new(), Kept::new(limit));
        let validity = index
            .recovery_file_ids
            .iter()
            .map(|file| {
                let mut reading = Reading {
                    access: &mut post.access,
                    read: &mut read,
                    proven: &mut proven,
                    kept: &mut kept,
                    storage: Storage::Unknown,
                    checking: limit,
                    checked: &mut BTreeMap::new(),
                    narrow: &crate::verify_pool::Narrow::default(),
                    decoded: None,
                    blake3: None,
                };
                let valid =
                    slice_validity(&index, state, &post.job.object.grid, *file, &mut reading);
                (state.members()[file], valid)
            })
            .collect();
        (validity, kept)
    }

    // The slices of a volume a set of reads touches.
    fn touched(reads: &[(MemberId, ByteRange)], member: MemberId) -> Vec<u64> {
        let size = encrypted::SLICE;
        let mut slices: Vec<u64> = reads
            .iter()
            .filter(|(of, _)| *of == member)
            .flat_map(|(_, range)| range.start / size..range.end.div_ceil(size))
            .collect();
        slices.sort_unstable();
        slices.dedup();
        slices
    }

    // An ordinary post with one article lost: the verification reads back
    // nothing the decoder evidence settled, and the repair seals again only
    // the bytes it reads, with at most a block of lead-in per read.
    #[test]
    fn one_lost_article_seals_only_what_the_repair_reads() {
        use encrypted::{ARTICLE, Fault, Post};
        let lost = Fault::Lost {
            volume: 2,
            article: 20,
        };
        let mut post = Post::new(&[lost], 4, true);
        let (_, kept) = verified(&mut post, usize::MAX);
        let lost = ByteRange::at(20 * ARTICLE, ARTICLE);
        let near = touched(&[(post.members[2], lost)], post.members[2]);
        for member in post.members.clone() {
            let read = touched(&post.access.reads, member);
            assert!(
                read.iter()
                    .all(|slice| near.contains(slice) && member == post.members[2]),
                "{member:?} read back {read:?}"
            );
        }
        assert!(kept.slices.is_empty());

        let mut post = Post::new(
            &[Fault::Lost {
                volume: 2,
                article: 20,
            }],
            4,
            true,
        );
        let (outcome, sealed) = post.repair(None);
        assert!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            "{outcome:?}"
        );
        assert_eq!(post.repaired(), post.written);
        // The lost article straddles two slices, so par2-rs rebuilds it by
        // columns, reading every source at the columns of each slice it
        // touches: what it reads is sealed once, with at most a block of
        // lead-in per read.
        assert!(COLUMNS.with(std::cell::Cell::get).is_some());
        let reads = post.access.reads.len() as u64;
        let asked: u64 = post.access.reads.iter().map(|(_, range)| range.len()).sum();
        assert!(
            sealed <= asked + reads * crate::crypt::BLOCK,
            "sealed {sealed} of {asked} bytes read over {reads} reads"
        );
    }

    // An ordinary post, one article damaged on the way: the decoder failed
    // its CRC, so the damage vouches for nothing else, and the verification
    // reads back only the slices that article touches.
    #[test]
    fn a_garbled_article_reads_back_only_the_slices_it_touches() {
        use encrypted::{ARTICLE, Fault, Post};
        let mut post = Post::new(
            &[Fault::Garbled {
                volume: 2,
                article: 20,
            }],
            4,
            true,
        );
        let (validity, _) = verified(&mut post, usize::MAX);
        let near = touched(
            &[(post.members[2], ByteRange::at(20 * ARTICLE, ARTICLE))],
            post.members[2],
        );
        for member in post.members.clone() {
            let read = touched(&post.access.reads, member);
            assert!(
                read.iter()
                    .all(|slice| near.contains(slice) && member == post.members[2]),
                "{member:?} read back {read:?}"
            );
        }
        let (_, valid) = validity
            .iter()
            .find(|(member, _)| *member == post.members[2])
            .unwrap();
        let bad: Vec<u64> = (0..valid.len() as u64)
            .filter(|slice| !valid[*slice as usize])
            .collect();
        assert!(
            !bad.is_empty() && bad.iter().all(|slice| near.contains(slice)),
            "{bad:?}"
        );

        let mut post = Post::new(
            &[Fault::Garbled {
                volume: 2,
                article: 20,
            }],
            4,
            true,
        );
        let (outcome, _) = post.repair(None);
        assert!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            "{outcome:?}"
        );
        assert_eq!(post.repaired(), post.written);
    }

    // A seal that chains on from a garbled article chains on from the cipher
    // that arrived, which is what the plaintext after it came out of: the
    // slices either side read back as they arrived, through one frontier in
    // order as through a fresh one each, and the good slice after the
    // garbled one stays good and is never rewritten. A set without slice
    // checksums sweeps the same volume whole and rebuilds it.
    #[test]
    fn a_good_slice_after_a_garbled_one_reads_back_as_it_arrived() {
        use encrypted::{ARTICLE, Fault, Post, SLICE};
        // Article 20 spans 240,000..252,000, the end of slice 14 and the
        // start of slice 15; its garbled byte sits at 246,000, in slice 15.
        let garbled = Fault::Garbled {
            volume: 2,
            article: 20,
        };
        let mut post = Post::new(&[garbled], 4, true);
        let member = post.members[2];
        let arrived = post.access.store.members[&member].clone();
        for slice in 13..17u64 {
            let range = ByteRange::at(slice * SLICE, SLICE);
            let mut chained = Vec::new();
            assert!(post.access.read(member, range, &mut chained));
            assert_eq!(
                chained,
                arrived[range.start as usize..range.end as usize],
                "{slice}"
            );
        }
        let (validity, _) = verified(&mut post, usize::MAX);
        let (_, valid) = validity.iter().find(|(of, _)| *of == member).unwrap();
        let garbled_slice = (20 * ARTICLE + ARTICLE / 2) / SLICE;
        for slice in 0..valid.len() as u64 {
            assert_eq!(valid[slice as usize], slice != garbled_slice, "{slice}");
        }
        let (outcome, _) = post.repair(None);
        assert!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            "{outcome:?}"
        );
        for (into, offset, bytes) in &post.access.writes {
            if *into == member {
                let written = offset / SLICE..(offset + bytes.len() as u64).div_ceil(SLICE);
                assert!(
                    written.clone().all(|slice| slice == garbled_slice),
                    "{written:?}"
                );
            }
        }
        assert_eq!(post.repaired(), post.written);

        let mut whole = Post::new(&[garbled], 40, false);
        let (outcome, _) = whole.repair(None);
        assert!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            "{outcome:?}"
        );
        assert_eq!(whole.repaired(), whole.written);
    }

    // One flipped byte vetoes the volume's slices, so the verification
    // reads it back whole: what it proves good is the repair's input, and
    // nothing of the volume is sealed twice.
    #[test]
    fn slices_read_back_good_are_the_repairs_input() {
        use encrypted::{Fault, Post};
        let mut post = Post::new(
            &[Fault::Flipped {
                volume: 2,
                at: 300_000,
            }],
            16,
            true,
        );
        let (outcome, sealed) = post.repair(None);
        assert!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            "{outcome:?}"
        );
        assert_eq!(post.repaired(), post.written);
        let reads = post.access.reads.len() as u64;
        assert!(
            sealed <= post.total() + reads * crate::crypt::BLOCK,
            "sealed {sealed} of {} posted bytes over {reads} reads",
            post.total()
        );
    }

    // A slice the verification proves bad is never kept: the repair writes
    // it from the recovery, and the bytes it writes are the posted ones.
    #[test]
    fn a_slice_proved_bad_is_never_kept() {
        use encrypted::{Fault, Post, SLICE};
        let at = 300_000;
        let mut post = Post::new(&[Fault::Flipped { volume: 2, at }], 16, true);
        let (validity, kept) = verified(&mut post, usize::MAX);
        let bad = at as u64 / SLICE;
        let (_, valid) = validity
            .iter()
            .find(|(member, _)| *member == post.members[2])
            .unwrap();
        assert!(!valid[bad as usize]);
        let state = post.job.object.sets.values().next().unwrap();
        let file = *state
            .members()
            .iter()
            .find(|(_, member)| **member == post.members[2])
            .unwrap()
            .0;
        assert!(kept.get(file, bad).is_none());
        for (slice, good) in valid.iter().enumerate() {
            if *good {
                let start = slice * SLICE as usize;
                let end = (start + SLICE as usize).min(post.written[2].len());
                assert_eq!(
                    kept.get(file, slice as u64),
                    Some(&post.written[2][start..end])
                );
            }
        }

        let (outcome, _) = post.repair(None);
        assert!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            "{outcome:?}"
        );
        let rewritten: Vec<u64> = post
            .access
            .writes
            .iter()
            .filter(|(member, _, _)| *member == post.members[2])
            .flat_map(|(_, offset, bytes)| {
                offset / SLICE..(offset + bytes.len() as u64).div_ceil(SLICE)
            })
            .collect();
        assert!(rewritten.contains(&bad), "{rewritten:?}");
        assert_eq!(post.repaired(), post.written);
    }

    // Past the bound the earliest kept slices go and are read again: the
    // repair comes to the same bytes, sealing more than it does unbounded.
    #[test]
    fn slices_past_the_bound_are_read_again() {
        use encrypted::{Fault, Post, SLICE, VOLUMES};
        let faults: Vec<Fault> = (0..VOLUMES)
            .flat_map(|volume| [40_000, 200_000, 420_000].map(|at| Fault::Flipped { volume, at }))
            .collect();
        let mut unbounded = Post::new(&faults, 24, true);
        let (outcome, all) = unbounded.repair(None);
        assert!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            "{outcome:?}"
        );
        assert_eq!(unbounded.repaired(), unbounded.written);

        let mut bounded = Post::new(&faults, 24, true);
        let (outcome, some) = bounded.repair(Some(64 * SLICE));
        assert!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            "{outcome:?}"
        );
        assert_eq!(bounded.repaired(), bounded.written);
        assert!(some > all, "bounded sealed {some}, unbounded {all}");
    }

    // A slice the repair's store cannot hold is not kept, so the whole-file
    // sweep reads it in bounded chunks instead of whole: a set's declared
    // slice size never sizes a read past the sweep's own chunk. A slice the
    // store holds is read whole and kept.
    #[test]
    fn a_slice_past_the_memory_limit_is_swept_in_bounded_reads_and_not_kept() {
        const MIB: u64 = 1 << 20;
        struct Ranges {
            store: Store,
            reads: Vec<ByteRange>,
        }
        impl MemberAccess for Ranges {
            fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
                self.reads.push(range);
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
                volume: VolumeIndex,
                range: ByteRange,
                into: &mut Vec<u8>,
            ) -> bool {
                self.store.read_volume(volume, range, into)
            }
        }
        let data = payload(95, (2 * MIB + MIB / 2) as usize);
        let files = par2_set("set", &[("payload.bin", &data)], 2 * MIB, 1, 1);
        for (limit, bounded) in [(MIB as usize, true), (usize::MAX, false)] {
            let (mut job, member) = fixture(&files, &data);
            job.store.holes.clear();
            let index = job
                .object
                .sets
                .values()
                .next()
                .unwrap()
                .usable()
                .unwrap()
                .clone();
            let file = index.recovery_file_ids[0];
            let mut access = Ranges {
                store: job.store,
                reads: Vec::new(),
            };
            let mut kept = Kept::new(limit);
            let whole = whole_file_matches(&index, file, member, &mut access, &mut kept);
            assert_eq!(whole, Some(true));
            let read: u64 = access.reads.iter().map(ByteRange::len).sum();
            assert_eq!(read, data.len() as u64, "{:?}", access.reads);
            let largest = access.reads.iter().map(ByteRange::len).max().unwrap();
            if bounded {
                assert_eq!(largest, MIB, "{:?}", access.reads);
                assert!(kept.slices.is_empty());
            } else {
                assert_eq!(largest, 2 * MIB, "{:?}", access.reads);
                assert_eq!(kept.slices.len(), 2);
            }
        }
    }

    // A recovery payload far past the memory limit is never held: its
    // packet is checked, and then read again as the repair spends it, in
    // volume reads no longer than a chunk, whatever the limit is, and the
    // repair rebuilds the exact bytes. The limits are one under a chunk, one
    // over it and one over the payload, so it is the chunk that sizes the
    // reads.
    #[test]
    fn a_recovery_payload_past_the_memory_limit_is_read_in_bounded_pieces_and_not_held() {
        const MIB: u64 = 1 << 20;
        let slice = 4 * MIB;
        let data = payload(91, (2 * slice + slice / 2) as usize);
        let files = par2_set("set", &[("payload.bin", &data)], slice, 1, 1);
        let mut wrong = data.clone();
        wrong[(slice + 17) as usize] ^= 0x5A;
        for limit in [CHUNK / 2, 2 * CHUNK, 64 * CHUNK] {
            let (mut job, member) = fixture(&files, &wrong);
            job.store.holes.clear();

            // What the set spends is a location, not a payload.
            let state = job.object.sets.values_mut().next().unwrap();
            let mut set = state.usable().unwrap().clone();
            set.recovery_slices.clear();
            spend(state, &mut set, 1, &mut job.store);
            let slices = set.recovery_slices;
            assert_eq!(slices.len(), 1);
            assert!(
                slices.values().all(
                    |block| block.data.as_bytes().is_none() && block.data.len() as u64 == slice
                )
            );
            let packet = state.recovery[&0];
            let payload = payload_of(state, 0);

            let mut access = Watched::over(std::mem::take(&mut job.store));
            let budget = weaver_graph::Budget {
                memory_bytes: Some(limit),
                ..weaver_graph::Budget::default()
            };
            let outcome = job.object.repair(&mut access, budget);
            assert_eq!(outcome, RepairOutcome::Repaired { slices: 1 });
            assert!(access.store.members[&member] == data);
            let longest = access.volumes.iter().map(|(_, range)| range.len()).max();
            assert_eq!(longest, Some(CHUNK), "limit {limit}");
            // Checked once whole, a chunk at a time, then every byte of the
            // payload read again as it was spent.
            let checked: u64 = access
                .volumes
                .iter()
                .filter(|(_, range)| range.start < payload.1.start)
                .map(|(_, range)| range.len())
                .sum();
            let read: u64 = access.volumes.iter().map(|(_, range)| range.len()).sum();
            assert!(
                checked >= CHUNK && read - packet.range.len() >= slice,
                "{read}"
            );
        }
    }

    // The store with every read of a member or a volume written down, and
    // the volume reads it refuses: one that lies wholly in a refused range.
    struct Watched {
        store: Store,
        members: Vec<ByteRange>,
        volumes: Vec<(VolumeIndex, ByteRange)>,
        refused: Vec<(VolumeIndex, ByteRange)>,
        errors: Vec<RepairOperation>,
    }

    impl Watched {
        fn over(store: Store) -> Self {
            Self {
                store,
                members: Vec::new(),
                volumes: Vec::new(),
                refused: Vec::new(),
                errors: Vec::new(),
            }
        }

        // The volume reads that lie wholly in `range` of `volume`.
        fn within(&self, (volume, range): (VolumeIndex, ByteRange)) -> usize {
            self.volumes
                .iter()
                .filter(|(of, read)| {
                    *of == volume && range.start <= read.start && read.end <= range.end
                })
                .count()
        }

        // How many reads of the member touch each of its slices.
        fn touches(&self, slice: u64, count: u64) -> Vec<usize> {
            (0..count)
                .map(|at| {
                    let (start, end) = (at * slice, (at + 1) * slice);
                    self.members
                        .iter()
                        .filter(|read| read.start < end && start < read.end)
                        .count()
                })
                .collect()
        }
    }

    impl MemberAccess for Watched {
        fn repair_error(&mut self, operation: RepairOperation, _: &str, _: &dyn std::error::Error) {
            self.errors.push(operation);
        }
        fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
            self.members.push(range);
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
            volume: VolumeIndex,
            range: ByteRange,
            into: &mut Vec<u8>,
        ) -> bool {
            self.volumes.push((volume, range));
            let refused = self.refused.iter().any(|(of, refused)| {
                *of == volume && refused.start <= range.start && range.end <= refused.end
            });
            !refused && self.store.read_volume(volume, range, into)
        }
    }

    // One file of `slices` slices of `slice` bytes with a byte wrong in its
    // fourth, nothing of it settled by evidence, and `recovery` blocks.
    fn one_bad_slice(slice: u64, slices: u64, recovery: u32) -> (Job<Par2>, MemberId, Vec<u8>) {
        let data = payload(93, (slices * slice) as usize);
        let files = par2_set("set", &[("payload.bin", &data)], slice, recovery, 1);
        let mut wrong = data.clone();
        wrong[(3 * slice + 17) as usize] ^= 0x5A;
        let (mut job, member) = fixture(&files, &wrong);
        job.store.holes.clear();
        (job, member, data)
    }

    // Where a recovery block's payload lies: its packet past the header and
    // the exponent. The check of a packet reads from its start, so only the
    // repair's own reads lie wholly in this.
    fn payload_of(state: &SetState, exponent: u32) -> (VolumeIndex, ByteRange) {
        let at = state.recovery[&exponent];
        let range = ByteRange::new(at.range.start + PAYLOAD as u64, at.range.end);
        (at.volume, range)
    }

    // A block that passed its check and then does not read while the repair
    // spends it is forgotten, and the repair is made again with the blocks
    // left, checking another: one block lost, or two, the set still repairs,
    // and no block that did not read is in it.
    #[test]
    fn a_block_that_does_not_read_as_it_is_spent_is_forgotten_and_another_spent() {
        for lost in [1u32, 2] {
            let (mut job, member, data) = one_bad_slice(BLOCK, 8, 3);
            let state = job.object.sets.values_mut().next().unwrap();
            let payloads: Vec<_> = (0..3).map(|block| payload_of(state, block)).collect();
            let mut access = Watched::over(std::mem::take(&mut job.store));
            access.refused = payloads[..lost as usize].to_vec();
            let result = repair_set(
                (state, None),
                &job.object.grid,
                0,
                1 << 20,
                Storage::Unknown,
                &mut access,
                &crate::verify_pool::Narrow::default(),
            );
            assert_eq!(result.outcome, RepairOutcome::Repaired { slices: 1 });
            assert!(access.store.members[&member] == data);
            let left: Vec<u32> = state.recovery.keys().copied().collect();
            assert_eq!(left, (lost..3).collect::<Vec<_>>());
            // Each lost block was asked for once and not again; the block
            // that rebuilt the slice is the first that read; one past it
            // was never read.
            for (block, payload) in payloads.iter().enumerate() {
                let reads = access.within(*payload);
                match (block as u32).cmp(&lost) {
                    std::cmp::Ordering::Less => assert_eq!(reads, 1, "block {block}"),
                    std::cmp::Ordering::Equal => assert!(reads > 0, "block {block}"),
                    std::cmp::Ordering::Greater => assert_eq!(reads, 0, "block {block}"),
                }
            }
            assert_eq!(access.errors, vec![RepairOperation::Execute; lost as usize]);
        }
    }

    // With no block left to take the place of the one that did not read,
    // the set is short by the loop's own rule: waiting while more is coming,
    // impossible when none is.
    #[test]
    fn a_block_that_does_not_read_with_none_to_spare_leaves_the_set_short() {
        for (coming, expected) in [
            (
                0,
                RepairOutcome::Impossible {
                    damaged: 1,
                    reachable: 0,
                },
            ),
            (1, RepairOutcome::Waiting),
        ] {
            let (mut job, _, _) = one_bad_slice(BLOCK, 8, 1);
            let state = job.object.sets.values_mut().next().unwrap();
            let mut access = Watched::over(std::mem::take(&mut job.store));
            access.refused = vec![payload_of(state, 0)];
            let result = repair_set(
                (state, None),
                &job.object.grid,
                coming,
                1 << 20,
                Storage::Unknown,
                &mut access,
                &crate::verify_pool::Narrow::default(),
            );
            assert_eq!(result.outcome, expected);
            assert_eq!(result.damaged, 1);
            assert!(state.recovery.is_empty());
            assert_eq!(access.errors, [RepairOperation::Execute]);
        }
    }

    // The set of `one_bad_slice` with three blocks, the first spoiled by
    // `spoil` before the repair: it is not used, and the repair completes
    // with the second. The third is never read. Gives the volume reads that
    // started where the first block's packet does.
    fn repairs_without_the_first_block(spoil: impl Fn(&mut SetState, &mut Store)) -> usize {
        let (mut job, member, data) = one_bad_slice(BLOCK, 8, 3);
        let state = job.object.sets.values_mut().next().unwrap();
        let payloads: Vec<_> = (0..3).map(|block| payload_of(state, block)).collect();
        let first = state.recovery[&0];
        spoil(state, &mut job.store);
        let mut access = Watched::over(std::mem::take(&mut job.store));
        let result = repair_set(
            (state, None),
            &job.object.grid,
            0,
            1 << 20,
            Storage::Unknown,
            &mut access,
            &crate::verify_pool::Narrow::default(),
        );
        assert_eq!(result.outcome, RepairOutcome::Repaired { slices: 1 });
        assert!(access.store.members[&member] == data);
        assert_eq!(state.recovery.keys().copied().collect::<Vec<_>>(), [1, 2]);
        assert_eq!(access.within(payloads[0]), 0);
        assert!(access.within(payloads[1]) > 0);
        assert_eq!(access.within(payloads[2]), 0);
        assert!(access.errors.is_empty(), "{:?}", access.errors);
        access
            .volumes
            .iter()
            .filter(|(volume, read)| *volume == first.volume && read.start == first.range.start)
            .count()
    }

    // The bytes of the first block's packet, to spoil.
    fn first_packet<'a>(state: &SetState, store: &'a mut Store) -> &'a mut [u8] {
        let at = state.recovery[&0];
        let volume = store.volumes.get_mut(&at.volume).unwrap();
        &mut volume[at.range.start as usize..at.range.end as usize]
    }

    // A packet that is not a header, an exponent and one slice long is not
    // read at all.
    #[test]
    fn a_packet_of_the_wrong_length_is_not_spent() {
        for longer in [false, true] {
            let checked = repairs_without_the_first_block(|state, store| {
                let at = state.recovery.get_mut(&0).unwrap();
                let volume = at.volume;
                at.range = if longer {
                    ByteRange::new(at.range.start, at.range.end + 1)
                } else {
                    ByteRange::new(at.range.start, at.range.end - 1)
                };
                // The longer range is there to read.
                store.volumes.get_mut(&volume).unwrap().push(0);
            });
            assert_eq!(checked, 0);
        }
    }

    // A packet whose header no longer says a recovery packet of its length
    // starts there: the magic, the length or the type changed. The length
    // is still one a packet may have. The hash a packet carries covers its
    // type, so that one is given the hash of what it now holds, and only
    // the header check can refuse it.
    #[test]
    fn a_packet_with_a_bad_header_is_not_spent() {
        for (field, change) in [(0, 0x01), (8, 0x04), (48 + 8, 0x01)] {
            let checked = repairs_without_the_first_block(|state, store| {
                let packet = first_packet(state, store);
                packet[field] ^= change;
                let mut hasher = FileHashState::new();
                hasher.update(&packet[32..]);
                packet[16..32].copy_from_slice(&hasher.finalize());
            });
            assert_eq!(checked, 1);
        }
    }

    // A whole packet of another block where this one should be: its hash
    // passes, and its exponent says it is not the block.
    #[test]
    fn a_packet_of_another_exponent_is_not_spent() {
        let checked = repairs_without_the_first_block(|state, _| {
            let second = state.recovery[&1];
            state.recovery.insert(0, second);
        });
        // The spoiled entry points at the second block's packet.
        assert_eq!(checked, 0);
    }

    // A packet whose payload changed since the scan no longer passes its
    // hash.
    #[test]
    fn a_packet_that_fails_its_hash_is_not_spent() {
        let checked = repairs_without_the_first_block(|state, store| {
            let packet = first_packet(state, store);
            packet[PAYLOAD + 5] ^= 0x01;
        });
        assert_eq!(checked, 1);
    }

    // The set of `one_bad_slice` with three blocks, its volumes carrying the
    // extension when `indexed`, and changed by `spoil` before the job reads
    // them.
    fn indexed_job(indexed: bool, spoil: &dyn Fn(&mut Vec<u8>)) -> (Job<Par2>, MemberId, Vec<u8>) {
        let data = payload(93, (8 * BLOCK) as usize);
        let files = [("payload.bin", data.as_slice())];
        let mut files = if indexed {
            crate::testing::par2_set_indexed("set", &files, BLOCK, 3, 1)
        } else {
            par2_set("set", &files, BLOCK, 3, 1)
        };
        for (_, bytes) in &mut files {
            spoil(bytes);
        }
        let mut wrong = data.clone();
        wrong[(3 * BLOCK + 17) as usize] ^= 0x5A;
        let (mut job, member) = fixture(&files, &wrong);
        job.store.holes.clear();
        (job, member, data)
    }

    // Each extension packet of a volume of packets laid end to end.
    fn extension_packets(volume: &[u8]) -> Vec<std::ops::Range<usize>> {
        let mut found = Vec::new();
        let mut at = 0;
        while at + HEADER_SIZE <= volume.len() {
            let header = PacketHeader::parse(&volume[at..], at as u64).unwrap();
            let end = at + header.length as usize;
            if header.packet_type == PacketType::Unknown(super::super::walker::EXTENSION_TYPE) {
                found.push(at..end);
            }
            at = end;
        }
        found
    }

    // The packet's hash made that of what it now holds.
    fn rehash(packet: &mut [u8]) {
        let mut hasher = FileHashState::new();
        hasher.update(&packet[32..]);
        packet[16..32].copy_from_slice(&hasher.finalize());
    }

    // The first block's payload changed and its packet's hash made that of
    // what it now holds: the packet hash passes it. Gives the blocks the
    // repair spends when it wants one.
    fn spent_past_a_rehashed_first_block(job: &mut Job<Par2>) -> Vec<u32> {
        let state = job.object.sets.values_mut().next().unwrap();
        let packet = first_packet(state, &mut job.store);
        packet[PAYLOAD + 5] ^= 0x01;
        rehash(packet);
        let mut set = state.usable().unwrap().clone();
        set.recovery_slices.clear();
        spend(state, &mut set, 1, &mut job.store);
        set.recovery_slices.into_keys().collect()
    }

    // A set whose volumes carry the extension checks its blocks by it: a
    // block whose packet hash passes, but which the extension does not
    // describe, is not spent, and the next is. A set without one spends it.
    #[test]
    fn a_set_with_its_extension_spends_only_the_blocks_it_describes() {
        let (mut job, _, _) = indexed_job(true, &|_| {});
        let state = job.object.sets.values().next().unwrap();
        assert!(
            state
                .packets()
                .get()
                .0
                .iter()
                .any(|packet| matches!(packet, par2_rs::Packet::Unknown { .. })),
            "the set keeps the extension"
        );
        assert_eq!(spent_past_a_rehashed_first_block(&mut job), [1]);

        let (mut job, _, _) = indexed_job(false, &|_| {});
        assert_eq!(spent_past_a_rehashed_first_block(&mut job), [0]);
    }

    // A slice read back from a set whose BLAKE3 index authenticated passes
    // by the index with no MD5. The changed one, which the index does not
    // match, is ruled by its checksums. Without the index both check by
    // MD5, alike.
    #[test]
    fn a_slice_read_back_checks_by_the_blake3_index_and_its_checksums_rule_a_mismatch() {
        let (mut job, member, _) = indexed_job(true, &|_| {});
        let state = job.object.sets.values().next().unwrap();
        let index = state.usable().unwrap().clone();
        let blake3 = state.blake3().expect("the index authenticated").clone();
        let file = index.recovery_file_ids[0];
        let mut buffer = Vec::new();
        let mut read = |blake3: Option<&par2_rs::Blake3Index>, slice| {
            read_slice(
                (&index, blake3),
                file,
                member,
                slice,
                &mut job.store,
                &mut buffer,
            )
        };
        MD5_SLICES.with(|count| count.set(0));
        let intact = read(Some(&blake3), 2);
        assert_eq!(MD5_SLICES.with(std::cell::Cell::get), 0);
        // A slice the index does not match is checked by its checksums.
        let damaged = read(Some(&blake3), 3);
        assert_eq!(MD5_SLICES.with(std::cell::Cell::get), 1);
        assert_eq!([intact, damaged], [Some(true), Some(false)]);
        let by_md5 = [read(None, 2), read(None, 3)];
        assert_eq!(MD5_SLICES.with(std::cell::Cell::get), 3);
        assert_eq!(by_md5, [intact, damaged]);
    }

    // An extension that does not authenticate against the set's packets
    // (its metadata digest changed, the packet hash made to pass), and one
    // whose packet fails its hash, leave the set checking by its packet
    // hashes: it spends what a set without one spends. Each set repairs
    // the member alike.
    #[test]
    fn a_set_whose_extension_does_not_hold_checks_as_one_without() {
        let rehashed = |bytes: &mut Vec<u8>| {
            for packet in extension_packets(bytes) {
                bytes[packet.start + HEADER_SIZE] ^= 0x01;
                rehash(&mut bytes[packet]);
            }
        };
        let broken = |bytes: &mut Vec<u8>| {
            for packet in extension_packets(bytes) {
                bytes[packet.start + HEADER_SIZE] ^= 0x01;
            }
        };
        let kept = |_: &mut Vec<u8>| {};
        for spoil in [&rehashed as &dyn Fn(&mut Vec<u8>), &broken] {
            let (mut job, _, _) = indexed_job(true, spoil);
            assert_eq!(spent_past_a_rehashed_first_block(&mut job), [0]);
        }
        for (indexed, spoil) in [
            (true, &kept as &dyn Fn(&mut Vec<u8>)),
            (true, &rehashed),
            (true, &broken),
            (false, &kept),
        ] {
            let (mut job, member, data) = indexed_job(indexed, spoil);
            let state = job.object.sets.values_mut().next().unwrap();
            let result = repair_set(
                (state, None),
                &job.object.grid,
                0,
                1 << 20,
                Storage::Unknown,
                &mut job.store,
                &crate::verify_pool::Narrow::default(),
            );
            assert_eq!(result.outcome, RepairOutcome::Repaired { slices: 1 });
            assert!(job.store.members[&member] == data);
        }
    }

    // The extension a set keeps survives its facts: the restored set keeps
    // the same packets and checks its blocks by the extension still.
    #[test]
    fn a_set_restored_from_its_facts_keeps_its_extension() {
        use weaver_graph::Object;

        let (job, _, _) = indexed_job(true, &|_| {});
        let facts = job.object.facts();
        let restored = super::super::facts::par2(&facts).expect("restores");
        assert_eq!(restored.facts(), facts);
        let mut job = job;
        job.object = restored;
        assert_eq!(spent_past_a_rehashed_first_block(&mut job), [1]);
    }

    // The slices the verification keeps for the repair are at most half the
    // limit: of fifteen good slices read back under a limit of eight, the
    // repair takes four as kept and reads the rest from the member again. A
    // slice longer than half the limit is not kept at all, and the repair
    // reads every one again. Both rebuild the exact bytes.
    #[test]
    fn slices_kept_from_verification_are_at_most_half_the_limit() {
        const SLICE: u64 = 64 * 1024;
        const SLICES: u64 = 16;
        for (limit, kept) in [(8 * SLICE, 4), (SLICE + SLICE / 2, 0)] {
            let (mut job, member, data) = one_bad_slice(SLICE, SLICES, 2);
            let state = job.object.sets.values_mut().next().unwrap();
            let mut access = Watched::over(std::mem::take(&mut job.store));
            let result = repair_set(
                (state, None),
                &job.object.grid,
                0,
                limit as usize,
                Storage::Unknown,
                &mut access,
                &crate::verify_pool::Narrow::default(),
            );
            assert_eq!(result.outcome, RepairOutcome::Repaired { slices: 1 });
            assert!(access.store.members[&member] == data);
            // The verification read every slice once. One the repair did
            // not read again is one it took as kept.
            let touches = access.touches(SLICE, SLICES);
            assert!(touches.iter().all(|reads| *reads > 0), "{touches:?}");
            let once = touches
                .iter()
                .enumerate()
                .filter(|(slice, reads)| *slice != 3 && **reads == 1)
                .count();
            assert_eq!(once, kept, "limit {limit}: {touches:?}");
            assert!(once as u64 * SLICE <= limit / 2);
        }
    }

    // A set without slice checksums proves a volume by hashing it whole:
    // that sweep is the repair's input too, so each volume is read once.
    #[test]
    fn a_volume_without_slice_checksums_is_read_once() {
        use encrypted::{Fault, Post};
        let mut post = Post::new(
            &[Fault::Lost {
                volume: 2,
                article: 20,
            }],
            40,
            false,
        );
        let (outcome, _) = post.repair(None);
        assert!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            "{outcome:?}"
        );
        assert_eq!(post.repaired(), post.written);
        for (index, member) in post.members.iter().enumerate() {
            if index == 2 {
                continue;
            }
            let reads: Vec<ByteRange> = post
                .access
                .reads
                .iter()
                .filter(|(of, _)| of == member)
                .map(|(_, range)| *range)
                .collect();
            let read: u64 = reads.iter().map(ByteRange::len).sum();
            assert_eq!(
                read,
                post.written[index].len() as u64,
                "{member:?} read {reads:?}"
            );
        }
    }

    // A store that notes every member range read, through the namespace or
    // through a handle it lends, and lends one only when `lend` says so.
    struct Logged {
        store: Store,
        lend: bool,
        reads: std::sync::Arc<Mutex<Vec<ByteRange>>>,
    }

    struct LoggedHandle(Box<dyn SharedRead>, std::sync::Arc<Mutex<Vec<ByteRange>>>);

    impl SharedRead for LoggedHandle {
        fn read_at(&self, offset: u64, into: &mut [u8]) -> bool {
            self.1
                .lock()
                .unwrap()
                .push(ByteRange::at(offset, into.len() as u64));
            self.0.read_at(offset, into)
        }
    }

    impl MemberAccess for Logged {
        fn shared(
            &mut self,
            member: MemberId,
            ranges: &[ByteRange],
        ) -> Option<Box<dyn SharedRead>> {
            if !self.lend {
                return None;
            }
            let handle = self.store.shared(member, ranges)?;
            Some(Box::new(LoggedHandle(
                handle,
                std::sync::Arc::clone(&self.reads),
            )))
        }
        fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
            self.reads.lock().unwrap().push(range);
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
            volume: VolumeIndex,
            range: ByteRange,
            into: &mut Vec<u8>,
        ) -> bool {
            self.store.read_volume(volume, range, into)
        }
    }

    // The slices par2-rs checks come to what reading each back against its
    // own checksums came to, slice for slice, and leave the same slices
    // kept: through a lent handle on every storage, inside a pool, and
    // through the namespace. Only the open slices are read, each once when
    // all of them read; the intact and the damaged never are, a damaged one
    // whose bytes are good included. A slice that does not read proves
    // nothing, either way.
    #[test]
    fn par2_rs_checks_the_open_slices_as_reading_each_back_did() {
        use SliceVerdict::{Damaged, Intact, Unknown};
        const SLICES: u64 = 24;
        let data = payload(97, (SLICES * BLOCK - 100) as usize);
        let files = par2_set("set", &[("payload.bin", &data)], BLOCK, 2, 1);
        let mut wrong = data.clone();
        for slice in [2, 9, 15] {
            wrong[(slice * BLOCK + 5) as usize] ^= 0x33;
        }
        let verdicts: Vec<SliceVerdict> = (0..SLICES)
            .map(|slice| match slice {
                0 | 1 | 5 | 6 | 20 => Intact,
                7 | 15 => Damaged,
                _ => Unknown,
            })
            .collect();
        let open: Vec<u64> = (0..SLICES)
            .filter(|&slice| verdicts[slice as usize] == Unknown)
            .collect();
        let touched = |reads: &[ByteRange]| {
            let mut slices: Vec<u64> = reads
                .iter()
                .flat_map(|range| range.start / BLOCK..range.end.div_ceil(BLOCK))
                .collect();
            slices.sort_unstable();
            slices
        };
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        // With the fixture's hole over slice 2, and without it.
        for hole in [true, false] {
            let access = |lend: bool| {
                let (mut job, member) = fixture(&files, &wrong);
                if !hole {
                    job.store.holes.clear();
                }
                let index = job
                    .object
                    .sets
                    .values()
                    .next()
                    .unwrap()
                    .usable()
                    .unwrap()
                    .clone();
                let logged = Logged {
                    store: std::mem::take(&mut job.store),
                    lend,
                    reads: std::sync::Arc::default(),
                };
                (index, member, logged)
            };

            // One slice at a time, as the repair read them back before.
            let (index, member, mut before) = access(false);
            let file = index.recovery_file_ids[0];
            let mut kept_before = Kept::new(usize::MAX);
            let mut buffer = Vec::new();
            let old: Vec<Option<bool>> = (0..SLICES as usize)
                .map(|slice| match verdicts[slice] {
                    Intact => Some(true),
                    Damaged => Some(false),
                    Unknown => {
                        let good = read_slice(
                            (&index, None),
                            file,
                            member,
                            slice,
                            &mut before,
                            &mut buffer,
                        );
                        if good == Some(true) {
                            kept_before.keep(file, slice as u64, std::mem::take(&mut buffer));
                        }
                        good
                    }
                })
                .collect();
            let old_reads = before.reads.lock().unwrap().clone();
            assert_eq!(touched(&old_reads), open, "hole {hole}");
            assert_eq!(old[2], if hole { None } else { Some(false) });
            assert_eq!(
                (old[7], old[9], old[15]),
                (Some(false), Some(false), Some(false))
            );

            for (lend, storage) in [
                (true, Storage::Flash),
                (true, Storage::Rotating),
                (false, Storage::Unknown),
            ] {
                let (index, member, mut after) = access(lend);
                let mut kept = Kept::new(usize::MAX);
                let new = pool.install(|| {
                    check_slices(
                        &index,
                        (file, None),
                        member,
                        &verdicts,
                        (storage, usize::MAX, &crate::verify_pool::Narrow::default()),
                        &mut after,
                        &mut kept,
                    )
                });
                let case = format!("hole {hole}, lend {lend}, {storage:?}");
                assert_eq!(new, old, "{case}");
                assert_eq!(kept.slices, kept_before.slices, "{case}");
                let reads = after.reads.lock().unwrap().clone();
                let slices = touched(&reads);
                assert!(
                    slices.iter().all(|slice| open.contains(slice)),
                    "{case}: {reads:?}"
                );
                if !hole {
                    // Every open slice read once, in no more reads than
                    // reading each back took.
                    assert_eq!(slices, open, "{case}: {reads:?}");
                    assert!(reads.len() <= old_reads.len(), "{case}: {reads:?}");
                }
                // A lent handle is taken where every open slice arrived.
                let shared = after
                    .store
                    .shared
                    .0
                    .load(std::sync::atomic::Ordering::Relaxed);
                assert_eq!(shared > 0, lend && !hole, "{case}");
            }

            // Under less memory the check narrows to what fits, two workers
            // or a slice at a time, and rules every slice the same.
            for room in [4 * STAGED_ATTESTED, 0] {
                let (index, member, mut after) = access(true);
                let mut kept = Kept::new(usize::MAX);
                let new = pool.install(|| {
                    check_slices(
                        &index,
                        (file, None),
                        member,
                        &verdicts,
                        (Storage::Flash, room, &crate::verify_pool::Narrow::default()),
                        &mut after,
                        &mut kept,
                    )
                });
                let case = format!("hole {hole}, room {room}");
                assert_eq!(new, old, "{case}");
                assert_eq!(kept.slices, kept_before.slices, "{case}");
                let reads = after.reads.lock().unwrap().clone();
                assert!(
                    touched(&reads).iter().all(|slice| open.contains(slice)),
                    "{case}: {reads:?}"
                );
                // Two workers read through a lent handle where every open
                // slice arrived; a slice at a time reads nothing through one.
                let shared = after
                    .store
                    .shared
                    .0
                    .load(std::sync::atomic::Ordering::Relaxed);
                assert_eq!(shared > 0, room > 0 && !hole, "{case}");
            }
        }
    }

    // What the check stages and holds stays inside its room: side by side
    // only while every worker's staging fits half of it, in order while one
    // worker's and its copy do, a slice at a time below that.
    #[test]
    fn a_check_narrows_to_the_memory_it_is_given() {
        for attested in [true, false] {
            let staged = if attested {
                STAGED_ATTESTED
            } else {
                STAGED_SPANS
            };
            for workers in [1, 4, 17] {
                for room in [0, 32 << 20, 64 << 20, 256 << 20, 1 << 30] {
                    let shape = check_shape(room, workers, attested);
                    let used = match shape {
                        Shape::SideBySide {
                            capture,
                            workers: spread,
                        } => {
                            assert!(spread > 1 && spread <= workers);
                            assert!(spread * staged <= room / 2);
                            capture + spread * staged
                        }
                        Shape::InOrder { capture } => capture + 2 * staged,
                        Shape::SliceAtATime => {
                            assert!(2 * staged > room / 2, "{room} {workers}");
                            0
                        }
                    };
                    assert!(used <= room, "{shape:?} in {room}");
                }
            }
        }
        // The efficient profile's 128 MiB on four workers: half of it is the
        // check's, and the four workers' batches fit in half of that.
        assert_eq!(
            check_shape(64 << 20, 4, true),
            Shape::SideBySide {
                capture: (64 << 20) - 4 * STAGED_ATTESTED,
                workers: 4,
            }
        );
        // Where no slice is attested, the same 128 MiB holds two workers'
        // staging of a pool of seventeen: the check narrows to two, not one.
        assert_eq!(
            check_shape(64 << 20, 17, false),
            Shape::SideBySide {
                capture: (64 << 20) - 2 * STAGED_SPANS,
                workers: 2,
            }
        );
        // The 32 MiB floor: two workers side by side where slices are
        // attested, one in order on a pool of one, a slice at a time where
        // none is.
        assert_eq!(
            check_shape(16 << 20, 4, true),
            Shape::SideBySide {
                capture: (16 << 20) - 2 * STAGED_ATTESTED,
                workers: 2,
            }
        );
        assert_eq!(
            check_shape(16 << 20, 1, true),
            Shape::InOrder {
                capture: (16 << 20) - 2 * STAGED_ATTESTED
            }
        );
        assert_eq!(check_shape(16 << 20, 4, false), Shape::SliceAtATime);
    }

    // The slices the verification keeps and the area par2-rs rebuilds in
    // share the one limit: par2-rs is handed what the kept slices leave.
    #[test]
    fn the_rebuild_works_in_what_the_kept_slices_leave_of_the_limit() {
        for limit in [16 * BLOCK as usize, 64 * BLOCK as usize, 1 << 20] {
            let (mut job, member, data) = one_bad_slice(BLOCK, 8, 3);
            let state = job.object.sets.values_mut().next().unwrap();
            HANDED.with(|handed| handed.set(None));
            let result = repair_set(
                (state, None),
                &job.object.grid,
                0,
                limit,
                Storage::Unknown,
                &mut job.store,
                &crate::verify_pool::Narrow::default(),
            );
            assert_eq!(result.outcome, RepairOutcome::Repaired { slices: 1 });
            assert!(job.store.members[&member] == data);
            let (kept, handed) = HANDED.with(std::cell::Cell::get).unwrap();
            assert!(kept > 0 && kept <= limit / 2, "{limit}: kept {kept}");
            assert_eq!(kept + handed, limit, "{limit}");
        }
    }

    // The merged failed ranges answer for a slice as a walk of every failed
    // range did, over ranges that touch, overlap, nest, are empty and leave
    // gaps, given in any order.
    #[test]
    fn merged_failed_ranges_answer_as_a_walk_of_every_range_does() {
        let sets: [&[(u64, u64)]; 5] = [
            &[],
            &[(0, 8), (8, 16), (24, 32)],
            &[(24, 32), (0, 8), (40, 48)],
            &[(0, 32), (4, 8), (30, 40)],
            &[(5, 5), (5, 9), (2, 6), (20, 21)],
        ];
        for set in sets {
            let failed: Vec<ByteRange> = set
                .iter()
                .map(|&(start, end)| ByteRange::new(start, end))
                .collect();
            let merged = super::merged(&failed);
            for start in 0..50 {
                for end in start..50 {
                    let range = ByteRange::new(start, end);
                    assert_eq!(
                        super::touches(&merged, range),
                        failed.iter().any(|gone| gone.intersect(range).is_some()),
                        "{set:?} {start}..{end}"
                    );
                }
            }
        }
    }

    // The bytes of a slice the merged ranges cover are those a walk of every
    // range found in it, over the same ranges.
    #[test]
    fn merged_ranges_cover_in_a_slice_what_a_walk_of_every_range_found() {
        let sets: [&[(u64, u64)]; 5] = [
            &[],
            &[(0, 8), (8, 16), (24, 32)],
            &[(24, 32), (0, 8), (40, 48)],
            &[(0, 32), (4, 8), (30, 40)],
            &[(5, 5), (5, 9), (2, 6), (20, 21)],
        ];
        for set in sets {
            let refused: Vec<ByteRange> = set
                .iter()
                .map(|&(start, end)| ByteRange::new(start, end))
                .collect();
            let merged = super::merged(&refused);
            for start in 0..50 {
                for end in start + 1..50 {
                    let within = ByteRange::new(start, end);
                    let mut walked = std::collections::BTreeSet::new();
                    for range in &refused {
                        if let Some(part) = range.intersect(within) {
                            walked.extend(part.start..part.end);
                        }
                    }
                    let mut found = std::collections::BTreeSet::new();
                    let mut last = start;
                    super::covered(&merged, within, |part| {
                        assert!(part.start >= last && part.start < part.end);
                        last = part.end;
                        found.extend(part.start..part.end);
                    });
                    assert_eq!(found, walked, "{set:?} {start}..{end}");
                }
            }
        }
    }
}
