// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Verifying and rebuilding one PAR3 set through the namespace. par3-rs
// repairs files on disk; here its layout, its streaming verifier and its
// Cauchy and FFT decoders are driven directly, so every byte read and
// written goes through the namespace and no member is ever held whole.
//
// A lost input block the set carries as a Data packet, whose bytes the
// set's own fingerprints vouch for, is input the set holds: it is written
// back as it is and costs no recovery block.
//
// The set's data and recovery blocks stay in its volumes: each is read back
// a stripe at a time as the decoder takes it, never held whole.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use par3_rs::evidence::{ExtentVerdict, ExtentVerdicts, FileEvidence, StreamingVerifier};
use par3_rs::fft::{FftCodec, FftGeometry, FftInput};
use par3_rs::gf::{AnyField, for_set};
use par3_rs::ingest::PayloadRef;
use par3_rs::layout::{BlockLayout, ExtentKind, FileExtent, FileLayout};
use par3_rs::runtime::{EngineError, ExecutionOptions};
use par3_rs::source::{SourceId, SourceSnapshot};
use par3_rs::{
    CodecLimits, Decoder, FingerprintHasher, Geometry, PacketBody, Par3Set, RecoveredBlock,
};
use weaver_graph::recovery::{MemberAccess, RepairOutcome, SharedRead};
use weaver_graph::{Budget, ByteRange, MemberId, Storage};

use super::columns;
use super::volumes::{PIECE, Payloads, Row, Volumes};

// How much of a member one verification read takes.
pub(super) const READ: u64 = 1 << 20;

#[cfg(test)]
thread_local! {
    // The intact extents the last repair held for copying.
    pub(super) static HELD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    // The limit and the peak of the budget the last FFT decode ran under.
    pub(super) static DECODED: std::cell::Cell<Option<(usize, usize)>> =
        const { std::cell::Cell::new(None) };
}

pub(super) struct SetRepair {
    pub(super) outcome: RepairOutcome,
    // Lost input blocks found, for the recovery asked for while waiting.
    pub(super) lost: u64,
    // Ruled clean on another set's word, with no member read back.
    pub(super) vouched: bool,
}

// The one matrix a set's recovery blocks were computed with.
enum Matrix {
    // One code over every input block.
    Cauchy,
    // The blocks of `coverage` dealt round `cohorts` by index, each cohort
    // its own code of at most `1 << capacity_log2` recovery blocks; a
    // recovery block's cohort is its index round the cohorts too.
    Fft {
        coverage: Range<u64>,
        cohorts: u64,
        capacity_log2: i8,
    },
}

impl Matrix {
    fn of(set: &Par3Set) -> Option<(par3_rs::Fingerprint, Self)> {
        let [only] = set.matrix_packets() else {
            return None;
        };
        let matrix = match only.body() {
            PacketBody::CauchyMatrix(_) => Self::Cauchy,
            PacketBody::FftMatrix(fft) => {
                let count = set.block_count();
                let range = fft.range;
                let coverage = match range.covers_all() {
                    true => 0..count,
                    false if range.first < range.end && range.end <= count => {
                        range.first..range.end
                    }
                    false => return None,
                };
                Self::Fft {
                    coverage,
                    cohorts: fft.interleave.checked_add(1)?,
                    capacity_log2: fft.max_recovery_blocks_log2,
                }
            }
            _ => return None,
        };
        Some((only.hash(), matrix))
    }

    // Whether the recovery rows rebuild the lost blocks: as many rows as
    // blocks, and under FFT that many in every cohort, over blocks the
    // matrix covers.
    fn rebuilds(&self, lost: &[u64], rows: &[u64]) -> bool {
        match self {
            Self::Cauchy => rows.len() >= lost.len(),
            Self::Fft {
                coverage, cohorts, ..
            } => {
                let have = by_cohort(rows, *cohorts);
                lost.iter().all(|block| coverage.contains(block))
                    && by_cohort(lost, *cohorts)
                        .iter()
                        .all(|(cohort, lost)| have.get(cohort).map_or(0, Vec::len) >= lost.len())
            }
        }
    }
}

// Indices grouped by their cohort, ascending in each.
fn by_cohort(indices: &[u64], cohorts: u64) -> BTreeMap<u64, Vec<u64>> {
    let mut grouped: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for &index in indices {
        grouped.entry(index % cohorts).or_default().push(index);
    }
    grouped
}

// Recovery blocks the set can spend: computed with its one matrix, carried
// with it, and of the set's block size. Ascending.
pub(super) fn usable_recovery(set: &Par3Set, payloads: &Payloads) -> Vec<u64> {
    let Some((matrix, _)) = Matrix::of(set) else {
        return Vec::new();
    };
    let mut rows: Vec<u64> = payloads
        .recovery
        .iter()
        .filter(|row| row.matrix == matrix && row.present && row.payload.len() == set.block_size())
        .map(|row| row.index)
        .collect();
    rows.sort_unstable();
    rows.dedup();
    rows
}

// The input blocks the set carries as Data packets whose bytes every
// extent naming the block vouches for by its fingerprint. A block some
// extent of has no fingerprint is not vouched for, and is not carried, nor
// is one whose bytes do not read back.
fn carried<'p>(
    set: &Par3Set,
    layout: &BlockLayout,
    (payloads, volumes): (&'p Payloads, &Volumes),
    access: &mut dyn MemberAccess,
) -> BTreeMap<u64, &'p PayloadRef> {
    let mut carried = BTreeMap::new();
    let mut piece = Vec::new();
    for (index, data) in &payloads.data {
        if data.len() > set.block_size() || carried.contains_key(index) {
            continue;
        }
        if vouched(layout, *index, (data, volumes, &mut piece), access) {
            carried.insert(*index, data);
        }
    }
    carried
}

fn vouched(
    layout: &BlockLayout,
    block: u64,
    (data, volumes, piece): (&PayloadRef, &Volumes, &mut Vec<u8>),
    access: &mut dyn MemberAccess,
) -> bool {
    let Some(locations) = layout.locations(block) else {
        return false;
    };
    let mut any = false;
    for location in locations.iter() {
        let Some(extent) = layout
            .files()
            .get(location.file)
            .and_then(|shape| shape.extents.get(location.extent))
        else {
            return false;
        };
        let ExtentKind::Block {
            offset,
            fingerprint: Some(expected),
            ..
        } = extent.kind
        else {
            return false;
        };
        let length = extent.range.end - extent.range.start;
        let mut hash = FingerprintHasher::new();
        let start = offset.min(data.len());
        let end = offset.saturating_add(length).min(data.len()).max(start);
        let mut at = start;
        while at < end {
            let take = (end - at).min(READ);
            piece.resize(take as usize, 0);
            if !volumes.read(data, at, piece, access) {
                return false;
            }
            hash.update(piece);
            at += take;
        }
        hash.update_zeros(length - (end - start));
        if hash.finalize() != expected {
            return false;
        }
        any = true;
    }
    any
}

pub(super) fn repair_set(
    (set, payloads, volumes): (&Par3Set, &mut Payloads, &Volumes),
    bound: &BTreeMap<String, MemberId>,
    (grid, hashers): (&crate::grid::Grid, &mut super::hashing::Hashers),
    coming: bool,
    budget: Budget,
    access: &mut dyn MemberAccess,
) -> SetRepair {
    // The ranges the bytes proved bad, which a repair that cannot rebuild
    // them reports to the namespace, so the members' coverage says what the
    // set found: damage only the set's fingerprints can see arrived marked
    // clean.
    let mut proven: Vec<(MemberId, ByteRange)> = Vec::new();
    let failed = |lost: u64,
                  reachable: u64,
                  proven: &[(MemberId, ByteRange)],
                  access: &mut dyn MemberAccess| {
        for &(member, range) in proven {
            access.found_damaged(member, range);
        }
        SetRepair {
            outcome: RepairOutcome::Impossible {
                damaged: lost,
                reachable,
            },
            lost,
            vouched: false,
        }
    };
    // Every file bound, each to a member of the length the set describes
    // that another set already ruled clean as it stands: the set rules the
    // same without reading one back. A file unbound, or of another length,
    // is the set's own to check, and it reads them all.
    let vouched = !set.files().is_empty()
        && set.files().iter().all(|file| {
            bound.get(file.path()).is_some_and(|&member| {
                access.vouched(member) && access.length(member) == Some(file.size())
            })
        });
    if vouched {
        return SetRepair {
            outcome: RepairOutcome::Clean,
            lost: 0,
            vouched: true,
        };
    }
    let mut options = ExecutionOptions::default();
    options.workers = budget.threads();
    options.read_strategy = read_strategy(budget.storage);
    // The layout grows with the set's blocks and is held outside the grant: a floor of the set's size.
    let Ok(layout) = BlockLayout::new(set, &options).map(Arc::new) else {
        return failed(0, 0, &proven, access);
    };
    let memory = budget.memory_or(super::REPAIR_MEMORY_LIMIT);
    let members: Vec<Option<MemberId>> = set
        .files()
        .iter()
        .map(|file| bound.get(file.path()).copied())
        .collect();
    // What each member's decoded articles ruled as they came, for a member
    // of the length its file is described at.
    let id = super::hashing::set_id(set);
    let ruled: Vec<Option<ExtentVerdicts>> = members
        .iter()
        .enumerate()
        .map(|(file, member)| {
            let member = (*member)?;
            let len = layout.files().get(file)?.len;
            (access.length(member) == Some(len))
                .then(|| hashers.ruled(member, &id, file))
                .flatten()
        })
        .collect();
    let evidences = verify_files(
        &layout,
        (&members, ruled),
        &options,
        &budget,
        memory,
        access,
    );
    // The extents the members did not prove, with the member each would go
    // back into.
    let mut unproven = Vec::new();
    let mut rewrite = BTreeSet::new();
    for (index, member) in members.iter().copied().enumerate() {
        let Some(shape) = layout.files().get(index) else {
            return failed(0, 0, &proven, access);
        };
        match (member, &evidences[index]) {
            (_, Some(evidence)) if evidence.complete => continue,
            (Some(member), Some(evidence)) => {
                proven.extend(damaged(shape, &evidence.verdicts).map(|range| (member, range)));
                unproven.extend(
                    unresolved(shape, &evidence.verdicts).map(|extent| (Some(member), extent)),
                );
            }
            (member, _) => unproven.extend(shape.extents.iter().map(|extent| (member, extent))),
        }
        rewrite.insert(index);
    }
    // The extents the members proved that an unproven extent of a member
    // names, by fingerprint and length: only those can be copied.
    let wanted: BTreeSet<_> = unproven
        .iter()
        .filter(|(member, _)| member.is_some())
        .filter_map(|(_, extent)| sum(extent))
        .collect();
    let mut held = BTreeMap::new();
    for (index, (member, evidence)) in members.iter().copied().zip(evidences).enumerate() {
        let (false, Some(member), Some(evidence), Some(shape)) = (
            wanted.is_empty(),
            member,
            evidence,
            layout.files().get(index),
        ) else {
            continue;
        };
        for extent in verdicted(shape, &evidence.verdicts, ExtentVerdict::Intact) {
            if let Some(key) = sum(&extent).filter(|key| wanted.contains(key)) {
                held.entry(key).or_insert((member, extent.range));
            }
        }
    }
    #[cfg(test)]
    HELD.with(|count| count.set(held.len()));
    // A file the namespace has no room to rebuild is solved as any other,
    // since the set's recovery blocks span it, but nothing is written into
    // it, and the set then says it could not repair what it covers.
    let withheld: BTreeSet<usize> = rewrite
        .iter()
        .copied()
        .filter(|&file| member_of(set, bound, file).is_some_and(|member| access.withheld(member)))
        .collect();
    if !withheld.is_empty() {
        for (member, _) in &mut unproven {
            *member = member.filter(|member| !access.withheld(*member));
        }
    }
    // Every extent not proven of a member that is written is written, copied
    // or rebuilt, and each rewritten file's inline tails with them.
    let tails = rewrite
        .iter()
        .filter(|file| !withheld.contains(file))
        .filter(|&&file| member_of(set, bound, file).is_some())
        .filter_map(|&file| layout.files().get(file))
        .flat_map(|shape| shape.extents.iter())
        .map(|extent| match &extent.kind {
            ExtentKind::Inline(bytes) => bytes.len() as u64,
            _ => 0,
        })
        .sum::<u64>();
    let writes = unproven
        .iter()
        .filter(|(member, _)| member.is_some())
        .map(|(_, extent)| extent.range.end.saturating_sub(extent.range.start))
        .fold(tails, u64::saturating_add);
    // Each is written twice: into the staged output, and into the member
    // while the staged output still stands.
    if writes > 0 {
        access.will_write(writes.saturating_mul(2));
    }
    let copied = copy_held(&held, &unproven, memory.max(READ), access);
    proven.retain(|(member, range)| !copied.contains(&(*member, range.start, range.end)));
    let lost: BTreeSet<u64> = unproven
        .iter()
        .filter(|(member, extent)| {
            member.is_none_or(|member| {
                !copied.contains(&(member, extent.range.start, extent.range.end))
            })
        })
        .filter_map(|(_, extent)| block(extent))
        .collect();
    let count = lost.len() as u64;
    if rewrite.is_empty() {
        return SetRepair {
            outcome: RepairOutcome::Clean,
            lost: 0,
            vouched: false,
        };
    }
    let rebuilt = count + copied.len() as u64;
    // The recovery blocks are read only as a repair spends them, each
    // authenticated by the read that spends it: by the repair session's own
    // check by columns, and by `Solve::read_recovery` by whole blocks. A
    // block that does not authenticate is left out and the repair tried
    // again with the blocks left; only by whole blocks, so the session's
    // repair by columns runs once. Every copy is checked up front only when
    // the set is short and settling left out blocks whose copies conflict,
    // or its repair by columns failed with a copy not yet authenticated: the
    // session was handed the first copy of each block, and a further copy
    // may be the block. Where a copy then fails, the columns are repaired
    // once more, from the copies that passed.
    let mut by_columns = withheld.is_empty() && !columns::whole_only();
    let mut checked = false;
    // The blocks left out one at a time, each by the rebuild that spent it.
    // Past `ONE_AT_A_TIME` of them, the blocks a rebuild would spend are
    // authenticated ahead of it, and those that fail left out together.
    let mut left_out = 0;
    loop {
        if left_out >= ONE_AT_A_TIME {
            let lost: Vec<u64> = lost.iter().copied().collect();
            let cohorts = match Matrix::of(set) {
                Some((_, Matrix::Fft { cohorts, .. })) => cohorts,
                _ => 1,
            };
            let need = by_cohort(&lost, cohorts)
                .into_iter()
                .map(|(cohort, lost)| (cohort, lost.len()))
                .collect();
            let whole = held_whole(memory);
            authenticate_ahead(set, payloads, volumes, (cohorts, &need), whole, access);
        }
        let mut forgot = None;
        let mut passed = HashSet::new();
        let mut again = false;
        let ruled = 'attempt: {
            let payloads = &*payloads;
            let carried = carried(set, &layout, (payloads, volumes), access);
            let lost: Vec<u64> = lost
                .iter()
                .copied()
                .filter(|block| !carried.contains_key(block))
                .collect();
            let available = usable_recovery(set, payloads);
            let matrix = Matrix::of(set);
            let rebuilds = lost.is_empty()
                || matrix
                    .as_ref()
                    .is_some_and(|(_, matrix)| matrix.rebuilds(&lost, &available));
            // By columns where the plan prices them cheaper, or where they
            // need no more blocks than the set holds and whole blocks need
            // more.
            if std::mem::take(&mut by_columns) && !lost.is_empty() {
                let plan = columns::Plan {
                    set,
                    packets: &payloads.packets,
                    volumes,
                    files: set
                        .files()
                        .iter()
                        .zip(&members)
                        .enumerate()
                        .map(|(index, (file, &member))| {
                            let len = member.and_then(|member| access.length(member));
                            let source = columns::source(member, index);
                            (
                                file.path().to_owned(),
                                source,
                                columns::File { member, len },
                            )
                        })
                        .collect(),
                    damage: located_damage(&unproven, &copied, grid),
                    rebuilds,
                    memory,
                    workers: budget.threads(),
                    read_strategy: read_strategy(budget.storage),
                };
                match columns::repair(&plan, access) {
                    columns::Columns::Repaired(_) => {
                        break 'attempt Some(SetRepair {
                            outcome: RepairOutcome::Repaired { slices: rebuilt },
                            lost: count,
                            vouched: false,
                        });
                    }
                    columns::Columns::Short(need) if !rebuilds && coming => {
                        break 'attempt Some(SetRepair {
                            outcome: RepairOutcome::Waiting,
                            lost: need.min(count),
                            vouched: false,
                        });
                    }
                    columns::Columns::Failed if !rebuilds && !checked && payloads.unproven() => {
                        again = true;
                        break 'attempt None;
                    }
                    _ => {}
                }
            }
            if !rebuilds {
                if payloads.conflicted && !checked {
                    break 'attempt None;
                }
                if coming {
                    break 'attempt Some(SetRepair {
                        outcome: RepairOutcome::Waiting,
                        lost: count,
                        vouched: false,
                    });
                }
                break 'attempt Some(failed(count, available.len() as u64, &proven, access));
            }
            let unwritten = SetRepair {
                outcome: RepairOutcome::Impossible {
                    damaged: withheld
                        .iter()
                        .filter_map(|&file| layout.files().get(file))
                        .flat_map(|shape| shape.extents.iter().filter_map(|extent| block(&extent)))
                        .collect::<BTreeSet<u64>>()
                        .len() as u64,
                    reachable: available.len() as u64,
                },
                lost: count,
                vouched: false,
            };
            let writes: BTreeSet<usize> = rewrite.difference(&withheld).copied().collect();
            if writes.is_empty() {
                break 'attempt Some(unwritten);
            }
            let rows = match &matrix {
                Some((_, Matrix::Cauchy)) => &available[..lost.len()],
                _ => &available[..],
            };
            let solve = Solve {
                set,
                payloads,
                volumes,
                layout: &layout,
                bound,
                rewrite: &writes,
                carried: &carried,
                lost: &lost,
                rows,
                limits: CodecLimits::new(memory),
                memory,
                whole: held_whole(memory),
                passed: RefCell::new(HashSet::new()),
                failed: std::cell::Cell::new(None),
            };
            let solved = solve.write_carried(access).and_then(|()| match &matrix {
                _ if lost.is_empty() => Some(()),
                Some((_, Matrix::Cauchy)) => solve.run(access),
                Some((
                    _,
                    Matrix::Fft {
                        coverage,
                        cohorts,
                        capacity_log2,
                    },
                )) => solve.fft(coverage, *cohorts, *capacity_log2, access),
                None => None,
            });
            passed = solve.passed.take();
            if solved.is_none() {
                forgot = solve.failed.take();
                if forgot.is_some() {
                    break 'attempt None;
                }
                break 'attempt Some(failed(count, available.len() as u64, &proven, access));
            }
            write_tails(&layout, set, bound, &writes, access);
            if !withheld.is_empty() {
                break 'attempt Some(unwritten);
            }
            Some(SetRepair {
                outcome: RepairOutcome::Repaired { slices: rebuilt },
                lost: count,
                vouched: false,
            })
        };
        payloads.note_passed(passed);
        if let Some(ruled) = ruled {
            return ruled;
        }
        // A copy that is not there to forget is settled by checking them all.
        if forgot.is_some_and(|hash| payloads.forget(hash)) {
            left_out += 1;
        } else {
            checked = true;
            let failed = payloads.check(volumes, held_whole(memory), access);
            by_columns = again && failed;
        }
    }
}

// How many recovery blocks a repair leaves out one at a time, each costing
// a rebuild begun again and the set's blocks settled again, before it
// authenticates ahead.
const ONE_AT_A_TIME: u32 = 8;

// Authenticate the recovery blocks a rebuild would spend before it spends
// them: in each cohort of `cohorts`, the first as many usable ones that
// authenticate as `need` names for it, lowest first, as the rebuild takes
// them. The blocks that fail are left out together and the set's blocks
// settled once, and the blocks that took their place authenticated in turn,
// so a set with many damaged blocks settles as often as a block has copies,
// not once per damaged block.
fn authenticate_ahead(
    set: &Par3Set,
    payloads: &mut Payloads,
    volumes: &Volumes,
    (cohorts, need): (u64, &BTreeMap<u64, usize>),
    whole: u64,
    access: &mut dyn MemberAccess,
) {
    let Some((matrix, _)) = Matrix::of(set) else {
        return;
    };
    let options = ExecutionOptions::default();
    loop {
        let mut passed = HashSet::new();
        let mut failed = HashSet::new();
        let mut sound: BTreeMap<u64, usize> = BTreeMap::new();
        for row in &payloads.recovery {
            let cohort = row.index % cohorts;
            let sound = sound.entry(cohort).or_default();
            if *sound >= need.get(&cohort).copied().unwrap_or(0) {
                continue;
            }
            if row.matrix != matrix || !row.present || row.payload.len() != set.block_size() {
                continue;
            }
            let hash = row.payload.packet_hash();
            if payloads.passed(&row.payload)
                || volumes.validate(&row.payload, &options, whole, access)
            {
                passed.insert(hash);
                *sound += 1;
            } else {
                failed.insert(hash);
            }
        }
        payloads.note_passed(passed);
        if failed.is_empty() {
            return;
        }
        payloads.forget_all(&failed);
    }
}

// The longest packet a check holds whole while it hashes it: a quarter of
// the memory granted, and never less than a piece. A longer one is hashed
// a piece at a time.
fn held_whole(memory: u64) -> u64 {
    (memory / 4).max(PIECE)
}

// The damage the articles located in the extents of members not proven and
// not copied: what of each no article vouched for.
fn located_damage(
    unproven: &[(Option<MemberId>, FileExtent)],
    copied: &BTreeSet<(MemberId, u64, u64)>,
    grid: &crate::grid::Grid,
) -> par3_rs::session::DamageMap {
    let mut damage = par3_rs::session::DamageMap::new();
    let mut vouched: BTreeMap<MemberId, Vec<ByteRange>> = BTreeMap::new();
    for (member, extent) in unproven {
        let Some(member) = *member else {
            continue;
        };
        if copied.contains(&(member, extent.range.start, extent.range.end)) {
            continue;
        }
        let runs = vouched.entry(member).or_insert_with(|| {
            let mut runs = Vec::new();
            grid.vouched(member, crate::grid::WHOLE, 0, &mut runs);
            columns::in_order(runs)
        });
        let source = columns::source(Some(member), 0);
        columns::locate(&mut damage, source, extent.range.clone(), runs);
    }
    damage
}

// An extent's fingerprint and length, which name its bytes.
fn sum(extent: &FileExtent) -> Option<(par3_rs::Fingerprint, u64)> {
    match extent.kind {
        ExtentKind::Block {
            fingerprint: Some(fingerprint),
            ..
        } => Some((fingerprint, extent.range.end - extent.range.start)),
        _ => None,
    }
}

// An extent is its bytes: one a member did not prove whose fingerprint an
// extent another member proved carries is those bytes, copied from it, and
// costs no recovery block. Each copied, as its member and range. It is
// copied a piece of at most `piece` bytes at a time, so an extent no longer
// than a piece is one read and one write; one whose piece does not read is
// not copied, and the pieces before it are written by then.
fn copy_held(
    held: &BTreeMap<(par3_rs::Fingerprint, u64), (MemberId, Range<u64>)>,
    unproven: &[(Option<MemberId>, FileExtent)],
    piece: u64,
    access: &mut dyn MemberAccess,
) -> BTreeSet<(MemberId, u64, u64)> {
    let piece = piece.max(1);
    let mut copied = BTreeSet::new();
    let mut bytes = Vec::new();
    for (member, extent) in unproven {
        let (Some(into), Some((holder, from))) =
            (member, sum(extent).and_then(|key| held.get(&key)))
        else {
            continue;
        };
        let mut at = from.start;
        let whole = loop {
            let end = from.end.min(at.saturating_add(piece));
            let range = ByteRange::new(at, end);
            bytes.clear();
            if !access.read(*holder, range, &mut bytes) || bytes.len() as u64 != range.len() {
                break false;
            }
            access.write_repaired(*into, extent.range.start + (at - from.start), &bytes);
            at = end;
            if at >= from.end {
                break true;
            }
        };
        if whole {
            copied.insert((*into, extent.range.start, extent.range.end));
        }
    }
    copied
}

// The most threads one verification read is sized to spread its hashing
// over. A pool this wide or narrower splits each read across every thread;
// a wider one hashes a read's whole-file hash and its blocks side by side,
// two tasks, since a split's cost grows with the pool's width.
const SPLIT_THREADS: u64 = 4;

// How much of a member one verification read takes: inside a pool, as much
// as lets the verifier spread its hashing over the pool's threads, par3-rs's
// `POOL_HASH_BYTES` for each up to `SPLIT_THREADS` of them, within the
// quarter of the memory granted that PAR2's check stages in too; outside
// one, `READ`.
fn verify_window(memory: u64) -> u64 {
    if rayon::current_thread_index().is_none() {
        return READ;
    }
    let threads = (rayon::current_num_threads() as u64).min(SPLIT_THREADS);
    (par3_rs::POOL_HASH_BYTES as u64)
        .saturating_mul(threads)
        .min(memory / 4)
        .max(READ)
}

// The read shape par3-rs takes for a source it reads itself, as PAR2 picks
// it: readahead in file order on a spinning disk; at its positions, from
// several threads at once, anywhere else, and where the kind is not known.
// The members and volumes weaver hands par3-rs read neither way (they do
// not read positioned), so this names the choice rather than changing a
// read.
pub(super) fn read_strategy(storage: Storage) -> par3_rs::runtime::ReadStrategy {
    match storage {
        Storage::Rotating => par3_rs::runtime::ReadStrategy::prefetch(),
        _ => par3_rs::runtime::ReadStrategy::positioned(),
    }
}

// How many of `members` are verified at once by `threads`: no more reads of
// `READ` bytes in flight than a quarter of the memory granted holds, by the
// rule PAR2's check narrows by.
fn verified_at_once(memory: u64, threads: usize, members: usize) -> usize {
    crate::verify_pool::workers(memory / 4, READ, threads.min(members))
}

// What each file's member proves, in the set's file order: `None` for a file
// no member is bound to, or whose member could not be verified at all.
//
// On flash, inside a pool of more than one thread, the members whose bytes
// lie whole in their files are verified side by side, each read `READ`
// bytes at a time through a handle that reads from any thread, as many at
// once as the pool has threads and the memory granted holds reads of. Every
// other member, and every member on any other storage, is verified one at a
// time on this thread, in file order, as `evidence` reads it. Either way
// each member's runs that arrived are read once and the evidence is the
// same.
fn verify_files(
    layout: &Arc<BlockLayout>,
    (members, ruled): (&[Option<MemberId>], Vec<Option<ExtentVerdicts>>),
    options: &ExecutionOptions,
    budget: &Budget,
    memory: u64,
    access: &mut dyn MemberAccess,
) -> Vec<Option<Proof>> {
    let mut found: Vec<Option<Proof>> = members.iter().map(|_| None).collect();
    let mut done = vec![false; members.len()];
    let window = verify_window(memory);
    // A member its articles ruled as they came is read back only where
    // they left it unknown.
    for (index, ruled) in ruled.into_iter().enumerate() {
        let (Some(ruled), Some(member)) = (ruled, members[index]) else {
            continue;
        };
        let ahead = budget.storage == Storage::Rotating;
        found[index] = rest(
            layout,
            (index, member, ruled),
            options,
            (window, ahead),
            access,
        );
        done[index] = true;
    }
    let members: Vec<Option<MemberId>> = members
        .iter()
        .zip(&done)
        .map(|(member, done)| member.filter(|_| !done))
        .collect();
    let members = &members[..];
    let candidates = members
        .iter()
        .enumerate()
        .filter(|(index, member)| member.is_some() && *index < layout.files().len())
        .count();
    let side_by_side = budget.storage == Storage::Flash
        && rayon::current_thread_index().is_some()
        && rayon::current_num_threads() > 1
        && candidates > 1
        && verified_at_once(memory, rayon::current_num_threads(), candidates) > 1;
    if side_by_side {
        let shared = shared_files(layout, members, access);
        let workers = verified_at_once(memory, rayon::current_num_threads(), shared.len());
        for (index, evidence) in verify_shared(layout, &shared, options, workers) {
            found[index] = evidence.as_ref().map(Proof::of);
            done[index] = true;
        }
    }
    let ahead = budget.storage == Storage::Rotating;
    for (index, member) in members.iter().enumerate() {
        if done[index] {
            continue;
        }
        found[index] = member
            .and_then(|member| evidence(layout, index, member, options, window, ahead, access))
            .as_ref()
            .map(Proof::of);
    }
    found
}

// What a member's bytes prove of its file: each extent's verdict, and
// whether every protected extent is intact at the described length.
pub(super) struct Proof {
    verdicts: ExtentVerdicts,
    complete: bool,
}

impl Proof {
    fn of(evidence: &FileEvidence) -> Self {
        Self {
            verdicts: evidence.verdicts().clone(),
            complete: evidence.protected_complete(),
        }
    }
}

// The rest of a member of the described length whose decoded articles
// ruled `ruled`: only the extents they left unknown are read back, each by
// its own range, `window` bytes at a time. An extent any byte of which
// never arrived stays unknown without a read, and is rebuilt. An extent
// they ruled damaged stays damaged. With `ahead`, for a rotating
// disk, the storage is asked to start reading each next window of a range
// once the current one has begun to read, as `evidence` asks.
fn rest(
    layout: &Arc<BlockLayout>,
    (file, member, mut ruled): (usize, MemberId, ExtentVerdicts),
    options: &ExecutionOptions,
    (window, ahead): (u64, bool),
    access: &mut dyn MemberAccess,
) -> Option<Proof> {
    let shape = layout.files().get(file)?;
    if ruled.len() != shape.extents.len() {
        return None;
    }
    let mut open: Vec<Range<u64>> = Vec::new();
    let mut runs = Vec::new();
    for (index, verdict) in ruled.iter().enumerate() {
        if verdict != ExtentVerdict::Unknown {
            continue;
        }
        let range = shape.extents.range(index)?;
        // An extent some of which never arrived cannot be intact: it is
        // lost without a read.
        runs.clear();
        access.arrived(member, ByteRange::new(range.start, range.end), &mut runs);
        if runs[..] != [ByteRange::new(range.start, range.end)] && !range.is_empty() {
            continue;
        }
        match open.last_mut() {
            Some(last) if last.end == range.start => last.end = range.end,
            _ => open.push(range),
        }
    }
    if !open.is_empty() {
        let snapshot = SourceSnapshot {
            len: shape.len,
            generation: 0,
        };
        let source = SourceId(u64::from(member.0));
        let mut verifier =
            StreamingVerifier::new(Arc::clone(layout), file, source, snapshot, options.clone())
                .ok()?;
        verifier.set_pool_hashing(rayon::current_thread_index().is_some());
        let mut bytes = Vec::new();
        for range in &open {
            let mut offset = range.start;
            while offset < range.end {
                let end = range.end.min(offset.saturating_add(window));
                runs.clear();
                access.arrived(member, ByteRange::new(offset, end), &mut runs);
                let mut advised = !ahead || end >= range.end;
                for run in &runs {
                    bytes.clear();
                    let read =
                        access.read(member, *run, &mut bytes) && bytes.len() as u64 == run.len();
                    if !advised {
                        let next = ByteRange::new(end, range.end.min(end.saturating_add(window)));
                        advised = access.advise(member, next);
                    }
                    if read {
                        verifier.feed(run.start, &bytes).ok()?;
                    }
                }
                offset = end;
            }
        }
        let read = verifier.finish();
        for (index, verdict) in read.verdicts().iter().enumerate() {
            if ruled.get(index) == Some(ExtentVerdict::Unknown) {
                ruled.set(index, verdict);
            }
        }
    }
    let complete = ruled
        .iter()
        .all(|verdict| matches!(verdict, ExtentVerdict::Intact | ExtentVerdict::Unprotected));
    Some(Proof {
        verdicts: ruled,
        complete,
    })
}

// A member to verify through a handle: its file's index, the member, the
// length verified, the runs of it that arrived, at most `READ` bytes each,
// and the handle that reads them.
struct SharedFile {
    file: usize,
    member: MemberId,
    len: u64,
    runs: Vec<ByteRange>,
    read: Box<dyn SharedRead>,
}

// The members whose runs that arrived a handle reads, in file order.
fn shared_files(
    layout: &BlockLayout,
    members: &[Option<MemberId>],
    access: &mut dyn MemberAccess,
) -> Vec<SharedFile> {
    let mut shared = Vec::new();
    for (file, member) in members.iter().enumerate() {
        let (Some(member), Some(shape)) = (*member, layout.files().get(file)) else {
            continue;
        };
        let Some(len) = access.length(member).map(|len| len.min(shape.len)) else {
            continue;
        };
        let mut runs = Vec::new();
        let mut offset = 0;
        while offset < len {
            let end = len.min(offset.saturating_add(READ));
            access.arrived(member, ByteRange::new(offset, end), &mut runs);
            offset = end;
        }
        if let Some(read) = access.shared(member, &runs) {
            shared.push(SharedFile {
                file,
                member,
                len,
                runs,
                read,
            });
        }
    }
    shared
}

// Each shared member's evidence, `workers` members at a time on the pool
// this runs in, by file index.
fn verify_shared(
    layout: &Arc<BlockLayout>,
    shared: &[SharedFile],
    options: &ExecutionOptions,
    workers: usize,
) -> Vec<(usize, Option<FileEvidence>)> {
    let next = AtomicUsize::new(0);
    let found = Mutex::new(Vec::with_capacity(shared.len()));
    let work = || {
        let mut bytes = Vec::new();
        while let Some(member) = shared.get(next.fetch_add(1, Ordering::Relaxed)) {
            let evidence = shared_evidence(layout, member, options, &mut bytes);
            found
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((member.file, evidence));
        }
    };
    rayon::scope(|scope| {
        for _ in 1..workers.max(1) {
            scope.spawn(|_| work());
        }
        work();
    });
    found.into_inner().unwrap_or_else(PoisonError::into_inner)
}

// What one shared member's bytes prove, as `evidence` would find it: each
// run that arrived read through the handle, and one that does not read back
// left unknown. Hashing joins on the pool at each read.
fn shared_evidence(
    layout: &Arc<BlockLayout>,
    shared: &SharedFile,
    options: &ExecutionOptions,
    bytes: &mut Vec<u8>,
) -> Option<FileEvidence> {
    let snapshot = SourceSnapshot {
        len: shared.len,
        generation: 0,
    };
    let source = SourceId(u64::from(shared.member.0));
    let mut verifier = StreamingVerifier::new(
        Arc::clone(layout),
        shared.file,
        source,
        snapshot,
        options.clone(),
    )
    .ok()?;
    verifier.set_pool_hashing(true);
    for run in &shared.runs {
        bytes.clear();
        bytes.resize(usize::try_from(run.len()).ok()?, 0);
        if shared.read.read_at(run.start, bytes) {
            verifier.feed(run.start, bytes).ok()?;
        }
    }
    Some(verifier.finish())
}

// What the member's bytes prove against its description, read `window`
// bytes at a time, each piece by the runs of it that arrived. A set's
// blocks are judged over the described range alone, so bytes a member
// carries past it are not read; a hole leaves unknown only the extents it
// touches, and a run that does not read back leaves those it holds unknown,
// and the reading carries on past it. Inside a pool the verifier hashes on
// it: a repair runs inside the pool granted to repairs, never on the async
// runtime. With `ahead`, for a rotating disk, the storage is asked to start
// reading each next window once the current one has begun to read.
fn evidence(
    layout: &Arc<BlockLayout>,
    file: usize,
    member: MemberId,
    options: &ExecutionOptions,
    window: u64,
    ahead: bool,
    access: &mut dyn MemberAccess,
) -> Option<FileEvidence> {
    let described = layout.files().get(file)?.len;
    let len = access.length(member)?.min(described);
    let snapshot = SourceSnapshot { len, generation: 0 };
    let source = SourceId(u64::from(member.0));
    let mut verifier =
        StreamingVerifier::new(Arc::clone(layout), file, source, snapshot, options.clone()).ok()?;
    verifier.set_pool_hashing(rayon::current_thread_index().is_some());
    let mut bytes = Vec::new();
    let mut runs = Vec::new();
    let mut offset = 0;
    while offset < len {
        let end = len.min(offset.saturating_add(window));
        runs.clear();
        access.arrived(member, ByteRange::new(offset, end), &mut runs);
        let mut advised = !ahead || end >= len;
        for run in &runs {
            bytes.clear();
            let read = access.read(member, *run, &mut bytes) && bytes.len() as u64 == run.len();
            if !advised {
                let next = ByteRange::new(end, len.min(end.saturating_add(window)));
                advised = access.advise(member, next);
            }
            if read {
                verifier.feed(run.start, &bytes).ok()?;
            }
        }
        offset = end;
    }
    Some(verifier.finish())
}

// The extents of the file the evidence does not prove intact.
fn unresolved<'a>(
    shape: &'a FileLayout,
    evidence: &'a ExtentVerdicts,
) -> impl Iterator<Item = FileExtent> + 'a {
    verdicted(shape, evidence, ExtentVerdict::Unknown).chain(verdicted(
        shape,
        evidence,
        ExtentVerdict::Damaged,
    ))
}

// The extents of the file the evidence gives `verdict`.
fn verdicted<'a>(
    shape: &'a FileLayout,
    evidence: &'a ExtentVerdicts,
    verdict: ExtentVerdict,
) -> impl Iterator<Item = FileExtent> + 'a {
    shape
        .extents
        .iter()
        .zip(evidence.iter())
        .filter(move |(_, given)| *given == verdict)
        .map(|(extent, _)| extent)
}

// The member ranges of the file whose bytes disagreed with the set.
fn damaged<'a>(
    shape: &'a FileLayout,
    evidence: &'a ExtentVerdicts,
) -> impl Iterator<Item = ByteRange> + 'a {
    shape
        .extents
        .iter()
        .zip(evidence.iter())
        .filter(|(_, verdict)| matches!(verdict, ExtentVerdict::Damaged))
        .map(|(extent, _)| ByteRange::new(extent.range.start, extent.range.end))
}

fn block(extent: &FileExtent) -> Option<u64> {
    match extent.kind {
        ExtentKind::Block { index, .. } => Some(index),
        _ => None,
    }
}

// Where a block extent and a stripe of the block meet: the member offset of
// the shared bytes and their place in the stripe.
fn overlap(extent: &FileExtent, stripe: &Range<u64>) -> Option<(u64, Range<usize>)> {
    let ExtentKind::Block { offset, .. } = extent.kind else {
        return None;
    };
    let start = offset.max(stripe.start);
    let end = (offset + (extent.range.end - extent.range.start)).min(stripe.end);
    (start < end).then(|| {
        let at = extent.range.start + (start - offset);
        let into = (start - stripe.start) as usize..(end - stripe.start) as usize;
        (at, into)
    })
}

// One rebuild: the lost blocks, the recovery rows spent on them, the
// blocks the set carries, and the members the rebuilt bytes go back into.
struct Solve<'a> {
    set: &'a Par3Set,
    payloads: &'a Payloads,
    volumes: &'a Volumes,
    layout: &'a BlockLayout,
    bound: &'a BTreeMap<String, MemberId>,
    rewrite: &'a BTreeSet<usize>,
    carried: &'a BTreeMap<u64, &'a PayloadRef>,
    lost: &'a [u64],
    rows: &'a [u64],
    limits: CodecLimits,
    // The memory granted the repair, which an FFT decode runs within.
    memory: u64,
    // The longest packet a check of one holds whole.
    whole: u64,
    // The packets of the recovery blocks spent that authenticated as they
    // were read, and the one that did not.
    passed: RefCell<HashSet<par3_rs::Fingerprint>>,
    failed: std::cell::Cell<Option<par3_rs::Fingerprint>>,
}

impl Solve<'_> {
    // `out` of a recovery block from `offset`. A block the scan admitted
    // unchecked is authenticated on its first read: its packet is read
    // whole once and hashed, and the bytes come from that read; one longer
    // than `whole` is hashed a piece at a time and read after. One that
    // does not authenticate is named, so the set leaves it out.
    fn read_recovery(
        &self,
        payload: &PayloadRef,
        offset: u64,
        out: &mut [u8],
        access: &mut dyn MemberAccess,
    ) -> bool {
        let hash = payload.packet_hash();
        if !self.payloads.passed(payload) && !self.passed.borrow().contains(&hash) {
            if !self
                .volumes
                .validate(payload, &ExecutionOptions::default(), self.whole, access)
            {
                self.failed.set(Some(hash));
                return false;
            }
            self.passed.borrow_mut().insert(hash);
        }
        self.volumes.read(payload, offset, out, access)
    }

    // Each carried block, into every damaged file that names it, a stripe
    // at a time as wide as the memory limit; past its payload a block is
    // zero. `None` once one does not read back.
    fn write_carried(&self, access: &mut dyn MemberAccess) -> Option<()> {
        let size = self.set.block_size();
        let width = size.min(self.limits.max_buffer_bytes).max(1);
        let mut stripe = Vec::new();
        for (&index, data) in self.carried {
            let mut start = 0;
            while start < size {
                let end = size.min(start + width);
                stripe.clear();
                stripe.resize(usize::try_from(end - start).ok()?, 0);
                let inside = data.len().saturating_sub(start).min(end - start);
                // The first stripe reads even an empty payload, as a read
                // of the whole block did.
                if (start == 0 || inside > 0)
                    && !self.volumes.read(
                        data,
                        start,
                        stripe.get_mut(..usize::try_from(inside).ok()?)?,
                        access,
                    )
                {
                    return None;
                }
                self.put(index, &(start..end), &stripe, access);
                start = end;
            }
        }
        Some(())
    }

    // Each cohort with a lost block decoded on its own, a stripe at a time
    // as the codec reads them; a cohort's last positions past the matrix's
    // range are zero.
    fn fft(
        &self,
        coverage: &Range<u64>,
        cohorts: u64,
        capacity_log2: i8,
        access: &mut dyn MemberAccess,
    ) -> Option<()> {
        let span = coverage.end - coverage.start;
        let geometry = FftGeometry::new(span.div_ceil(cohorts), capacity_log2).ok()?;
        // Within the memory granted: the codec narrows its stripes to fit.
        let mut options = ExecutionOptions::default();
        options.memory =
            par3_rs::runtime::MemoryBudget::new(usize::try_from(self.memory).unwrap_or(usize::MAX));
        let codec = FftCodec::new(geometry, options.clone()).ok()?;
        let access = RefCell::new(access);
        let rows = by_cohort(self.rows, cohorts);
        for (cohort, lost) in by_cohort(self.lost, cohorts) {
            let first = coverage.start + (cohort + cohorts - coverage.start % cohorts) % cohorts;
            let block = |local: usize| first + local as u64 * cohorts;
            let lost: Vec<usize> = lost
                .iter()
                .map(|index| ((index - first) / cohorts) as usize)
                .collect();
            // As many of the cohort's rows as it lost blocks, lowest first: a
            // row that does not authenticate is left out by the set, and the
            // next takes its place in the rebuild begun again.
            let recovery: BTreeMap<usize, &Row> = rows
                .get(&cohort)?
                .iter()
                .take(lost.len())
                .map(|&row| Some(((row / cohorts) as usize, self.recovery(row)?)))
                .collect::<Option<_>>()?;
            let indices: Vec<usize> = recovery.keys().copied().collect();
            let mut bytes = Vec::new();
            let refused = || EngineError::InvalidState("a PAR3 input did not read back");
            codec
                .decode(
                    self.set.block_size(),
                    &lost,
                    &indices,
                    |row, offset, out| {
                        match row {
                            FftInput::Original(local) if block(local) >= coverage.end => {
                                out.fill(0);
                            }
                            FftInput::Original(local) => {
                                let stripe = offset..offset + out.len() as u64;
                                let mut access = access.borrow_mut();
                                self.assemble(block(local), &stripe, &mut bytes, *access)
                                    .ok_or_else(refused)?;
                                out.copy_from_slice(&bytes);
                            }
                            FftInput::Recovery(local) => {
                                let row = recovery.get(&local).ok_or_else(refused)?;
                                let mut access = access.borrow_mut();
                                if !self.read_recovery(&row.payload, offset, out, *access) {
                                    return Err(refused());
                                }
                            }
                        }
                        Ok(())
                    },
                    |local, offset, rebuilt| {
                        let stripe = offset..offset + rebuilt.len() as u64;
                        self.put(block(local), &stripe, rebuilt, *access.borrow_mut());
                        Ok(())
                    },
                )
                .ok()?;
        }
        #[cfg(test)]
        DECODED.with(|decoded| decoded.set(Some((options.memory.limit(), options.memory.peak()))));
        Some(())
    }

    // The recovery block a row names, of the set's block size: a set may
    // carry two copies of one block.
    fn recovery(&self, row: u64) -> Option<&Row> {
        // The blocks lie in the order of their rows.
        let blocks = &self.payloads.recovery;
        let from = blocks.partition_point(|block| block.index < row);
        blocks[from..]
            .iter()
            .take_while(|block| block.index == row)
            .find(|block| block.payload.len() == self.set.block_size())
    }

    // The decoder holds two buffers per lost block and the matrix over them,
    // so the blocks are rebuilt a stripe at a time, each stripe as wide as
    // the memory limit leaves room for. The code is linear symbol by symbol,
    // so a stripe solves on its own.
    fn run(&self, access: &mut dyn MemberAccess) -> Option<()> {
        let field = for_set(&self.set.galois_field()).ok()?;
        let symbol = field.symbol_bytes() as u64;
        let count = self.lost.len() as u64;
        let matrix = count
            .checked_mul(count)?
            .checked_mul(2)?
            .checked_mul(symbol)?;
        let room = self.limits.max_buffer_bytes.checked_sub(matrix)? / (2 * count + 1);
        let width = room.min(self.set.block_size()) / symbol * symbol;
        if width == 0 {
            return None;
        }
        let mut start = 0;
        while start < self.set.block_size() {
            let stripe = start..self.set.block_size().min(start + width);
            let recovered = self.stripe(field.clone(), &stripe, access)?;
            self.write_back(&stripe, &recovered, access);
            start = stripe.end;
        }
        Some(())
    }

    fn stripe(
        &self,
        field: AnyField,
        stripe: &Range<u64>,
        access: &mut dyn MemberAccess,
    ) -> Option<Vec<RecoveredBlock>> {
        let geometry = Geometry {
            block_size: stripe.end - stripe.start,
            input_blocks: self.set.block_count(),
            recovery_blocks: self.rows.last()?.checked_add(1)?,
            first_recovery: 0,
        };
        let mut decoder = AnyDecoder::new(field, geometry, self.lost, self.rows, &self.limits)?;
        let mut bytes = Vec::new();
        for block in 0..self.set.block_count() {
            if self.lost.binary_search(&block).is_ok() {
                continue;
            }
            self.assemble(block, stripe, &mut bytes, access)?;
            decoder.add_input(block, &bytes)?;
        }
        bytes.resize((stripe.end - stripe.start) as usize, 0);
        for &row in self.rows {
            let recovery = self.recovery(row)?;
            if !self.read_recovery(&recovery.payload, stripe.start, &mut bytes, access) {
                return None;
            }
            decoder.add_recovery(row, &bytes)?;
        }
        decoder.solve()
    }

    // A stripe of a surviving input block: from the set when it carries
    // the block, and otherwise from every extent that names it.
    fn assemble(
        &self,
        block: u64,
        stripe: &Range<u64>,
        bytes: &mut Vec<u8>,
        access: &mut dyn MemberAccess,
    ) -> Option<()> {
        bytes.clear();
        bytes.resize((stripe.end - stripe.start) as usize, 0);
        if let Some(data) = self.carried.get(&block) {
            let start = stripe.start.min(data.len());
            let end = stripe.end.min(data.len());
            let into = bytes.get_mut(..(end - start) as usize)?;
            return self.volumes.read(data, start, into, access).then_some(());
        }
        let Some(locations) = self.layout.locations(block) else {
            return Some(());
        };
        let mut piece = Vec::new();
        for location in locations.iter() {
            let extent = self
                .layout
                .files()
                .get(location.file)?
                .extents
                .get(location.extent)?;
            let Some((at, into)) = overlap(&extent, stripe) else {
                continue;
            };
            let member = *self
                .bound
                .get(self.set.files().get(location.file)?.path())?;
            piece.clear();
            let range = ByteRange::at(at, into.len() as u64);
            if !access.read(member, range, &mut piece) || piece.len() != into.len() {
                return None;
            }
            bytes.get_mut(into)?.copy_from_slice(&piece);
        }
        Some(())
    }

    // Write each rebuilt stripe into every damaged file that names its block.
    fn write_back(
        &self,
        stripe: &Range<u64>,
        recovered: &[RecoveredBlock],
        access: &mut dyn MemberAccess,
    ) {
        for block in recovered {
            self.put(block.index(), stripe, block.data(), access);
        }
    }

    // One stripe of a rebuilt block into every damaged file that names it.
    fn put(&self, block: u64, stripe: &Range<u64>, data: &[u8], access: &mut dyn MemberAccess) {
        let Some(locations) = self.layout.locations(block) else {
            return;
        };
        for location in locations.iter() {
            let (true, Some(member)) = (
                self.rewrite.contains(&location.file),
                member_of(self.set, self.bound, location.file),
            ) else {
                continue;
            };
            let Some(extent) = self
                .layout
                .files()
                .get(location.file)
                .and_then(|shape| shape.extents.get(location.extent))
            else {
                continue;
            };
            if let Some((at, from)) = overlap(&extent, stripe)
                && let Some(bytes) = data.get(from)
            {
                access.write_repaired(member, at, bytes);
            }
        }
    }
}

fn member_of(set: &Par3Set, bound: &BTreeMap<String, MemberId>, file: usize) -> Option<MemberId> {
    bound.get(set.files().get(file)?.path()).copied()
}

// The inline tails the rewritten files keep in their metadata.
fn write_tails(
    layout: &BlockLayout,
    set: &Par3Set,
    bound: &BTreeMap<String, MemberId>,
    rewrite: &BTreeSet<usize>,
    access: &mut dyn MemberAccess,
) {
    for &file in rewrite {
        let (Some(shape), Some(member)) = (layout.files().get(file), member_of(set, bound, file))
        else {
            continue;
        };
        for extent in shape.extents.iter() {
            if let ExtentKind::Inline(bytes) = &extent.kind {
                access.write_repaired(member, extent.range.start, bytes);
            }
        }
    }
}

// The decoder for whichever field the set declared.
enum AnyDecoder {
    Gf8(Box<Decoder<par3_rs::Gf8>>),
    Gf16(Box<Decoder<par3_rs::Gf16>>),
}

impl AnyDecoder {
    fn new(
        field: AnyField,
        geometry: Geometry,
        lost: &[u64],
        rows: &[u64],
        limits: &CodecLimits,
    ) -> Option<Self> {
        Some(match field {
            AnyField::Gf8(field) => Self::Gf8(Box::new(
                Decoder::with_limits(field, geometry, lost, rows, limits).ok()?,
            )),
            AnyField::Gf16(field) => Self::Gf16(Box::new(
                Decoder::with_limits(field, geometry, lost, rows, limits).ok()?,
            )),
        })
    }

    fn add_input(&mut self, index: u64, data: &[u8]) -> Option<()> {
        match self {
            Self::Gf8(decoder) => decoder.add_input_block(index, data).ok(),
            Self::Gf16(decoder) => decoder.add_input_block(index, data).ok(),
        }
    }

    fn add_recovery(&mut self, index: u64, data: &[u8]) -> Option<()> {
        match self {
            Self::Gf8(decoder) => decoder.add_recovery_block(index, data).ok(),
            Self::Gf16(decoder) => decoder.add_recovery_block(index, data).ok(),
        }
    }

    fn solve(self) -> Option<Vec<RecoveredBlock>> {
        match self {
            Self::Gf8(decoder) => decoder.solve().ok(),
            Self::Gf16(decoder) => decoder.solve().ok(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Verifying members side by side holds no more reads in flight than the
    // memory granted holds, and a member's window is no wider than it, on
    // any pool: down to the 32 MiB floor the plan leaves a repair, and on
    // the 128 MiB, 512 MiB and 1 GiB the profiles grant.
    #[test]
    fn verification_reads_stay_inside_the_memory_granted() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(17)
            .build()
            .unwrap();
        for memory in [2 * READ, 32 << 20, 128 << 20, 512 << 20, 1 << 30] {
            for threads in [1, 4, 17, 64] {
                for members in [1, 8, 200] {
                    let workers = verified_at_once(memory, threads, members);
                    assert!(
                        workers == 1 || workers as u64 * READ <= memory / 4,
                        "{memory} {threads}"
                    );
                    assert!(workers >= 1 && workers <= threads && workers <= members);
                }
            }
            assert!(pool.install(|| verify_window(memory)) <= (memory / 4).max(READ));
        }
        // Below two reads in a quarter of the grant, one member at a time.
        assert_eq!(verified_at_once(2 * READ, 17, 8), 1);
        assert_eq!(verified_at_once(8 * READ, 17, 8), 2);
        assert_eq!(verified_at_once(32 << 20, 17, 200), 8);
        // Each profile's grant on the default 17-thread repair pool: the
        // workers PAR2's rule gives one 1 MiB read each.
        let tiers: Vec<usize> = [128u64 << 20, 512 << 20, 1 << 30]
            .iter()
            .map(|memory| verified_at_once(*memory, 17, 200))
            .collect();
        assert_eq!(tiers, [17, 17, 17]);
    }

    // An extent copied a piece at a time writes the bytes a copy taken whole
    // writes, at the same offsets, reading every byte of the holder's once;
    // no read or write is longer than a piece, and an extent no longer than
    // one is one read and one write. A piece that does not read leaves the
    // extent not copied.
    #[test]
    fn a_held_extent_is_copied_a_piece_at_a_time() {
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
        let bytes: Vec<u8> = (0..64u8).map(|byte| byte.wrapping_mul(37) ^ 0x5A).collect();
        let (holder, into) = (MemberId(1), MemberId(2));
        let fingerprint = par3_rs::Fingerprint::default();
        let extent = FileExtent {
            range: 100..123,
            kind: ExtentKind::Block {
                index: 0,
                offset: 0,
                fingerprint: Some(fingerprint),
                rolling_hash: None,
            },
        };
        let mut held = BTreeMap::new();
        held.insert((fingerprint, 23), (holder, 10..33));
        let unproven = [(Some(into), extent)];
        for piece in [1, 4, 7, u64::MAX] {
            let mut access = Pieces {
                bytes: bytes.clone(),
                fail_from: u64::MAX,
                reads: Vec::new(),
                writes: Vec::new(),
            };
            let copied = copy_held(&held, &unproven, piece, &mut access);
            assert_eq!(copied, BTreeSet::from([(into, 100, 123)]));
            let mut written = Vec::new();
            for (offset, piece_bytes) in &access.writes {
                assert_eq!(*offset, 100 + written.len() as u64);
                assert!(piece_bytes.len() as u64 <= piece);
                written.extend_from_slice(piece_bytes);
            }
            assert_eq!(written, bytes[10..33]);
            let mut next = 10;
            for read in &access.reads {
                assert_eq!(read.start, next);
                assert!(read.len() <= piece);
                next = read.end;
            }
            assert_eq!(next, 33);
            if piece == u64::MAX {
                assert_eq!((access.reads.len(), access.writes.len()), (1, 1));
            }
        }
        let mut access = Pieces {
            bytes,
            fail_from: 18,
            reads: Vec::new(),
            writes: Vec::new(),
        };
        assert!(copy_held(&held, &unproven, 4, &mut access).is_empty());
        assert_eq!(access.writes.len(), 2);
    }

    // What is located in an extent from a member's runs put in order is what
    // a walk of every run, as they came, located: over runs that touch,
    // overlap, nest, are empty and leave gaps, given in any order.
    #[test]
    fn damage_located_from_ordered_runs_is_what_a_walk_of_every_run_located() {
        fn walked(
            extent: std::ops::Range<u64>,
            vouched: &[ByteRange],
        ) -> Vec<std::ops::Range<u64>> {
            let mut out = Vec::new();
            let mut at = extent.start;
            for run in vouched {
                let start = run.start.max(extent.start);
                let end = run.end.min(extent.end);
                if start >= end {
                    continue;
                }
                if at < start {
                    out.push(at..start);
                }
                at = at.max(end);
            }
            if at < extent.end {
                out.push(at..extent.end);
            }
            if out.is_empty() {
                out.push(extent);
            }
            out
        }
        let sets: [&[(u64, u64)]; 5] = [
            &[],
            &[(0, 8), (8, 16), (24, 32)],
            &[(0, 8), (12, 20), (40, 48)],
            &[(0, 32), (4, 8), (30, 40)],
            &[(2, 6), (5, 5), (5, 9), (20, 21)],
        ];
        for set in sets {
            let runs: Vec<ByteRange> = set
                .iter()
                .map(|&(start, end)| ByteRange::new(start, end))
                .collect();
            let ordered = columns::in_order(runs.clone());
            for start in 0..50 {
                for end in start + 1..50 {
                    let mut located = Vec::new();
                    columns::unvouched(start..end, &ordered, |range| located.push(range));
                    assert_eq!(located, walked(start..end, &runs), "{set:?} {start}..{end}");
                }
            }
        }
    }
}
