// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The restore: unrar-rs checks every volume of the set against its recovery
// volumes and rebuilds the ones missing or bad. It reads the set through the
// namespace, a piece at a time where the volumes lie, and what it rebuilds
// is set aside in the repair's output as it comes, so no volume is copied
// first and none is in memory whole past what the repair is granted.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::io;

use unrar_rs::{RestoreSet, StreamRestoreOptions, VolumeSource};
use weaver_graph::recovery::{Aside, MemberAccess};
use weaver_graph::{Budget, ByteRange, MemberId, VolumeIndex};

// A volume in hand: where it is read from, and its length.
#[derive(Clone, Copy)]
pub(super) struct Held<T> {
    pub(super) from: T,
    pub(super) length: u64,
}

// Where a recovery volume says it stands: the set's counts, its own place
// among the recovery volumes, counted from zero, and what says so.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Stated {
    pub(super) data_count: u32,
    pub(super) rec_count: u32,
    pub(super) position: u32,
    pub(super) by: StatedBy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StatedBy {
    // A RAR5 recovery volume's header.
    Header,
    // The footer RAR 3.10 and later end a recovery volume in.
    Footer,
    // A RAR 3.0 recovery volume's name: it states nothing itself.
    Name,
}

impl Stated {
    // Whether both are of sets of one shape, stated the same way.
    pub(super) fn same_set(&self, other: &Self) -> bool {
        (self.data_count, self.rec_count, self.by) == (other.data_count, other.rec_count, other.by)
    }
}

// The set as the restore takes it: the volumes in hand, each at its place. A
// data volume that did not arrive whole, or was judged not whole, has none:
// it is rebuilt.
pub(super) struct Set {
    data: Vec<Option<Held<MemberId>>>,
    recovery: Vec<Option<Held<VolumeIndex>>>,
    // Each data volume's size, as a RAR5 set's table gives it. A RAR3 set
    // states none.
    sizes: Vec<u64>,
    // The longest volume in hand: no volume of a RAR3 set is rebuilt longer.
    widest: u64,
}

impl Set {
    pub(super) fn new(
        data: Vec<Option<Held<MemberId>>>,
        recovery: Vec<Option<Held<VolumeIndex>>>,
        sizes: Vec<u64>,
    ) -> Self {
        let widest = data
            .iter()
            .flatten()
            .map(|held| held.length)
            .chain(recovery.iter().flatten().map(|held| held.length))
            .max()
            .unwrap_or(0);
        Self {
            data,
            recovery,
            sizes,
            widest,
        }
    }

    // How long data volume `index` is rebuilt at most.
    pub(super) fn reach(&self, index: usize) -> u64 {
        self.sizes.get(index).copied().unwrap_or(self.widest)
    }

    fn shape(&self) -> RestoreSet {
        RestoreSet::new(
            self.data
                .iter()
                .map(|held| held.map(|held| held.length))
                .collect(),
            self.recovery
                .iter()
                .map(|held| held.map(|held| held.length))
                .collect(),
        )
    }
}

// A data volume rebuilt, by its index in the set: the region that holds it
// and how much of that it fills.
pub(super) struct Rebuilt {
    pub(super) index: u32,
    pub(super) aside: Aside,
    pub(super) length: u64,
}

// Why a restore came to nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Failed {
    // The recovery volumes cannot rebuild the set.
    Unrestorable,
    // The namespace keeps nothing a repair sets aside.
    Unkept,
    // The namespace refused a write of what was rebuilt.
    Refused,
}

// The set's volumes read through the namespace. It shares the access with
// the restore's writes, which come between its reads and never during one.
struct Volumes<'a, 'b> {
    set: &'a Set,
    access: &'a RefCell<&'b mut dyn MemberAccess>,
    buffer: Vec<u8>,
}

impl Volumes<'_, '_> {
    // A read the namespace refuses, or answers short, holds nothing: the
    // restore takes the volume as ending there and counts it as not whole.
    fn fill(
        &mut self,
        into: &mut [u8],
        straight: impl FnOnce(&mut dyn MemberAccess, &mut [u8]) -> Option<bool>,
        read: impl FnOnce(&mut dyn MemberAccess, &mut Vec<u8>) -> bool,
    ) -> usize {
        let access = &mut **self.access.borrow_mut();
        if let Some(read) = straight(access, into) {
            return if read { into.len() } else { 0 };
        }
        self.buffer.clear();
        let read = read(access, &mut self.buffer);
        if !read || self.buffer.len() != into.len() {
            return 0;
        }
        into.copy_from_slice(&self.buffer);
        into.len()
    }
}

impl VolumeSource for Volumes<'_, '_> {
    fn read_data(&mut self, index: usize, offset: u64, into: &mut [u8]) -> io::Result<usize> {
        let Some(held) = self.set.data.get(index).copied().flatten() else {
            return Ok(0);
        };
        let range = ByteRange::at(offset, into.len() as u64);
        Ok(self.fill(
            into,
            |access, into| access.read_straight(held.from, range, into),
            |access, buffer| access.read(held.from, range, buffer),
        ))
    }

    fn read_recovery(
        &mut self,
        position: usize,
        offset: u64,
        into: &mut [u8],
    ) -> io::Result<usize> {
        let Some(held) = self.set.recovery.get(position).copied().flatten() else {
            return Ok(0);
        };
        let range = ByteRange::at(offset, into.len() as u64);
        Ok(self.fill(
            into,
            |access, into| access.read_volume_straight(held.from, range, into),
            |access, buffer| access.read_volume(held.from, range, buffer),
        ))
    }
}

// The memory and threads the repair was granted, as the restore spends them.
pub(super) fn options(budget: &Budget) -> StreamRestoreOptions {
    let mut options = StreamRestoreOptions::default();
    options.workers = budget.threads();
    if let Some(memory) = budget.memory_bytes {
        options.memory_bytes = usize::try_from(memory).unwrap_or(usize::MAX);
    }
    options
}

// The data volumes not whole, rebuilt and set aside, by index. Every one of
// them passed the check a volume in hand does, or none is given.
pub(super) fn restore(
    set: &Set,
    access: &mut dyn MemberAccess,
    budget: &Budget,
) -> Result<Vec<Rebuilt>, Failed> {
    let access = RefCell::new(access);
    let mut volumes = Volumes {
        set,
        access: &access,
        buffer: Vec::new(),
    };
    let mut asides: BTreeMap<usize, Aside> = BTreeMap::new();
    let mut failed = None;
    let report = unrar_rs::restore_volume_set(
        &set.shape(),
        &mut volumes,
        &[],
        &options(budget),
        &mut |index, offset, bytes| {
            // Past what the set says the volume holds: not this set's.
            let end = offset.checked_add(bytes.len() as u64);
            if end.is_none_or(|end| end > set.reach(index)) {
                failed = Some(Failed::Unrestorable);
                return Err(io::ErrorKind::Other.into());
            }
            let mut access = access.borrow_mut();
            let aside = match asides.entry(index) {
                Entry::Occupied(held) => held.into_mut(),
                Entry::Vacant(place) => match access.set_aside(set.reach(index)) {
                    Some(aside) => place.insert(aside),
                    None => {
                        failed = Some(Failed::Unkept);
                        return Err(io::ErrorKind::Other.into());
                    }
                },
            };
            if access.write_aside(aside, offset, bytes) {
                return Ok(());
            }
            failed = Some(Failed::Refused);
            Err(io::ErrorKind::Other.into())
        },
    );
    if let Some(failed) = failed {
        return Err(failed);
    }
    let Ok(report) = report else {
        return Err(Failed::Unrestorable);
    };
    if report.restored.iter().any(|volume| !volume.verified) {
        return Err(Failed::Unrestorable);
    }
    report
        .restored
        .into_iter()
        .map(|volume| {
            // A volume of no bytes was never written.
            let aside = match asides.remove(&volume.index) {
                Some(aside) => aside,
                None => access.borrow_mut().set_aside(0).ok_or(Failed::Unkept)?,
            };
            Ok(Rebuilt {
                index: u32::try_from(volume.index).map_err(|_| Failed::Unrestorable)?,
                aside,
                length: volume.len,
            })
        })
        .collect()
}

// Whether a recovery volume that states its own place is one a restore uses:
// its bytes have the CRC32 it states for them. Read through once.
pub(super) fn sound(
    stated: &Stated,
    volume: Held<VolumeIndex>,
    access: &mut dyn MemberAccess,
    budget: &Budget,
) -> bool {
    let position = stated.position as usize;
    let mut recovery = vec![None; stated.rec_count as usize];
    let Some(place) = recovery.get_mut(position) else {
        return false;
    };
    *place = Some(volume);
    let set = Set::new(vec![None; stated.data_count as usize], recovery, Vec::new());
    let access = RefCell::new(access);
    let mut volumes = Volumes {
        set: &set,
        access: &access,
        buffer: Vec::new(),
    };
    unrar_rs::assess_volume_set(&set.shape(), &mut volumes, &[], &options(budget)).is_ok_and(
        |assessment| {
            assessment
                .recovery
                .get(position)
                .is_some_and(|volume| volume.usable)
        },
    )
}
