// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a repair's read of the volumes found is kept for the next: a volume
// holding the bytes it held is not scanned again, and the read finds what
// a scan of every span finds.

use par3_rs::ScanLimits;
use weaver_graph::recovery::RepairOutcome;
use weaver_graph::{Budget, ByteRange, Recovery, VolumeIndex};

use super::super::MAX_SETS;
use super::super::volumes::{self, Read, SPANS_SCANNED, Scans};
use super::raise::{bring_but, damaged, two_cohorts, volume_of};
use crate::testing::{Store, payload};

fn scanned() -> u64 {
    SPANS_SCANNED.with(std::cell::Cell::get)
}

fn counted() {
    SPANS_SCANNED.with(|scanned| scanned.set(0));
}

// What a read found, as a repair uses it: each set, and for each the
// packets it admits, its recovery rows and its data, by hash and in order.
fn found(
    read: &Read,
) -> Vec<(
    par3_rs::InputSetId,
    Vec<par3_rs::Fingerprint>,
    Vec<u64>,
    usize,
)> {
    read.sets
        .iter()
        .zip(&read.payloads)
        .map(|(set, payloads)| {
            (
                set.input_set_id(),
                payloads
                    .packets
                    .iter()
                    .map(|packet| packet.hash())
                    .collect(),
                payloads.recovery.iter().map(|row| row.index).collect(),
                payloads.data.len(),
            )
        })
        .collect()
}

// Each volume whole, but for those `cut` cuts to their first `n` bytes.
fn held(
    store: &Store,
    stamps: &[u64],
    cut: &[(u32, u64)],
) -> Vec<(VolumeIndex, u64, Vec<ByteRange>)> {
    store
        .volumes
        .iter()
        .zip(stamps)
        .filter_map(|((volume, bytes), &stamp)| {
            let len = cut
                .iter()
                .find(|(at, _)| *at == volume.0)
                .map_or(bytes.len() as u64, |&(_, n)| n);
            (len > 0).then(|| (*volume, stamp, vec![ByteRange::new(0, len)]))
        })
        .collect()
}

fn kept(
    scans: &mut Scans,
    held: Vec<(VolumeIndex, u64, Vec<ByteRange>)>,
    store: &mut Store,
) -> Read {
    volumes::read_kept(
        scans,
        held,
        ScanLimits::default(),
        MAX_SETS,
        u64::MAX,
        store,
    )
}

fn fresh(held: &[(VolumeIndex, u64, Vec<ByteRange>)], store: &mut Store) -> Read {
    kept(&mut Scans::default(), held.to_vec(), store)
}

// The first repair waits on the volume of two rows; once it arrives the
// second scans it alone, every other volume holding what it held.
#[test]
fn a_second_repair_scans_only_the_volume_that_arrived_since() {
    let (mut job, _, volumes, files, _) = damaged(&[10, 12]);
    counted();
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Waiting
    );
    assert_eq!(scanned(), files.len() as u64);
    let (volume, bytes) = volume_of(&job, &volumes, &files, 2);
    bring_but(&mut job, volume, &bytes, ByteRange::new(0, 0));
    counted();
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Repaired { slices: 2 }
    );
    assert_eq!(scanned(), 1);
}

fn set_volumes() -> Store {
    let files = two_cohorts(&payload(83, 128 * 64));
    let mut store = Store::default();
    for (at, (_, bytes)) in files.into_iter().enumerate() {
        store.volumes.insert(VolumeIndex(at as u32), bytes);
    }
    store
}

// Every volume repeats the description; what the reads keep holds it once,
// as the index alone does, and a read with nothing changed scans nothing
// and finds what a scan of every span finds.
#[test]
fn kept_scans_hold_one_copy_of_each_description() {
    let mut store = set_volumes();
    let stamps = vec![0; store.volumes.len()];
    let all = held(&store, &stamps, &[]);
    let mut scans = Scans::default();
    let first = kept(&mut scans, all.clone(), &mut store);
    assert_eq!(first.sets.len(), 1);
    let mut index = Scans::default();
    kept(&mut index, all[..1].to_vec(), &mut store);
    assert!(index.descriptions() > 0);
    assert_eq!(scans.descriptions(), index.descriptions());
    counted();
    let again = kept(&mut scans, all.clone(), &mut store);
    assert_eq!(scanned(), 0);
    assert_eq!(found(&again), found(&fresh(&all, &mut store)));
}

// The index grows from its head to whole: it alone is scanned again, and
// the read finds what a scan of every span finds.
#[test]
fn a_volume_that_grew_is_scanned_again_alone() {
    let mut store = set_volumes();
    let mut scans = Scans::default();
    let head = held(&store, &[0; 5], &[(0, 64)]);
    kept(&mut scans, head, &mut store);
    let all = held(&store, &[1, 0, 0, 0, 0], &[]);
    counted();
    let grown = kept(&mut scans, all.clone(), &mut store);
    assert_eq!(scanned(), 1);
    assert_eq!(grown.sets.len(), 1);
    assert_eq!(found(&grown), found(&fresh(&all, &mut store)));
}

// The index, which held the first copy of the description, goes: the
// volumes past it let their copies go as already found, so they are
// scanned again, and the read still describes the set, as a scan of every
// span does.
#[test]
fn a_volume_that_held_the_first_description_going_rescans_those_past_it() {
    let mut store = set_volumes();
    let mut scans = Scans::default();
    let all = held(&store, &[0; 5], &[]);
    kept(&mut scans, all, &mut store);
    let without = held(&store, &[1, 0, 0, 0, 0], &[(0, 0)]);
    counted();
    let read = kept(&mut scans, without.clone(), &mut store);
    assert_eq!(scanned(), 4);
    assert_eq!(read.sets.len(), 1);
    assert_eq!(found(&read), found(&fresh(&without, &mut store)));
}

// The set of `damaged(&[10, 12])` repaired, with the volume of two rows in
// hand: every set is settled.
fn settled() -> (
    super::raise::Damaged,
    Vec<weaver_graph::recovery::SetRuling>,
) {
    let (mut job, member, volumes, files, one) = damaged(&[10, 12]);
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Waiting
    );
    assert!(!job.object.scans.is_empty());
    let (volume, bytes) = volume_of(&job, &volumes, &files, 2);
    bring_but(&mut job, volume, &bytes, ByteRange::new(0, 0));
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Repaired { slices: 2 }
    );
    let mut ruled = Vec::new();
    job.object.sets(&mut ruled);
    assert!(!ruled.is_empty());
    ((job, member, volumes, files, one), ruled)
}

// Once every set is settled the read's cache is let go, and a repair with
// no volume changed since rules as before without reading one.
#[test]
fn a_repair_once_every_set_settled_reads_no_volume() {
    let ((mut job, ..), ruled) = settled();
    assert!(job.object.scans.is_empty());
    counted();
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Repaired { slices: 2 }
    );
    assert_eq!(scanned(), 0);
    assert!(job.object.scans.is_empty());
    let mut again = Vec::new();
    job.object.sets(&mut again);
    assert_eq!(again, ruled);
    assert_eq!(
        job.object.outcome(),
        Some(RepairOutcome::Repaired { slices: 2 })
    );
}

// A volume that arrives after every set settled is read: the cache let go,
// every readable span is scanned afresh, and the ruling is the one before.
#[test]
fn a_volume_changed_after_settling_is_read_afresh() {
    let ((mut job, _, volumes, files, _), ruled) = settled();
    let at = volumes
        .iter()
        .position(|volume| !job.object.volumes[volume.0 as usize].closed)
        .expect("a volume still open");
    let (volume, bytes) = (volumes[at], files[at + 1].1.clone());
    bring_but(&mut job, volume, &bytes, ByteRange::new(0, 0));
    counted();
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Repaired { slices: 2 }
    );
    assert_eq!(scanned(), files.len() as u64);
    let mut again = Vec::new();
    job.object.sets(&mut again);
    assert_eq!(again, ruled);
    assert!(job.object.scans.is_empty());
    counted();
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Repaired { slices: 2 }
    );
    assert_eq!(scanned(), 0);
}

// A span arrived 4 GiB into a volume lies past its kept front, whatever the
// width of an index: the front's packets are read once.
#[test]
fn a_span_four_gib_in_reads_nothing_of_the_front() {
    let body = payload(7, 3_000);
    let files = crate::testing::par3_set("far", &[("far.bin", &body)], 1024, 1);
    let (_, front) = &files[0];
    let mut volume = super::super::Volume {
        front: front.clone(),
        ..Default::default()
    };
    let len = front.len() as u64;
    volume
        .arrived
        .write(ByteRange::at(0, len), weaver_graph::Provenance::Fresh);
    let near = volume.front_packets().len();
    assert!(near > 0);
    volume
        .arrived
        .write(ByteRange::at(1 << 32, len), weaver_graph::Provenance::Fresh);
    assert_eq!(volume.front_packets().len(), near);
}
