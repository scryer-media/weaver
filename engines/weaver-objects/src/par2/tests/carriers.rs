// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

fn rows(object: &Par2) -> usize {
    object.sets.values().map(|set| set.recovery.len()).sum()
}

fn post(
    object: &mut dyn Object,
    volume: VolumeIndex,
    offset: u64,
    bytes: &[u8],
    provenance: Provenance,
) {
    object.deliver(
        weaver_graph::Delivery {
            volume,
            offset,
            bytes: &weaver_graph::Evidenced::from(bytes.to_vec()),
            provenance,
        },
        &mut |_, _| false,
        &mut Vec::new(),
    );
}

fn fixture() -> (Par2, Vec<u8>, ByteRange, ByteRange) {
    let body = payload(117, 4096);
    let files = par2_set("carrier", &[("payload.bin", &body)], BLOCK, 4, 1);
    assert_eq!(files.len(), 2);
    let mut object = Par2::new(OWN);
    object.bound(
        VolumeIndex(0),
        &files[0].0,
        &[],
        Some(files[0].1.len() as u64),
    );
    object.sized(VolumeIndex(0), files[0].1.len() as u64, &mut Vec::new());
    post(
        &mut object,
        VolumeIndex(0),
        0,
        &files[0].1,
        Provenance::Fresh,
    );
    object.volume_closed(VolumeIndex(0), &mut Vec::new());
    let bytes = files[1].1.clone();
    let mut at = 0;
    let first = loop {
        let length = u64::from_le_bytes(*bytes[at + 8..at + 16].as_array().unwrap()) as usize;
        if &bytes[at + 48..at + 64] == b"PAR 2.0\0RecvSlic" {
            break ByteRange::at(at as u64, length as u64);
        }
        at += length;
    };
    let hole = ByteRange::new(first.start + 100, first.start + 200);
    object.bound(VolumeIndex(1), &files[1].0, &[], None);
    (object, bytes, first, hole)
}

// The two sides of a hole in a carrier: what the walk reads around it.
fn around(object: &mut dyn Object, bytes: &[u8], hole: ByteRange, provenance: Provenance) {
    post(
        object,
        VolumeIndex(1),
        0,
        &bytes[..hole.start as usize],
        provenance,
    );
    post(
        object,
        VolumeIndex(1),
        hole.end,
        &bytes[hole.end as usize..],
        provenance,
    );
}

#[test]
fn a_hole_the_root_states_lost_is_stepped_over_and_only_it() {
    let (mut object, bytes, first, hole) = fixture();
    object.sized(VolumeIndex(1), bytes.len() as u64, &mut Vec::new());
    around(&mut object, &bytes, hole, Provenance::Damaged);
    assert_eq!(rows(&object), 0, "a carrier waits on bytes not stated lost");
    object.volume_lost(VolumeIndex(1), hole, &mut Vec::new());
    assert_eq!(
        rows(&object),
        3,
        "the packets past the lost range are read, damaged in transport or not"
    );
    assert_eq!(
        object.volumes[1].lost.iter().copied().collect::<Vec<_>>(),
        vec![hole]
    );
    object.volume_closed(VolumeIndex(1), &mut Vec::new());
    object.volume_lost(VolumeIndex(1), hole, &mut Vec::new());
    assert_eq!(rows(&object), 3, "a loss told again counts nothing twice");
    object.unposted(VolumeIndex(1), first);
    assert!(!object.volumes[1].closed);
    assert!(object.volumes[1].lost.is_empty());
    post(
        &mut object,
        VolumeIndex(1),
        first.start,
        &bytes[first.start as usize..first.end as usize],
        Provenance::Repaired,
    );
    object.volume_closed(VolumeIndex(1), &mut Vec::new());
    assert_eq!(rows(&object), 4, "the packet that came again is read");
}

#[test]
fn a_carrier_infers_no_hole_of_its_own() {
    let (mut object, bytes, _, hole) = fixture();
    around(&mut object, &bytes, hole, Provenance::Fresh);
    object.volume_closed(VolumeIndex(1), &mut Vec::new());
    let facts = object.facts();
    object.sized(VolumeIndex(1), bytes.len() as u64, &mut Vec::new());
    assert_eq!(
        rows(&object),
        0,
        "neither its close nor its length says the hole is lost"
    );
    assert!(object.volumes[1].lost.is_empty());
    object.volume_lost(VolumeIndex(1), hole, &mut Vec::new());
    assert_eq!(rows(&object), 3);
    let mut restored = crate::restore(&facts, weaver_graph::Budget::default()).unwrap();
    restored.sized(VolumeIndex(1), bytes.len() as u64, &mut Vec::new());
    around(&mut *restored, &bytes, hole, Provenance::Fresh);
    restored.volume_lost(VolumeIndex(1), hole, &mut Vec::new());
    restored.volume_closed(VolumeIndex(1), &mut Vec::new());
    let mut sets = Vec::new();
    restored.recovery().unwrap().sets(&mut sets);
    assert_eq!(sets.iter().map(|set| set.blocks_reachable).sum::<u64>(), 3);
}

#[test]
fn damaged_but_present_carrier_bytes_are_still_checked_after_restore() {
    let (mut object, bytes, _, _) = fixture();
    object.sized(VolumeIndex(1), bytes.len() as u64, &mut Vec::new());
    post(&mut object, VolumeIndex(1), 0, &bytes, Provenance::Damaged);
    object.volume_closed(VolumeIndex(1), &mut Vec::new());
    assert_eq!(rows(&object), 4);
    assert!(object.volumes[1].lost.is_empty());
    let mut restored = crate::restore(&object.facts(), weaver_graph::Budget::default()).unwrap();
    restored.sized(VolumeIndex(1), bytes.len() as u64, &mut Vec::new());
    post(
        &mut *restored,
        VolumeIndex(1),
        0,
        &bytes,
        Provenance::Damaged,
    );
    restored.volume_closed(VolumeIndex(1), &mut Vec::new());
    let mut sets = Vec::new();
    restored.recovery().unwrap().sets(&mut sets);
    assert_eq!(sets.iter().map(|set| set.blocks_reachable).sum::<u64>(), 4);
}
