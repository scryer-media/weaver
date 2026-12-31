// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How the container lies across its volumes. A spanned zip numbers its
// disks and gives every offset within one, so the container is the volumes
// end to end, and a volume's place in it is the length of every volume
// before it. A volume whose earlier lengths are not all known has no place
// yet.

use std::collections::BTreeMap;

use weaver_graph::{ByteRange, VolumeIndex};

use crate::span_end;

#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct Geometry {
    lengths: BTreeMap<u32, u64>,
}

impl Geometry {
    // Whether the length is news: one not known before, or one that differs
    // from it.
    pub(super) fn set(&mut self, volume: VolumeIndex, length: u64) -> bool {
        self.lengths.insert(volume.0, length) != Some(length)
    }

    // Whether a disk's length is known as `length` already.
    pub(super) fn knows(&self, volume: VolumeIndex, length: u64) -> bool {
        self.lengths.get(&volume.0) == Some(&length)
    }

    // Where a volume starts in the container: `None` before every length
    // ahead of it is known, and past what a position can say.
    pub(super) fn base(&self, volume: VolumeIndex) -> Option<u64> {
        let base = (0..volume.0).try_fold(0u64, |base, earlier| {
            base.checked_add(*self.lengths.get(&earlier)?)
        })?;
        span_end(base, 0)
    }

    // Whether every volume the lengths known place, from the first, lies
    // where a position can say.
    pub(super) fn fits(&self) -> bool {
        let mut base = 0u64;
        for (expected, (volume, length)) in (0..).zip(&self.lengths) {
            if *volume != expected {
                break;
            }
            let Some(end) = span_end(base, *length) else {
                return false;
            };
            base = end;
        }
        true
    }

    // Where a disk's offset lies in the container.
    pub(super) fn global(&self, volume: VolumeIndex, offset: u64) -> Option<u64> {
        self.base(volume)?.checked_add(offset)
    }

    // The container's length, ending with the last volume.
    pub(super) fn total(&self, last: VolumeIndex) -> Option<u64> {
        self.base(last)?.checked_add(*self.lengths.get(&last.0)?)
    }

    // A container range as volume ranges, in order, as far as the lengths
    // known reach.
    pub(super) fn to_volumes(&self, range: ByteRange, out: &mut Vec<(VolumeIndex, ByteRange)>) {
        let mut base = 0u64;
        for volume in 0.. {
            let Some(length) = self.lengths.get(&volume).copied() else {
                return;
            };
            let Some(end) = span_end(base, length) else {
                return;
            };
            if let Some(part) = range.intersect(ByteRange::new(base, end)) {
                out.push((VolumeIndex(volume), part.shift(-(base as i64))));
            }
            if end >= range.end {
                return;
            }
            base = end;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_volume_lies_after_every_volume_before_it() {
        let mut geometry = Geometry::default();
        assert!(geometry.set(VolumeIndex(0), 100));
        assert!(!geometry.set(VolumeIndex(0), 100));
        geometry.set(VolumeIndex(2), 50);
        assert_eq!(geometry.base(VolumeIndex(1)), Some(100));
        assert_eq!(geometry.base(VolumeIndex(2)), None);
        geometry.set(VolumeIndex(1), 70);
        assert_eq!(geometry.global(VolumeIndex(2), 5), Some(175));
        assert_eq!(geometry.total(VolumeIndex(2)), Some(220));
        let mut out = Vec::new();
        geometry.to_volumes(ByteRange::new(90, 180), &mut out);
        assert_eq!(
            out,
            vec![
                (VolumeIndex(0), ByteRange::new(90, 100)),
                (VolumeIndex(1), ByteRange::new(0, 70)),
                (VolumeIndex(2), ByteRange::new(0, 10)),
            ]
        );
    }

    #[test]
    fn lengths_that_do_not_add_up_place_no_volume_past_them() {
        let mut geometry = Geometry::default();
        geometry.set(VolumeIndex(0), 10);
        geometry.set(VolumeIndex(2), u64::MAX);
        assert!(geometry.fits(), "a volume with no place yet adds nothing");
        geometry.set(VolumeIndex(1), u64::MAX - 9);
        assert!(!geometry.fits());
        assert_eq!(geometry.base(VolumeIndex(1)), Some(10));
        assert_eq!(geometry.base(VolumeIndex(2)), None);
        assert_eq!(geometry.total(VolumeIndex(1)), None);
        assert_eq!(geometry.total(VolumeIndex(u32::MAX)), None);
        let mut out = Vec::new();
        geometry.to_volumes(ByteRange::new(5, 30), &mut out);
        assert_eq!(out, vec![(VolumeIndex(0), ByteRange::new(5, 10))]);
    }
}
