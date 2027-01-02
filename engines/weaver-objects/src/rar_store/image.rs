// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A volume's bytes in hand as the reader the header walk reads. Each run sits
// at its own offset and a hole reads as a clean end, so the walk stops where
// the bytes stop and never sees a byte that did not arrive. Nothing is copied
// to make one: it holds the kept bytes themselves while a walk reads them, so
// a walk costs what it reads, wherever it begins.

use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use weaver_graph::Provenance;

use crate::kept::Kept;

pub(super) struct SparseImage {
    kept: Arc<Kept>,
    closed: bool,
    position: u64,
    // Where the image says it ends, when it is asked to state an end.
    end: Option<u64>,
}

// Whether the walk may read a run: one that arrived damaged once the volume
// is closed, one that arrived clean at once, and a loss never, since no
// bytes of the volume are there, whatever a copy since sent back left.
pub(super) fn readable(provenance: Provenance, closed: bool) -> bool {
    provenance.arrived() && (closed || !provenance.is_damaged())
}

impl SparseImage {
    fn over(kept: Arc<Kept>, closed: bool) -> Self {
        Self {
            kept,
            closed,
            position: 0,
            end: None,
        }
    }

    // What `walk` makes of the runs a walk may trust, as `readable` says. A
    // walk owns its reader, so the bytes kept are the image's until it is
    // done, and are copied only if it held on to the image.
    pub(super) fn lend<T>(kept: &mut Kept, closed: bool, walk: impl FnOnce(Self) -> T) -> T {
        let lent = Arc::new(std::mem::take(kept));
        let walked = walk(Self::over(Arc::clone(&lent), closed));
        #[cfg(test)]
        assert_eq!(Arc::strong_count(&lent), 1, "a walk held on to its image");
        *kept = Arc::unwrap_or_clone(lent);
        walked
    }

    // The same image over a copy of what is kept.
    #[cfg(test)]
    pub(super) fn of(kept: &Kept, closed: bool) -> Self {
        Self::over(Arc::new(kept.clone()), closed)
    }

    // The same image stating that it ends at `end`, the volume's length.
    pub(super) fn ending_at(mut self, end: u64) -> Self {
        self.end = Some(end);
        self
    }
}

impl Read for SparseImage {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let position = self.position;
        if !self
            .kept
            .provenance_at(position)
            .is_some_and(|provenance| readable(provenance, self.closed))
        {
            return Ok(0);
        }
        let run = self.kept.from(position);
        let taken = run.len().min(out.len());
        out[..taken].copy_from_slice(&run[..taken]);
        #[cfg(test)]
        super::walk::behind::read(position, taken as u64);
        self.position = position.saturating_add(taken as u64);
        Ok(taken)
    }
}

// Why an image refuses a seek.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum ImageFault {
    #[error("a sparse volume image has no end to seek from")]
    Endless,
}

impl Seek for SparseImage {
    fn seek(&mut self, from: SeekFrom) -> std::io::Result<u64> {
        self.position = match from {
            SeekFrom::Start(offset) => offset,
            SeekFrom::Current(offset) => self.position.saturating_add_signed(offset),
            // The image has no end unless it was given one: its last run
            // ends wherever the last delivery reached, which is not the
            // volume's length.
            SeekFrom::End(offset) => match self.end {
                Some(end) => end.saturating_add_signed(offset),
                None => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::Unsupported,
                        ImageFault::Endless,
                    ));
                }
            },
        };
        Ok(self.position)
    }

    fn stream_position(&mut self) -> std::io::Result<u64> {
        Ok(self.position)
    }
}
