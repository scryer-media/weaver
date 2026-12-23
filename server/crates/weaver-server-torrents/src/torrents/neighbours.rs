// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The torrents made in place of another one's files, as that one tells them
// what it writes there: a piece it writes over is checked before the torrent
// in place serves it again. Each is here while its store is; one with none
// yet looks at its files' times as its store is made.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use weaver_server_base::jobs::ids::JobId;
use weaver_server_torrent_store::torrents::listed::PartnerFile;
use weaver_torrent::{Rewriting, Rewritten};

use super::files::Files;
use super::layout::PieceLayout;

// A torrent made in place of another one's files.
pub(crate) struct Partner {
    layout: Arc<PieceLayout>,
    files: Arc<Files>,
    pub(crate) rewritten: Arc<Rewritten>,
}

impl Partner {
    // The bytes of its file about to be written, by a write under way until
    // what is returned is dropped.
    fn writing(&self, file: usize, bytes: &Range<u64>) -> Option<Rewriting> {
        if bytes.is_empty() {
            return None;
        }
        let start = self.layout.torrent_offset(file, bytes.start)?;
        let last = self.layout.torrent_offset(file, bytes.end - 1)?;
        let piece = |at: u64| u32::try_from(at / self.layout.piece_length()).ok();
        Some(self.rewritten.writing(piece(start)?..piece(last)? + 1))
    }
}

#[derive(Default)]
pub struct Neighbours {
    in_place: Mutex<HashMap<JobId, Weak<Partner>>>,
}

impl Neighbours {
    // The torrent `job_id`, in place of another's files, for as long as what
    // is returned is held.
    pub(crate) fn enter(
        &self,
        job_id: JobId,
        layout: Arc<PieceLayout>,
        files: Arc<Files>,
    ) -> Arc<Partner> {
        let partner = Arc::new(Partner {
            layout,
            files,
            rewritten: Arc::default(),
        });
        let mut in_place = self.in_place.lock().unwrap_or_else(PoisonError::into_inner);
        // Those gone are let go as the list grows.
        if in_place.len() == in_place.capacity() {
            in_place.retain(|_, partner| partner.strong_count() > 0);
        }
        in_place.insert(job_id, Arc::downgrade(&partner));
        partner
    }

    fn of(&self, job_id: JobId) -> Option<Arc<Partner>> {
        self.in_place
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&job_id)?
            .upgrade()
    }

    // `bytes` of the file each of `partners` has are about to be written:
    // held until they are, or are given up.
    pub(crate) fn writing(&self, partners: &[PartnerFile], bytes: &Range<u64>) -> Vec<Rewriting> {
        partners
            .iter()
            .filter_map(|of| self.of(of.job_id)?.writing(of.file as usize, bytes))
            .collect()
    }

    // Another file is at the path of the one each of `partners` has: their
    // next reads open that one.
    pub(crate) fn renew(&self, partners: &[PartnerFile]) {
        for of in partners {
            if let Some(partner) = self.of(of.job_id) {
                partner.files.placed().renew(of.file as usize);
            }
        }
    }
}
