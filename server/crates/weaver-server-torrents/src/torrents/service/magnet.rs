// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A torrent's magnet link, as qBittorrent's Copy > Magnet link writes it
//! (`TorrentImpl::createMagnetURI`), held to what the caller may read.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use weaver_server_auth::auth::CallerScope;
use weaver_torrent::core::InfoHashes;
use weaver_torrent::{Magnet, WebSeedKind};

use super::{Live, TorrentService, hashes_of};
use crate::jobs::JobId;
use crate::torrents::TrackerEntry;

/// What a torrent's magnet link is written from, as the service holds it.
#[derive(Debug, Clone)]
pub struct MagnetParts {
    pub hashes: InfoHashes,
    /// Its metainfo's name, or the one its magnet gave until its metadata
    /// came.
    pub name: String,
    /// Its size, once its metadata is known.
    pub total: Option<u64>,
    /// Whether it is private, once its metadata is known: until then it
    /// may be, so its link names no tracker.
    pub private: Option<bool>,
    /// The trackers it lists, by tier.
    pub trackers: Arc<[TrackerEntry]>,
    /// Its metainfo, where its BEP 19 web seeds are kept.
    pub metainfo: Option<Bytes>,
    /// The web seeds a magnet holds until its metainfo is in, in order.
    pub pending_web_seeds: Vec<String>,
}

impl MagnetParts {
    pub(super) fn of(torrent: &Live) -> Self {
        let known = torrent.layout.is_some();
        Self {
            hashes: hashes_of(&torrent.record),
            name: torrent.record.name.clone(),
            total: known.then_some(torrent.total),
            private: known.then_some(torrent.record.private),
            trackers: Arc::clone(&torrent.trackers),
            metainfo: torrent.record.metainfo.clone(),
            pending_web_seeds: torrent
                .pending_web_seeds
                .iter()
                .map(|seed| seed.url.clone())
                .collect(),
        }
    }
}

/// The torrent's magnet link as a caller of `scope` may read it: its
/// hashes, its name, its size once its metadata is known, each tracker in
/// tier order and each BEP 19 web seed, a magnet's until its metainfo is in
/// among them. A tracker URL is written only for
/// a caller that may read one whole (`can_control`), a web seed only for
/// one that may read a web seed whole (`is_admin`); one the caller may not
/// read whole is left out, never written redacted. A private torrent's
/// link, and one whose privacy is not known yet, names no tracker for any
/// caller. Parses the metainfo for a caller that reads web seeds: call off
/// the async runtime.
pub fn magnet_link(parts: &MagnetParts, scope: CallerScope) -> String {
    let trackers = if parts.private == Some(false) && scope.can_control() {
        parts
            .trackers
            .iter()
            .map(|tracker| tracker.url.clone())
            .collect()
    } else {
        Vec::new()
    };
    let mut magnet = Magnet::of(parts.hashes, Some(parts.name.clone()), trackers);
    magnet.exact_length = parts.total;
    if scope.is_admin() {
        magnet.web_seeds = match &parts.metainfo {
            Some(metainfo) => super::trackers::session_web_seeds(metainfo)
                .into_iter()
                .filter(|seed| seed.kind == WebSeedKind::Url)
                .map(|seed| seed.url)
                .collect(),
            None => parts.pending_web_seeds.clone(),
        };
    }
    magnet.to_string()
}

impl TorrentService {
    /// The magnet link of each of `job_ids` the service holds, as a caller
    /// of `scope` may read it ([`magnet_link`]): one hold of the torrents
    /// for them all, the links written off the async runtime. Reads no
    /// database row beyond those of a torrent the start-up load has not
    /// reached yet.
    pub async fn magnet_links(
        &self,
        job_ids: &[JobId],
        scope: CallerScope,
    ) -> HashMap<JobId, String> {
        #[cfg(any(test, feature = "test-support"))]
        self.inner
            .magnet_loads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.ensure(job_ids).await;
        let parts: Vec<(JobId, MagnetParts)> = {
            let live = self.inner.live.lock().await;
            job_ids
                .iter()
                .filter_map(|job_id| Some((*job_id, MagnetParts::of(live.get(job_id)?))))
                .collect()
        };
        tokio::task::spawn_blocking(move || {
            parts
                .into_iter()
                .map(|(job_id, parts)| (job_id, magnet_link(&parts, scope)))
                .collect()
        })
        .await
        .unwrap_or_default()
    }

    /// How many times [`Self::magnet_links`] was called.
    #[cfg(any(test, feature = "test-support"))]
    pub fn magnet_loads(&self) -> usize {
        self.inner
            .magnet_loads
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}
