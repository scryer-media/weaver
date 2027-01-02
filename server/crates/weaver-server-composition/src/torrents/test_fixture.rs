// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::file_index::{
    FilesOf, IndexedFile, SaidSize, torrent_files_of_length_tx, torrent_files_of_root_tx,
};
use super::title_key::{Held, torrents_titled_tx};
use super::usenet_sources::usenet_job_titled_tx;
use super::{KeptIntent, TorrentIntent, TorrentRecord, TorrentSource};
use crate::persistence::sql_runtime::{SqlRuntime, SqlTx, TxFuture};
use crate::persistence::{Database, ReadLabel, StateError};
use weaver_server_base::jobs::ids::JobId;

// Each read a lookup of a cross-seed's sources makes, alone.
pub trait LookupReads {
    fn torrent_files_of_length(
        &self,
        of: FilesOf,
        length: u64,
        after: Option<IndexedFile>,
        limit: Option<usize>,
    ) -> Result<Vec<IndexedFile>, StateError>;
    fn torrent_files_of_root(
        &self,
        of: FilesOf,
        root: [u8; 32],
        length: u64,
        after: Option<IndexedFile>,
        limit: Option<usize>,
    ) -> Result<Vec<IndexedFile>, StateError>;
    fn torrents_titled(
        &self,
        name: &str,
        size: Option<SaidSize>,
        limit: usize,
    ) -> Result<Vec<JobId>, StateError>;
    fn unfinished_torrent_titled(
        &self,
        name: &str,
        size: Option<SaidSize>,
    ) -> Result<bool, StateError>;
    fn usenet_job_titled(&self, name: &str, size: Option<SaidSize>) -> Result<bool, StateError>;
}

fn read<T: Send + 'static>(
    db: &Database,
    of: impl for<'tx, 'db> Fn(&'tx mut SqlTx<'db>) -> TxFuture<'tx, T> + Send + Sync + 'static,
) -> Result<T, StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::run_read_transaction(&datastore, ReadLabel::CrossSeedLookup, of).await
    })
}

impl LookupReads for Database {
    fn torrent_files_of_length(
        &self,
        of: FilesOf,
        length: u64,
        after: Option<IndexedFile>,
        limit: Option<usize>,
    ) -> Result<Vec<IndexedFile>, StateError> {
        read(self, move |tx| {
            Box::pin(torrent_files_of_length_tx(tx, of, length, after, limit))
        })
    }

    fn torrent_files_of_root(
        &self,
        of: FilesOf,
        root: [u8; 32],
        length: u64,
        after: Option<IndexedFile>,
        limit: Option<usize>,
    ) -> Result<Vec<IndexedFile>, StateError> {
        read(self, move |tx| {
            Box::pin(torrent_files_of_root_tx(tx, of, root, length, after, limit))
        })
    }

    fn torrents_titled(
        &self,
        name: &str,
        size: Option<SaidSize>,
        limit: usize,
    ) -> Result<Vec<JobId>, StateError> {
        let name = name.to_owned();
        read(self, move |tx| {
            let name = name.clone();
            Box::pin(
                async move { torrents_titled_tx(tx, Held::Complete, &name, size, limit).await },
            )
        })
    }

    fn unfinished_torrent_titled(
        &self,
        name: &str,
        size: Option<SaidSize>,
    ) -> Result<bool, StateError> {
        let name = name.to_owned();
        read(self, move |tx| {
            let name = name.clone();
            Box::pin(async move {
                let titled = torrents_titled_tx(tx, Held::Unfinished, &name, size, 1).await?;
                Ok(!titled.is_empty())
            })
        })
    }

    fn usenet_job_titled(&self, name: &str, size: Option<SaidSize>) -> Result<bool, StateError> {
        let name = name.to_owned();
        read(self, move |tx| {
            let name = name.clone();
            Box::pin(async move { usenet_job_titled_tx(tx, &name, size).await })
        })
    }
}

pub fn torrent(job_id: u64, v1: Option<[u8; 20]>, v2: Option<[u8; 32]>) -> TorrentRecord {
    TorrentRecord {
        unpack_in_force: None,
        unpack_over: false,
        unpack_end: None,
        download_ends: 0,
        job_id: JobId(job_id),
        infohash_v1: v1,
        infohash_v2: v2,
        name: format!("torrent {job_id}"),
        custom_name: None,
        source: TorrentSource::Magnet,
        metainfo: None,
        category_id: None,
        added_at_ms: 1_000 + job_id as i64,
        kept: KeptIntent::Intent(TorrentIntent::Resumed),
        forced: false,
        completed_at_ms: None,
        storage_dir: None,
        policy_override: None,
        unpack: None,
        metadata: Default::default(),
        upload_limit: None,
        download_limit: None,
        sequential: false,
        first_last_piece_first: false,
        super_seeding: false,
        i2p: false,
        save_path: None,
        content_layout: None,
        files_dir: None,
        resolved_dir: None,
        seed_mode: false,
        move_to: None,
        queue_position: job_id as i64,
        pool_member: None,
        private: false,
        cross_seed: None,
    }
}
