// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

pub mod json;

use std::{collections::HashSet, path::PathBuf};

use crate::core::Id20;
use crate::core::magnet::Magnet;
use anyhow::Context;
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{
    AddTorrent, AddTorrentOptions, bitv_factory::BitVFactory, limits::LimitsConfig,
    session::TorrentId, torrent_state::ManagedTorrentHandle,
};

#[derive(Serialize, Deserialize, Clone)]
pub struct SerializedTorrent {
    #[serde(
        serialize_with = "serialize_info_hash",
        deserialize_with = "deserialize_info_hash"
    )]
    info_hash: Id20,
    #[serde(skip)]
    torrent_bytes: Bytes,
    trackers: HashSet<String>,
    output_folder: PathBuf,
    only_files: Option<Vec<usize>>,
    is_paused: bool,
    #[serde(default)]
    ratelimits: LimitsConfig,
    /// The torrent was on I2P (`ManagedTorrent::is_i2p`): it stays on it
    /// once restored, whatever its trackers are then. A record saved
    /// without it leaves the trackers to say.
    #[serde(default)]
    i2p: bool,
}

impl SerializedTorrent {
    pub fn info_hash(&self) -> &Id20 {
        &self.info_hash
    }
    pub fn into_add_torrent(self) -> anyhow::Result<(AddTorrent<'static>, AddTorrentOptions)> {
        let add_torrent = if !self.torrent_bytes.is_empty() {
            AddTorrent::TorrentFileBytes(self.torrent_bytes)
        } else {
            let magnet = Magnet::from_id20(
                self.info_hash,
                self.trackers.into_iter().collect(),
                self.only_files.clone(),
            )
            .to_string();
            AddTorrent::from_url(magnet)
        };

        let opts = AddTorrentOptions {
            paused: self.is_paused,
            output_folder: Some(self.output_folder.to_str().context(BrokenPath)?.to_owned()),
            only_files: self.only_files,
            overwrite: true,
            ratelimits: self.ratelimits,
            i2p: self.i2p,
            ..Default::default()
        };

        Ok((add_torrent, opts))
    }
}

// TODO: make this info_hash first, ID-second.
#[async_trait]
pub trait SessionPersistenceStore: core::fmt::Debug + Send + Sync + BitVFactory {
    async fn next_id(&self) -> anyhow::Result<TorrentId>;
    async fn store(&self, id: TorrentId, torrent: &ManagedTorrentHandle) -> anyhow::Result<()>;
    async fn delete(&self, id: TorrentId) -> anyhow::Result<()>;
    async fn get(&self, id: TorrentId) -> anyhow::Result<SerializedTorrent>;
    async fn update_metadata(
        &self,
        id: TorrentId,
        torrent: &ManagedTorrentHandle,
    ) -> anyhow::Result<()>;
    async fn stream_all(
        &self,
    ) -> anyhow::Result<BoxStream<'_, anyhow::Result<(TorrentId, SerializedTorrent)>>>;
}

fn serialize_info_hash<S>(id: &Id20, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    id.as_string().serialize(serializer)
}

fn deserialize_info_hash<'de, D>(deserializer: D) -> Result<Id20, D::Error>
where
    D: Deserializer<'de>,
{
    Id20::deserialize(deserializer)
}

/// A saved output folder is not text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("broken path")]
struct BrokenPath;

#[cfg(test)]
mod tests {
    use super::SerializedTorrent;

    // A saved torrent that was on I2P is restored on I2P, whatever its
    // trackers then (libtorrent 2.0.15 src/write_resume_data.cpp:112 saves
    // `i2p`, src/read_resume_data.cpp:279 reads it); a record saved
    // without the field leaves its trackers to say.
    #[test]
    fn a_saved_torrent_on_i2p_is_restored_on_i2p() {
        let record = |i2p: &str| {
            format!(
                r#"{{"info_hash":"{}","trackers":["http://tracker.test/announce"],"output_folder":"/out","only_files":null,"is_paused":true{i2p}}}"#,
                "0".repeat(40)
            )
        };
        let restored = |json: String| {
            let saved: SerializedTorrent = weaver_json::from_str(&json).unwrap();
            saved.into_add_torrent().unwrap().1.i2p
        };
        assert!(restored(record(r#","i2p":true"#)));
        assert!(!restored(record("")));
        let saved: SerializedTorrent = weaver_json::from_str(&record(r#","i2p":true"#)).unwrap();
        let again = weaver_json::to_string(&saved).unwrap();
        assert!(restored(again));
    }
}
