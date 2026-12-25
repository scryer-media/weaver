// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Why a torrent's stored rows are not read or written, by cause.

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::{
    SecretUnopened, StateError, TorrentColumn, TorrentRowStoreFault,
};
use weaver_torrent::core::torrent_metainfo::MAX_TORRENT_FILE_BYTES;

use super::model::{MAX_ADDED_WEB_SEED_URL_BYTES, MAX_ADDED_WEB_SEEDS};
use super::saved_peers::MAX_SAVED_PEERS;
use super::sealed::Unopened;

#[derive(Debug, thiserror::Error)]
pub enum TorrentRowFault {
    // A column holds a value this build does not take.
    #[error("stored torrent {what} is not valid: {value}")]
    NotValid { what: TorrentColumn, value: String },
    #[error("{0}")]
    JobId(std::num::TryFromIntError),
    #[error("{0} exceeds the database range")]
    PastRange(u64),
    #[error("{0}")]
    PolicyUnwritable(weaver_json::JsonError),
    #[error("a magnet holds at most {MAX_ADDED_WEB_SEEDS} web seeds before its metainfo")]
    TooManyPendingWebSeeds,
    #[error("a web seed URL is at most {MAX_ADDED_WEB_SEED_URL_BYTES} bytes")]
    WebSeedTooLong,
    #[error("a torrent placed from another's files needs its link and its origin")]
    CrossSeedUnplaced,
    #[error("a torrent needs a v1 or a v2 infohash")]
    NoInfohash,
    #[error("the torrent has no row to record its move on")]
    NoRowForMove,
    #[error("a path digest is not 16 bytes")]
    PathDigest,
    #[error("file {0} is out of range")]
    FileOutOfRange(i64),
    #[error("a torrent saves at most {MAX_SAVED_PEERS} peers, not {0}")]
    TooManyPeers(usize),
    #[error("a .torrent over {MAX_TORRENT_FILE_BYTES} bytes is not kept")]
    MetainfoTooLarge,
    #[error("a tracker URL of torrent {} does not decrypt: {error}", .job_id.0)]
    TrackerUnread { job_id: JobId, error: Unopened },
    #[error("{0}")]
    WebSeedUnread(Unopened),
}

// The one place a row's fault becomes the store's error, each cause as the
// same cause there.
impl From<TorrentRowFault> for StateError {
    fn from(fault: TorrentRowFault) -> Self {
        Self::TorrentRow(match fault {
            TorrentRowFault::NotValid { what, value } => {
                TorrentRowStoreFault::NotValid { what, value }
            }
            TorrentRowFault::JobId(error) => TorrentRowStoreFault::JobId(error),
            TorrentRowFault::PastRange(value) => TorrentRowStoreFault::PastRange(value),
            TorrentRowFault::PolicyUnwritable(error) => {
                TorrentRowStoreFault::PolicyUnwritable(error)
            }
            TorrentRowFault::TooManyPendingWebSeeds => {
                TorrentRowStoreFault::TooManyPendingWebSeeds {
                    most: MAX_ADDED_WEB_SEEDS,
                }
            }
            TorrentRowFault::WebSeedTooLong => TorrentRowStoreFault::WebSeedTooLong {
                most: MAX_ADDED_WEB_SEED_URL_BYTES,
            },
            TorrentRowFault::CrossSeedUnplaced => TorrentRowStoreFault::CrossSeedUnplaced,
            TorrentRowFault::NoInfohash => TorrentRowStoreFault::NoInfohash,
            TorrentRowFault::NoRowForMove => TorrentRowStoreFault::NoRowForMove,
            TorrentRowFault::PathDigest => TorrentRowStoreFault::PathDigest,
            TorrentRowFault::FileOutOfRange(index) => TorrentRowStoreFault::FileOutOfRange(index),
            TorrentRowFault::TooManyPeers(given) => TorrentRowStoreFault::TooManyPeers {
                most: MAX_SAVED_PEERS,
                given,
            },
            TorrentRowFault::MetainfoTooLarge => TorrentRowStoreFault::MetainfoTooLarge {
                most: MAX_TORRENT_FILE_BYTES,
            },
            TorrentRowFault::TrackerUnread { job_id, error } => {
                TorrentRowStoreFault::TrackerUnread {
                    job_id,
                    error: error.into(),
                }
            }
            TorrentRowFault::WebSeedUnread(error) => {
                TorrentRowStoreFault::WebSeedUnread(error.into())
            }
        })
    }
}

impl From<Unopened> for SecretUnopened {
    fn from(error: Unopened) -> Self {
        match error {
            Unopened::NoUrlKey => Self::NoUrlKey,
            Unopened::NoSearchSecretKey => Self::NoSearchSecretKey,
            Unopened::NoMetainfoKey => Self::NoMetainfoKey,
            Unopened::Undecrypted(fault) => Self::Undecrypted(fault),
            Unopened::NotText(error) => Self::NotText(error),
            Unopened::NotDecoded(error) => Self::NotDecoded(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Each fault reads as it did when its words were written at its site.
    #[test]
    fn each_row_fault_reads_as_it_always_has() {
        let policy = weaver_json::from_str::<u8>("x").unwrap_err();
        let policy_words = policy.to_string();
        let job_id = u64::try_from(-1_i64).unwrap_err();
        let job_words = job_id.to_string();
        for (fault, words) in [
            (
                TorrentRowFault::NotValid {
                    what: TorrentColumn::Intent,
                    value: "flying".into(),
                },
                "stored torrent intent is not valid: flying",
            ),
            (TorrentRowFault::JobId(job_id), &*job_words),
            (
                TorrentRowFault::PastRange(u64::MAX),
                "18446744073709551615 exceeds the database range",
            ),
            (TorrentRowFault::PolicyUnwritable(policy), &*policy_words),
            (
                TorrentRowFault::TooManyPendingWebSeeds,
                &*format!(
                    "a magnet holds at most {MAX_ADDED_WEB_SEEDS} web seeds before its metainfo"
                ),
            ),
            (
                TorrentRowFault::WebSeedTooLong,
                &*format!("a web seed URL is at most {MAX_ADDED_WEB_SEED_URL_BYTES} bytes"),
            ),
            (
                TorrentRowFault::CrossSeedUnplaced,
                "a torrent placed from another's files needs its link and its origin",
            ),
            (
                TorrentRowFault::NoInfohash,
                "a torrent needs a v1 or a v2 infohash",
            ),
            (
                TorrentRowFault::NoRowForMove,
                "the torrent has no row to record its move on",
            ),
            (TorrentRowFault::PathDigest, "a path digest is not 16 bytes"),
            (
                TorrentRowFault::FileOutOfRange(-4),
                "file -4 is out of range",
            ),
            (
                TorrentRowFault::TooManyPeers(9),
                &*format!("a torrent saves at most {MAX_SAVED_PEERS} peers, not 9"),
            ),
            (
                TorrentRowFault::MetainfoTooLarge,
                &*format!("a .torrent over {MAX_TORRENT_FILE_BYTES} bytes is not kept"),
            ),
            (
                TorrentRowFault::TrackerUnread {
                    job_id: JobId(7),
                    error: Unopened::NoUrlKey,
                },
                "a tracker URL of torrent 7 does not decrypt: \
                 no instance key to decrypt a tracker URL",
            ),
            (
                TorrentRowFault::WebSeedUnread(Unopened::NoUrlKey),
                "no instance key to decrypt a tracker URL",
            ),
        ] {
            assert_eq!(fault.to_string(), words);
            let error = StateError::from(fault);
            assert!(matches!(error, StateError::TorrentRow(_)));
            assert_eq!(error.to_string(), format!("database error: {words}"));
        }
    }
}
