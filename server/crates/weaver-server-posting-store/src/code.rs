// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The error codes an upload job's row holds and a request for one is refused
// with: a post's, and a torrent job's. The torrent engine's own causes are
// carried under the `TORRENT_` prefix.

pub use weaver_server_db::persistence::refusal_code::{
    PostingCode, TorrentCode, UPLOADS_UNAVAILABLE,
};

// The code an upload job's row holds, of either kind of job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadErrorCode {
    Posting(PostingCode),
    Torrent(TorrentCode),
    // One this version does not know, as its row holds it.
    Unknown(String),
}

impl UploadErrorCode {
    pub fn from_stored(stored: String) -> Self {
        if let Some(code) = PostingCode::from_stored(&stored) {
            Self::Posting(code)
        } else if let Some(code) = TorrentCode::from_stored(&stored) {
            Self::Torrent(code)
        } else {
            Self::Unknown(stored)
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Posting(code) => code.as_str(),
            Self::Torrent(code) => code.as_str(),
            Self::Unknown(stored) => stored,
        }
    }
}

impl From<PostingCode> for UploadErrorCode {
    fn from(code: PostingCode) -> Self {
        Self::Posting(code)
    }
}

impl From<TorrentCode> for UploadErrorCode {
    fn from(code: TorrentCode) -> Self {
        Self::Torrent(code)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The posting codes, as released.
    #[test]
    fn the_posting_codes_are_as_released() {
        let codes: Vec<&str> = PostingCode::ALL.iter().map(|code| code.as_str()).collect();
        assert_eq!(
            codes,
            [
                "POSTING_DISABLED",
                "POSTING_SETTINGS_INVALID",
                "POSTING_PLAN_INVALID",
                "POSTING_NO_SERVER",
                "POSTING_SERVER_REFUSED",
                "POSTING_NOT_PERMITTED",
                "POSTING_INPUT_CHANGED",
                "POSTING_INPUT_UNREADABLE",
                "POSTING_STAGING_FAILED",
                "POSTING_RECOVERY_FAILED",
                "POSTING_ARCHIVE_FAILED",
                "POSTING_ARCHIVE_CHANGED",
                "POSTING_POST_FAILED",
                "POSTING_STATE_UNREADABLE",
                "POSTING_NZB_FAILED",
                "POSTING_SAVE_FAILED",
                "POSTING_PASSWORD_INVALID",
                "POSTING_PASSWORD_NEEDS_KEY",
                "POSTING_PASSWORD_MISSING",
                "POSTING_JOB_NOT_FOUND",
                "POSTING_JOB_STATE",
                "POSTING_PROFILE_NOT_FOUND",
                "POSTING_TOO_MANY_PROFILES",
                "POSTING_SERVERS_INVALID",
            ]
        );
    }

    // Every code reads back as itself from the row that holds it, and one
    // from another version keeps its text.
    #[test]
    fn each_code_reads_back_from_its_row() {
        for code in PostingCode::ALL.iter().copied() {
            let read = UploadErrorCode::from_stored(code.as_str().to_owned());
            assert_eq!(read, UploadErrorCode::Posting(code));
            assert_eq!(read.as_str(), code.as_str());
        }
        for code in TorrentCode::ALL.iter().copied() {
            let read = UploadErrorCode::from_stored(code.as_str().to_owned());
            assert_eq!(read, UploadErrorCode::Torrent(code));
            assert_eq!(read.as_str(), code.as_str());
        }
        let later = UploadErrorCode::from_stored("POSTING_LATER".to_owned());
        assert_eq!(later, UploadErrorCode::Unknown("POSTING_LATER".to_owned()));
        assert_eq!(later.as_str(), "POSTING_LATER");
    }
}
