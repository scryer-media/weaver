// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Upload jobs as the database keeps them: their rows, the resume state each
// unsettled job carries, and the saved posting settings (the defaults and
// named profiles) a new usenet post's settings resolve through.

pub mod code;
pub mod model;
pub mod settings;
pub mod store;

pub use code::{PostingCode, TorrentCode, UPLOADS_UNAVAILABLE, UploadErrorCode};
// Where a part stood when a try of it failed, as a kept failure names it.
pub use weaver_posting::PostStage;

pub use model::{
    JobFailure, JobFailureReason, JobPassword, LastTry, MAX_FAILURE_FIELD_CHARS,
    MAX_TORRENT_TEXT_BYTES, MAX_TORRENT_TRACKERS, MAX_TORRENT_URL_BYTES, MAX_TORRENT_WEB_SEEDS,
    MadeTorrent, NewUploadJob, PasswordPlace, PasswordUnreadable, RemovedFiles, RunTotals,
    SavedState, Settle, StatusCounts, StatusMove, StoredPlace, TextsUnreadable, TorrentJobFormat,
    TorrentList, TorrentOptions, TorrentTexts, UploadCounters, UploadJobRow, UploadKind,
    UploadOutline, UploadStatus, UploadTorrentRow,
};
pub use settings::{
    BUILT_IN_GROUP, BUILT_IN_LANES, Layer, MAX_CHOSEN_SERVERS, MAX_PROFILE_NAME_BYTES,
    MAX_PROFILES, MAX_SETTINGS_BYTES, ObfuscationSetting, POSTING_DEFAULTS_KEY, PackagingSetting,
    PostingSettings, RecoverySetting, Resolved, ResolvedSettings, SETTINGS_VERSION,
    ServerChoiceError, SettingsDecodeError, built_in, check_layer, check_profile_name,
    check_servers, decode_profile, decode_settings, encode_profile, encode_settings, resolve,
};
pub use store::{
    MAX_JOB_TAGS, MAX_TAG_BYTES, MAX_TORRENT_TASKS, PostingProfile, PostingStore, StoreError,
    TagsFault, TorrentTextsFault, check_tags, check_torrent_texts,
};
