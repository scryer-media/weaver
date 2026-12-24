// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The key names of both blobs, each written once.

macro_rules! keys {
    ($(#[$doc:meta])* $name:ident { $($variant:ident = $text:literal,)* }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum $name {
            $($variant,)*
        }

        impl $name {
            /// The key as written in the blob.
            pub const fn name(self) -> &'static str {
                match self {
                    $(Self::$variant => $text,)*
                }
            }

            pub(crate) fn from_name(name: &[u8]) -> Option<Self> {
                match std::str::from_utf8(name).ok()? {
                    $($text => Some(Self::$variant),)*
                    _ => None,
                }
            }
        }
    };
}

keys! {
    /// A top-level key of the resume data: those libtorrent's
    /// `write_resume_data` writes and `read_resume_data` reads, and
    /// qBittorrent's own (bencoderesumedatastorage.cpp:303-365, :573-599).
    ResumeKey {
        ActiveTime = "active_time",
        AddedTime = "added_time",
        Allocation = "allocation",
        ApplyIpFilter = "apply_ip_filter",
        AutoManaged = "auto_managed",
        BannedPeers = "banned_peers",
        BannedPeers6 = "banned_peers6",
        Comment = "comment",
        CompletedTime = "completed_time",
        CreatedBy = "created by",
        CreationDate = "creation date",
        DisableDht = "disable_dht",
        DisableLsd = "disable_lsd",
        DisablePex = "disable_pex",
        DisableV1Hashes = "disable_v1_hashes",
        DownloadRateLimit = "download_rate_limit",
        FileFormat = "file-format",
        FilePriority = "file_priority",
        FileVersion = "file-version",
        FinishedTime = "finished_time",
        I2p = "i2p",
        Info = "info",
        InfoHash = "info-hash",
        InfoHash2 = "info-hash2",
        LastDownload = "last_download",
        LastSeenComplete = "last_seen_complete",
        LastUpload = "last_upload",
        LibtorrentVersion = "libtorrent-version",
        MappedFiles = "mapped_files",
        MaxConnections = "max_connections",
        MaxUploads = "max_uploads",
        Name = "name",
        NumComplete = "num_complete",
        NumDownloaded = "num_downloaded",
        NumIncomplete = "num_incomplete",
        PartFileDir = "part_file_dir",
        Paused = "paused",
        Peers = "peers",
        Peers6 = "peers6",
        PiecePriority = "piece_priority",
        Pieces = "pieces",
        QbtCategory = "qBt-category",
        QbtComment = "qBt-comment",
        QbtContentLayout = "qBt-contentLayout",
        QbtDownloadPath = "qBt-downloadPath",
        QbtFirstLastPiecePriority = "qBt-firstLastPiecePriority",
        QbtHasRootFolder = "qBt-hasRootFolder",
        QbtInactiveSeedingTimeLimit = "qBt-inactiveSeedingTimeLimit",
        QbtName = "qBt-name",
        QbtRatioLimit = "qBt-ratioLimit",
        QbtSavePath = "qBt-savePath",
        QbtSeedStatus = "qBt-seedStatus",
        QbtSeedingTimeLimit = "qBt-seedingTimeLimit",
        QbtShareLimitAction = "qBt-shareLimitAction",
        QbtShareLimitsMode = "qBt-shareLimitsMode",
        QbtSslCertificate = "qBt-sslCertificate",
        QbtSslDhParams = "qBt-sslDhParams",
        QbtSslPrivateKey = "qBt-sslPrivateKey",
        QbtStopCondition = "qBt-stopCondition",
        QbtTags = "qBt-tags",
        RootCertificate = "root_certificate",
        SavePath = "save_path",
        SeedMode = "seed_mode",
        SeedingTime = "seeding_time",
        SequentialDownload = "sequential_download",
        ShareMode = "share_mode",
        StopWhenReady = "stop_when_ready",
        SuperSeeding = "super_seeding",
        TotalDownloaded = "total_downloaded",
        TotalUploaded = "total_uploaded",
        Trackers = "trackers",
        Trees = "trees",
        Unfinished = "unfinished",
        UploadMode = "upload_mode",
        UploadRateLimit = "upload_rate_limit",
        Url = "url",
        UrlList = "url-list",
        Verified = "verified",
    }
}

keys! {
    /// `info` and the keys read inside it.
    TorrentKey {
        Attributes = "attr",
        FileTree = "file tree",
        Files = "files",
        Info = "info",
        Length = "length",
        MetaVersion = "meta version",
        PieceLength = "piece length",
        Pieces = "pieces",
        PiecesRoot = "pieces root",
        Private = "private",
    }
}
