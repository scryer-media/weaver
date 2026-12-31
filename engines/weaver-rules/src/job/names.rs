// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a rule about a job calls things: the one place each text is written.

use crate::family::Name;

/// An enum of names, each with the number a stored form carries.
macro_rules! names {
    (
        $(#[$about:meta])*
        $kind:ident {
            $($variant:ident = $code:literal $text:literal,)+
        }
    ) => {
        $(#[$about])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $kind {
            $($variant,)+
        }

        impl $kind {
            pub const ALL: [Self; [$($text),+].len()] = [$(Self::$variant,)+];
        }

        impl Name for $kind {
            fn name(self) -> &'static str {
                match self {
                    $(Self::$variant => $text,)+
                }
            }

            fn code(self) -> u8 {
                match self {
                    $(Self::$variant => $code,)+
                }
            }

            fn from_code(code: u8) -> Option<Self> {
                match code {
                    $($code => Some(Self::$variant),)+
                    _ => None,
                }
            }
        }
    };
}

/// An enum of the texts a field may hold.
macro_rules! choices {
    (
        $(#[$about:meta])*
        $kind:ident {
            $($variant:ident $text:literal,)+
        }
    ) => {
        $(#[$about])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $kind {
            $($variant,)+
        }

        impl $kind {
            pub const ALL: [Self; [$($text),+].len()] = [$(Self::$variant,)+];

            /// The text of each, in the order of [`Self::ALL`].
            pub const NAMES: &'static [&'static str] = &{
                let mut names = [""; Self::ALL.len()];
                let mut at = 0;
                while at < names.len() {
                    names[at] = Self::ALL[at].as_str();
                    at += 1;
                }
                names
            };

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $text,)+
                }
            }
        }
    };
}

// The numbers below are stored: never change one, nor use one again.

names! {
    /// What a rule reads of any job, as `input.job.<name>`.
    JobField {
        Kind = 1 "kind",
        Name = 2 "name",
        Category = 3 "category",
        Tags = 4 "tags",
        State = 5 "state",
        Private = 6 "private",
        SizeBytes = 7 "size_bytes",
        ProgressPercent = 8 "progress_percent",
        AgeHours = 9 "age_hours",
    }
}

names! {
    /// What a rule reads of a job as `input.facts.<name>`.
    JobFact {
        Ratio = 1 "ratio",
        UploadedBytes = 2 "uploaded_bytes",
        DownloadedBytes = 3 "downloaded_bytes",
        RunUploadedBytes = 4 "run_uploaded_bytes",
        RunDownloadedBytes = 5 "run_downloaded_bytes",
        WastedBytes = 6 "wasted_bytes",
        HaveBytes = 7 "have_bytes",
        WantedBytes = 8 "wanted_bytes",
        RemainingBytes = 9 "remaining_bytes",
        UploadBps = 10 "upload_bps",
        DownloadBps = 11 "download_bps",
        UploadAvgBps = 12 "upload_avg_bps",
        DownloadAvgBps = 13 "download_avg_bps",
        EtaSeconds = 14 "eta_seconds",
        UploadLimit = 15 "upload_limit",
        DownloadLimit = 16 "download_limit",
        Peers = 17 "peers",
        PeersSeeding = 18 "peers_seeding",
        PeersLeeching = 19 "peers_leeching",
        MaxPeers = 20 "max_peers",
        SwarmSeeds = 21 "swarm_seeds",
        SwarmLeechers = 22 "swarm_leechers",
        ActiveHours = 23 "active_hours",
        SeedingHours = 24 "seeding_hours",
        ConsecutiveSeedingHours = 25 "consecutive_seeding_hours",
        IdleHours = 26 "idle_hours",
        CompletedHours = 27 "completed_hours",
        LastSeenCompleteHours = 28 "last_seen_complete_hours",
        SeedingGoalMet = 29 "seeding_goal_met",
        Forced = 30 "forced",
        CrossSeed = 31 "cross_seed",
        Source = 32 "source",
        Version = 33 "version",
        Infohash = 34 "infohash",
        OriginalName = 35 "original_name",
        Comment = 36 "comment",
        CreatedBy = 37 "created_by",
        TrackerHosts = 38 "tracker_hosts",
        TrackerStatuses = 39 "tracker_statuses",
        TrackerRule = 40 "tracker_rule",
        QueuePosition = 41 "queue_position",
        PausedBy = 42 "paused_by",
        StorageDir = 43 "storage_dir",
        DiskFreeBytes = 44 "disk_free_bytes",
        Health = 45 "health",
        FailedBytes = 46 "failed_bytes",
        TotalFiles = 47 "total_files",
        CompletedFiles = 48 "completed_files",
        RemainingParFiles = 49 "remaining_par_files",
        HasPassword = 50 "has_password",
        TotalArticles = 51 "total_articles",
        PostedArticles = 52 "posted_articles",
        AcceptedArticles = 53 "accepted_articles",
        FailedTries = 54 "failed_tries",
        Reposts = 55 "reposts",
        Profile = 56 "profile",
        ErrorCode = 57 "error_code",
        CrossSeedSource = 58 "cross_seed_source",
        CrossSeedOrigin = 59 "cross_seed_origin",
        CrossSeedPartial = 60 "cross_seed_partial",
    }
}

names! {
    /// What a rule about a job may set.
    JobHead {
        AddTags = 1 "add_tags",
        RemoveTags = 2 "remove_tags",
        SetUploadLimit = 3 "set_upload_limit",
        SetDownloadLimit = 4 "set_download_limit",
        Pause = 5 "pause",
        Resume = 6 "resume",
        StopSeeding = 7 "stop_seeding",
        RunScript = 8 "run_script",
        SearchCrossSeeds = 9 "search_cross_seeds",
    }
}

choices! {
    /// What `input.job.kind` holds.
    JobKind {
        Torrent "torrent",
        Usenet "usenet",
        UsenetUpload "usenet_upload",
        TorrentUpload "torrent_upload",
    }
}

choices! {
    /// What `input.job.state` holds, over every kind of job.
    JobState {
        Queued "queued",
        Checking "checking",
        FetchingMetadata "fetching_metadata",
        Downloading "downloading",
        Stalled "stalled",
        NeedsCertificate "needs_certificate",
        Seeding "seeding",
        Paused "paused",
        FilesMissing "files_missing",
        Stopped "stopped",
        Moving "moving",
        Processing "processing",
        Complete "complete",
        Partial "partial",
        Failed "failed",
        Preparing "preparing",
        Posting "posting",
        Held "held",
        Posted "posted",
        Cancelled "cancelled",
        Created "created",
    }
}

choices! {
    /// What `input.facts.source` holds: what a torrent was added from.
    JobSource {
        Magnet "magnet",
        Metainfo "metainfo",
    }
}

choices! {
    /// What `input.facts.cross_seed_source` holds: what a cross-seed's files
    /// were linked from.
    JobCrossSeedSource {
        Torrent "torrent",
        Usenet "usenet",
    }
}

choices! {
    /// What `input.facts.cross_seed_origin` holds: who asked for a cross-seed.
    JobCrossSeedOrigin {
        Operator "operator",
        Feed "feed",
        Search "search",
        Announce "announce",
    }
}

choices! {
    /// What `input.facts.version` holds: which hashes verify a torrent.
    JobTorrentVersion {
        V1 "v1",
        V2 "v2",
        Hybrid "hybrid",
    }
}

choices! {
    /// What `input.facts.paused_by` holds: who paused a job.
    JobPauser {
        Manual "manual",
        Scheduled "scheduled",
        SpeedTest "speed_test",
        Wifi "wifi",
    }
}

choices! {
    /// What `input.facts.tracker_statuses` holds, one for each tracker.
    JobTrackerStatus {
        NotContacted "not_contacted",
        Working "working",
        NotWorking "not_working",
        TrackerError "tracker_error",
        Unreachable "unreachable",
        Disabled "disabled",
        Unsupported "unsupported",
    }
}
