// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use weaver_server_disk::store::Location;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScriptKind {
    PostProcessing,
    Queue,
    Scan,
    Scheduler,
    Feed,
    Rule,
}

impl ScriptKind {
    pub const ALL: [Self; 6] = [
        Self::PostProcessing,
        Self::Queue,
        Self::Scan,
        Self::Scheduler,
        Self::Feed,
        Self::Rule,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::PostProcessing => "POST-PROCESSING",
            Self::Queue => "QUEUE",
            Self::Scan => "SCAN",
            Self::Scheduler => "SCHEDULER",
            Self::Feed => "FEED",
            // Weaver's own kind, not one of NZBGet's header words.
            Self::Rule => "rule",
        }
    }
}

// Declaration order is NZBGet's event priority, from lowest to highest.
// Weaver's own events follow NZBGet's, so each keeps the priority a queued
// event was stored with.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum QueueEvent {
    FileDownloaded,
    UrlCompleted,
    NzbMarked,
    NzbAdded,
    NzbNamed,
    NzbDownloaded,
    NzbDeleted,
    // A torrent met its seeding goals.
    SeedingFinished,
    // A torrent stopped seeding before its goals were met.
    SeedingStopped,
    // An egress's quota, in one direction, came to a state: back to normal,
    // trickling past an upload soft cap, or stopped.
    QuotaNormal,
    QuotaTrickle,
    QuotaStopped,
    // A configured route went from up to down.
    RouteDown,
    // A torrent's job at the points an NZB job raises NZB_MARKED, NZB_ADDED,
    // NZB_DOWNLOADED and NZB_DELETED.
    TorrentMarked,
    TorrentAdded,
    TorrentDownloaded,
    TorrentDeleted,
    // Raised beside the job's own ADDED, DOWNLOADED or DELETED event, for
    // every kind of job.
    JobAdded,
    JobDownloaded,
    JobDeleted,
    // A route told down is available again.
    RouteUp,
    // A job came to its end: an NZB job's as its history row is written,
    // complete, partial or failed; a torrent's when its download is over and
    // its files are in place, or when it failed short of that. A job deleted
    // by hand never finishes.
    JobFinished,
    // A torrent was added as a cross-seed of a torrent or a finished job
    // here, beside its own TORRENT_ADDED.
    CrossSeedAdded,
    // One asked for was not: it could not be fetched, was not proven to be
    // the files here, or could not be placed or added.
    CrossSeedFailed,
}

impl QueueEvent {
    // NZB_NAMED is retained for truthful declarations, but Weaver does not raise it.
    pub const ALL: [Self; 24] = [
        Self::FileDownloaded,
        Self::UrlCompleted,
        Self::NzbMarked,
        Self::NzbAdded,
        Self::NzbNamed,
        Self::NzbDownloaded,
        Self::NzbDeleted,
        Self::SeedingFinished,
        Self::SeedingStopped,
        Self::QuotaNormal,
        Self::QuotaTrickle,
        Self::QuotaStopped,
        Self::RouteDown,
        Self::TorrentMarked,
        Self::TorrentAdded,
        Self::TorrentDownloaded,
        Self::TorrentDeleted,
        Self::JobAdded,
        Self::JobDownloaded,
        Self::JobDeleted,
        Self::RouteUp,
        Self::JobFinished,
        Self::CrossSeedAdded,
        Self::CrossSeedFailed,
    ];

    // Whether the event is about a download, which has a directory.
    fn has_directory(self) -> bool {
        match self {
            Self::FileDownloaded
            | Self::NzbMarked
            | Self::NzbAdded
            | Self::NzbNamed
            | Self::NzbDownloaded
            | Self::NzbDeleted
            | Self::SeedingFinished
            | Self::SeedingStopped
            | Self::TorrentMarked
            | Self::TorrentAdded
            | Self::TorrentDownloaded
            | Self::TorrentDeleted
            | Self::JobAdded
            | Self::JobDownloaded
            | Self::JobDeleted
            | Self::JobFinished
            | Self::CrossSeedAdded => true,
            Self::UrlCompleted
            | Self::QuotaNormal
            | Self::QuotaTrickle
            | Self::QuotaStopped
            | Self::RouteDown
            | Self::RouteUp
            | Self::CrossSeedFailed => false,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::FileDownloaded => "FILE_DOWNLOADED",
            Self::UrlCompleted => "URL_COMPLETED",
            Self::NzbMarked => "NZB_MARKED",
            Self::NzbAdded => "NZB_ADDED",
            Self::NzbNamed => "NZB_NAMED",
            Self::NzbDownloaded => "NZB_DOWNLOADED",
            Self::NzbDeleted => "NZB_DELETED",
            Self::SeedingFinished => "SEEDING_FINISHED",
            Self::SeedingStopped => "SEEDING_STOPPED",
            Self::QuotaNormal => "QUOTA_NORMAL",
            Self::QuotaTrickle => "QUOTA_TRICKLE",
            Self::QuotaStopped => "QUOTA_STOPPED",
            Self::RouteDown => "ROUTE_DOWN",
            Self::TorrentMarked => "TORRENT_MARKED",
            Self::TorrentAdded => "TORRENT_ADDED",
            Self::TorrentDownloaded => "TORRENT_DOWNLOADED",
            Self::TorrentDeleted => "TORRENT_DELETED",
            Self::JobAdded => "JOB_ADDED",
            Self::JobDownloaded => "JOB_DOWNLOADED",
            Self::JobDeleted => "JOB_DELETED",
            Self::RouteUp => "ROUTE_UP",
            Self::JobFinished => "JOB_FINISHED",
            Self::CrossSeedAdded => "CROSS_SEED_ADDED",
            Self::CrossSeedFailed => "CROSS_SEED_FAILED",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|event| event.as_str() == name)
    }

    // The event every kind of job raises beside this one, if any.
    pub fn generic(self) -> Option<Self> {
        match self {
            Self::NzbAdded | Self::TorrentAdded => Some(Self::JobAdded),
            Self::NzbDownloaded | Self::TorrentDownloaded => Some(Self::JobDownloaded),
            Self::NzbDeleted | Self::TorrentDeleted => Some(Self::JobDeleted),
            _ => None,
        }
    }

    // A job's download is complete: NZB_DOWNLOADED, TORRENT_DOWNLOADED or
    // JOB_DOWNLOADED.
    pub fn downloaded(self) -> bool {
        matches!(
            self,
            Self::NzbDownloaded | Self::TorrentDownloaded | Self::JobDownloaded
        )
    }

    // A job was marked: NZB_MARKED or TORRENT_MARKED.
    pub fn marked(self) -> bool {
        matches!(self, Self::NzbMarked | Self::TorrentMarked)
    }

    // The event for an egress's quota coming to `state`.
    pub fn quota(state: weaver_server_net::bandwidth::QuotaState) -> Self {
        match state {
            weaver_server_net::bandwidth::QuotaState::Normal => Self::QuotaNormal,
            weaver_server_net::bandwidth::QuotaState::Trickle => Self::QuotaTrickle,
            weaver_server_net::bandwidth::QuotaState::Stopped => Self::QuotaStopped,
        }
    }
}

// Where the folders a script is handed are: all of them on this machine, or
// at least one on a share, whose path is then the share's written form and
// opens nothing here.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectoryKind {
    #[default]
    Local,
    Share,
}

impl DirectoryKind {
    pub fn of(folder: &Location) -> Self {
        match folder.share_key() {
            None => Self::Local,
            Some(_) => Self::Share,
        }
    }

    // As a script reads it in `WEAVER_DIRECTORY_KIND`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Share => "share",
        }
    }
}

// The variables Weaver's own events give a script, beside NZBGet's.
pub mod vars {
    // Every script: whether a folder it is handed is on a share, `share`, or
    // all are on this machine, `local`.
    pub const DIRECTORY_KIND: &str = "WEAVER_DIRECTORY_KIND";
    // `torrent` for a torrent's job.
    pub const PROTOCOL: &str = "WEAVER_PROTOCOL";
    // A torrent's hashes in hex, empty when it has none of that version.
    pub const INFOHASH_V1: &str = "WEAVER_INFOHASH_V1";
    pub const INFOHASH_V2: &str = "WEAVER_INFOHASH_V2";
    // The tracker a torrent last announced to, else its first.
    pub const TRACKER: &str = "WEAVER_TRACKER";
    // SEEDING_FINISHED: what the goal does now, `stop`, `remove` or
    // `remove_with_data`.
    pub const SEEDING_ACTION: &str = "WEAVER_SEEDING_ACTION";
    // SEEDING_STOPPED: why, `paused`, `removed` or `failed`.
    pub const SEEDING_STOPPED_REASON: &str = "WEAVER_SEEDING_STOPPED_REASON";
    // QUOTA_*, ROUTE_DOWN and ROUTE_UP: the egress. QUOTA_*: the direction (`download` or `upload`) and the
    // state it came to (`normal`, `trickle` or `stopped`).
    pub const EGRESS_ID: &str = "WEAVER_EGRESS_ID";
    pub const QUOTA_DIRECTION: &str = "WEAVER_QUOTA_DIRECTION";
    pub const QUOTA_STATE: &str = "WEAVER_QUOTA_STATE";
    // ROUTE_DOWN and ROUTE_UP: the route's kind (`interface`,
    // `source_address`, `http_connect`, `http3_connect`, `socks5`, `ssh`,
    // `wireguard` or `pool`) and its name. ROUTE_DOWN alone: why it is down.
    pub const ROUTE_KIND: &str = "WEAVER_ROUTE_KIND";
    pub const ROUTE_NAME: &str = "WEAVER_ROUTE_NAME";
    pub const ROUTE_REASON: &str = "WEAVER_ROUTE_REASON";
    // A rule's run: the rule that named the script job.
    pub const RULE_ID: &str = "WEAVER_RULE_ID";
    pub const RULE_NAME: &str = "WEAVER_RULE_NAME";
    // A rule's run for an upload job: what it uploads (`usenet` or
    // `torrent`), where the job stands, and the NZB it made, when it has one.
    pub const UPLOAD_KIND: &str = "WEAVER_UPLOAD_KIND";
    pub const UPLOAD_STATUS: &str = "WEAVER_UPLOAD_STATUS";
    pub const UPLOAD_NZB: &str = "WEAVER_UPLOAD_NZB";
    // A rule's run for an upload job: its tags, comma separated.
    pub const TAGS: &str = "WEAVER_TAGS";
    // JOB_FINISHED: how the job ended (`complete`, `partial` or `failed`),
    // the stage that failed or left it short (`download`, `verify`, `repair`,
    // `extract` or `move`) and the failure in words, each empty when there is
    // none; its size in bytes; and the seconds from its arrival to its end.
    pub const JOB_STATUS: &str = "WEAVER_JOB_STATUS";
    pub const JOB_STAGE: &str = "WEAVER_JOB_STAGE";
    pub const JOB_MESSAGE: &str = "WEAVER_JOB_MESSAGE";
    pub const JOB_SIZE: &str = "WEAVER_JOB_SIZE";
    pub const JOB_DURATION: &str = "WEAVER_JOB_DURATION";
    // CROSS_SEED_ADDED and CROSS_SEED_FAILED: the job whose files it is, or
    // was to be, made of and what that is (`torrent` or `usenet`), both empty
    // where there is none to name; what asked for it (`operator`, `feed`,
    // `search` or `announce`); and what came of it, by its code.
    pub const CROSS_SEED_SOURCE_ID: &str = "WEAVER_CROSS_SEED_SOURCE_ID";
    pub const CROSS_SEED_SOURCE_KIND: &str = "WEAVER_CROSS_SEED_SOURCE_KIND";
    pub const CROSS_SEED_ORIGIN: &str = "WEAVER_CROSS_SEED_ORIGIN";
    pub const CROSS_SEED_OUTCOME: &str = "WEAVER_CROSS_SEED_OUTCOME";
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize)]
pub enum ScriptTaskTime {
    Startup,
    Hourly { minute: u8 },
    Daily { hour: u8, minute: u8 },
}

impl std::str::FromStr for ScriptTaskTime {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let invalid = "invalid script task time";
        if value == "*" {
            return Ok(Self::Startup);
        }
        let (hour, minute) = value.split_once(':').ok_or(invalid)?;
        let number = |value: &str, max: u8| {
            if value.is_empty() || value.len() > 2 || !value.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid);
            }
            value
                .parse::<u8>()
                .ok()
                .filter(|value| *value <= max)
                .ok_or(invalid)
        };
        let minute = number(minute, 59)?;
        if hour == "*" {
            Ok(Self::Hourly { minute })
        } else {
            Ok(Self::Daily {
                hour: number(hour, 23)?,
                minute,
            })
        }
    }
}

impl fmt::Display for ScriptTaskTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Startup => f.write_str("*"),
            Self::Hourly { minute } => write!(f, "*:{minute:02}"),
            Self::Daily { hour, minute } => write!(f, "{hour:02}:{minute:02}"),
        }
    }
}

#[derive(Debug, Default, Clone, Eq, PartialEq)]
pub enum ScriptEventLabel {
    #[default]
    PostProcessing,
    Queue(QueueEvent),
    Scan,
    Scheduler(u64),
    Feed(u64),
    Rule,
}

// What a label of a queue event starts with.
const QUEUE_KIND: &str = "queue";

impl ScriptEventLabel {
    // The label a stored or sent text names, as [`fmt::Display`] writes it.
    pub fn parse(label: &str) -> Option<Self> {
        match label {
            "post_processing" => Some(Self::PostProcessing),
            "scan" => Some(Self::Scan),
            "rule" => Some(Self::Rule),
            _ => label.split_once(':').and_then(|(kind, value)| match kind {
                QUEUE_KIND => QueueEvent::from_name(value).map(Self::Queue),
                "scheduler" => value.parse().ok().map(Self::Scheduler),
                "feed" => value.parse().ok().map(Self::Feed),
                _ => None,
            }),
        }
    }

    pub const fn queue_event(&self) -> Option<QueueEvent> {
        match self {
            Self::Queue(event) => Some(*event),
            Self::PostProcessing | Self::Scan | Self::Scheduler(_) | Self::Feed(_) | Self::Rule => {
                None
            }
        }
    }

    pub fn kind(&self) -> ScriptKind {
        match self {
            Self::PostProcessing => ScriptKind::PostProcessing,
            Self::Queue(_) => ScriptKind::Queue,
            Self::Scan => ScriptKind::Scan,
            Self::Scheduler(_) => ScriptKind::Scheduler,
            Self::Feed(_) => ScriptKind::Feed,
            Self::Rule => ScriptKind::Rule,
        }
    }

    // Whether what raised the event has a directory for its script to work
    // in: a download's own, that of the job a rule names, or the one a scan's
    // or a feed's file is in.
    pub fn has_directory(&self) -> bool {
        match self {
            Self::PostProcessing | Self::Scan | Self::Rule | Self::Feed(_) => true,
            Self::Scheduler(_) => false,
            Self::Queue(event) => event.has_directory(),
        }
    }
}

impl fmt::Display for ScriptEventLabel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PostProcessing => f.write_str("post_processing"),
            Self::Queue(event) => write!(f, "{QUEUE_KIND}:{}", event.as_str()),
            Self::Scan => f.write_str("scan"),
            Self::Scheduler(id) => write!(f, "scheduler:{id}"),
            Self::Feed(id) => write!(f, "feed:{id}"),
            Self::Rule => f.write_str("rule"),
        }
    }
}

impl Serialize for ScriptEventLabel {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ScriptEventLabel {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).ok_or_else(|| serde::de::Error::custom("invalid script event"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_label_is_written_as_its_kind_and_what_it_ran_for_and_read_back() {
        let labels = [
            (
                ScriptEventLabel::PostProcessing,
                "post_processing".to_owned(),
            ),
            (ScriptEventLabel::Scan, "scan".to_owned()),
            (ScriptEventLabel::Rule, "rule".to_owned()),
            (ScriptEventLabel::Scheduler(7), "scheduler:7".to_owned()),
            (ScriptEventLabel::Feed(9), "feed:9".to_owned()),
        ];
        let queue = QueueEvent::ALL.map(|event| {
            (
                ScriptEventLabel::Queue(event),
                format!("queue:{}", event.as_str()),
            )
        });
        for (label, text) in labels.into_iter().chain(queue) {
            assert_eq!(label.to_string(), text);
            let stored = weaver_json::to_string(&text).unwrap();
            assert_eq!(weaver_json::to_string(&label).unwrap(), stored);
            assert_eq!(
                weaver_json::from_str::<ScriptEventLabel>(&stored).unwrap(),
                label
            );
        }
    }
}
