// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt;

use crate::jobs::control::HoldOrigin;

// Why a job waits, by cause. Each reads as the one word the queue answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitCode {
    // Read back from the database after a restart, not yet put together.
    Restoring,
    // Its posting is younger than the propagation delay.
    Propagation,
    // It would download now, but every download slot is taken.
    NzbSlot,
    // It waits for room on a disk, in whatever phase it is in.
    DiskSpace,
    // It has more to fetch than its disk holds above the reserve even empty:
    // it never starts there, and never fails for it.
    DiskTooSmall,
    // Too many fetched bytes wait to be written.
    BytePressure,
    // No news server is set up.
    NoServer,
    // Its articles wait for the restart checkpoint to catch up.
    Checkpoint,
    // Posting fills every server the job may use.
    ConnectionsPosting,
    ConnectionCapacity,
    ServerQuota,
    NoEligibleServer,
    RouteFull,
    LaneReplaced,
    Connecting,
    Transport,
    // The wait an article refused for the login records for its one-second
    // retry.
    LoginBlocked,
    // A torrent whose write found no room: it fetches nothing.
    DiskFull,
    GoalMet,
    // A hold from this origin stops it.
    Held(HoldOrigin),
    // A magnet asking trackers for its metadata.
    FetchTrackers,
    FetchDiscovery,
    FetchWaiting,
    ListersUnknown,
    CopyFailed,
    LinkedFiles,
    ListedFiles,
}

impl WaitCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Restoring => "Restoring saved job",
            Self::Propagation => "propagation_delay",
            Self::NzbSlot => "nzb_slot",
            Self::DiskSpace => "disk_space",
            Self::DiskTooSmall => "disk_too_small",
            Self::BytePressure => "byte_pressure",
            Self::NoServer => "no_server",
            Self::Checkpoint => "checkpoint",
            Self::ConnectionsPosting => "connections_posting",
            Self::ConnectionCapacity => "provider connection capacity unavailable",
            Self::ServerQuota => "NNTP server quota blocked",
            Self::NoEligibleServer => "no eligible NNTP server",
            Self::RouteFull => "NNTP server's network route is full",
            Self::LaneReplaced => "NNTP lane replaced",
            Self::Connecting => "NNTP connection unavailable",
            Self::Transport => "NNTP BODY transport unavailable",
            Self::LoginBlocked => "NNTP authentication blocked",
            Self::DiskFull => "disk_full",
            Self::GoalMet => "goal_met",
            Self::Held(origin) => origin.reason(),
            Self::FetchTrackers => "fetch_trackers",
            Self::FetchDiscovery => "fetch_discovery",
            Self::FetchWaiting => "fetch_waiting",
            Self::ListersUnknown => "listers_unknown",
            Self::CopyFailed => "copy_failed",
            Self::LinkedFiles => "linked_files",
            Self::ListedFiles => "listed_files",
        }
    }
}

// A server refusing the login.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusingServer {
    pub host: String,
    pub port: u16,
}

// `host:port`, and `[host]:port` for an IPv6 address, whose own colons would
// run into the port.
impl fmt::Display for RefusingServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.host.contains(':') && !self.host.starts_with('[') {
            write!(f, "[{}]:{}", self.host, self.port)
        } else {
            write!(f, "{}:{}", self.host, self.port)
        }
    }
}

// What a queue row says its job waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitReason {
    Code(WaitCode),
    // Fill servers refusing the login, until the refusal is the verdict, in
    // pool order. Reads `login_refused:` and the servers, joined by ", ".
    LoginRefused(Vec<RefusingServer>),
    // What a torrent says of itself in words: an engine's error, its route's
    // diagnostic, a linked file's fault. Shown, never read.
    TorrentDetail(String),
}

impl WaitReason {
    // The fixed cause, when it is one.
    pub const fn code(&self) -> Option<WaitCode> {
        match self {
            Self::Code(code) => Some(*code),
            Self::LoginRefused(_) | Self::TorrentDetail(_) => None,
        }
    }
}

impl From<WaitCode> for WaitReason {
    fn from(code: WaitCode) -> Self {
        Self::Code(code)
    }
}

impl fmt::Display for WaitReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Code(code) => f.write_str(code.as_str()),
            Self::LoginRefused(servers) => {
                f.write_str("login_refused")?;
                for (n, server) in servers.iter().enumerate() {
                    write!(f, "{}{server}", if n == 0 { ":" } else { ", " })?;
                }
                Ok(())
            }
            Self::TorrentDetail(words) => f.write_str(words),
        }
    }
}

impl serde::Serialize for WaitReason {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The words the queue has answered since each was released.
    #[test]
    fn each_wait_reads_as_its_released_word() {
        for (code, word) in [
            (WaitCode::Restoring, "Restoring saved job"),
            (WaitCode::Propagation, "propagation_delay"),
            (WaitCode::NzbSlot, "nzb_slot"),
            (WaitCode::DiskSpace, "disk_space"),
            (WaitCode::DiskTooSmall, "disk_too_small"),
            (WaitCode::BytePressure, "byte_pressure"),
            (WaitCode::NoServer, "no_server"),
            (WaitCode::Checkpoint, "checkpoint"),
            (WaitCode::ConnectionsPosting, "connections_posting"),
            (
                WaitCode::ConnectionCapacity,
                "provider connection capacity unavailable",
            ),
            (WaitCode::ServerQuota, "NNTP server quota blocked"),
            (WaitCode::NoEligibleServer, "no eligible NNTP server"),
            (WaitCode::RouteFull, "NNTP server's network route is full"),
            (WaitCode::LaneReplaced, "NNTP lane replaced"),
            (WaitCode::Connecting, "NNTP connection unavailable"),
            (WaitCode::Transport, "NNTP BODY transport unavailable"),
            (WaitCode::LoginBlocked, "NNTP authentication blocked"),
            (WaitCode::DiskFull, "disk_full"),
            (WaitCode::GoalMet, "goal_met"),
            (WaitCode::FetchTrackers, "fetch_trackers"),
            (WaitCode::FetchDiscovery, "fetch_discovery"),
            (WaitCode::FetchWaiting, "fetch_waiting"),
            (WaitCode::ListersUnknown, "listers_unknown"),
            (WaitCode::CopyFailed, "copy_failed"),
            (WaitCode::LinkedFiles, "linked_files"),
            (WaitCode::ListedFiles, "listed_files"),
            (WaitCode::Held(HoldOrigin::Manual), "paused"),
            (WaitCode::Held(HoldOrigin::Scheduled), "scheduled"),
            (WaitCode::Held(HoldOrigin::SpeedTest), "speed test"),
            (WaitCode::Held(HoldOrigin::Wifi), "wifi"),
        ] {
            assert_eq!(WaitReason::from(code).to_string(), word);
            assert_eq!(WaitReason::from(code).code(), Some(code));
        }
        let server = |host: &str| RefusingServer {
            host: host.to_owned(),
            port: 563,
        };
        let refused = WaitReason::LoginRefused(vec![server("2001:db8::1"), server("a.example")]);
        assert_eq!(
            serde_json::to_value(&refused).unwrap(),
            "login_refused:[2001:db8::1]:563, a.example:563"
        );
        assert_eq!(refused.code(), None);
    }
}
