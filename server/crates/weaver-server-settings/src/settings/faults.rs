// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What is wrong with settings that may not be kept. Each words itself as the
// sentence, or the end of one, that the operator reads.

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::cross_seeding::CrossSeedingRefusal;
use weaver_server_db::persistence::search_sources::SearchSourcesLeftOut;
use weaver_server_net::servers::model::DownloadLimitsFault;
use weaver_torrent::SslIdentityFault;

use super::model::{ArchivePasswords, TorrentConfig, TrackerRule};
use crate::watch_folder::WatchFolderFault;

// Text as the operator or a tracker typed it where a host or a word belongs.
// It may be a whole announce URL, so only its scheme, host and port are kept:
// an ellipsis stands for what followed them. Text that has no path, query or
// user info is kept as typed.
//
// All before the last `@` may be user info, whatever it holds, and is never
// told. An `@` behind a `/` leaves only what reads as a host with a domain; one
// behind a `?` or a `#` leaves nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Typed(String);

impl Typed {
    pub fn of(typed: &str) -> Self {
        let (scheme, rest) = match typed.find("://") {
            Some(at)
                if typed[..at]
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "+-.".contains(c)) =>
            {
                typed.split_at(at + 3)
            }
            Some(_) | None => ("", typed),
        };
        let end = |text: &str| text.find(['/', '?', '#', '\\']).unwrap_or(text.len());
        let (before, host) = match rest.rsplit_once('@') {
            Some((before, host)) => (before, host),
            None => ("", rest),
        };
        let (host, after) = host.split_at(end(host));
        if end(before) < before.len() && (before.contains(['?', '#']) || !has_domain(host)) {
            return Self(format!("{scheme}…"));
        }
        let after = if after.len() > 1 { "/…" } else { after };
        Self(format!("{scheme}{host}{after}"))
    }
}

fn has_domain(host: &str) -> bool {
    host.contains('.')
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-.:".contains(c))
}

impl std::fmt::Display for Typed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

// What is wrong with a tracker's archive passwords, as the end of a sentence
// that names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ArchivePasswordsFault {
    #[error("holds more than {} passwords.", ArchivePasswords::MAX)]
    TooMany,
    #[error("is larger than {} KiB.", ArchivePasswords::MAX_BYTES / 1024)]
    TooLarge,
}

// Why a text is no host pattern of a tracker rule.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PatternFault {
    #[error("{0} is not a host, nor *. and a domain")]
    NoHost(Typed),
    #[error("{0} is an IPv6 address; name the tracker's host")]
    Ipv6(Typed),
    #[error("{0} puts *. before an address; name the address")]
    WildcardAddress(Typed),
    // Sites of many owners share `suffix`.
    #[error("{typed} covers every site under {suffix}; name the tracker's own domain")]
    SharedSuffix { typed: Typed, suffix: String },
}

// Why a tracker rule may not have a name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RuleNameFault {
    #[error("a tracker rule needs a name")]
    Blank,
    #[error(
        "a tracker rule's name is {} characters at most",
        TrackerRule::MAX_NAME
    )]
    TooLong,
    #[error("a tracker rule's name holds a control character")]
    ControlCharacter,
}

// What is wrong with a tracker rule.
#[derive(Debug, thiserror::Error)]
pub enum TrackerRuleFault {
    #[error("{0}")]
    Name(#[from] RuleNameFault),
    #[error("{0}")]
    Pattern(#[from] PatternFault),
    #[error("a tracker rule needs a host")]
    NoHost,
    #[error("a tracker rule names {} hosts at most", TrackerRule::MAX_PATTERNS)]
    TooManyHosts,
    #[error("the SSL certificate is refused: {0}")]
    Certificate(#[from] SslIdentityFault),
}

// A tracker rule's transports leave none on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("transports: TCP and uTP cannot both be off, with the global transports")]
pub struct RuleTransportsOff;

// One thing wrong with the torrent settings.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TorrentSettingsFault {
    #[error("torrent.transports: TCP and uTP cannot both be off")]
    TransportsOff,
    #[error("torrent.stun_server must be empty or up to 4 host:port entries separated by commas")]
    StunServer,
    #[error("torrent.tcp_send_buffer_bytes must be at most {}", i32::MAX)]
    SendBuffer,
    #[error("torrent.dht_bootstrap_nodes: {0} is not host:port")]
    BootstrapNode(String),
    #[error("torrent.incomplete_dir must be an absolute path")]
    IncompleteDir,
    #[error("torrent.banned_ips: {0} is not an address, a range or a subnet")]
    BannedEntry(String),
    #[error(
        "torrent.cross_seed_partial_max_missing_percent must be at most {}",
        TorrentConfig::MOST_PARTIAL_MISSING_PERCENT
    )]
    PartialMissingPercent,
    #[error(
        "torrent.cross_seed_partial_max_missing_bytes must be at most {}",
        TorrentConfig::MOST_PARTIAL_MISSING_BYTES
    )]
    PartialMissingBytes,
    // Searching for cross-seeds, or listing Usenet jobs for them, turned on.
    #[error("{0}")]
    CrossSeeding(#[from] CrossSeedingRefusal),
    #[error(transparent)]
    SearchSources(#[from] SearchSourcesLeftOut),
}

// One thing wrong with the configuration. A server is named by its place and
// host.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigFault {
    #[error("server[{index}] ({host}) port must be > 0")]
    ServerPort { index: usize, host: String },
    #[error("server[{index}] ({host}) connections must be > 0")]
    ServerConnections { index: usize, host: String },
    #[error("server[{index}] ({host}) {fault}")]
    ServerLimits {
        index: usize,
        host: String,
        fault: DownloadLimitsFault,
    },
    #[error("data_dir must not be empty")]
    NoDataDir,
    #[error("{0}")]
    WatchFolder(#[from] WatchFolderFault),
    #[error("{0}")]
    Torrent(#[from] TorrentSettingsFault),
}

// Why the operator's holds were not read.
#[derive(Debug, thiserror::Error)]
pub enum HoldsUnread {
    // The task that reads them ended before it answered.
    #[error("{0}")]
    Task(#[from] tokio::task::JoinError),
    #[error("{0}")]
    Store(#[from] StateError),
}

#[cfg(test)]
mod tests {
    use super::*;

    // What the configuration, the settings mutations and the qBittorrent
    // facade say of settings they refuse.
    #[test]
    fn each_settings_fault_reads_as_its_cause_says() {
        let host = || "news.example".to_owned();
        let typed = || Typed::of("*.co.uk");
        for (fault, words) in [
            (
                ConfigFault::ServerPort {
                    index: 1,
                    host: host(),
                },
                "server[1] (news.example) port must be > 0",
            ),
            (
                ConfigFault::ServerConnections {
                    index: 0,
                    host: host(),
                },
                "server[0] (news.example) connections must be > 0",
            ),
            (ConfigFault::NoDataDir, "data_dir must not be empty"),
            (
                WatchFolderFault::NoInterval.into(),
                "watch_folder.poll_interval_secs must be greater than 0",
            ),
            (
                WatchFolderFault::NoPath.into(),
                "watch_folder.path must be set when watch folder mode is not off",
            ),
            (
                TorrentSettingsFault::TransportsOff.into(),
                "torrent.transports: TCP and uTP cannot both be off",
            ),
            (
                TorrentSettingsFault::StunServer.into(),
                "torrent.stun_server must be empty or up to 4 host:port entries separated by commas",
            ),
            (
                TorrentSettingsFault::SendBuffer.into(),
                "torrent.tcp_send_buffer_bytes must be at most 2147483647",
            ),
            (
                TorrentSettingsFault::BootstrapNode("a.example".into()).into(),
                "torrent.dht_bootstrap_nodes: a.example is not host:port",
            ),
            (
                TorrentSettingsFault::IncompleteDir.into(),
                "torrent.incomplete_dir must be an absolute path",
            ),
            (
                TorrentSettingsFault::BannedEntry("x".into()).into(),
                "torrent.banned_ips: x is not an address, a range or a subnet",
            ),
            (
                TorrentSettingsFault::PartialMissingPercent.into(),
                "torrent.cross_seed_partial_max_missing_percent must be at most 10",
            ),
            (
                TorrentSettingsFault::PartialMissingBytes.into(),
                "torrent.cross_seed_partial_max_missing_bytes must be at most 1073741824",
            ),
            (
                TorrentSettingsFault::CrossSeeding(CrossSeedingRefusal::LeftOut).into(),
                "this build has no cross-seeding",
            ),
            (
                TorrentSettingsFault::CrossSeeding(CrossSeedingRefusal::Off).into(),
                "cross-seeding is off",
            ),
            (
                TorrentSettingsFault::SearchSources(SearchSourcesLeftOut).into(),
                "this build has no search sources",
            ),
        ] {
            assert_eq!(fault.to_string(), words);
        }
        for (fault, words) in [
            (RuleNameFault::Blank.into(), "a tracker rule needs a name"),
            (
                RuleNameFault::TooLong.into(),
                "a tracker rule's name is 64 characters at most",
            ),
            (
                RuleNameFault::ControlCharacter.into(),
                "a tracker rule's name holds a control character",
            ),
            (
                PatternFault::NoHost(typed()).into(),
                "*.co.uk is not a host, nor *. and a domain",
            ),
            (
                PatternFault::Ipv6(Typed::of("[::1]")).into(),
                "[::1] is an IPv6 address; name the tracker's host",
            ),
            (
                PatternFault::WildcardAddress(Typed::of("*.10.0.0.7")).into(),
                "*.10.0.0.7 puts *. before an address; name the address",
            ),
            (
                PatternFault::SharedSuffix {
                    typed: typed(),
                    suffix: "co.uk".into(),
                }
                .into(),
                "*.co.uk covers every site under co.uk; name the tracker's own domain",
            ),
            (TrackerRuleFault::NoHost, "a tracker rule needs a host"),
            (
                TrackerRuleFault::TooManyHosts,
                "a tracker rule names 64 hosts at most",
            ),
            (
                SslIdentityFault::NoCertificate.into(),
                "the SSL certificate is refused: no certificate is given",
            ),
        ] {
            let fault: TrackerRuleFault = fault;
            assert_eq!(fault.to_string(), words);
        }
        assert_eq!(
            RuleTransportsOff.to_string(),
            "transports: TCP and uTP cannot both be off, with the global transports"
        );
        assert_eq!(
            ArchivePasswordsFault::TooMany.to_string(),
            "holds more than 10 passwords."
        );
        assert_eq!(
            ArchivePasswordsFault::TooLarge.to_string(),
            "is larger than 64 KiB."
        );
    }

    // An announce URL typed where a host belongs is told back without its
    // passkey, in the sentence and in the error's Debug.
    #[test]
    fn a_refused_pattern_never_holds_a_passkey() {
        for (typed, told) in [
            (
                "https://Private.Example.ORG:8443/0123456789abcdef/announce?passkey=secret",
                "https://Private.Example.ORG:8443/…",
            ),
            ("tracker.example/secret/announce", "tracker.example/…"),
            ("tracker.example?passkey=secret", "tracker.example/…"),
            (
                "https://user:secret@tracker.example/",
                "https://tracker.example/",
            ),
            // User info that holds what would end a host.
            (
                "https://secret/er:sec@ret/x@tracker.example:8443/announce",
                "https://tracker.example:8443/…",
            ),
            ("secret:p\\w@tracker.example/announce", "tracker.example/…"),
            ("https://secret/er:pw@nas/announce", "https://…"),
            ("https://secret?er:pw@tracker.example/announce", "https://…"),
            ("https://secret#er:pw@tracker.example/announce", "https://…"),
            ("a..b", "a..b"),
        ] {
            let fault = TrackerRule::pattern(typed).unwrap_err();
            assert!(
                fault.to_string().starts_with(&format!("{told} is ")),
                "{typed}: {fault}"
            );
            assert!(!format!("{fault} {fault:?}").contains("secret"), "{typed}");
        }
    }
}
