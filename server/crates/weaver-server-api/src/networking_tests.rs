// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A public address lookup runs only on a server's or a torrent scope's
// route: RSS feeds, Default outbound and unknown keys are refused.
#[test]
fn a_public_address_lookup_runs_only_for_servers_and_torrent_scopes() {
    use super::lookup_consumer;
    use weaver_server_core::proxies::{Consumer, TorrentScope};
    assert_eq!(lookup_consumer("server:4").ok(), Some(Consumer::Server(4)));
    assert_eq!(
        lookup_consumer("torrent:default").ok(),
        Some(Consumer::Torrent(TorrentScope::Default))
    );
    assert_eq!(
        lookup_consumer("torrent:category:2").ok(),
        Some(Consumer::Torrent(TorrentScope::Category(2)))
    );
    for refused in [
        "rss:3",
        "outbound",
        "share:3",
        "share-discovery",
        "server:x",
        "",
    ] {
        assert!(
            lookup_consumer(refused).is_err(),
            "{refused} was let through"
        );
    }
}
