// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::SimpleObject;
use weaver_server_api_types::torrents::search_sources::{
    CrossSeedSearchRouteGql, CrossSeedSearchTimingsGql,
};
use weaver_server_core::settings::model::{I2pBrowsing, RssFeeds, SearchSources};

use weaver_server_api_types::settings::types::{
    DuplicatePolicySettings, PeerTransportGql, PostingSettings, SeedingPolicySettings,
    TorrentContentLayoutGql, TorrentCrossSeedMatchGql, TorrentEncryptionGql, WatchFolderSettings,
};

#[derive(Debug, Clone, SimpleObject)]
pub struct GeneralSettings {
    pub data_dir: String,
    pub intermediate_dir: String,
    pub complete_dir: String,
    pub cleanup_after_extract: bool,
    pub delete_failed_job_files: bool,
    /// Days a history entry is kept after its job finished; 0 keeps history
    /// forever.
    pub history_retention_days: u32,
    pub max_retries: u32,
    pub propagation_delay_secs: u32,
    pub max_concurrent_nzbs: u32,
    pub enable_srrdb_lookup: bool,
    pub watch_folder: WatchFolderSettings,
    pub duplicate_policy: DuplicatePolicySettings,
    // The global seeding policy, absent when none is set.
    pub seeding: Option<SeedingPolicySettings>,
    /// The upload cap each torrent takes, in bytes per second, when neither
    /// its rule nor its category sets one; absent is none. It does not limit
    /// usenet posting: the bandwidth upload rate (`setBandwidth`
    /// `uploadBps`) limits posting and seeding together.
    pub upload_cap: Option<u64>,
    pub torrent: TorrentSettings,
    pub posting: PostingSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, SimpleObject)]
#[graphql(complex)]
pub struct TorrentSettings {
    pub enabled: bool,
    /// The first route's listen port: the one `WEAVER_TORRENT_PORT` pins
    /// while it is set, else the saved one.
    pub base_port: u16,
    /// Whether `WEAVER_TORRENT_PORT` pins `basePort` for this run. While it
    /// does, a save naming another port is refused (`ENV_PINNED`).
    pub base_port_pinned: bool,
    pub announce_port: Option<u16>,
    pub upnp: bool,
    pub encryption: TorrentEncryptionGql,
    /// Torrents downloading at once; 0 for no limit.
    pub max_active_downloads: u32,
    pub max_peers_total: u32,
    pub session_dir: Option<String>,
    pub unpack: bool,
    /// Null for no limit.
    pub connections_limit: Option<std::num::NonZeroU32>,
    /// Null for no limit.
    pub unchoke_slots_limit: Option<std::num::NonZeroU32>,
    pub connection_speed: std::num::NonZeroU32,
    /// The send buffer each peer's TCP socket asks its host for, in bytes;
    /// 0 leaves the socket as the host makes it.
    pub tcp_send_buffer_bytes: u32,
    pub allow_multiple_connections_per_ip: bool,
    /// Whether peers are reached and taken over TCP: listened on and
    /// dialed.
    pub peer_tcp: bool,
    /// Whether peers are reached and taken over uTP.
    pub peer_utp: bool,
    /// The transport a dial tries first while its torrent downloads, as
    /// set; while one transport is off, the one left on is used.
    pub prefer_downloading: PeerTransportGql,
    /// The transport a dial tries first once its torrent holds every piece
    /// it wants, as set; while one transport is off, the one left on is
    /// used.
    pub prefer_seeding: PeerTransportGql,
    pub dht_bootstrap_nodes: String,
    /// Enable WebSocket trackers and WebRTC peers unless a rule opts out.
    pub webrtc: bool,
    /// One host:port, or empty to skip STUN.
    pub stun_server: String,
    /// Whether the sessions run a DHT node. Off, no torrent uses the DHT,
    /// whatever its tracker rule says.
    pub dht: bool,
    /// Whether the sessions run local service discovery. Off, no torrent
    /// uses it, whatever its tracker rule says.
    pub lsd: bool,
    /// Whether the sessions run peer exchange. Off, no torrent uses it,
    /// whatever its tracker rule says.
    pub pex: bool,
    pub blocklist_enabled: bool,
    // As it is stored, a secret it links by its id.
    #[graphql(skip)]
    pub blocklist: Option<String>,
    pub stop_tracker_timeout_secs: u32,
    /// Each one address or `first - last`.
    pub banned_ips: Vec<String>,
    pub block_privileged_ports: bool,
    pub filter_trackers: bool,
    /// Whether SSL torrents' peers are taken, on a port of their own.
    pub ssl_enabled: bool,
    /// The first route's SSL port; each further route takes the next.
    /// Absent, one is chosen at random and kept.
    pub ssl_port: Option<u16>,
    /// How an added torrent's files are laid out when neither the add nor
    /// its category says. Null puts each torrent in a folder Weaver makes
    /// for it.
    pub content_layout: Option<TorrentContentLayoutGql>,
    /// The folder an added torrent downloads in when neither the add nor
    /// its category names one, each in a folder of its own, moved where it
    /// goes once complete. Null downloads where it goes.
    pub incomplete_dir: Option<String>,
    /// Whether a torrent left slow takes no download slot: it runs on, and
    /// the next queued one starts.
    pub dont_count_slow_torrents: bool,
    /// The download rate, in KiB/s, a running torrent stays under to be
    /// slow.
    pub slow_download_rate_kib: u32,
    /// How long, in seconds, it stays under that rate before it is slow.
    pub slow_inactive_secs: u32,
    /// Whether cross-seeds are made and searched for at all. Off, those there
    /// are run on, `crossSeedSearch` and `crossSeedUsenetJobs` are off, and a
    /// save that turns either on is refused (`CROSS_SEEDING_OFF`). Turned on
    /// again, both are as they were.
    pub cross_seed_enabled: bool,
    /// How the files of a torrent made from one held here are matched to
    /// that one's, when what asks for it does not say.
    pub cross_seed_match: TorrentCrossSeedMatchGql,
    /// Whether the search sources are searched for cross-seeds of what is
    /// held here.
    pub cross_seed_search: bool,
    /// Whether every piece of a torrent made from one held here is checked
    /// before it seeds. Off, one that lacks nothing seeds at once, on the
    /// proof it was added by.
    pub cross_seed_full_check: bool,
    /// Whether a torrent may be made from the files of a finished Usenet job
    /// too. A job's files are listed as it finishes, and only while this is
    /// on; every piece of such a torrent is checked before it seeds.
    pub cross_seed_usenet_jobs: bool,
    /// The most of a torrent's content, in percent, that may be missing from
    /// a partial match.
    pub cross_seed_partial_max_missing_percent: u8,
    /// The most bytes a torrent matched so downloads by itself: one that
    /// lacks more waits to be resumed.
    pub cross_seed_partial_max_missing_bytes: u32,
    /// Whether cross-seeds are only told of: each is matched and proven, and
    /// nothing is placed on the disk or added.
    pub cross_seed_dry_run: bool,
    /// Whether this build has cross-seeding. One without it makes no
    /// cross-seed and searches for none: `crossSeedEnabled`,
    /// `crossSeedSearch` and `crossSeedUsenetJobs` are off, and a save that
    /// turns any of them on is refused (`NOT_IN_BUILD`).
    pub cross_seed_in_build: bool,
    /// Whether this build has search sources. One without them changes and
    /// asks none: `crossSeedSearch` is off, and a save that turns it on is
    /// refused (`NOT_IN_BUILD`). The rest of cross-seeding is as
    /// `crossSeedInBuild` says.
    pub search_in_build: bool,
}

#[graphql_turbo::ComplexObject]
impl TorrentSettings {
    /// Whether this build has RSS feeds. One without them polls none and
    /// refuses every change to a feed or its rules (`NOT_IN_BUILD`); those
    /// stored are still listed.
    async fn rss_in_build(&self, ctx: &graphql_turbo::Context<'_>) -> graphql_turbo::Result<bool> {
        Ok(
            match ctx.data::<weaver_server_core::Database>()?.rss_feeds() {
                RssFeeds::Built => true,
                RssFeeds::LeftOut => false,
            },
        )
    }

    /// Whether this build can browse I2P sites. One without it runs no
    /// browser proxy, fetches no address book and refuses every change to
    /// either (`NOT_IN_BUILD`).
    #[graphql(name = "i2pBrowsingInBuild")]
    async fn i2p_browsing_in_build(
        &self,
        ctx: &graphql_turbo::Context<'_>,
    ) -> graphql_turbo::Result<bool> {
        Ok(
            match ctx.data::<weaver_server_core::Database>()?.i2p_browsing() {
                I2pBrowsing::Built => true,
                I2pBrowsing::LeftOut => false,
            },
        )
    }

    /// An http, https or file URL, or a path. A named secret that an http or
    /// https URL links is shown as `{secret:NAME}`, never as its value.
    async fn blocklist(
        &self,
        ctx: &graphql_turbo::Context<'_>,
    ) -> graphql_turbo::Result<Option<String>> {
        let Some(blocklist) = &self.blocklist else {
            return Ok(None);
        };
        weaver_server_api_core::secret_text::shown_blocklist(ctx, blocklist)
            .await
            .map(Some)
    }

    /// Whether the search sources can be asked on the cross-seed search
    /// route.
    async fn cross_seed_search_route(
        &self,
        ctx: &graphql_turbo::Context<'_>,
    ) -> graphql_turbo::Result<CrossSeedSearchRouteGql> {
        CrossSeedSearchRouteGql::read(ctx).await
    }

    /// How often each search source is searched, and for what.
    async fn cross_seed_search_timings(&self) -> CrossSeedSearchTimingsGql {
        weaver_server_core::rss::SEARCH_TIMINGS.into()
    }
}

impl From<&weaver_server_core::settings::TorrentConfig> for TorrentSettings {
    fn from(value: &weaver_server_core::settings::TorrentConfig) -> Self {
        Self {
            enabled: value.enabled,
            base_port: value.base_port,
            base_port_pinned: value.base_port_pinned,
            announce_port: value.announce_port,
            upnp: value.upnp,
            encryption: value.encryption.into(),
            max_active_downloads: value
                .max_active_downloads
                .count()
                .map_or(0, std::num::NonZeroU32::get),
            max_peers_total: value.max_peers_total,
            session_dir: value
                .session_dir
                .as_ref()
                .map(|dir| dir.display().to_string()),
            unpack: value.unpack,
            connections_limit: value.connections_limit.count(),
            unchoke_slots_limit: value.unchoke_slots_limit.count(),
            connection_speed: value.connection_speed,
            tcp_send_buffer_bytes: value.tcp_send_buffer_bytes,
            allow_multiple_connections_per_ip: value.allow_multiple_connections_per_ip,
            peer_tcp: value.transports.tcp,
            peer_utp: value.transports.utp,
            prefer_downloading: value.transports.prefer_downloading.into(),
            prefer_seeding: value.transports.prefer_seeding.into(),
            dht_bootstrap_nodes: value.dht_bootstrap_nodes.clone(),
            dht: value.dht,
            webrtc: value.webrtc,
            stun_server: value.stun_server.clone(),
            lsd: value.lsd,
            pex: value.pex,
            blocklist_enabled: value.blocklist_enabled,
            blocklist: value.blocklist.clone(),
            stop_tracker_timeout_secs: value.stop_tracker_timeout_secs,
            banned_ips: value.banned_ips.clone(),
            block_privileged_ports: value.block_privileged_ports,
            filter_trackers: value.filter_trackers,
            ssl_enabled: value.ssl_enabled,
            ssl_port: value.ssl_port,
            content_layout: value.content_layout.map(Into::into),
            incomplete_dir: value
                .incomplete_dir
                .as_ref()
                .map(|dir| dir.display().to_string()),
            dont_count_slow_torrents: value.dont_count_slow_torrents,
            slow_download_rate_kib: value.slow_download_rate_kib,
            slow_inactive_secs: value.slow_inactive_secs,
            cross_seed_enabled: value.cross_seed_enabled,
            cross_seed_match: value.cross_seed_match.into(),
            cross_seed_search: value.cross_seed_search,
            cross_seed_full_check: value.cross_seed_full_check,
            cross_seed_usenet_jobs: value.cross_seed_usenet_jobs,
            cross_seed_partial_max_missing_percent: value.cross_seed_partial_max_missing_percent,
            cross_seed_partial_max_missing_bytes: value.cross_seed_partial_max_missing_bytes,
            cross_seed_dry_run: value.cross_seed_dry_run,
            cross_seed_in_build: value.cross_seeding.in_build(),
            search_in_build: match value.search_sources {
                SearchSources::Built => true,
                SearchSources::LeftOut => false,
            },
        }
    }
}

impl From<&weaver_server_core::settings::Config> for GeneralSettings {
    fn from(cfg: &weaver_server_core::settings::Config) -> Self {
        Self {
            data_dir: cfg.data_dir.clone(),
            intermediate_dir: cfg.intermediate_dir(),
            complete_dir: cfg.complete_dir(),
            cleanup_after_extract: cfg.cleanup_after_extract(),
            delete_failed_job_files: cfg.delete_failed_job_files(),
            history_retention_days: cfg.history_retention_days(),
            propagation_delay_secs: cfg.propagation_delay_secs(),
            max_concurrent_nzbs: cfg.max_concurrent_nzbs(),
            max_retries: cfg.retry.as_ref().and_then(|r| r.max_retries).unwrap_or(3),
            enable_srrdb_lookup: cfg.enable_srrdb_lookup(),
            watch_folder: (&cfg.watch_folder).into(),
            duplicate_policy: cfg.duplicate_policy.into(),
            seeding: cfg.seeding.map(Into::into),
            upload_cap: cfg.upload_cap,
            torrent: (&cfg.torrent).into(),
            posting: PostingSettings {
                enabled: cfg.posting.enabled,
            },
        }
    }
}
