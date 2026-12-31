// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use super::options::AddTorrentOptions;
use std::{
    collections::HashSet,
    net::{IpAddr, SocketAddr},
    sync::Arc,
};

use crate::core::{hash_id::InfoHashes, torrent_metainfo::TorrentMetaV1Owned};
use crate::ssl::{SslHttpClients, SslTorrent};
use crate::tracker::{
    AnnounceContribution, AnnounceContributions, AnnounceTiers, Reachable, TierRule, Tracker,
    TrackerAnnounce, TrackerComms, TrackerNet, TrackerProtocols, TrackerSetup, TrackerStatus,
    TrackerTask, Unreachable,
};
use crate::{
    peer_handle::Network,
    torrent_state::{ManagedTorrentHandle, RunEnded, TorrentTotals},
    type_aliases::PeerSource,
};
use futures::{FutureExt, future::BoxFuture};
use tokio::sync::watch;
use tokio_util::task::TaskTracker;
use tracing::{trace, warn};

use super::peer_finder::{self, PeerAsk, TrackerAsk};
use super::ports::AnnouncePort;
use super::{PeerRxTorrentInfo, Session};

fn parse_tracker_url(tracker: &[u8]) -> Option<Tracker> {
    match std::str::from_utf8(tracker) {
        Ok(url) => Tracker::parse(url, crate::core::net::NamedBy::Torrent).ok(),
        Err(_) => {
            warn!("cannot parse tracker url as utf-8, ignoring");
            None
        }
    }
}

/// A torrent's own tracker tiers (BEP 12), which came with it:
/// `announce-list` when it names any tracker, otherwise `announce` as the
/// only tier.
pub(super) fn metainfo_tracker_tiers(meta: &TorrentMetaV1Owned) -> Vec<Vec<Tracker>> {
    if meta.announce_list.iter().flatten().next().is_some() {
        meta.announce_list
            .iter()
            .map(|tier| {
                tier.iter()
                    .filter_map(|t| parse_tracker_url(t.as_ref()))
                    .collect()
            })
            .collect()
    } else {
        meta.announce
            .iter()
            .filter_map(|t| parse_tracker_url(t.as_ref()))
            .map(|t| vec![t])
            .collect()
    }
}

/// The tiers the caller gave in place of the torrent's own.
pub(super) fn own_tracker_tiers(opts: &AddTorrentOptions) -> Option<Vec<Vec<Tracker>>> {
    opts.tracker_tiers.clone()
}

/// The networks a torrent is on: the kinds of peer it may hold, and where
/// it may look for them. One row per kind of torrent; every rule of where a
/// torrent finds peers is read from its row, and the peer list takes no
/// peer of a kind its row does not hold, whoever named it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Networks {
    /// The networks it may hold peers on.
    held: NetworkSet,
    /// Which of its trackers it announces to.
    trackers: Hosts,
    /// Which trackers of a tier it announces to.
    tier_rule: TierRule,
    /// Which of its web seeds it asks for data.
    web_seeds: Hosts,
    /// It announces to the trackers the operator named for every torrent,
    /// beside its own.
    session_trackers: bool,
    /// It may look on the DHT, the local network, and in peer exchange.
    dht: bool,
    lsd: bool,
    pex: bool,
    /// It may exchange peers with its I2P peers (libtorrent v2.1.2
    /// src/i2p_pex.cpp:427-434 adds the extension to a torrent on I2P that
    /// is not private).
    i2p_pex: bool,
    /// It may look on the I2P DHT, and speak its extension, while on I2P.
    /// i2psnark and i2pd look on it for every torrent that is not private
    /// (TrackerClient.java:438, 722; i2pd adds no check of its own).
    i2p_dht: bool,
}

/// A set of the networks a peer is reached over, one bit for each.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NetworkSet(u8);

impl NetworkSet {
    const fn bit(network: Network) -> u8 {
        match network {
            Network::Ip => 1,
            Network::I2p => 1 << 1,
            Network::Rtc => 1 << 2,
        }
    }

    /// The set of `network` alone.
    pub(crate) const fn of(network: Network) -> Self {
        Self(Self::bit(network))
    }

    /// Whether `network` is in the set.
    pub(crate) const fn holds(self, network: Network) -> bool {
        self.0 & Self::bit(network) != 0
    }

    /// The set with `network` in it when `held`, else without it.
    pub(crate) const fn with(self, network: Network, held: bool) -> Self {
        match held {
            true => Self(self.0 | Self::bit(network)),
            false => Self(self.0 & !Self::bit(network)),
        }
    }
}

/// The hosts a torrent reaches by URL, its trackers' and its web seeds'.
///
/// Trackers: a torrent with a tracker on I2P is on I2P itself (see
/// [`AddTorrentOptions::networks`]), so [`Self::Ip`] leaves out only the
/// session's own trackers on I2P, and a torrent not on I2P never tells its
/// destination to one. libtorrent 2.0 `torrent::announce_with_tracker`
/// skips every tracker of an I2P torrent not on I2P (src/torrent.cpp:3246,
/// through `i2p_compatible_tracker`, 2984-2988).
///
/// Web seeds: a torrent on I2P asks only those on I2P, and one not on I2P
/// none on I2P, so an I2P torrent's download never leaves I2P. libtorrent
/// 2.0.15 connects an I2P torrent to a web seed on any host
/// (`torrent::connect_to_url_seed`, src/torrent.cpp:6427-6595, has no I2P
/// check); I2PSnark uses web seeds on `.i2p` hosts alone (`WebPeer`'s
/// constructor takes an http URL with a `.i2p` host, WebPeer.java:66-69;
/// `TrackerClient.getWebPeers`, TrackerClient.java:774-806, skips every URL
/// `getHostHash`, 1074-1108, finds no `.i2p` host in). Weaver does as
/// I2PSnark.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Hosts {
    /// Those not on I2P.
    #[default]
    Ip,
    /// Those on I2P alone, whose host is a `.i2p` name.
    I2p,
}

impl Hosts {
    /// Whether the host of `url` is reached: a `.i2p` name, or any other
    /// host.
    pub(crate) fn reaches(self, url: &url::Url) -> bool {
        match self {
            Self::Ip => !url.host_str().is_some_and(crate::core::net::is_i2p_name),
            Self::I2p => url.host_str().is_some_and(crate::core::net::is_i2p_name),
        }
    }
}

impl Networks {
    /// A public torrent: peers at IP addresses, from every source.
    pub(crate) const PUBLIC: Self = Self {
        held: NetworkSet::of(Network::Ip),
        trackers: Hosts::Ip,
        tier_rule: TierRule::EveryI2p,
        web_seeds: Hosts::Ip,
        session_trackers: true,
        dht: true,
        lsd: true,
        pex: true,
        i2p_pex: false,
        i2p_dht: true,
    };

    /// A private torrent (BEP 27): peers at IP addresses, from its own
    /// trackers alone. libtorrent's DHT and local discovery return on
    /// `priv()` (`torrent::should_announce_dht`, `torrent::lsd_announce`),
    /// and `create_ut_pex_plugin` adds no plugin to it.
    pub(crate) const PRIVATE: Self = Self {
        tier_rule: TierRule::OnePerTier,
        session_trackers: false,
        dht: false,
        lsd: false,
        pex: false,
        i2p_dht: false,
        ..Self::PUBLIC
    };

    /// A torrent on I2P: peers at I2P destinations alone, from its `.i2p`
    /// trackers alone. libtorrent 2.0 neither announces an I2P torrent on
    /// the DHT nor takes the DHT's peers for it (src/torrent.cpp:744, 2952),
    /// sends it to no local network (2810), and adds no peer exchange to it
    /// (src/ut_pex.cpp:635-636). A private one exchanges no peers on I2P
    /// either (v2.1.2 src/i2p_pex.cpp:427-434), and never looks on the I2P
    /// DHT; [`Self::of`] gives the public one its I2P peer exchange, the
    /// I2P DHT and the rule that announces to every tracker on I2P.
    pub(crate) const I2P: Self = Self {
        held: NetworkSet::of(Network::I2p),
        trackers: Hosts::I2p,
        web_seeds: Hosts::I2p,
        ..Self::PRIVATE
    };

    /// The row of a torrent `private` or not, on I2P or not. A private
    /// torrent on I2P is on I2P, and announces to its own trackers alone.
    pub(crate) const fn of(private: bool, i2p: bool) -> Self {
        match (private, i2p) {
            (false, false) => Self::PUBLIC,
            (true, false) => Self::PRIVATE,
            (false, true) => Self {
                tier_rule: TierRule::EveryI2p,
                session_trackers: true,
                i2p_pex: true,
                i2p_dht: true,
                ..Self::I2P
            },
            (true, true) => Self::I2P,
        }
    }

    /// Data channels require a route endpoint and never cross onto I2P.
    pub(crate) const fn with_rtc(mut self, enabled: bool) -> Self {
        self.held = self
            .held
            .with(Network::Rtc, enabled && !self.held.holds(Network::I2p));
        self
    }

    /// Whether it may hold a peer reached over `network`.
    pub(crate) const fn holds(&self, network: Network) -> bool {
        self.held.holds(network)
    }

    /// Which of its trackers it announces to.
    pub(crate) const fn trackers(&self) -> Hosts {
        self.trackers
    }

    /// Which trackers of a tier it announces to.
    pub(crate) const fn tier_rule(&self) -> TierRule {
        self.tier_rule
    }

    /// Which of its web seeds it asks for data.
    pub(crate) const fn web_seeds(&self) -> Hosts {
        self.web_seeds
    }

    /// Whether it announces to the trackers the operator named for every
    /// torrent.
    pub(crate) const fn session_trackers(&self) -> bool {
        self.session_trackers
    }

    /// Where it looks beside its trackers, its own flags turning off
    /// sources its row allows.
    pub(crate) const fn discovery(&self, disable_dht: bool, disable_lsd: bool) -> Discovery {
        Discovery {
            dht: self.dht && !disable_dht,
            lsd: self.lsd && !disable_lsd,
            i2p_dht: self.i2p_dht && !disable_dht,
        }
    }

    /// Whether it looks on the I2P DHT and speaks its extension now: its
    /// row allows it, it is on I2P, and it was not added without the DHT.
    pub(crate) const fn speaks_i2p_dht(&self, disable_dht: bool) -> bool {
        self.i2p_dht && self.holds(Network::I2p) && !disable_dht
    }

    /// Whether it speaks peer exchange: its row allows it, the session runs
    /// it, and it was not added with `disable_pex`. libtorrent's
    /// `ut_pex_plugin::tick` and `ut_pex_peer_plugin::on_extended` return
    /// while `disable_pex` is set.
    pub(crate) const fn speaks_pex(&self, session_pex: bool, disable_pex: bool) -> bool {
        self.pex && session_pex && !disable_pex
    }

    /// Whether it speaks I2P peer exchange: its row allows it, the session
    /// runs peer exchange, and it was not added with `disable_pex`
    /// (libtorrent v2.1.2 src/i2p_pex.cpp:88, 200, 299, 341 return while
    /// `disable_pex` is set).
    pub(crate) const fn speaks_i2p_pex(&self, session_pex: bool, disable_pex: bool) -> bool {
        self.i2p_pex && session_pex && !disable_pex
    }
}

/// Where a torrent looks for peers beside its trackers, as its row of
/// the networks table and each of libtorrent's per-torrent flags leave it: the
/// DHT unless `torrent_flags::disable_dht` (`torrent::should_announce_dht`),
/// the local network unless `disable_lsd` (`torrent::lsd_announce`). Each
/// flag turns off its own source and nothing else; all of them off leaves
/// a public torrent public.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Discovery {
    pub dht: bool,
    pub lsd: bool,
    /// The I2P DHT, once the torrent is on I2P; `disable_dht` turns it off
    /// too.
    pub i2p_dht: bool,
}

impl Discovery {
    /// Under `opts`, for a torrent on `networks`.
    pub(crate) const fn added(networks: Networks, opts: &AddTorrentOptions) -> Self {
        networks.discovery(opts.disable_dht, opts.disable_lsd)
    }
}

impl AddTorrentOptions {
    /// Whether a torrent added with the trackers `tiers` is on I2P: one with
    /// a tracker whose host is on I2P is
    /// (libtorrent 2.0.15 sets `torrent_flags::i2p_torrent` for such a
    /// tracker of a magnet, src/magnet_uri.cpp:350-352, and of a torrent
    /// file, src/torrent_info.cpp:1660-1661 and 1683-1684, which
    /// src/load_torrent.cpp:54-55 carries into the add). The mark is
    /// sticky: [`ManagedTorrentOptions::i2p`] keeps it whatever its route
    /// and trackers become, and a tracker on I2P added later sets it.
    ///
    /// [`ManagedTorrentOptions::i2p`]: crate::torrent_state::ManagedTorrentOptions::i2p
    pub fn on_i2p(tiers: &[Vec<Tracker>]) -> bool {
        tiers.iter().flatten().any(|t| Hosts::I2p.reaches(&t.url))
    }

    /// The networks a torrent added is on, `private` or not, on I2P or not
    /// ([`Self::on_i2p`]).
    pub(crate) const fn networks(private: bool, i2p: bool) -> Networks {
        Networks::of(private, i2p)
    }
}

/// Where a magnet's metadata fetch asks for peers. Until its metadata says
/// whether it is private, it asks its own trackers alone, and goes on to
/// the DHT and local discovery only once they named no peer that may still
/// serve it. A named peer may not once its connection ended without the
/// metadata, it showed no extension bit or named no ut_metadata, it named
/// no metadata_size and rejected a request, or it showed the extension bit
/// and sent no extended handshake within the BitTorrent handshake's bound;
/// the last two stay connected and may show later that they can serve it
/// (`MetadataFetch::unable` in `peer_info_reader`). A WebSocket tracker is
/// one tracker among the others: an announce it accepted is an answer that
/// named no peer, and one listed but not used is skipped. A tracker on I2P
/// waiting for our destination has not been asked, so it has not failed:
/// the fetch stays on its trackers until it has been.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FetchPhase {
    /// Its own trackers, until one answers or every one fails, and then
    /// until every peer they named was found unable to serve the metadata.
    Trackers,
    /// Its trackers, the DHT and local discovery: no tracker named a peer
    /// that may still serve the metadata.
    Discovery,
    /// No tracker named a peer that may still serve the metadata, and there
    /// is no discovery to go on to.
    Waiting,
}

impl FetchPhase {
    /// The phase of a fetch whose trackers stand at `table`, `unable` being
    /// the peers the fetch found unable to serve the metadata, with
    /// discovery to go on to or not. The trackers are done once one
    /// answered or every one failed, and settled once every peer an answer
    /// named is unable; a fetch with no tracker in use is done at once.
    pub(super) fn of(
        table: &[TrackerAnnounce],
        unable: &HashSet<SocketAddr>,
        discovery: bool,
    ) -> Self {
        // A tracker never announced to is neither waited on nor failed.
        let results = || {
            table
                .iter()
                .filter(|t| t.unannounced.is_none())
                .map(|t| t.last.as_ref().map(|l| &l.result))
        };
        let may_serve = results()
            .filter_map(|r| r?.as_ref().ok())
            .flat_map(|ok| &ok.peers)
            // A peer with no address is never found unable: one named keeps
            // the fetch on its trackers.
            .any(|peer| peer.addr().is_none_or(|addr| !unable.contains(&addr)));
        let done = results().any(|r| matches!(r, Some(Ok(_))))
            || results().all(|r| matches!(r, Some(Err(e)) if e.kind.is_failure()));
        match (done && !may_serve, discovery) {
            (false, _) => Self::Trackers,
            (true, true) => Self::Discovery,
            (true, false) => Self::Waiting,
        }
    }
}

/// Whether a tracker of `table` stands answered: its last announce was
/// accepted, whatever peers it named.
pub(crate) fn a_tracker_answered(table: &[TrackerAnnounce]) -> bool {
    table
        .iter()
        .any(|t| matches!(t.last.as_ref().map(|l| &l.result), Some(Ok(_))))
}

impl std::fmt::Display for FetchPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Trackers => "trackers",
            Self::Discovery => "trackers, DHT, LSD",
            Self::Waiting => "no peers from trackers",
        })
    }
}

/// A magnet's metadata fetch, while it runs.
#[derive(Clone, Debug)]
pub struct MetadataFetch {
    /// The announce table it announces from, unless trackers are off.
    pub trackers: Option<TrackerStatus>,
    /// Where it asks for peers now.
    pub phase: tokio::sync::watch::Receiver<FetchPhase>,
}

/// Follows a fetch's announce table, and the peers it found unable, into
/// `phase`: returns once the fetch goes on to discovery, and never while it
/// does not.
pub(super) async fn follow_fetch(
    mut table: Option<tokio::sync::watch::Receiver<Vec<TrackerAnnounce>>>,
    mut unable: tokio::sync::watch::Receiver<HashSet<SocketAddr>>,
    discovery: bool,
    phase: tokio::sync::watch::Sender<FetchPhase>,
    changed: Option<(super::options::TrackersChanged, crate::core::Id20)>,
) {
    loop {
        let now = {
            let unable = unable.borrow_and_update();
            match &mut table {
                Some(table) => FetchPhase::of(&table.borrow_and_update(), &unable, discovery),
                None => FetchPhase::of(&[], &unable, discovery),
            }
        };
        if phase.send_if_modified(|was| std::mem::replace(was, now) != now)
            && let Some((changed, hash)) = &changed
        {
            changed.ring(*hash);
        }
        if now == FetchPhase::Discovery {
            return;
        }
        let table_moved = async {
            match &mut table {
                Some(table) => table.changed().await.map_err(drop),
                None => Err(()),
            }
        };
        tokio::select! {
            Ok(()) = table_moved => {}
            Ok(()) = unable.changed() => {}
            else => std::future::pending::<()>().await,
        }
    }
}

/// What `t` holds while it runs, read at each I2P DHT lookup; nothing
/// while it does not run.
fn holding(t: &ManagedTorrentHandle) -> crate::i2p::dht::lookups::Holding {
    let t = Arc::downgrade(t);
    Arc::new(move || {
        let live = t.upgrade().and_then(|t| t.live());
        live.map_or_else(Default::default, |live| crate::i2p::dht::lookups::Holds {
            finished: live.is_finished(),
            seed: live.is_seed(),
        })
    })
}

/// The tiers a torrent announces to: its own tiers in order, then each of
/// `extra`, which the operator named, as a tier of its own, unless the
/// torrent is private (or taken to be, as a magnet is until its metadata
/// arrives). A tracker listed more than once keeps its first place, and
/// empty tiers are dropped.
pub(super) fn merge_tracker_tiers(
    own: Vec<Vec<Tracker>>,
    extra: impl IntoIterator<Item = Tracker>,
    private: bool,
) -> Vec<Vec<Tracker>> {
    let extra = (!private).then(|| extra.into_iter().map(|t| vec![t]));
    crate::tracker::tidy_tiers(own.into_iter().chain(extra.into_iter().flatten()))
}

impl Session {
    #[cfg(test)]
    pub(crate) fn make_peer_rx_managed_torrent(
        self: &Arc<Self>,
        t: &ManagedTorrentHandle,
        announce: bool,
    ) -> Option<crate::type_aliases::PeerStream> {
        self.peer_source_managed_torrent(t, announce)
            .map(|s| s.peers)
    }

    pub(crate) fn peer_source_managed_torrent(
        self: &Arc<Self>,
        t: &ManagedTorrentHandle,
        announce: bool,
    ) -> Option<PeerSource> {
        let ssl = t.shared().ssl.as_ref();
        // The task the torrent held through its check goes on as this
        // first source's. An SSL magnet's, its fetch's, goes on as the SSL
        // torrent's own: over its HTTP clients, telling its port, under its
        // hashes and tiers. A plain torrent's was taken over as it was added.
        let held = t.shared().held_trackers.lock().take();
        let running = match ssl {
            Some(ssl) => held.and_then(|task| {
                task.switch_to(
                    Arc::new(SslHttpClients {
                        inner: t.shared().naming.http_clients.clone(),
                        ssl: ssl.clone(),
                    }),
                    self.told_port(Some(ssl)).subscribe(),
                );
                task.take_over(
                    t.info_hashes(),
                    self.announce_tiers(t.shared().tracker_tiers(), t.networks()),
                )
            }),
            None => held,
        };
        self.make_peer_rx(
            PeerAsk {
                info_hashes: t.info_hashes(),
                ssl,
                port: self.told_port(ssl),
                announce,
                dht_announce: t.shared().dht_announce.subscribe(),
                initial_peers: t.shared().options.initial_peers.clone(),
                i2p: Some(t.shared().options.i2p.subscribe()),
                holding: Some(holding(t)),
                trackers: TrackerAsk {
                    identity: &t.shared().identity(),
                    naming: t.shared().naming.clone(),
                    tiers: t.shared().tracker_tiers(),
                    force_interval: t.shared().options.force_tracker_interval,
                    peer_limit: t.shared().options.peer_limit,
                    networks: t.networks(),
                    running,
                    caller: t.shared().caller(),
                },
            },
            t.discovery(),
        )
    }

    /// The port a torrent is reached at, which its finders tell: an SSL
    /// torrent's is the SSL listener's.
    pub(super) fn told_port(&self, ssl: Option<&Arc<SslTorrent>>) -> Arc<AnnouncePort> {
        match ssl {
            Some(_) => self.ssl_port.clone(),
            None => self.announce_port.clone(),
        }
    }

    /// The tiers a torrent on `networks` announces to: its own, then the
    /// session's trackers when its row takes them, each kept only when its
    /// row announces to that tracker's host, with its row's rule for the
    /// trackers of a tier.
    pub(crate) fn announce_tiers(
        &self,
        tracker_tiers: Vec<Vec<Tracker>>,
        networks: Networks,
    ) -> AnnounceTiers {
        if self.disable_trackers {
            return AnnounceTiers::default();
        }
        let mut tiers = merge_tracker_tiers(
            tracker_tiers,
            self.trackers.iter().cloned().map(Tracker::operator),
            !networks.session_trackers(),
        );
        let hosts = networks.trackers();
        for tier in &mut tiers {
            // Preserve an I2P torrent's WebSocket rows to show why the
            // protocol is unavailable. They never enter the announce walk.
            tier.retain(|t| hosts.reaches(&t.url) || (hosts == Hosts::I2p && t.is_websocket()));
        }
        tiers.retain(|tier| !tier.is_empty());
        AnnounceTiers {
            tiers,
            rule: networks.tier_rule(),
        }
    }

    /// Whether the session may reach `ip`, whoever is there: a peer, a web
    /// seed, or a tracker at any hop. It must be of a family the session
    /// connects over, as an IPv4-only session reaches no IPv6 address
    /// (libtorrent `listen_socket_t::can_route`, which
    /// `http_tracker_connection::on_filter` and
    /// `udp_tracker_connection::name_lookup` apply first), and the IP filter,
    /// the blocklist and the allowlist, must let it through (libtorrent's one
    /// `ip_filter`: `torrent::add_peer` applies it to a peer,
    /// `torrent::connect_web_seed` to a web seed, and the two tracker
    /// functions to a tracker while [`IpFilter::trackers`] holds).
    pub(crate) fn may_reach(&self, ip: IpAddr) -> Result<(), Unreachable> {
        self.may_reach_under(ip, true)
    }

    // `may_reach`, the IP filter applied only when `filtered`.
    fn may_reach_under(&self, ip: IpAddr, filtered: bool) -> Result<(), Unreachable> {
        let ip = crate::network::canonical_ip_addr(ip);
        if self.ipv4_only && ip.is_ipv6() {
            return Err(Unreachable::Family);
        }
        if filtered && self.filter.blocks(ip) {
            return Err(Unreachable::Filtered);
        }
        Ok(())
    }

    /// The addresses the tracker task may ask a tracker at: those of a
    /// family the session connects over, and while the filter applies to
    /// trackers those it lets through (libtorrent
    /// `torrent::build_tracker_request` and `scrape_tracker_impl` hand the
    /// request the filter only when `apply_ip_filter_to_trackers` is set),
    /// read at each lookup.
    // Weak, as the tracker task outlives no session: holding it strongly
    // would keep a session whose torrents announce nowhere alive.
    pub(super) fn reachable(self: &Arc<Self>) -> Reachable {
        let session = Arc::downgrade(self);
        Arc::new(move |ip| {
            session.upgrade().map_or(Ok(()), |s| {
                let filtered = s.filter.held.read().trackers;
                s.may_reach_under(ip, filtered)
            })
        })
    }

    // A torrent's tracker task, under every hash it goes by. The task runs
    // with no tracker too, so trackers added later are announced to; a
    // session without trackers starts none.
    pub(super) fn start_trackers(
        self: &Arc<Self>,
        info_hashes: InfoHashes,
        trackers: &mut TrackerAsk<'_>,
        ssl: Option<&Arc<SslTorrent>>,
        port: &AnnouncePort,
    ) -> Option<TrackerTask> {
        if self.disable_trackers {
            return None;
        }
        // The torrent's trackers are looked up and asked over HTTP as its
        // route names.
        let naming = &trackers.naming;
        let stats = PeerRxTorrentInfo {
            info_hashes,
            peer_limit: trackers.peer_limit.or(self.peer_limit),
            session: Arc::downgrade(self),
            torrent: Default::default(),
        };
        let protocols = TrackerProtocols::new(TrackerNet {
            http_clients: match ssl {
                Some(ssl) => Arc::new(SslHttpClients {
                    inner: naming.http_clients.clone(),
                    ssl: ssl.clone(),
                }),
                None => naming.http_clients.clone(),
            },
            reachable: self.reachable(),
            udp_client: self
                .udp_tracker_client
                .with_resolver(naming.resolver.clone()),
            http_announces: self.http_announces.clone(),
            allow_idna: self.allow_idna,
            timeouts: self.tracker_timeouts,
            contributions: AnnounceContributions::new(
                self.connector
                    .i2p()
                    .map(|i2p| Arc::clone(i2p) as Arc<dyn AnnounceContribution>)
                    .into_iter()
                    .collect(),
            )
            .with_rtc(if trackers.networks.holds(Network::I2p) {
                Err(crate::rtc::Unavailable::I2p)
            } else if ssl.is_some() {
                Err(crate::rtc::Unavailable::Ssl)
            } else {
                self.rtc
                    .clone()
                    .filter(|_| trackers.networks.holds(Network::Rtc))
                    .ok_or(self.rtc_unavailable)
            }),
            i2p_caller: trackers.caller,
        });
        let task = TrackerComms::start_with_tiers(TrackerSetup {
            info_hashes,
            identity: trackers.identity.clone(),
            tiers: self.announce_tiers(std::mem::take(&mut trackers.tiers), trackers.networks),
            stats: Box::new(stats),
            force_interval: trackers.force_interval,
            listen_port: port.subscribe(),
            vote: self.external_ips.tracker_vote(),
            protocols,
            stopped: self.stopped_announces.clone(),
            counts: self.stats.trackers.clone(),
        });
        // The table rings the session's watcher at each change, until the
        // table is gone.
        if let Some(changed) = &self.trackers_changed {
            let mut table = task.status.subscribe();
            let changed = changed.clone();
            let hash = info_hashes.best();
            tokio::spawn(async move {
                while table.changed().await.is_ok() {
                    changed.ring(hash);
                }
            });
        }
        Some(task)
    }

    // The peers every finder `discovery` allows names, and the announce
    // table of the torrent's trackers.
    pub(super) fn make_peer_rx(
        self: &Arc<Self>,
        ask: PeerAsk<'_>,
        discovery: Discovery,
    ) -> Option<PeerSource> {
        let mut ask = ask;
        // An SSL torrent with no identity asks no one for peers.
        if ask.ssl.is_some_and(|ssl| !ssl.has_identity()) {
            return None;
        }
        let (peers, trackers) = peer_finder::run(self, &mut ask, discovery);
        peers.map(|peers| PeerSource { peers, trackers })
    }
}

impl PeerRxTorrentInfo {
    pub(super) fn torrent(&self) -> Option<&ManagedTorrentHandle> {
        if let Some(t) = self.torrent.get() {
            return Some(t);
        }
        // The session's index holds each of a torrent's ids: a torrent
        // answers to the link when it answers to either.
        let found = {
            let session = self.session.upgrade()?;
            let db = session.db.read();
            self.info_hashes
                .ids20()
                .find_map(|hash| db.by_hash(hash))
                .map(|(_, t)| t.clone())
        }?;
        Some(self.torrent.get_or_init(|| found))
    }
}

/// What the announces of `handle`'s torrent read their counters from.
#[cfg(test)]
pub(crate) fn announce_stats(
    session: &Arc<Session>,
    handle: &ManagedTorrentHandle,
) -> Arc<dyn crate::tracker::TorrentStatsProvider> {
    Arc::new(PeerRxTorrentInfo {
        info_hashes: handle.info_hashes(),
        session: Arc::downgrade(session),
        torrent: Default::default(),
        peer_limit: None,
    })
}

impl crate::tracker::TorrentStatsProvider for PeerRxTorrentInfo {
    fn peers_wanted(&self) -> usize {
        let Some(session) = self.session.upgrade() else {
            return 0;
        };
        let room = session.connection_slots.free();
        match self.torrent() {
            Some(torrent) => match torrent.live() {
                Some(live) => room.min(live.peers_wanted()),
                None if torrent.is_paused() => 0,
                None => {
                    let shared = torrent.shared();
                    room.min(
                        shared
                            .peer_limit()
                            .saturating_sub(shared.fetch_connections.len()),
                    )
                }
            },
            // A magnet's own fetch precedes the managed torrent.
            None => room.min(self.peer_limit.unwrap_or(usize::MAX)),
        }
    }

    fn takes_offers(&self) -> bool {
        match self.torrent().and_then(|torrent| torrent.live()) {
            Some(live) => self
                .session
                .upgrade()
                .is_some_and(|session| session.connection_slots.free() > 0 && live.accepts_rtc()),
            None => self.peers_wanted() > 0,
        }
    }

    fn get(&self) -> crate::tracker::TrackerCommsStats {
        let mt = match self.torrent() {
            Some(mt) => mt,
            None => {
                trace!("can't find torrent in the session, using default stats");
                return Default::default();
            }
        };
        tracker_stats(&self.session, mt, mt.announced_totals())
    }

    fn run_ended(&self) -> BoxFuture<'static, crate::tracker::TrackerCommsStats> {
        let torrent = self.torrent().cloned();
        let session = self.session.clone();
        // The run that ended counts from where it began, whatever run
        // begins before its connections have closed.
        let from = torrent.as_ref().map(|t| *t.shared().announced_from.lock());
        let ending = torrent
            .as_ref()
            .and_then(|t| t.shared().ending_run.lock().clone());
        // One that stops with no run of it, as it checked its files, reports
        // what it had moved by now: a run may begin before it is told.
        let unrun = torrent
            .as_ref()
            .zip(from)
            .filter(|(torrent, _)| ending.is_none() && torrent.shared().run.load().is_none())
            .map(|(torrent, from)| torrent.shared().moved_before_run().since(&from));
        async move {
            let (Some(torrent), Some(from)) = (torrent, from) else {
                return Default::default();
            };
            let mut counted = None;
            if let Some(mut run) = ending {
                // What it lacked as it was paused: a piece whose write
                // lands while its tasks end is had after it, and its
                // `stopped` does not say so (libtorrent `torrent::do_pause`
                // calls `stop_announcing`, which builds the request there
                // and then, with `bytes_left()`). And what it moved, with
                // nothing of a run begun since.
                counted = run.closed().await;
                // The run's tasks have all ended: the torrent forgets them,
                // unless a later run's end has named its own since.
                let mut ending = torrent.shared().ending_run.lock();
                if ending
                    .as_ref()
                    .is_some_and(|named| TaskTracker::ptr_eq(&named.tasks, &run.tasks))
                {
                    *ending = None;
                }
            }
            let mut stats = tracker_stats(&session, &torrent, torrent.totals().since(&from));
            match (counted, unrun) {
                (Some(ended), _) => stats.of_ended(ended),
                (None, Some(moved)) => stats.count(&moved),
                (None, None) => {}
            }
            stats
        }
        .boxed()
    }

    fn ending_counts(&self) -> Option<watch::Receiver<Option<RunEnded>>> {
        let ending = self.torrent()?.shared().ending_run.lock();
        ending.as_ref().map(|run| run.counted.clone())
    }

    fn wait_until_completed(&self) -> BoxFuture<'_, ()> {
        async move {
            // A magnet still receiving its metadata isn't in the session
            // yet: it is looked for again as each torrent is added
            // (libtorrent waits on `metadata_received_alert`).
            let Some(added) = self.session.upgrade().map(|s| s.db.read().added.clone()) else {
                return futures::future::pending().await;
            };
            loop {
                let mut next_added = std::pin::pin!(added.notified());
                next_added.as_mut().enable();
                if let Some(mt) = self.torrent() {
                    // The torrent finishes its selection; it completes only if
                    // that makes it a seed. A selection that finishes short of
                    // a seed keeps the wait, so a later wider selection that
                    // makes it one still announces at once. An error leaves
                    // nothing to wait on in this run: a later regular
                    // announce reads the state.
                    if mt.wait_until_seed().await.is_err() {
                        futures::future::pending::<()>().await;
                    }
                    return;
                }
                next_added.await;
            }
        }
        .boxed()
    }
}

/// What `mt`'s announces report, `moved` what it has moved since its run
/// began announcing, the running run's bytes included.
fn tracker_stats(
    session: &std::sync::Weak<Session>,
    mt: &ManagedTorrentHandle,
    moved: TorrentTotals,
) -> crate::tracker::TrackerCommsStats {
    let live = mt.live();

    use crate::torrent_state::stats::TorrentStatsState as TS;
    use crate::tracker::TrackerCommsStatsState as S;

    let torrent_state = match mt.stats().state {
        TS::Initializing { .. } => S::Initializing,
        TS::Live => S::Live,
        TS::Paused | TS::NeedsCertificate => S::Paused,
        TS::Error => S::None,
    };
    let last_run = *mt.shared().last_run.lock();
    // What the whole torrent still lacks, whatever is selected, so a
    // torrent that has its selected files but not every piece never reads
    // as a seed (libtorrent `torrent::bytes_left`). Once the pieces are
    // gone with the torrent, what its run recorded as it ended.
    let left_bytes = mt
        .with_chunk_tracker(|c| c.bytes_left())
        .ok()
        .or(last_run.map(|r| r.left_bytes));
    // No wanted piece is missing (libtorrent `torrent::is_finished`).
    let finished = mt
        .with_chunk_tracker(|c| c.get_hns().needed_bytes == 0)
        .unwrap_or(false);
    let private = mt.with_metadata(|m| m.info.info().private).unwrap_or(false);
    let mut stats = crate::tracker::TrackerCommsStats {
        private,
        left_bytes,
        finished,
        torrent_state,
        // Becoming a seed, not finishing a selection (libtorrent
        // `torrent::finished` calls `completed` only when `is_seed`), in a
        // run that began short of one, whatever was wanted when it began.
        completed_during_run: left_bytes == Some(0) && live.is_some_and(|l| !l.seed_at_start()),
        // The policy the torrent's connections are made under, as the
        // connector reads it for each one.
        encryption: session.upgrade().map_or(Default::default(), |session| {
            mt.shared()
                .options
                .peer_opts
                .encryption_under(session.connector.encryption())
        }),
        ..Default::default()
    };
    stats.count(&moved);
    stats
}

#[cfg(test)]
mod networks_tests {
    use super::{Hosts, Networks};
    use crate::peer_handle::Network;
    use crate::tracker::TierRule;

    // Each row of the networks table, read whole: what it holds, where it
    // looks, and which trackers and web seeds it reaches.
    #[test]
    fn each_row_holds_and_looks_where_it_says() {
        let rows = [
            ("public", Networks::PUBLIC),
            ("private", Networks::PRIVATE),
            ("i2p", Networks::I2P),
        ];
        let read = |n: Networks| {
            (
                [Network::Ip, Network::I2p, Network::Rtc].map(|k| n.holds(k)),
                n.trackers(),
                n.tier_rule(),
                n.web_seeds(),
                n.session_trackers(),
                n.discovery(false, false),
                n.speaks_pex(true, false),
            )
        };
        let found: Vec<_> = rows.iter().map(|(name, n)| (*name, read(*n))).collect();
        let d = |dht, lsd, i2p_dht| super::Discovery { dht, lsd, i2p_dht };
        assert_eq!(
            found,
            [
                (
                    "public",
                    (
                        [true, false, false],
                        Hosts::Ip,
                        TierRule::EveryI2p,
                        Hosts::Ip,
                        true,
                        d(true, true, true),
                        true
                    )
                ),
                (
                    "private",
                    (
                        [true, false, false],
                        Hosts::Ip,
                        TierRule::OnePerTier,
                        Hosts::Ip,
                        false,
                        d(false, false, false),
                        false
                    )
                ),
                (
                    "i2p",
                    (
                        [false, true, false],
                        Hosts::I2p,
                        TierRule::OnePerTier,
                        Hosts::I2p,
                        false,
                        d(false, false, false),
                        false
                    )
                ),
            ]
        );
        for private in [false, true] {
            for i2p in [false, true] {
                for enabled in [false, true] {
                    let row = Networks::of(private, i2p).with_rtc(enabled);
                    assert_eq!(row.holds(Network::Rtc), enabled && !i2p);
                }
            }
        }
        assert_eq!(Networks::of(false, false), Networks::PUBLIC);
        assert_eq!(Networks::of(true, false), Networks::PRIVATE);
        assert_eq!(Networks::of(true, true), Networks::I2P);
        let public_i2p = Networks::of(false, true);
        assert_eq!(read(public_i2p).0, [false, true, false]);
        assert!(public_i2p.session_trackers());
        assert_eq!(public_i2p.trackers(), Hosts::I2p);
        assert_eq!(public_i2p.tier_rule(), TierRule::EveryI2p);
        assert_eq!(public_i2p.web_seeds(), Hosts::I2p);
        assert_eq!(public_i2p.discovery(false, false), d(false, false, true));
        assert_eq!(public_i2p.discovery(true, false), d(false, false, false));
        // The I2P DHT: the public I2P row alone, and only while the DHT is
        // on.
        assert!(public_i2p.speaks_i2p_dht(false));
        assert!(!public_i2p.speaks_i2p_dht(true));
        for row in [Networks::PUBLIC, Networks::PRIVATE, Networks::I2P] {
            assert!(!row.speaks_i2p_dht(false), "{row:?}");
        }
        assert!(!public_i2p.speaks_pex(true, false));
        // I2P peer exchange: the public I2P row alone, and only while peer
        // exchange is on.
        assert!(public_i2p.speaks_i2p_pex(true, false));
        assert!(!public_i2p.speaks_i2p_pex(false, false));
        assert!(!public_i2p.speaks_i2p_pex(true, true));
        for row in [Networks::PUBLIC, Networks::PRIVATE, Networks::I2P] {
            assert!(!row.speaks_i2p_pex(true, false), "{row:?}");
        }
    }

    #[test]
    fn per_torrent_flags_turn_off_only_their_own_source() {
        let p = Networks::PUBLIC;
        let d = |dht, lsd, i2p_dht| super::Discovery { dht, lsd, i2p_dht };
        assert_eq!(p.discovery(true, false), d(false, true, false));
        assert_eq!(p.discovery(false, true), d(true, false, true));
        assert!(!p.speaks_pex(false, false));
        assert!(!p.speaks_pex(true, true));
    }

    #[test]
    fn an_i2p_row_announces_to_i2p_trackers_alone() {
        let url = |s: &str| url::Url::parse(s).unwrap();
        let i2p = Hosts::I2p;
        assert!(i2p.reaches(&url("http://tracker.i2p/announce")));
        assert!(i2p.reaches(&url("http://TRACKER.I2P./a")));
        assert!(!i2p.reaches(&url("http://tracker.example.org/announce")));
        assert!(!i2p.reaches(&url("http://192.0.2.1/announce")));
        assert!(Hosts::Ip.reaches(&url("http://tracker.example.org/announce")));
        assert!(!Hosts::Ip.reaches(&url("http://tracker.i2p/announce")));
    }
}
