// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Where a torrent finds peers: one finder per source, each saying whether
//! a torrent may use it, and one list of them, which the session asks in
//! place of naming any source itself.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use futures::{StreamExt, stream::BoxStream};

use super::ports::AnnouncePort;
use super::{Discovery, Session, dht_peers};
use crate::Identity;
use crate::core::hash_id::InfoHashes;
use crate::core::net::TorrentNaming;
use crate::ssl::SslTorrent;
use crate::tracker::{ToldPorts, Tracker, TrackerStatus, TrackerTask};
use crate::type_aliases::{PeerHandle, PeerSourceFlag, PeerStream};

/// What a torrent asks its finders for peers with.
pub(super) struct PeerAsk<'a> {
    /// Every hash it goes by: each finder asks under all of them
    /// (libtorrent `torrent::dht_announce`, `lsd_announce` and
    /// `announce_with_tracker` each loop over `info_hash_t::for_each`).
    pub info_hashes: InfoHashes,
    /// Its SSL state, for an SSL torrent.
    pub ssl: Option<&'a Arc<SslTorrent>>,
    /// The port it is reached at, which its finders tell: an SSL torrent's
    /// is the SSL listener's. Chosen once, where the ask is built.
    pub port: Arc<AnnouncePort>,
    /// Whether it announces itself where it looks beside its trackers.
    pub announce: bool,
    /// Rings for a DHT announce now.
    pub dht_announce: tokio::sync::watch::Receiver<()>,
    /// Its own list: the peers it was added with or saved.
    pub initial_peers: Vec<SocketAddr>,
    /// What its trackers are asked with.
    pub trackers: TrackerAsk<'a>,
    /// Its I2P mark, for a torrent that may be put on I2P while it runs:
    /// the DHT and local discovery end once it is set, and the I2P DHT
    /// begins.
    pub i2p: Option<tokio::sync::watch::Receiver<bool>>,
    /// What it holds, read at each I2P DHT lookup; none for a torrent not
    /// yet running, which holds nothing.
    pub holding: Option<crate::i2p::dht::lookups::Holding>,
}

impl<'a> PeerAsk<'a> {
    // The ask of a torrent that names no tracker or peer of its own, and
    // does not announce itself: a magnet's fetch, once its trackers' phase
    // is over.
    fn unannounced(
        session: &Session,
        info_hashes: InfoHashes,
        identity: &'a Identity,
        dht_announce: tokio::sync::watch::Receiver<()>,
        on_i2p: bool,
    ) -> Self {
        Self {
            info_hashes,
            ssl: None,
            port: session.told_port(None),
            announce: false,
            dht_announce,
            initial_peers: Vec::new(),
            i2p: None,
            holding: None,
            trackers: TrackerAsk {
                identity,
                naming: session.naming(),
                tiers: Vec::new(),
                force_interval: None,
                peer_limit: None,
                networks: match on_i2p {
                    true => super::Networks::I2P,
                    false => super::Networks::PRIVATE,
                },
                running: None,
                caller: weaver_tunnel::i2p::session::Caller::SHARED,
            },
        }
    }
}

/// What a torrent's trackers are asked with.
pub(super) struct TrackerAsk<'a> {
    pub identity: &'a Identity,
    /// How the torrent looks its trackers up and asks them over HTTP.
    pub naming: TorrentNaming,
    pub tiers: Vec<Vec<Tracker>>,
    pub force_interval: Option<Duration>,
    /// The add's cap before the torrent is registered in the session.
    pub peer_limit: Option<usize>,
    /// The networks it is on: which of its trackers, and whether the
    /// session's, it announces to. A magnet is taken to be private until
    /// its metadata says.
    pub networks: super::Networks,
    /// A tracker task already running for the torrent, taken over in place
    /// of starting its own.
    pub running: Option<TrackerTask>,
    /// Whom its HTTP announces on I2P open streams for: the torrent once it
    /// runs under its id, [`Caller::SHARED`] before.
    ///
    /// [`Caller::SHARED`]: weaver_tunnel::i2p::session::Caller::SHARED
    pub caller: weaver_tunnel::i2p::session::Caller,
}

/// What a finder found: the peers it names, and the announce table of the
/// trackers it asks, when it asks any.
pub(super) struct Found {
    pub peers: BoxStream<'static, PeerHandle>,
    pub trackers: Option<TrackerStatus>,
}

impl Found {
    fn peers(peers: BoxStream<'static, PeerHandle>) -> Self {
        Self {
            peers,
            trackers: None,
        }
    }
}

/// One place a torrent finds peers.
pub(super) trait PeerFinder: Sync {
    /// Who the peers it names are named by.
    fn source(&self) -> PeerSourceFlag;

    /// Whether a torrent that looks where `discovery` says may use it. The
    /// private-torrent and per-torrent rules for this source live here.
    fn allowed(&self, discovery: Discovery) -> bool;

    /// The peers it names for `ask`, or none when it has none to name: the
    /// session does not run it, or the torrent gave it nothing. A source
    /// starts when the torrent first polls its stream; the trackers start
    /// here.
    fn peers(&self, session: &Arc<Session>, ask: &mut PeerAsk<'_>) -> Option<Found>;
}

/// Every finder, in the order their streams are merged.
pub(super) static FINDERS: [&dyn PeerFinder; 5] =
    [&Trackers, &OwnList, &DhtFinder, &I2pDhtFinder, &LsdFinder];

// The finders a magnet's fetch goes on to once its trackers' phase is over:
// those a torrent taken to be private never asks. Neither its trackers nor
// its own list is on it, so that phase cannot reach them.
static AFTER_TRACKERS: [&dyn PeerFinder; 3] = [&DhtFinder, &I2pDhtFinder, &LsdFinder];

/// The peers every finder `discovery` allows names, each with who named it,
/// and the announce table of the trackers asked; none when no finder named
/// any.
pub(super) fn run(
    session: &Arc<Session>,
    ask: &mut PeerAsk<'_>,
    discovery: Discovery,
) -> (Option<PeerStream>, Option<TrackerStatus>) {
    run_over(&FINDERS, session, ask, discovery)
}

fn run_over(
    finders: &[&dyn PeerFinder],
    session: &Arc<Session>,
    ask: &mut PeerAsk<'_>,
    discovery: Discovery,
) -> (Option<PeerStream>, Option<TrackerStatus>) {
    find(finders, session, ask, |finder| finder.allowed(discovery))
}

/// The peers a magnet's fetch hears once its trackers' phase is over: the
/// DHT's and local discovery's, or the I2P DHT's for one `on_i2p`, each
/// where `sources` (the torrent's options) lets it look, announcing on
/// none. It asks no tracker and no own list, whatever `sources` says.
pub(super) fn after_trackers(
    session: &Arc<Session>,
    info_hashes: InfoHashes,
    identity: &Identity,
    dht_announce: tokio::sync::watch::Receiver<()>,
    sources: Discovery,
    on_i2p: bool,
) -> Option<PeerStream> {
    let mut ask = PeerAsk::unannounced(session, info_hashes, identity, dht_announce, on_i2p);
    run_over(&AFTER_TRACKERS, session, &mut ask, sources).0
}

// The peers the finders `which` picks name, each with who named it, and the
// announce table of the trackers asked; none when no finder named any.
fn find(
    finders: &[&dyn PeerFinder],
    session: &Arc<Session>,
    ask: &mut PeerAsk<'_>,
    which: impl Fn(&dyn PeerFinder) -> bool,
) -> (Option<PeerStream>, Option<TrackerStatus>) {
    let mut trackers = None;
    let streams = finders
        .iter()
        .map(|finder| {
            let found = which(*finder)
                .then(|| finder.peers(session, ask))
                .flatten()?;
            trackers = trackers.take().or(found.trackers);
            let source = finder.source();
            #[cfg(test)]
            session
                .handed_out
                .lock()
                .unwrap()
                .extend(ask.info_hashes.ids20().map(|info_hash| (info_hash, source)));
            Some(found.peers.map(move |addr| (addr, source)).boxed())
        })
        .collect::<Vec<_>>();
    (merged(streams), trackers)
}

// The streams merged pairwise, halves first, the order kept: four finders
// merge as ((1, 2), (3, 4)), and a finder with no stream drops out of its
// pair.
fn merged(mut streams: Vec<Option<PeerStream>>) -> Option<PeerStream> {
    if streams.len() <= 1 {
        return streams.pop().flatten();
    }
    let right = streams.split_off(streams.len() / 2);
    super::add::merge_two_optional_streams(merged(streams), merged(right))
}

/// The torrent's trackers (libtorrent `peer_info::tracker`). Every torrent
/// asks its own; one that takes peers from them alone asks none of the
/// session's.
struct Trackers;

impl PeerFinder for Trackers {
    fn source(&self) -> PeerSourceFlag {
        PeerSourceFlag::Tracker
    }

    fn allowed(&self, _: Discovery) -> bool {
        true
    }

    fn peers(&self, session: &Arc<Session>, ask: &mut PeerAsk<'_>) -> Option<Found> {
        let trackers = &mut ask.trackers;
        let task = match trackers.running.take() {
            Some(task) => {
                task.switch_caller(trackers.caller);
                task
            }
            None => session.start_trackers(ask.info_hashes, trackers, ask.ssl, &ask.port)?,
        };
        Some(Found {
            peers: task.peers,
            trackers: Some(task.status),
        })
    }
}

/// The torrent's own list: the peers it was added with, the operator's or
/// those a restart saved (libtorrent `peer_info::resume_data`). Every
/// torrent uses it.
struct OwnList;

impl PeerFinder for OwnList {
    fn source(&self) -> PeerSourceFlag {
        PeerSourceFlag::ResumeData
    }

    fn allowed(&self, _: Discovery) -> bool {
        true
    }

    fn peers(&self, _: &Arc<Session>, ask: &mut PeerAsk<'_>) -> Option<Found> {
        let peers = std::mem::take(&mut ask.initial_peers);
        (!peers.is_empty())
            .then(|| Found::peers(futures::stream::iter(peers).map(PeerHandle::from).boxed()))
    }
}

/// The DHT, where [`Discovery::dht`] looks.
struct DhtFinder;

impl PeerFinder for DhtFinder {
    fn source(&self) -> PeerSourceFlag {
        PeerSourceFlag::Dht
    }

    fn allowed(&self, discovery: Discovery) -> bool {
        discovery.dht
    }

    fn peers(&self, session: &Arc<Session>, ask: &mut PeerAsk<'_>) -> Option<Found> {
        let dht = session.dht.as_ref()?;
        Some(Found::peers(off_i2p(
            futures::stream::select_all(ask.info_hashes.ids20().map(|info_hash| {
                dht_peers(
                    dht.clone(),
                    info_hash,
                    if ask.announce {
                        ask.port.subscribe()
                    } else {
                        tokio::sync::watch::channel(ToldPorts::default()).1
                    },
                    ask.dht_announce.clone(),
                )
            }))
            .map(PeerHandle::from)
            .boxed(),
            ask.i2p.clone(),
        )))
    }
}

/// `peers`, a source a torrent on I2P never uses, until `mark` is set: the
/// stream then ends, and dropped with it, its announces stop (a torrent a
/// tracker put on I2P goes on as one added on I2P, which never began them).
fn off_i2p(
    peers: BoxStream<'static, PeerHandle>,
    mark: Option<tokio::sync::watch::Receiver<bool>>,
) -> BoxStream<'static, PeerHandle> {
    match mark {
        Some(mark) => peers
            .take_until(crate::torrent_state::i2p_mark::set(mark))
            .boxed(),
        None => peers,
    }
}

/// The I2P DHT of the session's leg, where [`Discovery::i2p_dht`] looks:
/// for a torrent on I2P at once, for one a tracker may yet put on I2P once
/// it is, and for none while the leg carries no DHT.
struct I2pDhtFinder;

impl PeerFinder for I2pDhtFinder {
    fn source(&self) -> PeerSourceFlag {
        PeerSourceFlag::Dht
    }

    fn allowed(&self, discovery: Discovery) -> bool {
        discovery.i2p_dht
    }

    fn peers(&self, session: &Arc<Session>, ask: &mut PeerAsk<'_>) -> Option<Found> {
        let i2p = Arc::clone(session.connector.i2p()?);
        let dht = i2p.dht();
        if !dht.carries() {
            return None;
        }
        let mark = match ask
            .trackers
            .networks
            .holds(crate::peer_handle::Network::I2p)
        {
            true => None,
            false => Some(ask.i2p.clone()?),
        };
        let peers = futures::stream::select_all(
            ask.info_hashes
                .ids20()
                .map(|info_hash| dht.peers(info_hash, ask.announce, ask.holding.clone())),
        )
        .filter_map(move |hash| std::future::ready(i2p.intern(hash)))
        .boxed();
        Some(Found::peers(on_i2p(peers, mark)))
    }
}

/// `peers`, a source a torrent uses only on I2P, once `mark` is set; at
/// once with no mark to wait on. Nothing of it runs before.
fn on_i2p(
    peers: BoxStream<'static, PeerHandle>,
    mark: Option<tokio::sync::watch::Receiver<bool>>,
) -> BoxStream<'static, PeerHandle> {
    match mark {
        Some(mark) => futures::stream::once(async move {
            crate::torrent_state::i2p_mark::set(mark).await;
            peers
        })
        .flatten()
        .boxed(),
        None => peers,
    }
}

/// Local service discovery, where [`Discovery::lsd`] looks.
struct LsdFinder;

impl PeerFinder for LsdFinder {
    fn source(&self) -> PeerSourceFlag {
        PeerSourceFlag::Lsd
    }

    fn allowed(&self, discovery: Discovery) -> bool {
        discovery.lsd
    }

    fn peers(&self, session: &Arc<Session>, ask: &mut PeerAsk<'_>) -> Option<Found> {
        let lsd = session.lsd.as_ref()?;
        // Each source starts when the torrent first asks it for peers, which
        // is once it is checked and running: trackers and the DHT by their
        // streams, the LSD by registering here (libtorrent
        // `torrent::start_announcing` runs only after `files_checked`, never
        // while paused).
        //
        // Local peers are told the port the torrent's listener is reached
        // at: the one a mapper got on the gateway, else the listen port,
        // whatever announce port is set, read at each announce (libtorrent
        // `torrent::lsd_announce`, torrent.cpp:2980-2983, takes
        // `session_impl::listen_port` or `ssl_listen_port`, which give the
        // listen socket's `tcp_external_port`, session_impl.cpp:5776-5805).
        let port = ask.announce.then(|| {
            let port = ask.port.clone();
            let port: crate::lsd::AnnouncedPort = Arc::new(move || port.external(false));
            port
        });
        Some(Found::peers(off_i2p(
            futures::stream::select_all(ask.info_hashes.ids20().map(|info_hash| {
                let lsd = lsd.clone();
                let port = port.clone();
                futures::stream::once(async move { lsd.announce(info_hash, port) })
                    .flatten()
                    .boxed()
            }))
            .map(PeerHandle::from)
            .boxed(),
            ask.i2p.clone(),
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};
    use std::sync::{Arc, Mutex};

    use futures::{FutureExt, StreamExt};

    use super::{AFTER_TRACKERS, FINDERS, Found, PeerAsk, PeerFinder, run_over};
    use crate::session::{AddTorrentOptions, Discovery, Session};
    use crate::type_aliases::PeerSourceFlag;

    async fn session() -> (tempfile::TempDir, Arc<Session>) {
        let dir = tempfile::TempDir::new().unwrap();
        let session = Session::new_with_opts(
            dir.path().to_owned(),
            crate::test_support::session_options(),
        )
        .await
        .unwrap();
        (dir, session)
    }

    fn addr(n: u8) -> SocketAddr {
        (Ipv4Addr::new(192, 0, 2, n), 6881).into()
    }

    // A finder each test drives: it names one peer under `source`, and
    // records each ask it was started with, by whether it announces.
    struct Fake {
        source: PeerSourceFlag,
        allowed: Box<dyn Fn(Discovery) -> bool + Sync>,
        peer: SocketAddr,
        started: Mutex<Vec<bool>>,
    }

    impl Fake {
        // A fake standing in for `real`: it is allowed where `real` is.
        fn of(real: &'static dyn PeerFinder, n: u8) -> Self {
            Self {
                source: real.source(),
                allowed: Box::new(move |discovery| real.allowed(discovery)),
                peer: addr(n),
                started: Mutex::default(),
            }
        }

        fn started(&self) -> Vec<bool> {
            self.started.lock().unwrap().clone()
        }
    }

    impl PeerFinder for Fake {
        fn source(&self) -> PeerSourceFlag {
            self.source
        }

        fn allowed(&self, discovery: Discovery) -> bool {
            (self.allowed)(discovery)
        }

        fn peers(&self, _: &Arc<Session>, ask: &mut PeerAsk<'_>) -> Option<Found> {
            self.started.lock().unwrap().push(ask.announce);
            Some(Found::peers(
                futures::stream::iter([crate::peer_handle::PeerHandle::from(self.peer)]).boxed(),
            ))
        }
    }

    // Stand-ins for every finder on `list`, in its order.
    fn stand_ins_of(list: &'static [&'static dyn PeerFinder]) -> Vec<Fake> {
        list.iter()
            .zip(1..)
            .map(|(real, n)| Fake::of(*real, n))
            .collect()
    }

    // Stand-ins for every finder the session runs, in its order.
    fn stand_ins() -> Vec<Fake> {
        stand_ins_of(&FINDERS)
    }

    // Where a test's finders are asked from.
    enum Asked {
        // A torrent's run, `make_peer_rx`'s path, under its discovery.
        Run(Discovery),
        // A magnet's fetch once its trackers' phase is over, `add`'s
        // path: where its options let it look.
        AfterTrackers(Discovery),
    }

    // The sources a finder list was started for, each with whether its
    // ask announces, and every peer it named, with who named it, sorted.
    async fn run(
        session: &Arc<Session>,
        finders: &[Fake],
        asked: Asked,
    ) -> (
        Vec<(PeerSourceFlag, bool)>,
        Vec<(SocketAddr, PeerSourceFlag)>,
    ) {
        let identity = session.identity().clone();
        let mut ask = PeerAsk::unannounced(
            session,
            crate::core::hash_id::InfoHashes {
                v1: Some(crate::dht::Id20::new([1; 20])),
                v2: None,
            },
            &identity,
            tokio::sync::watch::channel(()).1,
            false,
        );
        let as_dyn: Vec<&dyn PeerFinder> = finders.iter().map(|f| f as &dyn PeerFinder).collect();
        let peers = match asked {
            Asked::Run(discovery) => {
                ask.announce = true;
                run_over(&as_dyn, session, &mut ask, discovery).0
            }
            Asked::AfterTrackers(sources) => run_over(&as_dyn, session, &mut ask, sources).0,
        };
        let mut named = match peers {
            Some(peers) => {
                peers
                    .map(|(peer, source)| (peer.addr().unwrap(), source))
                    .collect::<Vec<_>>()
                    .await
            }
            None => Vec::new(),
        };
        named.sort_by_key(|(addr, _)| *addr);
        let started = finders
            .iter()
            .flat_map(|f| f.started().into_iter().map(|a| (f.source, a)))
            .collect();
        (started, named)
    }

    // The merge takes whatever finder is registered, names its peers by
    // its source, and asks none that `which` leaves out.
    #[tokio::test]
    async fn the_merge_takes_any_registered_finder() {
        let (_dir, session) = session().await;
        let made_up = Fake {
            source: PeerSourceFlag::Pex,
            allowed: Box::new(|_| true),
            peer: addr(9),
            started: Mutex::default(),
        };
        let left_out = Fake {
            source: PeerSourceFlag::Incoming,
            allowed: Box::new(|_| false),
            peer: addr(10),
            started: Mutex::default(),
        };
        let finders = [made_up, left_out];
        let (started, named) = run(
            &session,
            &finders,
            Asked::Run(crate::session::Networks::of(false, false).discovery(false, false)),
        )
        .await;
        assert_eq!(started, vec![(PeerSourceFlag::Pex, true)]);
        assert_eq!(named, vec![(addr(9), PeerSourceFlag::Pex)]);
        session.stop().await;
    }

    // Every finder the session runs keeps the rules it had: a private
    // torrent starts its trackers and its own list and nothing else,
    // whatever else it was added with, and hears from nothing else; a
    // public one starts each finder its options leave on, all of them off
    // included. A magnet's fetch, taken to be private, starts the same two
    // first, and once its trackers' phase is over starts only the others
    // its options leave on, announcing on none.
    #[tokio::test]
    async fn a_private_torrent_starts_and_hears_only_its_trackers_and_own_list() {
        use PeerSourceFlag::{Dht, Lsd, ResumeData, Tracker};
        let (_dir, session) = session().await;
        let own = |started: &[(PeerSourceFlag, bool)]| {
            started.iter().map(|(s, _)| *s).collect::<Vec<_>>()
        };
        for (disable_dht, disable_lsd) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let opts = AddTorrentOptions {
                disable_dht,
                disable_lsd,
                ..Default::default()
            };
            // Private: its trackers and own list.
            let discovery = Discovery::added(crate::session::Networks::PRIVATE, &opts);
            let finders = stand_ins();
            let (started, named) = run(&session, &finders, Asked::Run(discovery)).await;
            assert_eq!(own(&started), vec![Tracker, ResumeData], "{discovery:?}");
            assert_eq!(named, vec![(addr(1), Tracker), (addr(2), ResumeData)]);
            // Public: every finder its options leave on, the I2P DHT's
            // beside the DHT's.
            let finders = stand_ins();
            let discovery = Discovery::added(crate::session::Networks::PUBLIC, &opts);
            let (started, _) = run(&session, &finders, Asked::Run(discovery)).await;
            let mut want = vec![Tracker, ResumeData];
            want.extend((!disable_dht).then_some([Dht, Dht]).into_iter().flatten());
            want.extend((!disable_lsd).then_some(Lsd));
            assert_eq!(own(&started), want);
            // A magnet's fetch past its trackers' phase: the DHT and the
            // LSD as its options leave them, unannounced, and neither the
            // trackers nor the own list again.
            let finders = stand_ins_of(&AFTER_TRACKERS);
            let (started, _) = run(&session, &finders, Asked::AfterTrackers(discovery)).await;
            let mut want = Vec::new();
            want.extend(
                (!disable_dht)
                    .then_some([(Dht, false); 2])
                    .into_iter()
                    .flatten(),
            );
            want.extend((!disable_lsd).then_some((Lsd, false)));
            assert_eq!(started, want);
        }
        session.stop().await;
    }

    // The phase after a magnet's trackers' can reach the DHTs and local
    // discovery alone: no tracker and no own list is on its list, so no
    // `Discovery` makes it ask one.
    #[test]
    fn the_phase_after_the_trackers_reaches_only_the_dht_and_lsd() {
        use PeerSourceFlag::{Dht, Lsd};
        let sources = AFTER_TRACKERS
            .iter()
            .map(|f| f.source())
            .collect::<Vec<_>>();
        assert_eq!(sources, vec![Dht, Dht, Lsd]);
        // And each of them is one a torrent taken to be private never asks.
        let private = crate::session::Networks::of(true, false).discovery(false, false);
        assert!(AFTER_TRACKERS.iter().all(|f| !f.allowed(private)));
    }

    // Each real finder's own rule, read from the table: trackers and the
    // own list for every torrent, the DHTs and the LSD only where
    // `Discovery` looks: the I2P DHT for a public torrent while the DHT is
    // on, whether or not it is on I2P yet.
    #[test]
    fn each_finder_is_allowed_where_its_rule_says() {
        let rules = |d: Discovery| {
            FINDERS
                .iter()
                .filter(|f| f.allowed(d))
                .map(|f| f.source())
                .collect::<Vec<_>>()
        };
        use PeerSourceFlag::{Dht, Lsd, ResumeData, Tracker};
        assert_eq!(
            rules(crate::session::Networks::of(true, false).discovery(false, false)),
            vec![Tracker, ResumeData]
        );
        assert_eq!(
            rules(crate::session::Networks::of(false, false).discovery(false, false)),
            vec![Tracker, ResumeData, Dht, Dht, Lsd]
        );
        assert_eq!(
            rules(crate::session::Networks::of(false, false).discovery(true, false)),
            vec![Tracker, ResumeData, Lsd]
        );
        assert_eq!(
            rules(crate::session::Networks::of(false, false).discovery(false, true)),
            vec![Tracker, ResumeData, Dht, Dht]
        );
        assert_eq!(
            rules(crate::session::Networks::of(false, true).discovery(false, false)),
            vec![Tracker, ResumeData, Dht]
        );
        assert_eq!(
            rules(crate::session::Networks::of(false, true).discovery(true, false)),
            vec![Tracker, ResumeData]
        );
        assert_eq!(
            rules(crate::session::Networks::of(true, true).discovery(false, false)),
            vec![Tracker, ResumeData]
        );
    }

    // A torrent a tracker puts on I2P while it runs ends its DHT and local
    // discovery there (libtorrent 2.0.15 src/torrent.cpp:2810 and 2952: a
    // torrent on I2P announces on neither). The source ends once the mark
    // is set, and is dropped with its announces; one asked with no mark to
    // watch runs on.
    #[tokio::test]
    async fn a_source_off_i2p_ends_once_the_torrent_is_on_i2p() {
        let mark = crate::torrent_state::i2p_mark::I2pMark::new(false);
        let peer = crate::peer_handle::PeerHandle::from(addr(1));
        let source = || {
            futures::stream::iter([peer])
                .chain(futures::stream::pending())
                .boxed()
        };
        let mut watched = super::off_i2p(source(), Some(mark.subscribe()));
        let mut unwatched = super::off_i2p(source(), None);
        assert_eq!(watched.next().await, Some(peer));
        assert_eq!(unwatched.next().await, Some(peer));
        assert!(mark.set());
        assert_eq!(watched.next().await, None);
        assert!(unwatched.next().now_or_never().is_none());
        // Set already: nothing is found at all.
        let mut late = super::off_i2p(source(), Some(mark.subscribe()));
        assert_eq!(late.next().await, None);
    }

    /// The kernel's sockets, and `0` as the route's I2P leg.
    struct WithLeg(Arc<crate::i2p::fake::FakeEndpoint>);

    impl crate::network::SocketFactory for WithLeg {
        fn connect_tcp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> crate::network::BoxFuture<
            'a,
            std::io::Result<(
                crate::network::BoxAsyncReadVectored,
                crate::network::BoxAsyncWrite,
            )>,
        > {
            Box::pin(crate::test_support::tcp(addr))
        }

        fn listen_tcp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> crate::network::BoxFuture<'a, std::io::Result<Box<dyn crate::network::StreamListener>>>
        {
            Box::pin(async move { crate::test_support::sockets().listen_tcp(addr).await })
        }

        fn bind_udp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> crate::network::BoxFuture<'a, std::io::Result<Arc<dyn crate::network::DatagramSocket>>>
        {
            Box::pin(crate::test_support::udp_at(addr))
        }

        fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
            Some(Arc::clone(&self.0) as Arc<dyn crate::network::I2pLeg>)
        }
    }

    // A magnet on I2P past its trackers' phase looks on the leg's I2P DHT
    // and never announces itself there (i2psnark announces a torrent only
    // once it has its metadata, TrackerClient.java:436-452): after an
    // answered lookup, the next datagram to the token holder is the next
    // lookup. Its peers come named as found on the DHT.
    #[tokio::test]
    async fn a_magnet_on_i2p_looks_on_the_i2p_dht_after_its_trackers_and_announces_nothing() {
        use crate::i2p::dht::codec::{Answer, Query};
        use crate::i2p::dht::testing::{answer, enter, next_ask, query, remote};
        let endpoint = crate::i2p::fake::FakeI2p::default().endpoint(1);
        let mut far = endpoint.dht();
        let dir = tempfile::TempDir::new().unwrap();
        let opts = crate::SessionOptions {
            socket_factory: Arc::new(WithLeg(Arc::clone(&endpoint))),
            ..crate::test_support::session_options()
        };
        let session = Session::new_with_opts(dir.path().to_owned(), opts)
            .await
            .unwrap();
        let dht = Arc::clone(session.connector.i2p().unwrap().dht());
        // No node runs yet: all zero.
        assert_eq!(session.i2p_dht_counted(), Some(Default::default()));
        let info_hash = crate::dht::Id20::new([1; 20]);
        let identity = session.identity().clone();
        let mut peers = super::after_trackers(
            &session,
            crate::core::hash_id::InfoHashes {
                v1: Some(info_hash),
                v2: None,
            },
            &identity,
            tokio::sync::watch::channel(()).1,
            crate::session::Networks::of(false, true).discovery(false, false),
            true,
        )
        .unwrap();
        let (tx, mut found) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            while let Some(peer) = peers.next().await {
                let _ = tx.send(peer);
            }
        });
        let node = loop {
            if let Some(node) = dht.running() {
                break node;
            }
            tokio::task::yield_now().await;
        };
        tokio::time::pause();
        let one = remote(1);
        enter(&mut far, &one, node.port()).await;
        let ask = next_ask(&mut far, &one).await;
        assert_eq!(
            query(&ask),
            Query::GetPeers {
                info_hash,
                noseed: false
            }
        );
        let hash = crate::network::DestHash::new([7; 32]);
        let values = Answer::Peers {
            token: b"tok1",
            values: &[hash],
        };
        answer(&far, &one, &ask, &values);
        let (peer, source) = found.recv().await.unwrap();
        assert_eq!(source, PeerSourceFlag::Dht);
        assert_eq!(
            session.connector.i2p().unwrap().book_endpoint(peer),
            Some(crate::peer_book::Endpoint::I2p(hash))
        );
        let next = next_ask(&mut far, &one).await;
        assert_eq!(
            query(&next),
            Query::GetPeers {
                info_hash,
                noseed: false
            }
        );
        // The session reads the running node's counts: two queries asked,
        // the first answered, finding one peer, with nothing announced. A
        // lookup that began before the node was entered asked no one, so
        // two or three began.
        use crate::session_stats::dht::DhtQuery;
        let counted = session.i2p_dht_counted().unwrap();
        assert!(counted.lookups >= 2, "{counted:?}");
        assert_eq!(counted.peers_found, 1);
        assert_eq!(counted.sent[DhtQuery::GetPeers as usize], 2);
        assert_eq!(counted.answered[DhtQuery::GetPeers as usize], 1);
        assert_eq!(counted.sent[DhtQuery::AnnouncePeer as usize], 0);
        task.abort();
        drop(node);
        session.stop().await;
    }

    // The I2P DHT's source is the other way about: a torrent a tracker may
    // yet put on I2P starts it once the mark is set, and nothing of it is
    // polled before; one asked with no mark to watch starts at once.
    #[tokio::test]
    async fn a_source_on_i2p_starts_once_the_torrent_is_on_i2p() {
        let mark = crate::torrent_state::i2p_mark::I2pMark::new(false);
        let peer = crate::peer_handle::PeerHandle::from(addr(1));
        let polled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let source = |polled: Arc<std::sync::atomic::AtomicBool>| {
            futures::stream::once(async move {
                polled.store(true, std::sync::atomic::Ordering::Relaxed);
                peer
            })
            .chain(futures::stream::pending())
            .boxed()
        };
        let mut watched = super::on_i2p(source(Arc::clone(&polled)), Some(mark.subscribe()));
        assert!(watched.next().now_or_never().is_none());
        assert!(!polled.load(std::sync::atomic::Ordering::Relaxed));
        assert!(mark.set());
        assert_eq!(watched.next().await, Some(peer));
        let mut unwatched = super::on_i2p(source(Arc::default()), None);
        assert_eq!(unwatched.next().await, Some(peer));
    }
}
