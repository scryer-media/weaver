// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The test torrent: a public torrent fetched through the path under test,
// announced to as a leecher, pieces downloaded and verified in memory, and
// stopped. Nothing is kept on disk. The probe takes one piece, and each step
// is a rung that passes or fails on what the path did, in the words of
// whatever stopped it; a torrent speed test pulls for as long as it measures
// and then serves what it held.

use std::collections::HashSet;

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bitvec::boxed::BitBox;
use bitvec::order::Msb0;
use tokio::sync::{mpsc, watch};
use weaver_torrent::core::lengths::Lengths;
use weaver_torrent::tracker::Tracker;
use weaver_torrent::upnp::{PortMapped, PortmapProtocol};
use weaver_torrent::{
    AddTorrent, AddTorrentOptions, Checkpoint, IpFilter, ManagedTorrent, PiecePriority, Session,
    SessionOptions, TrackerAnnounce,
};
use weaver_tunnel::pipe::Dialer;

use super::cause::{
    GetFault, JoinFault, PathFault, ServeFault, StepFault, TestTorrentFault, TrackerFault,
};
use super::failure::{Cause, SpeedTestFailure};
use super::progress::StreamProvider;
use super::runner::RunClock;
use super::torrent_net::{PieceStore, ProbeSockets, Watched};
use crate::proxies::{
    AttemptError, FetchOptions, FetchPath, PathBridge, ResolvedBy, fetch_on, read_body,
};
use crate::proxies::{ProbeLeg, TorrentProbe};
use crate::settings::TorrentConfig;
use crate::torrents::identity::IDENTITY;
use crate::torrents::net::{Exposure, LegKind};
use crate::torrents::service::cause::ShownTracker;
use crate::torrents::sessions::{BlocklistFault, OpenLeg, SessionError, session_options};
pub use weaver_server_composition::speed_test::torrent::*;

// The directory listing and the torrent may be no larger than this.
const FETCH_LIMIT: u64 = 1024 * 1024;
// How long one fetch of the listing or the torrent may take, redirects
// included.
const FETCH_WAIT: Duration = Duration::from_secs(60);
// The most peers the test talks to at once.
const PEER_LIMIT: usize = 8;
// How long the test waits for its piece.
const PIECE_WAIT: Duration = Duration::from_secs(60);
// How long the test serves its piece.
const UPLOAD_WAIT: Duration = Duration::from_secs(30);

// What a test torrent's path opens from: the leg of the route under test,
// as a route's session would ride it.
pub(crate) struct P2pLeg {
    pub kind: LegKind,
    // The leg's dialer.
    pub stage: Arc<dyn Dialer>,
    // Why the leg carries nothing now, when it does not.
    pub down: Option<crate::torrents::sessions::RouteFailure>,
    // Who resolves the names a session on the leg looks up.
    pub names: Option<ResolvedBy>,
    // The torrent settings as they stand.
    pub torrent: TorrentConfig,
    pub ip_filter: Result<IpFilter, BlocklistFault>,
    pub allow_private_network: bool,
    // What the test's waits are timed by.
    pub clock: RunClock,
}

// The path a test torrent runs over: the leg its session rides, opened as a
// route's session opens its leg, and the dialer it is fetched through. A
// ladder leg's bridge is revoked as the path closes.
pub(crate) struct P2pPath {
    stage: Arc<dyn Dialer>,
    leg: OpenLeg,
    bridge: Option<PathBridge>,
    down: Option<crate::torrents::sessions::RouteFailure>,
    names: Option<ResolvedBy>,
    torrent: TorrentConfig,
    ip_filter: Result<IpFilter, BlocklistFault>,
    allow_private_network: bool,
    clock: RunClock,
}

impl P2pPath {
    pub(crate) async fn open(leg: P2pLeg) -> Result<Self, PathFault> {
        let bridge = match leg.kind {
            LegKind::Ladder => Some(
                PathBridge::onto(
                    StreamProvider::new(Arc::clone(&leg.stage), None) as Arc<dyn FetchPath>
                )
                .map_err(PathFault::Bridge)?,
            ),
            LegKind::System | LegKind::Interface(_) | LegKind::SourceAddress(_) => None,
        };
        match OpenLeg::on(leg.kind, Arc::clone(&leg.stage), bridge.clone(), None) {
            Ok(open) => Ok(Self {
                stage: leg.stage,
                leg: open,
                bridge,
                down: leg.down,
                names: leg.names,
                torrent: leg.torrent,
                ip_filter: leg.ip_filter,
                allow_private_network: leg.allow_private_network,
                clock: leg.clock,
            }),
            Err(error) => {
                if let Some(bridge) = bridge {
                    bridge.revoke().await;
                }
                Err(PathFault::Leg(error))
            }
        }
    }

    pub(crate) async fn close(self) {
        if let Some(bridge) = self.bridge {
            bridge.revoke().await;
        }
    }

    // The options of the test session keeping its state in `dir`: a route's
    // session's on the same leg, under the same settings, listening on a
    // port of its own and announcing that port, with the test's peer limit
    // and the route's loaded IP filter.
    pub(crate) fn session_options(&self, dir: &Path) -> Result<SessionOptions, BlocklistFault> {
        let torrent = TorrentConfig {
            announce_port: None,
            ..self.torrent.clone()
        };
        Ok(session_options(
            &self.leg,
            0,
            dir,
            PEER_LIMIT,
            &torrent,
            self.ip_filter.clone()?,
            &IDENTITY.identity(),
        ))
    }
}

pub(crate) struct P2pPlan {
    pub source: TestTorrentSource,
    // Serve the piece until this many bytes have gone to peers.
    pub upload_budget: Option<u64>,
}

/// A test torrent and the route's settings and loaded filter at its start.
pub struct P2pTest {
    pub source: TestTorrentSource,
    pub torrent: TorrentConfig,
    pub ip_filter: Result<weaver_torrent::IpFilter, BlocklistFault>,
    pub allow_private_network: bool,
    // What the test's waits are timed by.
    pub clock: RunClock,
}

impl TorrentProbe for P2pTest {
    fn target(&self) -> (String, u16) {
        self.source.target()
    }

    fn run(&self, leg: ProbeLeg) -> Pin<Box<dyn Future<Output = P2pReport> + Send + '_>> {
        Box::pin(async move {
            let opened = P2pPath::open(P2pLeg {
                kind: leg.kind,
                stage: leg.stage,
                down: leg.down,
                names: leg.names,
                torrent: self.torrent.clone(),
                ip_filter: self.ip_filter.clone(),
                allow_private_network: self.allow_private_network,
                clock: self.clock.clone(),
            })
            .await;
            match opened {
                Ok(path) => {
                    let stop = std::pin::pin!(std::future::pending::<()>());
                    let plan = P2pPlan {
                        source: self.source.clone(),
                        upload_budget: None,
                    };
                    probe(path, &plan, stop).await
                }
                Err(error) => P2pReport::failed(Cause::new(error)),
            }
        })
    }
}

// Why the wait for pieces ended.
enum Ended {
    Verified,
    AnnounceFailed,
    PeersExhausted,
    Stopped,
    TimedOut,
}

// Run the test torrent over `path`. `stop` ends it early.
pub(crate) async fn probe(
    path: P2pPath,
    plan: &P2pPlan,
    mut stop: Pin<&mut (dyn Future<Output = ()> + Send)>,
) -> P2pReport {
    let fetched = tokio::select! {
        biased;
        () = stop.as_mut() => Err(TestTorrentFault::Stopped),
        fetched = TestTorrent::fetch(&path, &plan.source) => fetched,
    };
    let report = match fetched {
        Ok(torrent) => run(&path, plan, &torrent, stop).await,
        Err(error) => failed_at(P2pStep::Torrent, Cause::new(error)),
    };
    path.close().await;
    report
}

// The netinst torrent a directory listing names.
pub(crate) fn pick_torrent(listing: &str) -> Option<String> {
    listing
        .split("href=\"")
        .skip(1)
        .filter_map(|rest| rest.split('"').next())
        .find(|name| {
            name.strip_circumfix("debian-", "-amd64-netinst.iso.torrent")
                .is_some_and(|version| {
                    !version.is_empty() && version.chars().all(|c| c.is_ascii_digit() || c == '.')
                })
        })
        .map(str::to_owned)
}

// GET `url` over `path`'s leg, its addresses checked and pinned on every
// hop as a torrent added by URL is fetched; nothing goes out while the leg
// is down.
async fn get_capped(path: &P2pPath, url: &reqwest::Url) -> Result<Vec<u8>, GetFault> {
    if let Some(reason) = &path.down {
        return Err(GetFault::RouteDown(Box::new(SessionError::RouteDown(
            reason.clone(),
        ))));
    }
    let over = StreamProvider::new(Arc::clone(&path.stage), None) as Arc<dyn FetchPath>;
    let options = FetchOptions {
        label: "test torrent",
        timeout: FETCH_WAIT,
        redirects: 5,
        user_agent: IDENTITY.user_agent(),
        https_only: false,
        allow_private_network: path.allow_private_network,
    };
    // The fetch is bounded by its options' timeout, FETCH_WAIT.
    let response = fetch_on(&over, url, &options, &|request, _, _| request)
        .await
        .map_err(|error| {
            let url = Box::new(url.clone());
            match error {
                AttemptError::TimedOut { .. } => GetFault::TimedOut(url),
                AttemptError::Route => GetFault::NotCarried(url),
                AttemptError::Sent { cause, .. } => GetFault::Cut { url, cause },
                AttemptError::Routed(cause) | AttemptError::Unresolved(cause) => {
                    GetFault::Dial { url, cause }
                }
                AttemptError::Destination(cause) => GetFault::Destination {
                    url,
                    cause: Box::new(cause),
                },
                AttemptError::Answered(cause) => GetFault::Answered { url, cause },
            }
        })?;
    if !response.status().is_success() {
        return Err(GetFault::Status {
            url: Box::new(url.clone()),
            status: response.status(),
        });
    }
    read_body(response, FETCH_LIMIT)
        .await
        .map_err(|cause| GetFault::Unread {
            url: Box::new(url.clone()),
            cause,
        })
}

// The test torrent, fetched over a path: its name, metainfo and trackers.
// Its trackers are named by whoever named its source: the test's own, so
// they are the operator's.
pub(crate) struct TestTorrent {
    name: String,
    bytes: Vec<u8>,
    trackers: Vec<Vec<Tracker>>,
    lengths: Lengths,
}

impl TestTorrent {
    pub(crate) async fn fetch(
        path: &P2pPath,
        source: &TestTorrentSource,
    ) -> Result<Self, TestTorrentFault> {
        let listing = get_capped(path, &source.directory).await?;
        let name = pick_torrent(&String::from_utf8_lossy(&listing))
            .ok_or_else(|| TestTorrentFault::NoneListed(Box::new(source.directory.clone())))?;
        let url = source
            .directory
            .join(&name)
            .map_err(TestTorrentFault::Url)?;
        let bytes = get_capped(path, &url).await?;
        let (trackers, lengths) = weaver_torrent::torrent_from_bytes(&bytes)
            .and_then(|torrent| {
                let tiers = if torrent.announce_list.iter().flatten().next().is_some() {
                    torrent.announce_list.clone()
                } else {
                    torrent.announce.iter().map(|url| vec![*url]).collect()
                };
                let trackers = tiers
                    .iter()
                    .map(|tier| {
                        tier.iter()
                            .filter_map(|url| std::str::from_utf8(url.as_ref()).ok()?.parse().ok())
                            .map(Tracker::operator)
                            .collect()
                    })
                    .collect();
                torrent
                    .info
                    .data
                    .validate()
                    .map(|info| (trackers, *info.lengths()))
            })
            .map_err(|cause| TestTorrentFault::NotATorrent {
                name: name.clone(),
                cause,
            })?;
        Ok(Self {
            name,
            bytes,
            trackers,
            lengths,
        })
    }

    fn pieces(&self) -> u32 {
        self.lengths.total_pieces()
    }

    fn piece_len(&self, piece: u32) -> u32 {
        self.lengths
            .validate_piece_index(piece)
            .map_or(0, |valid| self.lengths.piece_length(valid))
    }
}

// A session in the test torrent's swarm over a path. It has the pieces it
// was given, fetches the rest of what its store wants, and skips the others.
struct Joined {
    session: Arc<Session>,
    handle: Arc<ManagedTorrent>,
    // Its port mappers' reports.
    mapped: mpsc::UnboundedReceiver<PortMapped>,
    _dir: tempfile::TempDir,
}

impl Joined {
    async fn open(
        torrent: &TestTorrent,
        path: &P2pPath,
        store: &PieceStore,
        have: &[u32],
        watched: Arc<Watched>,
    ) -> Result<Self, JoinFault> {
        let dir = tempfile::TempDir::new().map_err(JoinFault::Directory)?;
        let (events, mapped) = mpsc::unbounded_channel();
        // A route's session's options; only its sockets are watched, and its
        // mappers' reports kept.
        let options = SessionOptions {
            socket_factory: Arc::new(ProbeSockets::new(Arc::clone(&path.leg.factory), watched)),
            port_map_events: Some(events),
            ..path.session_options(dir.path())?
        };
        let session = Session::new_with_opts(dir.path().join("output"), options)
            .await
            .map_err(JoinFault::Session)?;
        let pieces = torrent.pieces();
        let wanted: HashSet<u32> = store.wanted().iter().copied().collect();
        let mut initial_have: BitBox<u8, Msb0> =
            BitBox::from_boxed_slice(vec![0u8; (pieces as usize).div_ceil(8)].into_boxed_slice());
        for piece in have {
            initial_have.set(*piece as usize, true);
        }
        let added = session
            .add_torrent(
                AddTorrent::from_bytes(torrent.bytes.clone()),
                Some(AddTorrentOptions {
                    output_folder: Some(dir.path().join("output").display().to_string()),
                    overwrite: true,
                    peer_limit: Some(PEER_LIMIT),
                    storage_factory: Some(store.factory()),
                    checkpoint: Some(Checkpoint::pieces(initial_have)),
                    tracker_tiers: Some(torrent.trackers.clone()),
                    piece_priorities: Some(
                        (0..pieces)
                            .filter(|index| !wanted.contains(index))
                            .map(|index| (index, PiecePriority::Skip))
                            .collect(),
                    ),
                    ..AddTorrentOptions::default()
                }),
            )
            .await;
        match added.map(|added| added.into_handle()) {
            Ok(Some(handle)) => Ok(Self {
                session,
                handle,
                mapped,
                _dir: dir,
            }),
            Ok(None) => {
                session.stop().await;
                Err(JoinFault::NotAdded)
            }
            Err(error) => {
                session.stop().await;
                Err(JoinFault::Add(error))
            }
        }
    }

    // What the session showed trackers and peers over `path`, and the port
    // a gateway mapped to its listener, when one did.
    fn exposure(&mut self, path: &P2pPath) -> (Exposure, Option<u16>) {
        let mut mappings: Vec<PortMapped> = Vec::new();
        while let Ok(event) = self.mapped.try_recv() {
            mappings.retain(|mapping| {
                (mapping.transport, mapping.protocol, mapping.local_port)
                    != (event.transport, event.protocol, event.local_port)
            });
            mappings.push(event);
        }
        let listen_port = self.session.listen_addr().map(|addr| addr.port());
        let mapped_port = mappings
            .iter()
            .filter(|mapping| mapping.protocol == PortmapProtocol::Tcp)
            .filter(|mapping| Some(mapping.local_port) == listen_port)
            .find_map(|mapping| mapping.external_port);
        (
            Exposure::of(&self.session, path.leg.shape, path.names, &mappings),
            mapped_port,
        )
    }

    // Stopping sends `stopped` to every tracker that took `started`.
    async fn leave(self) {
        self.session.stop().await;
    }
}

async fn run(
    path: &P2pPath,
    plan: &P2pPlan,
    torrent: &TestTorrent,
    stop: Pin<&mut (dyn Future<Output = ()> + Send)>,
) -> P2pReport {
    let piece = 0u32;
    let watched = Arc::new(Watched::new());
    let store = PieceStore::new(vec![piece]);
    let joined = match Joined::open(torrent, path, &store, &[], watched.clone()).await {
        Ok(joined) => joined,
        Err(error) => return failed_at(P2pStep::Announce, Cause::new(error)),
    };
    run_joined(path, plan, torrent, store, watched, joined, stop).await
}

async fn run_joined(
    path: &P2pPath,
    plan: &P2pPlan,
    torrent: &TestTorrent,
    store: PieceStore,
    watched: Arc<Watched>,
    mut joined: Joined,
    mut stop: Pin<&mut (dyn Future<Output = ()> + Send)>,
) -> P2pReport {
    let piece = 0u32;
    let handle = &joined.handle;

    let mut verified = store.verified();
    let deadline = path.clock.deadline(PIECE_WAIT);
    let ended = tokio::select! {
        biased;
        () = stop.as_mut() => Ended::Stopped,
        () = deadline.wait() => Ended::TimedOut,
        ended = wait_pieces(handle, &watched, &mut verified, 1) => ended,
    };
    let announces = handle.tracker_announces();
    let upload = match (&ended, plan.upload_budget) {
        (Ended::Verified, Some(budget)) => {
            let started = store
                .verified_at()
                .unwrap_or_else(tokio::time::Instant::now);
            Some(serve(path, handle, budget, started, stop.as_mut()).await)
        }
        (_, Some(_)) => Some(ServeFault::NothingHeld.told()),
        (_, None) => None,
    };
    let (exposure, mapped_port) = joined.exposure(path);
    let report = rungs(
        torrent.name.clone(),
        &announces,
        &watched,
        &ended,
        piece,
        torrent.piece_len(piece),
        inbound(&exposure, &watched),
        mapped_port,
        Some(exposure),
        upload,
    );
    joined.leave().await;
    report
}

// What a pull held at its end, to serve, and why it moved nothing when it
// did not.
pub(crate) struct Pulled {
    store: PieceStore,
    pub failure: Option<SpeedTestFailure>,
}

// Pull the test torrent from its swarm over `path` as a leecher until every
// piece is verified, nothing more can come, or `stop`. Each block's bytes go
// to `received` as they are written; at most `keep` bytes of verified pieces
// are held, and nothing else.
pub(crate) async fn pull(
    path: &P2pPath,
    torrent: &TestTorrent,
    keep: u64,
    received: impl Fn(u64) + Send + Sync + 'static,
    mut stop: Pin<&mut (dyn Future<Output = ()> + Send)>,
) -> Pulled {
    let pieces = torrent.pieces();
    let watched = Arc::new(Watched::new());
    let store = PieceStore::new((0..pieces).collect())
        .keeping(keep)
        .counting(received);
    let joined = match Joined::open(torrent, path, &store, &[], watched.clone()).await {
        Ok(joined) => joined,
        Err(error) => {
            return Pulled {
                store,
                failure: Some(SpeedTestFailure::other(error)),
            };
        }
    };
    let mut verified = store.verified();
    let ended = tokio::select! {
        biased;
        () = stop.as_mut() => Ended::Stopped,
        ended = wait_pieces(&joined.handle, &watched, &mut verified, pieces as usize) => ended,
    };
    let announces = joined.handle.tracker_announces();
    joined.leave().await;
    let report = rungs(
        torrent.name.clone(),
        &announces,
        &watched,
        &ended,
        0,
        torrent.piece_len(0),
        P2pOutcome::NotReached,
        None,
        None,
        None,
    );
    let failure = report
        .rungs
        .into_iter()
        .find_map(|rung| match rung.outcome {
            P2pOutcome::Failed(cause) => Some(SpeedTestFailure::Other(cause)),
            P2pOutcome::Passed(_) | P2pOutcome::NotReached => None,
        });
    Pulled { store, failure }
}

// Serve the pieces a pull held to the leechers the trackers send over
// `path`, until `budget` bytes went to them or no peer wants them.
pub(crate) async fn seed(
    path: &P2pPath,
    torrent: &TestTorrent,
    pulled: &Pulled,
    budget: u64,
    stop: Pin<&mut (dyn Future<Output = ()> + Send)>,
) -> PeerUpload {
    let store = pulled.store.holding();
    let held = store.held();
    if held.is_empty() {
        return ServeFault::NothingHeld.told();
    }
    let watched = Arc::new(Watched::new());
    let joined = match Joined::open(torrent, path, &store, &held, watched.clone()).await {
        Ok(joined) => joined,
        Err(error) => return ServeFault::Join(error).told(),
    };
    let upload = match joined.handle.wait_until_initialized().await {
        Ok(()) => {
            serve(
                path,
                &joined.handle,
                budget,
                tokio::time::Instant::now(),
                stop,
            )
            .await
        }
        Err(error) => ServeFault::NotReady(error).told(),
    };
    joined.leave().await;
    upload
}

// Wait until `wanted` pieces are verified or nothing more can bring them.
async fn wait_pieces(
    handle: &Arc<ManagedTorrent>,
    watched: &Watched,
    verified: &mut watch::Receiver<usize>,
    wanted: usize,
) -> Ended {
    let mut wake = watched.subscribe();
    if handle.wait_until_initialized().await.is_err() {
        return Ended::AnnounceFailed;
    }
    let mut announces = handle.tracker_status().map(|status| status.subscribe());
    loop {
        if *verified.borrow_and_update() >= wanted {
            return Ended::Verified;
        }
        let table = handle.tracker_announces();
        if handle.tracker_status().is_none() || announce_failed(&table) {
            return Ended::AnnounceFailed;
        }
        if announced(&table).is_some() {
            let seen = handle
                .live()
                .map_or(0, |live| live.stats_snapshot().peer_stats.seen as usize);
            let dials = watched.dials();
            if seen > 0
                && dials > 0
                && watched.answered() == 0
                && watched.settled() >= dials.max(seen)
            {
                return Ended::PeersExhausted;
            }
        }
        tokio::select! {
            _ = wake.changed() => {}
            _ = verified.changed() => {}
            _ = async {
                match announces.as_mut() {
                    Some(announces) => announces.changed().await.ok(),
                    None => std::future::pending().await,
                }
            } => {}
        }
    }
}

fn announced(table: &[TrackerAnnounce]) -> Option<&weaver_torrent::AnnounceOk> {
    table
        .iter()
        .filter_map(|tracker| tracker.last.as_ref())
        .find_map(|last| last.result.as_ref().ok())
}

fn announce_failed(table: &[TrackerAnnounce]) -> bool {
    !table.is_empty()
        && table.iter().all(|tracker| {
            !tracker.in_flight
                && tracker
                    .last
                    .as_ref()
                    .is_some_and(|last| last.result.is_err())
        })
}

// Serve the verified piece until `budget` bytes went to peers, or until no
// peer wants it. The bytes are the engine's count of block bytes handed to
// the peers' connections, before any encryption, on every transport.
async fn serve(
    path: &P2pPath,
    handle: &Arc<ManagedTorrent>,
    budget: u64,
    // When the piece was there to serve.
    started: tokio::time::Instant,
    mut stop: Pin<&mut (dyn Future<Output = ()> + Send)>,
) -> PeerUpload {
    let Some(live) = handle.live() else {
        return ServeFault::NotRunning.told();
    };
    let uploads = live.upload_watch();
    let mut announces = handle.tracker_status().map(|status| status.subscribe());
    let deadline = path.clock.deadline(UPLOAD_WAIT);
    loop {
        let sent = uploads.uploaded();
        if sent >= budget {
            break;
        }
        let table = handle.tracker_announces();
        if sent == 0 && announced(&table).is_some_and(|ok| ok.leechers == Some(0)) {
            return PeerUpload::NoDemand;
        }
        tokio::select! {
            biased;
            () = stop.as_mut() => break,
            () = deadline.wait() => break,
            () = uploads.changed_from(sent) => {}
            _ = async {
                match announces.as_mut() {
                    Some(announces) => announces.changed().await.ok(),
                    None => std::future::pending().await,
                }
            } => {}
        }
    }
    // Bytes sent as the wait ended count too. The stamp is read after the
    // bytes, so it is the stamp of the last write among them or later.
    let bytes = uploads.uploaded();
    if bytes == 0 {
        return PeerUpload::NoDemand;
    }
    // Timed to the last write that carried block bytes, not to the end of
    // the wait.
    PeerUpload::Measured {
        bytes,
        elapsed: uploads.last_uploaded_at().map_or(Duration::ZERO, |last| {
            last.saturating_duration_since(started)
        }),
    }
}

// Whether peers can connect in: a session that announces no port takes
// none, and one that does took the peers that did.
fn inbound(exposure: &Exposure, watched: &Watched) -> P2pOutcome {
    if !exposure.inbound {
        return StepFault::NotInbound.told();
    }
    match watched.inbound() {
        0 => StepFault::NoneConnected.told(),
        peers => P2pOutcome::Passed(P2pFinding::ConnectedIn { peers }),
    }
}

#[expect(clippy::too_many_arguments, reason = "every rung's evidence")]
fn rungs(
    name: String,
    announces: &[TrackerAnnounce],
    watched: &Watched,
    ended: &Ended,
    piece: u32,
    piece_len: u32,
    inbound: P2pOutcome,
    mapped_port: Option<u16>,
    exposure: Option<Exposure>,
    upload: Option<PeerUpload>,
) -> P2pReport {
    let announce = match announced(announces) {
        Some(ok) => P2pOutcome::Passed(P2pFinding::Announced {
            swarm: ok
                .seeders
                .zip(ok.leechers)
                .map(|(seeders, leechers)| Swarm { seeders, leechers }),
        }),
        None => {
            let faults: Vec<TrackerFault> = announces
                .iter()
                .filter_map(|tracker| {
                    let last = tracker.last.as_ref()?;
                    last.result.as_ref().err().map(|error| TrackerFault {
                        tracker: ShownTracker::of(&tracker.url),
                        error: error.clone(),
                    })
                })
                .collect();
            match ended {
                Ended::Stopped => P2pOutcome::NotReached,
                Ended::Verified
                | Ended::AnnounceFailed
                | Ended::PeersExhausted
                | Ended::TimedOut => match (faults.is_empty(), announces.is_empty()) {
                    (true, true) => StepFault::NoTracker.told(),
                    (true, false) => StepFault::NoAnswer.told(),
                    (false, _) => StepFault::Trackers(faults).told(),
                },
            }
        }
    };
    let announced_ok = matches!(announce, P2pOutcome::Passed(_));
    let handshake = if watched.answered() > 0 {
        P2pOutcome::Passed(P2pFinding::Answered {
            peers: watched.answered(),
            dials: watched.dials(),
        })
    } else if !announced_ok {
        P2pOutcome::NotReached
    } else {
        let errors = watched.errors();
        if errors.is_empty() {
            StepFault::NoPeer.told()
        } else {
            StepFault::Peers(errors).told()
        }
    };
    let piece_outcome = match ended {
        Ended::Verified => P2pOutcome::Passed(P2pFinding::Piece {
            index: piece,
            bytes: piece_len,
        }),
        Ended::AnnounceFailed | Ended::PeersExhausted | Ended::Stopped | Ended::TimedOut => {
            match handshake {
                P2pOutcome::Passed(_) => StepFault::NoPiece.told(),
                P2pOutcome::NotReached | P2pOutcome::Failed(_) => P2pOutcome::NotReached,
            }
        }
    };
    P2pReport {
        rungs: vec![
            P2pRung {
                step: P2pStep::Torrent,
                outcome: P2pOutcome::Passed(P2pFinding::Torrent(name)),
            },
            P2pRung {
                step: P2pStep::Announce,
                outcome: announce,
            },
            P2pRung {
                step: P2pStep::Handshake,
                outcome: handshake,
            },
            P2pRung {
                step: P2pStep::Piece,
                outcome: piece_outcome,
            },
            P2pRung {
                step: P2pStep::Inbound,
                outcome: inbound,
            },
        ],
        mapped_port,
        exposure,
        upload,
    }
}

#[cfg(test)]
mod tests;
