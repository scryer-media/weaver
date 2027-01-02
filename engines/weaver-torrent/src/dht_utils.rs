// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::{collections::HashSet, future::Future, net::SocketAddr, sync::Arc};

use crate::buffers::ByteBufOwned;
use crate::core::torrent_metainfo::TorrentMetaV1Info;
use anyhow::Context;
use futures::{Stream, StreamExt, stream::FuturesUnordered};
use tokio::time::Instant;
use tracing::{Instrument, debug, debug_span};

use crate::core::hash_id::Id20;
use crate::{
    connection_slots::ConnectionSlots,
    peer_connection::PeerConnectionOptions,
    peer_info_reader::{self, Fetched, KeptConnection, KeptWhileChecking, MetadataFetch},
    session::IncomingForFetch,
    session_stats::incoming::IncomingEnd,
    spawn_utils::BlockingSpawner,
    stream_connect::StreamConnector,
    torrent_state::live::peers::{
        IncomingRefused, NextCandidate, PeerList, PeerStates, connect_order::ConnectOrder,
    },
    type_aliases::{PeerHandle, PeerSourceFlag},
};

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum ReadMetainfoResult<Rx> {
    Found {
        info: TorrentMetaV1Info<ByteBufOwned>,
        info_bytes: ByteBufOwned,
        rx: Rx,
        seen: HashSet<SocketAddr>,
        /// The torrent's peer list, as the metadata connections left it.
        peers: PeerList,
        /// The fetch's connections, handed over to be the torrent's.
        kept: Vec<KeptConnection>,
        /// Its connections still opening as the metadata came in, and
        /// their peers.
        opening: Openings,
        opening_at: Vec<PeerHandle>,
        /// Where the connections peers open to the magnet still come,
        /// while the fetch is registered.
        incoming: Option<FetchIncoming>,
    },
    ChannelClosed {
        #[allow(dead_code)]
        seen: HashSet<SocketAddr>,
    },
}

/// The peers a torrent's metadata is asked of: those on its list, then
/// those the stream names.
/// A connection of a fetch still opening as the fetch ended: the rest of
/// it, which ends as its handshakes do (`Fetched::Opening`).
pub(crate) type Opening =
    futures::future::BoxFuture<'static, (PeerHandle, anyhow::Result<Fetched>)>;

/// A connection of [`first_answer_with`] still opening, and the rest of it.
type FetchOpening<T, P> = (
    PeerHandle,
    futures::future::BoxFuture<'static, anyhow::Result<Fetched<T, P>>>,
);

/// A fetch's connections still opening.
#[derive(Default)]
pub(crate) struct Openings(pub(crate) Vec<Opening>);

impl std::fmt::Debug for Openings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} opening", self.0.len())
    }
}

pub struct MetadataPeers<A> {
    pub list: PeerList,
    pub stream: A,
    /// What the list orders its connect candidates by.
    pub(crate) order: ConnectOrder,
    /// The networks the torrent is on: the list takes no peer of a kind its
    /// row does not hold.
    pub(crate) networks: crate::session::Networks,
    /// The session's peer book, where the list holds its peers without an
    /// address.
    pub(crate) book: Arc<crate::peer_book::PeerBook>,
    /// The connections peers open to the magnet while its metadata is
    /// fetched, handed over by the session's listeners.
    pub(crate) incoming: Option<FetchIncoming>,
    /// The session's places, one held by each connection we open.
    pub(crate) slots: Arc<ConnectionSlots>,
}

/// Where a registered magnet's fetch is reached by the session's
/// listeners: the connections peers open to it, and the place its peer list
/// is shown to the WebRTC checks made before a setup starts.
#[derive(Debug)]
pub(crate) struct FetchIncoming {
    pub rx: tokio::sync::mpsc::Receiver<IncomingForFetch>,
    pub peers: Arc<crate::session::FetchPeers>,
}

/// Ask `peers` for the metadata `fetch` gathers; the peers asked fill its
/// one buffer between them, and those found unable go into its `unable`.
pub(crate) async fn read_metainfo_from_peer_receiver<
    A: Stream<Item = (PeerHandle, PeerSourceFlag)> + Unpin,
>(
    peer_id: Id20,
    fetch: Arc<MetadataFetch>,
    peers: MetadataPeers<A>,
    peer_connection_options: Option<PeerConnectionOptions>,
    connector: Arc<StreamConnector>,
    client_name_and_version: String,
) -> ReadMetainfoResult<A> {
    let unable = fetch.clone();
    let semaphore = Arc::new(tokio::sync::Semaphore::new(MAX_METADATA_CONNECTIONS));

    let slots = peers.slots.clone();
    let read_info_guarded = |addr: PeerHandle, peers: &Arc<PeerStates>| {
        let semaphore = &semaphore;
        let slots = slots.clone();
        let peers = peers.clone();
        let fetch = fetch.clone();
        let connector = connector.clone();
        let client_name_and_version = client_name_and_version.clone();
        async move {
            // A peer waiting while the fetch holds as many connections as
            // it may makes room, when a connection can give it.
            if semaphore.available_permits() == 0 {
                fetch.make_room();
            }
            let token = tokio::select! {
                token = semaphore.acquire() => token?,
                // The metadata came while the peer waited: the torrent
                // dials it.
                () = fetch.finished() => return Ok(Fetched::LetGo),
            };
            // A connection holds its place under the session's cap from
            // its connect on, as libtorrent counts a metadata connection
            // among the session's (`session_impl::num_connections`).
            let slot = tokio::select! {
                slot = slots.open() => slot?,
                () = fetch.finished() => return Ok(Fetched::LetGo),
            };
            let ret = peer_info_reader::read_metainfo_from_peer(
                addr,
                peers,
                peer_id,
                fetch,
                peer_connection_options,
                // This shouldn't be called anyway as we aren't reading/writing to disk, so it's
                // ok not to use a shared one.
                BlockingSpawner::new(1),
                connector,
                client_name_and_version,
                slot,
            )
            .instrument(debug_span!("read_metainfo_from_peer", ?addr))
            .await
            .with_context(|| format!("error reading metainfo from {addr}"));
            drop(token);
            ret
        }
    };

    // A connection a peer opened joins the fetch when one of its
    // connections is free, and the peer list takes the peer (libtorrent
    // `torrent::attach_peer`, `peer_list::new_connection`); it keeps the
    // slot it holds under the session's cap while it runs.
    let take_incoming = |handed: IncomingForFetch, peers: &Arc<PeerStates>| {
        let IncomingForFetch {
            checked,
            slot,
            home,
            our_port,
            stats,
        } = handed;
        let (addr, kind) = (checked.peer, checked.kind);
        // While the fetch holds as many connections as it may, the peer
        // joins once a connection that can give it closes to make room.
        let token = match semaphore.clone().try_acquire_owned() {
            Ok(token) => Some(token),
            Err(_) if fetch.make_room() => None,
            Err(_) => {
                debug!(%addr, "the fetch holds as many connections as it may, refusing incoming peer");
                stats.incoming.ended(kind, IncomingEnd::TorrentLimit);
                return None;
            }
        };
        // The fetch writes to its peers through its own channels; the
        // list only needs to know the peer is connected.
        let (tx, _rx) = crate::peer_connection::PeerTx::channel();
        match peers.add_for_fetch(&checked, tx, our_port) {
            Ok(counters) => {
                if checked.opened_by_peer {
                    crate::torrent_state::utils::atomic_inc(&counters.incoming_connections);
                }
            }
            Err(refused) => {
                let end = match refused {
                    IncomingRefused::AlreadyActive(already) => {
                        stats.incoming.already(kind, already);
                        IncomingEnd::AlreadyConnected
                    }
                    IncomingRefused::ListFull => IncomingEnd::TorrentLimit,
                    IncomingRefused::Banned => IncomingEnd::Banned,
                };
                debug!(%addr, ?end, "refusing incoming peer");
                stats.incoming.ended(kind, end);
                return None;
            }
        }
        stats.incoming.ended(kind, IncomingEnd::Accepted);
        let read = peer_info_reader::read_metainfo_from_incoming(
            checked,
            peers.clone(),
            peer_id,
            fetch.clone(),
            peer_connection_options,
            BlockingSpawner::new(1),
            connector.clone(),
            client_name_and_version.clone(),
            slot,
        )
        .instrument(debug_span!("read_metainfo_from_incoming", ?addr));
        let semaphore = semaphore.clone();
        let fetch = fetch.clone();
        let answer = async move {
            let token = match token {
                Some(token) => token,
                None => tokio::select! {
                    token = semaphore.acquire_owned() => token?,
                    () = fetch.finished() => return Ok(Fetched::LetGo),
                },
            };
            let ret = on_home(addr, home, read).await;
            drop(token);
            ret
        };
        Some((addr, answer))
    };

    let (order, networks, book) = (peers.order, peers.networks, peers.book);
    let (incoming, shown) = peers.incoming.map(|i| (i.rx, i.peers)).unzip();
    match first_answer_with(
        peers.list,
        |list: PeerStates| {
            let list = Arc::new(
                list.ordering_connects_by(order)
                    .on_networks(networks)
                    .in_book(book),
            );
            if let Some(shown) = &shown {
                shown.show(&list);
            }
            list
        },
        peers.stream,
        &*unable,
        read_info_guarded,
        incoming,
        take_incoming,
    )
    .await
    {
        (Some(((info, info_bytes), kept, opening)), rx, seen, peers, incoming) => {
            let opening_at = opening.iter().map(|(addr, _)| *addr).collect();
            ReadMetainfoResult::Found {
                opening_at,
                info,
                info_bytes,
                rx,
                seen,
                peers,
                kept,
                opening: Openings(
                    opening
                        .into_iter()
                        .map(|(addr, rest)| -> Opening {
                            Box::pin(async move { (addr, rest.await) })
                        })
                        .collect(),
                ),
                incoming: incoming
                    .zip(shown)
                    .map(|(rx, peers)| FetchIncoming { rx, peers }),
            }
        }
        (None, _, seen, _, _) => ReadMetainfoResult::ChannelClosed { seen },
    }
}

// `read`, a connection a peer opened, run on the thread its uTP stream
// runs on, if another; a connection kept goes on there.
async fn on_home(
    addr: PeerHandle,
    home: Option<tokio::runtime::Handle>,
    read: impl Future<Output = anyhow::Result<Fetched>> + Send + 'static,
) -> anyhow::Result<Fetched> {
    // A uTP stream runs on its own thread.
    let ret = match crate::spawn_utils::on_home_thread(home.as_ref(), read).await {
        Ok(ret) => ret,
        Err(e) => Err(TaskEnded(e).into()),
    }
    .with_context(|| format!("error reading metainfo from incoming {addr}"));
    ret.map(|fetched| {
        fetched.map_kept(|mut kept| {
            kept.home = home;
            kept
        })
    })
}

/// What a fetch that has its metadata answers a peer that connects to it
/// with, while it stays registered.
pub(crate) struct LateIncoming {
    pub incoming: FetchIncoming,
    pub peer_id: Id20,
    pub fetch: Arc<MetadataFetch>,
    /// The metadata's hashes, which a late connection answers to: the
    /// session hands it one that greets any hash the add's claim holds.
    pub info_hashes: crate::core::hash_id::InfoHashes,
    pub peer_opts: PeerConnectionOptions,
    pub connector: Arc<StreamConnector>,
    pub client_name_and_version: String,
}

/// Takes each connection a peer opens to a magnet whose metadata is in,
/// from `late` when it is given, into `kept`, as the fetch took the connections peers opened
/// to it: under the fetch's 128 connections, kept ones and those handshaking
/// together, one to an address, its peer on `peers`, each keeping its
/// frames within [`crate::read_buf::FRAME_RECORD_LIMIT`]. The fetch's
/// connections still `opening` go into `kept` too as their handshakes end.
/// Once `stop` is sent or dropped, takes no more, and ends once those it
/// took are kept or gone, giving back those still opening.
pub(crate) async fn keep_late_incoming(
    mut late: Option<LateIncoming>,
    peers: Arc<PeerStates>,
    kept: Arc<KeptWhileChecking>,
    mut stop: tokio::sync::oneshot::Receiver<()>,
    opening: Openings,
) -> Openings {
    let mut answering = FuturesUnordered::<Opening>::new();
    // Those still opening are apart: the stop gives them back rather than
    // waiting for them.
    let mut opening: FuturesUnordered<Opening> = opening.0.into_iter().collect();
    let mut stopping = false;
    let mut drained = late.is_none();
    loop {
        if stopping && drained && answering.is_empty() {
            return Openings(opening.into_iter().collect());
        }
        let (addr, answer) = tokio::select! {
            biased;
            _ = &mut stop, if !stopping => {
                stopping = true;
                if let Some(late) = late.as_mut() {
                    late.incoming.rx.close();
                }
                continue;
            }
            Some(answer) = answering.next(), if !answering.is_empty() => answer,
            Some(answer) = opening.next(), if !opening.is_empty() && !stopping => answer,
            handed = async {
                match late.as_mut() {
                    Some(late) => late.incoming.rx.recv().await,
                    None => None,
                }
            }, if !drained => {
                let (Some(handed), Some(late)) = (handed, late.as_ref()) else {
                    drained = true;
                    continue;
                };
                let IncomingForFetch { checked, slot, home, our_port, stats } = handed;
                let (addr, kind) = (checked.peer, checked.kind);
                if kept.len() + answering.len() + opening.len() >= MAX_METADATA_CONNECTIONS {
                    debug!(%addr, "the fetch holds as many connections as it may, refusing incoming peer");
                    stats.incoming.ended(kind, IncomingEnd::TorrentLimit);
                    continue;
                }
                let (tx, _rx) = crate::peer_connection::PeerTx::channel();
                match peers.add_for_fetch(&checked, tx, our_port) {
                    Ok(counters) => {
                        if checked.opened_by_peer { crate::torrent_state::utils::atomic_inc(&counters.incoming_connections); }
                    }
                    Err(refused) => {
                        let end = match refused {
                            IncomingRefused::AlreadyActive(already) => {
                                stats.incoming.already(kind, already);
                                IncomingEnd::AlreadyConnected
                            }
                            IncomingRefused::ListFull => IncomingEnd::TorrentLimit,
                            IncomingRefused::Banned => IncomingEnd::Banned,
                        };
                        debug!(%addr, ?end, "refusing incoming peer");
                        stats.incoming.ended(kind, end);
                        continue;
                    }
                }
                stats.incoming.ended(kind, IncomingEnd::Accepted);
                let read = peer_info_reader::keep_incoming_after(
                    checked,
                    peers.clone(),
                    late.peer_id,
                    late.fetch.clone(),
                    late.info_hashes,
                    Some(late.peer_opts),
                    BlockingSpawner::new(1),
                    late.connector.clone(),
                    late.client_name_and_version.clone(),
                    slot,
                )
                .instrument(debug_span!("keep_incoming_after", ?addr));
                answering.push(Box::pin(async move { (addr, on_home(addr, home, read).await) }));
                continue;
            }
        };
        match answer {
            Ok(Fetched::Kept(handed) | Fetched::Metadata(_, Some(handed))) => kept.add(handed),
            Ok(Fetched::Opening(rest)) => opening.push(Box::pin(async move { (addr, rest.await) })),
            Ok(Fetched::Metadata(_, None) | Fetched::Evicted | Fetched::LetGo) => {
                peers.close(addr, Instant::now(), false);
            }
            Err(e) => failed(&peers, addr, &e, &()),
        }
    }
}

/// The most connections a metadata fetch holds at once, those we open and
/// those peers open to us together.
const MAX_METADATA_CONNECTIONS: usize = 128;

/// The first answer `ask` gets from a peer on `list` or named by
/// `addrs_stream`, with the stream, every address it named, and the list as
/// the connections left it. The list is the torrent's: its peers' memory
/// carries on into the torrent's own connections (libtorrent
/// `torrent::set_metadata` keeps `m_peer_list`; a magnet's metadata comes
/// from the torrent's ordinary connections). A peer that does not answer is
/// a connection that closed, failed or not as [`crate::Error::is_failure`]
/// says: it is asked again when the list's reconnect time for it comes,
/// until it has failed too often, and sooner when a
/// tracker names it again (`peer_list`). `ask` is handed the list, so the
/// connection keeps the peer's memory there. Each peer that did not answer,
/// or that the list did not take, joins `unable`. None once the stream has
/// ended and no peer is left to ask.
#[cfg(test)]
async fn first_answer<A, T, P, F, Fut>(
    list: PeerList,
    order: ConnectOrder,
    addrs: A,
    unable: &impl Unable,
    ask: F,
) -> (Option<(T, Vec<P>)>, A, HashSet<SocketAddr>, PeerList)
where
    A: Stream<Item = (PeerHandle, PeerSourceFlag)> + Unpin,
    F: Fn(PeerHandle, &Arc<PeerStates>) -> Fut,
    Fut: Future<Output = anyhow::Result<Fetched<T, P>>>,
{
    let (found, addrs, seen, list, _) = first_answer_with(
        list,
        |list: PeerStates| Arc::new(list.ordering_connects_by(order)),
        addrs,
        unable,
        ask,
        None::<tokio::sync::mpsc::Receiver<()>>,
        |(), _: &Arc<PeerStates>| {
            None::<(
                PeerHandle,
                std::future::Pending<anyhow::Result<Fetched<T, P>>>,
            )>
        },
    )
    .await;
    (
        found.map(|(found, kept, _)| (found, kept)),
        addrs,
        seen,
        list,
    )
}

/// [`first_answer`], with the connections peers open to us, from
/// `incoming`, each joining as `take` lets it; `incoming` is given back.
/// The peers of `list` are kept as `kept` sets them up.
async fn first_answer_with<A, T, P, F, Fut, In, G, InFut>(
    list: PeerList,
    kept: impl FnOnce(PeerStates) -> Arc<PeerStates>,
    mut addrs: A,
    unable: &impl Unable,
    ask: F,
    mut incoming: Option<tokio::sync::mpsc::Receiver<In>>,
    take: G,
) -> (
    Option<(T, Vec<P>, Vec<FetchOpening<T, P>>)>,
    A,
    HashSet<SocketAddr>,
    PeerList,
    Option<tokio::sync::mpsc::Receiver<In>>,
)
where
    A: Stream<Item = (PeerHandle, PeerSourceFlag)> + Unpin,
    F: Fn(PeerHandle, &Arc<PeerStates>) -> Fut,
    Fut: Future<Output = anyhow::Result<Fetched<T, P>>>,
    G: Fn(In, &Arc<PeerStates>) -> Option<(PeerHandle, InFut)>,
    InFut: Future<Output = anyhow::Result<Fetched<T, P>>>,
{
    // No metadata yet, so no pieces to count availability over. Each answer
    // comes over a connection of its own, wherever its peer is.
    let peers = kept(
        PeerStates::founded_on(list, Default::default(), 0).allowing_multiple_connections_per_ip(
            Arc::new(std::sync::atomic::AtomicBool::new(true)),
        ),
    );
    let mut seen = HashSet::<SocketAddr>::new();
    let mut name = |peer: PeerHandle, source| {
        peers.add_peer(peer, source);
        // A peer with no address takes no part in the fetch's bookkeeping,
        // which is by address; the list did not take it.
        let Some(addr) = peer.addr() else {
            return;
        };
        seen.insert(addr);
        if peers.with_peer(peer, |_| ()).is_none() {
            unable.refused(peer);
        }
    };

    let mut asking = FuturesUnordered::new();
    let mut answering = FuturesUnordered::new();
    let mut addrs_completed = false;
    let mut kept = Vec::new();
    let mut opening = Vec::new();
    let found = loop {
        while let Some((addr, ..)) = peers.connect_next(Instant::now()) {
            let answer = ask(addr, &peers);
            asking.push(async move { (addr, answer.await) });
        }
        // A connection a peer opened ends the fetch no sooner than the
        // fetch's own sources do: the peer may never come again.
        if addrs_completed
            && asking.is_empty()
            && answering.is_empty()
            && peers.next_candidate(Instant::now()) == NextCandidate::None
        {
            break None;
        }

        let answer = tokio::select! {
            Some(answer) = asking.next(), if !asking.is_empty() => answer,
            Some(answer) = answering.next(), if !answering.is_empty() => answer,
            handed = async { incoming.as_mut()?.recv().await }, if incoming.is_some() => {
                match handed {
                    Some(handed) => {
                        if let Some((addr, answer)) = take(handed, &peers) {
                            answering.push(async move { (addr, answer.await) });
                        }
                    }
                    None => incoming = None,
                }
                continue;
            },
            next_addr = addrs.next(), if !addrs_completed => {
                match next_addr {
                    Some((addr, source)) => name(addr, source),
                    None => addrs_completed = true,
                }
                continue;
            },
            _ = peers.wait_for_candidate() => continue,
        };
        match answer {
            (_, Ok(Fetched::Metadata(found, handed))) => {
                kept.extend(handed);
                break Some(found);
            }
            (_, Ok(Fetched::Kept(handed))) => kept.push(handed),
            // Another connection's metadata ended the fetch first.
            (addr, Ok(Fetched::Opening(rest))) => opening.push((addr, rest)),
            // Closed with no failure of the peer's: to make room, or let go.
            (addr, Ok(Fetched::Evicted | Fetched::LetGo)) => {
                peers.close(addr, Instant::now(), false);
            }
            (addr, Err(e)) => failed(&peers, addr, &e, unable),
        }
    };
    // Every connection still open is handed over once its writer has sent
    // what it holds and its reader stands between frames, and its peer is
    // the torrent's, as libtorrent's metadata connections are the torrent's
    // own and carry on past `torrent::set_metadata`. One that cannot be
    // handed over ends here, and its peer goes to the torrent with no wait
    // to reconnect. A peer that connected to us is dialled where its
    // extended handshake said it listens. One still opening goes on apart,
    // not waited for here.
    if found.is_some() {
        let mut open = futures::stream::select(asking, answering);
        while let Some((addr, answer)) = open.next().await {
            match answer {
                Ok(Fetched::Metadata(_, handed)) => kept.extend(handed),
                Ok(Fetched::Kept(handed)) => kept.push(handed),
                Ok(Fetched::Opening(rest)) => opening.push((addr, rest)),
                Ok(Fetched::Evicted | Fetched::LetGo) => {}
                Err(e) => failed(&peers, addr, &e, unable),
            }
        }
    }
    (
        found.map(|found| (found, kept, opening)),
        addrs,
        seen,
        peers.idle_list(),
        incoming,
    )
}

// A connection that ended with `e`, counted against its peer as the
// torrent's own connections are (`crate::Error::fails`).
fn failed(peers: &PeerStates, addr: PeerHandle, e: &anyhow::Error, unable: &impl Unable) {
    debug!("{e:#}");
    let failed = e
        .downcast_ref::<crate::Error>()
        .is_none_or(|e| e.fails(addr));
    peers.close(addr, Instant::now(), failed);
    unable.failed(addr);
}

/// Where a fetch records the peers it finds unable to serve the metadata.
pub(crate) trait Unable {
    /// The list did not take `addr`.
    fn refused(&self, addr: PeerHandle) -> bool;
    /// A connection to `addr` ended without the metadata.
    fn failed(&self, addr: PeerHandle) -> bool;
}

impl Unable for MetadataFetch {
    fn refused(&self, addr: PeerHandle) -> bool {
        self.found_unable(addr)
    }

    fn failed(&self, addr: PeerHandle) -> bool {
        self.found_unable_by_failure(addr)
    }
}

/// Nowhere: the metadata is in, and no peer is found unable.
impl Unable for () {
    fn refused(&self, _: PeerHandle) -> bool {
        false
    }

    fn failed(&self, _: PeerHandle) -> bool {
        false
    }
}

/// A bare record, with no connections to weigh a failure against.
#[cfg(test)]
impl Unable for tokio::sync::watch::Sender<HashSet<SocketAddr>> {
    fn refused(&self, addr: PeerHandle) -> bool {
        addr.addr()
            .is_some_and(|addr| self.send_if_modified(|unable| unable.insert(addr)))
    }

    fn failed(&self, addr: PeerHandle) -> bool {
        self.refused(addr)
    }
}

/// The task a metadata connection ran on panicked, or its runtime ended.
#[derive(Debug, thiserror::Error)]
#[error("incoming metadata connection: {0}")]
struct TaskEnded(tokio::task::JoinError);

#[cfg(test)]
mod tests {
    use crate::core::hash_id::InfoHashes;
    use crate::core::peer_id::generate_peer_id;
    use crate::dht::{DhtBuilder, Id20};

    use super::*;
    use std::{
        str::FromStr,
        sync::{Arc, Once},
    };

    static LOG_INIT: Once = Once::new();

    fn init_logging() {
        #[allow(unused_must_use)]
        LOG_INIT.call_once(|| {
            // pretty_env_logger::try_init();
        })
    }

    use crate::torrent_state::live::peer::{MAX_FAILCOUNT, MIN_RECONNECT_TIME};
    use std::sync::Mutex;

    /// Asks a peer for metadata: records when, and answers once it has been
    /// asked `fails + 1` times.
    type Asked = Arc<Mutex<Vec<(SocketAddr, Instant)>>>;

    /// What an asked peer answers at once.
    type Answer = std::future::Ready<anyhow::Result<Fetched<SocketAddr, ()>>>;

    fn asker(fails: usize) -> (Asked, impl Fn(PeerHandle, &Arc<PeerStates>) -> Answer) {
        let asked = Arc::new(Mutex::new(Vec::new()));
        let log = asked.clone();
        let ask = move |addr: PeerHandle, _: &Arc<PeerStates>| {
            let addr = addr.addr().unwrap();
            let mut log = log.lock().unwrap();
            log.push((addr, Instant::now()));
            let times = log.iter().filter(|(a, _)| *a == addr).count();
            std::future::ready(if times > fails {
                Ok(Fetched::Metadata(addr, None))
            } else {
                Err(anyhow::anyhow!("{addr} sent no metadata"))
            })
        };
        (asked, ask)
    }

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, 1], port))
    }

    /// Where a fetch records the peers it found unable.
    fn unable() -> tokio::sync::watch::Sender<HashSet<SocketAddr>> {
        tokio::sync::watch::Sender::new(HashSet::new())
    }

    /// A list with `addrs` on it, as a torrent is added with.
    fn listing(addrs: impl IntoIterator<Item = SocketAddr>) -> PeerList {
        PeerList::resumed(addrs, &[], [])
    }

    #[tokio::test(start_paused = true)]
    async fn a_peer_that_sent_no_metadata_is_asked_again_once_its_reconnect_time_comes() {
        let (asked, ask) = asker(1);
        let (found, _, _, _) = first_answer(
            listing([addr(1)]),
            Default::default(),
            futures::stream::pending(),
            &unable(),
            ask,
        )
        .await;

        assert_eq!(found.map(|(found, _)| found), Some(addr(1)));
        let asked = asked.lock().unwrap();
        assert_eq!(asked.len(), 2);
        // libtorrent `peer_list`: (failcount + 1) reconnect times after the failure.
        assert!(asked[1].1 >= asked[0].1 + MIN_RECONNECT_TIME * 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_peer_that_sent_no_metadata_or_was_refused_by_the_list_is_found_unable() {
        let (_, ask) = asker(1);
        let banned = SocketAddr::from(([10, 0, 0, 9], 1));
        let unable = unable();
        let mut found_unable = unable.subscribe();
        let (tx, rx) = futures::channel::mpsc::unbounded();
        tx.unbounded_send((PeerHandle::from(banned), PeerSourceFlag::Tracker))
            .unwrap();
        let list = PeerList::resumed([addr(1)], &[], [crate::Ban::Address(banned.ip())]);
        let (found, _, _, _) = first_answer(list, Default::default(), rx, &unable, ask).await;

        assert_eq!(found.map(|(found, _)| found), Some(addr(1)));
        assert_eq!(
            *found_unable.borrow_and_update(),
            HashSet::from([banned, addr(1)])
        );
        drop(tx);
    }

    // A peer whose connection failed is found unable; a later connection to
    // the same address whose extended handshake names ut_metadata finds it
    // able again.
    #[tokio::test(start_paused = true)]
    async fn a_peer_found_unable_by_a_failed_connection_is_able_once_a_later_one_names_ut_metadata()
    {
        use crate::peer_info_reader::{
            MetadataFetch,
            tests::{metadata, names_ut_metadata},
        };
        let fetch = MetadataFetch::new(metadata(10).1, None);
        let mut found_unable = fetch.unable.subscribe();
        let asked = Arc::new(Mutex::new(Vec::new()));
        let ask = {
            let (fetch, asked) = (fetch.clone(), asked.clone());
            move |addr: PeerHandle, _: &Arc<PeerStates>| {
                let mut asked = asked.lock().unwrap();
                asked.push(fetch.unable.borrow().contains(&addr.addr().unwrap()));
                std::future::ready(if asked.len() == 1 {
                    Err(anyhow::anyhow!("{addr} closed"))
                } else {
                    names_ut_metadata(&fetch, addr.addr().unwrap());
                    Ok(Fetched::<_, ()>::Metadata(addr.addr().unwrap(), None))
                })
            }
        };
        let (found, _, _, _) = first_answer(
            listing([addr(1)]),
            Default::default(),
            futures::stream::pending(),
            &*fetch,
            ask,
        )
        .await;

        assert_eq!(found.map(|(found, _)| found), Some(addr(1)));
        // Unable when asked again, after the failure; able since.
        assert_eq!(*asked.lock().unwrap(), [false, true]);
        assert!(found_unable.has_changed().unwrap());
        assert!(found_unable.borrow_and_update().is_empty());
    }

    // The mark goes with the evidence in either order: a connection that
    // names ut_metadata withdraws an earlier failure's mark, and a stale
    // connection to the same address that fails while it stands marks
    // nothing. Once it no longer stands, a failure marks the address again.
    #[tokio::test]
    async fn a_stale_connection_that_fails_after_another_named_ut_metadata_marks_nothing() {
        use crate::peer_info_reader::{
            MetadataFetch,
            tests::{metadata, names_ut_metadata},
        };
        let fetch = MetadataFetch::new(metadata(10).1, None);
        let mut found_unable = fetch.unable.subscribe();

        // Fail, then name.
        assert!(Unable::failed(
            &*fetch,
            crate::peer_handle::PeerHandle::from(addr(1))
        ));
        assert_eq!(*found_unable.borrow_and_update(), HashSet::from([addr(1)]));
        let named = names_ut_metadata(&fetch, addr(1));
        assert!(found_unable.has_changed().unwrap());
        assert!(found_unable.borrow_and_update().is_empty());

        // Name, then a stale failure: nothing marked, nothing sent. Another
        // address is marked as before.
        assert!(!Unable::failed(
            &*fetch,
            crate::peer_handle::PeerHandle::from(addr(1))
        ));
        assert!(!found_unable.has_changed().unwrap());
        assert!(Unable::failed(
            &*fetch,
            crate::peer_handle::PeerHandle::from(addr(2))
        ));
        assert_eq!(*found_unable.borrow_and_update(), HashSet::from([addr(2)]));

        // The naming connection gone, a failure marks again.
        drop(named);
        assert!(Unable::failed(
            &*fetch,
            crate::peer_handle::PeerHandle::from(addr(1))
        ));
        assert_eq!(
            *found_unable.borrow_and_update(),
            HashSet::from([addr(1), addr(2)])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_peer_named_while_another_failed_is_asked_at_once() {
        let (asked, ask) = asker(1);
        let (tx, rx) = futures::channel::mpsc::unbounded();
        tx.unbounded_send((PeerHandle::from(addr(2)), PeerSourceFlag::Dht))
            .unwrap();
        let (found, _, seen, _) =
            first_answer(listing([addr(1)]), Default::default(), rx, &unable(), ask).await;

        assert_eq!(seen, HashSet::from([addr(2)]));
        let asked = asked.lock().unwrap();
        // The second peer is asked when it is named, before the first one's
        // reconnect time; both are asked again when theirs comes.
        assert_eq!(asked[0], (addr(1), asked[0].1));
        assert_eq!(asked[1], (addr(2), asked[0].1));
        assert!(
            asked[2..]
                .iter()
                .all(|(_, at)| *at >= asked[0].1 + MIN_RECONNECT_TIME * 2)
        );
        assert!(found.is_some_and(|(found, _)| asked[2..].iter().any(|(a, _)| *a == found)));
        drop(tx);
    }

    #[tokio::test(start_paused = true)]
    async fn no_metadata_once_every_peer_failed_too_often_and_no_more_are_named() {
        let (asked, ask) = asker(usize::MAX);
        let (found, _, _, _) = first_answer(
            listing([addr(1), addr(2)]),
            Default::default(),
            futures::stream::empty(),
            &unable(),
            ask,
        )
        .await;

        assert!(found.is_none());
        let asked = asked.lock().unwrap();
        for peer in [addr(1), addr(2)] {
            let times = asked.iter().filter(|(a, _)| *a == peer).count();
            assert_eq!(times, MAX_FAILCOUNT as usize, "{peer}: {asked:?}");
        }
    }

    // libtorrent `torrent::set_metadata`: the connections that brought the
    // metadata are the torrent's own and carry on, so the torrent has the
    // peers they reached at once, the one that answered and one still
    // asking alike, when their connections cannot be handed over.
    #[tokio::test(start_paused = true)]
    async fn the_peers_still_connected_when_the_metadata_comes_are_due_at_once() {
        // At two hosts: the torrent's list keeps one connection per address.
        let (answers, asking) = (
            SocketAddr::from(([10, 0, 0, 1], 1)),
            SocketAddr::from(([10, 0, 0, 2], 1)),
        );
        let finished = tokio::sync::watch::Sender::new(false);
        let ask = |peer: PeerHandle, _: &Arc<PeerStates>| {
            let peer = peer.addr().unwrap();
            let mut finish = finished.subscribe();
            let finished = finished.clone();
            async move {
                if peer == answers {
                    finished.send_replace(true);
                    Ok(Fetched::<_, ()>::Metadata(peer, None))
                } else {
                    let _ = finish.wait_for(|finished| *finished).await;
                    Ok(Fetched::LetGo)
                }
            }
        };
        let (found, _, _, list) = first_answer(
            listing([answers, asking]),
            Default::default(),
            futures::stream::pending(),
            &unable(),
            ask,
        )
        .await;
        assert_eq!(found.map(|(found, _)| found), Some(answers));

        let next = PeerStates::founded_on(list, Default::default(), 0);
        let now = Instant::now();
        let due = HashSet::from_iter(
            std::iter::from_fn(|| next.connect_next(now)).filter_map(|(peer, ..)| peer.addr()),
        );
        assert_eq!(due, HashSet::from([answers, asking]));
    }

    #[tokio::test]
    #[ignore]
    async fn read_metainfo_from_dht() {
        init_logging();

        let info_hash = Id20::from_str("cab507494d02ebb1178b38f2e9d7be299c86b862").unwrap();
        let dht = DhtBuilder::with_config(crate::dht::DhtConfig {
            sockets: Some(crate::test_support::socket_factory()),
            ..Default::default()
        })
        .await
        .unwrap();

        let peer_rx = dht
            .get_peers(info_hash, None)
            .map(|addr| (PeerHandle::from(addr), PeerSourceFlag::Dht));
        let peer_id = generate_peer_id(b"-xx1234-");
        match read_metainfo_from_peer_receiver(
            peer_id,
            MetadataFetch::new(
                InfoHashes {
                    v1: Some(info_hash),
                    v2: None,
                },
                None,
            ),
            MetadataPeers {
                list: PeerList::default(),
                stream: peer_rx,
                order: Default::default(),
                networks: crate::session::Networks::PUBLIC,
                book: Arc::new(crate::peer_book::PeerBook::new(
                    crate::peer_book::PEER_BOOK_LIMIT,
                )),
                incoming: None,
                slots: crate::test_support::slots(),
            },
            None,
            Arc::new(
                StreamConnector::new(crate::stream_connect::StreamConnectorArgs::over(
                    crate::test_support::socket_factory(),
                ))
                .await
                .unwrap(),
            ),
            crate::client_name_and_version().to_owned(),
        )
        .await
        {
            ReadMetainfoResult::Found { info, .. } => dbg!(info),
            ReadMetainfoResult::ChannelClosed { .. } => todo!("should not have happened"),
        };
    }
}
