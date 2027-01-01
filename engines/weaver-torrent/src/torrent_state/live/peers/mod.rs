// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use crate::peer_handle::{Candidate, Network, TrackerPeerId};
use crate::session::Networks;
use std::{
    cmp::Reverse,
    collections::{BTreeSet, HashMap, HashSet},
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};

use crate::core::{hash_id::Id20, lengths::ValidPieceIndex};
use dashmap::DashMap;
use indexmap::IndexSet;
use parking_lot::{Mutex, RwLock};
use tokio::{sync::Notify, time::Instant};
use tracing::warn;

use crate::{
    mse::Encryption,
    peer_book::{BookEntry, DestHash, Endpoint, PeerBook},
    peer_connection::DEFAULT_HANDSHAKE_TIMEOUT,
    peer_protocol::extended::ut_pex::PEX_ENCRYPTION,
    stream_connect::ConnectionKind,
    torrent_state::utils::{TimedExistence, atomic_inc},
    type_aliases::{BF, PeerHandle, PeerSourceFlag},
};

use self::{
    availability::Availability,
    connect_order::ConnectOrder,
    index::{Basis, ConnectKey, Indexed, PeerIndex},
    stats::{AggregatePeerStats, AggregatePeerStatsAtomic},
};

use self::bans::Bans;
pub use self::bans::{Ban, MAX_OPERATOR_BANS, MAX_OWN_BANS, TooManyBans, operator_room};

use super::smart_ban::{SentBlock, SmartBan};
use crate::session_stats::incoming::{Already, Held};

use super::peer::{
    ConnectionNo, Counted, IncomingConnectionResult, LivePeerState, Peer, PeerRx, PeerState, PeerTx,
    listen_address, stats::atomic::PeerCountersAtomic,
};

pub mod availability;
mod bans;
pub(crate) mod connect_order;
pub(crate) mod holepunch;
pub(crate) mod index;
mod networks;
pub mod stats;
mod super_seed;

// The most peers one torrent's peer list holds (libtorrent
// `max_peerlist_size`). libtorrent's default is 3000; Weaver holds 5000.
pub(crate) const MAX_PEERLIST_SIZE: usize = 5000;
// libtorrent `peer_list::erase_peers`'s low watermark: once the list holds
// this many, choosing whom to connect to weeds it to fewer
// (`peer_list::find_connect_candidates`).
const PEERLIST_LOW_WATERMARK: usize = MAX_PEERLIST_SIZE * 95 / 100;
// libtorrent `max_paused_peerlist_size`: the most peers a paused torrent's
// peer list holds.
pub(crate) const MAX_PAUSED_PEERLIST_SIZE: usize = 1000;

/// Where a peer stands when the list must forget one; the lowest goes first
/// (libtorrent `peer_list::is_erase_candidate`, then `compare_peer_erase`):
/// an erase candidate, a peer with no connection that is no connect
/// candidate and has failed or was named by resume data alone; then the
/// most failures in a row; then one resume data alone named; then one we
/// cannot connect to; then the least trusted (peer_list.cpp:88-108,
/// 354-364, v2.0.15).
type EraseRank = (bool, Reverse<u32>, bool, bool, i8);

fn erase_rank(peer: &Peer) -> EraseRank {
    let failcount = peer.failcount();
    let resume_data_only = peer.sources() == PeerSourceFlag::ResumeData.into();
    let erase_candidate = peer.connected_out().is_none()
        && !peer.is_connect_candidate()
        && (failcount > 0 || resume_data_only);
    (
        !erase_candidate,
        Reverse(failcount),
        !resume_data_only,
        peer.listens_where_listed(),
        peer.trust().points(),
    )
}

pub(crate) struct PeerStates {
    pub session_stats: Arc<AggregatePeerStatsAtomic>,

    // The run's own counters, which its torrent's gauges read too.
    pub stats: Arc<AggregatePeerStatsAtomic>,
    pub states: DashMap<PeerHandle, Peer>,

    // How many live peers have each piece, kept with the bitfields above.
    pub availability: Availability,
    total_pieces: u32,

    // Held while a peer joins, so the list never grows past MAX_PEERLIST_SIZE,
    // and while an address is banned, so no peer at it joins meanwhile.
    // Held too while an entry moves to where its peer listens, which takes
    // it out of `states` and puts it back: a reader that decides from the
    // list takes it ([`Self::deciding`]), so it never sees a move half done.
    // A reader that only shows the list does not.
    admission: Mutex<()>,
    #[cfg(test)]
    pub(crate) seams: MoveSeams,
    // What was banned: for sending bad data, or by the operator. An
    // operator's ban, and one for bad data made while peers at one address
    // share one entry (`allow_multiple_connections_per_ip` off), covers the
    // address; one for bad data made while they do not, the endpoint of
    // the peer's entry, read as [`Ban::covers`] says. Taken last, after any
    // other lock.
    banned: RwLock<Bans>,
    // Wakes the connect loop when a connect candidate appears or may come due
    // sooner.
    candidates_changed: Notify,
    // Wakes the run's rate-tick join each time a peer goes live, so a run
    // with no connection costs the session's rate tick nothing.
    pub(crate) went_live: Arc<Notify>,
    // Wakes every test waiting for a peer to come live.
    #[cfg(test)]
    pub(crate) live_changed: Notify,
    // Held while a piece is handed to a peer to super-seed, so two peers
    // are not handed one piece at once, and while super-seeding is turned
    // on or off, so no piece is handed after it ends.
    super_seeding: Mutex<()>,
    // How many of `states` are web seeds, which are not on the peer list:
    // libtorrent keeps a web seed's peer in its `web_seed_t`, so it counts
    // against no `max_peerlist_size`.
    web_seeds: AtomicUsize,
    // How many dials to swarm peers are under way: peers connecting that are
    // not web seeds. An incoming connection joins live, never connecting.
    dialling: AtomicUsize,
    // Whether peers at one address may each have a connection (libtorrent
    // `allow_multiple_connections_per_ip`, off by default). The session's
    // setting, read at each judgment as libtorrent reads it into each
    // `torrent::get_peer_list_state`, so a change holds at once.
    allow_multiple_connections_per_ip: Arc<AtomicBool>,
    // Whether we were finished when the list last looked: a peer known to
    // only upload is then no connect candidate, however it comes to be
    // idle (libtorrent `peer_list::m_finished`, which
    // `is_connect_candidate` reads).
    finished: AtomicBool,
    // What the peers sent of the pieces that failed. A record names a peer
    // on the list: it leaves with the peer (libtorrent `torrent::peers_erased`
    // tells `smart_ban_plugin::on_erase_peers`), goes with the list
    // (`on_clear_peers`), and crosses a pause with it in [`PeerList`]. Never
    // taken while an entry of `states` is held.
    smart_ban: Mutex<SmartBan>,
    // The connect candidates in the order they are connected to and by when
    // they are due, the peers with a connection by host, and the peers in
    // the order the list forgets them (see [`index`]): kept as each peer is
    // counted in and out and as anything its keys read changes
    // ([`Self::reindex`]), so a connect judgment or an eviction reads a few
    // entries, not the list. Taken while an entry of `states` is held, never
    // the other way: a judgment lets it go before it takes the entry of the
    // peer it chose.
    index: Mutex<PeerIndex>,
    // The peers in `states` that are live, web seeds too: kept as each peer
    // is counted in and out, so the work done for every connection each
    // tick, piece or round visits the connections alone, as libtorrent's
    // tick walks `torrent::m_connections`, not its peer list
    // (`torrent::second_tick`). Taken while an entry of `states` is held,
    // never the other way.
    live: Mutex<IndexSet<PeerHandle>>,
    // The live peers an I2P PEX message names ([`Self::i2p_pex_listed`]),
    // in the order they came to be named: kept as each goes live, names
    // its listen port, or leaves, so a connection's first message reads
    // the peers it sends and no other. Taken while an entry of `states` is
    // held, never the other way.
    i2p_listed: Mutex<IndexSet<PeerHandle>>,
    // The connection that holds each peer id a handshake sent, so one
    // client reached at two addresses keeps one connection (libtorrent
    // `allow_multiple_connections_per_pid` off): claimed at the handshake
    // ([`Self::claim_peer_id`]) and let go as that connection leaves the
    // live state, so a handshake looks up one id, never the list. Taken
    // while an entry of `states` is held, never the other way.
    peer_ids: Mutex<HashMap<Id20, PeerHandle>>,
    // The connections numbered so far ([`ConnectionNo`]).
    connections_made: AtomicU64,
    // Rings after a link to an I2P peer replaced the one it had
    // ([`Self::replaced`]), so the replaced link's task ends at once.
    links_replaced: Notify,
    // Bumped by every change that can alter what [`Self::pex_listed`]
    // returns: a peer going live or leaving it, and a live peer's listen
    // address or advertised PEX flags changing. Each bump comes while the
    // changed entry of `states` is held, or after the change.
    pex_version: AtomicU64,
    // Wakes each connection's I2P PEX sender waiting for a second peer as
    // `pex_version` moves on.
    pub(crate) pex_moved: Notify,
    // The peers our PEX messages list, built at the version it holds, and
    // shared by every connection's message until the version moves on.
    // Never taken while an entry of `states` is held.
    pex_cache: Mutex<Option<(u64, PexListed)>>,
    // Whether the peers neither a tracker nor the operator named are still
    // to leave the list once a tracker answers; see
    // [`PeerList::taking_trackers_alone`].
    untracked_owed: AtomicBool,
    // The peers asked to close because neither a tracker nor the operator
    // named them: each leaves the list when its connection has closed.
    // Held for no longer than a look or a change, never while an entry of
    // `states` is held.
    untracked_leaving: Mutex<HashSet<PeerHandle>>,
    // What connect candidates are ordered by beyond the peers themselves;
    // see [`Self::connect_next`].
    connect_order: ConnectOrder,
    // The torrent's row of the networks table: [`Self::admit`] takes no
    // peer of a kind it does not hold. Moved only onto I2P (`networks.rs`).
    networks: Mutex<Networks>,
    // The session's book, which a hostless peer is held in while the list
    // has it; None takes no hostless peer.
    book: Option<Arc<PeerBook>>,
    // The peers never connected to that the last saved list picked; see
    // [`ResumePicks`].
    resume_picks: ResumePicks,
}

/// Where a test holds a move of an entry, and learns that a reader waits
/// for one.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct MoveSeams {
    /// Runs while a moving entry is out of the table, before it is back.
    pub(crate) in_move: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Runs as a deciding reader finds the admission lock held, before it
    /// waits for it.
    pub(crate) reader_waits: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

/// The peers our PEX messages list, each where it listens, with what the
/// message says of it; see [`PeerStates::pex_listed`].
pub(crate) type PexListed = Arc<HashMap<SocketAddr, u8>>;

/// The peer list as a pause leaves it: every peer on it, idle, the banned
/// addresses, and the smart-ban records of its peers. The next run's list
/// is founded on it, so bans, trust, failures and records outlive a pause,
/// as libtorrent keeps `torrent::m_peer_list` across one, and the smart-ban
/// plugin's `m_block_hashes` with the torrent (`torrent::do_pause` only
/// disconnects).
#[derive(Debug, Default)]
pub(crate) struct PeerList {
    peers: Vec<Peer>,
    banned: Bans,
    smart_ban: SmartBan,
    // See [`Self::taking_trackers_alone`].
    untracked_owed: bool,
    // How many peers [`Self::taking_trackers_alone`] dropped; the run
    // founded on the list counts them.
    untracked_dropped: u32,
    // See [`ResumePicks`]; they cross a pause with the list.
    resume_picks: ResumePicks,
}

impl PeerList {
    /// The list a torrent is added with: a connect candidate at each of
    /// `peers` no ban covers by its endpoint, and `banned` banned (libtorrent
    /// `torrent::read_resume_data`, which adds each of `peers` with
    /// `peer_list::add_peer` and bans each of `banned_peers` with
    /// `peer_list::ban_peer`). Of `peers`, those in `found` a save had
    /// found by the DHT, local discovery or peer exchange alone, and they
    /// stay so. The peers are on the list before the torrent first runs, so
    /// a restart saves them again until it does.
    pub fn resumed(
        peers: impl IntoIterator<Item = SocketAddr>,
        found: &[SocketAddr],
        banned: impl IntoIterator<Item = Ban>,
    ) -> Self {
        let banned: Bans = banned.into_iter().collect();
        let found: HashSet<SocketAddr> = found.iter().copied().collect();
        let mut seen = HashSet::new();
        let peers = peers
            .into_iter()
            .filter(|addr| !banned.covers(*addr, true) && seen.insert(*addr))
            .map(|addr| Peer::resumed(addr, found.contains(&addr)))
            .collect();
        Self {
            peers,
            banned,
            ..Default::default()
        }
    }

    /// The peers and bans a restart is to begin with; see [`ResumePeers`].
    pub fn resume_peers(&self) -> ResumePeers {
        ResumePeers::of(
            self.peers.iter().filter_map(resume_entry),
            &self.banned,
            &mut self.resume_picks.0.lock(),
        )
    }

    /// The peers of `late`, a later list of the same torrent's peers, join
    /// this one by address: a peer listed here takes in its later entry
    /// ([`Peer::absorb`]) and, with no address to connect to yet, the one
    /// the later entry learned; a peer new to the list joins it while it
    /// holds fewer than [`MAX_PAUSED_PEERLIST_SIZE`]. The bans of `late`
    /// join this list's, and a peer listed here that a ban made there
    /// covers by its endpoint leaves; one a ban on either covers stays off.
    /// A private torrent's list owes its untracked peers while either list
    /// does.
    pub(crate) fn join(&mut self, late: PeerList) {
        let PeerList {
            peers: late_peers,
            banned: late_banned,
            untracked_owed,
            ..
        } = late;
        self.untracked_owed |= untracked_owed;
        let newly_banned: Bans = late_banned
            .into_iter()
            .filter(|ban| self.banned.insert(*ban))
            .collect();
        if newly_banned != Bans::default() {
            let smart_ban = &mut self.smart_ban;
            self.peers.retain(|peer| {
                let kept = !peer
                    .addr
                    .addr()
                    .is_some_and(|addr| newly_banned.covers(addr, true));
                if !kept {
                    smart_ban.forget(peer.addr);
                }
                kept
            });
        }
        let mut at: HashMap<PeerHandle, usize> = self
            .peers
            .iter()
            .enumerate()
            .map(|(i, peer)| (peer.addr, i))
            .collect();
        for peer in late_peers {
            if peer
                .addr
                .addr()
                .is_some_and(|addr| self.banned.covers(addr, true))
            {
                continue;
            }
            match at.get(&peer.addr) {
                Some(&i) => {
                    let listed = &mut self.peers[i];
                    listed.absorb(&peer);
                    if listed.outgoing_address.is_none() {
                        listed.outgoing_address = peer.outgoing_address;
                    }
                }
                None if self.peers.len() < MAX_PAUSED_PEERLIST_SIZE => {
                    at.insert(peer.addr, self.peers.len());
                    self.peers.push(peer);
                }
                None => {}
            }
        }
    }

    /// The peer listed at `from`, connected from there, said it listens at
    /// `listen`: a save names it there, and a run founded on the list dials
    /// it there, as [`PeerStates::listens_at`] gives a live entry its
    /// address (libtorrent `peer_list::update_peer_port`). A peer not on the
    /// list is not added.
    pub(crate) fn listens_at(&mut self, from: SocketAddr, listen: SocketAddr) {
        let from = PeerHandle::from(from);
        if let Some(peer) = self.peers.iter_mut().find(|peer| peer.addr == from) {
            peer.outgoing_address = Some(listen);
        }
    }

    /// `senders` sent the blocks of a piece that passed its check and was
    /// written after their run ended: each earns a point and leaves parole,
    /// as [`PeerStates::for_senders`] credits a live one. A sender listed
    /// elsewhere since is the one peer at its address, when `one_per_ip`
    /// holds.
    pub(crate) fn piece_passed(&mut self, senders: &BTreeSet<PeerHandle>, one_per_ip: bool) {
        let mut gone: HashSet<PeerHandle> = senders
            .iter()
            .copied()
            .filter(|sender| one_per_ip && sender.ip().is_some())
            .collect();
        for peer in &self.peers {
            gone.remove(&peer.addr);
        }
        let ips: HashSet<IpAddr> = gone.iter().filter_map(|sender| sender.ip()).collect();
        // The one peer at each such address, or none when there are several.
        let mut at: HashMap<IpAddr, Option<PeerHandle>> = HashMap::new();
        for peer in &self.peers {
            if let Some(ip) = peer.addr.ip().filter(|ip| ips.contains(ip)) {
                at.entry(ip)
                    .and_modify(|one| *one = None)
                    .or_insert(Some(peer.addr));
            }
        }
        let moved: HashSet<PeerHandle> = at.into_values().flatten().collect();
        for peer in &mut self.peers {
            if senders.contains(&peer.addr) || moved.contains(&peer.addr) {
                peer.credited();
            }
        }
    }

    /// Bans `ip` for the operator on a list no run holds: a peer at it
    /// rejoins the next run as no connect candidate, and is saved as its
    /// ban (libtorrent `peer_list::ban_peer`).
    pub fn ban(&mut self, ip: IpAddr) {
        self.banned.insert(Ban::Operator(ip));
    }

    /// Whether the operator may ban `ips` on the list too.
    pub(crate) fn operator_room(&self, ips: &[IpAddr]) -> Result<(), TooManyBans> {
        self.banned.operator_room(ips)
    }

    // Each peer that said it listens at another port of its address is
    // listed there, taken in by a peer already listed there
    // ([`Peer::absorb`]); see [`PeerStates::settle_where_it_listens`].
    fn listed_where_they_listen(mut self) -> Self {
        let (moving, staying): (Vec<Peer>, Vec<Peer>) = std::mem::take(&mut self.peers)
            .into_iter()
            .partition(|peer| peer.moves_to().is_some());
        let mut at: HashMap<PeerHandle, usize> = staying
            .iter()
            .enumerate()
            .map(|(i, peer)| (peer.addr, i))
            .collect();
        self.peers = staying;
        for mut peer in moving {
            let Some(to) = peer.moves_to() else {
                continue;
            };
            self.smart_ban.moved(peer.addr, to);
            match at.get(&to) {
                Some(&i) => self.peers[i].absorb(&peer),
                None => {
                    peer.listed_at(to);
                    at.insert(to, self.peers.len());
                    self.peers.push(peer);
                }
            }
        }
        self
    }

    /// The peers at `opening`, a connection to each still opening, wait to
    /// be dialled again as though that connection had closed `now`: the
    /// torrent takes the connection once it opens rather than dialling a
    /// second one (libtorrent keeps a half-open connection on its
    /// `torrent_peer`, which is no connect candidate while it has one, and a
    /// close starts its wait to reconnect).
    pub(crate) fn opening(mut self, opening: &[PeerHandle], now: Instant) -> Self {
        if !opening.is_empty() {
            for peer in &mut self.peers {
                if opening.contains(&peer.addr) {
                    peer.opening_at(now);
                }
            }
        }
        self
    }

    /// The peers a tracker or the operator named.
    pub(crate) fn tracker_or_operator_named(&self) -> std::collections::HashSet<PeerHandle> {
        self.peers
            .iter()
            .filter(|peer| peer.tracker_or_operator_named())
            .map(|peer| peer.addr)
            .collect()
    }

    /// Whether the list holds no peer.
    pub(crate) fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }

    /// The list of a private torrent whose metadata a magnet's fetch found:
    /// its peers that only the DHT, local discovery or peer exchange named
    /// leave it once a tracker has answered an announce of the torrent, at
    /// once when one already has, else when the first does. Until then they
    /// stay, so a torrent whose trackers never answer still downloads from
    /// them. A peer that connected to us stays, as libtorrent's
    /// `torrent::attach_peer` takes a private torrent's incoming peers.
    /// Once they have left, the list owes none.
    pub fn taking_trackers_alone(mut self, answered: bool) -> Self {
        if !answered {
            self.untracked_owed = true;
            return self;
        }
        self.untracked_owed = false;
        let smart_ban = &mut self.smart_ban;
        let dropped = &mut self.untracked_dropped;
        self.peers.retain(|peer| {
            let kept = !peer.found_elsewhere();
            if !kept {
                smart_ban.forget(peer.addr);
                *dropped = dropped.saturating_add(1);
            }
            kept
        });
        self
    }

    /// The list of a private torrent restarted from a save: when the save
    /// held peers found elsewhere, which a private torrent keeps only while
    /// no tracker has answered, the list owes them again, as
    /// [`Self::taking_trackers_alone`] with no answer yet.
    pub fn owing_found(self) -> Self {
        if self.peers.iter().any(Peer::found_elsewhere) {
            self.taking_trackers_alone(false)
        } else {
            self
        }
    }

    /// Whether the peers no tracker named are still to leave once a tracker
    /// answers; see [`Self::taking_trackers_alone`].
    #[cfg(test)]
    pub(crate) fn owes_untracked(&self) -> bool {
        self.untracked_owed
    }

    /// The addresses of the peers on the list.
    #[cfg(test)]
    pub(crate) fn addrs(&self) -> Vec<SocketAddr> {
        self.peers
            .iter()
            .filter_map(|peer| peer.addr.addr())
            .collect()
    }
}

// libtorrent `torrent::write_resume_data`: the peers we were never connected
// to fill the saved list up to this many.
pub(crate) const RESUME_PEERS: usize = 100;

// The peers never connected to that the last saved list picked, where we
// connect to each, at most [`RESUME_PEERS`]. The next list keeps each one
// still listed and still never connected to, and picks at random only to
// fill the room left, so a list that did not change saves the same peers
// and the saved value is not written again for a new draw. Weaver's own
// saved state: no tracker or peer sees it.
#[derive(Debug, Default)]
struct ResumePicks(Mutex<Vec<SocketAddr>>);

/// The peers and bans a restart begins with (libtorrent
/// `add_torrent_params::peers` and `banned_peers`, which
/// `torrent::write_resume_data` writes). The peers come back as the
/// torrent's initial peers, the bans as its bans
/// (`AddTorrentOptions::initial_peers` and `banned_peers`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResumePeers {
    /// Where to connect to each peer, those we were connected to first.
    pub peers: Vec<SocketAddr>,
    /// The bans, each as what it is, in order.
    pub banned: Vec<Ban>,
    /// Of `peers`, those only the DHT, local discovery or peer exchange
    /// named, and, while the list owed its untracked peers
    /// ([`PeerList::taking_trackers_alone`]), every one no tracker or the
    /// operator named, in the order of `peers`. A restart adds them marked so
    /// (`AddTorrentOptions::found_peers`), so a private torrent's leave once
    /// a tracker answers, as they would have before the restart.
    pub found: Vec<SocketAddr>,
}

// What a saved list needs of a peer: where it is listed, where we can
// connect to it when we can, whether we were ever connected to it, and
// whether it was found elsewhere (`Peer::found_elsewhere`), which a list
// that `owed` its untracked peers owes again after a restart
// (`PeerList::owing_found`); or None when it is not to be
// saved: we cannot connect to it (not `connectable`), its last connection
// failed (`failcount`), or it sent bad data (`trust_points` below zero).
// None for a peer at no address, which is on no list.
type ResumeEntry = (SocketAddr, Option<(SocketAddr, bool, bool)>);

fn resume_entry(peer: &Peer) -> Option<ResumeEntry> {
    if !peer.addr.is_saved() {
        return None;
    }
    let failcount = peer.failcount();
    let saved = peer
        .outgoing_address
        .filter(|_| failcount == 0 && peer.trust().points() >= 0)
        .map(|addr| {
            (
                addr,
                peer.ever_closed() || peer.connected_out().is_some(),
                peer.found_elsewhere(),
            )
        });
    Some((peer.addr.addr()?, saved))
}

impl ResumePeers {
    /// Bans `ban` on a saved list: the peers it covers by its endpoint
    /// leave it, and it joins the rest as [`Bans`] holds them: an address
    /// ban takes in the bans it covers, and past [`bans::MAX_OWN_BANS`] the
    /// oldest the torrent made is forgotten (libtorrent
    /// `torrent::write_resume_data` saves a banned peer as its ban).
    pub fn ban(&mut self, ban: impl Into<Ban>) {
        self.ban_all([ban.into()]);
    }

    /// Bans each of `bans` on a saved list, as [`ResumePeers::ban`] bans
    /// one, the set built once.
    pub fn ban_all(&mut self, bans: impl IntoIterator<Item = Ban>) {
        let mut held: Bans = self.banned.iter().copied().collect();
        let mut added = Bans::default();
        let mut changed = false;
        for ban in bans {
            changed |= held.insert(ban);
            added.insert(ban);
        }
        // The peers a ban given covers by its endpoint leave the list.
        self.peers.retain(|addr| !added.covers(*addr, true));
        self.found.retain(|addr| !added.covers(*addr, true));
        if changed {
            self.banned = held.held();
        }
    }

    /// The peers the list saves at most: every peer its peer list holds
    /// (libtorrent `max_peerlist_size`).
    pub const MAX_PEERS: usize = MAX_PEERLIST_SIZE;

    // libtorrent `torrent::write_resume_data`: a banned peer is saved as
    // its ban; every other peer to be saved that we were connected to is;
    // and of those we never were, until [`RESUME_PEERS`] are saved in all,
    // those `picks` holds from the last list that are still to be saved
    // and never connected to, then of the first [`RESUME_PEERS`] others,
    // at random (libtorrent draws them all anew each time). `picks` is
    // left holding this list's. A peer is banned when a ban covers where
    // it is listed or where it listens by its endpoint, as the flag sits on
    // its own entry ([`PeerStates::is_entry_banned`]).
    fn of(
        entries: impl Iterator<Item = ResumeEntry>,
        banned: &Bans,
        picks: &mut Vec<SocketAddr>,
    ) -> Self {
        let last: HashSet<SocketAddr> = picks.drain(..).collect();
        let mut saved = Vec::new();
        let mut kept = Vec::new();
        let mut never = Vec::new();
        for (listed, entry) in entries {
            match entry {
                _ if banned.covers(listed, true) => {}
                Some((addr, ..)) if banned.covers(addr, true) => {}
                Some((addr, true, found)) => saved.push((addr, found)),
                Some((addr, false, found)) if last.contains(&addr) => kept.push((addr, found)),
                Some((addr, false, found)) if never.len() < RESUME_PEERS => {
                    never.push((addr, found));
                }
                Some(_) | None => {}
            }
        }
        let room = RESUME_PEERS.saturating_sub(saved.len());
        kept.truncate(room);
        rand::seq::SliceRandom::shuffle(never.as_mut_slice(), &mut crate::random::system());
        let left = room - kept.len();
        kept.extend(never.into_iter().take(left));
        picks.extend(kept.iter().map(|(addr, _)| *addr));
        saved.extend(kept);
        let found = saved
            .iter()
            .filter(|(_, found)| *found)
            .map(|(addr, _)| *addr)
            .collect();
        let peers = saved.into_iter().map(|(addr, _)| addr).collect();
        Self {
            peers,
            banned: banned.held(),
            found,
        }
    }
}

/// Whom the list may forget to make room (libtorrent `peer_list::erase_peers`
/// and its `force_erase` flag). A connected peer is never forgotten.
#[derive(Clone, Copy)]
enum Displace {
    /// Only erase candidates: a peer someone named is worth no more than one
    /// we hold that never failed.
    EraseCandidates,
    /// Any peer we are not connected to, erase candidates first: a peer that
    /// connected to us outranks them.
    AnyIdle,
}

impl Displace {
    fn allows(self, (kept, ..): &EraseRank) -> bool {
        match self {
            Displace::EraseCandidates => !kept,
            Displace::AnyIdle => true,
        }
    }
}

enum Admitted<R> {
    Known(R),
    New(Arc<PeerCountersAtomic>),
    Refused,
    Banned,
    Duplicate(Already),
}

/// When the connect loop may next connect to someone.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NextCandidate {
    Due,
    At(Instant),
    None,
}

/// What a HAVE told us that we did not know.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Have {
    /// The peer already had the piece.
    Known,
    /// The peer already had the piece, and had refused it to us.
    Reoffered,
    /// The peer has a piece it did not have.
    Gained,
    /// The peer has a piece it did not have, and now has them all.
    Completed,
}

/// What a connection's handshake leaves of it when another connection holds
/// the peer id it sent; see [`PeerStates::claim_peer_id`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PeerIdClaim {
    /// The connection holds the id, and no other did.
    Held,
    /// The connection holds the id; the one at this address held it, and
    /// is to close.
    TakenFrom(PeerHandle),
    /// Another connection holds the id: this one is to close.
    Refused,
}

/// A connection the torrent took: the peer's counters, the connection's
/// number, and the connection it replaced at the peer, open or opening,
/// which is to be closed and cleared.
#[derive(Debug)]
pub(crate) struct Attached {
    pub counters: Arc<PeerCountersAtomic>,
    pub connection: ConnectionNo,
    pub replaced: Option<PeerState>,
}

/// How a second link to an I2P peer settles against the one it has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SecondLink {
    /// The new link is closed; the one the peer has stays.
    Refused,
    /// The new link stays; the one the peer had is closed.
    Replaces,
}

// How an incoming link to a peer that has one is taken.
#[derive(Debug, Clone, Copy)]
enum SecondLinks {
    // Refused, whatever the network.
    Refused,
    // On I2P, settled as [`second_i2p_link`] says, with our destination's
    // hash now, None while we have none.
    Settled(Option<DestHash>),
    // No redial and no replacement by address. Peer ids settle duplicates.
    DataChannel { ours: bool },
}

/// How long after it goes live a dial of ours to an I2P peer still settles
/// against that peer's own ([`second_i2p_link`]): the time a link over I2P
/// has to finish its handshake, within which one the peer opened before it
/// took ours is handled or given up.
pub(crate) fn i2p_dial_settles() -> std::time::Duration {
    ConnectionKind::I2p
        .capabilities()
        .handshake_timeout(DEFAULT_HANDSHAKE_TIMEOUT)
}

/// The destinations a second link to an I2P peer is settled by: ours, and
/// the peer's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct I2pEnds {
    pub ours: DestHash,
    pub theirs: DestHash,
}

/// How a second link to an I2P peer settles against the link `held` the
/// peer has: `settling` when the held one is a dial of ours being set up,
/// or that went live less than [`i2p_dial_settles`] ago, `new_ours` when we
/// made the new one, and `ends` the two destinations when we know our own.
/// The one place this rule is decided.
///
/// A link in the same direction as the one held is refused. One in the
/// other direction replaces the held link, but for an incoming link that
/// meets our dial while it settles: that dial is kept, and the incoming
/// link refused, when our destination's hash is the smaller of the two,
/// its 32 bytes compared unsigned in order.
///
/// libtorrent (v2.0.15 src/peer_list.cpp:733-774, the same in v2.1.2
/// src/peer_list.cpp:713-754, `peer_list::new_connection`) refuses a link
/// in the same direction too. For the other direction its comment says the
/// smaller address keeps its outgoing connection, but the code compares
/// the new link's destination with the held link's, which are the same
/// peer's (v2.0.15 :616, :747-751): the comparison never holds, and the
/// held link always closes. When both sides dial at once, each closes its
/// own dial as the other's arrives, and both links are lost.
///
/// Weaver breaks that tie by the two hashes, which both sides read alike,
/// so the side with the smaller hash keeps its dial and the other takes it.
/// The dial is kept for a time after it goes live too: the other side may
/// have opened its link before it took ours and closed it since, and that
/// link, handled late, would replace the one link left. A link older than
/// that is replaced as libtorrent replaces it, so a peer that started again
/// is taken back. Against a peer that runs libtorrent's code and has the
/// smaller hash, both links can still be lost, and both sides dial again.
pub(crate) fn second_i2p_link(
    held: Held,
    settling: bool,
    new_ours: bool,
    ends: Option<I2pEnds>,
) -> SecondLink {
    let held_ours = match held {
        Held::Dialling | Held::Ours => true,
        Held::Theirs => false,
    };
    if held_ours == new_ours {
        return SecondLink::Refused;
    }
    match ends {
        Some(ends) if held_ours && settling && ends.ours < ends.theirs => SecondLink::Refused,
        _ => SecondLink::Replaces,
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum IncomingRefused {
    AlreadyActive(Already),
    ListFull,
    Banned,
}

// The peer at `handle` in `state`, counted among the connected peers of the
// list: it has a connection, open or opening, and is on the list (a web
// seed is on none).
fn connected_peer(handle: PeerHandle, state: &PeerState) -> Option<PeerHandle> {
    Some(handle).filter(|handle| {
        handle.is_listed() && matches!(state, PeerState::Connecting(_) | PeerState::Live(_))
    })
}

// Where `peer`, listed at `addr`, said it listens, when that is another
// port at its address: a peer that connected to us and told us its port.
fn listens_elsewhere(addr: SocketAddr, peer: &Peer) -> Option<SocketAddr> {
    peer.outgoing_address
        .filter(|listen| *listen != addr && listen.ip() == addr.ip())
}

// The port `handle` connected from or is listed at; 0 for a peer with no
// host of its own.
fn port_of(handle: PeerHandle) -> u16 {
    handle.addr().map_or(0, |addr| addr.port())
}

impl Drop for PeerStates {
    fn drop(&mut self) {
        for (_, p) in std::mem::take(&mut self.states).into_iter() {
            p.destroy(self);
        }
    }
}

impl PeerStates {
    /// Whether a WebRTC setup with `candidate` may go on: no ban covers its
    /// address, or no connection holds the id its tracker named it by.
    pub(crate) fn rtc_permits(&self, candidate: Candidate) -> bool {
        match candidate {
            Candidate::Ip(addr) => !self.is_banned(addr),
            Candidate::Rtc(TrackerPeerId(id)) => !self.has_peer_id(id),
            // No data channel reaches a destination.
            Candidate::I2p(_) => false,
        }
    }

    pub(crate) fn has_peer_id(&self, peer: Id20) -> bool {
        self.peer_ids.lock().contains_key(&peer)
    }

    /// The list of a run, founded on the `list` the torrent was added with,
    /// a metadata fetch wrote into, or a pause left.
    pub fn founded_on(
        list: PeerList,
        session_stats: Arc<AggregatePeerStatsAtomic>,
        total_pieces: u32,
    ) -> Self {
        let connect_order = ConnectOrder::default();
        let basis = Basis {
            ranking: connect_order.now(),
            finished: false,
            allow_multiple: false,
        };
        let peers = Self {
            session_stats,
            stats: Default::default(),
            states: Default::default(),
            availability: Availability::new(total_pieces),
            total_pieces,
            admission: Mutex::new(()),
            #[cfg(test)]
            seams: MoveSeams::default(),
            banned: RwLock::new(list.banned),
            candidates_changed: Notify::new(),
            went_live: Arc::new(Notify::new()),
            #[cfg(test)]
            live_changed: Notify::new(),
            super_seeding: Mutex::new(()),
            web_seeds: AtomicUsize::new(0),
            dialling: AtomicUsize::new(0),
            allow_multiple_connections_per_ip: Default::default(),
            finished: AtomicBool::new(false),
            smart_ban: Mutex::new(list.smart_ban),
            index: Mutex::new(PeerIndex::new(basis)),
            live: Default::default(),
            i2p_listed: Default::default(),
            peer_ids: Default::default(),
            pex_version: AtomicU64::new(0),
            pex_moved: Notify::new(),
            connections_made: AtomicU64::new(0),
            links_replaced: Notify::new(),
            pex_cache: Mutex::new(None),
            untracked_owed: AtomicBool::new(list.untracked_owed),
            untracked_leaving: Mutex::default(),
            connect_order,
            networks: Mutex::new(Networks::PUBLIC),
            book: None,
            resume_picks: list.resume_picks,
        };
        for mut peer in list.peers {
            peer.rejoin(&peers);
            peers.states.insert(peer.addr, peer);
        }
        peers.untracked_dropped(list.untracked_dropped);
        peers
    }

    /// The list, letting peers at one address each have a connection while
    /// `allow` holds: a setting it reads at each judgment, so a change to it
    /// holds from the next.
    pub fn allowing_multiple_connections_per_ip(mut self, allow: Arc<AtomicBool>) -> Self {
        self.allow_multiple_connections_per_ip = allow;
        self
    }

    /// The list of a torrent on `networks`: it takes no peer of a kind the
    /// row does not hold, whoever names it.
    pub(crate) fn on_networks(mut self, networks: Networks) -> Self {
        *self.networks.get_mut() = networks;
        // A paused list carried into the run keeps only the kinds the row
        // holds.
        let off: Vec<PeerHandle> = self
            .states
            .iter()
            .map(|e| *e.key())
            .filter(|handle| handle.network().is_some_and(|n| !networks.holds(n)))
            .collect();
        for handle in off {
            if let Some((_, peer)) = self.states.remove(&handle) {
                self.erased(handle, &peer);
            }
        }
        self
    }

    /// The list, holding the hostless peers it takes in `book`.
    pub(crate) fn in_book(mut self, book: Arc<PeerBook>) -> Self {
        self.book = Some(book);
        self
    }

    // A hold of `handle` in the book, for a hostless peer joining the list;
    // None for a peer at an address, and for one the book does not name.
    fn hold_in_book(&self, handle: PeerHandle) -> Option<BookEntry> {
        if handle.addr().is_some() {
            return None;
        }
        self.book.as_ref()?.hold(handle)
    }

    /// The list, ordering its connect candidates by `order`.
    pub(crate) fn ordering_connects_by(mut self, order: ConnectOrder) -> Self {
        self.connect_order = order;
        self
    }

    /// Whether we are `finished` now. When it changed, every peer is looked
    /// at again: one known to only upload is a connect candidate only while
    /// we are not (libtorrent `peer_list::recalculate_connect_candidates`,
    /// which `find_connect_candidates` runs when `is_finished` changed).
    pub fn set_finished(&self, finished: bool) {
        if self.finished.swap(finished, Ordering::Relaxed) == finished {
            return;
        }
        // The rank of a peer a PEX message flagged a seed reads whether we
        // are finished, so every candidate is filed again in the walk the
        // change needs anyway. It flips when a download completes, or files
        // or streams are chosen anew: a handful of times a run.
        let _deciding = self.deciding();
        self.index.lock().basis.finished = finished;
        for mut peer in self.states.iter_mut() {
            let peer = peer.value_mut();
            peer.finished(finished, self);
            self.reindex(peer);
        }
        self.candidates_changed.notify_one();
    }

    /// Whether we were finished when the list last looked.
    pub(crate) fn is_finished(&self) -> bool {
        self.finished.load(Ordering::Relaxed)
    }

    /// Whether the peers a connection at their address held back may be
    /// dialed changed: the connect loop looks again.
    pub fn connections_per_ip_changed(&self) {
        self.candidates_changed.notify_one();
    }

    /// Every connection on the list closes at `closed_at` as the run ends
    /// ([`Peer::connection_let_go`]): what it showed of its peer is kept,
    /// and the close starts no wait to reconnect, so the next run dials the
    /// peer at once unless failures before it still hold it back. A peer
    /// already idle keeps the wait it had.
    pub fn close_all(&self, closed_at: Instant) {
        for mut e in self.states.iter_mut() {
            if e.value().connected_out().is_some() {
                e.value_mut().connection_let_go(closed_at, self);
            }
        }
    }

    /// Every connection closes as [`Self::close_all`] closes it, and the
    /// list is taken as [`Self::idle_list`] takes it, each peer listed
    /// where it said it listens while peers at one address share one entry,
    /// as [`Self::settle_where_it_listens`] lists one whose connection
    /// closed.
    pub fn closed_list(&self, closed_at: Instant) -> PeerList {
        self.close_all(closed_at);
        let list = self.idle_list();
        if self
            .allow_multiple_connections_per_ip
            .load(Ordering::Relaxed)
        {
            list
        } else {
            list.listed_where_they_listen()
        }
    }

    /// The list as the next run takes it: the [`MAX_PAUSED_PEERLIST_SIZE`]
    /// peers on it that rank highest to keep, as they stand before their
    /// connections end, each without its connection; the banned addresses;
    /// and the records of the peers kept. A peer cut, and a web seed, which
    /// is on no list, leaves its records behind, as it does when it leaves
    /// the list during a run. Taking the list closes no connection; see
    /// [`Peer::idle`].
    pub fn idle_list(&self) -> PeerList {
        let _deciding = self.deciding();
        let mut smart_ban = self.smart_ban.lock().clone();
        let leaving = self.untracked_leaving.lock().clone();
        let mut ranked = Vec::new();
        for e in self.states.iter() {
            if !e.key().is_listed() || self.leaves_untracked(&leaving, *e.key(), e.value()) {
                smart_ban.forget(*e.key());
            } else {
                ranked.push(((erase_rank(e.value()), *e.key()), e.value().idle()));
            }
        }
        ranked.sort_unstable_by_key(|(rank, _)| *rank);
        let cut = ranked.len().saturating_sub(MAX_PAUSED_PEERLIST_SIZE);
        for ((_, handle), _) in ranked.drain(..cut) {
            smart_ban.forget(handle);
        }
        PeerList {
            peers: ranked.into_iter().map(|(_, peer)| peer).collect(),
            banned: self.banned.read().clone(),
            smart_ban,
            untracked_owed: self.untracked_owed.load(Ordering::Relaxed),
            untracked_dropped: 0,
            resume_picks: ResumePicks(Mutex::new(self.resume_picks.0.lock().clone())),
        }
    }

    // Whether `peer`, at `handle`, was asked to close because neither a
    // tracker nor the operator named it, and none has since: it leaves the
    // list once its connection has closed, so no later list keeps it.
    fn leaves_untracked(
        &self,
        leaving: &HashSet<PeerHandle>,
        handle: PeerHandle,
        peer: &Peer,
    ) -> bool {
        leaving.contains(&handle) && peer.found_elsewhere()
    }

    /// Whether the peers neither a tracker nor the operator named are still
    /// to leave once a tracker answers; see [`PeerList::taking_trackers_alone`].
    pub fn owes_untracked(&self) -> bool {
        self.untracked_owed.load(Ordering::Relaxed)
    }

    /// A tracker answered an announce of the torrent: when
    /// [`Self::owes_untracked`], every peer on the list that only the DHT,
    /// local discovery or peer exchange named leaves it (one that connected
    /// to us stays, as libtorrent's `torrent::attach_peer` takes a private
    /// torrent's incoming peers), one with no connection at
    /// once, one with a connection when its connection, asked to close, has
    /// closed ([`Self::untracked_closed`]). Runs once.
    pub fn drop_untracked(&self) {
        if !self.untracked_owed.swap(false, Ordering::Relaxed) {
            return;
        }
        let _admission = self.admission.lock();
        let named: Vec<PeerHandle> = self
            .states
            .iter()
            .filter(|e| e.key().is_listed() && e.value().found_elsewhere())
            .map(|e| *e.key())
            .collect();
        for handle in named {
            match self
                .states
                .remove_if(&handle, |_, peer| peer.connected_out().is_none())
            {
                Some((_, peer)) => {
                    self.erased(handle, &peer);
                    self.untracked_dropped(1);
                }
                None => {
                    self.untracked_leaving.lock().insert(handle);
                    self.with_peer(handle, Peer::disconnect);
                }
            }
        }
    }

    /// The connection of the peer at `handle` has closed: one asked to close
    /// by [`Self::drop_untracked`] leaves the list now, unless a tracker or
    /// the operator named it since.
    pub fn untracked_closed(&self, handle: PeerHandle) {
        if !self.untracked_leaving.lock().remove(&handle) {
            return;
        }
        let _admission = self.admission.lock();
        if let Some((_, peer)) = self.states.remove_if(&handle, |_, peer| {
            peer.connected_out().is_none() && peer.found_elsewhere()
        }) {
            self.erased(handle, &peer);
            self.untracked_dropped(1);
        }
    }

    // The admission lock, for a reader that decides from the list: no move
    // of an entry is half done while it is held.
    fn deciding(&self) -> parking_lot::MutexGuard<'_, ()> {
        #[cfg(test)]
        {
            let waits = self.seams.reader_waits.lock().clone();
            if let Some(waits) = waits {
                if let Some(held) = self.admission.try_lock() {
                    return held;
                }
                waits();
            }
        }
        self.admission.lock()
    }

    // A moving entry is out of the table: a test may hold the move here.
    fn moving(&self) {
        #[cfg(test)]
        {
            let seam = self.seams.in_move.lock().clone();
            if let Some(seam) = seam {
                seam();
            }
        }
    }

    // Where the peer listed elsewhere that listens at `listen` is listed,
    // while peers at one address share one entry.
    fn listed_listening_at(&self, listen: SocketAddr) -> Option<PeerHandle> {
        if self
            .allow_multiple_connections_per_ip
            .load(Ordering::Relaxed)
        {
            return None;
        }
        self.index.lock().listed_listening_at(listen)
    }

    /// Whether the list holds a peer at `addr`: listed there, or, while
    /// peers at one address share one entry, listening there.
    #[cfg(test)]
    pub(crate) fn lists(&self, addr: SocketAddr) -> bool {
        self.states.contains_key(&PeerHandle::from(addr))
            || self.listed_listening_at(addr).is_some()
    }

    /// The connection `connection` to the peer at `handle` named the
    /// peer's listen port ([`LivePeerState::told_listen_port`]).
    pub(crate) fn told_listen_port(&self, handle: PeerHandle, connection: ConnectionNo) {
        let news = self
            .with_peer_mut(handle, "told listen port", |peer| {
                if !peer.holds(connection) {
                    return false;
                }
                let Some(live) = peer.get_live_mut() else {
                    return false;
                };
                let news = live.told_listen_port();
                if news && live.connection_kind == ConnectionKind::I2p {
                    self.i2p_listed.lock().insert(handle);
                }
                news
            })
            .unwrap_or(false);
        if news {
            self.pex_changed();
        }
    }

    /// The peer at `handle`, with no host of its own and connected, said it
    /// accepts connections; see [`Peer::listens_at_its_handle`].
    pub(crate) fn listens_at_its_handle(&self, handle: PeerHandle) {
        self.with_peer_mut(handle, "listens at its handle", |peer| {
            peer.listens_at_its_handle(self);
        });
    }

    /// The peer at `handle`, connected, said it listens at `listen`
    /// ([`Peer::listens_at`]). While peers at one address share one entry,
    /// a peer listed at `listen` with no connection is this one: it joins
    /// this entry ([`Peer::absorb`]) and leaves the list, what it sent
    /// going with it (libtorrent `peer_list::update_peer_port` keeps one
    /// entry per address). One being dialled stays, and the two connections
    /// settle as [`Self::keeps_incoming`] says; the one that loses joins the
    /// other once it has closed ([`Self::settle_where_it_listens`]).
    ///
    /// Returns the handle that left and the one that took it in, when one
    /// did: the records of the blocks it sent name it there
    /// ([`TorrentStateLive::peer_moved`](super::TorrentStateLive::peer_moved)).
    pub(crate) fn listens_at(
        &self,
        handle: PeerHandle,
        listen: SocketAddr,
    ) -> Option<(PeerHandle, PeerHandle)> {
        handle.dial_addr()?;
        let connected = self.with_peer_mut(handle, "update outgoing addr", |peer| {
            peer.listens_at(listen, self);
            peer.connected_out().is_some()
        });
        let there = PeerHandle::from(listen);
        // A peer naming a banned endpoint as where it listens: libtorrent
        // erases the banned entry there and loses the ban
        // (`peer_list::update_peer_port`); Weaver keeps it.
        if connected != Some(true)
            || there == handle
            || self
                .allow_multiple_connections_per_ip
                .load(Ordering::Relaxed)
        {
            return None;
        }
        let _admission = self.admission.lock();
        self.join_connected(handle, there)
    }

    // The entry at `there`, with no connection, joins the connected one at
    // `handle`, which listens there: what it sent goes with it, and it
    // leaves the list ([`Peer::absorb`]). Returns the handle that left and
    // the one that took it in. Called under the admission lock.
    fn join_connected(
        &self,
        handle: PeerHandle,
        there: PeerHandle,
    ) -> Option<(PeerHandle, PeerHandle)> {
        let (_, mut idle) = self
            .states
            .remove_if(&there, |_, peer| peer.connected_out().is_none())?;
        self.unindex(there, &idle);
        idle.set_indexed(Indexed::default());
        self.untracked_leaving.lock().remove(&there);
        self.smart_ban.lock().moved(there, handle);
        self.moving();
        let joined = self.with_peer_mut(handle, "absorb", |peer| {
            peer.absorb(&idle);
            peer.settle_idle(self);
        });
        if joined.is_some() {
            self.count_out(there, idle.get_state());
            Some((there, handle))
        } else {
            // The entry left the list meanwhile: the idle one stays.
            self.smart_ban.lock().moved(handle, there);
            idle.settle_idle(self);
            self.states.insert(there, idle);
            None
        }
    }

    /// The peer at `handle`, its connection closed and settled, is listed
    /// where it said it listens, when that is another port of its address
    /// and peers at one address share one entry ([`Peer::moves_to`]): there
    /// it is dialled, when we still want it, after the wait its close
    /// started, its failures going with it (libtorrent
    /// `peer_list::update_peer_port`, `is_connect_candidate`). What the list
    /// files under the address moves too. A peer already listed there takes
    /// it in ([`Peer::absorb`]). A peer listed where a connected one
    /// listens, its own connection closed, joins that one: the two were
    /// one peer reached both ways, and one connection was kept
    /// ([`Self::listens_at`]). Every close of a peer on the list passes
    /// here once it has settled.
    ///
    /// Returns the handle it left and the one it is listed at now, when it
    /// moved: the records of the blocks it sent name it there
    /// ([`TorrentStateLive::peer_moved`](super::TorrentStateLive::peer_moved)).
    pub(crate) fn settle_where_it_listens(
        &self,
        handle: PeerHandle,
    ) -> Option<(PeerHandle, PeerHandle)> {
        if self
            .allow_multiple_connections_per_ip
            .load(Ordering::Relaxed)
        {
            return None;
        }
        let _admission = self.deciding();
        let mut to = None;
        let Some((_, mut peer)) = self.states.remove_if(&handle, |_, peer| {
            to = peer.moves_to();
            to.is_some()
        }) else {
            return self.join_where_listened(handle);
        };
        let to = to?;
        self.unindex(handle, &peer);
        peer.set_indexed(Indexed::default());
        self.smart_ban.lock().moved(handle, to);
        let leaving = self.untracked_leaving.lock().remove(&handle);
        self.moving();
        let joined = self.with_peer_mut(to, "absorb", |there| {
            there.absorb(&peer);
            there.settle_idle(self);
        });
        if joined.is_some() {
            self.count_out(handle, peer.get_state());
        } else {
            if leaving {
                self.untracked_leaving.lock().insert(to);
            }
            peer.listed_at(to);
            peer.settle_idle(self);
            self.states.insert(to, peer);
        }
        self.candidates_changed.notify_one();
        Some((handle, to))
    }

    // The entry at `handle`, its connection closed, joins the connected
    // entry that listens at its address, if one does
    // ([`Self::join_connected`]). Called under the admission lock.
    fn join_where_listened(&self, handle: PeerHandle) -> Option<(PeerHandle, PeerHandle)> {
        let live = self.listed_listening_at(handle.dial_addr()?)?;
        if live == handle || !self.with_peer(live, |peer| peer.connected_out().is_some())? {
            return None;
        }
        self.join_connected(live, handle)
    }

    /// The connection of the peer at `handle` closed at `closed_at`, in an
    /// error when `failed`, while we are not finished
    /// ([`Self::connection_closed`]), and the peer settles where it listens
    /// ([`Self::settle_where_it_listens`]).
    pub(crate) fn close(&self, handle: PeerHandle, closed_at: Instant, failed: bool) {
        self.with_peer_mut(handle, "connection_closed", |peer| {
            self.connection_closed(peer, closed_at, failed, false)
        });
        // A list with no pieces of its own: nothing else names the peer.
        let _ = self.settle_where_it_listens(handle);
    }

    // `count` peers left the list as no tracker or the operator named them:
    // the run's and the session's counters count them.
    fn untracked_dropped(&self, count: u32) {
        if count > 0 {
            self.stats.untracked_dropped(count);
            self.session_stats.untracked_dropped(count);
        }
    }

    /// The peers and bans a restart is to begin with; see [`ResumePeers`].
    /// Only a kind that is saved is (see
    /// [`crate::peer_handle::Standing::saved`]): a web seed, on no list, is
    /// not.
    pub fn resume_peers(&self) -> ResumePeers {
        let _deciding = self.deciding();
        let leaving = self.untracked_leaving.lock().clone();
        let entries: Vec<_> = self
            .states
            .iter()
            .filter(|e| e.key().is_saved() && !self.leaves_untracked(&leaving, *e.key(), e.value()))
            .filter_map(|e| resume_entry(e.value()))
            .collect();
        ResumePeers::of(
            entries.into_iter(),
            &self.banned.read(),
            &mut self.resume_picks.0.lock(),
        )
    }

    // Whether peers at one address each have an entry, so that an endpoint
    // ban is read by its endpoint (libtorrent reads
    // `allow_multiple_connections_per_ip` at each `add_peer` and
    // `new_connection`).
    pub(crate) fn by_endpoint(&self) -> bool {
        self.allow_multiple_connections_per_ip
            .load(Ordering::Relaxed)
    }

    /// Whether this torrent banned the peer at `addr`: a ban of its
    /// address, or of an endpoint, read as [`Ban::covers`] says by the
    /// setting now.
    pub fn is_banned(&self, addr: SocketAddr) -> bool {
        self.banned.read().covers(addr, self.by_endpoint())
    }

    /// Whether this torrent banned every port of `ip`.
    #[cfg(test)]
    pub(crate) fn is_address_banned(&self, ip: IpAddr) -> bool {
        self.banned.read().covers_address(ip)
    }

    /// Whether the entry at `handle`, which said it listens at `listen`,
    /// is banned: a ban covers where it is listed or where it listens by
    /// its endpoint, whatever the setting, as libtorrent's flag sits on the
    /// one `torrent_peer`, whose port `peer_list::update_peer_port` moves to
    /// where it listens, and `is_connect_candidate` reads that flag alone.
    pub(crate) fn is_entry_banned(&self, handle: PeerHandle, listen: Option<SocketAddr>) -> bool {
        let banned = self.banned.read();
        handle
            .addr()
            .into_iter()
            .chain(listen)
            .any(|addr| banned.covers(addr, true))
    }

    /// The endpoint of the entry at `handle`: where it said it listens, at
    /// its address, else where it is listed (libtorrent `torrent_peer::ip`,
    /// whose port `peer_list::update_peer_port` moves to where it listens).
    pub(crate) fn entry_endpoint(&self, handle: PeerHandle) -> Option<SocketAddr> {
        let listed = handle.addr()?;
        let listens = self
            .with_peer(handle, |peer| peer.outgoing_address)
            .flatten()
            .filter(|listen| listen.ip() == listed.ip());
        Some(listens.unwrap_or(listed))
    }

    /// Whether the operator may ban `ips` too.
    pub(crate) fn operator_room(&self, ips: &[IpAddr]) -> Result<(), TooManyBans> {
        self.banned.read().operator_room(ips)
    }

    /// Bans the entry at `handle` for the torrent's own reason (bad data, a
    /// connection to ourselves): its endpoint while
    /// `allow_multiple_connections_per_ip` is on, so peers at one address
    /// each have their own entry, else its address, as libtorrent's flag
    /// sits on that entry (`peer_list::ban_peer`). A handle at no address
    /// bans nothing.
    pub(crate) fn ban_entry(&self, handle: PeerHandle) {
        let Some(ip) = handle.ip() else {
            return;
        };
        // A ban made while the setting is off stays an address ban when it
        // is turned on: libtorrent loses it there, Weaver keeps it.
        let ban = match self.by_endpoint() {
            true => self
                .entry_endpoint(handle)
                .map_or(Ban::Address(ip), Ban::Endpoint),
            false => Ban::Address(ip),
        };
        self.ban(ban);
    }

    /// Bans `ban`: no peer it covers joins the list again, and every one
    /// there now has its connection closed and is no connect candidate
    /// (libtorrent `torrent::ban_peer`, `peer_list::ban_peer`). Past
    /// [`bans::MAX_OWN_BANS`] bans of the torrent's own, the oldest is
    /// forgotten.
    pub fn ban(&self, ban: impl Into<Ban>) {
        let ban = ban.into();
        let _admission = self.admission.lock();
        if !self.banned.write().insert(ban) {
            return;
        }
        warn!("banning the peer");
        let ip = ban.ip();
        for mut peer in self.states.iter_mut() {
            if peer.key().ip() == Some(ip)
                && self.is_entry_banned(*peer.key(), peer.value().outgoing_address)
            {
                peer.value_mut().ban(self);
            }
        }
    }

    /// Every peer on the list at an address `refused` names leaves it: one
    /// with no connection now, one with a connection once it has closed,
    /// asked to here, and [`Self::refuse_at`] runs for it (libtorrent
    /// `peer_list::apply_ip_filter`, `apply_port_filter`). A web seed is on
    /// no list.
    pub fn refuse(&self, refused: impl Fn(SocketAddr) -> bool) {
        let _admission = self.admission.lock();
        let named: Vec<PeerHandle> = self
            .states
            .iter()
            .map(|e| *e.key())
            .filter(|handle| handle.addr().is_some_and(&refused))
            .collect();
        for handle in named {
            self.leave(handle);
        }
    }

    /// [`Self::refuse`] for the one peer at `handle`, whose connection
    /// closed.
    pub fn refuse_at(&self, handle: PeerHandle, refused: impl Fn(SocketAddr) -> bool) {
        let _admission = self.admission.lock();
        if handle.addr().is_some_and(refused) {
            self.leave(handle);
        }
    }

    // The peer at `handle` leaves the list, or its connection is asked to
    // close first.
    fn leave(&self, handle: PeerHandle) {
        match self
            .states
            .remove_if(&handle, |_, peer| peer.connected_out().is_none())
        {
            Some((_, peer)) => self.erased(handle, &peer),
            None => {
                self.with_peer(handle, Peer::disconnect);
            }
        }
    }

    pub fn stats(&self) -> AggregatePeerStats {
        self.stats.snapshot()
    }

    /// `source` named `peer`: a known peer is named again, a new one joins
    /// as a connect candidate (libtorrent `peer_list::add_peer`).
    pub fn add_peer(&self, peer: impl Into<PeerHandle>, source: PeerSourceFlag) {
        let peer = peer.into();
        self.admit(
            peer,
            Displace::EraseCandidates,
            None,
            true,
            |known| known.rediscovered(source, self),
            || Peer::named(peer, self.hold_in_book(peer), source.into()),
        );
        self.candidates_changed.notify_one();
    }

    /// A PEX message named the peer at `addr` with `flags`; see
    /// [`Peer::pex_flags`].
    pub fn pex_flags(&self, addr: SocketAddr, flags: u8) {
        self.with_peer_mut(addr.into(), "pex_flags", |peer| peer.pex_flags(flags, self));
    }

    /// A PEX message added the peer at `addr` with `flags`, as
    /// [`Self::add_peer`] and [`Self::pex_flags`] take it; a newcomer starts
    /// as [`Peer::pex_named_new`] says. When `plain_only`, the torrent's
    /// connections are plain only and a newcomer its sender reached
    /// encrypted is not taken; returns true when one was not.
    pub fn add_pex_peer(&self, addr: SocketAddr, flags: u8, plain_only: bool) -> bool {
        let encrypted = flags & PEX_ENCRYPTION != 0;
        let skipped = std::cell::Cell::new(false);
        let admitted = self.admit(
            addr.into(),
            Displace::EraseCandidates,
            None,
            true,
            |peer| {
                peer.rediscovered(PeerSourceFlag::Pex, self);
                peer.pex_flags(flags, self);
            },
            || {
                if plain_only && encrypted {
                    skipped.set(true);
                    return None;
                }
                let mut peer = Peer::new_with_outgoing_address(addr, PeerSourceFlag::Pex.into());
                peer.pex_named_new(flags);
                Some(peer)
            },
        );
        if let Admitted::New(_) = admitted {
            self.pex_flags(addr, flags);
        }
        self.candidates_changed.notify_one();
        skipped.get()
    }

    /// The outgoing connection to the peer at `addr`, made where encryption
    /// is preferred, completed the method it tried; see
    /// [`Peer::outgoing_method_worked`].
    pub fn outgoing_method_worked(&self, addr: PeerHandle, encrypted: bool) {
        self.with_peer_mut(addr, "outgoing_method_worked", |peer| {
            peer.outgoing_method_worked(encrypted);
        });
    }

    /// Whether the connection being made to the peer at `addr` tries the
    /// encrypted handshake; see [`Peer::encrypt_outgoing`]. Every connection
    /// to the peer asks here, whether it fetches metadata or pieces.
    pub fn encrypt_outgoing(&self, addr: PeerHandle, untried: bool, plain_first: bool) -> bool {
        self.with_peer_mut(addr, "encrypt_outgoing", |peer| {
            peer.encrypt_outgoing(untried, plain_first)
        })
        .unwrap_or(untried)
    }

    /// A dial to the peer at `addr` tried uTP; see [`Peer::utp_dialed`].
    pub fn utp_dialed(&self, addr: PeerHandle, opened: bool) {
        self.with_peer_mut(addr, "utp_dialed", |peer| peer.utp_dialed(opened));
    }

    /// The connection of the peer at `addr` completed its handshake; see
    /// [`Peer::handshake_encryption`].
    pub fn handshake_encryption(&self, addr: PeerHandle, encryption: Encryption) {
        self.with_peer_mut(addr, "handshake_encryption", |peer| {
            peer.handshake_encryption(encryption, self)
        });
    }

    /// A peer connected to us while every slot was taken. The connection goes,
    /// the peer stays: a known one is named again, as incoming, which forgives
    /// it no failure (libtorrent `peer_list::new_connection` leaves the
    /// failcount), and one we can connect back to joins as a connect
    /// candidate.
    pub fn add_refused_incoming(&self, addr: PeerHandle, kind: ConnectionKind) {
        self.admit(
            addr,
            Displace::EraseCandidates,
            None,
            false,
            |peer| {
                atomic_inc(&peer.stats.counters.incoming_connections);
                peer.rediscovered(PeerSourceFlag::Incoming, self);
            },
            || {
                addr.addr()
                    .and_then(|addr| listen_address(addr, kind))
                    .map(|listen| {
                        let peer = Peer::new_with_outgoing_address(
                            listen,
                            PeerSourceFlag::Incoming.into(),
                        );
                        atomic_inc(&peer.stats.counters.incoming_connections);
                        peer
                    })
            },
        );
        self.candidates_changed.notify_one();
    }

    /// A peer connected to us, on our listen port `our_port`, and holds a
    /// slot. Returns its counters. A peer with a connection, open or
    /// opening, refuses it.
    pub fn add_incoming(
        &self,
        addr: PeerHandle,
        peer_id: Id20,
        tx: PeerTx,
        kind: ConnectionKind,
        our_port: u16,
    ) -> Result<Arc<PeerCountersAtomic>, IncomingRefused> {
        self.take_incoming(addr, peer_id, tx, kind, our_port, SecondLinks::Refused)
            .map(|attached| attached.counters)
    }

    /// [`Self::add_incoming`] for the torrent's own connections, which
    /// settles a duplicate I2P link as [`second_i2p_link`] says, with
    /// `our_i2p` our destination's hash now, None while we have none. A
    /// peer at an address keeps its one connection, and refuses this one.
    pub(crate) fn attach_incoming(
        &self,
        addr: PeerHandle,
        peer_id: Id20,
        tx: PeerTx,
        kind: ConnectionKind,
        our_port: u16,
        our_i2p: Option<DestHash>,
    ) -> Result<Attached, IncomingRefused> {
        self.take_incoming(
            addr,
            peer_id,
            tx,
            kind,
            our_port,
            SecondLinks::Settled(our_i2p),
        )
    }

    pub(crate) fn add_for_fetch(
        &self,
        checked: &crate::session::CheckedIncomingConnection,
        tx: PeerTx,
        our_port: u16,
    ) -> Result<Arc<PeerCountersAtomic>, IncomingRefused> {
        let id = checked.handshake.peer_id;
        if checked.kind == ConnectionKind::Rtc {
            self.attach_rtc(checked.peer, id, tx, !checked.opened_by_peer)
                .map(|attached| attached.counters)
        } else {
            self.add_incoming(checked.peer, id, tx, checked.kind, our_port)
        }
    }

    pub(crate) fn attach_rtc(
        &self,
        addr: PeerHandle,
        peer_id: Id20,
        tx: PeerTx,
        ours: bool,
    ) -> Result<Attached, IncomingRefused> {
        self.take_incoming(
            addr,
            peer_id,
            tx,
            ConnectionKind::Rtc,
            0,
            SecondLinks::DataChannel { ours },
        )
    }

    fn take_incoming(
        &self,
        addr: PeerHandle,
        peer_id: Id20,
        tx: PeerTx,
        kind: ConnectionKind,
        our_port: u16,
        second_links: SecondLinks,
    ) -> Result<Attached, IncomingRefused> {
        let connection = self.next_connection();
        let on_i2p =
            addr.network() == Some(Network::I2p) && matches!(second_links, SecondLinks::Settled(_));
        let ends = match second_links {
            SecondLinks::Settled(Some(ours)) if on_i2p => self
                .i2p_hash_of(addr)
                .map(|theirs| I2pEnds { ours, theirs }),
            SecondLinks::Settled(_) | SecondLinks::Refused | SecondLinks::DataChannel { .. } => {
                None
            }
        };
        let admitted = self.admit(
            addr,
            Displace::AnyIdle,
            Some(our_port),
            false,
            |peer| {
                // The connection it has, read before the newcomer is tried.
                let held = peer.held();
                let settling = peer.dial_settling(i2p_dial_settles());
                let counters = peer.stats.counters.clone();
                if on_i2p
                    && held.is_some_and(|held| {
                        second_i2p_link(held, settling, false, ends) == SecondLink::Replaces
                    })
                {
                    let replaced =
                        peer.replace_with_incoming(peer_id, tx.clone(), kind, connection, self);
                    return Ok(Attached {
                        counters,
                        connection,
                        replaced: Some(replaced),
                    });
                }
                peer.incoming_connection(peer_id, tx.clone(), self, kind, connection)
                    .map(|()| {
                        if let SecondLinks::DataChannel { ours } = second_links {
                            peer.record_offer(ours);
                        }
                        Attached {
                            counters,
                            connection,
                            replaced: None,
                        }
                    })
                    .map_err(|IncomingConnectionResult::AlreadyActive| {
                        Already::new(
                            held.unwrap_or(Held::Dialling),
                            our_port,
                            port_of(addr),
                            true,
                        )
                    })
            },
            || {
                let entry = self.hold_in_book(addr);
                if addr.addr().is_none() && entry.is_none() {
                    return None;
                }
                let mut peer = Peer::new_live_for_incoming_connection(
                    addr,
                    entry,
                    peer_id,
                    tx.clone(),
                    kind,
                    connection,
                );
                if let SecondLinks::DataChannel { ours } = second_links {
                    peer.record_offer(ours);
                }
                Some(peer)
            },
        );
        self.settle_admitted(admitted, connection)
    }

    /// A connection we opened to `addr` for the torrent's metadata, handed
    /// over to the torrent: the peer, on the list, is connecting over it,
    /// and goes live as its handshake is taken. Refused when the peer is not
    /// on the list, or is connecting or connected already; but a link to an
    /// I2P destination that holds a link it made to us replaces that one,
    /// as [`Self::attach_incoming`] settles it.
    pub(crate) fn add_handed_outgoing(
        &self,
        addr: PeerHandle,
        tx: PeerTx,
    ) -> Result<Attached, IncomingRefused> {
        let connection = self.next_connection();
        let admitted = self.admit(
            addr,
            Displace::AnyIdle,
            None,
            false,
            |peer| {
                let held = peer.held();
                let replaces = addr.network() == Some(Network::I2p)
                    && held.is_some_and(|held| {
                        second_i2p_link(held, false, true, None) == SecondLink::Replaces
                    });
                if let Some(held) = held
                    && !replaces
                {
                    return Err(Already::new(held, 0, port_of(addr), true));
                }
                let replaced = peer.connecting(tx, connection, self);
                Ok(Attached {
                    counters: peer.stats.counters.clone(),
                    connection,
                    replaced: replaces.then_some(replaced),
                })
            },
            || None,
        );
        self.settle_admitted(admitted, connection)
    }

    // The hash of the I2P destination at `handle`, from the book.
    pub(crate) fn i2p_hash_of(&self, handle: PeerHandle) -> Option<DestHash> {
        let Endpoint::I2p(hash) = self.book.as_ref()?.endpoint(handle)?;
        Some(hash)
    }

    // A link [`Self::take_incoming`] or [`Self::add_handed_outgoing`]
    // admitted, refused, or that replaced the peer's other link: the
    // replaced link's task is woken to end ([`Self::replaced`]).
    fn settle_admitted(
        &self,
        admitted: Admitted<Result<Attached, Already>>,
        connection: ConnectionNo,
    ) -> Result<Attached, IncomingRefused> {
        match admitted {
            Admitted::Known(Ok(attached)) => {
                if attached.replaced.is_some() {
                    self.links_replaced.notify_waiters();
                }
                Ok(attached)
            }
            Admitted::New(counters) => Ok(Attached {
                counters,
                connection,
                replaced: None,
            }),
            Admitted::Known(Err(already)) | Admitted::Duplicate(already) => {
                Err(IncomingRefused::AlreadyActive(already))
            }
            Admitted::Refused => Err(IncomingRefused::ListFull),
            Admitted::Banned => Err(IncomingRefused::Banned),
        }
    }

    /// Resolves once another link to the peer at `handle` replaced its
    /// connection `connection` ([`second_i2p_link`]): the peer's entry
    /// holds another connection's number. Woken by each replacement, not
    /// polled.
    pub(crate) async fn replaced(&self, handle: PeerHandle, connection: ConnectionNo) {
        loop {
            let replacing = self.links_replaced.notified();
            tokio::pin!(replacing);
            replacing.as_mut().enable();
            if self
                .with_peer(handle, |peer| peer.connection() != connection)
                .unwrap_or(false)
            {
                return;
            }
            replacing.await;
        }
    }

    // The one way into the list. A peer at a banned address is turned away
    // (libtorrent `peer_list::new_connection`, `peer_list::add_peer`). A
    // connection that came to `our_port` first settles who keeps the one
    // connection to its address. A known peer is handed to `known`: the one
    // at `addr`, or, when `named` says a source named the peer where it
    // listens and peers at one address share one entry, the one that
    // connected to us and said it listens there (libtorrent
    // `peer_list::add_peer` finds the entry by address alone). A newcomer
    // from `newcomer` joins, first pushing out the peer that ranks lowest
    // to keep when the list is full (libtorrent `peer_list::insert_peer`,
    // `new_connection`); it is refused when nobody `displace` allows is there.
    fn admit<R>(
        &self,
        handle: PeerHandle,
        displace: Displace,
        our_port: Option<u16>,
        named: bool,
        known: impl FnOnce(&mut Peer) -> R,
        newcomer: impl FnOnce() -> Option<Peer>,
    ) -> Admitted<R> {
        let _admission = self.admission.lock();
        // A peer of a network the torrent is not on is never taken, from
        // any source and in either direction.
        if handle
            .network()
            .is_some_and(|network| !self.networks.lock().holds(network))
        {
            return Admitted::Refused;
        }
        // Bans and the one connection per address read a peer's host; a
        // peer with none of its own is one peer at its handle.
        if let Some(addr) = handle.addr() {
            if self.is_banned(addr) {
                return Admitted::Banned;
            }
            if let Some(our_port) = our_port
                && let Err(already) = self.keeps_incoming(handle, addr, our_port)
            {
                return Admitted::Duplicate(already);
            }
        }
        let mut known = Some(known);
        let mut known_at = |at: PeerHandle| {
            self.with_peer_mut(at, "admit", |peer| known.take().map(|known| known(peer)))
                .flatten()
        };
        if let Some(r) = known_at(handle) {
            return Admitted::Known(r);
        }
        if named
            && let Some(addr) = handle.dial_addr()
            && let Some(listed) = self.listed_listening_at(addr)
            && let Some(r) = known_at(listed)
        {
            return Admitted::Known(r);
        }
        let Some(mut peer) = newcomer() else {
            return Admitted::Refused;
        };
        if !self.erase_to(displace, MAX_PEERLIST_SIZE) {
            return Admitted::Refused;
        }
        self.count_in(handle, peer.get_state());
        self.reindex(&mut peer);
        for counter in [&*self.session_stats, &*self.stats] {
            atomic_inc(&counter.seen);
        }
        let counters = peer.stats.counters.clone();
        self.states.insert(handle, peer);
        Admitted::New(counters)
    }

    // One connection per address (libtorrent `allow_multiple_connections_per_ip`
    // off, `peer_list::new_connection`). Whether a connection that came from
    // `addr` to `our_port` stays, against one to another port at its address.
    // When it reached us both times, the first stays. When we made the other
    // one, both ends keep the connection made by the end with the lower
    // listen port, so both drop the same one; a tie is settled by chance.
    // The connection that loses is closed, which is no failure.
    // An incoming connection that goes is returned as what it is counted
    // under.
    fn keeps_incoming(
        &self,
        handle: PeerHandle,
        addr: SocketAddr,
        our_port: u16,
    ) -> Result<(), Already> {
        if self
            .allow_multiple_connections_per_ip
            .load(Ordering::Relaxed)
        {
            return Ok(());
        }
        let others = self
            .index
            .lock()
            .connected_at(addr.ip())
            .iter()
            .copied()
            .filter(|other| *other != handle)
            .collect::<Vec<_>>();
        let Some((other, held)) = others
            .into_iter()
            .find_map(|other| Some((other, self.with_peer(other, Peer::held)??)))
        else {
            return Ok(());
        };
        // Data channel ports cannot break a tie between listening ports.
        if handle.dial_addr().is_none() || other.dial_addr().is_none() {
            return Err(Already::new(held, our_port, port_of(other), false));
        }
        let keep = held != Held::Theirs
            && match our_port.cmp(&port_of(other)) {
                std::cmp::Ordering::Less => false,
                std::cmp::Ordering::Greater => true,
                std::cmp::Ordering::Equal => crate::random::draw(),
            };
        if keep {
            self.with_peer(other, Peer::disconnect);
            Ok(())
        } else {
            Err(Already::new(held, our_port, port_of(other), false))
        }
    }

    // The addresses of the peers on the list with a connection, open or
    // opening, web seeds aside, as the index holds them. None when peers at
    // one address may each have one: no connection then stands in
    // another's way. No other peer at one of them is connected to
    // (libtorrent's peer list holds one entry per address, and an entry
    // with a connection is no connect candidate).
    #[cfg(test)]
    pub(crate) fn connected_ips_counted(&self) -> HashSet<IpAddr> {
        if self
            .allow_multiple_connections_per_ip
            .load(Ordering::Relaxed)
        {
            return HashSet::new();
        }
        self.index.lock().connected_ips()
    }

    /// How many peers we could connect to, due or not, at an address no
    /// connection holds back (libtorrent `peer_list::num_connect_candidates`).
    pub fn connect_candidates(&self) -> usize {
        self.index_blocking_now().candidates()
    }

    // The index, its connections holding back the candidates at their
    // address as the setting says now. Only an operator's change to the
    // session setting moves it, and the move visits the addresses with a
    // connection alone.
    fn index_blocking_now(&self) -> parking_lot::MutexGuard<'_, PeerIndex> {
        let mut index = self.index.lock();
        index.allow_multiple(
            self.allow_multiple_connections_per_ip
                .load(Ordering::Relaxed),
        );
        index
    }

    // Brings the index to what candidates are ranked by now: when the
    // endpoints peers see us at moved, or whether we are finished did
    // without [`Self::set_finished`] filing them again, every candidate is
    // ranked anew in one walk. The endpoints move when the vote on our
    // external address changes its winner or a port mapping changes: a
    // handful of times a run. Not called while an entry of `states` is held.
    fn rebase(&self) {
        let ranking = self.connect_order.now();
        let finished = self.is_finished();
        {
            let mut index = self.index_blocking_now();
            if index.basis.ranking == ranking && index.basis.finished == finished {
                return;
            }
            index.basis.ranking = ranking;
            index.basis.finished = finished;
        }
        for mut e in self.states.iter_mut() {
            self.reindex(e.value_mut());
        }
    }

    /// Files `peer` again wherever what its keys read changed: its connect
    /// candidacy, rank and due time, and its place in the erase order. Every
    /// change to a peer that can move one calls it, with the peer's entry
    /// held or the peer not yet on the list. A change that moves nothing
    /// takes no lock unless the peer is a connect candidate.
    pub(super) fn reindex(&self, peer: &mut Peer) {
        // The index holds the peers on the list.
        let addr = peer.addr;
        if !addr.is_listed() {
            return;
        }
        let erase = peer.connected_out().is_none().then(|| erase_rank(peer));
        let candidate = peer.is_connect_candidate();
        let listen = addr.dial_addr().and_then(|at| listens_elsewhere(at, peer));
        let filed = peer.indexed();
        if !candidate && !filed.candidate && erase == filed.erase && listen == filed.listen {
            return;
        }
        let mut index = self.index.lock();
        if erase != filed.erase {
            index.file_erase(addr, filed.erase, erase);
        }
        if listen != filed.listen {
            index.file_listen(addr, filed.listen, listen);
        }
        if candidate || filed.candidate {
            let key = candidate.then(|| ConnectKey {
                rank: peer.connect_rank(&index.basis.ranking, index.basis.finished),
                due: peer.reconnect_at(),
            });
            index.file(addr, key);
        }
        peer.set_indexed(Indexed {
            candidate,
            erase,
            listen,
        });
    }

    // [`Self::reindex`] from nothing: the peer's connect key is filed anew
    // even when the index holds one it thinks current.
    fn refile(&self, peer: &mut Peer) {
        let filed = peer.indexed();
        if filed.candidate {
            self.index.lock().file(peer.addr, None);
            peer.set_indexed(Indexed {
                candidate: false,
                ..filed
            });
        }
        self.reindex(peer);
    }

    // `peer`, at `handle`, left the table: it leaves the index.
    fn unindex(&self, handle: PeerHandle, peer: &Peer) {
        let filed = peer.indexed();
        let addr = handle;
        if !filed.candidate && filed.erase.is_none() && filed.listen.is_none() {
            return;
        }
        let mut index = self.index.lock();
        index.file_erase(addr, filed.erase, None);
        index.file_listen(addr, filed.listen, None);
        if filed.candidate {
            index.file(addr, None);
        }
    }

    /// Closes the connections of the `n` peers that rank lowest to keep
    /// (libtorrent `torrent::disconnect_peers`); see [`Peer::disconnect_rank`].
    pub fn disconnect_lowest(&self, n: usize, now: Instant) {
        self.disconnect_lowest_of(n, now, |_, _| true);
    }

    /// Closes up to `n` of the live TCP connections at addresses `among`
    /// takes, those it would keep least first, as [`Self::disconnect_lowest`]
    /// ranks them, and says how many. uTP connections hold no socket of a
    /// tunnel and are left alone.
    pub fn disconnect_lowest_tcp(
        &self,
        n: usize,
        now: Instant,
        among: &dyn Fn(SocketAddr) -> bool,
    ) -> usize {
        self.disconnect_lowest_of(n, now, |handle, peer| {
            peer.live_over_tcp() && handle.addr().is_some_and(among)
        })
    }

    fn disconnect_lowest_of(
        &self,
        n: usize,
        now: Instant,
        among: impl Fn(PeerHandle, &Peer) -> bool,
    ) -> usize {
        let mut ranked = self
            .states
            .iter()
            .filter(|e| among(*e.key(), e.value()))
            .filter_map(|e| Some((e.value().disconnect_rank(now)?, *e.key())))
            .collect::<Vec<_>>();
        ranked.sort_unstable();
        let closed = ranked.len().min(n);
        for (_, addr) in ranked.into_iter().take(n) {
            self.with_peer(addr, Peer::disconnect);
        }
        closed
    }

    // The peers on the peer list: every one but the web seeds.
    fn listed(&self) -> usize {
        self.states.len() - self.web_seeds.load(Ordering::Relaxed)
    }

    /// A connection to web seed `handle` begins: the seed joins the table,
    /// off the peer list, and is connecting. None while a connection to it
    /// is open. A seed banned for bad data is banned in [`WebSeeds`], and
    /// is not connected to again.
    ///
    /// [`WebSeeds`]: super::web_seed::WebSeeds
    pub fn admit_web_seed(&self, handle: PeerHandle) -> Option<(PeerRx, PeerTx)> {
        let _admission = self.admission.lock();
        let (tx, rx) = PeerTx::channel();
        if let Some(known) = self.with_peer_mut(handle, "admit_web_seed", |peer| {
            if matches!(
                peer.get_state(),
                PeerState::Connecting(_) | PeerState::Live(_)
            ) {
                return false;
            }
            peer.connecting(tx.clone(), self.next_connection(), self);
            true
        }) {
            return known.then_some((rx, tx));
        }
        let mut peer = Peer::new_web_seed(handle);
        self.count_in(handle, peer.get_state());
        peer.connecting(tx.clone(), self.next_connection(), self);
        self.web_seeds.fetch_add(1, Ordering::Relaxed);
        self.states.insert(handle, peer);
        Some((rx, tx))
    }

    // Forgets the peers `displace` allows, lowest-ranked first, until the
    // list holds fewer than `fewer_than`; returns whether it does. Connected
    // peers and web seeds, which are on no peer list, are never forgotten.
    // The index holds the rest in the order they go, so this reads as many
    // as go. Under the admission lock.
    fn erase_to(&self, displace: Displace, fewer_than: usize) -> bool {
        let excess = (self.listed() + 1).saturating_sub(fewer_than);
        if excess == 0 {
            return true;
        }
        let victims = self.index.lock().erase_victims(displace, excess);
        for addr in victims {
            if let Some((_, peer)) = self
                .states
                .remove_if(&addr, |_, peer| peer.connected_out().is_none())
            {
                self.erased(addr, &peer);
            }
        }
        self.listed() < fewer_than
    }

    /// The `n` peers [`Self::erase_to`] forgets first of those `displace`
    /// allows, as the index holds them.
    #[cfg(test)]
    fn erase_victims(&self, displace: Displace, n: usize) -> BTreeSet<PeerHandle> {
        self.index
            .lock()
            .erase_victims(displace, n)
            .into_iter()
            .collect()
    }

    // `peer`, at `handle`, left the table: what was counted of it, its
    // place in the index, and the records of what it sent, go with it.
    fn erased(&self, handle: PeerHandle, peer: &Peer) {
        if !handle.is_listed() {
            self.web_seeds.fetch_sub(1, Ordering::Relaxed);
        }
        self.count_out(handle, peer.get_state());
        self.unindex(handle, peer);
        self.smart_ban.lock().forget(handle);
    }

    /// Piece `piece` failed its hash check and `blocks` are its blocks as
    /// read back: those of senders on the list are remembered, a sender
    /// that moved under the entry that holds it now
    /// ([`Self::for_senders`]). Returns the senders that had sent a block
    /// of it before with other bytes; see [`SmartBan::piece_failed`]. A
    /// sender no longer on the list blames nobody (libtorrent
    /// `smart_ban_plugin::on_read_failed_block`: "there is no peer with
    /// this address anymore").
    pub fn piece_failed(
        &self,
        piece: ValidPieceIndex,
        blocks: Vec<SentBlock>,
    ) -> BTreeSet<PeerHandle> {
        let _deciding = self.deciding();
        let mut smart_ban = self.smart_ban.lock();
        let moved = self.moved_senders_now(blocks.iter().map(SentBlock::sender));
        let known = blocks.into_iter().filter_map(|b| {
            if let Some(&now) = moved.get(&b.sender()) {
                return Some(b.sent_by(now));
            }
            self.states.contains_key(&b.sender()).then_some(b)
        });
        smart_ban.piece_failed(piece, known)
    }

    /// Where the peers among `senders` that are no longer listed under
    /// their handle are listed now: while peers at one address share one
    /// entry, a peer whose entry moved to another port of its address is
    /// the one entry at that address, when exactly one is there (libtorrent
    /// changes the port of the one `torrent_peer` in place,
    /// `peer_list::update_peer_port`, and the smart ban finds a sender by
    /// its address, `smart_ban_plugin::on_read_failed_block`). A sender
    /// still listed, or one with several entries or none at its address,
    /// is left out. Walks the list once, and only when a sender left it.
    ///
    /// `f` is called once for each peer among `senders`, with the handle it
    /// sent under and the one it is listed at now, and once only for a peer
    /// that sent under both. The senders are found and `f` runs under one
    /// hold of the admission lock, so no entry moves in between and what
    /// `f` does to the entry is not lost to a move. `f` takes no other
    /// admission lock and makes no disk or network call.
    pub(crate) fn for_senders(
        &self,
        senders: impl IntoIterator<Item = PeerHandle>,
        mut f: impl FnMut(PeerHandle, PeerHandle),
    ) {
        let senders: Vec<PeerHandle> = senders.into_iter().collect();
        let _deciding = self.deciding();
        let moved = self.moved_senders_now(senders.iter().copied());
        let mut done = HashSet::new();
        for sent in senders {
            let now = moved.get(&sent).copied().unwrap_or(sent);
            if done.insert(now) {
                f(sent, now);
            }
        }
    }

    /// Whether the list holds one peer an address.
    pub(crate) fn one_per_ip(&self) -> bool {
        !self
            .allow_multiple_connections_per_ip
            .load(Ordering::Relaxed)
    }

    // Where the senders that moved are listed now (see [`Self::for_senders`]),
    // with the admission lock held.
    fn moved_senders_now(
        &self,
        senders: impl IntoIterator<Item = PeerHandle>,
    ) -> HashMap<PeerHandle, PeerHandle> {
        let gone: HashSet<PeerHandle> = senders
            .into_iter()
            .filter(|s| s.ip().is_some() && !self.states.contains_key(s))
            .collect();
        if gone.is_empty()
            || self
                .allow_multiple_connections_per_ip
                .load(Ordering::Relaxed)
        {
            return HashMap::new();
        }
        let ips: HashSet<IpAddr> = gone.iter().filter_map(|s| s.ip()).collect();
        // The one entry at each address, or none when there are several.
        let mut at: HashMap<IpAddr, Option<PeerHandle>> = HashMap::new();
        for e in self.states.iter() {
            let handle = *e.key();
            if let Some(ip) = handle
                .ip()
                .filter(|ip| handle.is_listed() && ips.contains(ip))
            {
                at.entry(ip)
                    .and_modify(|one| *one = None)
                    .or_insert(Some(handle));
            }
        }
        gone.into_iter()
            .filter_map(|s| Some((s, (*at.get(&s.ip()?)?)?)))
            .collect()
    }

    /// Piece `piece` passed its hash check: the records of its failures,
    /// which leave with it; see [`SmartBan::piece_passed`].
    pub fn piece_passed(&self, piece: ValidPieceIndex) -> Vec<SentBlock> {
        self.smart_ban.lock().piece_passed(piece)
    }

    /// When the connect loop may next connect to someone: a candidate at an
    /// address no connection holds back is due at `now`, or will be at a
    /// time, or none is there.
    pub fn next_candidate(&self, now: Instant) -> NextCandidate {
        self.index_blocking_now().next_candidate(now)
    }

    /// Returns once a connect candidate is due.
    pub async fn wait_for_candidate(&self) {
        loop {
            match self.next_candidate(Instant::now()) {
                NextCandidate::Due => return,
                NextCandidate::At(at) => {
                    tokio::select! {
                        _ = tokio::time::sleep_until(at) => {}
                        _ = self.candidates_changed.notified() => {}
                    }
                }
                NextCandidate::None => self.candidates_changed.notified().await,
            }
        }
    }

    /// Returns once the connect candidates may have changed, or a dial to a
    /// swarm peer ended (went live or failed).
    pub async fn candidates_changed(&self) {
        self.candidates_changed.notified().await
    }

    /// How many dials to swarm peers are under way. Web seeds are not
    /// counted: a connection to one is no TCP dial the connect loop waits on.
    pub(crate) fn dialling(&self) -> usize {
        self.dialling.load(Ordering::Relaxed)
    }

    /// The number of the next connection made to or by a peer.
    pub(crate) fn next_connection(&self) -> ConnectionNo {
        ConnectionNo::after(self.connections_made.fetch_add(1, Ordering::Relaxed))
    }

    /// Starts connecting to the connect candidate due at `now` that ranks
    /// first ([`Peer::connect_rank`]), at an address no connection is at.
    /// Under the admission lock, so none comes from there meanwhile. A list
    /// grown to its low watermark first forgets erase candidates,
    /// lowest-ranked first, until it is under it (libtorrent
    /// `peer_list::find_connect_candidates`).
    pub fn connect_next(&self, now: Instant) -> Option<(PeerHandle, PeerRx, PeerTx, ConnectionNo)> {
        let _admission = self.admission.lock();
        self.erase_to(Displace::EraseCandidates, PEERLIST_LOW_WATERMARK);
        loop {
            let addr = self.connect_pick(now)?;
            if self.left_off_network(addr) {
                continue;
            }
            // The index is let go before the entry is taken. A peer it holds
            // that is not due after all, or is gone, is filed again from
            // what it is, so the next pick does not choose it again.
            match self.with_peer_mut(addr, "connect_next", |peer| {
                let connecting = peer.connect_if_due(now, self);
                if connecting.is_none() {
                    self.refile(peer);
                }
                connecting
            }) {
                Some(Some((rx, tx, connection))) => return Some((addr, rx, tx, connection)),
                Some(None) => {}
                None => self.index.lock().file(addr, None),
            }
        }
    }

    // The candidate [`Self::connect_next`] connects to at `now`, as the
    // index holds it.
    fn connect_pick(&self, now: Instant) -> Option<PeerHandle> {
        self.rebase();
        self.index.lock().first_due(now)
    }

    /// The candidate [`Self::connect_next`] connects to at `now`, without
    /// connecting.
    #[cfg(test)]
    pub(crate) fn connect_pick_indexed(&self, now: Instant) -> Option<PeerHandle> {
        self.connect_pick(now)
    }

    /// Settles a peer whose connection closed; see [`Peer::connection_closed`].
    /// The peer, or another at its address, may be a connect candidate now.
    pub fn connection_closed(
        &self,
        peer: &mut Peer,
        closed_at: Instant,
        failed: bool,
        finished: bool,
    ) {
        peer.connection_closed(closed_at, failed, finished, self);
        self.candidates_changed.notify_one();
    }

    /// `peer`, whose connection closed (see [`Peer::connection_closing`]),
    /// settles: a connect candidate again when `needed`.
    pub fn settle_closed(&self, peer: &mut Peer, needed: bool) {
        peer.settle_closed(needed, self);
        self.candidates_changed.notify_one();
    }

    /// The peer's connection completed its handshake and carried a message.
    pub fn connection_delivered(&self, addr: PeerHandle) {
        self.with_peer_mut(addr, "connection_delivered", |peer| peer.delivered(self));
    }

    /// Upload mode was left: every peer with no connection that is not
    /// banned may be connected to at once, its failures in a row kept, and
    /// the connect loop is woken (libtorrent `torrent::set_upload_mode`
    /// clears every `torrent_peer::last_connected` to force a fast
    /// reconnect after leaving upload mode). One walk of the list per leave.
    pub fn reconnect_after_upload_mode(&self) {
        let deciding = self.deciding();
        for mut e in self.states.iter_mut() {
            let banned = self.is_entry_banned(*e.key(), e.value().outgoing_address);
            let peer = e.value_mut();
            if !banned && peer.forget_last_close() {
                self.reindex(peer);
            }
        }
        drop(deciding);
        self.candidates_changed.notify_one();
    }

    /// We want the peers we let go again.
    pub fn requeue_not_needed(&self) {
        let deciding = self.deciding();
        for mut peer in self.states.iter_mut() {
            peer.value_mut().needed_again(self);
        }
        drop(deciding);
        self.candidates_changed.notify_one();
    }
    pub fn with_peer<R>(&self, addr: PeerHandle, f: impl FnOnce(&Peer) -> R) -> Option<R> {
        self.states.get(&addr).map(|e| f(e.value()))
    }

    pub fn with_peer_mut<R>(
        &self,
        addr: PeerHandle,
        reason: &'static str,
        f: impl FnOnce(&mut Peer) -> R,
    ) -> Option<R> {
        use crate::torrent_state::utils::timeit;
        timeit(reason, || self.states.get_mut(&addr))
            .map(|e| f(TimedExistence::new(e, reason).value_mut()))
    }

    pub fn with_live<R>(&self, addr: PeerHandle, f: impl FnOnce(&LivePeerState) -> R) -> Option<R> {
        self.with_peer(addr, |peer| peer.get_live().map(f))
            .flatten()
    }

    pub fn with_live_mut<R>(
        &self,
        addr: PeerHandle,
        reason: &'static str,
        f: impl FnOnce(&mut LivePeerState) -> R,
    ) -> Option<R> {
        self.with_peer_mut(addr, reason, |peer| peer.get_live_mut().map(f))
            .flatten()
    }

    // The live peers as they stand now. The set's lock is let go before any
    // entry of `states` is taken.
    fn live_handles(&self) -> Vec<PeerHandle> {
        self.live.lock().iter().copied().collect()
    }

    /// Runs `f` on every live peer, web seeds too, one entry held at a
    /// time. Visits the live peers alone, not the whole list.
    pub(crate) fn for_each_live(&self, mut f: impl FnMut(PeerHandle, &Peer, &LivePeerState)) {
        for handle in self.live_handles() {
            if let Some(e) = self.states.get(&handle)
                && let Some(live) = e.value().get_live()
            {
                f(handle, e.value(), live);
            }
        }
    }

    /// [`Self::for_each_live`], with the peer to change.
    pub(crate) fn for_each_live_mut(&self, mut f: impl FnMut(PeerHandle, &mut Peer)) {
        for handle in self.live_handles() {
            if let Some(mut e) = self.states.get_mut(&handle)
                && e.value().get_live().is_some()
            {
                f(handle, e.value_mut());
            }
        }
    }

    /// The peers our PEX messages list, each where it listens, with what
    /// the message says of it (libtorrent `ut_pex_plugin::tick`,
    /// `send_peer`): every connected peer whose listening address we know,
    /// as we connected to it there or it told us; never a web seed. Built
    /// once and shared by every connection's message until a change that
    /// can alter it ([`Self::pex_changed`]).
    pub fn pex_listed(&self) -> PexListed {
        let mut cache = self.pex_cache.lock();
        // Read before the build: a change during it moves the version on,
        // so the next call builds again.
        let version = self.pex_version.load(Ordering::Acquire);
        if let Some((built_at, listed)) = &*cache
            && *built_at == version
        {
            return listed.clone();
        }
        let listed = Arc::new(self.pex_listed_now());
        *cache = Some((version, listed.clone()));
        listed
    }

    /// Something [`Self::pex_listed`] returns may have changed: a peer went
    /// live or left it, or a live peer's listen address or advertised PEX
    /// flags changed. Called while the changed entry is held, or after the
    /// change.
    pub(crate) fn pex_changed(&self) {
        self.pex_version.fetch_add(1, Ordering::Release);
        self.pex_moved.notify_waiters();
    }

    /// The I2P peers an I2P PEX message names, at most `most` of them,
    /// each by its destination's hash (libtorrent v2.1.2
    /// src/i2p_pex.cpp:40-52, `include_peer`): every peer connected over
    /// I2P past its handshake on a link we made, or that named its listen
    /// port on its own link. A peer another source named does not count by
    /// that alone. In the order they came to be named; the walk reads
    /// those it returns, not the other live peers.
    pub(crate) fn i2p_pex_listed(&self, most: usize) -> Vec<DestHash> {
        let Some(book) = &self.book else {
            return Vec::new();
        };
        let mut listed = Vec::new();
        let mut seen = HashSet::new();
        let mut at: usize = 0;
        while listed.len() < most {
            // Read off in runs, so no entry of `states` is taken while the
            // set is held.
            let run: Vec<PeerHandle> = {
                let set = self.i2p_listed.lock();
                let end = set.len().min(at.saturating_add(most - listed.len()));
                (at..end)
                    .filter_map(|i| set.get_index(i).copied())
                    .collect()
            };
            if run.is_empty() {
                break;
            }
            at += run.len();
            for handle in run {
                let lists = self.states.get(&handle).is_some_and(|e| {
                    e.value().get_live().is_some_and(|live| {
                        live.connection_kind == ConnectionKind::I2p && live.i2p_pex_lists()
                    })
                });
                if lists
                    && let Some(Endpoint::I2p(hash)) = book.endpoint(handle)
                    && seen.insert(hash)
                {
                    listed.push(hash);
                }
            }
        }
        listed
    }

    // [`Self::pex_listed`] built now, from the live peers.
    fn pex_listed_now(&self) -> HashMap<SocketAddr, u8> {
        let mut listed = HashMap::new();
        self.for_each_live(|handle, peer, live| {
            if handle.is_gossiped()
                && let Some(addr) = peer.outgoing_address
            {
                listed.insert(addr, live.advertised_pex_flags());
            }
        });
        listed
    }

    // [`Self::pex_listed`] read off the whole list.
    #[cfg(test)]
    pub(crate) fn pex_listed_walked(&self) -> HashMap<SocketAddr, u8> {
        self.states
            .iter()
            .filter(|e| e.key().is_gossiped())
            .filter_map(|e| {
                let peer = e.value();
                let flags = peer.get_live()?.advertised_pex_flags();
                Some((peer.outgoing_address?, flags))
            })
            .collect()
    }

    pub fn drop_peer(&self, handle: PeerHandle) -> Option<Peer> {
        let mut p = self.states.remove(&handle).map(|r| r.1)?;
        self.erased(handle, &p);
        p.set_indexed(Indexed::default());
        Some(p)
    }

    /// Counts a peer at `addr` in `state` into the torrent and session peer
    /// stats, its address into the connected ones when it has a connection,
    /// and, when it is live, its bitfield into the piece availability.
    pub(super) fn count_in(&self, addr: PeerHandle, state: &PeerState) {
        for counter in [&*self.session_stats, &*self.stats] {
            counter.inc(state);
        }
        if let Some(at) = connected_peer(addr, state) {
            self.index.lock().connection_opened(at);
        }
        if matches!(state, PeerState::Connecting(_)) && addr.is_listed() {
            self.dialling.fetch_add(1, Ordering::Relaxed);
        }
        if let PeerState::Live(live) = state {
            self.live.lock().insert(addr);
            if live.connection_kind == ConnectionKind::I2p && live.i2p_pex_lists() {
                self.i2p_listed.lock().insert(addr);
            }
            self.pex_changed();
            self.availability.add(&live.bitfield, live.counted);
            self.went_live.notify_one();
            #[cfg(test)]
            self.live_changed.notify_waiters();
        }
    }

    /// Takes back what [`Self::count_in`] counted for a peer leaving `state`.
    /// Every way a connection ends passes here once, through
    /// [`Peer::set_state`] or the peer leaving the list.
    pub(super) fn count_out(&self, addr: PeerHandle, state: &PeerState) {
        for counter in [&*self.session_stats, &*self.stats] {
            counter.dec(state);
        }
        if let Some(at) = connected_peer(addr, state) {
            self.index.lock().connection_closed(at);
        }
        // A dial that ends, live or not, wakes the connect loop: one waiting
        // on dials under way looks again, and waits idle once none is.
        if matches!(state, PeerState::Connecting(_)) && addr.is_listed() {
            self.dialling.fetch_sub(1, Ordering::Relaxed);
            self.candidates_changed.notify_one();
        }
        if let PeerState::Live(live) = state {
            self.live.lock().swap_remove(&addr);
            self.i2p_listed.lock().swap_remove(&addr);
            self.pex_changed();
            self.availability.remove(&live.bitfield, live.counted);
            let mut ids = self.peer_ids.lock();
            if ids.get(&live.peer_id()) == Some(&addr) {
                ids.remove(&live.peer_id());
            }
        }
    }

    /// The live connection at `handle`, which we made when `outgoing`, sent
    /// `peer_id` in its handshake, and `ours` is the id we sent. One
    /// connection holds each id. When another holds it, the end with the
    /// greater id keeps the connection it made, so both ends close the
    /// same one: this connection takes the id when it is outgoing and the
    /// peer's id is below ours, or incoming and above it; else it is
    /// refused (libtorrent `bt_peer_connection::on_receive`, "read_peer_id",
    /// with `allow_multiple_connections_per_pid` off). Our own id is the
    /// self connection, which ends on its own rule, and is held by none.
    pub(crate) fn claim_peer_id(
        &self,
        handle: PeerHandle,
        peer_id: Id20,
        outgoing: bool,
        ours: Id20,
    ) -> PeerIdClaim {
        if peer_id == ours {
            return PeerIdClaim::Held;
        }
        match self.peer_ids.lock().entry(peer_id) {
            std::collections::hash_map::Entry::Vacant(at) => {
                at.insert(handle);
                PeerIdClaim::Held
            }
            std::collections::hash_map::Entry::Occupied(at) if *at.get() == handle => {
                PeerIdClaim::Held
            }
            std::collections::hash_map::Entry::Occupied(mut at) => {
                if (peer_id < ours) == outgoing {
                    PeerIdClaim::TakenFrom(at.insert(handle))
                } else {
                    PeerIdClaim::Refused
                }
            }
        }
    }

    /// The peer sent its BITFIELD. A second one replaces the first: the old
    /// pieces leave the availability before the new ones join it.
    pub fn update_bitfield(&self, handle: PeerHandle, bitfield: BF) -> Option<()> {
        self.with_live_mut(handle, "update_bitfield", |live| {
            self.availability.remove(&live.bitfield, live.counted);
            live.held = bitfield.count_ones();
            live.bitfield = bitfield;
            live.counted = match live.has_full_torrent(self.total_pieces as usize) {
                true => Counted::Whole,
                false => Counted::Pieces,
            };
            self.availability.add(&live.bitfield, live.counted);
            live.forget_refusals();
            self.update_seeder_flag(live);
        })
    }

    /// Whether a peer that says it has every piece, or none, already stands
    /// so: only what it refused is forgotten then, as with any bitfield.
    pub(crate) fn says_again(&self, handle: PeerHandle, all: bool) -> Option<bool> {
        let total = self.total_pieces as usize;
        self.with_live_mut(handle, "says_again", |live| {
            let again =
                live.bitfield.len() >= total && live.held == if all { total } else { 0 };
            if again {
                live.forget_refusals();
            }
            again
        })
    }

    /// The peer sent HAVE for `piece`. A peer that sent no bitfield had
    /// nothing until now. A HAVE for a piece the peer already has changes
    /// nothing, unless the peer had refused it to us.
    pub(crate) fn peer_has(&self, handle: PeerHandle, piece: ValidPieceIndex) -> Option<Have> {
        self.with_live_mut(handle, "peer_has", |live| {
            let refused = live.announced(piece);
            if live.bitfield.replace(piece.get_usize(), true) {
                return if refused {
                    Have::Reoffered
                } else {
                    Have::Known
                };
            }
            live.held += 1;
            let seeder = live.seeder;
            self.update_seeder_flag(live);
            // Once whole, a peer that had lost a piece stays counted by them.
            let whole = live.seeder && live.counted == Counted::Pieces;
            if whole {
                live.counted = Counted::Whole;
            }
            self.availability
                .peer_has(piece.get_usize(), whole.then_some(&*live.bitfield));
            if live.seeder != seeder {
                Have::Completed
            } else {
                Have::Gained
            }
        })
    }

    /// The peer sent DONT_HAVE for `piece`: it leaves the peer's pieces and
    /// the availability, and a seeder is one no longer (libtorrent
    /// `peer_connection::incoming_dont_have`, `torrent::peer_lost`). One
    /// for a piece the peer does not have changes nothing.
    pub fn peer_lost(&self, handle: PeerHandle, piece: ValidPieceIndex) -> Option<()> {
        self.with_live_mut(handle, "peer_lost", |live| {
            if !live.bitfield.replace(piece.get_usize(), false) {
                return;
            }
            live.held = live.held.saturating_sub(1);
            self.update_seeder_flag(live);
            let was_whole = live.counted == Counted::Whole;
            if was_whole {
                live.counted = Counted::Broken;
            }
            self.availability
                .peer_lost(piece.get_usize(), was_whole.then_some(&*live.bitfield));
        })
    }

    // Recompute the cached "this peer has the full torrent" flag after its bitfield
    // changed, keeping the aggregate seeder counters in sync, and stamp the new
    // pieces. Must be called on every bitfield change of a live peer.
    fn update_seeder_flag(&self, live: &mut LivePeerState) {
        live.pieces_stamp = super::peer::next_pieces_stamp();
        let seeder = live.has_full_torrent(self.total_pieces as usize);
        if seeder == live.seeder {
            return;
        }
        live.seeder = seeder;
        self.pex_changed();
        self.stats.seeder_flag_changed(seeder);
        self.session_stats.seeder_flag_changed(seeder);
    }

    pub(crate) fn on_steal(
        &self,
        from_peer: PeerHandle,
        to_peer: PeerHandle,
        stolen_idx: ValidPieceIndex,
    ) {
        self.with_peer(to_peer, |p| {
            atomic_inc(&p.stats.counters.times_i_stole);
        });
        self.with_peer(from_peer, |p| {
            atomic_inc(&p.stats.counters.times_stolen_from_me);
        });
        self.stats.inc_steals();
        self.session_stats.inc_steals();

        self.with_live_mut(from_peer, "send_cancellations", |live| {
            live.cancel_inflight_requests_for_piece(stolen_idx);
        });
    }

    /// Tells every live peer that we have `piece` now, one that has it too: a
    /// super-seeding peer hands us its next piece once we report the last
    /// (libtorrent `peer_connection::announce_piece`,
    /// peer_connection.cpp:1007-1037, with `send_redundant_have` on, as
    /// settings_pack.cpp:138 sets it; the super-seed's side is
    /// `incoming_have`, :2032-2034). Choking and interest, either way, do not
    /// count.
    ///
    /// Not told: a connection still in its handshake, which is not live, and
    /// one whose first bitfield is not written yet, which holds the piece
    /// (`bt_peer_connection::write_have`, bt_peer_connection.cpp:2626-2628);
    /// nor a web seed (web_connection_base.hpp:62). libtorrent closes a
    /// connection of no use to either side here (`disconnect_if_redundant`);
    /// ours is closed by its requester, behind the HAVE.
    ///
    /// The HAVE goes on the peer's own unbounded writer queue, so a slow
    /// connection receives it late but never loses it.
    pub(crate) fn announce_have(&self, piece: ValidPieceIndex) {
        self.for_each_live(|_, _, live| {
            if live.hears_haves() {
                live.tx.have(piece.get());
            }
        });
    }

    /// Tells every live peer that takes upload_only whether we only upload
    /// now (libtorrent `torrent::send_upload_only`).
    pub(crate) fn send_upload_only(&self, enabled: bool) {
        self.for_each_live(|_, _, live| {
            if live.supports_upload_only {
                live.tx.upload_only(enabled);
            }
        });
    }
}

#[cfg(test)]
mod tests;
