// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
};

use parking_lot::Mutex;
use url::Url;

use crate::core::{
    hash_id::Id20,
    peer_id::{generate_azereus_style, url_random},
};
use crate::crate_version;
use crate::torrent_state::stats::TorrentTotals;
use crate::tracker::{AnnounceShape, Leg};

/// Every run and route keeps the same torrent-specific peer id suffix and
/// tracker key. WebRTC always uses the Weaver prefix. Other transports use
/// the configured profile. Each HTTP tracker keeps its own returned id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    /// Its peer id in handshakes and announces.
    pub peer_id: Id20,
    /// The `key` of its announces: one per torrent, whatever hash it
    /// announces under.
    pub tracker_key: u32,
    /// The `v` of its extended handshake.
    pub version: String,
    /// The User-Agent of its HTTP announces and web-seed requests.
    pub user_agent: String,
    /// What each HTTP tracker gave it to be known by.
    pub tracker_ids: TrackerIds,
    /// Whether a tracker has been told it completed.
    pub completion: Completion,
    /// Where its announces stood when a route move took it from its last
    /// session.
    pub announcing: Announcing,
    /// How its announces are written.
    pub shape: &'static AnnounceShape,
}

/// The `tracker id` each HTTP tracker last gave a torrent, sent back on every
/// later announce to it. Every copy of an identity holds the same one, so it
/// lasts as long as the identity is kept: across pauses, tracker tasks and
/// sessions, not past the process. It is what the torrent was told, not who
/// it is: two identities compare equal whatever theirs hold.
#[derive(Clone, Default)]
pub struct TrackerIds(Arc<Mutex<HashMap<Url, Vec<u8>>>>);

impl TrackerIds {
    /// The id `tracker` last gave, if any.
    pub(crate) fn get(&self, tracker: &Url) -> Option<Vec<u8>> {
        self.0.lock().get(tracker).cloned()
    }

    /// `tracker` gave `id`: it is sent back from now on.
    pub(crate) fn set(&self, tracker: &Url, id: &[u8]) {
        self.0.lock().insert(tracker.clone(), id.to_vec());
    }
}

impl PartialEq for TrackerIds {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for TrackerIds {}

/// Whether the torrent's trackers have been told it completed (libtorrent
/// `torrent::m_complete_sent`). Kept as [`TrackerIds`] is: every copy of an
/// identity holds the same one, so a `completed` no tracker accepted before a
/// pause or a move to another session is still owed after it. It does not
/// outlast the process, as libtorrent writes no `m_complete_sent` to resume
/// data. Two identities compare equal whatever theirs hold.
#[derive(Clone, Default)]
pub struct Completion(Arc<AtomicU8>);

/// No check of the torrent's pieces has ended under this identity.
const UNCHECKED: u8 = 0;
/// A check found the torrent short of a seed, and no tracker has accepted
/// `completed` since: once a seed, it owes one.
const UNSENT: u8 = 1;
/// A tracker accepted `completed`, or a check found a seed.
const SENT: u8 = 2;

impl Completion {
    /// A tracker accepted `completed`, or none need be told it
    /// (libtorrent `m_complete_sent`). Until a check of its pieces ends a
    /// torrent has sent none, as libtorrent's starts false.
    pub(crate) fn is_sent(&self) -> bool {
        self.0.load(Ordering::Relaxed) == SENT
    }

    /// A tracker accepted `completed` (libtorrent `torrent::tracker_response`,
    /// torrent.cpp:3608-3613, v2.0.15): no tracker is sent another.
    pub(crate) fn sent(&self) {
        self.0.store(SENT, Ordering::Relaxed);
    }

    /// A check of the torrent's pieces ended and found it a `seed` or not;
    /// `full` when it trusted nothing saved (a forced recheck, or the
    /// restart after an error). A seed found by the first check, or by a
    /// full one, is taken to have sent `completed` when it finished
    /// (libtorrent `torrent::files_checked`, torrent.cpp:8807-8820, v2.0.15).
    /// Any other check keeps what came before: a torrent added to another
    /// session under this identity still owes the `completed` it owed.
    pub(crate) fn checked(&self, seed: bool, full: bool) {
        let _ = self
            .0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |state| match state {
                _ if seed && (full || state == UNCHECKED) => Some(SENT),
                UNCHECKED => Some(UNSENT),
                _ => None,
            });
    }
}

impl PartialEq for Completion {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for Completion {}

impl std::fmt::Debug for Completion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Completion")
            .field(&self.0.load(Ordering::Relaxed))
            .finish()
    }
}

/// Where a torrent's announces stood when a route move, or an outage of its
/// route, took it out of one session to add it to another: neither is a
/// start, so the new session's announces go on from there. Its counters go on
/// from the totals its last start counted from, a tracker that answered
/// `started` hears no other one, and none is asked before it may be. Kept as
/// [`TrackerIds`] is; the session the torrent is added to takes it, and a run
/// that is a start forgets it.
#[derive(Clone, Default)]
pub struct Announcing(Arc<Mutex<History>>);

#[derive(Default)]
struct History {
    handed: Option<Handed>,
    /// How many times what came before was forgotten.
    starts: u64,
    closing: HashMap<(Id20, Url), Arc<SocketExit>>,
}

impl History {
    /// What was handed over by the peer `peer_id`, which takes it. What
    /// another left is no use to it, and is dropped.
    fn handed_to(&mut self, peer_id: Id20) -> Option<&mut Handed> {
        self.handed.take_if(|handed| handed.peer_id != peer_id);
        self.handed.as_mut()
    }
}

/// Where a torrent's announces stood as its leave of a session began (see
/// [`Announcing::leaving`]). Its handover counts only while they still do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Leave(u64);

/// A move waits for its own stop write or, on failure, the old stream's
/// destruction. A started reply can arrive after the handover snapshot.
#[derive(Default)]
pub(crate) struct SocketExit {
    pub done: tokio_util::sync::CancellationToken,
    pub started: AtomicBool,
}

/// The trackers that answered `started` under each hash, over each leg,
/// with the corrupt and redundant bytes the torrent had counted when it was
/// sent over it. A leg that never answered one is not listed, so it is
/// sent `started` after the move.
pub(crate) type Started = HashMap<(Id20, Url, Leg), (u64, u64)>;

/// What announcing to one tracker has come to, which the run that goes on
/// keeps to: libtorrent keeps it in the tracker's `announce_infohash`, which
/// no change of the route resets (announce_entry.cpp:240-262, v2.1).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Waits {
    /// Failures in a row since it last accepted an announce.
    pub fails: u8,
    /// No regular announce goes to it before this.
    pub next_announce: tokio::time::Instant,
    /// No announce goes to it before this but one owed `completed`.
    pub min_announce: tokio::time::Instant,
    /// The listen ports it was last told.
    pub told: crate::tracker::ToldPorts,
}

/// What the announces under every hash leave to the run that goes on.
#[derive(Default)]
pub(crate) struct Going {
    /// The trackers that answered `started`, under each hash.
    pub started: Started,
    /// When each tracker may be asked again, under each hash, whether it
    /// ever answered or not.
    pub waits: HashMap<(Id20, Url), Waits>,
}

/// What the announces under one hash go on from.
#[derive(Default)]
pub(crate) struct GoingOn {
    pub started: HashMap<(Url, Leg), (u64, u64)>,
    pub waits: HashMap<Url, Waits>,
}

/// What [`Announcing`] holds between two sessions.
#[derive(Default)]
struct Handed {
    /// Who the announces were from: another client's go on from none.
    peer_id: Id20,
    /// What the torrent had moved when its announces began counting, in the
    /// totals the new session is added with.
    from: Option<TorrentTotals>,
    going: Going,
}

impl Announcing {
    pub(crate) fn closing_sockets(
        &self,
        sockets: impl Iterator<Item = ((Id20, Url), Arc<SocketExit>)>,
    ) {
        let mut state = self.0.lock();
        state.closing.retain(|_, exit| !exit.done.is_cancelled());
        state.closing.extend(sockets);
    }

    pub(crate) async fn wait_for_socket(&self, hash: Id20, url: &Url) -> bool {
        let key = (hash, url.clone());
        loop {
            let done = {
                let mut state = self.0.lock();
                let Some(exit) = state.closing.get(&key) else {
                    return false;
                };
                if exit.done.is_cancelled() {
                    let started = state.handed.is_some() && exit.started.load(Ordering::Acquire);
                    state.closing.remove(&key);
                    return started;
                }
                exit.done.clone()
            };
            done.cancelled().await;
        }
    }

    /// The torrent begins to leave its session, to go on in another. A stop
    /// asked from here on makes the next announces a start, though the
    /// handover comes after it.
    pub fn leaving(&self) -> Leave {
        Leave(self.0.lock().starts)
    }

    /// The torrent `peer_id` leaves its session to go on in another: its
    /// announces counted from `from`, and `take` ends them there and gives
    /// what they leave, or none when none announces.
    /// Nothing is taken when the torrent was stopped since `leave`: its run
    /// then ends as any stopped one does. The look and the store are one, so
    /// a stop comes before both or after both. False when nothing is handed
    /// over.
    pub(crate) fn hand_over(
        &self,
        leave: Leave,
        peer_id: Id20,
        from: TorrentTotals,
        take: impl FnOnce() -> Option<Going>,
    ) -> bool {
        let mut state = self.0.lock();
        if state.starts != leave.0 {
            return false;
        }
        state.handed = take().map(|going| Handed {
            peer_id,
            from: Some(from),
            going,
        });
        state.handed.is_some()
    }

    /// The torrent left its session by any other way than a move, or joins
    /// the next one paused, or is stopped while in none: its next announces
    /// are a start.
    pub fn forget(&self) {
        let mut state = self.0.lock();
        state.handed = None;
        state.starts += 1;
    }

    /// `tracker`, or every tracker, is asked as the torrent's announces go
    /// on, whatever its last session left it to wait.
    pub(crate) fn ask_now(&self, tracker: Option<&Url>) {
        if let Some(handed) = &mut self.0.lock().handed {
            handed
                .going
                .waits
                .retain(|(_, url), _| tracker.is_some_and(|asked| asked != url));
        }
    }

    /// What the announces of the session taking the torrent count from,
    /// if it was handed over by the peer that takes it, `peer_id`.
    pub(crate) fn take_from(&self, peer_id: Id20) -> Option<TorrentTotals> {
        let mut state = self.0.lock();
        state.handed_to(peer_id)?.from.take()
    }

    /// What the announces of `peer_id` under `info_hash` left as it left its
    /// last session, taken by the announces that go on under it.
    pub(crate) fn take_going(&self, peer_id: Id20, info_hash: Id20) -> GoingOn {
        let mut state = self.0.lock();
        let mut taken = GoingOn::default();
        let Some(handed) = state.handed_to(peer_id) else {
            return taken;
        };
        for ((_, url, leg), at) in handed
            .going
            .started
            .extract_if(|(hash, ..), _| *hash == info_hash)
        {
            taken.started.insert((url, leg), at);
        }
        for ((_, url), waits) in handed
            .going
            .waits
            .extract_if(|(hash, _), _| *hash == info_hash)
        {
            taken.waits.insert(url, waits);
        }
        taken
    }
}

impl PartialEq for Announcing {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for Announcing {}

impl std::fmt::Debug for Announcing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Announcing")
            .field(&self.0.lock().handed.as_ref().map(|h| h.going.waits.len()))
            .finish()
    }
}

impl std::fmt::Debug for TrackerIds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("TrackerIds")
            .field(&self.0.lock().len())
            .finish()
    }
}

impl Identity {
    /// The same client under a fresh peer id and tracker key: the eight
    /// bytes that name the client and the shape of its announces are kept,
    /// the rest drawn anew.
    pub fn same_client(&self) -> Self {
        let mut peer_id = [0u8; 20];
        peer_id[..8].copy_from_slice(&self.peer_id.0[..8]);
        url_random(&mut peer_id[8..]);
        Self {
            peer_id: Id20::new(peer_id),
            tracker_key: crate::random::draw(),
            version: self.version.clone(),
            user_agent: self.user_agent.clone(),
            tracker_ids: TrackerIds::default(),
            completion: Completion::default(),
            announcing: Announcing::default(),
            shape: self.shape,
        }
    }
}

impl Default for Identity {
    // This build, under a fresh peer id and tracker key.
    fn default() -> Self {
        Self {
            peer_id: generate_azereus_style(*b"WV", crate_version!()),
            tracker_key: crate::random::draw(),
            version: crate::client_name_and_version().to_owned(),
            user_agent: crate::client_name_and_version().to_owned(),
            tracker_ids: TrackerIds::default(),
            completion: Completion::default(),
            announcing: Announcing::default(),
            shape: &AnnounceShape::WEAVER,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_same_client_keeps_the_fingerprint_and_draws_the_rest() {
        let identity = Identity {
            peer_id: generate_azereus_style(*b"qB", (5, 2, 3, 0)),
            tracker_key: 1,
            version: "qBittorrent/5.2.3".into(),
            user_agent: "qBittorrent/5.2.3".into(),
            tracker_ids: TrackerIds::default(),
            completion: Completion::default(),
            announcing: Announcing::default(),
            shape: &crate::tracker::qbittorrent::SHAPE,
        };
        let same = identity.same_client();
        assert_eq!(&same.peer_id.0[..8], b"-qB5230-");
        assert_ne!(same.peer_id, identity.peer_id);
        assert_eq!(same.shape, identity.shape);
        assert_eq!(
            (same.version.as_str(), same.user_agent.as_str()),
            ("qBittorrent/5.2.3", "qBittorrent/5.2.3")
        );
    }
}
