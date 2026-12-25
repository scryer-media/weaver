// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One tag space per destination. A new sender has to prove control of
//! a static key in its signed LeaseSet before it can reach the stream layer.

use super::{
    Because, Dropped, Error, Result,
    records::{Cache, Keys},
};
use crate::driver::metrics::Discard;
use crate::events::{Event, Garlic, Outbox, SessionPhase, Side, Stall};
use crate::{
    DestHash, Env,
    budget::{Budget, Charge, Class, Shrink, Storage},
};
use bytes::Bytes;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::num::NonZeroU32;

mod openings;
mod replied;
use super::spent::Spent;
use crate::tunnels::replay::Replay;
use openings::Openings;
use replied::{Handshake, Replied};
use weaver_i2p_proto::{
    i2np::{Header, Message, MessageType, expired},
    lease::{self, Key, Lease},
    noise::{MlKem, X25519},
    ratchet::{
        self, Ephemeral, Initiator, Responder, Session, Suite, TagChange,
        payload::{self, Block},
    },
    session::Origin,
};

const PER_PEER: usize = 4;
/// The most openings that name no sender read in a second: i2pd reads one
/// incoming session each 200 ms (`INCOMING_SESSIONS_MINIMAL_INTERVAL`,
/// Garlic.h:62, Garlic.cpp:545-551).
const UNNAMED: u8 = 5;
/// As i2pd's `ECIESX25519_INACTIVITY_TIMEOUT` and `_RESTART_TIMEOUT`: a
/// send on a session that has received nothing for 90 s, and was set up
/// more than 120 s ago, opens a new session instead. The far end may have
/// dropped the old one (a restart, its own expiry), and our messages on it
/// would go unread until it expired here. The old session still receives
/// until its own timer ends.
const INACTIVE: u32 = 90;
const RESTART: u32 = 120;
/// A session to a peer with a live stream that has opened nothing for this
/// long, while our messages went out unanswered or garlic no session could
/// open arrived, is replaced at the next send instead of after `INACTIVE`:
/// one end can no longer read the other, and the far stream gives up
/// before `INACTIVE` (i2pd after ten resends, 61 to 90 s in the lab). Two
/// of the far stream's first resends go unanswered in this time (i2pd and
/// Weaver start at a 9 s timeout), and i2pd has moved to another lease on
/// its second. Both routers read a new session's message from a peer they
/// hold a session with: Java I2P delivers its cloves whether or not it
/// replaces its own session (ECIESAEADEngine `decryptNewSession`, RatchetSKM
/// `addSession`), and so does i2pd (ECIESX25519AEADRatchetSession
/// `HandleNewIncomingSession`). Each replaces its own sending session only
/// when that one is older than two minutes (RatchetSKM
/// `SESSION_REPLACE_AGE`; i2pd `CanBeRestarted`, as `RESTART` here). The
/// session must itself be this old, so a peer's sessions are replaced at
/// most once in this time, whatever arrives.
const STALLED: u32 = 20;
/// How long an unanswered opening of ours is kept, with its reply tags.
/// The far end answers the first opening it reads, however many follow:
/// Java I2P replaces that session only once it is two minutes old
/// (RatchetSKM `SESSION_REPLACE_AGE`), i2pd likewise (`CanBeRestarted`). An
/// opener may drop a tagset for replies after three minutes (ECIES-X25519
/// "Parameters"; both routers do), so the shorter of the two bounds it.
const OPENING_LIFE: u32 = 120;
/// The reply tags an address keeps, without their keys, of openings of ours
/// that were answered: every tag of the last 128, each until its opening's
/// `OPENING_LIFE` ends. They are the tags that were used, and all those of
/// an opening whose handshake is no longer kept (`replied`). One client
/// with five torrents had 39 answered in its first two minutes.
const SPENT_TAGS: usize = 128 * ratchet::REPLY_TAGS;
/// While an opening is unanswered no other is sent to its peer for this
/// long: a new session message always takes a new ephemeral key, and the
/// specification lets the higher layer's messages queue instead ("Multiple
/// NS Messages"). It is the first resend timeout of the streaming layer in
/// Weaver, Java I2P and i2pd, so a lost opening is followed by another when
/// its packet is due again. One peer has at most
/// `OPENING_LIFE.div_ceil(OPENING_RESEND)` openings live.
pub(super) const OPENING_RESEND: u32 = 9;
// An address may always hold this many full ratchets beyond its first from
// the shared remainder, however many addresses share it.
const SHARE_FLOOR: usize = 4;
type Slot = (DestHash, u64);
type Rank = (bool, bool, u64);
// A tag and its u32 owner use twelve bytes plus a hash table control byte,
// with table growth and up to twice the live set before shrinking.
const TAG_BYTES: usize = 40;
// What one owner slot of an ended session holds, with its free index.
const HOLE_BYTES: usize = size_of::<Option<Slot>>() + size_of::<u32>();
// A session's entries in the peer, owner, expiry and eviction indexes, and
// its update queue.
const INDEX_BYTES: usize = size_of::<State>() + size_of::<Slot>() * 8 + 512;
// The most one session holds, with every tag of two windows indexed.
const SESSION_MAX: usize = ratchet::MAX_HELD + ratchet::MAX_TAGS * TAG_BYTES + INDEX_BYTES;
/// What a quiet session holds: what a committed peer with no session yet
/// is promised for its first.
pub(crate) const SESSION_QUIET: usize =
    ratchet::QUIET_HELD + ratchet::QUIET_TAGS * TAG_BYTES + INDEX_BYTES;
// The most one message adds to a session whose growth is allowed: what a
// committed session is promised beyond what it holds while it is busy.
const GROWTH_STEP: usize = ratchet::GROWTH_HELD + ratchet::GROWTH_TAGS * TAG_BYTES;

pub(super) struct Crypto {
    pub keys: Keys,
    pub cache: Cache,
    pub local: Bytes,
    published: u32,
    leases: Vec<Lease>,
    alternate: [Option<Bytes>; 2],
    revision: u64,
    pub(super) budget: Budget,
    tags: HashMap<[u8; 8], u32>,
    // Each session's slot in the tag index, reused once it ends.
    owners: Vec<Option<Slot>>,
    free: Vec<u32>,
    // The Sessions bytes for the owner slots of ended sessions, which no
    // session's own charge covers.
    holes: Storage,
    // Bytes all sessions, the opening buckets and the replay filter hold,
    // and the Sessions charge for what the allowances do not cover.
    held: usize,
    extra: Option<Charge>,
    peak: usize,
    peers: HashMap<Slot, State>,
    // The handshakes of our openings that were answered, until the
    // opening's own time: they open every further reply.
    replied: Replied,
    // Reply tags of those openings that were used, or whose handshake is
    // not kept, for the same time.
    spent: Spent<u32>,
    // When garlic for no session we hold last reached this address.
    unreadable: Option<NonZeroU32>,
    by_peer: HashMap<DestHash, VecDeque<Slot>>,
    timers: BTreeSet<(u32, Slot)>,
    retirement: BTreeSet<(u32, Slot)>,
    previous: HashMap<Slot, (u32, u16)>,
    // Evict remote-opened before local, then sessions that never carried
    // stream data, then the least recently used. A session to a peer with
    // a live stream is pinned (in the cache) and out of this order.
    lru: BTreeSet<(Rank, Slot)>,
    tick: u64,
    recent: Replay,
    // The second openings that named no sender were last read in, and how
    // many were read in it.
    unnamed: (u32, u8),
    openings: Openings,
    // Peers with an opening of ours sent less than `OPENING_RESEND` ago and
    // no session since, by when another may go, and the same by time.
    opened: HashMap<DestHash, u32>,
    windows: BTreeSet<(u32, DestHash)>,
    // Peers whose opening was answered since the pump last looked.
    answered: VecDeque<DestHash>,
    // Pending dials by peer. A peer with a live stream or a pending dial
    // is committed: its sessions are promised what they hold, and one
    // growth step each while busy; a quiet session while it has none.
    promises: HashMap<DestHash, u32>,
    // What the committed peers' sessions hold now.
    committed_held: usize,
    // Committed sessions whose receive rate needs more than the quiet span.
    committed_busy: usize,
    // Committed peers with no session.
    committed_empty: usize,
    // The Sessions permits backing the committed peers' allowance.
    promised: Option<Charge>,
    // When each busy session's receive rate is next looked at.
    quiet: BTreeSet<(u32, Slot)>,
    updates: BTreeSet<(u32, Slot)>,
    // After a publish, the next owner index to offer the new lease set
    // to: the sessions are reached a turn at a time, not in the publish.
    sweep: Option<(u32, usize)>,
    pub(super) events: Outbox,
    _address: crate::budget::Address,
}

/// Which slot a new session may take when it needs one.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Displace {
    /// Any slot the eviction order allows.
    Any,
    /// Only a free slot, or a slot that never carried data: the same
    /// peer's first, otherwise the least recently preferred of any peer
    /// it may replace. An opening the replay filter could not record could
    /// be a replay, so it never ends a session that is in use.
    Unused,
    /// A restart of this idle session: a free slot when one is to be had,
    /// so the old session still receives, otherwise this session itself.
    /// A restart never ends another session.
    Restart(Slot),
}

struct State {
    phase: Phase,
    remote: Key,
    owner: u32,
    expires: u32,
    // The session's place in the eviction order, unless it is pinned.
    recency: Option<Rank>,
    // Bytes this session holds.
    held: usize,
    sent: u64,
    local: bool,
    carried: bool,
    used: u64,
    pending: VecDeque<((u16, u16), u64)>,
    update_due: Option<u32>,
    /// When a message last opened on this session.
    received: u32,
    /// When the session was set up: the reply sent or received.
    created: u32,
    /// When the first message sent since a message last opened on this
    /// session went out. Four bytes, so a quiet session holds no more.
    waiting: Option<NonZeroU32>,
    /// A newer session replaced this idle one for sending. It only
    /// receives until its timer ends.
    retired: bool,
    /// The receive rate needs more than the quiet span, and when that is
    /// next looked at.
    busy: bool,
    quiet_due: Option<NonZeroU32>,
    // Bytes a test adds to what the session holds, to grow it at will.
    #[cfg(test)]
    grown: usize,
}

impl State {
    /// Whether no update of lease-set `revision` has been sent here yet.
    fn stale(&self, revision: u64) -> bool {
        self.pending
            .back()
            .is_none_or(|&(_, sent)| sent != revision)
    }
    fn idle(&self, now: u32) -> bool {
        matches!(self.phase, Phase::Active(_))
            && now > self.received.saturating_add(INACTIVE)
            && now > self.created.saturating_add(RESTART)
    }
    /// Why this session, to a peer with a live stream, is to be replaced
    /// early (`STALLED`), when it is; `unreadable` is when garlic no
    /// session could open last reached the address.
    fn stall(&self, now: u32, unreadable: Option<NonZeroU32>) -> Option<Stall> {
        let since = now.checked_sub(STALLED)?;
        if !matches!(self.phase, Phase::Active(_)) || self.received > since || self.created > since
        {
            return None;
        }
        let waiting = self.waiting?.get();
        if waiting <= since {
            Some(Stall::Unanswered)
        } else if unreadable.is_some_and(|at| at.get() > self.received) {
            Some(Stall::Unreadable)
        } else {
            None
        }
    }
}

enum Phase {
    Opening(Box<Initiator>),
    Answering(Option<Box<Responder>>),
    Active(Box<Session>),
}

pub(super) struct Received {
    /// The destination whose session carried it, or none for an opening
    /// that named no sender.
    pub peer: Origin,
    pub data: Vec<Bytes>,
    pub reply: bool,
    pub learned: bool,
}

pub(super) struct Delivery {
    pub peer: DestHash,
    pub via: Option<crate::tunnels::TunnelId>,
    pub receipt: Option<crate::streaming::Receipt>,
    pub gateway: Lease,
    // Resends so far of an unpaced packet; it picks the outbound tunnel.
    pub turn: u8,
    pub wire: crate::tunnels::Standard,
}

pub(super) fn draw(env: &mut impl Env) -> u32 {
    let mut bytes = [0; 4];
    env.fill(&mut bytes);
    u32::from_be_bytes(bytes).max(1)
}

fn suite(kem: Option<MlKem>) -> Suite {
    match kem {
        None => Suite::Classic,
        Some(MlKem::MlKem512) => Suite::MlKem512,
        Some(MlKem::MlKem768) => Suite::MlKem768,
        Some(MlKem::MlKem1024) => Suite::MlKem1024,
    }
}

impl Keys {
    fn secret(&self, key: Key) -> &X25519 {
        if key.kem.is_none() {
            &self.classic
        } else {
            &self.hybrid
        }
    }
}

impl From<ratchet::Error> for Error {
    fn from(_: ratchet::Error) -> Self {
        Self::Unreachable
    }
}
impl From<lease::Error> for Error {
    fn from(_: lease::Error) -> Self {
        Self::Unreachable
    }
}

// The bytes a session holds, with its tags in the address's index and
// its index entries.
fn weight(phase: &Phase) -> usize {
    let (bytes, tags) = match phase {
        Phase::Opening(init) => (init.held_bytes(), init.tags().count()),
        Phase::Answering(responder) => (responder.as_ref().map_or(0, |r| r.held_bytes()), 0),
        Phase::Active(session) => (session.held_bytes(), session.tag_count()),
    };
    bytes + tags * TAG_BYTES + INDEX_BYTES
}

impl Crypto {
    fn garlic(&mut self, event: Garlic) {
        self.events.emit(Event::Garlic(event));
    }

    pub fn new(keys: Keys, budget: Budget) -> Result<Self> {
        let address = budget.address();
        Ok(Self {
            keys,
            cache: Cache::new(),
            local: Bytes::new(),
            published: 0,
            leases: Vec::new(),
            alternate: [None, None],
            revision: 0,
            budget,
            tags: HashMap::new(),
            owners: Vec::new(),
            holes: Storage::default(),
            replied: Replied::default(),
            spent: Spent::default(),
            free: Vec::new(),
            held: 0,
            extra: None,
            peak: 0,
            peers: HashMap::new(),
            unreadable: None,
            timers: BTreeSet::new(),
            recent: Replay::default(),
            unnamed: (0, 0),
            openings: Openings::new(),
            opened: HashMap::new(),
            windows: BTreeSet::new(),
            answered: VecDeque::new(),
            promises: HashMap::new(),
            committed_held: 0,
            committed_busy: 0,
            committed_empty: 0,
            promised: None,
            quiet: BTreeSet::new(),
            tick: 0,
            lru: BTreeSet::new(),
            by_peer: HashMap::new(),
            updates: BTreeSet::new(),
            sweep: None,
            events: Outbox::default(),
            retirement: BTreeSet::new(),
            previous: HashMap::new(),
            _address: address,
        })
    }

    pub fn publish(&mut self, leases: &[Lease], now: u32) -> Result<()> {
        // A burst of builds may replace several leases in one second.
        // Peers keep only strictly newer LeaseSets. Bound the lead to a
        // single full generation, well inside the 60 s clock tolerance.
        let published = now.max(self.published.saturating_add(1));
        if published - now > 16 {
            return Err(Error::Busy);
        }
        self.local = self.keys.sign(leases, published)?;
        self.published = published;
        self.leases.clear();
        self.leases.extend_from_slice(leases);
        self.alternate = [None, None];
        // Each active session learns of it at its next send or through
        // the sweep; retries and acks for an older one no longer count.
        self.revision = self.revision.wrapping_add(1);
        self.sweep = (!self.by_peer.is_empty()).then_some((now, 0));
        Ok(())
    }

    pub fn due_update(&mut self, now: u32) -> Option<DestHash> {
        while let Some(&(at, slot)) = self.updates.first() {
            if at > now {
                break;
            }
            self.updates.pop_first();
            self.peers.get_mut(&slot).unwrap().update_due = None;
            if self.primary(slot.0) == Some(slot) {
                return Some(slot.0);
            }
        }
        while let Some((since, next)) = self.sweep {
            let Some(&owner) = self.owners.get(next) else {
                self.sweep = None;
                break;
            };
            self.sweep = Some((since, next + 1));
            let Some(slot) = owner else { continue };
            if self.primary(slot.0) != Some(slot) {
                continue;
            }
            let revision = self.revision;
            let state = self.peers.get_mut(&slot).unwrap();
            // Skipped: not active, current, or already offered this one.
            if !matches!(state.phase, Phase::Active(_))
                || state.sent == revision
                || !state.stale(revision)
            {
                continue;
            }
            state.pending.clear();
            if let Some(at) = state.update_due.take() {
                self.updates.remove(&(at, slot));
            }
            return Some(slot.0);
        }
        None
    }

    fn primary(&self, peer: DestHash) -> Option<Slot> {
        self.by_peer.get(&peer)?.front().copied()
    }

    fn unanswered(&self, slot: &Slot) -> bool {
        matches!(self.peers[slot].phase, Phase::Opening(_))
    }

    /// `peer`'s unanswered openings, the newest first.
    fn openings_to(&self, peer: &DestHash) -> impl Iterator<Item = Slot> {
        let slots = self.by_peer.get(peer).into_iter().flatten().copied();
        slots.filter(|slot| self.unanswered(slot))
    }

    /// `peer`'s sessions other than unanswered openings: what `PER_PEER`
    /// bounds.
    fn established(&self, peer: &DestHash) -> usize {
        let slots = self.by_peer.get(peer).into_iter().flatten();
        slots.filter(|slot| !self.unanswered(slot)).count()
    }

    /// The session that ends when room is wanted of `victim`. The far end
    /// answers the first opening it reads, so of a peer's openings the
    /// newest goes. None when only the oldest is left and the room is for
    /// another opening to that peer, `opener`.
    fn yields(&self, victim: Slot, opener: Option<DestHash>) -> Option<Slot> {
        if !self.unanswered(&victim) {
            return Some(victim);
        }
        let mut openings = self.openings_to(&victim.0);
        let newest = openings.next()?;
        (opener != Some(victim.0) || openings.next().is_some()).then_some(newest)
    }

    /// Whether an opening to `peer` is out and unanswered, so what is sent
    /// to it waits for the answer or for the next opening's turn.
    pub(super) fn awaits_answer(&self, peer: &DestHash, now: u32) -> bool {
        self.opened.get(peer).is_some_and(|&until| until > now)
    }

    fn await_answer(&mut self, peer: DestHash, now: u32) {
        let until = now.saturating_add(OPENING_RESEND);
        if let Some(old) = self.opened.insert(peer, until) {
            self.windows.remove(&(old, peer));
        }
        self.windows.insert((until, peer));
    }

    fn stop_awaiting(&mut self, peer: DestHash) -> bool {
        let Some(until) = self.opened.remove(&peer) else {
            return false;
        };
        self.windows.remove(&(until, peer));
        self.opened.shrink();
        true
    }

    // A session that carries data reached `peer`.
    fn answer(&mut self, peer: DestHash) {
        if self.stop_awaiting(peer) {
            self.answered.push_back(peer);
        }
    }

    /// The next peer that what waits for may go to: its opening was
    /// answered, or another opening may be sent.
    pub(super) fn resumed(&mut self, now: u32) -> Option<DestHash> {
        if let Some(peer) = self.answered.pop_front() {
            self.answered.shrink();
            return Some(peer);
        }
        let &(until, peer) = self.windows.first()?;
        (until <= now).then(|| {
            self.stop_awaiting(peer);
            peer
        })
    }

    /// A new session for `peer` would take a free slot, ending none.
    fn room(&self, peer: DestHash) -> bool {
        self.established(&peer) < PER_PEER
            && self.headroom()
            && (!self.committed(&peer) || self.fits(self.allowance() + SESSION_QUIET))
    }

    /// Why `slot` is to be replaced early, when it is: only a session to a
    /// peer with a live stream, and not past its inactivity limit.
    fn stall(&self, slot: Slot, now: u32) -> Option<Stall> {
        let state = self.peers.get(&slot)?;
        if state.retired || state.idle(now) || !self.cache.pinned(&slot.0) {
            return None;
        }
        state.stall(now, self.unreadable)
    }

    /// Whether `peer` has a live stream or a pending dial.
    fn committed(&self, peer: &DestHash) -> bool {
        self.cache.pinned(peer) || self.promises.contains_key(peer)
    }

    // What `peer`'s sessions hold, how many are busy, and whether it has
    // none.
    fn tally(&self, peer: &DestHash) -> (usize, usize, usize) {
        let Some(slots) = self.by_peer.get(peer) else {
            return (0, 0, 1);
        };
        slots.iter().fold((0, 0, 0), |(held, busy, empty), slot| {
            let state = &self.peers[slot];
            (held + state.held, busy + usize::from(state.busy), empty)
        })
    }

    // What `peer`'s sessions are promised while it is committed.
    fn allowance_of(&self, peer: &DestHash) -> usize {
        let (held, busy, empty) = self.tally(peer);
        held + busy * GROWTH_STEP + empty * SESSION_QUIET
    }

    // What the committed peers' sessions are promised.
    fn allowance(&self) -> usize {
        self.committed_held
            + self.committed_busy * GROWTH_STEP
            + self.committed_empty * SESSION_QUIET
    }

    fn count(&mut self, peer: &DestHash) {
        let (held, busy, empty) = self.tally(peer);
        self.committed_held += held;
        self.committed_busy += busy;
        self.committed_empty += empty;
    }

    fn uncount(&mut self, peer: &DestHash) {
        let (held, busy, empty) = self.tally(peer);
        self.committed_held -= held;
        self.committed_busy -= busy;
        self.committed_empty -= empty;
    }

    /// An allowance of `bytes` fits in this address's share of the
    /// Sessions class, and the class has the permits for it.
    fn fits(&self, bytes: usize) -> bool {
        bytes <= self.budget.session_share_bytes()
            && bytes.saturating_sub(self.promised_bytes()) <= self.budget.free(Class::Sessions)
    }

    /// Whether a stream to `peer` may begin: its sessions are committed
    /// already, or there is room to promise them their allowance.
    pub(super) fn admits_stream(&self, peer: &DestHash) -> bool {
        self.committed(peer) || self.fits(self.allowance() + self.allowance_of(peer))
    }

    /// Promise `peer`'s sessions their allowance while a dial to it is
    /// pending, or refuse the dial when it cannot be had.
    pub(super) fn promise(&mut self, peer: DestHash) -> Result<()> {
        if !self.committed(&peer) {
            if !self.admits_stream(&peer) {
                return Err(Error::Sessions);
            }
            self.count(&peer);
            if !self.back_promises() {
                self.uncount(&peer);
                return Err(Error::Sessions);
            }
        }
        *self.promises.entry(peer).or_default() += 1;
        Ok(())
    }

    fn promised_bytes(&self) -> usize {
        self.promised.as_ref().map_or(0, Charge::bytes)
    }

    /// Hold the Sessions permits for the committed peers' allowance.
    /// False when more are needed and the class refuses them; what was
    /// held stays held.
    fn back_promises(&mut self) -> bool {
        let want = self.allowance();
        let have = self.promised_bytes();
        if want > have {
            let Ok(more) = self.budget.charge(Class::Sessions, want - have) else {
                return false;
            };
            match &mut self.promised {
                Some(promised) => return promised.merge(more).is_ok(),
                None => self.promised = Some(more),
            }
        } else if want == 0 {
            self.promised = None;
        } else if let Some(promised) = &mut self.promised
            && want < have
        {
            drop(promised.take(have - want));
        }
        true
    }

    // The bytes the extra charge must hold if committed sessions held
    // `committed` more and the others `other` more: every unpinned
    // session's bytes and committed sessions' bytes past their backed
    // allowance. An allowance the class could not back covers nothing.
    fn owed(&self, committed: usize, other: usize) -> usize {
        let allowed = self.promised_bytes().min(self.allowance());
        let over = (self.committed_held + committed).saturating_sub(allowed);
        self.held - self.committed_held + other + over
    }

    /// Whether `slot`'s receive windows may take more memory for the next
    /// message: its most growth fits in the bytes left to this address. A
    /// busy committed session's step is in its peer's allowance. Held
    /// growth is never a failure; the window keeps its span.
    fn growth(&self, slot: Slot) -> ratchet::Growth {
        let want = if self.committed(&slot.0) {
            self.owed(GROWTH_STEP, 0)
        } else {
            self.owed(0, GROWTH_STEP)
        };
        if want <= self.cap()
            && want.saturating_sub(self.extra_bytes()) <= self.budget.free(Class::Sessions)
        {
            ratchet::Growth::Allowed
        } else {
            ratchet::Growth::Held
        }
    }

    // Set what `slot`'s next message may grow, before it is sealed or read.
    fn gate(&mut self, slot: Slot) {
        let growth = self.growth(slot);
        if let Some(State {
            phase: Phase::Active(session),
            ..
        }) = self.peers.get_mut(&slot)
        {
            session.set_growth(growth);
        }
    }

    // Whether `slot`'s receive rate at `now` needs more than the quiet
    // span, and when to look again while it does. Constant work a message.
    fn pace(&mut self, slot: Slot, now: u32) {
        let committed = self.committed(&slot.0);
        let Some(state) = self.peers.get_mut(&slot) else {
            return;
        };
        let busy = matches!(&state.phase, Phase::Active(session) if session.busy(now));
        let due = busy
            .then(|| NonZeroU32::new(now.saturating_add(ratchet::LOSS_SECONDS)))
            .flatten();
        if state.quiet_due != due {
            if let Some(at) = std::mem::replace(&mut state.quiet_due, due) {
                self.quiet.remove(&(at.get(), slot));
            }
            if let Some(at) = due {
                self.quiet.insert((at.get(), slot));
            }
        }
        if state.busy != busy {
            state.busy = busy;
            if committed && busy {
                self.committed_busy += 1;
            } else if committed {
                self.committed_busy -= 1;
            }
        }
    }

    /// A dial to `peer` ended.
    pub(super) fn release(&mut self, peer: DestHash) {
        let std::collections::hash_map::Entry::Occupied(mut entry) = self.promises.entry(peer)
        else {
            return;
        };
        *entry.get_mut() -= 1;
        if *entry.get() == 0 {
            entry.remove();
            self.promises.shrink();
            if !self.committed(&peer) {
                self.uncount(&peer);
                self.back_promises();
                self.rebalance();
            }
        }
    }

    // When an allowance goes, its sessions' bytes fall to the extra
    // charge: end the least recently used unpinned sessions until it
    // settles.
    fn rebalance(&mut self) {
        while !self.settle() {
            let first = self.lru.first();
            let Some(victim) = first.and_then(|&(_, id)| self.yields(id, None)) else {
                return;
            };
            self.garlic(Garlic::Displaced);
            self.remove(victim);
        }
    }

    // The Sessions bytes this address may hold beyond its allowances: what
    // its share leaves after the allowances, and never less than the floor
    // every address keeps for unpinned sessions.
    fn cap(&self) -> usize {
        self.budget
            .session_share_bytes()
            .saturating_sub(self.promised_bytes())
            .max(SHARE_FLOOR * SESSION_MAX)
    }

    // The Sessions bytes this address may hold.
    fn share(&self) -> usize {
        self.budget
            .session_share_bytes()
            .max(SHARE_FLOOR * SESSION_MAX)
    }

    // Start the opening buckets afresh.
    fn extra_bytes(&self) -> usize {
        self.extra.as_ref().map_or(0, Charge::bytes)
    }

    /// One more session could grow to its most within this address's
    /// share and the free Sessions bytes, without ending another.
    fn headroom(&self) -> bool {
        let extra = self.owed(0, SESSION_MAX);
        extra <= self.cap()
            && extra.saturating_sub(self.extra_bytes()) <= self.budget.free(Class::Sessions)
    }

    /// Match the Sessions charge to what the sessions hold beyond the
    /// allowances. False when the growth does not fit, or when what is
    /// held is past this address's share, which falls as addresses join.
    fn settle(&mut self) -> bool {
        let want = self.owed(0, 0);
        let have = self.extra_bytes();
        if want > self.cap() {
            if let Some(extra) = &mut self.extra
                && want < have
            {
                drop(extra.take(have - want));
            }
            return false;
        }
        if want > have {
            let Ok(more) = self.budget.charge(Class::Sessions, want - have) else {
                return false;
            };
            match &mut self.extra {
                Some(extra) => return extra.merge(more).is_ok(),
                None => self.extra = Some(more),
            }
        } else if want == 0 {
            self.extra = None;
        } else if let Some(extra) = &mut self.extra
            && want < have
        {
            drop(extra.take(have - want));
        }
        true
    }

    /// Charge the change in what `slot` holds. Growth that does not fit
    /// ends the least recently used session it may displace, never a
    /// pinned one; with none, an uncommitted session ends instead. A
    /// committed session may displace any unpinned one, and is never ended
    /// for room: what it holds is promised as it is charged, its windows
    /// grow only when `growth` finds the bytes, and a key step is charged
    /// before it runs (`charge_step`), so what is left owing is at most a
    /// drained journal's step, charged at the next settle.
    fn resize(&mut self, slot: Slot) -> Result<()> {
        let committed = self.committed(&slot.0);
        let state = self.peers.get_mut(&slot).ok_or(Error::Unreachable)?;
        let after = weight(&state.phase);
        #[cfg(test)]
        let after = after + state.grown;
        self.hold(slot, after)?;
        if self.make_room(slot) || committed {
            return Ok(());
        }
        self.garlic(Garlic::Exhausted);
        self.remove(slot);
        Err(Error::Sessions)
    }

    // Count `slot` as holding `after` bytes, promised first while its peer
    // is committed.
    fn hold(&mut self, slot: Slot, after: usize) -> Result<()> {
        let committed = self.committed(&slot.0);
        let state = self.peers.get_mut(&slot).ok_or(Error::Unreachable)?;
        let before = std::mem::replace(&mut state.held, after);
        self.held = self.held - before + after;
        if committed {
            self.committed_held = self.committed_held - before + after;
            self.back_promises();
        }
        Ok(())
    }

    // Settle what the sessions hold, ending the least recently used
    // sessions `slot` may displace until it does. False when none is left
    // to end.
    fn make_room(&mut self, slot: Slot) -> bool {
        let committed = self.committed(&slot.0);
        let local = self.peers.get(&slot).is_some_and(|s| s.local);
        let opener = self
            .peers
            .get(&slot)
            .is_some_and(|s| matches!(s.phase, Phase::Opening(_)))
            .then_some(slot.0);
        while !self.settle() {
            // Passes over `slot` and its peer's older openings only.
            let victim = self
                .lru
                .iter()
                .take_while(|((protected, _, _), _)| committed || local || !protected)
                .filter(|&&(_, id)| id != slot)
                .find_map(|&(_, id)| self.yields(id, opener).filter(|&id| id != slot));
            let Some(victim) = victim else {
                return false;
            };
            self.garlic(Garlic::Displaced);
            self.remove(victim);
        }
        true
    }

    /// Charge what the key step `slot` owes adds before it runs, ending
    /// sessions it may displace for room. A busy committed session's step
    /// is in its growth promise. Bytes a committed session owed before are
    /// not the step's: it goes once what it adds is charged. Refused,
    /// nothing is charged and the step is deferred: this send goes out on
    /// the current tagsets without the reverse key, and a later send takes
    /// the step once it is charged. The peer keeps its current tagset
    /// until the step's reply reaches it.
    fn charge_step(&mut self, slot: Slot, step: ratchet::Step) -> Result<ratchet::KeyStep> {
        let held = self.peers.get(&slot).ok_or(Error::Unreachable)?.held;
        let before = self.owed(0, 0);
        self.hold(slot, held + step.held + step.tags * TAG_BYTES)?;
        if self.make_room(slot) {
            return Ok(ratchet::KeyStep::Take);
        }
        let more = self.owed(0, 0).saturating_sub(before);
        if more == 0 {
            return Ok(ratchet::KeyStep::Take);
        }
        if let Ok(charge) = self.budget.charge(Class::Sessions, more) {
            let charged = match &mut self.extra {
                Some(extra) => extra.merge(charge).is_ok(),
                None => {
                    self.extra = Some(charge);
                    true
                }
            };
            if charged {
                return Ok(ratchet::KeyStep::Take);
            }
        }
        self.hold(slot, held)?;
        self.settle();
        self.garlic(Garlic::StepDeferred);
        Ok(ratchet::KeyStep::Defer)
    }

    // Place `slot` in the eviction order at its rank, unless its peer has
    // a live stream.
    fn rank(&mut self, slot: Slot) {
        let Some(state) = self.peers.get_mut(&slot) else {
            return;
        };
        if let Some(old) = state.recency.take() {
            self.lru.remove(&(old, slot));
        }
        if !self.cache.pinned(&slot.0) {
            let rank = (state.local, state.carried, state.used);
            self.lru.insert((rank, slot));
            state.recency = Some(rank);
        }
    }

    /// The peer has a live stream: its record and its sessions leave the
    /// eviction orders until `unpin`.
    pub(super) fn pin(&mut self, peer: DestHash) {
        let committed = self.committed(&peer);
        if !self.cache.pin(&self.budget, peer) {
            return;
        }
        if !committed {
            self.count(&peer);
            // The stream was admitted against the allowance; if another
            // address took the permits since, its growth is best effort.
            self.back_promises();
        }
        for slot in self.by_peer.get(&peer).into_iter().flatten() {
            if let Some(rank) = self.peers.get_mut(slot).and_then(|s| s.recency.take()) {
                self.lru.remove(&(rank, *slot));
            }
        }
    }

    /// The peer's last live stream ended.
    pub(super) fn unpin(&mut self, peer: DestHash) {
        if !self.cache.unpin(&self.budget, peer) {
            return;
        }
        if !self.committed(&peer) {
            self.uncount(&peer);
            self.back_promises();
        }
        let slots = self.by_peer.get(&peer).cloned().unwrap_or_default();
        for slot in slots {
            self.rank(slot);
        }
        self.rebalance();
    }

    fn prefer(&mut self, slot: Slot) {
        if self.peers.get(&slot).is_some_and(|s| s.retired) {
            return;
        }
        let slots = self.by_peer.entry(slot.0).or_default();
        slots.retain(|&id| id != slot);
        slots.push_front(slot);
    }

    fn remove(&mut self, peer: Slot) {
        if !self.unlink(peer) {
            return;
        }
        self.settle();
        // Hash tables retain their allocation on removal. Shrink on each
        // halving so an idle address cannot keep a full index uncharged.
        if self.peers.len() * 2 <= self.peak {
            self.peak = self.peers.len();
            self.tags.shrink_to_fit();
            self.peers.shrink_to_fit();
            self.by_peer.shrink_to_fit();
            self.previous.shrink_to_fit();
            // Owner slots past the last live one go, with their free index.
            while self.owners.last().is_some_and(Option::is_none) {
                self.owners.pop();
            }
            let live = self.owners.len();
            self.free.retain(|&owner| (owner as usize) < live);
            self.owners.shrink_to_fit();
            self.free.shrink_to_fit();
        }
        self.settle_holes();
    }

    // Charge the owner slots of ended sessions. A slot is never refused for
    // want of bytes: a refused charge stays as it was, and the slots go at
    // the next halving or to the next session.
    fn settle_holes(&mut self) {
        let want = self.free.len() * HOLE_BYTES;
        let _ = self.holes.settle(&self.budget, Class::Sessions, want);
    }

    // Replacing a chain reuses its reservation without releasing it to a
    // competing address between eviction and installation.
    fn unlink(&mut self, peer: Slot) -> bool {
        if let Some((at, _)) = self.previous.remove(&peer) {
            self.retirement.remove(&(at, peer));
        }
        let committed = self.committed(&peer.0);
        if let Some(state) = self.peers.remove(&peer) {
            if let Some(rank) = state.recency {
                self.lru.remove(&(rank, peer));
            }
            self.held -= state.held;
            if let Some(at) = state.update_due {
                self.updates.remove(&(at, peer));
            }
            if let Some(at) = state.quiet_due {
                self.quiet.remove(&(at.get(), peer));
            }
            let slots = self.by_peer.get_mut(&peer.0).unwrap();
            slots.retain(|&id| id != peer);
            let last = slots.is_empty();
            if last {
                self.by_peer.remove(&peer.0);
            }
            if committed {
                self.committed_held -= state.held;
                self.committed_busy -= usize::from(state.busy);
                self.committed_empty += usize::from(last);
                self.back_promises();
            }
            self.timers.remove(&(state.expires, peer));
            let owner = state.owner;
            self.owners[owner as usize] = None;
            self.free.push(owner);
            let mut forget = |tag| {
                // A collision in a key update must leave the other owner intact.
                if let std::collections::hash_map::Entry::Occupied(entry) = self.tags.entry(tag)
                    && *entry.get() == owner
                {
                    entry.remove();
                }
            };
            match state.phase {
                Phase::Opening(init) => init.tags().for_each(&mut forget),
                Phase::Active(active) => active.tags().for_each(&mut forget),
                Phase::Answering(_) => {}
            }
            return true;
        }
        false
    }

    pub fn deadline(&self) -> Option<u32> {
        [
            self.cache.deadline(),
            self.timers.first().map(|v| v.0),
            self.retirement.first().map(|v| v.0),
            self.windows.first().map(|v| v.0),
            self.replied.deadline(),
            self.spent.deadline(),
            self.updates.first().map(|v| v.0),
            self.quiet.first().map(|v| v.0),
            // Due from the publish until it has run.
            self.sweep.map(|(since, _)| since),
            self.openings.deadline(),
            self.recent.deadline(),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    pub fn expire(&mut self, now: u32) {
        self.cache.expire(now);
        self.replied.expire(&self.budget, now);
        self.spent.expire(&self.budget, now);
        if self.openings.deadline().is_some_and(|due| due <= now) {
            let before = self.openings.bytes();
            self.openings.expire(now);
            self.held -= before - self.openings.bytes();
            self.settle();
        }
        if self.recent.deadline().is_some_and(|due| due <= now) {
            let before = self.recent.bytes();
            self.recent.expire(now);
            self.held -= before - self.recent.bytes();
            self.settle();
        }
        while let Some(&(at, peer)) = self.timers.first()
            && at <= now
        {
            self.timers.pop_first();
            if let Some(state) = self.peers.get(&peer) {
                let phase = match state.phase {
                    Phase::Opening(_) => SessionPhase::Opening,
                    Phase::Answering(_) => SessionPhase::Answering,
                    Phase::Active(_) => SessionPhase::Active,
                };
                self.garlic(Garlic::Expired { phase });
            }
            self.remove(peer);
        }
        while let Some(&(at, slot)) = self.quiet.first()
            && at <= now
        {
            self.quiet.pop_first();
            self.peers.get_mut(&slot).unwrap().quiet_due = None;
            self.pace(slot, now);
            if self.committed(&slot.0) {
                self.back_promises();
                self.settle();
            }
        }
        while let Some(&(until, peer)) = self.retirement.first() {
            if until > now {
                break;
            }
            self.retirement.pop_first();
            if let Some(State {
                phase: Phase::Active(session),
                ..
            }) = self.peers.get_mut(&peer)
            {
                session.retire_previous();
                if self.update(peer, None).is_err() {
                    self.remove(peer)
                }
            }
        }
    }

    fn install(
        &mut self,
        peer: DestHash,
        phase: Phase,
        remote: Key,
        now: u32,
        local: bool,
        displace: Displace,
    ) -> Result<Slot> {
        if let Phase::Opening(init) = &phase
            && init.tags().any(|tag| self.tags.contains_key(&tag))
        {
            return Err(Error::Unreachable);
        }
        // Concurrent handshakes have independent reply tags. Keep the
        // prior chains for reordering instead of replacing a peer's keys.
        // An opening of ours can be answered until its time ends, so time
        // and memory bound openings, and the cap the sessions that read.
        let opener = matches!(phase, Phase::Opening(_)).then_some(peer);
        let eligible = |id: &Slot| local || !self.peers[id].local;
        let slots = self.by_peer.get(&peer);
        let last = |unused: bool| {
            slots.into_iter().flatten().rev().copied().find(|id| {
                eligible(id) && !self.unanswered(id) && !(unused && self.peers[id].carried)
            })
        };
        let mut victim = if opener.is_none() && self.established(&peer) >= PER_PEER {
            let victim = match displace {
                Displace::Any => last(true).or_else(|| last(false)),
                Displace::Unused => last(true),
                Displace::Restart(old) => Some(old),
            };
            Some(victim.ok_or(Error::Sessions)?)
        } else if self.peers.is_empty() || self.headroom() || self.committed(&peer) {
            // A committed peer's sessions were promised their room; growth
            // displaces sessions without a stream when it needs to.
            None
        } else if let Displace::Restart(old) = displace {
            Some(old)
        } else if displace == Displace::Unused {
            let idle = || {
                self.lru
                    .first()
                    .filter(|&&((protected, carried, _), _)| !carried && (local || !protected))
                    .and_then(|&(_, victim)| self.yields(victim, opener))
                    .filter(eligible)
            };
            Some(last(true).or_else(idle).ok_or(Error::Sessions)?)
        } else {
            // Every session left in the order may be ended; pinned ones
            // are not in it. At most the peer's one opening is passed over.
            let victim = self
                .lru
                .iter()
                .take_while(|((protected, _, _), _)| local || !protected)
                .find_map(|&(_, victim)| self.yields(victim, opener).filter(eligible));
            Some(victim.ok_or(Error::Sessions)?)
        };
        // Another session for a committed peer is promised what it holds
        // too: one past what can be promised is refused before anything
        // ends.
        if self.committed(&peer)
            && slots.is_some()
            && victim.is_none_or(|v| v.0 != peer)
            && !self.fits(self.allowance() + SESSION_QUIET)
        {
            // Another opening may still take the newest one's place.
            let newest = opener.and_then(|peer| self.openings_to(&peer).next());
            let newest = newest.and_then(|newest| self.yields(newest, opener));
            victim = Some(newest.ok_or(Error::Sessions)?);
        }
        if let Some(victim) = victim {
            if displace != Displace::Restart(victim) {
                self.garlic(Garlic::Displaced);
            }
            self.unlink(victim);
        }
        let first = !self.by_peer.contains_key(&peer);
        self.tick = self.tick.wrapping_add(1);
        let slot = (peer, self.tick);
        let expires = now.saturating_add(match &phase {
            Phase::Opening(_) => OPENING_LIFE,
            Phase::Answering(_) | Phase::Active(_) => 60,
        });
        self.timers.insert((expires, slot));
        let owner = self.free.pop().unwrap_or_else(|| {
            self.owners.push(None);
            (self.owners.len() - 1) as u32
        });
        self.owners[owner as usize] = Some(slot);
        self.settle_holes();
        if let Phase::Opening(init) = &phase {
            for tag in init.tags() {
                self.tags.insert(tag, owner);
            }
        }
        self.peers.insert(
            slot,
            State {
                phase,
                remote,
                owner,
                expires,
                recency: None,
                held: 0,
                sent: self.revision,
                local,
                carried: false,
                used: self.tick,
                pending: VecDeque::new(),
                update_due: None,
                received: now,
                created: now,
                waiting: None,
                retired: false,
                busy: false,
                quiet_due: None,
                #[cfg(test)]
                grown: 0,
            },
        );
        self.peak = self.peak.max(self.peers.len());
        self.rank(slot);
        self.prefer(slot);
        // Its bytes are promised as it is charged them.
        if self.committed(&peer) && first {
            self.committed_empty -= 1;
        }
        self.resize(slot)?;
        match opener {
            Some(peer) => self.await_answer(peer, now),
            None => self.answer(peer),
        }
        Ok(slot)
    }

    fn carried(&mut self, slot: Slot) {
        let state = self.peers.get_mut(&slot).unwrap();
        if !state.carried {
            state.carried = true;
            self.rank(slot);
        }
    }

    fn activate(&mut self, slot: Slot, session: Session, now: u32) -> Result<()> {
        if session.tags().any(|tag| self.tags.contains_key(&tag)) {
            self.garlic(Garlic::Exhausted);
            self.remove(slot);
            return Err(Error::Unreachable);
        }
        let state = self.peers.get_mut(&slot).unwrap();
        let by = match state.phase {
            Phase::Opening(_) => Side::Local,
            Phase::Answering(_) | Phase::Active(_) => Side::Remote,
        };
        let ms = now.saturating_sub(state.created).saturating_mul(1000);
        let owner = state.owner;
        for tag in session.tags() {
            self.tags.insert(tag, owner);
        }
        let phase = std::mem::replace(&mut state.phase, Phase::Active(Box::new(session)));
        state.created = now;
        if let Phase::Opening(init) = phase {
            for tag in init.tags() {
                self.tags.remove(&tag);
            }
            let remote = state.remote;
            let handshake = Handshake { slot, remote, init };
            self.replied
                .keep(&self.budget, &mut self.spent, handshake, state.expires);
        }
        self.garlic(Garlic::Established { by, ms });
        self.update(slot, Some(now))?;
        self.prefer(slot);
        self.answer(slot.0);
        // An answered opening joins the sessions the cap bounds. The peer's
        // last one that never carried data goes for it, else its last.
        if self.established(&slot.0) > PER_PEER {
            let last = |unused: bool| {
                self.by_peer[&slot.0].iter().rev().copied().find(|id| {
                    *id != slot && !self.unanswered(id) && !(unused && self.peers[id].carried)
                })
            };
            if let Some(victim) = last(true).or_else(|| last(false)) {
                self.garlic(Garlic::Displaced);
                self.remove(victim);
            }
        }
        Ok(())
    }

    fn update(&mut self, peer: Slot, now: Option<u32>) -> Result<()> {
        let state = self.peers.get_mut(&peer).ok_or(Error::Unreachable)?;
        let Phase::Active(session) = &mut state.phase else {
            return Err(Error::Unreachable);
        };
        let owner = state.owner;
        let mut conflict = false;
        for change in session.changes() {
            match change {
                TagChange::Add(tag) => {
                    conflict |= *self.tags.entry(tag).or_insert(owner) != owner;
                }
                TagChange::Remove(tag) => {
                    if let std::collections::hash_map::Entry::Occupied(entry) = self.tags.entry(tag)
                        && *entry.get() == owner
                    {
                        entry.remove();
                    }
                }
            }
        }
        // Every change is applied, so the index holds only the tags the
        // session's windows hold: ending it forgets them by its own list.
        if conflict {
            self.garlic(Garlic::Exhausted);
            self.remove(peer);
            return Err(Error::Unreachable);
        }
        let Some(now) = now else {
            return self.resize(peer);
        };
        let generation = session.receive_generation();
        if generation != 0
            && self
                .previous
                .get(&peer)
                .is_none_or(|&(_, g)| g != generation)
        {
            let at = now.saturating_add(180);
            if let Some((old, _)) = self.previous.insert(peer, (at, generation)) {
                self.retirement.remove(&(old, peer));
            }
            self.retirement.insert((at, peer));
        }
        self.tick = self.tick.wrapping_add(1);
        state.used = self.tick;
        self.timers.remove(&(state.expires, peer));
        state.expires = now.saturating_add(600);
        self.timers.insert((state.expires, peer));
        self.rank(peer);
        self.pace(peer, now);
        self.resize(peer)
    }

    /// Only symmetric sealing with a current lease belongs on the driver.
    /// Check the first slot against the cached keys so send() cannot fall
    /// through to a different session or start a new handshake.
    pub(super) fn can_seal_inline(&mut self, peer: DestHash, now: u32) -> bool {
        self.expire(now);
        let Some(slot) = self.primary(peer) else {
            return false;
        };
        let state = &self.peers[&slot];
        state.sent == self.revision
            && !state.idle(now)
            && self.stall(slot, now).is_none()
            && matches!(&state.phase, Phase::Active(session) if !session.needs_prepare())
            && self
                .cache
                .get(peer, now)
                .is_some_and(|p| p.keys.contains(&state.remote))
    }

    /// Seal `data`, or a lease-set update alone, for `peer`. The `turn`th
    /// resend of an unpaced packet takes the lease and outbound tunnel
    /// `turn` places after the first pick. An opening takes a place past each unanswered one before it. The caller
    /// sends nothing while `awaits_answer`.
    pub fn send_turn(
        &mut self,
        env: &mut impl Env,
        peer: DestHash,
        data: Option<&[u8]>,
        now: u32,
        turn: u8,
    ) -> Result<Delivery> {
        self.expire(now);
        let target = self.cache.get(peer, now).ok_or(Error::Unreachable)?;
        let seed = u32::from_be_bytes(*self.keys.hash.as_bytes().first_chunk().unwrap());
        let remote = target.preferred;
        let local = target.local;
        let found = self.by_peer.get(&peer).and_then(|slots| {
            slots
                .iter()
                .copied()
                .find(|id| !self.peers[id].retired && target.keys.contains(&self.peers[id].remote))
        });
        // Under a full pool a restart would end another session to open
        // this one; the idle session goes on carrying until a slot frees.
        let stall = found.and_then(|id| self.stall(id, now));
        let stale =
            found.filter(|id| (self.peers[id].idle(now) || stall.is_some()) && self.room(peer));
        let slot = found.filter(|_| stale.is_none());
        let turn = if slot.is_none_or(|id| self.unanswered(&id)) {
            let before = self.openings_to(&peer).count();
            turn.max(u8::try_from(before).unwrap_or(u8::MAX))
        } else {
            turn
        };
        let target = self.cache.get(peer, now).ok_or(Error::Unreachable)?;
        let gateway = target.gateway(now, seed, turn)?;
        if local
            && let Some(id) = slot
            && !self.peers[&id].local
        {
            self.peers.get_mut(&id).unwrap().local = true;
            self.rank(id);
        }
        let state = slot.and_then(|id| self.peers.get(&id));
        let active = state.is_some_and(|s| matches!(s.phase, Phase::Active(_)));
        let answering = state.is_some_and(|s| matches!(s.phase, Phase::Answering(_)));
        let expiry = (u64::from(now) + 60) * 1000;
        let mut blocks = Vec::with_capacity(5);
        if !active {
            blocks.push(Block::DateTime(now));
        }
        let store;
        let update = active
            && state.is_some_and(|s| {
                s.sent != self.revision
                    && (s.stale(self.revision) || s.update_due.is_none_or(|at| now >= at))
            });
        if !active || update {
            // Bind the sender's static key to the negotiated suite, even
            // when refreshing an older session after the peer changed keys.
            let binding = state
                .filter(|_| answering || active)
                .map_or(remote, |s| s.remote);
            let record = match binding.kem {
                Some(kem @ (MlKem::MlKem512 | MlKem::MlKem1024)) => {
                    let index = usize::from(kem == MlKem::MlKem1024);
                    let cached = &mut self.alternate[index];
                    if cached.is_none() {
                        *cached = Some(self.keys.sign_for(&self.leases, self.published, kem)?);
                    }
                    cached.as_ref().ok_or(Error::Unreachable)?
                }
                _ => &self.local,
            };
            store = lease::store(record, None, draw(env), expiry)?;
            blocks.push(Block::Clove(
                Message::parse(Header::Standard, &store, 8192).map_err(|_| Error::Unreachable)?,
            ));
            if active {
                blocks.push(Block::AckRequest)
            }
        }
        if let Some(data) = data {
            blocks.push(Block::Destination(
                peer,
                Message {
                    kind: MessageType::Data,
                    id: draw(env),
                    expiration_ms: expiry,
                    payload: data,
                },
            ));
        }
        let padding = [0; 31];
        blocks.push(Block::Padding(&padding[..(draw(env) & 31) as usize]));
        const PREFIX: usize = Header::Standard.size() + 4;
        let encrypted = if active {
            let slot = slot.unwrap();
            self.gate(slot);
            let Phase::Active(session) = &self.peers[&slot].phase else {
                unreachable!()
            };
            let key_step = match session.step(now) {
                Some(step) => self.charge_step(slot, step)?,
                None => ratchet::KeyStep::Take,
            };
            let state = self.peers.get_mut(&slot).unwrap();
            let stale = state.stale(self.revision);
            let Phase::Active(session) = &mut state.phase else {
                unreachable!()
            };
            let wire = session
                .prepare_with(|b| env.fill(b), now, key_step)
                .and_then(|()| {
                    let message = session.next_message()?;
                    let wire = session.seal_garlic(&blocks)?;
                    if update {
                        if stale {
                            state.pending.clear();
                        }
                        if state.pending.len() == 8 {
                            state.pending.pop_front();
                        }
                        state.pending.push_back((message, self.revision));
                        if let Some(at) = state.update_due.take() {
                            self.updates.remove(&(at, slot));
                        }
                        // After the initial retries, retry at most once per
                        // minute until confirmed.
                        let at = if state.pending.len() >= 5 {
                            now.saturating_add(60)
                        } else {
                            now.saturating_add(1 << state.pending.len())
                        };
                        state.update_due = Some(at);
                        self.updates.insert((at, slot));
                    }
                    Ok(wire)
                });
            if wire.is_ok() && data.is_some() {
                state.carried = true;
            }
            if wire.is_ok() {
                state.waiting = state.waiting.or(NonZeroU32::new(now));
            }
            if matches!(wire, Err(ratchet::Error::Exhausted)) {
                self.events.emit(Event::Garlic(Garlic::Exhausted));
            }
            self.update(slot, (wire.is_ok() && data.is_some()).then_some(now))?;
            wire?
        } else {
            let payload = payload::encode(&blocks)?;
            let ephemeral = Ephemeral::generate(|b| env.fill(b))?;
            if answering {
                let slot = slot.unwrap();
                let state = self.peers.get_mut(&slot).unwrap();
                let Phase::Answering(responder) = &mut state.phase else {
                    unreachable!()
                };
                let result = responder.take().unwrap().reply(ephemeral, &payload);
                let (session, wire) = result.inspect_err(|_| self.remove(slot))?;
                self.activate(slot, session, now)?;
                if data.is_some() {
                    self.carried(slot);
                }
                wire
            } else {
                let (init, wire) = Initiator::start(
                    suite(remote.kem),
                    self.keys.secret(remote),
                    &remote.public,
                    ephemeral,
                    &payload,
                )?;
                let slot = self.install(
                    peer,
                    Phase::Opening(Box::new(init)),
                    remote,
                    now,
                    local,
                    stale.map_or(Displace::Any, Displace::Restart),
                )?;
                self.garlic(Garlic::Opened { by: Side::Local });
                match (stale, stall) {
                    (None, _) => {}
                    (Some(_), Some(cause)) => self.garlic(Garlic::Stalled { cause }),
                    (Some(_), None) => self.garlic(Garlic::Restarted),
                }
                if let Some(old) = stale
                    && let Some(state) = self.peers.get_mut(&old)
                {
                    state.retired = true;
                    let slots = self.by_peer.entry(peer).or_default();
                    slots.retain(|&id| id != old);
                    slots.push_back(old);
                }
                if data.is_some() {
                    self.carried(slot);
                }
                wire
            }
        };
        let mut wire = if active {
            encrypted
        } else {
            let mut wire = Vec::with_capacity(PREFIX + encrypted.len());
            wire.resize(PREFIX, 0);
            wire.extend_from_slice(&encrypted);
            wire
        };
        let length = (wire.len() - PREFIX) as u32;
        wire[Header::Standard.size()..PREFIX].copy_from_slice(&length.to_be_bytes());
        let wire = crate::tunnels::Standard::garlic(wire, draw(env), expiry)
            .map_err(|_| Error::Unreachable)?;
        Ok(Delivery {
            peer,
            via: None,
            receipt: None,
            gateway,
            turn,
            wire,
        })
    }
}

/// A later reply as opened: the session of its opening, the key it is
/// bound to, and what it carried.
type Later = (Slot, Key, zeroize::Zeroizing<Vec<u8>>);

impl Crypto {
    fn tagged(
        &mut self,
        slot: Slot,
        tag: [u8; 8],
        wire: &[u8],
        now: u32,
    ) -> Result<zeroize::Zeroizing<Vec<u8>>> {
        self.gate(slot);
        let state = self.peers.get_mut(&slot).ok_or(Error::Unreachable)?;
        match &mut state.phase {
            Phase::Opening(init) => {
                let (active, plain) = init.finish(self.keys.secret(state.remote), wire)?;
                state.received = now;
                let ends = state.expires;
                self.tags.remove(&tag);
                self.activate(slot, active, now)?;
                self.spent.keep(&self.budget, SPENT_TAGS, tag, ends);
                Ok(plain)
            }
            Phase::Active(session) => {
                let plain = session.open(wire, now);
                if plain.is_ok() {
                    state.received = now;
                    state.waiting = None;
                }
                self.update(slot, plain.is_ok().then_some(now))?;
                let plain = plain?;
                self.prefer(slot);
                Ok(plain)
            }
            _ => Err(Error::Unreachable),
        }
    }

    /// Opens a further reply to an answered opening, when its handshake is
    /// kept. The session it would set up is dropped: the first reply's
    /// stays the one both ends use, and reads on as after any message.
    fn later(&mut self, tag: [u8; 8], wire: &[u8], now: u32) -> Option<Result<Later>> {
        let (ends, handshake) = self.replied.find(&tag)?;
        let (slot, remote) = (handshake.slot, handshake.remote);
        let opened = handshake.init.finish(self.keys.secret(remote), wire);
        // An authenticated reply spends its tag even when its payload is
        // refused.
        if !handshake.init.tags().any(|unused| unused == tag) {
            self.replied.used(&tag);
            self.spent.keep(&self.budget, SPENT_TAGS, tag, ends);
        }
        let plain = match opened {
            Ok((_, plain)) => plain,
            Err(error) => return Some(Err(error.into())),
        };
        // The session may have ended since; what the reply carries is
        // still its peer's.
        if let Some(state) = self.peers.get_mut(&slot) {
            state.received = now;
            state.waiting = None;
            if self.update(slot, Some(now)).is_ok() {
                self.prefer(slot);
            }
        }
        Some(Ok((slot, remote, plain)))
    }

    pub fn receive(
        &mut self,
        outer: Message<'_>,
        now: u32,
    ) -> std::result::Result<Received, Dropped> {
        self.expire(now);
        let ms = u64::from(now) * 1000;
        if outer.kind != MessageType::Garlic {
            return Err(Dropped::new(Discard::Unexpected));
        }
        if expired(outer.expiration_ms, ms) {
            return Err(Dropped::new(Discard::Expired));
        }
        let (len, wire) = outer
            .payload
            .split_first_chunk::<4>()
            .because(Discard::Malformed)?;
        if u32::from_be_bytes(*len) as usize != wire.len() {
            return Err(Dropped::new(Discard::Malformed));
        }
        let tag = *wire.first_chunk::<8>().because(Discard::Malformed)?;
        let owner = self
            .tags
            .get(&tag)
            .and_then(|&i| self.owners.get(i as usize).copied().flatten());
        // The session it came on, which may have ended when it is a later
        // reply, and the key it is bound to.
        let mut known = None;
        let mut opening = None;
        let plain = if let Some(slot) = owner {
            let plain = self.tagged(slot, tag, wire, now);
            let plain = plain.because(Discard::SessionFailed)?;
            known = Some((slot, self.peers[&slot].remote));
            plain
        } else if let Some(later) = self.later(tag, wire, now) {
            let (slot, remote, plain) = later.because(Discard::SessionFailed)?;
            known = Some((slot, remote));
            plain
        } else if self.spent.holds(&tag) {
            return Err(Dropped::new(Discard::LaterReply));
        } else {
            let Ok(mut unknown) = ratchet::Opening::new(wire) else {
                self.unreadable = NonZeroU32::new(now);
                return Err(Dropped::new(Discard::NoSession));
            };
            let key = unknown.replay_key();
            // A recorded opening is refused before any key agreement.
            if self.recent.contains(&key, now) {
                return Err(Dropped::new(Discard::Replayed));
            }
            let opened = [
                Some(MlKem::MlKem768),
                None,
                Some(MlKem::MlKem512),
                Some(MlKem::MlKem1024),
            ]
            .into_iter()
            .find_map(|kem| {
                let secret = if kem.is_some() {
                    &self.keys.hybrid
                } else {
                    &self.keys.classic
                };
                unknown
                    .accept(suite(kem), secret, u64::from(now))
                    .ok()
                    .map(|r| (r, kem))
            });
            let Some(((responder, plain), kem)) = opened else {
                self.unreadable = NonZeroU32::new(now);
                return Err(Dropped::new(Discard::NoSession));
            };

            let remote = Key {
                public: responder.peer(),
                kem,
            };
            opening = Some((responder, remote, key));
            plain
        };
        // Share the authenticated allocation across cloves and keep its
        // zeroizing owner until the stream decoder drops the last slice.
        let plain = Bytes::from_owner(plain);
        let blocks = payload::decode(&plain)
            .map_err(Error::from)
            .because(Discard::Malformed)?;
        let mut data = Vec::new();
        let mut record = None;
        let mut reply = opening.is_some();
        let mut terminated = false;
        for block in &blocks {
            let msg = match block {
                Block::Clove(msg) => msg,
                Block::Destination(owner, msg) if *owner == self.keys.hash => msg,
                Block::Destination(..) => return Err(Dropped::new(Discard::NotForUs)),
                Block::Ack(acks) => {
                    if let Some((slot, _)) = known
                        && let Some(state) = self.peers.get_mut(&slot)
                    {
                        for ack in acks.as_chunks::<4>().0 {
                            let pair = (
                                u16::from_be_bytes([ack[0], ack[1]]),
                                u16::from_be_bytes([ack[2], ack[3]]),
                            );
                            if state.pending.contains(&(pair, self.revision)) {
                                state.sent = self.revision;
                                state.pending.clear();
                                if let Some(at) = state.update_due.take() {
                                    self.updates.remove(&(at, slot));
                                }
                                break;
                            }
                        }
                    }
                    continue;
                }
                Block::AckRequest => {
                    reply = true;
                    continue;
                }
                Block::Termination(_) => {
                    terminated = true;
                    continue;
                }
                Block::DateTime(_)
                | Block::Options(_)
                | Block::NextKey(_)
                | Block::MessageNumber(_)
                | Block::Padding(_)
                | Block::Unknown(..) => continue,
            };
            if expired(msg.expiration_ms, ms) {
                return Err(Dropped::new(Discard::Expired));
            }
            match msg.kind {
                MessageType::DatabaseStore if record.is_none() => {
                    record = Some(
                        lease::decode_store(msg)
                            .and_then(|store| store.verify(now))
                            .map_err(Error::from)
                            .because(Discard::LeaseSet)?,
                    )
                }
                MessageType::Data if msg.payload.len() <= weaver_i2p_proto::streaming::MAX_DATA => {
                    data.push(plain.slice_ref(msg.payload))
                }
                MessageType::DeliveryStatus => {}
                // A second lease set and an oversized payload too.
                MessageType::DatabaseStore
                | MessageType::Data
                | MessageType::DatabaseLookup
                | MessageType::DatabaseSearchReply
                | MessageType::Garlic
                | MessageType::TunnelData
                | MessageType::TunnelGateway
                | MessageType::TunnelBuild
                | MessageType::TunnelBuildReply
                | MessageType::VariableTunnelBuild
                | MessageType::VariableTunnelBuildReply
                | MessageType::ShortTunnelBuild
                | MessageType::OutboundTunnelBuildReply => {
                    return Err(Dropped::new(Discard::Unexpected));
                }
            }
        }
        let Some(peer) = known
            .map(|(slot, _)| slot.0)
            .or_else(|| record.as_ref().map(|r| r.hash()))
        else {
            let (_, _, key) = opening.because(Discard::UnknownSender)?;
            return self.unnamed(key, data, now);
        };
        if peer == self.keys.hash {
            return Err(Dropped::new(Discard::NotForUs));
        }
        let learned = record.is_some();
        if let Some(record) = record {
            let remote = opening
                .as_ref()
                .map(|(_, key, _)| *key)
                .or_else(|| known.map(|(_, remote)| remote))
                .because(Discard::LeaseSet)?;
            if record.hash() != peer || !record.keys().any(|k| k == remote) {
                return Err(Dropped::new(Discard::LeaseSet));
            }
            let session = known.and_then(|(slot, _)| self.peers.get(&slot));
            let local = session.is_some_and(|state| state.local);
            self.cache
                .learn(&self.budget, &record, now, local)
                .because(Discard::LeaseSet)?;
            self.events
                .emit(Event::Lease(crate::events::LeaseSet::PeerUpdated {
                    source: crate::events::LeaseSource::Garlic,
                }));
        }
        let slot = if let Some((responder, remote, key)) = opening {
            let destination = self.cache.get(peer, now).because(Discard::UnknownSender)?;
            if !destination.keys.contains(&remote) {
                return Err(Dropped::new(Discard::LeaseSet));
            }
            let local = destination.local;
            let before = self.openings.bytes();
            if !self.openings.admit(peer, now, self.share() / INDEX_BYTES) {
                return Err(Dropped::of(Error::Busy, Discard::Busy));
            }
            // The buckets are charged with the sessions they guard.
            self.held = self.held + self.openings.bytes() - before;
            if !self.settle() {
                return Err(Dropped::of(Error::Sessions, Discard::Busy));
            }
            let recorded = self.recordable(now);
            let displace = if recorded {
                Displace::Any
            } else {
                Displace::Unused
            };
            let id = self
                .install(
                    peer,
                    Phase::Answering(Some(Box::new(responder))),
                    remote,
                    now,
                    local,
                    displace,
                )
                .because(Discard::Busy)?;
            self.garlic(Garlic::Opened { by: Side::Remote });
            // Past the period's cap the opening is answered but not
            // recorded; a replay of it then meets the per-remote opening
            // rate, and takes only a slot that never carried data.
            if recorded {
                self.recent.insert(&key, now);
            }
            id
        } else {
            known.because(Discard::UnknownSender)?.0
        };
        if let Some(state) = self.peers.get(&slot) {
            if let Phase::Active(s) = &state.phase {
                reply |= s.needs_reply();
            }
            if !data.is_empty() {
                self.carried(slot);
            }
            if terminated {
                self.garlic(Garlic::Terminated);
                self.remove(slot);
            }
        }
        reply &= !terminated;
        Ok(Received {
            peer: Origin::Known(peer),
            data,
            reply,
            learned,
        })
    }

    /// Whether an opening's key may be recorded against replay at `now`. A
    /// period's first key allocates its bucket, charged with the sessions
    /// it guards; refused, the key is not recorded.
    fn recordable(&mut self, now: u32) -> bool {
        self.recent.admits(now) && {
            let grow = self.recent.growth(now);
            self.held += grow;
            (self.settle() && {
                self.recent.open(now);
                true
            }) || {
                self.held -= grow;
                self.settle();
                false
            }
        }
    }

    /// An opening that named no sender: no lease set came with it, and no
    /// session holds its key. As i2pd reads one (Garlic.cpp:545-551), its
    /// datagrams are handed on with no sender named. Nothing is installed
    /// and nothing answers it, so a sender that wants an answer opens again
    /// with its lease set. At most [`UNNAMED`] are read a second, and each
    /// is recorded against replay before its data is taken.
    fn unnamed(
        &mut self,
        key: [u8; 32],
        data: Vec<Bytes>,
        now: u32,
    ) -> std::result::Result<Received, Dropped> {
        if self.unnamed.0 != now {
            self.unnamed = (now, 0);
        }
        if self.unnamed.1 >= UNNAMED || !self.recordable(now) {
            return Err(Dropped::of(Error::Busy, Discard::Busy));
        }
        self.unnamed.1 += 1;
        self.recent.insert(&key, now);
        Ok(Received {
            peer: Origin::Unnamed,
            data,
            reply: false,
            learned: false,
        })
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::{RouterHash, sim::Simulation};
    use std::time::UNIX_EPOCH;
    const NOW: u32 = 1800000000;

    /// The most openings to one peer live at once.
    pub(in super::super) const MAX_OPENINGS: usize = OPENING_LIFE.div_ceil(OPENING_RESEND) as usize;
    /// What a session at the working receive rate holds when it steps its keys
    /// while its growth is held.
    const SESSION_WORKING: usize =
        ratchet::WORKING_HELD + ratchet::WORKING_TAGS * TAG_BYTES + INDEX_BYTES;
    /// What a session at the most receive rate holds when it steps its keys
    /// while its growth is held.
    const SESSION_CEILING: usize =
        ratchet::CEILING_HELD + ratchet::CEILING_TAGS * TAG_BYTES + INDEX_BYTES;

    impl Crypto {
        pub(in super::super) fn sessions_with(&self, peer: &DestHash) -> usize {
            self.established(peer)
        }

        /// `peer`'s unanswered openings and the bytes they hold.
        pub(in super::super) fn openings_held(&self, peer: &DestHash) -> (usize, usize) {
            let held = self.openings_to(peer).map(|slot| self.peers[&slot].held);
            held.fold((0, 0), |(n, bytes), held| (n + 1, bytes + held))
        }

        /// How many peers without sessions could be committed at once, with
        /// what the sessions hold now.
        pub(in super::super) fn promise_room(&self) -> usize {
            // The extra charge holds every unpinned session's bytes.
            let unpinned = self.held - self.committed_held;
            let backing =
                (self.promised_bytes() + self.budget.free(Class::Sessions) + self.extra_bytes())
                    .saturating_sub(unpinned)
                    .min(self.budget.session_share_bytes());
            backing / SESSION_QUIET
        }

        /// The tagset and message number `peer`'s first session seals next.
        pub(in super::super) fn next_message(&self, peer: DestHash) -> Option<(u16, u16)> {
            match &self.peers[&self.primary(peer)?].phase {
                Phase::Active(session) => session.next_message().ok(),
                _ => None,
            }
        }

        fn reset_openings(&mut self) {
            self.held -= self.openings.bytes();
            self.openings = Openings::new();
            self.settle();
        }

        /// What the sessions, opening buckets and replay filter hold.
        pub(in super::super) fn held_bytes(&self) -> usize {
            self.held
        }

        pub(in super::super) fn send(
            &mut self,
            env: &mut impl Env,
            peer: DestHash,
            data: Option<&[u8]>,
            now: u32,
        ) -> Result<Delivery> {
            self.send_turn(env, peer, data, now, 0)
        }
    }

    fn party(env: &mut impl Env, n: u8) -> Crypto {
        party_on(env, n, Budget::new(64).unwrap())
    }

    fn party_on(env: &mut impl Env, n: u8, budget: Budget) -> Crypto {
        let mut crypto = Crypto::new(Keys::generate(env).unwrap(), budget).unwrap();
        crypto
            .publish(
                &[Lease {
                    gateway: RouterHash::new([n; 32]),
                    tunnel: u32::from(n),
                    expires: NOW + 600,
                }],
                NOW,
            )
            .unwrap();
        crypto
    }

    fn parse(delivery: &Delivery) -> Message<'_> {
        Message::parse(Header::Standard, &delivery.wire, 65535).unwrap()
    }

    #[test]
    fn same_second_replacements_have_strictly_newer_signed_lease_sets() {
        let mut env = Simulation::new(UNIX_EPOCH).env(34);
        let mut a = party(&mut env, 1);
        let mut leases = a.leases.clone();
        for i in 1..=16 {
            leases[0].tunnel += 1;
            a.publish(&leases, NOW).unwrap();
            let record = lease::LeaseSet::parse(&a.local)
                .unwrap()
                .verify(NOW)
                .unwrap();
            assert_eq!(record.published(), NOW + i);
            assert_eq!(record.leases().next().unwrap().tunnel, leases[0].tunnel);
        }
        let last = a.local.clone();
        assert!(a.publish(&leases, NOW).is_err());
        assert_eq!(a.local, last);
        a.publish(&leases, NOW + 1).unwrap();
        assert_eq!(a.published, NOW + 17);
    }

    #[test]
    fn alternate_hybrids_bind_the_sender_on_open_reply_and_renewal() {
        for kem in [MlKem::MlKem512, MlKem::MlKem1024] {
            let mut env = Simulation::new(UNIX_EPOCH).env(33);
            let mut a = party(&mut env, 1);
            let mut b = party(&mut env, 2);
            let (source, target) = (a.keys.hash, b.keys.hash);
            let wire = b.keys.sign_for(&b.leases, NOW, kem).unwrap();
            let record = lease::LeaseSet::parse(&wire).unwrap().verify(NOW).unwrap();
            a.cache.insert(&a.budget, &record, NOW).unwrap();
            let open = a
                .send(&mut env, target, Some(b"\0\0\0\x03one"), NOW)
                .unwrap();
            assert_eq!(a.peers[&a.primary(target).unwrap()].remote.kem, Some(kem));
            assert_eq!(
                b.receive(parse(&open), NOW).unwrap().peer,
                Origin::Known(source)
            );
            let reply = b.send(&mut env, source, None, NOW).unwrap();
            assert_eq!(
                a.receive(parse(&reply), NOW).unwrap().peer,
                Origin::Known(target)
            );
            let mut renewed = a.leases.clone();
            renewed[0].tunnel += 10;
            a.publish(&renewed, NOW + 1).unwrap();
            let update = a.send(&mut env, target, None, NOW + 1).unwrap();
            assert!(b.receive(parse(&update), NOW + 1).unwrap().reply);
            let peer = b.cache.get(source, NOW + 1).unwrap();
            assert_eq!(peer.gateway(NOW + 1, 0, 0).unwrap().tunnel, 11);
            assert_eq!(peer.preferred.kem, Some(kem));
            let public = lease::LeaseSet::parse(&a.local)
                .unwrap()
                .verify(NOW + 1)
                .unwrap();
            assert!(!public.unpublished());
            assert_eq!(public.preferred().kem, Some(MlKem::MlKem768));
        }
    }

    #[test]
    fn authenticated_hybrid_session_reorders_and_rejects_replay() {
        let mut env = Simulation::new(UNIX_EPOCH).env(17);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        let mut c = party(&mut env, 3);
        let (alice, bob) = (a.keys.hash, b.keys.hash);
        let record = lease::LeaseSet::parse(&b.local)
            .unwrap()
            .verify(NOW)
            .unwrap();
        a.cache.insert(&a.budget, &record, NOW).unwrap();
        let open = a
            .send(&mut env, bob, Some(b"\0\0\0\x05start"), NOW)
            .unwrap();
        assert_eq!(open.gateway.tunnel, 2);
        assert!(a.peers[&a.primary(bob).unwrap()].remote.kem == Some(MlKem::MlKem768));
        assert_eq!(
            c.receive(parse(&open), NOW).err().map(|d| d.reason),
            Some(Discard::NoSession)
        );
        let mut delayed = parse(&open);
        delayed.expiration_ms = u64::from(NOW) * 1000 - 60_001;
        assert_eq!(
            b.receive(delayed, NOW).err().map(|d| d.reason),
            Some(Discard::Expired)
        );
        delayed.expiration_ms += 1;
        let got = b.receive(delayed, NOW).unwrap();
        assert!(got.reply);
        assert_eq!(got.peer, Origin::Known(alice));
        assert_eq!(got.data[0].as_ref(), b"\0\0\0\x05start");
        assert_eq!(
            b.receive(parse(&open), NOW).err().map(|d| d.reason),
            Some(Discard::Replayed)
        );
        assert!(!a.can_seal_inline(bob, NOW));
        assert!(!b.can_seal_inline(alice, NOW));
        let back = b
            .send(&mut env, alice, Some(b"\0\0\0\x05reply"), NOW)
            .unwrap();
        let got = a.receive(parse(&back), NOW).unwrap();
        assert_eq!(got.data[0].as_ref(), b"\0\0\0\x05reply");
        assert!(a.can_seal_inline(bob, NOW));
        let x = a.send(&mut env, bob, Some(b"\0\0\0\x03one"), NOW).unwrap();
        let y = a.send(&mut env, bob, Some(b"\0\0\0\x03two"), NOW).unwrap();
        assert_eq!(
            b.receive(parse(&y), NOW).unwrap().data[0].as_ref(),
            b"\0\0\0\x03two"
        );
        assert_eq!(
            b.receive(parse(&x), NOW).unwrap().data[0].as_ref(),
            b"\0\0\0\x03one"
        );
        assert_eq!(
            b.receive(parse(&x), NOW).err().map(|d| d.reason),
            Some(Discard::NoSession)
        );
        b.expire(NOW + 600);
        assert!(b.peers.is_empty() && b.tags.is_empty());
        assert!(b.cache.get(alice, NOW + 600).is_none());
    }

    fn know(a: &mut Crypto, b: &Crypto) {
        let record = lease::LeaseSet::parse(&b.local)
            .unwrap()
            .verify(NOW)
            .unwrap();
        a.cache.insert(&a.budget, &record, NOW).unwrap();
    }

    #[test]
    fn idle_lease_schedules_its_own_expiry_without_a_lookup_or_ratchet() {
        let mut env = Simulation::new(UNIX_EPOCH).env(76);
        let mut local = party(&mut env, 1);
        let remote = party(&mut env, 2);
        know(&mut local, &remote);
        assert!(local.peers.is_empty());
        assert_eq!(local.deadline(), Some(NOW + 600));
        local.expire(NOW + 599);
        assert!(!local.cache.leases(remote.keys.hash).is_empty());
        local.expire(NOW + 600);
        assert_eq!(local.deadline(), None);
        assert!(local.cache.leases(remote.keys.hash).is_empty());
        assert_eq!(local.budget.used(Class::Directory), 0);
    }

    fn establish(env: &mut impl Env, local: &mut Crypto, remote: &mut Crypto) {
        know(local, remote);
        let open = local.send(env, remote.keys.hash, None, NOW).unwrap();
        assert!(remote.receive(parse(&open), NOW).unwrap().reply);
        let reply = remote.send(env, local.keys.hash, None, NOW).unwrap();
        local.receive(parse(&reply), NOW).unwrap();
        assert!(local.can_seal_inline(remote.keys.hash, NOW));
    }

    // Open sessions from fresh remotes until one ends another; the count
    // held then.
    fn fill(env: &mut impl Env, busy: &mut Crypto, seed: u8) -> Vec<DestHash> {
        let mut quiet = Vec::new();
        loop {
            let before = busy.peers.len();
            let mut other = party(env, seed);
            establish(env, busy, &mut other);
            quiet.push(other.keys.hash);
            if busy.peers.len() == before {
                return quiet;
            }
        }
    }

    // An address holds nothing until it opens a session. One that took the
    // whole class gives its idle sessions back at its next growth once
    // other addresses share the class, and they open theirs.
    #[test]
    fn busy_address_leaves_other_destinations_a_first_ratchet_and_releases_idle_indices() {
        let mut env = Simulation::new(UNIX_EPOCH).env(42);
        let budget = Budget::configured(64).unwrap();
        let mut busy = party_on(&mut env, 1, budget.clone());
        assert_eq!(budget.used(Class::Sessions), 0);
        let mut remote = party(&mut env, 2);
        establish(&mut env, &mut busy, &mut remote);
        // Carrying data keeps it past the idle sessions.
        let packet = busy
            .send(&mut env, remote.keys.hash, Some(b"\0\0\0\x03one"), NOW)
            .unwrap();
        remote.receive(parse(&packet), NOW).unwrap();
        fill(&mut env, &mut busy, 3);
        // What the sessions hold is charged, and nothing else.
        assert_eq!(
            busy.held,
            busy.peers.values().map(|s| s.held).sum::<usize>()
        );
        assert_eq!(busy.extra_bytes(), busy.held);
        assert_eq!(budget.used(Class::Sessions), busy.extra_bytes());
        assert!(budget.charge(Class::Sessions, SESSION_MAX).is_err());
        let mut others = [4, 5, 6].map(|n| party_on(&mut env, n, budget.clone()));
        assert_eq!(budget.used(Class::Sessions), busy.extra_bytes());
        // Its share is now a quarter: its next session ends idle ones
        // until it holds no more.
        let mut late = party(&mut env, 7);
        establish(&mut env, &mut busy, &mut late);
        assert!(busy.extra_bytes() <= budget.session_share_bytes());
        assert!(busy.primary(remote.keys.hash).is_some());
        let used = budget.used(Class::Sessions);
        for local in &mut others {
            establish(&mut env, local, &mut remote);
        }
        let opened: usize = others.iter().map(|o| o.extra_bytes()).sum();
        assert!(opened > 0);
        assert_eq!(budget.used(Class::Sessions), used + opened);
        // The fill outran the lease cache's rows; learn the remote again.
        know(&mut busy, &remote);
        // Exercise the same remote through four independent tag spaces.
        for local in others.iter_mut().chain(std::iter::once(&mut busy)) {
            let packet = local
                .send(&mut env, remote.keys.hash, Some(b"\0\0\0\x03one"), NOW + 1)
                .unwrap();
            let got = remote.receive(parse(&packet), NOW + 1).unwrap();
            assert_eq!(got.peer, Origin::Known(local.keys.hash));
            assert_eq!(got.data[0].as_ref(), b"\0\0\0\x03one");
        }
        let peak = busy.tags.capacity();
        busy.expire(NOW + 600);
        assert_eq!(busy.peers.len(), 1);
        assert!(busy.primary(remote.keys.hash).is_some());
        assert!(busy.tags.capacity() < peak);
        assert_eq!(busy.extra_bytes(), busy.held);
        assert_eq!(busy.holes.bytes(), busy.free.len() * HOLE_BYTES);
        let others_held: usize = others.iter().map(|o| o.extra_bytes()).sum();
        let holes = busy.holes.bytes();
        assert_eq!(
            budget.used(Class::Sessions),
            busy.held + holes + others_held
        );
        busy.expire(NOW + 601);
        assert_eq!(busy.deadline(), None);
        assert_eq!(busy.held, 0);
        assert_eq!(busy.tags.capacity(), 0);
        assert_eq!(busy.peers.capacity(), 0);
        assert_eq!(busy.by_peer.capacity(), 0);
        assert_eq!(busy.owners.capacity(), 0);
        assert_eq!(busy.free.capacity(), 0);
        assert_eq!(busy.holes.bytes(), 0);
        assert!(busy.lru.is_empty() && busy.timers.is_empty());
        drop((busy, others));
        assert_eq!(budget.used(Class::Sessions), 0);
    }

    #[test]
    fn an_address_holds_its_fair_share_and_evicts_sessions_that_never_carried_data_first() {
        let mut env = Simulation::new(UNIX_EPOCH).env(43);
        let budget = Budget::configured(64).unwrap();
        let mut busy = party_on(&mut env, 1, budget.clone());
        let _neighbour = party_on(&mut env, 2, budget.clone());
        let share = budget.general_limit(Class::Sessions) / 2;
        assert_eq!(budget.session_share_bytes(), share);
        assert!(share >= SHARE_FLOOR * SESSION_MAX);
        let mut first = party(&mut env, 3);
        establish(&mut env, &mut busy, &mut first);
        let packet = busy
            .send(&mut env, first.keys.hash, Some(b"\0\0\0\x03one"), NOW)
            .unwrap();
        assert_eq!(
            first.receive(parse(&packet), NOW).unwrap().data[0].as_ref(),
            b"\0\0\0\x03one"
        );
        let quiet = fill(&mut env, &mut busy, 4);
        // Half the remainder is left for the neighbour.
        assert!(busy.extra_bytes() <= share);
        assert!(!busy.headroom());
        assert_eq!(budget.used(Class::Sessions), busy.extra_bytes());
        // The oldest session carried data, so the oldest idle one went.
        assert!(busy.primary(first.keys.hash).is_some());
        assert!(busy.primary(quiet[0]).is_none());
        assert!(quiet[1..].iter().all(|&q| busy.primary(q).is_some()));
    }

    // A peer with a live stream keeps its sessions: a new session that
    // could only end one of them is refused with its own error, and the
    // pinned sessions go on carrying. Unpinned, they are ended first again.
    #[test]
    fn a_session_to_a_peer_with_a_live_stream_is_never_ended_for_room() {
        let mut env = Simulation::new(UNIX_EPOCH).env(44);
        let budget = Budget::configured(64).unwrap();
        let mut busy = party_on(&mut env, 1, budget.clone());
        let quiet = fill(&mut env, &mut busy, 3);
        let held: Vec<DestHash> = quiet[1..].to_vec();
        for &peer in &held {
            busy.pin(peer);
        }
        assert!(busy.lru.is_empty());
        let before = (busy.peers.len(), budget.used(Class::Sessions));
        let mut late = party(&mut env, 5);
        know(&mut busy, &late);
        assert_eq!(
            busy.send(&mut env, late.keys.hash, None, NOW).err(),
            Some(Error::Sessions)
        );
        assert_eq!((busy.peers.len(), budget.used(Class::Sessions)), before);
        assert!(held.iter().all(|&p| busy.primary(p).is_some()));
        // An inbound opening meets the same refusal.
        know(&mut late, &busy);
        let open = late.send(&mut env, busy.keys.hash, None, NOW).unwrap();
        assert!(busy.receive(parse(&open), NOW).is_err());
        assert!(held.iter().all(|&p| busy.primary(p).is_some()));
        busy.unpin(held[0]);
        establish(&mut env, &mut busy, &mut late);
        assert!(busy.primary(held[0]).is_none());
        assert!(held[1..].iter().all(|&p| busy.primary(p).is_some()));
    }

    // Every committed peer's sessions are promised what they hold, in
    // Sessions permits, and a quiet session's bytes while its dial is
    // pending. The dial past what the share and the class can back is
    // refused. Committed sessions growing past what was promised end none
    // of them: their windows stop growing when the bytes run out, and
    // quiet sessions give way as far as the growth that was had.
    #[test]
    fn a_session_with_a_live_stream_never_closes_for_room() {
        let mut env = Simulation::new(UNIX_EPOCH).env(46);
        let budget = Budget::configured(64).unwrap();
        let mut busy = party_on(&mut env, 1, budget.clone());
        let quiet: Vec<DestHash> = (0..8)
            .map(|n| {
                let mut other = party(&mut env, 100 + n);
                establish(&mut env, &mut busy, &mut other);
                other.keys.hash
            })
            .collect();
        let room = busy.promise_room();
        let before = budget.used(Class::Sessions);
        let mut live = Vec::new();
        let late = loop {
            let mut other = party(&mut env, (live.len() % 90) as u8 + 2);
            if busy.promise(other.keys.hash).is_err() {
                break other;
            }
            establish(&mut env, &mut busy, &mut other);
            busy.pin(other.keys.hash);
            busy.release(other.keys.hash);
            live.push(other.keys.hash);
        };
        assert!(live.len() >= room, "{} of {room}", live.len());
        assert!(live.iter().all(|&p| busy.primary(p).is_some()));
        // Quiet, they are promised what they hold.
        assert_eq!(busy.allowance(), busy.committed_held);
        assert_eq!(busy.promised_bytes(), busy.committed_held);
        assert!(budget.used(Class::Sessions) >= before + busy.promised_bytes());
        assert!(!busy.admits_stream(&late.keys.hash));
        // Past what was promised, growth is best effort and still ends no
        // live session.
        for &peer in &live {
            let slot = busy.primary(peer).unwrap();
            let state = busy.peers.get_mut(&slot).unwrap();
            state.grown = SESSION_MAX - weight(&state.phase);
            busy.resize(slot).unwrap();
            assert_eq!(busy.peers[&slot].held, SESSION_MAX);
        }
        assert!(live.iter().all(|&p| busy.primary(p).is_some()));
        assert!(quiet.iter().any(|&p| busy.primary(p).is_none()));
        assert_eq!(busy.committed_held, live.len() * SESSION_MAX);
        // With the bytes gone, a live session's windows stop growing.
        let slot = busy.primary(live[0]).unwrap();
        assert_eq!(busy.growth(slot), ratchet::Growth::Held);
        // A session to another peer may take a quiet one's place, never a
        // live one's, and its stream is still refused.
        let mut late = late;
        know(&mut busy, &late);
        let _ = busy.send(&mut env, late.keys.hash, None, NOW);
        know(&mut late, &busy);
        let open = late.send(&mut env, busy.keys.hash, None, NOW).unwrap();
        let _ = busy.receive(parse(&open), NOW);
        assert!(live.iter().all(|&p| busy.primary(p).is_some()));
        assert_eq!(busy.promise(late.keys.hash), Err(Error::Sessions));
        // The live sessions give their growth back, and the promise follows.
        for &peer in &live {
            let slot = busy.primary(peer).unwrap();
            busy.peers.get_mut(&slot).unwrap().grown = 0;
            busy.resize(slot).unwrap();
        }
        assert_eq!(busy.promised_bytes(), busy.allowance());
        // The last streams to peers end: what they held goes back, and the
        // late peer's sessions, an inbound and an outbound one by now, fit.
        let mut ended = 0;
        while !busy.admits_stream(&late.keys.hash) {
            busy.unpin(live[ended]);
            ended += 1;
        }
        assert!(ended <= 4, "{ended}");
        assert_eq!(busy.promised_bytes(), busy.allowance());
        for &peer in &live[ended..] {
            busy.unpin(peer);
        }
        assert_eq!(busy.allowance(), 0);
        assert_eq!(busy.promised_bytes(), 0);
        assert!(busy.promised.is_none());
    }

    // A committed peer is promised what its session holds, and one growth
    // step while its receive rate needs more than the quiet span. At each
    // message the Sessions bytes charged for it follow what it holds, as
    // its window grows to its rate and as it comes back when the rate
    // falls; with nothing read, the step goes back after the rate is gone.
    #[test]
    fn a_committed_session_is_charged_what_it_holds_and_a_step_while_busy() {
        let mut env = Simulation::new(UNIX_EPOCH).env(50);
        let budget = Budget::configured(64).unwrap();
        let mut busy = party_on(&mut env, 1, budget.clone());
        let mut other = party(&mut env, 2);
        busy.promise(other.keys.hash).unwrap();
        establish(&mut env, &mut busy, &mut other);
        know(&mut busy, &other);
        busy.pin(other.keys.hash);
        busy.release(other.keys.hash);
        let slot = busy.primary(other.keys.hash).unwrap();
        let peer = other.keys.hash;
        // Every byte the session holds is promised; nothing else is held.
        let charged = |busy: &Crypto| {
            let state = &busy.peers[&slot];
            let held = weight(&state.phase);
            assert_eq!(state.held, held);
            assert_eq!(busy.extra_bytes(), 0);
            let promised = held + usize::from(state.busy) * GROWTH_STEP;
            assert_eq!(budget.used(Class::Sessions), promised);
            (held, state.busy)
        };
        // A message read on the session, and a reply so neither end
        // restarts it.
        let mut read = |busy: &mut Crypto, now: u32| {
            let data = Some(&b"\0\0\0\x03one"[..]);
            let m = other.send(&mut env, busy.keys.hash, data, now).unwrap();
            busy.receive(parse(&m), now).unwrap();
            let m = busy.send(&mut env, peer, data, now).unwrap();
            other.receive(parse(&m), now).unwrap();
            charged(busy)
        };
        let (quiet, idle) = charged(&busy);
        assert!(!idle);
        // Sixty messages in a second: the window grows to look sixty ahead,
        // with a step promised once the rate passes the quiet span.
        let mut peak = (quiet, false);
        for _ in 0..60 {
            peak = read(&mut busy, NOW);
        }
        assert!(peak.1 && peak.0 > quiet, "{peak:?} from {quiet}");
        assert_eq!(tags_of(&busy, peer), 60);
        // One message every five seconds: the rate falls, the step goes
        // back, the peer uses up the surplus and the window comes back to
        // the quiet span, giving its memory back.
        let mut now = NOW;
        let mut last = peak;
        let mut calm = None;
        while tags_of(&busy, peer) > 24 {
            now += 5;
            last = read(&mut busy, now);
            if !last.1 {
                calm.get_or_insert(now);
            }
            assert!(now < NOW + 4 * ratchet::LOSS_SECONDS);
        }
        assert!(calm.is_some_and(|at| at < now), "{calm:?}");
        assert!(last.0 < peak.0, "{last:?} of {peak:?}");
        assert_eq!(last.0, SESSION_QUIET);
        // A burst, then nothing: the quiet timer gives the step back.
        for _ in 0..30 {
            last = read(&mut busy, now);
        }
        assert!(last.1);
        let promised = busy.promised_bytes();
        busy.expire(now + 2 * ratchet::LOSS_SECONDS);
        assert_eq!(charged(&busy), (last.0, false));
        assert_eq!(busy.promised_bytes(), promised - GROWTH_STEP);
    }

    // A session moving data at the most rate that steps its keys while its
    // growth is held is charged its ceiling figure exactly, the step
    // before it runs.
    #[test]
    fn a_held_key_step_weighs_the_ceiling_figure() {
        let mut env = Simulation::new(UNIX_EPOCH).env(49);
        let budget = Budget::configured(64).unwrap();
        let mut busy = party_on(&mut env, 1, budget.clone());
        let mut other = party(&mut env, 2);
        busy.promise(other.keys.hash).unwrap();
        establish(&mut env, &mut busy, &mut other);
        know(&mut busy, &other);
        busy.pin(other.keys.hash);
        busy.release(other.keys.hash);
        let slot = busy.primary(other.keys.hash).unwrap();
        let mut waited = 0;
        let mut step = |busy: &mut Crypto, other: &mut Crypto, pressure: &mut [Charge]| {
            let m = other.send(&mut env, busy.keys.hash, None, NOW).unwrap();
            busy.receive(parse(&m), NOW).unwrap();
            let peer = other.keys.hash;
            for m in send_stepping(&mut env, busy, peer, pressure, &mut waited) {
                other.receive(parse(&m), NOW).unwrap();
            }
        };
        let generation = |busy: &Crypto| match &busy.peers[&slot].phase {
            Phase::Active(session) => session.receive_generation(),
            _ => unreachable!(),
        };
        for _ in 0..1000 {
            step(&mut busy, &mut other, &mut []);
        }
        // With what it holds past its promise and the class taken, growth
        // finds no bytes, and the key step waits for its own.
        let mut pressure = exhaust(&budget);
        busy.peers.get_mut(&slot).unwrap().grown = SESSION_MAX;
        busy.resize(slot).unwrap();
        let start = generation(&busy);
        while generation(&busy) == start {
            step(&mut busy, &mut other, &mut pressure);
        }
        // The step's journal is drained; the next messages trim it.
        for _ in 0..2 {
            step(&mut busy, &mut other, &mut pressure);
        }
        assert_eq!(waited, 1);
        drop(pressure);
        assert_eq!(weight(&busy.peers[&slot].phase), SESSION_CEILING);
    }

    // A new tag that collides with another session's ends its session by
    // its own tag list: the index keeps the other owner's tag and holds
    // none of the ended session's.
    #[test]
    fn a_tag_conflict_ends_the_session_and_leaves_none_of_its_tags() {
        let mut env = Simulation::new(UNIX_EPOCH).env(53);
        let mut busy = party(&mut env, 1);
        let mut other = party(&mut env, 2);
        let mut third = party(&mut env, 3);
        establish(&mut env, &mut busy, &mut other);
        establish(&mut env, &mut busy, &mut third);
        let peer = other.keys.hash;
        let owner = busy.peers[&busy.primary(peer).unwrap()].owner;
        let rival = busy.peers[&busy.primary(third.keys.hash).unwrap()].owner;
        // The peer's next messages carry the tags `busy` adds as it reads.
        let sent: Vec<Delivery> = (0..64)
            .map(|_| other.send(&mut env, busy.keys.hash, None, NOW).unwrap())
            .collect();
        let tag_of = |m: &Delivery| -> [u8; 8] { parse(m).payload[4..12].try_into().unwrap() };
        let tag = sent
            .iter()
            .map(tag_of)
            .find(|tag| !busy.tags.contains_key(tag))
            .unwrap();
        busy.tags.insert(tag, rival);
        let ended = sent
            .iter()
            .position(|m| busy.receive(parse(m), NOW).is_err());
        assert!(ended.is_some());
        assert_eq!(busy.primary(peer), None);
        assert_eq!(busy.tags.get(&tag), Some(&rival));
        assert!(busy.tags.values().all(|&p| p != owner));
    }

    fn tags_to(local: &Crypto, slot: Slot) -> usize {
        let owner = local.peers.get(&slot).map(|s| s.owner);
        local.tags.values().filter(|&&o| Some(o) == owner).count()
    }

    // The far end answers the first opening it reads, whatever follows it.
    #[test]
    fn the_first_opening_is_answered_after_a_burst_of_later_ones() {
        let mut env = Simulation::new(UNIX_EPOCH).env(77);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        know(&mut a, &b);
        let peer = b.keys.hash;
        let first = a.send(&mut env, peer, Some(b"\0\0\0\x03one"), NOW).unwrap();
        let oldest = a.primary(peer).unwrap();
        for n in 1..=2 * PER_PEER as u32 {
            let later = a.send(&mut env, peer, Some(b"\0\0\0\x03two"), NOW + n);
            // Each takes another place in the peer's leases and our tunnels.
            assert_eq!(u32::from(later.unwrap().turn), n);
        }
        assert_eq!(a.by_peer[&peer].len(), 1 + 2 * PER_PEER);
        assert!(a.by_peer[&peer].contains(&oldest));
        let now = NOW + 50;
        assert!(b.receive(parse(&first), NOW).unwrap().reply);
        let reply = b.send(&mut env, a.keys.hash, None, now).unwrap();
        assert_eq!(
            a.receive(parse(&reply), now).unwrap().peer,
            Origin::Known(peer)
        );
        assert_eq!(a.primary(peer), Some(oldest));
        assert_eq!(a.established(&peer), 1);
    }

    #[test]
    fn an_opening_past_its_time_goes_with_its_reply_tags() {
        let mut env = Simulation::new(UNIX_EPOCH).env(78);
        let mut a = party(&mut env, 1);
        let b = party(&mut env, 2);
        know(&mut a, &b);
        let peer = b.keys.hash;
        let empty = a.held;
        a.send(&mut env, peer, None, NOW).unwrap();
        let first = a.primary(peer).unwrap();
        let held = a.held - empty;
        a.send(&mut env, peer, None, NOW + OPENING_RESEND).unwrap();
        let second = a.primary(peer).unwrap();
        let tags = tags_to(&a, first);
        assert!(tags > 0);
        a.expire(NOW + OPENING_LIFE - 1);
        assert_eq!(a.tags.len(), 2 * tags);
        a.expire(NOW + OPENING_LIFE);
        assert!(!a.peers.contains_key(&first));
        assert_eq!(a.tags.len(), tags_to(&a, second));
        assert_eq!(a.held - empty, held);
        a.expire(NOW + OPENING_LIFE + OPENING_RESEND);
        assert!(a.peers.is_empty() && a.tags.is_empty());
        assert_eq!(a.held, empty);
    }

    #[test]
    fn an_opening_ended_for_room_is_its_peers_newest() {
        let mut env = Simulation::new(UNIX_EPOCH).env(79);
        let budget = Budget::configured(64).unwrap();
        let mut a = party_on(&mut env, 1, budget.clone());
        let b = party(&mut env, 2);
        let c = party(&mut env, 3);
        know(&mut a, &b);
        know(&mut a, &c);
        let peer = b.keys.hash;
        let open = |a: &mut Crypto, env: &mut _, now| {
            a.send(env, peer, None, now).unwrap();
            a.primary(peer).unwrap()
        };
        let oldest = open(&mut a, &mut env, NOW);
        let middle = open(&mut a, &mut env, NOW + 9);
        let newest = open(&mut a, &mut env, NOW + 18);
        let _rest = exhaust(&budget);
        // For another peer, and then for the same one.
        a.send(&mut env, c.keys.hash, None, NOW + 19).unwrap();
        assert_eq!(a.by_peer[&peer], [middle, oldest]);
        assert!(!a.peers.contains_key(&newest));
        let last = open(&mut a, &mut env, NOW + 27);
        assert_eq!(a.by_peer[&peer], [last, oldest]);
        // With no other session, the oldest stays and the new one is refused.
        let other = a.primary(c.keys.hash).unwrap();
        a.remove(other);
        a.remove(last);
        let _rest = exhaust(&budget);
        assert_eq!(
            a.send(&mut env, peer, None, NOW + 36).err(),
            Some(Error::Sessions)
        );
        assert_eq!(a.by_peer[&peer], [oldest]);
    }

    #[test]
    fn an_answered_opening_joins_the_sessions_the_cap_bounds() {
        let mut env = Simulation::new(UNIX_EPOCH).env(80);
        let mut a = party(&mut env, 1);
        let mut peers = four_sessions_of_one_peer(&mut env, &mut a, [true, true, false, true]);
        let peer = peers[0].keys.hash;
        let idle = *a.by_peer[&peer]
            .iter()
            .find(|id| !a.peers[id].carried)
            .unwrap();
        // The peer's keys as a fifth instance of it holds them; the four
        // sessions are past use, so the next send opens one.
        let mut fresh = party(&mut Simulation::new(UNIX_EPOCH).env(61), 2);
        for slot in a.by_peer[&peer].clone() {
            a.peers.get_mut(&slot).unwrap().retired = true;
        }
        let open = a.send(&mut env, peer, Some(b"\0\0\0\x03new"), NOW).unwrap();
        let slot = a.primary(peer).unwrap();
        assert_eq!(a.by_peer[&peer].len(), PER_PEER + 1);
        assert!(fresh.receive(parse(&open), NOW).unwrap().reply);
        let reply = fresh.send(&mut env, a.keys.hash, None, NOW).unwrap();
        a.receive(parse(&reply), NOW).unwrap();
        assert_eq!(a.by_peer[&peer].len(), PER_PEER);
        assert_eq!(a.primary(peer), Some(slot));
        assert!(!a.by_peer[&peer].contains(&idle));
        for (n, b) in peers.iter_mut().enumerate() {
            if n != 2 {
                still_decrypts(&mut env, &mut a, b);
            }
        }
    }

    // Take every free general Sessions byte.
    fn exhaust(budget: &Budget) -> Vec<Charge> {
        let mut held = Vec::new();
        let mut bytes = budget.limit(Class::Sessions);
        while bytes > 0 {
            match budget.charge(Class::Sessions, bytes) {
                Ok(charge) => held.push(charge),
                Err(_) => bytes /= 2,
            }
        }
        held
    }

    // The key steps `crypto` deferred since its events were last taken.
    fn deferred(crypto: &mut Crypto) -> usize {
        let steps = Event::Garlic(Garlic::StepDeferred);
        crypto.events.take().iter().filter(|e| **e == steps).count()
    }

    // Send from `busy` to `peer`. A key step refused for want of Sessions
    // bytes is charged nothing and deferred: the message goes without it.
    // With exactly its own bytes given back from `pressure`, the next send
    // takes it. Counts the deferred steps in `waited`.
    fn send_stepping(
        env: &mut impl Env,
        busy: &mut Crypto,
        peer: DestHash,
        pressure: &mut [Charge],
        waited: &mut usize,
    ) -> impl Iterator<Item = Delivery> {
        let used = busy.budget.used(Class::Sessions);
        deferred(busy);
        let first = busy.send(env, peer, None, NOW).unwrap();
        if deferred(busy) == 0 {
            return [Some(first), None].into_iter().flatten();
        }
        assert_eq!(busy.budget.used(Class::Sessions), used);
        let slot = busy.primary(peer).unwrap();
        let Phase::Active(session) = &busy.peers[&slot].phase else {
            unreachable!()
        };
        let step = session.step(NOW).unwrap();
        let bytes = step.held + step.tags * TAG_BYTES;
        let charge = pressure.iter_mut().find(|c| c.bytes() >= bytes).unwrap();
        drop(charge.take(bytes).unwrap());
        *waited += 1;
        let next = busy.send(env, peer, None, NOW).unwrap();
        assert_eq!(deferred(busy), 0);
        [Some(first), Some(next)].into_iter().flatten()
    }

    // The key generation `peer`'s first session at `local` sends on.
    fn sending(local: &Crypto, peer: DestHash) -> u16 {
        let slot = local.primary(peer).unwrap();
        let Phase::Active(session) = &local.peers[&slot].phase else {
            unreachable!()
        };
        session.next_message().unwrap().0
    }

    // With the Sessions class taken by other holders, a committed session
    // owed a key step still carries data: the peer reads it, gets no
    // reverse key and stays on its tagset, and its repeated forward key is
    // accepted. With room back, the next send carries the reverse key, the
    // peer moves to the new tagset, and the new receive window reads it.
    #[test]
    fn a_key_step_without_room_is_deferred_and_data_still_reaches_the_peer() {
        let mut env = Simulation::new(UNIX_EPOCH).env(51);
        let budget = Budget::configured(64).unwrap();
        let mut busy = party_on(&mut env, 1, budget.clone());
        let mut other = party(&mut env, 2);
        busy.promise(other.keys.hash).unwrap();
        establish(&mut env, &mut busy, &mut other);
        know(&mut busy, &other);
        busy.pin(other.keys.hash);
        busy.release(other.keys.hash);
        let slot = busy.primary(other.keys.hash).unwrap();
        busy.peers.get_mut(&slot).unwrap().grown = SESSION_MAX;
        busy.resize(slot).unwrap();
        let pressure = exhaust(&budget);
        let peer = other.keys.hash;
        let owed = |busy: &Crypto| match &busy.peers[&slot].phase {
            Phase::Active(session) => session.step(NOW).is_some(),
            _ => unreachable!(),
        };
        let mut data = vec![0x5a; 64];
        data[..4].copy_from_slice(&60u32.to_be_bytes());
        // Read the peer until it sends a forward key.
        while !owed(&busy) {
            let m = other.send(&mut env, busy.keys.hash, None, NOW).unwrap();
            busy.receive(parse(&m), NOW).unwrap();
        }
        let generation = sending(&other, busy.keys.hash);
        for _ in 0..3 {
            let m = busy.send(&mut env, peer, Some(&data), NOW).unwrap();
            let got = other.receive(parse(&m), NOW).unwrap();
            assert_eq!(got.data.len(), 1);
            assert_eq!(got.data[0].as_ref(), &data[..]);
            assert_eq!(sending(&other, busy.keys.hash), generation);
            // The peer repeats the same forward key; it is accepted.
            let m = other.send(&mut env, busy.keys.hash, None, NOW).unwrap();
            busy.receive(parse(&m), NOW).unwrap();
            assert!(owed(&busy));
        }
        assert_eq!(deferred(&mut busy), 3);
        assert_eq!(busy.primary(peer), Some(slot));
        drop(pressure);
        let m = busy.send(&mut env, peer, Some(&data), NOW).unwrap();
        assert_eq!(deferred(&mut busy), 0);
        assert!(!owed(&busy));
        other.receive(parse(&m), NOW).unwrap();
        assert_eq!(sending(&other, busy.keys.hash), generation + 1);
        let m = other.send(&mut env, busy.keys.hash, None, NOW).unwrap();
        let tag: [u8; 8] = parse(&m).payload[4..12].try_into().unwrap();
        assert!(busy.tags.contains_key(&tag));
        busy.receive(parse(&m), NOW).unwrap();
    }

    // The tags `peer`'s first session at `local` holds.
    fn tags_of(local: &Crypto, peer: DestHash) -> usize {
        let slot = local.primary(peer).unwrap();
        match &local.peers[&slot].phase {
            Phase::Active(session) => session.tag_count(),
            _ => 0,
        }
    }

    // A committed session with no bytes left to grow reads every message
    // its peer sends in order, across key steps, with its windows held at
    // their span; each key step waits for its own bytes, charged before it
    // runs. With the bytes back, the windows grow to the full look-ahead.
    // A loss run past the held span ends that tagset, and the peer's next
    // session after its restart timer reads again.
    #[test]
    fn a_session_held_from_growing_reads_in_order_traffic_and_recovers_from_loss() {
        let mut env = Simulation::new(UNIX_EPOCH).env(47);
        let budget = Budget::configured(64).unwrap();
        let mut busy = party_on(&mut env, 1, budget.clone());
        let mut other = party(&mut env, 2);
        busy.promise(other.keys.hash).unwrap();
        establish(&mut env, &mut busy, &mut other);
        know(&mut busy, &other);
        busy.pin(other.keys.hash);
        busy.release(other.keys.hash);
        let slot = busy.primary(other.keys.hash).unwrap();
        // Use up what this session may hold and every free Sessions byte.
        let state = busy.peers.get_mut(&slot).unwrap();
        state.grown = SESSION_MAX;
        busy.resize(slot).unwrap();
        let mut pressure = exhaust(&budget);
        assert_eq!(busy.growth(slot), ratchet::Growth::Held);
        let mut step = |busy: &mut Crypto, other: &mut Crypto, pressure: &mut [Charge], count| {
            let mut waited = 0;
            for _ in 0..count {
                let m = other.send(&mut env, busy.keys.hash, None, NOW).unwrap();
                busy.receive(parse(&m), NOW).unwrap();
                let peer = other.keys.hash;
                for m in send_stepping(&mut env, busy, peer, pressure, &mut waited) {
                    other.receive(parse(&m), NOW).unwrap();
                }
            }
            waited
        };
        let waited = step(&mut busy, &mut other, &mut pressure, 9000);
        assert!(waited >= 1, "{waited}");
        assert_eq!(busy.primary(other.keys.hash), Some(slot));
        assert!(tags_of(&busy, other.keys.hash) <= 64);
        drop(pressure);
        busy.peers.get_mut(&slot).unwrap().grown = 0;
        busy.resize(slot).unwrap();
        assert_eq!(busy.growth(slot), ratchet::Growth::Allowed);
        assert_eq!(step(&mut busy, &mut other, &mut [], 4), 0);
        assert!(tags_of(&busy, other.keys.hash) >= 160);
        // Held again, a run of lost messages longer than the held span.
        let mut env2 = Simulation::new(UNIX_EPOCH).env(48);
        let budget = Budget::configured(64).unwrap();
        let mut busy = party_on(&mut env2, 1, budget.clone());
        let mut other = party(&mut env2, 3);
        busy.promise(other.keys.hash).unwrap();
        establish(&mut env2, &mut busy, &mut other);
        busy.pin(other.keys.hash);
        busy.release(other.keys.hash);
        let slot = busy.primary(other.keys.hash).unwrap();
        busy.peers.get_mut(&slot).unwrap().grown = SESSION_MAX;
        busy.resize(slot).unwrap();
        let pressure = exhaust(&budget);
        for _ in 0..64 {
            other.send(&mut env2, busy.keys.hash, None, NOW).unwrap();
        }
        for _ in 0..4 {
            let m = other.send(&mut env2, busy.keys.hash, None, NOW).unwrap();
            assert!(busy.receive(parse(&m), NOW).is_err());
        }
        // A second session for a committed peer is promised its allowance
        // too, so it waits for the bytes: with them back, the peer, having
        // heard nothing, opens a new session once its restart timer
        // passes, and that one reads.
        drop(pressure);
        let later = NOW + RESTART + 1;
        let m = other.send(&mut env2, busy.keys.hash, None, later).unwrap();
        assert!(busy.receive(parse(&m), later).is_ok());
    }

    // An idle session is charged what it holds, far below the most one
    // can hold.
    #[test]
    fn an_idle_session_is_charged_what_it_holds() {
        let mut env = Simulation::new(UNIX_EPOCH).env(45);
        let budget = Budget::configured(64).unwrap();
        let mut local = party_on(&mut env, 1, budget.clone());
        let mut first = party(&mut env, 2);
        establish(&mut env, &mut local, &mut first);
        let base = budget.used(Class::Sessions);
        let mut second = party(&mut env, 3);
        establish(&mut env, &mut local, &mut second);
        let slot = local.primary(second.keys.hash).unwrap();
        let idle = local.peers[&slot].held;
        assert!(idle * 8 < SESSION_MAX, "{idle} of {SESSION_MAX}");
        assert_eq!(
            local.held,
            local.peers.values().map(|s| s.held).sum::<usize>()
        );
        assert!(budget.used(Class::Sessions) <= base + idle);
    }

    // What stopped one address taking another connected peer.
    #[derive(Debug, PartialEq, Eq)]
    enum Refused {
        Sessions,
        Directory,
        Streams,
        Control,
        Backing,
    }

    // Connected peers one address reaches at `mib`: each with a committed
    // session, its lease row and a live stream, opened until a class
    // refuses one. Sessions and lease rows are opened for real; each
    // stream is charged what an established idle stream holds (streaming
    // `an_idle_stream_holds_its_own_state_and_nothing_up_front`). Past the
    // first `quiet` peers, each session is grown to `size`, and a peer
    // whose growth the class cannot back is not counted.
    fn reach(mib: u32, quiet: usize, size: usize, seed: u64) -> (usize, Refused) {
        use crate::streaming::{FIN_BYTES, IDLE_STREAM_BYTES};
        let mut env = Simulation::new(UNIX_EPOCH).env(seed);
        let budget = Budget::configured(mib).unwrap();
        let mut local = party_on(&mut env, 1, budget.clone());
        let mut streams = Vec::new();
        loop {
            let peers = streams.len();
            let mut remote = party(&mut env, 2);
            if local.promise(remote.keys.hash).is_err() {
                return (peers, Refused::Sessions);
            }
            let record = lease::LeaseSet::parse(&remote.local)
                .unwrap()
                .verify(NOW)
                .unwrap();
            if local.cache.insert(&local.budget, &record, NOW).is_err() {
                return (peers, Refused::Directory);
            }
            let Ok(open) = local.send(&mut env, remote.keys.hash, None, NOW) else {
                return (peers, Refused::Sessions);
            };
            remote.receive(parse(&open), NOW).unwrap();
            let reply = remote.send(&mut env, local.keys.hash, None, NOW).unwrap();
            local.receive(parse(&reply), NOW).unwrap();
            local.pin(remote.keys.hash);
            local.release(remote.keys.hash);
            if peers >= budget.streams_per_address() {
                return (peers, Refused::Streams);
            }
            let Ok(stream) = budget.charge(Class::Streams, IDLE_STREAM_BYTES) else {
                return (peers, Refused::Streams);
            };
            let Ok(signed) = budget.charge(Class::Control, FIN_BYTES) else {
                return (peers, Refused::Control);
            };
            if peers >= quiet {
                let slot = local.primary(remote.keys.hash).unwrap();
                let state = local.peers.get_mut(&slot).unwrap();
                state.grown = size - weight(&state.phase);
                local.resize(slot).unwrap();
                if local.promised_bytes() < local.allowance() {
                    return (peers, Refused::Backing);
                }
            }
            streams.push((stream, signed));
        }
    }

    // The connected quiet peers one address reaches at 64 MiB, and how
    // many when every session is at the working figure, or at the most
    // receive rate's.
    #[test]
    fn connected_peers_one_address_reaches_at_64_mib() {
        let quiet = SESSION_QUIET;
        assert_eq!(reach(64, usize::MAX, quiet, 60), (1039, Refused::Sessions));
        assert_eq!(reach(64, 0, SESSION_WORKING, 61), (272, Refused::Sessions));
        assert_eq!(reach(64, 0, SESSION_CEILING, 62), (78, Refused::Backing));
    }

    // At 256 and 512 MiB, and at 512 MiB how many may move data at the
    // working or ceiling figure beside 10,000 quiet ones.
    #[test]
    #[ignore = "measurement: opens over 40,000 sessions"]
    fn connected_peers_one_address_reaches_at_256_and_512_mib() {
        let (quiet, working, ceiling) = (SESSION_QUIET, SESSION_WORKING, SESSION_CEILING);
        assert_eq!(reach(256, usize::MAX, quiet, 63), (7441, Refused::Sessions));
        assert_eq!(reach(256, 0, working, 64), (1950, Refused::Backing));
        assert_eq!(reach(256, 0, ceiling, 65), (561, Refused::Backing));
        assert_eq!(
            reach(512, usize::MAX, quiet, 66),
            (15979, Refused::Sessions)
        );
        assert_eq!(reach(512, 0, working, 67), (4188, Refused::Backing));
        assert_eq!(reach(512, 0, ceiling, 68), (1205, Refused::Backing));
        assert_eq!(reach(512, 10_000, working, 70), (11567, Refused::Backing));
        assert_eq!(reach(512, 10_000, ceiling, 71), (10450, Refused::Backing));
    }

    fn fill_replay_period(a: &mut Crypto, now: u32) {
        let mut n = 0u32;
        while a.recent.admits(now) {
            let mut key = [7; 32];
            key[..4].copy_from_slice(&n.to_be_bytes());
            a.held += a.recent.growth(now);
            a.recent.insert(&key, now);
            n += 1;
        }
    }

    #[test]
    fn a_full_replay_period_answers_an_honest_opening_without_recording_it() {
        let mut env = Simulation::new(UNIX_EPOCH).env(45);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        know(&mut b, &a);
        fill_replay_period(&mut a, NOW);
        let open = b
            .send(&mut env, a.keys.hash, Some(b"\0\0\0\x05hello"), NOW)
            .unwrap();
        let key = ratchet::replay_key(&parse(&open).payload[4..]).unwrap();
        let got = a.receive(parse(&open), NOW).unwrap();
        assert!(got.reply);
        assert_eq!(got.peer, Origin::Known(b.keys.hash));
        assert_eq!(got.data[0].as_ref(), b"\0\0\0\x05hello");
        assert!(a.primary(b.keys.hash).is_some());
        assert!(a.cache.get(b.keys.hash, NOW).is_some());
        // Not recorded: the period's false-match rate holds.
        assert!(!a.recent.contains(&key, NOW));
        // The answer completes the session on the opener's side.
        let reply = a.send(&mut env, b.keys.hash, None, NOW).unwrap();
        assert_eq!(
            b.receive(parse(&reply), NOW).unwrap().peer,
            Origin::Known(a.keys.hash)
        );
        assert!(b.can_seal_inline(a.keys.hash, NOW));
    }

    #[test]
    fn a_new_session_delivered_twice_opens_one_session_and_delivers_its_payload_once() {
        let mut env = Simulation::new(UNIX_EPOCH).env(48);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        know(&mut b, &a);
        let open = b
            .send(&mut env, a.keys.hash, Some(b"\0\0\0\x05hello"), NOW)
            .unwrap();
        let got = a.receive(parse(&open), NOW).unwrap();
        assert_eq!(got.data.len(), 1);
        let (peers, slots) = (a.peers.len(), a.by_peer[&b.keys.hash].len());
        let primary = a.primary(b.keys.hash);
        assert_eq!(
            a.receive(parse(&open), NOW).err().map(|d| d.reason),
            Some(Discard::Replayed)
        );
        assert_eq!(a.peers.len(), peers);
        assert_eq!(a.by_peer[&b.keys.hash].len(), slots);
        assert_eq!(a.primary(b.keys.hash), primary);
        // The session the first copy opened still answers.
        let reply = a.send(&mut env, b.keys.hash, None, NOW).unwrap();
        assert_eq!(
            b.receive(parse(&reply), NOW).unwrap().peer,
            Origin::Known(a.keys.hash)
        );
    }

    #[test]
    fn an_existing_session_message_delivered_twice_is_refused_by_its_spent_tag() {
        let mut env = Simulation::new(UNIX_EPOCH).env(49);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        establish(&mut env, &mut a, &mut b);
        let mut data = vec![0x5a; 124];
        data[..4].copy_from_slice(&120u32.to_be_bytes());
        let sent = a.send(&mut env, b.keys.hash, Some(&data), NOW).unwrap();
        let message = parse(&sent);
        let tag: [u8; 8] = message.payload[4..12].try_into().unwrap();
        assert!(b.tags.contains_key(&tag));
        let got = b.receive(parse(&sent), NOW).unwrap();
        assert_eq!(got.data.len(), 1);
        assert_eq!(got.data[0].as_ref(), &data[..]);
        // The open spent the tag, so the copy is not a session message.
        assert!(!b.tags.contains_key(&tag));
        let (peers, sessions) = (b.peers.len(), b.by_peer[&a.keys.hash].len());
        let key = ratchet::replay_key(&message.payload[4..]).unwrap();
        assert_eq!(
            b.receive(parse(&sent), NOW).err().map(|d| d.reason),
            Some(Discard::NoSession)
        );
        // Read as an opening it fails authentication: nothing installed,
        // nothing recorded.
        assert_eq!(b.peers.len(), peers);
        assert_eq!(b.by_peer[&a.keys.hash].len(), sessions);
        assert!(!b.recent.contains(&key, NOW));
        // The session still carries the next message.
        let next = a.send(&mut env, b.keys.hash, Some(&data), NOW).unwrap();
        assert_eq!(b.receive(parse(&next), NOW).unwrap().data.len(), 1);
    }

    #[test]
    fn a_recorded_opening_replayed_into_a_full_period_is_refused_before_key_agreement() {
        let mut env = Simulation::new(UNIX_EPOCH).env(46);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        know(&mut b, &a);
        let open = b.send(&mut env, a.keys.hash, None, NOW).unwrap();
        assert!(a.receive(parse(&open), NOW).unwrap().reply);
        let key = ratchet::replay_key(&parse(&open).payload[4..]).unwrap();
        assert!(a.recent.contains(&key, NOW));
        fill_replay_period(&mut a, NOW);
        // With the session gone, key agreement on the replay would succeed
        // and install a new one; the filter refuses it first.
        let slot = a.primary(b.keys.hash).unwrap();
        a.remove(slot);
        assert!(a.peers.is_empty());
        assert_eq!(
            a.receive(parse(&open), NOW).err().map(|d| d.reason),
            Some(Discard::Replayed)
        );
        assert!(a.peers.is_empty());
    }

    #[test]
    fn a_replayed_unrecorded_opening_is_bounded_by_the_per_remote_opening_rate() {
        let mut env = Simulation::new(UNIX_EPOCH).env(47);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        know(&mut b, &a);
        fill_replay_period(&mut a, NOW);
        let open = b.send(&mut env, a.keys.hash, None, NOW).unwrap();
        for _ in 0..openings::BURST {
            assert!(a.receive(parse(&open), NOW).unwrap().reply);
        }
        assert_eq!(a.by_peer[&b.keys.hash].len(), PER_PEER);
        // The refusal is the opening rate's: agreement ran and the record
        // was learned, sessions had room, and the bucket for this remote
        // is empty.
        assert_eq!(
            a.receive(parse(&open), NOW)
                .err()
                .map(|d| (d.error, d.reason)),
            Some((Error::Busy, Discard::Busy))
        );
        assert!(a.cache.get(b.keys.hash, NOW).is_some());
        assert_eq!(a.by_peer[&b.keys.hash].len(), PER_PEER);
        assert!(!a.openings.admit(b.keys.hash, NOW, usize::MAX));
        let later = NOW + openings::INTERVAL;
        assert!(a.receive(parse(&open), later).unwrap().reply);
        assert_eq!(
            a.receive(parse(&open), later)
                .err()
                .map(|d| (d.error, d.reason)),
            Some((Error::Busy, Discard::Busy))
        );
        assert_eq!(a.by_peer[&b.keys.hash].len(), PER_PEER);
    }

    /// Four instances of one destination, each with its own session to
    /// `a`. Those in `carry` open with stream data.
    fn four_sessions_of_one_peer(
        env: &mut impl Env,
        a: &mut Crypto,
        carry: [bool; 4],
    ) -> Vec<Crypto> {
        let peers: Vec<_> = carry
            .iter()
            .map(|_| party(&mut Simulation::new(UNIX_EPOCH).env(61), 2))
            .collect();
        let mut peers = peers;
        for (b, &data) in peers.iter_mut().zip(&carry) {
            know(b, a);
            let open = b
                .send(env, a.keys.hash, data.then_some(&b"\0\0\0\x03one"[..]), NOW)
                .unwrap();
            assert!(a.receive(parse(&open), NOW).unwrap().reply);
            let reply = a.send(env, b.keys.hash, None, NOW).unwrap();
            assert_eq!(
                b.receive(parse(&reply), NOW).unwrap().peer,
                Origin::Known(a.keys.hash)
            );
        }
        assert_eq!(a.by_peer[&peers[0].keys.hash].len(), PER_PEER);
        peers
    }

    fn still_decrypts(env: &mut impl Env, a: &mut Crypto, b: &mut Crypto) {
        let data = b"\0\0\0\x04more";
        let sent = b.send(env, a.keys.hash, Some(data), NOW).unwrap();
        let got = a.receive(parse(&sent), NOW).unwrap();
        assert_eq!(got.data[0].as_ref(), data);
    }

    #[test]
    fn an_unrecorded_opening_never_ends_a_session_that_carried_data() {
        let mut env = Simulation::new(UNIX_EPOCH).env(62);
        let mut a = party(&mut env, 1);
        let mut peers = four_sessions_of_one_peer(&mut env, &mut a, [true; 4]);
        let peer = peers[0].keys.hash;
        let before = a.by_peer[&peer].clone();
        fill_replay_period(&mut a, NOW);
        // The opening rate has room; the refusal is the slot rule's.
        a.reset_openings();
        let mut fresh = party(&mut Simulation::new(UNIX_EPOCH).env(61), 2);
        know(&mut fresh, &a);
        let open = fresh
            .send(&mut env, a.keys.hash, Some(b"\0\0\0\x03new"), NOW)
            .unwrap();
        assert_eq!(
            a.receive(parse(&open), NOW)
                .err()
                .map(|d| (d.error, d.reason)),
            Some((Error::Sessions, Discard::Busy))
        );
        // Its replay, also unrecorded, is refused the same way.
        assert_eq!(
            a.receive(parse(&open), NOW)
                .err()
                .map(|d| (d.error, d.reason)),
            Some((Error::Sessions, Discard::Busy))
        );
        assert_eq!(a.by_peer[&peer], before);
        for b in &mut peers {
            still_decrypts(&mut env, &mut a, b);
        }
    }

    /// A table filled by recorded openings from distinct peers, each of
    /// which sent `data`, with the replay period then filled. The second
    /// party holds the rest of the shared budget.
    fn table_of_one_session_per_peer(
        env: &mut impl Env,
        data: Option<&[u8]>,
    ) -> (Crypto, Crypto, Vec<DestHash>) {
        let budget = Budget::configured(64).unwrap();
        let mut busy = party_on(env, 1, budget.clone());
        let neighbour = party_on(env, 2, budget.clone());
        // Recorded openings until one replaces another peer's session.
        let mut quiet = Vec::new();
        loop {
            assert!(quiet.len() <= 100_000);
            let mut other = party(env, 4);
            know(&mut other, &busy);
            let open = other.send(env, busy.keys.hash, data, NOW).unwrap();
            let before = busy.peers.len();
            assert!(busy.receive(parse(&open), NOW).unwrap().reply);
            quiet.push(other.keys.hash);
            if busy.peers.len() == before {
                break;
            }
        }
        assert!(busy.primary(quiet[0]).is_none());
        fill_replay_period(&mut busy, NOW);
        (busy, neighbour, quiet)
    }

    #[test]
    fn an_unrecorded_opening_replaces_another_peers_session_that_never_carried_data() {
        let mut env = Simulation::new(UNIX_EPOCH).env(64);
        let (mut busy, _neighbour, quiet) = table_of_one_session_per_peer(&mut env, None);
        let held = busy.peers.len();
        let mut late = party(&mut env, 5);
        know(&mut late, &busy);
        let open = late.send(&mut env, busy.keys.hash, None, NOW).unwrap();
        assert!(busy.receive(parse(&open), NOW).unwrap().reply);
        assert_eq!(busy.peers.len(), held);
        assert!(busy.primary(late.keys.hash).is_some());
        // The least recently preferred idle session made room.
        assert!(busy.primary(quiet[1]).is_none());
        assert!(quiet[2..].iter().all(|&q| busy.primary(q).is_some()));
    }

    #[test]
    fn an_unrecorded_opening_is_busy_when_every_session_carried_data() {
        let mut env = Simulation::new(UNIX_EPOCH).env(64);
        let (mut busy, _neighbour, quiet) =
            table_of_one_session_per_peer(&mut env, Some(b"\0\0\0\x03new"));
        let held = busy.peers.len();
        let mut late = party(&mut env, 5);
        know(&mut late, &busy);
        let open = late.send(&mut env, busy.keys.hash, None, NOW).unwrap();
        assert_eq!(
            busy.receive(parse(&open), NOW)
                .err()
                .map(|d| (d.error, d.reason)),
            Some((Error::Sessions, Discard::Busy))
        );
        assert_eq!(busy.peers.len(), held);
        assert!(quiet[1..].iter().all(|&q| busy.primary(q).is_some()));
        assert!(busy.primary(late.keys.hash).is_none());
    }

    #[test]
    fn an_unrecorded_opening_replaces_only_the_peers_slot_that_never_carried_data() {
        let mut env = Simulation::new(UNIX_EPOCH).env(63);
        let mut a = party(&mut env, 1);
        let mut peers = four_sessions_of_one_peer(&mut env, &mut a, [true, true, false, true]);
        let peer = peers[0].keys.hash;
        let idle = *a.by_peer[&peer]
            .iter()
            .find(|id| !a.peers[id].carried)
            .unwrap();
        fill_replay_period(&mut a, NOW);
        a.reset_openings();
        let mut fresh = party(&mut Simulation::new(UNIX_EPOCH).env(61), 2);
        know(&mut fresh, &a);
        let open = fresh
            .send(&mut env, a.keys.hash, Some(b"\0\0\0\x03new"), NOW)
            .unwrap();
        assert!(a.receive(parse(&open), NOW).unwrap().reply);
        assert_eq!(a.by_peer[&peer].len(), PER_PEER);
        assert!(!a.by_peer[&peer].contains(&idle));
        // The next unrecorded opening finds every slot in use.
        assert_eq!(
            a.receive(parse(&open), NOW)
                .err()
                .map(|d| (d.error, d.reason)),
            Some((Error::Sessions, Discard::Busy))
        );
        for (n, b) in peers.iter_mut().enumerate() {
            if n != 2 {
                still_decrypts(&mut env, &mut a, b);
            }
        }
    }

    #[test]
    fn a_remote_destination_opens_sessions_at_a_bounded_rate() {
        let mut env = Simulation::new(UNIX_EPOCH).env(44);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        know(&mut b, &a);
        let target = a.keys.hash;
        let opens: Vec<_> = (0..=openings::BURST)
            .map(|_| b.send(&mut env, target, None, NOW).unwrap())
            .collect();
        let (refused, admitted) = opens.split_last().unwrap();
        for open in admitted {
            assert!(a.receive(parse(open), NOW).unwrap().reply);
        }
        assert_eq!(
            a.receive(parse(refused), NOW)
                .err()
                .map(|d| (d.error, d.reason)),
            Some((Error::Busy, Discard::Busy))
        );
        assert_eq!(a.by_peer[&b.keys.hash].len(), PER_PEER);
        let later = NOW + openings::INTERVAL;
        let open = b.send(&mut env, target, None, later).unwrap();
        assert!(a.receive(parse(&open), later).unwrap().reply);
    }

    #[test]
    fn crossed_opens_and_early_second_send_keep_independent_reply_tags() {
        let mut env = Simulation::new(UNIX_EPOCH).env(221);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        know(&mut a, &b);
        know(&mut b, &a);
        let left = a.keys.hash;
        let right = b.keys.hash;
        let first = a.send(&mut env, right, None, NOW).unwrap();
        let second = a.send(&mut env, right, None, NOW).unwrap();
        let other = b.send(&mut env, left, None, NOW).unwrap();
        assert!(a.receive(parse(&other), NOW).unwrap().reply);
        assert!(b.receive(parse(&first), NOW).unwrap().reply);
        let reply_a = a.send(&mut env, right, None, NOW).unwrap();
        let reply_b = b.send(&mut env, left, None, NOW).unwrap();
        assert!(b.receive(parse(&second), NOW).unwrap().reply);
        let later = b.send(&mut env, left, None, NOW).unwrap();
        a.receive(parse(&later), NOW).unwrap();
        a.receive(parse(&reply_b), NOW).unwrap();
        b.receive(parse(&reply_a), NOW).unwrap();
        let next = a.send(&mut env, right, None, NOW).unwrap();
        b.receive(parse(&next), NOW).unwrap();
        let back = b.send(&mut env, left, None, NOW).unwrap();
        a.receive(parse(&back), NOW).unwrap();
        a.expire(NOW + 601);
        assert!(a.tags.is_empty() && a.lru.first().is_none() && a.by_peer.is_empty());
    }

    #[test]
    fn a_session_reports_its_opening_establishment_restart_and_expiry() {
        let mut env = Simulation::new(UNIX_EPOCH).env(43);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        let right = b.keys.hash;
        know(&mut a, &b);
        let open = a.send(&mut env, right, None, NOW).unwrap();
        b.receive(parse(&open), NOW + 1).unwrap();
        let reply = b.send(&mut env, a.keys.hash, None, NOW + 2).unwrap();
        a.receive(parse(&reply), NOW + 3).unwrap();
        let garlic = |c: &mut Crypto| -> Vec<Garlic> {
            c.events
                .take()
                .into_iter()
                .filter_map(|event| match event {
                    Event::Garlic(g) => Some(g),
                    _ => None,
                })
                .collect()
        };
        assert_eq!(
            garlic(&mut a),
            [
                Garlic::Opened { by: Side::Local },
                Garlic::Established {
                    by: Side::Local,
                    ms: 3000
                },
            ]
        );
        assert_eq!(
            garlic(&mut b),
            [
                Garlic::Opened { by: Side::Remote },
                Garlic::Established {
                    by: Side::Remote,
                    ms: 1000
                },
            ]
        );
        // Silent past both bounds: the next send restarts.
        let now = NOW + 3 + RESTART + 1;
        a.send(&mut env, right, Some(b"\0\0\0\x04open"), now)
            .unwrap();
        assert_eq!(
            garlic(&mut a),
            [Garlic::Opened { by: Side::Local }, Garlic::Restarted]
        );
        // The new session goes unanswered and the old one runs out.
        a.expire(now + 600 + 3);
        let ended = garlic(&mut a);
        assert!(ended.contains(&Garlic::Expired {
            phase: SessionPhase::Opening
        }));
        assert!(ended.contains(&Garlic::Expired {
            phase: SessionPhase::Active
        }));
    }

    #[test]
    fn a_session_silent_for_90_s_and_older_than_120_s_restarts_on_the_next_send() {
        let mut env = Simulation::new(UNIX_EPOCH).env(41);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        let (left, right) = (a.keys.hash, b.keys.hash);
        establish(&mut env, &mut a, &mut b);
        let early = NOW + INACTIVE;
        // Sent on the old session, delivered only after the restart.
        let late = b
            .send(&mut env, left, Some(b"\0\0\0\x04late"), early)
            .unwrap();
        // The far end restarts and keeps no session state.
        let slots: Vec<Slot> = b.by_peer.values().flatten().copied().collect();
        for slot in slots {
            b.remove(slot);
        }
        // Inside the bound the old session is used, and goes unread.
        assert!(a.can_seal_inline(right, early));
        let lost = a
            .send(&mut env, right, Some(b"\0\0\0\x04lost"), early)
            .unwrap();
        assert!(b.receive(parse(&lost), early).is_err());
        assert!(a.can_seal_inline(right, NOW + RESTART));
        // Past both bounds the next send opens a new session the far end reads.
        let now = NOW + RESTART + 1;
        let old = a.primary(right).unwrap();
        assert!(!a.can_seal_inline(right, now));
        let open = a
            .send(&mut env, right, Some(b"\0\0\0\x04open"), now)
            .unwrap();
        assert_ne!(a.primary(right), Some(old));
        let got = b.receive(parse(&open), now).unwrap();
        assert!(got.reply);
        assert_eq!(got.peer, Origin::Known(left));
        assert_eq!(got.data[0].as_ref(), b"\0\0\0\x04open");
        let reply = b.send(&mut env, left, None, now).unwrap();
        a.receive(parse(&reply), now).unwrap();
        assert!(a.can_seal_inline(right, now));
        // The old session still receives until its own expiry.
        let got = a.receive(parse(&late), now).unwrap();
        assert_eq!(got.data[0].as_ref(), b"\0\0\0\x04late");
        assert!(a.peers.contains_key(&old));
        let next = a
            .send(&mut env, right, Some(b"\0\0\0\x04next"), now)
            .unwrap();
        assert_eq!(
            b.receive(parse(&next), now).unwrap().data[0].as_ref(),
            b"\0\0\0\x04next"
        );
    }

    // The garlic session events `c` emitted since last asked.
    fn garlics(c: &mut Crypto) -> Vec<Garlic> {
        c.events
            .take()
            .into_iter()
            .filter_map(|event| match event {
                Event::Garlic(g) => Some(g),
                _ => None,
            })
            .collect()
    }

    // A pinned peer's session that opens nothing while our sends go out
    // for `STALLED` is replaced at the next send, which the far end reads
    // while it holds the old session. The old session goes on reading
    // what the far end still sends on it, however many handshakes follow.
    #[test]
    fn unanswered_sends_to_a_live_stream_restart_its_session_early() {
        let mut env = Simulation::new(UNIX_EPOCH).env(81);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        let (left, right) = (a.keys.hash, b.keys.hash);
        establish(&mut env, &mut a, &mut b);
        a.pin(right);
        garlics(&mut a);
        // From here on nothing of ours opens at the far end.
        let first = NOW + STALLED;
        a.send(&mut env, right, Some(b"\0\0\0\x01a"), first)
            .unwrap();
        let old = a.primary(right).unwrap();
        let before = first + STALLED - 1;
        assert!(a.can_seal_inline(right, before));
        a.send(&mut env, right, Some(b"\0\0\0\x01b"), before)
            .unwrap();
        assert_eq!(a.primary(right), Some(old));
        assert_eq!(garlics(&mut a), []);
        let now = first + STALLED;
        assert!(!a.can_seal_inline(right, now));
        let open = a.send(&mut env, right, Some(b"\0\0\0\x01c"), now).unwrap();
        assert_ne!(a.primary(right), Some(old));
        assert_eq!(
            garlics(&mut a),
            [
                Garlic::Opened { by: Side::Local },
                Garlic::Stalled {
                    cause: Stall::Unanswered
                }
            ]
        );
        // Unanswered handshakes go before the old session, which still
        // reads what the far end sends on it.
        for _ in 0..2 * PER_PEER {
            a.send(&mut env, right, Some(b"\0\0\0\x01d"), now).unwrap();
        }
        let late = b.send(&mut env, left, Some(b"\0\0\0\x01e"), now);
        let got = a.receive(parse(&late.unwrap()), now).unwrap();
        assert_eq!(got.data[0].as_ref(), b"\0\0\0\x01e");
        assert_eq!(
            b.receive(parse(&open), now).unwrap().data[0].as_ref(),
            b"\0\0\0\x01c"
        );
    }

    // A pinned peer's session that opens nothing for `STALLED`, while
    // garlic no session could open reaches the address after our send,
    // is replaced at the next send.
    #[test]
    fn unreadable_garlic_for_a_silent_live_stream_restarts_its_session_early() {
        let mut env = Simulation::new(UNIX_EPOCH).env(82);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        let (left, right) = (a.keys.hash, b.keys.hash);
        establish(&mut env, &mut a, &mut b);
        a.pin(right);
        garlics(&mut a);
        let first = NOW + STALLED;
        a.send(&mut env, right, None, first).unwrap();
        let old = a.primary(right).unwrap();
        // The far end's messages run past our quiet window.
        for _ in 0..=ratchet::QUIET_TAGS {
            b.send(&mut env, left, None, first).unwrap();
        }
        let past = b.send(&mut env, left, None, first).unwrap();
        let dropped = a.receive(parse(&past), first + 1).err();
        assert_eq!(dropped.map(|d| d.reason), Some(Discard::NoSession));
        let now = first + 2;
        let open = a.send(&mut env, right, None, now).unwrap();
        assert_ne!(a.primary(right), Some(old));
        assert_eq!(
            garlics(&mut a),
            [
                Garlic::Opened { by: Side::Local },
                Garlic::Stalled {
                    cause: Stall::Unreadable
                }
            ]
        );
        assert!(b.receive(parse(&open), now).is_ok());
    }

    // The far end of `open`, as one that reads nothing after it, and how
    // many replies it has sent.
    fn answerer(b: &Crypto, open: &Delivery) -> (Responder, usize) {
        let wire = &parse(open).payload[4..];
        let suite = suite(Some(MlKem::MlKem768));
        let accepted = Responder::accept(suite, &b.keys.hybrid, wire, NOW.into());
        (accepted.unwrap().0, 0)
    }

    // What the garlic `wire` is sent as.
    fn body(wire: &[u8]) -> Vec<u8> {
        let mut body = (wire.len() as u32).to_be_bytes().to_vec();
        body.extend(wire);
        body
    }

    // A message of `data` for `to`, as a far end seals one.
    fn message(to: DestHash, data: &[u8], now: u32) -> Vec<u8> {
        let message = Message {
            kind: MessageType::Data,
            id: 7,
            expiration_ms: (u64::from(now) + 60) * 1000,
            payload: data,
        };
        payload::encode(&[Block::Destination(to, message)]).unwrap()
    }

    // The next reply `far` sends `to` with `data`, and its session.
    fn answer(
        env: &mut impl Env,
        (far, sent): &mut (Responder, usize),
        to: DestHash,
        data: &[u8],
        now: u32,
    ) -> (Session, Vec<u8>) {
        let ephemeral = Ephemeral::generate(|b| env.fill(b)).unwrap();
        let reply = far.reply_at(*sent, ephemeral, &message(to, data, now));
        *sent += 1;
        let (session, wire) = reply.unwrap();
        (session, body(&wire))
    }

    fn take(a: &mut Crypto, body: &[u8], now: u32) -> std::result::Result<Vec<Bytes>, Discard> {
        let garlic = Message {
            kind: MessageType::Garlic,
            id: 1,
            expiration_ms: u64::from(now) * 1000,
            payload: body,
        };
        let got = a.receive(garlic, now);
        got.map(|got| got.data).map_err(|dropped| dropped.reason)
    }

    // A far end sends every message as a further reply until it reads one
    // of ours on the session. Each is read, and the session of the first
    // reply stays the one both ends use.
    #[test]
    fn every_reply_to_an_opening_is_read_and_the_first_session_stays() {
        let mut env = Simulation::new(UNIX_EPOCH).env(86);
        let mut a = party(&mut env, 1);
        let b = party(&mut env, 2);
        let (left, right) = (a.keys.hash, b.keys.hash);
        know(&mut a, &b);
        let open = a.send(&mut env, right, None, NOW).unwrap();
        let mut far = answerer(&b, &open);
        let (mut session, first) = answer(&mut env, &mut far, left, b"\0\0\0\x01a", NOW);
        let (_, second) = answer(&mut env, &mut far, left, b"\0\0\0\x01b", NOW + 9);
        let (_, third) = answer(&mut env, &mut far, left, b"\0\0\0\x01c", NOW + 18);
        let got = take(&mut a, &first, NOW).unwrap();
        assert_eq!(got[0].as_ref(), b"\0\0\0\x01a");
        let slot = a.primary(right).unwrap();
        let sent = a.send(&mut env, right, Some(b"\0\0\0\x01d"), NOW).unwrap();
        assert!(session.open(&parse(&sent).payload[4..], NOW).is_ok());
        let next = a.next_message(right);
        // The last sent arrives first.
        let got = take(&mut a, &third, NOW + 18);
        assert_eq!(got.unwrap()[0].as_ref(), b"\0\0\0\x01c");
        let got = take(&mut a, &second, NOW + 18);
        assert_eq!(got.unwrap()[0].as_ref(), b"\0\0\0\x01b");
        assert_eq!((a.primary(right), a.peers.len()), (Some(slot), 1));
        assert_eq!(a.next_message(right), next);
        // A replayed copy of any of them is refused by its tag.
        for replayed in [&first, &second, &third] {
            let refused = take(&mut a, replayed, NOW + 19);
            assert_eq!(refused, Err(Discard::LaterReply));
        }
        assert_eq!(a.unreadable, None);
        let sent = a.send(&mut env, right, Some(b"\0\0\0\x01e"), NOW + 19);
        let wire = sent.unwrap();
        assert!(session.open(&parse(&wire).payload[4..], NOW + 19).is_ok());
        let back = session.seal(&message(left, b"\0\0\0\x01f", NOW + 19));
        let got = take(&mut a, &body(&back.unwrap()), NOW + 19);
        assert_eq!(got.unwrap()[0].as_ref(), b"\0\0\0\x01f");
        assert_eq!((a.primary(right), a.peers.len()), (Some(slot), 1));
    }

    // Garlic under a tag of an answered opening is known for a reply to it
    // until the opening's own time ends, and does not make the session
    // look unreadable: only garlic for no session we hold does.
    #[test]
    fn a_later_reply_to_an_answered_opening_is_known_and_restarts_nothing() {
        let mut env = Simulation::new(UNIX_EPOCH).env(84);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        let (left, right) = (a.keys.hash, b.keys.hash);
        know(&mut a, &b);
        let open = a.send(&mut env, right, None, NOW).unwrap();
        let Phase::Opening(init) = &a.peers[&a.primary(right).unwrap()].phase else {
            panic!()
        };
        let tags: Vec<_> = init.tags().collect();
        assert_eq!(tags.len(), ratchet::REPLY_TAGS);
        b.receive(parse(&open), NOW).unwrap();
        let reply = b.send(&mut env, left, None, NOW).unwrap();
        a.receive(parse(&reply), NOW).unwrap();
        a.pin(right);
        let old = a.primary(right).unwrap();
        let first = NOW + STALLED;
        a.send(&mut env, right, None, first).unwrap();
        let reason = |a: &mut Crypto, tag: [u8; 8], now: u32| {
            let mut body = 48u32.to_be_bytes().to_vec();
            body.extend(tag);
            body.extend([7; 40]);
            let later = Message {
                kind: MessageType::Garlic,
                id: 1,
                expiration_ms: u64::from(now) * 1000,
                payload: &body,
            };
            a.receive(later, now).err().map(|d| d.reason)
        };
        // The tag the first reply used is spent. The others are held with
        // the handshake, which opens none of these.
        let used = *parse(&reply).payload[4..].first_chunk::<8>().unwrap();
        for &tag in &tags {
            let expected = if tag == used {
                Discard::LaterReply
            } else {
                Discard::SessionFailed
            };
            assert_eq!(reason(&mut a, tag, first + 1), Some(expected));
        }
        assert_eq!(a.unreadable, None);
        a.send(&mut env, right, None, first + 2).unwrap();
        assert_eq!(a.primary(right), Some(old));
        // A tag of no session or opening we know still marks the address.
        let ends = NOW + OPENING_LIFE;
        let failed = Some(Discard::SessionFailed);
        assert_eq!(reason(&mut a, tags[5], ends - 1), failed);
        assert_eq!(a.unreadable, None);
        assert_eq!(reason(&mut a, tags[5], ends), Some(Discard::NoSession));
        assert_eq!(a.unreadable, NonZeroU32::new(ends));
        assert_eq!((a.replied.bytes(), a.spent.bytes()), (0, 0));
    }

    // The reply is its peer's whether or not the session of the first one
    // is still held, and starts none.
    #[test]
    fn a_later_reply_is_read_after_its_session_ended() {
        let mut env = Simulation::new(UNIX_EPOCH).env(87);
        let mut a = party(&mut env, 1);
        let b = party(&mut env, 2);
        let (left, right) = (a.keys.hash, b.keys.hash);
        know(&mut a, &b);
        let open = a.send(&mut env, right, None, NOW).unwrap();
        let mut far = answerer(&b, &open);
        let (_, first) = answer(&mut env, &mut far, left, b"\0\0\0\x01a", NOW);
        let (_, second) = answer(&mut env, &mut far, left, b"\0\0\0\x01b", NOW);
        take(&mut a, &first, NOW).unwrap();
        a.remove(a.primary(right).unwrap());
        let got = take(&mut a, &second, NOW + 1).unwrap();
        assert_eq!(got[0].as_ref(), b"\0\0\0\x01b");
        assert!(a.peers.is_empty() && a.tags.is_empty());
    }

    // The handshake of an answered opening is charged, and goes with its
    // tags when the opening's time ends: a reply then is no session's.
    #[test]
    fn an_answered_openings_handshake_goes_at_the_openings_own_time() {
        let mut env = Simulation::new(UNIX_EPOCH).env(88);
        let budget = Budget::configured(64).unwrap();
        let mut a = party_on(&mut env, 1, budget.clone());
        let b = party(&mut env, 2);
        let (left, right) = (a.keys.hash, b.keys.hash);
        know(&mut a, &b);
        let open = a.send(&mut env, right, None, NOW).unwrap();
        let Phase::Opening(init) = &a.peers[&a.primary(right).unwrap()].phase else {
            panic!()
        };
        let holds = init.held_bytes() + replied::ENTRY_BYTES;
        let mut far = answerer(&b, &open);
        let (_, first) = answer(&mut env, &mut far, left, b"\0\0\0\x01a", NOW);
        let ends = NOW + OPENING_LIFE;
        let (_, last) = answer(&mut env, &mut far, left, b"\0\0\0\x01b", ends - 1);
        let (_, late) = answer(&mut env, &mut far, left, b"\0\0\0\x01c", ends);
        let before = budget.used(Class::Directory);
        take(&mut a, &first, NOW + 1).unwrap();
        assert_eq!((a.replied.len(), a.replied.bytes()), (1, holds));
        let used = before + holds + a.spent.bytes();
        assert_eq!(budget.used(Class::Directory), used);
        assert_eq!(a.replied.deadline(), Some(ends));
        assert!(take(&mut a, &last, ends - 1).is_ok());
        assert_eq!(take(&mut a, &late, ends), Err(Discard::NoSession));
        assert_eq!((a.replied.len(), a.replied.bytes()), (0, 0));
        assert_eq!(a.spent.bytes(), 0);
        assert_eq!(budget.used(Class::Directory), before);
    }

    // Without room in the budget a handshake is not kept: its tags are
    // known without their keys, or unknown when they have no room either.
    #[test]
    fn an_answered_opening_without_room_for_its_handshake_keeps_its_tags() {
        let mut env = Simulation::new(UNIX_EPOCH).env(89);
        let budget = Budget::configured(64).unwrap();
        let mut a = party_on(&mut env, 1, budget.clone());
        let b = party(&mut env, 2);
        let (left, right) = (a.keys.hash, b.keys.hash);
        know(&mut a, &b);
        let open = a.send(&mut env, right, None, NOW).unwrap();
        let mut far = answerer(&b, &open);
        let (_, first) = answer(&mut env, &mut far, left, b"\0\0\0\x01a", NOW);
        let (_, second) = answer(&mut env, &mut far, left, b"\0\0\0\x01b", NOW);
        let tags = ratchet::REPLY_TAGS * Spent::<u32>::ENTRY_BYTES;
        let room = budget.free(Class::Directory) - tags;
        let _full = budget.charge(Class::Directory, room).unwrap();
        take(&mut a, &first, NOW).unwrap();
        assert_eq!((a.replied.len(), a.replied.bytes()), (0, 0));
        assert_eq!((a.spent.len(), a.spent.bytes()), (12, tags));
        assert_eq!(take(&mut a, &second, NOW), Err(Discard::LaterReply));
        assert_eq!(a.unreadable, None);
    }

    // An address keeps the handshakes of the last answered openings only,
    // each charged. Past the limit the oldest leaves its tags, without
    // their keys.
    #[test]
    fn the_handshakes_of_answered_openings_are_bounded_and_charged() {
        let mut env = Simulation::new(UNIX_EPOCH).env(85);
        let budget = Budget::configured(64).unwrap();
        let mut a = party_on(&mut env, 1, budget.clone());
        let left = a.keys.hash;
        let (mut later, mut each) = (Vec::new(), 0);
        for answered in 1..=replied::LIMIT + 2 {
            let other = party(&mut env, (answered % 90) as u8 + 2);
            know(&mut a, &other);
            let open = a.send(&mut env, other.keys.hash, None, NOW).unwrap();
            let mut far = answerer(&other, &open);
            let (_, first) = answer(&mut env, &mut far, left, b"\0\0\0\x01a", NOW);
            later.push(answer(&mut env, &mut far, left, b"\0\0\0\x01b", NOW).1);
            take(&mut a, &first, NOW).unwrap();
            if answered == 1 {
                each = a.replied.bytes();
            }
            let kept = answered.min(replied::LIMIT);
            assert_eq!((a.replied.len(), a.replied.bytes()), (kept, kept * each));
            // One used tag of each, and the others of each not kept.
            let unkept = (answered - kept) * (ratchet::REPLY_TAGS - 1);
            assert_eq!(a.spent.len(), answered + unkept);
        }
        for reply in &later[..2] {
            assert_eq!(take(&mut a, reply, NOW), Err(Discard::LaterReply));
        }
        for reply in &later[2..] {
            assert!(take(&mut a, reply, NOW).is_ok());
        }
        assert_eq!(a.unreadable, None);
        assert!(a.spent.len() <= SPENT_TAGS);
        let bytes = a.replied.bytes() + a.spent.bytes();
        let used = budget.used(Class::Directory);
        a.expire(NOW + OPENING_LIFE);
        assert_eq!((a.replied.bytes(), a.spent.bytes()), (0, 0));
        assert_eq!(budget.used(Class::Directory), used - bytes);
    }

    // Unanswered sends and unreadable garlic restart nothing early for a
    // peer without a live stream, for a session that read since, or for a
    // session younger than `STALLED`; so a peer's sessions are replaced
    // at most once each `STALLED`, whatever arrives.
    #[test]
    fn an_early_restart_needs_a_live_stream_a_silent_session_and_waits_its_turn() {
        let mut env = Simulation::new(UNIX_EPOCH).env(83);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        let (left, right) = (a.keys.hash, b.keys.hash);
        establish(&mut env, &mut a, &mut b);
        garlics(&mut a);
        // No live stream: the inactivity limit alone applies.
        let first = NOW + STALLED;
        a.send(&mut env, right, None, first).unwrap();
        let mut junk = 200u32.to_be_bytes().to_vec();
        junk.extend_from_slice(&[7; 200]);
        let junk = Message {
            kind: MessageType::Garlic,
            id: 1,
            expiration_ms: u64::from(first + 60) * 1000,
            payload: &junk,
        };
        let dropped = a.receive(junk, first).err();
        assert_eq!(dropped.map(|d| d.reason), Some(Discard::NoSession));
        assert!(a.can_seal_inline(right, first + STALLED));
        a.send(&mut env, right, None, first + STALLED).unwrap();
        // Pinned, but the session read after the unreadable garlic.
        a.pin(right);
        let reply = b.send(&mut env, left, None, first + STALLED).unwrap();
        a.receive(parse(&reply), first + STALLED).unwrap();
        let now = first + STALLED + 1;
        a.send(&mut env, right, None, now).unwrap();
        assert!(a.can_seal_inline(right, now + STALLED - 1));
        assert_eq!(garlics(&mut a), []);
        // Unanswered for `STALLED`: replaced once.
        let stalled = now + STALLED;
        let open = a.send(&mut env, right, None, stalled).unwrap();
        b.receive(parse(&open), stalled).unwrap();
        let reply = b.send(&mut env, left, None, stalled).unwrap();
        a.receive(parse(&reply), stalled).unwrap();
        assert_eq!(
            garlics(&mut a)
                .into_iter()
                .filter(|g| matches!(g, Garlic::Stalled { .. }))
                .count(),
            1
        );
        // The new session goes unanswered at once; it is not replaced
        // before it is `STALLED` old.
        a.send(&mut env, right, None, stalled).unwrap();
        assert!(a.can_seal_inline(right, stalled + STALLED - 1));
        assert!(!a.can_seal_inline(right, stalled + STALLED));
    }

    #[test]
    fn datagrams_on_a_live_session_carry_no_lease_set() {
        let mut env = Simulation::new(UNIX_EPOCH).env(43);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        know(&mut a, &b);
        let left = a.keys.hash;
        let right = b.keys.hash;
        // The opening carries the sender's lease set so the far end can
        // answer it.
        let open = a
            .send(&mut env, right, Some(b"\0\0\0\x05query"), NOW)
            .unwrap();
        let got = b.receive(parse(&open), NOW).unwrap();
        assert!(got.learned);
        assert_eq!(got.data, [Bytes::from_static(b"\0\0\0\x05query")]);
        let back = b
            .send(&mut env, left, Some(b"\0\0\0\x05reply"), NOW)
            .unwrap();
        assert!(a.receive(parse(&back), NOW).unwrap().learned);
        // Once the session is up, a datagram is only its payload until the
        // lease set changes.
        for (at, body) in [
            (NOW, b"\0\0\0\x03one".as_slice()),
            (NOW + 30, b"\0\0\0\x03two"),
        ] {
            let sent = a.send(&mut env, right, Some(body), at).unwrap();
            let got = b.receive(parse(&sent), at).unwrap();
            assert!(!got.learned);
            assert_eq!(got.data, [Bytes::copy_from_slice(body)]);
        }
    }

    #[test]
    fn lost_lease_update_retries_until_an_authenticated_ack() {
        let mut env = Simulation::new(UNIX_EPOCH).env(37);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        know(&mut a, &b);
        let left = a.keys.hash;
        let right = b.keys.hash;
        let open = a.send(&mut env, right, None, NOW).unwrap();
        b.receive(parse(&open), NOW).unwrap();
        let back = b.send(&mut env, left, None, NOW).unwrap();
        a.receive(parse(&back), NOW).unwrap();
        a.publish(
            &[Lease {
                gateway: RouterHash::new([3; 32]),
                tunnel: 3,
                expires: NOW + 622,
            }],
            NOW + 1,
        )
        .unwrap();
        assert_eq!(a.due_update(NOW + 1), Some(right));
        let _lost = a.send(&mut env, right, None, NOW + 1).unwrap();
        assert_ne!(a.peers[&a.primary(right).unwrap()].sent, a.revision);
        assert_eq!(a.due_update(NOW + 2), None);
        assert_eq!(a.due_update(NOW + 3), Some(right));
        let retry = a.send(&mut env, right, None, NOW + 3).unwrap();
        assert!(b.receive(parse(&retry), NOW + 3).unwrap().reply);
        let ack = b.send(&mut env, left, None, NOW + 3).unwrap();
        assert_eq!(ack.gateway.tunnel, 3);
        a.receive(parse(&ack), NOW + 3).unwrap();
        assert_eq!(a.peers[&a.primary(right).unwrap()].sent, a.revision);
        assert_eq!(a.due_update(NOW + 20), None);
    }

    #[test]
    fn an_unconfirmed_lease_update_is_retried_every_minute_without_traffic() {
        let mut env = Simulation::new(UNIX_EPOCH).env(41);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        know(&mut a, &b);
        let left = a.keys.hash;
        let right = b.keys.hash;
        let open = a.send(&mut env, right, None, NOW).unwrap();
        b.receive(parse(&open), NOW).unwrap();
        let back = b.send(&mut env, left, None, NOW).unwrap();
        a.receive(parse(&back), NOW).unwrap();
        let lease = |expires| Lease {
            gateway: RouterHash::new([3; 32]),
            tunnel: 3,
            expires,
        };
        a.publish(&[lease(NOW + 622)], NOW + 1).unwrap();
        // The update is offered at once, then after 2, 4, 8 and 16 s, then
        // a minute later, each one lost.
        let mut at = NOW + 1;
        let mut sent = Vec::new();
        while sent.len() < 6 {
            match a.due_update(at) {
                Some(peer) => {
                    assert_eq!(peer, right);
                    let _lost = a.send(&mut env, right, None, at).unwrap();
                    sent.push(at - NOW - 1);
                }
                None => at = a.deadline().unwrap().max(at + 1),
            }
            if at == NOW + 31 {
                // The far end is still heard from, so the session stays.
                let alive = b.send(&mut env, left, None, at).unwrap();
                a.receive(parse(&alive), at).unwrap();
            }
        }
        assert_eq!(sent, [0, 2, 6, 14, 30, 90]);
        // A newer publish is offered at once, whatever the backoff was.
        a.publish(&[lease(NOW + 700)], at).unwrap();
        assert_eq!(a.deadline(), Some(at));
        assert_eq!(a.due_update(at), Some(right));
        let _lost = a.send(&mut env, right, None, at).unwrap();
        assert_eq!(a.due_update(at), None);
        assert_eq!(a.deadline(), Some(at + 2));
    }

    #[test]
    fn unsolicited_lease_cannot_displace_a_local_peer_when_memory_is_full() {
        let mut env = Simulation::new(UNIX_EPOCH).env(71);
        let mut a = party(&mut env, 1);
        let b = party(&mut env, 2);
        let c = party(&mut env, 3);
        know(&mut a, &b);
        let _hold = a
            .budget
            .charge(
                Class::Directory,
                a.budget.limit(Class::Directory) - a.budget.used(Class::Directory),
            )
            .unwrap();
        let incoming = lease::LeaseSet::parse(&c.local)
            .unwrap()
            .verify(NOW)
            .unwrap();
        assert_eq!(
            a.cache.learn(&a.budget, &incoming, NOW, false),
            Err(Error::Records)
        );
        assert!(a.cache.get(b.keys.hash, NOW).is_some());
        assert!(a.cache.get(c.keys.hash, NOW).is_none());
    }

    // An inbound opening's key is recorded in its period's bucket, which
    // is allocated with it and charged with the session it guards; once it
    // can no longer match, it is freed and its charge goes back.
    #[test]
    fn an_opening_charges_its_replay_bucket_until_it_can_no_longer_match() {
        let mut env = Simulation::new(UNIX_EPOCH).env(73);
        let budget = Budget::configured(64).unwrap();
        let mut a = party_on(&mut env, 1, budget.clone());
        let mut b = party(&mut env, 2);
        assert_eq!((a.recent.bytes(), budget.used(Class::Sessions)), (0, 0));
        know(&mut b, &a);
        let open = b.send(&mut env, a.keys.hash, None, NOW).unwrap();
        a.receive(parse(&open), NOW).unwrap();
        let bucket = crate::tunnels::replay::BUCKET_BYTES;
        assert_eq!(a.recent.bytes(), bucket);
        let sessions: usize = a.peers.values().map(|s| s.held).sum();
        assert_eq!(a.held, sessions + a.openings.bytes() + bucket);
        assert_eq!(budget.used(Class::Sessions), a.held);
        // The session and the opening bucket go first; the replay bucket
        // when its period has left the window.
        let mut now = NOW;
        while let Some(due) = a.deadline() {
            now = due;
            a.expire(now);
        }
        assert!(now >= a.recent.deadline().unwrap_or(now));
        assert_eq!((a.recent.bytes(), a.held), (0, 0));
        assert_eq!(budget.used(Class::Sessions), 0);
    }

    #[test]
    fn under_pressure_inbound_cannot_evict_local_handshakes() {
        let mut env = Simulation::new(UNIX_EPOCH).env(72);
        let mut a = party(&mut env, 1);
        let b = party(&mut env, 2);
        let mut c = party(&mut env, 3);
        let mut d = party(&mut env, 4);
        know(&mut a, &b);
        know(&mut c, &a);
        know(&mut d, &a);
        a.send(&mut env, b.keys.hash, None, NOW).unwrap();
        let _hold = a
            .budget
            .charge(
                Class::Sessions,
                a.budget.limit(Class::Sessions) - a.budget.used(Class::Sessions),
            )
            .unwrap();
        for peer in [&mut c, &mut d] {
            let open = peer.send(&mut env, a.keys.hash, None, NOW).unwrap();
            assert_eq!(
                a.receive(parse(&open), NOW).err().map(|d| d.error),
                Some(Error::Sessions)
            );
        }
        assert!(a.primary(b.keys.hash).is_some());
        assert!(a.primary(c.keys.hash).is_none());
        assert!(a.primary(d.keys.hash).is_none());
    }

    // An opening from `from` to `to` that carries `data` and no lease set,
    // as i2psnark sends a raw DHT datagram (`setSendLeaseSet(false)`).
    fn bare_opening(
        env: &mut impl Env,
        from: &Crypto,
        to: &Crypto,
        data: &[u8],
        id: u32,
    ) -> crate::tunnels::Standard {
        let record = lease::LeaseSet::parse(&to.local)
            .unwrap()
            .verify(NOW)
            .unwrap();
        let remote = record.preferred();
        let expiry = u64::from(NOW) * 1000 + 60_000;
        let blocks = [
            Block::DateTime(NOW),
            Block::Destination(
                to.keys.hash,
                Message {
                    kind: MessageType::Data,
                    id,
                    expiration_ms: expiry,
                    payload: data,
                },
            ),
            Block::Padding(&[]),
        ];
        let payload = payload::encode(&blocks).unwrap();
        let ephemeral = Ephemeral::generate(|b| env.fill(b)).unwrap();
        let (_, sealed) = Initiator::start(
            suite(remote.kem),
            from.keys.secret(remote),
            &remote.public,
            ephemeral,
            &payload,
        )
        .unwrap();
        const PREFIX: usize = Header::Standard.size() + 4;
        let mut wire = vec![0; PREFIX];
        wire.extend_from_slice(&sealed);
        let length = (wire.len() - PREFIX) as u32;
        wire[Header::Standard.size()..PREFIX].copy_from_slice(&length.to_be_bytes());
        crate::tunnels::Standard::garlic(wire, id, expiry).unwrap()
    }

    // An opening with no lease set is read once with no sender named, as
    // i2pd reads one: nothing is installed or answered, a replay of it is
    // refused, and no more than `UNNAMED` are read a second.
    #[test]
    fn an_opening_with_no_lease_set_is_read_once_and_names_no_sender() {
        let mut env = Simulation::new(UNIX_EPOCH).env(44);
        let a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        let open = bare_opening(&mut env, &a, &b, b"\0\0\0\x05query", 1);
        let read = |b: &mut Crypto, wire: &crate::tunnels::Standard, at| {
            b.receive(Message::parse(Header::Standard, wire, 65535).unwrap(), at)
        };
        let got = read(&mut b, &open, NOW).unwrap();
        assert_eq!(got.peer, Origin::Unnamed);
        assert!(!got.reply && !got.learned);
        assert_eq!(got.data, [Bytes::from_static(b"\0\0\0\x05query")]);
        assert!(b.peers.is_empty());
        assert_eq!(
            read(&mut b, &open, NOW).err().map(|d| d.reason),
            Some(Discard::Replayed)
        );
        for id in 2..=u32::from(UNNAMED) {
            let open = bare_opening(&mut env, &a, &b, b"\0\0\0\x01x", id);
            assert_eq!(read(&mut b, &open, NOW).unwrap().peer, Origin::Unnamed);
        }
        let past = bare_opening(&mut env, &a, &b, b"\0\0\0\x01x", 99);
        assert_eq!(
            read(&mut b, &past, NOW).err().map(|d| d.reason),
            Some(Discard::Busy)
        );
        // Refused, it was not recorded: the next second reads it.
        assert_eq!(read(&mut b, &past, NOW + 1).unwrap().peer, Origin::Unnamed);
        assert!(b.peers.is_empty());
    }

    #[test]
    fn new_session_static_must_match_signed_record() {
        let mut env = Simulation::new(UNIX_EPOCH).env(42);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        let c = party(&mut env, 3);
        let record = lease::LeaseSet::parse(&b.local)
            .unwrap()
            .verify(NOW)
            .unwrap();
        a.cache.insert(&a.budget, &record, NOW).unwrap();
        a.local = c.local;
        let open = a
            .send(&mut env, b.keys.hash, Some(b"\0\0\0\x07invalid"), NOW)
            .unwrap();
        assert!(b.receive(parse(&open), NOW).is_err());
        assert!(b.peers.is_empty());
        let key = ratchet::replay_key(&parse(&open).payload[4..]).unwrap();
        assert!(!b.recent.contains(&key, NOW));
        assert!(b.cache.get(c.keys.hash, NOW).is_none());
    }
}
