//! The session's peer book: what a swarm peer with no IP address is reached
//! at, by the key its [`PeerHandle`] carries. An I2P peer is its
//! destination's hash; a WebRTC peer, its peer id. The handle stays the size
//! of an address however large what it names is.
//!
//! A peer is entered when it is first named (a tracker's answer, a peer
//! exchange, an accepted link) and held once by each torrent peer table that
//! lists it; the entry leaves with the last hold. The book is bounded: once
//! full, a new endpoint pushes out the oldest entry no table holds, and is
//! refused only while every entry is held. A flood of new endpoints can
//! therefore push out only peers no torrent took. A key carries the
//! generation of its index, so a handle kept past its entry's end never
//! names the entry that took the index after it. Every lookup is by index or
//! by endpoint, each O(1); pushing out is amortised O(1).

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::core::hash_id::Id20;
use crate::peer_handle::{BookKey, PeerHandle};

/// The SHA-256 hash of an I2P destination: what a `.b32.i2p` name encodes,
/// and what an I2P tracker's compact peer entry carries.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct I2pHash(pub [u8; 32]);

// What a peer is reached at is never written whole: a log names its kind.
impl std::fmt::Debug for I2pHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("I2pHash(..)")
    }
}

/// What a peer with no IP address is reached at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Endpoint {
    /// An I2P peer, at its destination.
    I2p(I2pHash),
    /// A WebRTC peer, by the peer id its tracker relays its offers under.
    Rtc(Id20),
}

impl Endpoint {
    // The handle that names the endpoint at `key`.
    const fn handle(self, key: BookKey) -> PeerHandle {
        match self {
            Self::I2p(_) => PeerHandle::I2p(key),
            Self::Rtc(_) => PeerHandle::Rtc(key),
        }
    }
}

/// How many endpoints the session's book holds: every torrent's peer list
/// of hostless peers, with room for those named and not yet taken.
pub(crate) const PEER_BOOK_LIMIT: usize = 1 << 16;

/// The book. Shared by every torrent of the session.
#[derive(Debug)]
pub(crate) struct PeerBook {
    inner: Mutex<Book>,
}

#[derive(Debug)]
struct Book {
    limit: usize,
    slots: Vec<Slot>,
    // The indexes of the free slots.
    free: Vec<u32>,
    by_endpoint: HashMap<Endpoint, u32>,
    // Entries made with no hold, oldest first: the ones a full book pushes
    // out. A key whose entry was since held or ended is skipped as it is
    // met, and the queue is compacted once it holds twice the limit.
    unheld: VecDeque<BookKey>,
}

#[derive(Debug)]
struct Slot {
    // None while free.
    endpoint: Option<Endpoint>,
    // Raised as the slot is freed.
    generation: u32,
    holds: u32,
}

impl Book {
    // The live slot `handle` names.
    fn slot(&mut self, handle: PeerHandle) -> Option<(&mut Slot, Endpoint)> {
        let key = key_of(handle)?;
        let slot = self.slots.get_mut(key.index as usize)?;
        let endpoint = slot
            .endpoint
            .filter(|e| slot.generation == key.generation && e.handle(key) == handle)?;
        Some((slot, endpoint))
    }

    fn free_slot(&mut self, index: u32) {
        let slot = &mut self.slots[index as usize];
        if let Some(endpoint) = slot.endpoint.take() {
            self.by_endpoint.remove(&endpoint);
        }
        slot.generation = slot.generation.wrapping_add(1);
        slot.holds = 0;
        self.free.push(index);
    }

    fn unheld_entry(&self, key: BookKey) -> bool {
        self.slots.get(key.index as usize).is_some_and(|slot| {
            slot.endpoint.is_some() && slot.generation == key.generation && slot.holds == 0
        })
    }

    // Pushes out the oldest entry no table holds; false when every entry is
    // held.
    fn push_out_oldest_unheld(&mut self) -> bool {
        while let Some(key) = self.unheld.pop_front() {
            if self.unheld_entry(key) {
                self.free_slot(key.index);
                return true;
            }
        }
        false
    }
}

impl PeerBook {
    /// An empty book that holds at most `limit` endpoints.
    pub fn new(limit: usize) -> Self {
        Self {
            inner: Mutex::new(Book {
                limit,
                slots: Vec::new(),
                free: Vec::new(),
                by_endpoint: HashMap::new(),
                unheld: VecDeque::new(),
            }),
        }
    }

    /// The handle of `endpoint`: its entry, or a new one no table holds yet.
    /// A full book pushes out its oldest unheld entry for a new one; None
    /// when every entry is held.
    pub fn intern(&self, endpoint: Endpoint) -> Option<PeerHandle> {
        let mut book = self.inner.lock();
        if let Some(&index) = book.by_endpoint.get(&endpoint) {
            let generation = book.slots[index as usize].generation;
            return Some(endpoint.handle(BookKey::new(index, generation)));
        }
        if book.by_endpoint.len() >= book.limit && !book.push_out_oldest_unheld() {
            return None;
        }
        let index = match book.free.pop() {
            Some(index) => index,
            None => {
                let index = u32::try_from(book.slots.len()).ok()?;
                book.slots.push(Slot {
                    endpoint: None,
                    generation: 0,
                    holds: 0,
                });
                index
            }
        };
        let slot = &mut book.slots[index as usize];
        slot.endpoint = Some(endpoint);
        slot.holds = 0;
        let key = BookKey::new(index, slot.generation);
        book.by_endpoint.insert(endpoint, index);
        book.unheld.push_back(key);
        if book.unheld.len() > book.limit.saturating_mul(2) {
            let unheld = std::mem::take(&mut book.unheld);
            book.unheld = unheld
                .into_iter()
                .filter(|&key| book.unheld_entry(key))
                .collect();
        }
        Some(endpoint.handle(key))
    }

    /// A hold of the entry `handle` names, let go as it drops; None for a
    /// handle the book does not name now (pushed out, or of an entry that
    /// ended).
    pub fn hold(self: &Arc<Self>, handle: PeerHandle) -> Option<BookEntry> {
        let mut book = self.inner.lock();
        let (slot, _) = book.slot(handle)?;
        slot.holds += 1;
        Some(BookEntry {
            book: Arc::clone(self),
            handle,
        })
    }

    // Lets one hold of `handle` go; its entry leaves the book with the
    // last.
    fn release(&self, handle: PeerHandle) {
        let mut book = self.inner.lock();
        let Some((slot, _)) = book.slot(handle) else {
            return;
        };
        slot.holds -= 1;
        if slot.holds == 0
            && let Some(key) = key_of(handle)
        {
            book.free_slot(key.index);
        }
    }

    /// What `handle` is reached at; None for a handle the book does not
    /// name.
    pub fn endpoint(&self, handle: PeerHandle) -> Option<Endpoint> {
        self.inner.lock().slot(handle).map(|(_, endpoint)| endpoint)
    }

    /// How many endpoints it holds.
    pub fn len(&self) -> usize {
        self.inner.lock().by_endpoint.len()
    }
}

/// One hold of an entry of the book: what a torrent peer table keeps for
/// each hostless peer it lists. A clone is one more hold; the entry leaves
/// the book as the last hold drops.
pub(crate) struct BookEntry {
    book: Arc<PeerBook>,
    handle: PeerHandle,
}

impl BookEntry {
    /// The handle the entry is named by.
    pub fn handle(&self) -> PeerHandle {
        self.handle
    }
}

impl Clone for BookEntry {
    fn clone(&self) -> Self {
        self.book
            .hold(self.handle)
            .expect("an entry stays in the book while a hold of it lives")
    }
}

impl Drop for BookEntry {
    fn drop(&mut self) {
        self.book.release(self.handle);
    }
}

impl std::fmt::Debug for BookEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("BookEntry").field(&self.handle).finish()
    }
}

// The key of a handle the book may name.
const fn key_of(handle: PeerHandle) -> Option<BookKey> {
    match handle {
        PeerHandle::I2p(key) | PeerHandle::Rtc(key) => Some(key),
        PeerHandle::Addr(_) | PeerHandle::WebSeed(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn i2p(byte: u8) -> Endpoint {
        Endpoint::I2p(I2pHash([byte; 32]))
    }

    fn rtc(byte: u8) -> Endpoint {
        Endpoint::Rtc(Id20::new([byte; 20]))
    }

    // One endpoint has one handle however often it is named; each kind's
    // handle is of its kind, and names what it was entered for.
    #[test]
    fn an_endpoint_has_one_handle_of_its_kind() {
        let book = PeerBook::new(8);
        let a = book.intern(i2p(1)).unwrap();
        let b = book.intern(rtc(1)).unwrap();
        assert!(matches!(a, PeerHandle::I2p(_)));
        assert!(matches!(b, PeerHandle::Rtc(_)));
        assert_eq!(book.intern(i2p(1)), Some(a));
        assert_eq!(book.endpoint(a), Some(i2p(1)));
        assert_eq!(book.endpoint(b), Some(rtc(1)));
        assert_eq!(book.len(), 2);
    }

    // An entry leaves with its last hold, and its index is used again
    // under a new generation: the old handle names nothing, and cannot be
    // held.
    #[test]
    fn an_entry_leaves_with_its_last_hold() {
        let book = Arc::new(PeerBook::new(8));
        let a = book.intern(i2p(1)).unwrap();
        let first = book.hold(a).unwrap();
        let second = first.clone();
        drop(first);
        assert_eq!(book.endpoint(a), Some(i2p(1)));
        drop(second);
        assert_eq!(book.endpoint(a), None);
        assert_eq!(book.len(), 0);
        let b = book.intern(rtc(2)).unwrap();
        assert_eq!(key_of(b).unwrap().index, key_of(a).unwrap().index);
        assert_ne!(key_of(b), key_of(a));
        assert!(book.hold(a).is_none());
        assert_eq!(book.endpoint(b), Some(rtc(2)));
    }

    // Peers entered and held by tables, then dropped by them, leave the
    // book empty.
    #[test]
    fn entries_held_and_dropped_leave_the_book_empty() {
        let book = Arc::new(PeerBook::new(64));
        let held: Vec<_> = (0..200u8)
            .map(|i| book.intern(i2p(i)).and_then(|handle| book.hold(handle)))
            .collect::<Vec<_>>();
        // A full book pushes out only unheld entries: past 64 every new one
        // is refused while the 64 are held.
        assert_eq!(held.iter().filter(|h| h.is_some()).count(), 64);
        assert_eq!(book.len(), 64);
        drop(held);
        assert_eq!(book.len(), 0);
    }

    // A full book pushes out its oldest unheld entry for a new one, never a
    // held one, and refuses only while every entry is held.
    #[test]
    fn a_full_book_pushes_out_the_oldest_unheld_entry() {
        let book = Arc::new(PeerBook::new(3));
        let held = book.hold(book.intern(i2p(1)).unwrap()).unwrap();
        let old = book.intern(i2p(2)).unwrap();
        let newer = book.intern(i2p(3)).unwrap();
        let newest = book.intern(i2p(4)).unwrap();
        assert_eq!(book.len(), 3);
        assert_eq!(book.endpoint(old), None);
        assert!(book.hold(old).is_none());
        assert_eq!(book.endpoint(held.handle()), Some(i2p(1)));
        assert_eq!(book.endpoint(newer), Some(i2p(3)));
        assert_eq!(book.endpoint(newest), Some(i2p(4)));

        let _b = book.hold(newer).unwrap();
        let _c = book.hold(newest).unwrap();
        assert_eq!(book.intern(i2p(5)), None);
        assert_eq!(book.len(), 3);
    }

    // A flood of new endpoints keeps the unheld queue bounded and never
    // pushes out a held entry.
    #[test]
    fn a_flood_keeps_held_entries_and_the_queue_bounded() {
        let book = Arc::new(PeerBook::new(16));
        let held = book.hold(book.intern(rtc(0)).unwrap()).unwrap();
        for i in 0..10_000u32 {
            let mut hash = [0; 32];
            hash[..4].copy_from_slice(&i.to_le_bytes());
            assert!(book.intern(Endpoint::I2p(I2pHash(hash))).is_some());
        }
        assert_eq!(book.endpoint(held.handle()), Some(rtc(0)));
        assert_eq!(book.len(), 16);
        assert!(book.inner.lock().unheld.len() <= 32);
    }

    // A handle the book never names changes nothing and names nothing.
    #[test]
    fn handles_of_other_kinds_are_not_in_the_book() {
        let book = Arc::new(PeerBook::new(2));
        let a = book.intern(i2p(1)).unwrap();
        for other in [
            PeerHandle::from("1.2.3.4:6881".parse::<std::net::SocketAddr>().unwrap()),
            PeerHandle::WebSeed(0),
            PeerHandle::I2p(BookKey::new(9, 0)),
            PeerHandle::Rtc(key_of(a).unwrap()),
        ] {
            assert!(book.hold(other).is_none());
            assert_eq!(book.endpoint(other), None);
        }
        assert_eq!(book.endpoint(a), Some(i2p(1)));
    }

    // Debug output names the kind of an I2P endpoint and never its bytes.
    #[test]
    fn an_i2p_hash_is_never_written() {
        assert_eq!(format!("{:?}", i2p(0xab)), "I2p(I2pHash(..))");
    }
}
