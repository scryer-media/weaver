//! The session's peer book: what a swarm peer with no IP address is reached
//! at, by the index its [`PeerHandle`] carries. An I2P peer is its
//! destination's hash; a WebRTC peer, its peer id. The handle stays the size
//! of an address however large what it names is.
//!
//! The book is bounded. It holds at most `limit` endpoints; one more is
//! refused, and the peer it would have named is not admitted. An entry is
//! held once by each torrent peer table that lists it, and leaves the book
//! when the last of them lets it go: a table takes a hold as the peer joins
//! it and releases it as the peer leaves. A freed index is used again, never
//! while a table still holds it. Every lookup is by index or by endpoint,
//! each O(1).

use std::collections::HashMap;

use parking_lot::Mutex;

use crate::core::hash_id::Id20;
use crate::peer_handle::PeerHandle;

/// The SHA-256 hash of an I2P destination: what a `.b32.i2p` name encodes,
/// and what an I2P tracker's compact peer entry carries.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct I2pHash(pub [u8; 32]);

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
    // The handle that names the endpoint at `index`.
    const fn handle(self, index: u32) -> PeerHandle {
        match self {
            Self::I2p(_) => PeerHandle::I2p(index),
            Self::Rtc(_) => PeerHandle::Rtc(index),
        }
    }
}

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
}

#[derive(Debug)]
struct Slot {
    // None while free.
    endpoint: Option<Endpoint>,
    holds: u32,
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
            }),
        }
    }

    /// The handle of `endpoint`, held once more: its entry, or a new one.
    /// None when the book is full and holds no entry for it.
    pub fn hold(&self, endpoint: Endpoint) -> Option<PeerHandle> {
        let mut book = self.inner.lock();
        if let Some(&index) = book.by_endpoint.get(&endpoint) {
            book.slots[index as usize].holds += 1;
            return Some(endpoint.handle(index));
        }
        if book.by_endpoint.len() >= book.limit {
            return None;
        }
        let index = match book.free.pop() {
            Some(index) => index,
            None => {
                let index = u32::try_from(book.slots.len()).ok()?;
                book.slots.push(Slot {
                    endpoint: None,
                    holds: 0,
                });
                index
            }
        };
        book.slots[index as usize] = Slot {
            endpoint: Some(endpoint),
            holds: 1,
        };
        book.by_endpoint.insert(endpoint, index);
        Some(endpoint.handle(index))
    }

    /// Lets one hold of `handle` go; its entry leaves the book with the
    /// last. A handle the book does not name changes nothing.
    pub fn release(&self, handle: PeerHandle) {
        let Some(index) = index_of(handle) else {
            return;
        };
        let mut book = self.inner.lock();
        let Some(slot) = book.slots.get_mut(index as usize) else {
            return;
        };
        let Some(endpoint) = slot.endpoint.filter(|e| e.handle(index) == handle) else {
            return;
        };
        slot.holds -= 1;
        if slot.holds == 0 {
            slot.endpoint = None;
            book.by_endpoint.remove(&endpoint);
            book.free.push(index);
        }
    }

    /// What `handle` is reached at; None for a handle the book does not
    /// name.
    pub fn endpoint(&self, handle: PeerHandle) -> Option<Endpoint> {
        let index = index_of(handle)?;
        self.inner
            .lock()
            .slots
            .get(index as usize)?
            .endpoint
            .filter(|e| e.handle(index) == handle)
    }

    /// How many endpoints it holds.
    pub fn len(&self) -> usize {
        self.inner.lock().by_endpoint.len()
    }
}

// The index of a handle the book may name.
const fn index_of(handle: PeerHandle) -> Option<u32> {
    match handle {
        PeerHandle::I2p(index) | PeerHandle::Rtc(index) => Some(index),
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

    // One endpoint has one handle however often it is held; each kind's
    // handle is of its kind, and names what it was held for.
    #[test]
    fn an_endpoint_has_one_handle_of_its_kind() {
        let book = PeerBook::new(8);
        let a = book.hold(i2p(1)).unwrap();
        let b = book.hold(rtc(1)).unwrap();
        assert!(matches!(a, PeerHandle::I2p(_)));
        assert!(matches!(b, PeerHandle::Rtc(_)));
        assert_eq!(book.hold(i2p(1)), Some(a));
        assert_eq!(book.endpoint(a), Some(i2p(1)));
        assert_eq!(book.endpoint(b), Some(rtc(1)));
        assert_eq!(book.len(), 2);
    }

    // An entry leaves with its last hold, and its index is used again; a
    // stale handle of another kind at that index names nothing.
    #[test]
    fn an_entry_leaves_with_its_last_hold() {
        let book = PeerBook::new(8);
        let a = book.hold(i2p(1)).unwrap();
        book.hold(i2p(1)).unwrap();
        book.release(a);
        assert_eq!(book.endpoint(a), Some(i2p(1)));
        book.release(a);
        assert_eq!(book.endpoint(a), None);
        assert_eq!(book.len(), 0);
        let b = book.hold(rtc(2)).unwrap();
        assert_eq!(index_of(b), index_of(a));
        assert_eq!(book.endpoint(a), None);
        book.release(a);
        assert_eq!(book.endpoint(b), Some(rtc(2)));
    }

    // A full book refuses a new endpoint, still holds a known one, and
    // takes a new one once an entry left.
    #[test]
    fn a_full_book_refuses_a_new_endpoint() {
        let book = PeerBook::new(2);
        let a = book.hold(i2p(1)).unwrap();
        book.hold(i2p(2)).unwrap();
        assert_eq!(book.hold(i2p(3)), None);
        assert_eq!(book.hold(i2p(1)), Some(a));
        book.release(a);
        book.release(a);
        assert!(book.hold(i2p(3)).is_some());
        assert_eq!(book.len(), 2);
    }

    // A handle the book never names changes nothing and names nothing.
    #[test]
    fn handles_of_other_kinds_are_not_in_the_book() {
        let book = PeerBook::new(2);
        let a = book.hold(i2p(1)).unwrap();
        for other in [
            PeerHandle::from("1.2.3.4:6881".parse::<std::net::SocketAddr>().unwrap()),
            PeerHandle::WebSeed(0),
            PeerHandle::I2p(9),
        ] {
            book.release(other);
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
