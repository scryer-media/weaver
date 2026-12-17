//! What a tracker's answer names: peers of some kind, each made a
//! [`PeerHandle`] in one place ([`TrackerPeer::handle`]) before it reaches
//! the session's peer stream, and through it a torrent's peer list.

use std::net::SocketAddr;

use crate::peer_book::I2pHash;
use crate::peer_handle::PeerHandle;

/// A peer a tracker's answer names.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum TrackerPeer {
    /// A 6- or 18-byte compact entry, or a dictionary entry with an IP
    /// (BEP 3, BEP 7, BEP 15).
    Addr(SocketAddr),
    /// A 32-byte compact entry an I2P tracker answers with: the hash of the
    /// peer's destination (libtorrent 2.0 `parse_tracker_response`,
    /// src/http_tracker_connection.cpp:602-609, reads the `peers` string of
    /// an I2P announce 32 bytes at a time). No answer is read this way yet.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "no I2P tracker answer is read yet")
    )]
    I2p(I2pHash),
    /// A WebTorrent offer or answer a WebSocket tracker relays.
    #[expect(dead_code, reason = "no WebSocket tracker answer is read yet")]
    Rtc(RtcSignal),
}

/// The offer or answer a WebSocket tracker relays between two WebTorrent
/// peers. It has no value yet: no WebSocket tracker is spoken to, so none
/// is ever read (see [`crate::webtorrent`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum RtcSignal {}

impl From<SocketAddr> for TrackerPeer {
    fn from(addr: SocketAddr) -> Self {
        Self::Addr(addr)
    }
}

impl TrackerPeer {
    /// The peer it names as the session's peers are named; None for a peer
    /// the session holds no transport for. An I2P peer is interned in the
    /// session's peer book here once a transport holds I2P peers.
    pub fn handle(self) -> Option<PeerHandle> {
        match self {
            Self::Addr(addr) => Some(PeerHandle::from(addr)),
            Self::I2p(_) => None,
            Self::Rtc(signal) => match signal {},
        }
    }

    /// What the operator is shown of it.
    pub fn announced(self) -> Option<super::AnnouncedPeer> {
        match self {
            Self::Addr(addr) => Some(super::AnnouncedPeer::Addr(addr)),
            Self::I2p(_) => Some(super::AnnouncedPeer::I2p),
            Self::Rtc(signal) => match signal {},
        }
    }

    /// Its address, for one that has one.
    pub fn addr(self) -> Option<SocketAddr> {
        match self {
            Self::Addr(addr) => Some(addr),
            Self::I2p(_) => None,
            Self::Rtc(signal) => match signal {},
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // An address is a peer of the session's own kind; a peer no transport
    // holds goes no further.
    #[test]
    fn an_address_is_a_handle_and_an_i2p_peer_is_none_yet() {
        let addr: SocketAddr = "192.0.2.1:6881".parse().unwrap();
        assert_eq!(
            TrackerPeer::from(addr).handle(),
            Some(PeerHandle::from(addr))
        );
        assert_eq!(TrackerPeer::from(addr).addr(), Some(addr));
        let i2p = TrackerPeer::I2p(I2pHash([7; 32]));
        assert_eq!(i2p.handle(), None);
        assert_eq!(i2p.addr(), None);
        assert_eq!(
            TrackerPeer::from(addr).announced(),
            Some(crate::tracker::AnnouncedPeer::Addr(addr))
        );
        assert_eq!(i2p.announced(), Some(crate::tracker::AnnouncedPeer::I2p));
    }
}
