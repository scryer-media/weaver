// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Who a torrent's peer table holds an entry for: a peer of the swarm, at
//! its address, on I2P or over WebRTC, or a web seed, by its id. What the
//! peer model makes of each kind is one table, which the peer list, bans,
//! the IP filter, PEX, resume data and the handshake read instead of asking
//! which kind a peer is.
//!
//! A peer with no address is named by an index into the session's
//! [`PeerBook`](crate::peer_book::PeerBook), which holds what it is reached
//! at, so the handle stays the size of an address.

use std::net::{IpAddr, SocketAddr};

use crate::core::hash_id::Id20;

/// An entry of a torrent's peer table.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum PeerHandle {
    /// A peer of the swarm, at the address its connection is to or from.
    Addr(SocketAddr),
    /// A web seed of the torrent, by its id there; reached by URL, it has no
    /// address of its own.
    WebSeed(u32),
    /// A peer of the swarm on I2P, by its index in the session's peer book,
    /// which holds its destination.
    I2p(BookKey),
    /// The remote endpoint at the time the data channel opened.
    Rtc(RtcAddr),
}

/// Family, address and port without IPv6 flow or scope. ICE candidates
/// have neither. Keep the peer table key the size of a socket address.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum RtcAddr {
    V4([u8; 4], [u8; 2]),
    V6([u8; 16], [u8; 2]),
}

impl RtcAddr {
    pub const MAX: Self = Self::V6([u8::MAX; 16], [u8::MAX; 2]);

    fn socket(self) -> SocketAddr {
        match self {
            Self::V4(ip, port) => SocketAddr::from((ip, u16::from_be_bytes(port))),
            Self::V6(ip, port) => SocketAddr::from((ip, u16::from_be_bytes(port))),
        }
    }
}

impl From<SocketAddr> for RtcAddr {
    fn from(addr: SocketAddr) -> Self {
        let port = addr.port().to_be_bytes();
        // Match the socket listeners' treatment of IPv4 on a dual-stack
        // socket, so bans and one-per-host admission share a key.
        match addr.ip().to_canonical() {
            IpAddr::V4(ip) => Self::V4(ip.octets(), port),
            IpAddr::V6(ip) => Self::V6(ip.octets(), port),
        }
    }
}

const _: () = assert!(size_of::<RtcAddr>() == 19);

/// Where a peer with no address is in the session's peer book: the index of
/// its entry, and the generation of that index, so a handle kept past its
/// entry's end never names the entry that took the index after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct BookKey {
    pub index: u32,
    pub generation: u32,
}

impl BookKey {
    pub const fn new(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }
}

// A handle is a key of the peer table and of every set of senders, copied
// on the per-block path: no larger than the address it replaced.
const _: () = assert!(size_of::<PeerHandle>() == size_of::<SocketAddr>());

/// The peer id a WebSocket tracker names a peer by. The id in that peer's
/// BitTorrent handshake need not be the same.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TrackerPeerId(pub Id20);

/// What names a peer we may open a connection to, before there is one. A
/// WebRTC peer has no address until its data channel opens, so it is a
/// candidate by the id its tracker gave, while its [`PeerHandle`] is the
/// address the channel chose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Candidate {
    /// At an IP address: one the connect loop dials, or one a WebRTC setup
    /// checks for its channel.
    Ip(SocketAddr),
    /// At an I2P destination, by its index in the session's peer book.
    I2p(BookKey),
    /// Behind a WebSocket tracker, which relays its offer or answer.
    Rtc(TrackerPeerId),
}

/// The network a swarm peer is reached over: what a torrent's networks
/// table says it may hold. A web seed is on none; it is reached by URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Network {
    /// At an IP address, over TCP or uTP.
    Ip,
    /// At an I2P destination.
    I2p,
    /// Over a WebRTC data channel, signalled through a WebSocket tracker.
    Rtc,
}

/// How the peer model treats a peer of a kind, read in place of asking
/// which kind it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Standing {
    /// The network it is reached over; None for a web seed.
    pub network: Option<Network>,
    /// On the peer list (libtorrent `peer_list`): it counts against
    /// `max_peerlist_size`, is ranked to be forgotten, crosses a pause, is
    /// dialled by the connect loop, and leaves a private torrent's list as
    /// its trackers answer. libtorrent keeps a web seed's peer in its
    /// `web_seed_t`, on no list.
    pub listed: bool,
    /// Its handshake sends a peer id, which its connection claims so one
    /// client reached twice keeps one connection.
    pub sends_peer_id: bool,
    /// It has an IP address of its own: the host a ban, the IP filter and
    /// the count of connections by host read. Exactly the kinds whose
    /// handle has an [`PeerHandle::addr`].
    pub has_host: bool,
    /// The connect loop may dial it again from the list once its
    /// connection ended. A WebRTC peer is reached only through an offer its
    /// tracker relays, and is not dialled from the list.
    pub redialable: bool,
    /// It may be saved for a restart. libtorrent saves no I2P peer
    /// (`torrent::write_resume_data`, src/torrent.cpp:7310 at v2.0.15), and
    /// a WebRTC peer cannot be reached again without its tracker.
    pub saved: bool,
    /// It may be sent in a PEX message, and taken from one (BEP 11 carries
    /// IP addresses only).
    pub gossiped: bool,
    /// A connection the peer closes before its BitTorrent handshake counts
    /// as a failure, and lengthens the wait before it is dialled again.
    pub handshake_close_fails: bool,
}

const SWARM: Standing = Standing {
    network: Some(Network::Ip),
    listed: true,
    sends_peer_id: true,
    has_host: true,
    redialable: true,
    saved: true,
    gossiped: true,
    handshake_close_fails: false,
};

const WEB_SEED: Standing = Standing {
    network: None,
    listed: false,
    sends_peer_id: false,
    has_host: false,
    redialable: false,
    saved: false,
    gossiped: false,
    handshake_close_fails: false,
};

const I2P: Standing = Standing {
    network: Some(Network::I2p),
    listed: true,
    sends_peer_id: true,
    has_host: false,
    redialable: true,
    saved: false,
    gossiped: false,
    handshake_close_fails: true,
};

const RTC: Standing = Standing {
    network: Some(Network::Rtc),
    listed: true,
    sends_peer_id: true,
    has_host: true,
    redialable: false,
    saved: false,
    gossiped: false,
    handshake_close_fails: false,
};

impl PeerHandle {
    /// How the peer model treats this peer.
    pub const fn standing(self) -> &'static Standing {
        match self {
            Self::Addr(_) => &SWARM,
            Self::WebSeed(_) => &WEB_SEED,
            Self::I2p(_) => &I2P,
            Self::Rtc(_) => &RTC,
        }
    }

    /// Where the peer is in the swarm: the address a ban, the IP filter and
    /// the count of connections by host read, and that the torrent's peer
    /// infos list. None for a web seed, which is reached by URL, and for a
    /// peer with no host of its own (see [`Standing::has_host`]).
    pub fn addr(self) -> Option<SocketAddr> {
        match self {
            Self::Addr(addr) => Some(addr),
            Self::Rtc(addr) => Some(addr.socket()),
            Self::WebSeed(_) | Self::I2p(_) => None,
        }
    }

    /// Only TCP and uTP can use an address to open another connection.
    pub const fn dial_addr(self) -> Option<SocketAddr> {
        match self {
            Self::Addr(addr) => Some(addr),
            _ => None,
        }
    }

    /// The peer as the connect loop may dial it from the list. None for a
    /// web seed, which is on no list, and for an open data channel, whose
    /// address reaches no one once it closes.
    pub const fn candidate(self) -> Option<Candidate> {
        match self {
            Self::Addr(addr) => Some(Candidate::Ip(addr)),
            Self::I2p(key) => Some(Candidate::I2p(key)),
            Self::WebSeed(_) | Self::Rtc(_) => None,
        }
    }

    /// The host of [`Self::addr`].
    pub fn ip(self) -> Option<IpAddr> {
        self.addr().map(|addr| addr.ip())
    }

    /// See [`Standing::network`].
    pub const fn network(self) -> Option<Network> {
        self.standing().network
    }

    /// See [`Standing::listed`].
    pub const fn is_listed(self) -> bool {
        self.standing().listed
    }

    /// See [`Standing::sends_peer_id`].
    pub const fn sends_peer_id(self) -> bool {
        self.standing().sends_peer_id
    }

    /// See [`Standing::saved`].
    pub const fn is_saved(self) -> bool {
        self.standing().saved
    }

    /// See [`Standing::gossiped`].
    pub const fn is_gossiped(self) -> bool {
        self.standing().gossiped
    }

    /// See [`Standing::redialable`].
    pub const fn is_redialable(self) -> bool {
        self.standing().redialable
    }

    /// Address-keyed peer statistics are an explicit API. Never use this
    /// key for task names, traces or error messages.
    pub(crate) fn snapshot_key(self) -> String {
        match self {
            Self::Addr(addr) => addr.to_string(),
            Self::Rtc(addr) => format!("rtc peer {}", addr.socket()),
            Self::WebSeed(_) | Self::I2p(_) => self.to_string(),
        }
    }
}

impl From<SocketAddr> for PeerHandle {
    fn from(addr: SocketAddr) -> Self {
        Self::Addr(addr)
    }
}

// A handle often labels a task or span. Keep address-based labels stable
// within the process without recording endpoints or retaining a peer map.
impl std::fmt::Display for PeerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use std::hash::{BuildHasher, RandomState};
        use std::sync::LazyLock;

        static LABELS: LazyLock<RandomState> = LazyLock::new(RandomState::new);
        match self {
            Self::Addr(_) => write!(f, "peer {:016x}", LABELS.hash_one(self)),
            Self::WebSeed(id) => write!(f, "web seed {id}"),
            Self::I2p(key) => write!(f, "i2p peer {}.{}", key.index, key.generation),
            Self::Rtc(_) => write!(f, "rtc peer {:016x}", LABELS.hash_one(self)),
        }
    }
}

impl std::fmt::Debug for PeerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv6Addr, SocketAddr};

    use super::*;

    // A web seed and a swarm peer never stand for each other, whatever the
    // address: before the handle had kinds, a peer in the IPv6 discard
    // prefix at port 0 was taken for web seed 0.
    #[test]
    fn a_web_seed_and_a_swarm_peer_never_collide() {
        let lookalike = SocketAddr::new(Ipv6Addr::new(0x100, 0, 0, 0, 0, 0, 0, 0).into(), 0);
        let addrs = [
            lookalike,
            SocketAddr::new(Ipv6Addr::new(0x100, 0, 0, 0, 0, 0, 1, 7).into(), 0),
            "1.2.3.4:0".parse().unwrap(),
            "0.0.0.0:0".parse().unwrap(),
            "[::]:0".parse().unwrap(),
            "[2001:db8::1]:6881".parse().unwrap(),
        ];
        for addr in addrs {
            let peer = PeerHandle::from(addr);
            let rtc = PeerHandle::Rtc(addr.into());
            assert_eq!(rtc.addr(), Some(addr));
            assert_ne!(rtc, peer);
            assert_eq!(rtc.dial_addr(), None);
            assert_eq!(peer.addr(), Some(addr));
            assert!(peer.is_listed());
            for id in [0, 1, 7, 65536 + 7, u32::MAX] {
                let seed = PeerHandle::WebSeed(id);
                assert_ne!(peer, seed);
                assert_eq!(seed.addr(), None);
                assert!(!seed.is_listed());
            }
        }
        let set: std::collections::HashSet<_> = (0..4)
            .map(PeerHandle::WebSeed)
            .chain(addrs.map(PeerHandle::from))
            .collect();
        assert_eq!(set.len(), 4 + addrs.len());
    }

    // The connect loop dials exactly the kinds that stand as dialled again,
    // each named by what it is dialled at.
    #[test]
    fn a_handle_is_a_candidate_where_it_is_dialled_again() {
        let addr: SocketAddr = "1.2.3.4:6881".parse().unwrap();
        let key = BookKey::new(3, 1);
        for (peer, candidate) in [
            (PeerHandle::Addr(addr), Some(Candidate::Ip(addr))),
            (PeerHandle::I2p(key), Some(Candidate::I2p(key))),
            (PeerHandle::Rtc(addr.into()), None),
            (PeerHandle::WebSeed(3), None),
        ] {
            assert_eq!(peer.candidate(), candidate);
            assert_eq!(peer.is_redialable(), candidate.is_some());
        }
    }

    // Each kind's standing: a swarm peer is listed and claims the peer id
    // it sends; a web seed is on no list and sends none. An I2P peer is
    // listed and dialled again but has no host, is never saved and never
    // gossiped, and a close before its handshake is a failure; a WebRTC
    // peer is listed but never dialled again.
    #[test]
    fn each_kinds_standing() {
        let peer = PeerHandle::from("1.2.3.4:6881".parse::<SocketAddr>().unwrap());
        assert_eq!(
            [
                *peer.standing(),
                *PeerHandle::WebSeed(3).standing(),
                *PeerHandle::I2p(BookKey::new(3, 0)).standing(),
                *PeerHandle::Rtc(peer.addr().unwrap().into()).standing(),
            ],
            [
                Standing {
                    network: Some(Network::Ip),
                    listed: true,
                    sends_peer_id: true,
                    has_host: true,
                    redialable: true,
                    saved: true,
                    gossiped: true,
                    handshake_close_fails: false,
                },
                Standing {
                    network: None,
                    listed: false,
                    sends_peer_id: false,
                    has_host: false,
                    redialable: false,
                    saved: false,
                    gossiped: false,
                    handshake_close_fails: false,
                },
                Standing {
                    network: Some(Network::I2p),
                    listed: true,
                    sends_peer_id: true,
                    has_host: false,
                    redialable: true,
                    saved: false,
                    gossiped: false,
                    handshake_close_fails: true,
                },
                Standing {
                    network: Some(Network::Rtc),
                    listed: true,
                    sends_peer_id: true,
                    has_host: true,
                    redialable: false,
                    saved: false,
                    gossiped: false,
                    handshake_close_fails: false,
                },
            ]
        );
        assert!(peer.sends_peer_id());
        assert!(!PeerHandle::WebSeed(3).sends_peer_id());
    }

    // A kind has a host exactly when its handle has an address: the ban,
    // filter and per-host code reads the address, and finds none for a
    // kind that has no host.
    #[test]
    fn a_kind_has_a_host_exactly_when_it_has_an_address() {
        let addr: SocketAddr = "1.2.3.4:6881".parse().unwrap();
        for handle in [
            PeerHandle::from(addr),
            PeerHandle::WebSeed(0),
            PeerHandle::I2p(BookKey::new(0, 0)),
            PeerHandle::Rtc(addr.into()),
        ] {
            assert_eq!(
                handle.standing().has_host,
                handle.addr().is_some(),
                "{handle}"
            );
            assert_eq!(
                handle.standing().has_host,
                handle.ip().is_some(),
                "{handle}"
            );
        }
    }

    // Peers named by the book never stand for each other or for a web
    // seed, whatever their index.
    #[test]
    fn book_peers_never_collide_with_each_other_or_web_seeds() {
        let set: std::collections::HashSet<_> = [0, 1, u32::MAX]
            .into_iter()
            .flat_map(|i| {
                [
                    PeerHandle::WebSeed(i),
                    PeerHandle::I2p(BookKey::new(i, 0)),
                    PeerHandle::Rtc(SocketAddr::from((i.to_be_bytes(), 6881)).into()),
                ]
            })
            .collect();
        assert_eq!(set.len(), 9);
    }

    // A swarm peer's address and host are where it is; a web seed has none.
    #[test]
    fn a_swarm_peer_is_at_its_address_and_a_web_seed_at_none() {
        let addr: SocketAddr = "[2001:db8::1]:6881".parse().unwrap();
        assert_eq!(PeerHandle::from(addr).addr(), Some(addr));
        assert_eq!(PeerHandle::from(addr).ip(), Some(addr.ip()));
        assert_eq!(PeerHandle::WebSeed(0).ip(), None);
    }

    #[test]
    fn a_handle_reads_as_what_it_is() {
        let addr: SocketAddr = "1.2.3.4:6881".parse().unwrap();
        assert_eq!(PeerHandle::from(addr).snapshot_key(), addr.to_string());
        assert_eq!(
            PeerHandle::Rtc(addr.into()).snapshot_key(),
            format!("rtc peer {addr}")
        );
        for peer in [PeerHandle::from(addr), PeerHandle::Rtc(addr.into())] {
            let label = peer.to_string();
            assert!(!label.contains("1.2.3.4"));
            assert_eq!(format!("{peer:?}"), label);
            assert_eq!(peer.addr(), Some(addr));
        }
        assert_eq!(PeerHandle::WebSeed(2).to_string(), "web seed 2");
        assert_eq!(format!("{:?}", PeerHandle::WebSeed(2)), "web seed 2");
        assert_eq!(
            PeerHandle::I2p(BookKey::new(5, 0)).to_string(),
            "i2p peer 5.0"
        );
        assert!(
            PeerHandle::Rtc(addr.into())
                .to_string()
                .starts_with("rtc peer ")
        );
    }
}
