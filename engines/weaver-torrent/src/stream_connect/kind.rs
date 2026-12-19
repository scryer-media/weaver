// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What carries a peer connection, and every name it goes by: one table,
//! which logs, serde, metrics labels, the swarm counts, GraphQL and the
//! qBittorrent facade read instead of a match of their own.

use std::net::SocketAddr;
use std::time::Duration;

use serde::{Serialize, Serializer};
use tracing::debug_span;

/// What carries a peer connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConnectionKind {
    Tcp,
    Utp,
    /// A stream of the I2P router's session, to an I2P destination.
    I2p,
    /// A WebRTC data channel; no transport makes one yet, so it is in no
    /// count, metric or listing ([`ConnectionKind::ALL`]).
    Rtc,
}

/// Every name a connection kind goes by.
#[derive(Debug, PartialEq, Eq)]
pub struct Names {
    /// Lower case, stable: serde, metrics labels and the swarm counts.
    pub key: &'static str,
    /// In logs and errors, as `Display` writes it.
    pub display: &'static str,
    /// The qBittorrent facade's `connection` (qBittorrent
    /// `PeerInfo::connectionType`).
    pub qbit_connection: &'static str,
    /// The qBittorrent facade's flag letter, when the kind has one; its
    /// meaning is `qbit_connection`.
    pub qbit_flag: Option<char>,
    /// Its attempt's error in a dial whose every attempt failed, as
    /// `error connecting: TCP=… uTP=…` writes it.
    pub dial_error: &'static str,
}

/// What a connection guarantees and how the peer model treats it, read in
/// place of asking which kind it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capabilities {
    /// A new connection to the peer can be opened from its address alone.
    /// The peer index is the intended reader; nothing reads it yet.
    pub dialable: bool,
    /// A peer connected to us from the port it listens on: uTP runs over the
    /// peer's listening UDP socket, while TCP connects from an ephemeral
    /// port.
    pub source_port_is_listen_port: bool,
    /// The transport already encrypts and authenticates the bytes, so an
    /// outgoing connection puts no MSE guard over them; the incoming guard
    /// does not read it yet.
    pub encrypted: bool,
    /// The PEX flag (BEP 11) our messages give a peer connected over it; 0
    /// when it has none.
    pub pex_flag: u8,
    /// It runs over IP, between two addresses: its peer has an address, a
    /// family the connect counts are kept by, and may be reached over uTP.
    pub over_ip: bool,
    /// The read timeout of a connection over it is the configured one times
    /// this (libtorrent 2.0 `peer_connection::timeout` quadruples it for an
    /// I2P peer, src/peer_connection.cpp:261-264).
    pub timeout_factor: u32,
    /// The handshake timeout of a connection over it is the configured one
    /// times this (libtorrent 2.0 `peer_connection::second_tick` and
    /// `session_impl::on_tick`, src/peer_connection.cpp:4978-4979 and
    /// src/session_impl.cpp:3613, quadruple it on an I2P socket).
    pub handshake_factor: u32,
    /// What an outgoing connect over it may take beyond the configured
    /// connect timeout (libtorrent 2.0 adds 20 seconds on an I2P socket,
    /// src/peer_connection.cpp:4936-4938).
    pub connect_extra: Duration,
    /// Our extension handshake tells the peer the address we see it at
    /// (`yourip`); libtorrent 2.0 sends none on an I2P socket
    /// (src/bt_peer_connection.cpp:2455-2459).
    pub sends_yourip: bool,
    /// Where the encryption policy lets either handshake go first, an
    /// outgoing connection over it tries the plain one first, and the
    /// encrypted one only after a plain one failed. libtorrent 2.0 tries
    /// either by `torrent_peer::pe_support` over every socket but SSL
    /// (src/bt_peer_connection.cpp:217-222); Weaver tries plain first over
    /// a transport that already encrypts end to end and hides the peer.
    pub plain_first: bool,
}

/// One `T` for each connection kind, indexed by kind: a kind added to the
/// table adds its entry here with no site of its own.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ByKind<T>([T; ConnectionKind::COUNT]);

impl Capabilities {
    /// The read timeout of a connection over it, `configured` being the
    /// session's.
    pub fn peer_timeout(&self, configured: Duration) -> Duration {
        configured * self.timeout_factor
    }

    /// Its handshake timeout, `configured` being the session's.
    pub fn handshake_timeout(&self, configured: Duration) -> Duration {
        configured * self.handshake_factor
    }

    /// Its connect timeout, `configured` being the session's.
    pub fn connect_timeout(&self, configured: Duration) -> Duration {
        configured + self.connect_extra
    }
}

impl<T> ByKind<T> {
    /// Each kind of [`ConnectionKind::ALL`] with its entry, in the table's
    /// order.
    pub fn iter(&self) -> impl Iterator<Item = (ConnectionKind, &T)> {
        ConnectionKind::ALL.iter().copied().zip(&self.0)
    }
}

impl<T> std::ops::Index<ConnectionKind> for ByKind<T> {
    type Output = T;

    fn index(&self, kind: ConnectionKind) -> &T {
        &self.0[kind as usize]
    }
}

impl<T> std::ops::IndexMut<ConnectionKind> for ByKind<T> {
    fn index_mut(&mut self, kind: ConnectionKind) -> &mut T {
        &mut self.0[kind as usize]
    }
}

// The span a listener's accept task runs in: its parent, the listener's
// address, and whether it is the SSL listener.
type ListenSpan = fn(Option<tracing::Id>, SocketAddr, bool) -> tracing::Span;

// The target a listener's span has had since the session opened it, which
// log filters name.
const LISTEN_TARGET: &str = "weaver_torrent::session";

// One row of the table.
struct Row {
    names: Names,
    capabilities: Capabilities,
    // The name of a listener's accept task, and its span, which takes the
    // same name.
    listen_task: &'static str,
    listen_span: ListenSpan,
}

const TCP: Row = Row {
    names: Names {
        key: "tcp",
        display: "tcp",
        qbit_connection: "BT",
        qbit_flag: None,
        dial_error: "TCP",
    },
    capabilities: IP,
    listen_task: "tcp_listen",
    listen_span: |parent, addr, tls| debug_span!(target: LISTEN_TARGET, parent: parent, "tcp_listen", ?addr, tls),
};

const UTP: Row = Row {
    names: Names {
        key: "utp",
        display: "uTP",
        qbit_connection: "μTP",
        qbit_flag: Some('P'),
        dial_error: "uTP",
    },
    capabilities: Capabilities {
        source_port_is_listen_port: true,
        pex_flag: crate::peer_protocol::extended::ut_pex::PEX_UTP,
        ..IP
    },
    listen_task: "utp_listen",
    listen_span: |parent, addr, tls| debug_span!(target: LISTEN_TARGET, parent: parent, "utp_listen", ?addr, tls),
};

// What a link over IP is: TCP's, and uTP's but for its own.
const IP: Capabilities = Capabilities {
    dialable: true,
    source_port_is_listen_port: false,
    encrypted: false,
    pex_flag: 0,
    over_ip: true,
    timeout_factor: 1,
    handshake_factor: 1,
    connect_extra: Duration::ZERO,
    sends_yourip: true,
    plain_first: false,
};

// An I2P stream is reached by destination, not address. The stream is
// encrypted end to end by I2P, so a connection we make over it sends the
// plain handshake under every policy: i2psnark speaks no MSE and bans the
// destination whose first bytes are not the BitTorrent protocol string.
// An encrypted handshake a peer opens with is still accepted.
const I2P: Row = Row {
    names: Names {
        key: "i2p",
        display: "I2P",
        qbit_connection: "BT",
        qbit_flag: None,
        dial_error: "I2P",
    },
    capabilities: Capabilities {
        dialable: false,
        source_port_is_listen_port: false,
        encrypted: true,
        pex_flag: 0,
        over_ip: false,
        timeout_factor: 4,
        handshake_factor: 4,
        // The lookup may take its whole bound before the stream opens in
        // the configured connect time.
        connect_extra: weaver_i2p_proto::session::LOOKUP_BOUND,
        sends_yourip: false,
        plain_first: false,
    },
    listen_task: "i2p_listen",
    listen_span: |parent, _addr, tls| debug_span!(target: LISTEN_TARGET, parent: parent, "i2p_listen", tls),
};

// A data channel is encrypted by DTLS, so it takes no MSE.
const RTC: Row = Row {
    names: Names {
        key: "rtc",
        display: "WebRTC",
        qbit_connection: "BT",
        qbit_flag: None,
        dial_error: "WebRTC",
    },
    capabilities: Capabilities {
        dialable: false,
        source_port_is_listen_port: false,
        encrypted: true,
        pex_flag: 0,
        over_ip: false,
        timeout_factor: 1,
        handshake_factor: 1,
        connect_extra: Duration::ZERO,
        sends_yourip: false,
        plain_first: false,
    },
    listen_task: "rtc_listen",
    listen_span: |parent, addr, tls| debug_span!(target: LISTEN_TARGET, parent: parent, "rtc_listen", ?addr, tls),
};

impl ConnectionKind {
    /// Every one a link can be of, in the order their counts are indexed:
    /// what counts, metrics and listings name. [`Self::Rtc`] is not among
    /// them while no transport makes one, so it adds no series that can
    /// only read zero.
    pub const ALL: &'static [Self] = &[Self::Tcp, Self::Utp, Self::I2p];
    /// How many there are, [`Self::Rtc`] too: the length of a table indexed
    /// by kind, so that indexing by any kind is in bounds.
    pub const COUNT: usize = Self::Rtc as usize + 1;
    /// Every one, by index: `kind as usize` reads back as `kind`.
    pub const EVERY: [Self; Self::COUNT] = [Self::Tcp, Self::Utp, Self::I2p, Self::Rtc];

    const fn row(self) -> &'static Row {
        match self {
            Self::Tcp => &TCP,
            Self::Utp => &UTP,
            Self::I2p => &I2P,
            Self::Rtc => &RTC,
        }
    }

    pub const fn names(self) -> &'static Names {
        &self.row().names
    }

    pub const fn capabilities(self) -> &'static Capabilities {
        &self.row().capabilities
    }

    /// The name of a listener's accept task over this kind.
    pub(crate) const fn listen_task(self) -> &'static str {
        self.row().listen_task
    }

    /// The span of a listener's accept task over this kind, under `parent`,
    /// for the listener on `addr`, the SSL one when `tls`.
    pub(crate) fn listen_span(
        self,
        parent: Option<tracing::Id>,
        addr: SocketAddr,
        tls: bool,
    ) -> tracing::Span {
        (self.row().listen_span)(parent, addr, tls)
    }

    /// The name metrics and the swarm counts read it under.
    pub const fn as_str(self) -> &'static str {
        self.names().key
    }
}

impl std::fmt::Display for ConnectionKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.names().display)
    }
}

impl Serialize for ConnectionKind {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_unit_variant("ConnectionKind", *self as u32, self.names().key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Every name of every kind is the string each site wrote before the
    // table, and the kinds index their counts in order.
    #[test]
    fn every_name_is_the_one_each_site_wrote() {
        let table: Vec<_> = ConnectionKind::ALL
            .iter()
            .map(|&kind| {
                let names = kind.names();
                (
                    kind as usize,
                    kind.to_string(),
                    serde_json::to_string(&kind).unwrap(),
                    kind.as_str(),
                    names.qbit_connection,
                    names.qbit_flag,
                )
            })
            .collect();
        assert_eq!(
            table,
            [
                (0, "tcp".to_owned(), "\"tcp\"".to_owned(), "tcp", "BT", None),
                (
                    1,
                    "uTP".to_owned(),
                    "\"utp\"".to_owned(),
                    "utp",
                    "μTP",
                    Some('P')
                ),
                (2, "I2P".to_owned(), "\"i2p\"".to_owned(), "i2p", "BT", None),
            ]
        );
        assert_eq!(ConnectionKind::COUNT, 4);
        assert_eq!(ConnectionKind::ALL.len(), 3);
        assert!(!ConnectionKind::ALL.contains(&ConnectionKind::Rtc));
        // A kind outside the listings still has its entry.
        let mut by_kind = ByKind::<u8>::default();
        by_kind[ConnectionKind::Rtc] = 1;
        assert_eq!(by_kind.iter().map(|(_, n)| *n).sum::<u8>(), 0);
        assert_eq!(
            serde_json::to_string(&Some(ConnectionKind::Utp)).unwrap(),
            "\"utp\""
        );
    }

    // A listener's span keeps the name and target it had when the session
    // made it, so log filters see no change; a failed dial names each kind
    // as `error connecting: TCP=… uTP=…` did.
    #[test]
    fn listen_spans_keep_the_sessions_target_and_dial_errors_their_labels() {
        let capture = crate::tests::test_util::LogLines::default().capture();
        let spans: Vec<_> = ConnectionKind::ALL
            .iter()
            .map(|kind| {
                let span = kind.listen_span(None, ([127, 0, 0, 1], 6881).into(), false);
                let meta = span.metadata().unwrap();
                (meta.name(), meta.target())
            })
            .collect();
        drop(capture);
        assert_eq!(
            spans,
            [
                ("tcp_listen", "weaver_torrent::session"),
                ("utp_listen", "weaver_torrent::session"),
                ("i2p_listen", "weaver_torrent::session"),
            ]
        );
        let labels: Vec<_> = ConnectionKind::ALL
            .iter()
            .map(|kind| kind.names().dial_error)
            .collect();
        assert_eq!(labels, ["TCP", "uTP", "I2P"]);
    }

    // TCP and uTP may be dialed from an address alone, run over IP, and are
    // encrypted by no transport of their own; only uTP connects from its
    // listening port and earns the uTP PEX flag. An I2P link has no address,
    // takes the encryption policy as TCP does but tries the plain handshake
    // first where the policy leaves the choice open, and is given four times
    // the time and 20 more seconds to connect; a WebRTC link is encrypted by
    // its transport.
    #[test]
    fn each_kinds_capabilities() {
        let caps: Vec<_> = [
            ConnectionKind::Tcp,
            ConnectionKind::Utp,
            ConnectionKind::I2p,
            ConnectionKind::Rtc,
        ]
        .iter()
        .map(|kind| *kind.capabilities())
        .collect();
        let pex_utp = crate::peer_protocol::extended::ut_pex::PEX_UTP;
        let ip = Capabilities {
            dialable: true,
            source_port_is_listen_port: false,
            encrypted: false,
            pex_flag: 0,
            over_ip: true,
            timeout_factor: 1,
            handshake_factor: 1,
            connect_extra: Duration::ZERO,
            sends_yourip: true,
            plain_first: false,
        };
        let hostless = Capabilities {
            dialable: false,
            over_ip: false,
            sends_yourip: false,
            ..ip
        };
        assert_eq!(
            caps,
            [
                ip,
                Capabilities {
                    source_port_is_listen_port: true,
                    pex_flag: pex_utp,
                    ..ip
                },
                Capabilities {
                    timeout_factor: 4,
                    handshake_factor: 4,
                    connect_extra: weaver_i2p_proto::session::LOOKUP_BOUND,
                    encrypted: true,
                    ..hostless
                },
                Capabilities {
                    encrypted: true,
                    ..hostless
                },
            ]
        );
    }
}
