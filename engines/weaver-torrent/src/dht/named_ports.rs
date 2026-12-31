// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The DHT nodes a connection's peer named (BEP 5 PORT).

/// The most ports a peer may name on one connection and have pinged. A
/// client runs one node and names it once a connection (libtorrent
/// `bt_peer_connection::write_dht_port`, sent at the handshake only), so one
/// is what a peer needs; the rest leave room for a node that moved while the
/// connection stood. A peer that names more is heard no further.
pub(crate) const DHT_PORTS_PER_PEER: usize = 4;

/// The ports the peer named so far.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NamedDhtPorts([Option<u16>; DHT_PORTS_PER_PEER]);

impl NamedDhtPorts {
    /// The peer named its node at `port`. Whether that is news: a port not
    /// named on the connection before, while there is room to remember it.
    pub(crate) fn news(&mut self, port: u16) -> bool {
        for named in &mut self.0 {
            match named {
                Some(named) if *named == port => return false,
                Some(_) => {}
                None => {
                    *named = Some(port);
                    return true;
                }
            }
        }
        false
    }
}
