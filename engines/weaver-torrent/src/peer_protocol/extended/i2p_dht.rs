// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The i2p_dht extension message: where the sender's I2P DHT node takes
//! queries, its query port and the raw port after it (i2psnark
//! `ExtensionHandler.sendDHT` and `handleDHT`, ExtensionHandler.java:388-456;
//! i2pd `SendDHTPortAdvertisement` and `HandleI2PDHTExtension`,
//! Torrents.cpp:2866-2918). Both write `{port, rport}`, keys sorted.

use std::io::Write;

use crate::i2p::dht::id::QueryPort;

/// The longest message read; a longer one says nothing. Both references
/// write about 30 bytes.
pub const MAX_I2P_DHT_LEN: usize = 128;

/// The ports a peer's node takes queries and raw datagrams at.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct I2pDhtPorts {
    port: Option<i64>,
    rport: Option<i64>,
}

impl I2pDhtPorts {
    /// Ours: `port`, and the port after it.
    pub(crate) fn ours(port: QueryPort) -> Self {
        Self {
            port: Some(i64::from(port.get())),
            rport: Some(i64::from(port.reply())),
        }
    }

    /// The query port the peer named, when it names one whose raw port is
    /// the one after it, as i2psnark takes it (`PeerCoordinator.gotPort`,
    /// PeerCoordinator.java:1712-1716). i2pd reads `port` alone
    /// (Torrents.cpp:2868-2884); a node's raw port is the one after its
    /// query port everywhere, so a message naming another says nothing.
    pub(crate) fn query_port(&self) -> Option<QueryPort> {
        let port = QueryPort::new(u16::try_from(self.port?).ok()?)?;
        (self.rport? == i64::from(port.reply())).then_some(port)
    }

    /// Reads a message: a dictionary whose `port` and `rport` are
    /// integers. Anything else names no port, and is not an error: neither
    /// reference closes a connection over it (ExtensionHandler.java:402-406).
    pub fn read(buf: &[u8]) -> Self {
        #[derive(serde_derive::Deserialize)]
        struct Wire {
            #[serde(default, deserialize_with = "super::handshake::lenient")]
            port: Option<i64>,
            #[serde(default, deserialize_with = "super::handshake::lenient")]
            rport: Option<i64>,
        }
        if buf.len() > MAX_I2P_DHT_LEN {
            return Self::default();
        }
        match crate::bencode::from_bytes::<Wire>(buf) {
            Ok(wire) => Self {
                port: wire.port,
                rport: wire.rport,
            },
            Err(_) => Self::default(),
        }
    }

    /// Writes it as both references write it: `port`, then `rport`.
    pub fn write(&self, out: &mut impl Write) -> std::io::Result<()> {
        out.write_all(b"d")?;
        for (key, value) in [(&b"port"[..], self.port), (b"rport", self.rport)] {
            if let Some(value) = value {
                write!(out, "{}:", key.len())?;
                out.write_all(key)?;
                write!(out, "i{value}e")?;
            }
        }
        out.write_all(b"e")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written(ports: I2pDhtPorts) -> Vec<u8> {
        let mut out = Vec::new();
        ports.write(&mut out).unwrap();
        out
    }

    // i2psnark's TreeMap and i2pd's CreateDictionary both write port, then
    // rport (ExtensionHandler.java:441-443; Torrents.cpp:2917).
    #[test]
    fn ours_is_written_as_both_references_write_it() {
        let ours = I2pDhtPorts::ours(QueryPort::new(7000).unwrap());
        assert_eq!(written(ours), b"d4:porti7000e5:rporti7001ee");
        assert_eq!(I2pDhtPorts::read(&written(ours)), ours);
    }

    #[test]
    fn a_port_is_taken_only_with_its_raw_port_after_it() {
        let read = |body: &[u8]| I2pDhtPorts::read(body).query_port().map(QueryPort::get);
        assert_eq!(read(b"d4:porti7000e5:rporti7001ee"), Some(7000));
        // Unsorted, with a key of its own: still read.
        assert_eq!(read(b"d5:rporti7001e1:xi0e4:porti7000ee"), Some(7000));
        assert_eq!(read(b"d4:porti7000e5:rporti7002ee"), None);
        assert_eq!(read(b"d4:porti7000ee"), None);
        assert_eq!(read(b"d4:porti0e5:rporti1ee"), None);
        assert_eq!(read(b"d4:porti65535e5:rporti65536ee"), None);
        assert_eq!(read(b"d4:porti-1e5:rporti0ee"), None);
        assert_eq!(read(b"d4:port4:70005:rporti7001ee"), None);
        assert_eq!(read(b"li7000ee"), None);
        assert_eq!(read(b"not bencode"), None);
        let mut long = b"d4:porti7000e5:rporti7001e1:y".to_vec();
        long.extend(format!("{}:", MAX_I2P_DHT_LEN).as_bytes());
        long.extend([b'a'; MAX_I2P_DHT_LEN]);
        long.push(b'e');
        assert_eq!(read(&long), None);
    }
}
