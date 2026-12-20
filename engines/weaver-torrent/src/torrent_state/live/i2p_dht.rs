// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The i2p_dht extension on a public torrent's I2P links: each side tells
//! the other where its DHT node takes queries, and each asks the node the
//! other named (i2psnark `PeerCoordinator.sendDHT` and `gotPort`,
//! PeerCoordinator.java:1580-1585,1634-1647,1712-1716; i2pd
//! `SendDHTPortAdvertisement` and `HandleI2PDHTExtension`,
//! Torrents.cpp:2692-2693,2866-2918). A private torrent neither names the
//! extension nor reads it, so its peers never become nodes.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tracing::trace;

use crate::i2p::dht::lookups::I2pDht;
use crate::peer_connection::WriterRequest;
use crate::peer_handle::Network;
use crate::peer_protocol::Message;
use crate::peer_protocol::extended::ExtendedMessage;
use crate::peer_protocol::extended::i2p_dht::I2pDhtPorts;

use super::{PeerHandler, TorrentStateLive};

impl TorrentStateLive {
    /// The leg's DHT, while the torrent looks on it: a public torrent on
    /// I2P, not added without the DHT, on a leg that carries one.
    pub(super) fn i2p_dht(&self) -> Option<&Arc<I2pDht>> {
        let networks = crate::session::Networks::of(
            self.metadata.info.info().private,
            self.shared.options.i2p.is_set(),
        );
        if !networks.speaks_i2p_dht(self.shared.options.disable_dht) {
            return None;
        }
        let dht = self.shared.connector.i2p()?.dht();
        dht.carries().then_some(dht)
    }
}

impl PeerHandler {
    /// The leg's DHT, on an I2P link of a torrent that looks on it.
    pub(super) fn i2p_dht(&self) -> Option<&Arc<I2pDht>> {
        match self.addr.network() {
            Some(Network::I2p) => self.state.i2p_dht(),
            Some(Network::Ip | Network::Rtc) | None => None,
        }
    }

    /// The peer named i2p_dht in its handshake: it is told where our node
    /// takes queries, once a connection, while the node runs.
    pub(super) fn send_i2p_dht_port(&self) {
        let Some(node) = self.i2p_dht().and_then(|dht| dht.running()) else {
            return;
        };
        if !self.sent_i2p_dht_port.swap(true, Ordering::Relaxed) {
            let ports = I2pDhtPorts::ours(node.port());
            let _ = self.tx.send(WriterRequest::Message(Message::Extended(
                ExtendedMessage::I2pDht(ports),
            )));
        }
    }

    /// The peer named its node: ours pings it, and enters it once a reply
    /// comes whose id binds the peer's destination and that port. Once a
    /// connection: a peer that names its node again is not asked again.
    pub(super) fn on_i2p_dht_message(&self, ports: &I2pDhtPorts) {
        let Some(dht) = self.i2p_dht() else {
            trace!("ignoring an i2p_dht message from {}", self.addr);
            return;
        };
        let Some(port) = ports.query_port() else {
            return;
        };
        if self.heard_i2p_dht.swap(true, Ordering::Relaxed) {
            return;
        }
        let Some(node) = dht.running() else {
            return;
        };
        let hash = self
            .state
            .shared
            .connector
            .i2p()
            .and_then(|i2p| i2p.hash_of(self.addr));
        if let Some(hash) = hash {
            node.ping(hash, port);
        }
    }
}
