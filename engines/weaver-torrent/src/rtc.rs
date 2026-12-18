// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A route delivers an open data channel, regardless of which peer offered it.
//! No connection to a peer can be made by dialling its ICE address.

use std::sync::Arc;

use crate::{core::hash_id::Id20, listen::PeerAcceptor, webtorrent::Signalling};

#[derive(Debug)]
pub(crate) struct Offer {
    pub hash: Id20,
    pub ours: bool,
    /// Set once this channel passes the session's BitTorrent greeting checks.
    pub checked: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum Unavailable {
    #[error("torrent moved to another route")]
    Moved,
    #[error("WebRTC disabled")]
    Disabled,
    #[error("waiting for a UDP socket on this route")]
    NoUdp,
    #[error("SSL torrent cannot use WebRTC")]
    Ssl,
    #[error("I2P torrent cannot use WebRTC")]
    I2p,
}

pub(crate) type Access = Result<Arc<dyn RtcEndpoint>, Unavailable>;

pub(crate) trait RtcEndpoint: PeerAcceptor {
    fn prepare(
        &self,
        _hash: Id20,
        _peer: Id20,
    ) -> futures::future::BoxFuture<'_, Result<(), Unavailable>> {
        Box::pin(async { Ok(()) })
    }
    fn permits(&self, _hash: Id20, _peer: Id20) -> bool {
        true
    }
    fn receive_offer<'a>(
        &'a self,
        hash: Id20,
        tracker: &'a url::Url,
        offer: crate::webtorrent::Remote,
    ) -> futures::future::BoxFuture<'a, Option<weaver_webrtc::sdp::Description>> {
        Box::pin(async move { self.offered(hash, tracker, offer) })
    }
    /// None for a route without UDP, zero when every slot is in use.
    fn capacity(&self) -> Option<usize>;
    /// A full endpoint can still announce and answer tracker events.
    fn ready(&self) -> Result<usize, Unavailable> {
        self.capacity().ok_or(Unavailable::NoUdp)
    }
    /// A route that can regain UDP waits on its socket state here. Check
    /// the current state when subscribing so a recovery cannot be missed.
    /// A fixed route without UDP has no change to wait for.
    fn wait_for_udp(&self) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn signalling(&self) -> &Signalling;
    fn metrics(&self) -> Vec<(&'static str, u64)> {
        Vec::new()
    }

    fn offers(
        &self,
        hash: Id20,
        tracker: &url::Url,
        cert: &weaver_webrtc::dtls::Identity,
        count: usize,
    ) -> anyhow::Result<Vec<crate::webtorrent::LocalOffer>> {
        self.signalling().offers(hash, tracker, cert, count)
    }

    /// An endpoint with no accepting driver declines an incoming offer.
    fn offered(
        &self,
        _hash: Id20,
        _tracker: &url::Url,
        _offer: crate::webtorrent::Remote,
    ) -> Option<weaver_webrtc::sdp::Description> {
        None
    }

    fn answered(&self, hash: Id20, tracker: &url::Url, answer: crate::webtorrent::Remote) -> bool {
        // Until a driver takes the pair, consume a matching answer once.
        self.signalling().take(hash, tracker, answer.id).is_some()
    }
    /// Changes to either family invalidate candidates from the old mapping.
    fn watch_udp(&self, mappings: crate::tracker::ListenPort);
    /// End an ordinary run while the route can still carry a closing exchange.
    fn finish(&self, hash: Id20) {
        self.end(hash);
    }
    /// Revoke every pending offer and channel for this hash on the route.
    fn end(&self, hash: Id20) {
        self.signalling().end(hash, None);
    }
}

#[cfg(test)]
mod interop;
#[cfg(test)]
mod tests;
