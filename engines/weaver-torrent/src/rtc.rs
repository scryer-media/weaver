// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A route delivers an open data channel, regardless of which peer offered it.
//! No connection to a peer can be made by dialling its ICE address.

use std::sync::Arc;

#[cfg(test)]
use crate::webtorrent::Signalling;
use crate::{
    core::hash_id::Id20,
    listen::PeerAcceptor,
    webtorrent::{LocalOffer, Remote, TrackerAccess},
};
use futures::future::BoxFuture;
use url::Url;
use weaver_webrtc::sdp::Description;

/// The session slot moves to the listener. The torrent permit travels
/// further, through the greeting into the live peer task. Weak owners
/// prevent an in-flight setup admitting into a later run of the same hash.
pub(crate) struct Reservation {
    pub slot: Option<crate::connection_slots::ConnectionSlot>,
    pub target: ReservedFor,
}

pub(crate) enum ReservedFor {
    Live(
        std::sync::Weak<crate::torrent_state::TorrentStateLive>,
        tokio::sync::OwnedSemaphorePermit,
    ),
    Fetch(std::sync::Weak<crate::session::FetchingMagnet>),
}

pub(crate) struct Offer {
    pub hash: Id20,
    pub ours: bool,
    pub reservation: Box<Reservation>,
    /// Set once this channel passes the session's BitTorrent greeting checks.
    pub checked: Arc<std::sync::atomic::AtomicBool>,
}

/// Signalling carries the torrent hash, candidates and ICE credentials.
/// Only literal loopback can qualify without operator consent. The tracker
/// address and redirect checks still apply to every destination.
pub(crate) fn plaintext_allowed(host: Option<&str>) -> bool {
    static REMOTE: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| {
        std::env::var_os("WEAVER_ALLOW_PLAINTEXT_WS").is_some_and(|v| v == "1")
    });
    *REMOTE
        || host.is_some_and(|host| {
            host.trim_start_matches('[')
                .trim_end_matches(']')
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.to_canonical().is_loopback())
        })
}

/// Why a WebSocket tracker, and WebRTC with it, is not used by a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unavailable {
    /// The torrent moved to another route.
    #[error("torrent moved to another route")]
    Moved,
    /// WebRTC is turned off.
    #[error("WebRTC disabled")]
    Disabled,
    /// A plaintext `ws://` tracker, while those are not allowed.
    #[error("Plaintext WebSocket disabled. Use wss:// or set WEAVER_ALLOW_PLAINTEXT_WS=1")]
    Plaintext,
    /// The WebRTC certificate could not be created.
    #[error("WebRTC certificate creation failed")]
    Identity,
    /// The route has no UDP socket yet.
    #[error("waiting for a UDP socket on this route")]
    NoUdp,
    /// The route does not carry UDP.
    #[error("route does not carry UDP")]
    NoDatagrams,
    /// An SSL torrent, which cannot use WebRTC.
    #[error("SSL torrent cannot use WebRTC")]
    Ssl,
    /// An I2P torrent, which cannot use WebRTC.
    #[error("I2P torrent cannot use WebRTC")]
    I2p,
}

pub(crate) type Access = Result<Arc<dyn RtcEndpoint>, Unavailable>;

pub(crate) trait RtcEndpoint: PeerAcceptor {
    fn prepare(&self, hash: Id20, peer: Id20) -> BoxFuture<'_, Result<(), Unavailable>>;
    fn permits(&self, hash: Id20, peer: Id20) -> bool;
    fn trackers(&self) -> TrackerAccess<'_>;
    fn offers(&self, hash: Id20, tracker: &Url, count: usize) -> anyhow::Result<Vec<LocalOffer>>;
    fn receive_offer<'a>(
        &'a self,
        hash: Id20,
        tracker: &'a Url,
        offer: Remote,
    ) -> BoxFuture<'a, Option<Description>>;
    fn answered(&self, hash: Id20, tracker: &Url, answer: Remote) -> bool;
    fn metrics(&self) -> Vec<(crate::session_stats::webrtc::WebRtcMetric, u64)>;
    #[cfg(test)]
    fn signalling(&self) -> &Signalling;
    /// Take places in the accept queue, as many as are free up to `places`.
    #[cfg(test)]
    fn hold_accept(
        &self,
        _places: usize,
    ) -> Vec<tokio::sync::mpsc::OwnedPermit<crate::stream_connect::Link>> {
        unimplemented!("only a route driver has an accept queue")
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
    fn wait_for_udp(&self) -> BoxFuture<'_, ()>;
    /// Changes to either family invalidate candidates from the old mapping.
    fn watch_udp(&self, mappings: crate::tracker::ListenPort);
    /// End an ordinary run while the route can still carry a closing exchange.
    fn finish(&self, hash: Id20);
    /// Revoke every pending offer and channel for this hash on the route.
    fn end(&self, hash: Id20);
}

#[cfg(test)]
mod fixture;
#[cfg(test)]
pub(crate) use fixture::Fixture;

#[cfg(test)]
mod interop;
#[cfg(test)]
mod tests;
