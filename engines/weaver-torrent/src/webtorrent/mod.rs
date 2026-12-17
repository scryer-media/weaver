//! WebTorrent: peers reached over WebRTC data channels, signalled through a
//! WebSocket tracker. Nothing here reaches the network yet: [`WebTorrent`]
//! dials no peer, takes no connection and adds nothing to an announce, and
//! no session builds one.
//!
//! The seams it fills are already in place: a peer without an address is a
//! [`PeerHandle::Rtc`] of the session's peer book
//! ([`crate::peer_book::Endpoint::Rtc`]), a transport dials and accepts by
//! handle ([`PeerTransport`]), a tracker's answer names peers of a kind
//! ([`crate::tracker::TrackerPeer::Rtc`]), a transport adds to an announce
//! through one hook ([`AnnounceContribution`]), and a torrent's row of the
//! networks table ([`crate::session::Networks`]) says which kinds it holds.
//!
//! The real implementation adds, in this order:
//!
//! 1. The WebSocket tracker protocol (`ws`, `wss`): a row of
//!    [`crate::tracker::TrackerProtocols`] beside `http`, `https` and `udp`,
//!    speaking the JSON announce over one WebSocket per tracker, dialled on
//!    the torrent's route. Until it is there, `SupportedTracker::new` drops
//!    a `ws` or `wss` tracker and it is never announced to.
//! 2. Offer and answer signalling through the announce hook: an
//!    [`AnnounceContribution`] that adds this transport's SDP offers to an
//!    announce, and the `RtcSignal` of [`crate::tracker::TrackerPeer::Rtc`],
//!    uninhabited now, carrying the offers and answers a tracker relays, made a [`PeerHandle::Rtc`] where the
//!    tracker's other peers are made handles.
//! 3. A data-channel link: each opened channel a [`Link`] whose `peer` is
//!    its [`PeerHandle::Rtc`], dialled by [`PeerTransport::dial`] and handed
//!    to the session's accept task as an incoming link, as the I2P
//!    transport's are ([`crate::i2p`]): its connector slot is
//!    `StreamConnector::transport(ConnectionKind::Rtc)`, its accepts a
//!    [`crate::listen::Accept`] of kind `Rtc` spawned beside the listeners,
//!    and its `ConnectionKind::Rtc` row of the kind table already says how a
//!    link of the kind is timed and encrypted.
//! 4. ICE candidates limited to the torrent's saved route: the local
//!    candidates gathered only from the route's leg, and no STUN or TURN
//!    server but one the route reaches, so no host address leaks into an
//!    offer.
//! 5. A row of the networks table holding both [`Network::Ip`] and
//!    [`Network::Rtc`] peers, for a torrent the operator puts on
//!    WebTorrent; no row holds an RTC peer until then.
//!
//! [`Network::Ip`]: crate::peer_handle::Network::Ip
//! [`Network::Rtc`]: crate::peer_handle::Network::Rtc

use crate::Result;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use url::Url;

use crate::peer_handle::PeerHandle;
use crate::stream_connect::{Link, PeerTransport, Tally, Transports};
use crate::tracker::{AnnounceArgs, AnnounceContribution};

/// The WebTorrent transport, inert: it reaches no peer, takes no
/// connection, and adds nothing to an announce.
#[derive(Debug, Default)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "no session builds the WebTorrent transport yet")
)]
pub(crate) struct WebTorrent;

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "no session builds the WebTorrent transport yet")
)]
impl WebTorrent {
    /// The links peers opened to it: none.
    pub(crate) fn incoming(&self) -> BoxStream<'static, Link> {
        Box::pin(futures::stream::empty())
    }
}

impl PeerTransport for WebTorrent {
    fn may_dial(&self, _to: PeerHandle, _transports: Transports) -> bool {
        false
    }

    fn ready(&self) -> bool {
        false
    }

    fn room(&self) -> bool {
        false
    }

    fn dial<'a>(
        &'a self,
        _to: PeerHandle,
        _tally: Tally<'a>,
    ) -> BoxFuture<'a, Result<Option<Link>>> {
        Box::pin(async { Ok(None) })
    }
}

impl AnnounceContribution for WebTorrent {
    fn http_args(&self, _tracker: &Url, _args: &mut AnnounceArgs<'_>) {}
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use futures::StreamExt;

    use super::WebTorrent;
    use crate::peer_handle::PeerHandle;
    use crate::stream_connect::{PeerTransport, SingleStatAtomic, Tally, Transports};
    use crate::tracker::{AnnounceContributions, AnnounceShape};

    #[tokio::test]
    async fn it_dials_no_peer_takes_no_link_and_adds_nothing_to_an_announce() {
        let web = WebTorrent;
        let addr: SocketAddr = "192.0.2.1:6881".parse().unwrap();
        let handles = [
            PeerHandle::from(addr),
            PeerHandle::WebSeed(0),
            PeerHandle::I2p(crate::peer_handle::BookKey::new(0, 0)),
            PeerHandle::Rtc(crate::peer_handle::BookKey::new(0, 0)),
        ];
        let transports = [
            Transports::Any,
            Transports::UtpFailed,
            Transports::UtpConfirmed,
            Transports::Utp,
        ];
        for to in handles {
            for via in transports {
                assert!(!web.may_dial(to, via), "{to} {via:?}");
            }
            let stat = SingleStatAtomic::default();
            let expired = AtomicBool::new(false);
            assert!(
                web.dial(to, Tally::new(&stat, &expired))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(stat.snapshot().attempts, 0);
        }
        assert!(web.incoming().next().await.is_none());

        let url: url::Url = "http://tracker.test/announce".parse().unwrap();
        let mut query = "info_hash=%01&port=6881".to_owned();
        AnnounceContributions::new(vec![Arc::new(WebTorrent)]).http_query(
            &url,
            &AnnounceShape::WEAVER,
            &mut query,
        );
        assert_eq!(query, "info_hash=%01&port=6881");
    }
}
