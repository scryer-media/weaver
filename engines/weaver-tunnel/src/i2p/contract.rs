// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What every `I2pLeg` must do, as one suite each implementation runs.
//!
//! An implementation supplies an [`I2pNetwork`]: the legs it builds, and the
//! router side the suite drives and reads. [`i2p_leg_contract!`] then makes
//! one test of each case:
//!
//! ```ignore
//! mod contract {
//!     weaver_tunnel::i2p_leg_contract!(my_router::TestNetwork::new());
//! }
//! ```
//!
//! Every wait is on a state the case asserts, never on time.

use std::sync::Arc;

// Unit-test drivers need the exact router types BuiltInLeg was linked to.
#[cfg(feature = "test-support")]
pub use async_trait::async_trait;
#[cfg(feature = "test-support")]
pub use weaver_i2p_router as linked_router;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::session::Fault;
use super::{DestHash, Destination, I2pLeg, I2pSessionOptions, SessionState, TunnelShape};
use crate::i2p::B32Host;
use crate::{
    TunnelError, TunnelProvider,
    pipe::{DialError, InboundListener, PeerIdentity},
};

/// One leg under test, as the routing layer holds it: its `I2pLeg` handle,
/// and the same leg as a route leg, which brings its session up, dials
/// names and lets the session go.
#[derive(Clone)]
pub struct LegUnderTest {
    pub leg: Arc<dyn I2pLeg>,
    pub route: Arc<dyn TunnelProvider>,
}

/// An I2P network as the suite sees it: legs on it reach each other, and the
/// router side can be held, refused, named and read.
#[async_trait::async_trait]
pub trait I2pNetwork: Send + Sync {
    /// A path the fixture can actually build, including isolated labs
    /// with fewer independent networks than a public router can use.
    fn options(&self) -> I2pSessionOptions {
        I2pSessionOptions::default()
    }

    /// Two different shapes supported by the fixture.
    fn asymmetric(&self) -> I2pSessionOptions {
        I2pSessionOptions {
            inbound: TunnelShape::new(2, 1, -1).unwrap(),
            outbound: TunnelShape::new(4, 5, 2).unwrap(),
        }
    }
    /// A new leg whose sessions ask for `options`. No session is up yet.
    fn leg(&self, options: I2pSessionOptions) -> LegUnderTest;
    /// While true, a session asked for stays unanswered: it is being created.
    fn hold_sessions(&self, hold: bool);
    /// While false, no session can be had, as from a router that is down.
    fn set_available(&self, available: bool);
    /// Answers `name` with `destination` from then on.
    fn add_name(&self, name: &str, destination: Destination);
    /// The tunnel settings of every session asked for, in order.
    fn sessions_asked(&self) -> Vec<I2pSessionOptions>;
    /// Until a listener at the destination whose hash is `hash` waits for a
    /// peer.
    async fn accepting(&self, hash: DestHash);
    /// Until no listener at that destination waits for a peer.
    async fn not_accepting(&self, hash: DestHash);
    /// Ends every session from the router's side.
    fn end_sessions(&self);
}

/// The destination of `leg`'s session, which must be up.
pub fn destination_of(leg: &LegUnderTest) -> Destination {
    match &*leg.leg.session_state().borrow() {
        SessionState::Up(session) => session.destination.clone(),
        state => panic!("the leg's session is not up: {state:?}"),
    }
}

// What a result that should have failed was.
fn failed<T>(result: &Result<T, DialError>) -> String {
    match result {
        Ok(_) => "it opened".into(),
        Err(error) => format!("{error:?}"),
    }
}

/// What the leg answered a dial by host that it refused: the router's
/// fault, carried whole.
pub fn dial_fault<T>(result: &Result<T, TunnelError>) -> Option<Fault> {
    let Err(error) = result else {
        return None;
    };
    match crate::HopFault::of(error)? {
        crate::HopFault::Dial(failed) => match **failed {
            DialError::I2p(fault) => Some(fault),
            _ => None,
        },
        _ => None,
    }
}

async fn up(network: &impl I2pNetwork) -> LegUnderTest {
    let leg = network.leg(network.options());
    leg.route.prepare().await.expect("a session comes up");
    leg
}

async fn down(leg: &LegUnderTest) {
    leg.leg
        .session_state()
        .wait_for(|state| *state == SessionState::Down)
        .await
        .expect("the leg outlives its state");
}

// A stream from `dialer`'s side reaches `listener`, which names the dialer,
// and carries bytes both ways.
async fn carries(
    stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    listener: &dyn InboundListener,
    dialer: DestHash,
) {
    let mut outgoing = stream;
    outgoing.write_all(b"ping").await.unwrap();
    let (accepted, peer) = listener.accept_identified().await.unwrap();
    assert_eq!(peer, Some(PeerIdentity::I2p(dialer)));
    let mut incoming = accepted.stream;
    let mut ping = [0u8; 4];
    incoming.read_exact(&mut ping).await.unwrap();
    assert_eq!(&ping, b"ping");
    incoming.write_all(b"pong").await.unwrap();
    let mut pong = [0u8; 4];
    outgoing.read_exact(&mut pong).await.unwrap();
    assert_eq!(&pong, b"pong");
}

/// A session starts down, is being created while the router builds it, and
/// is then up with a destination.
pub async fn a_session_goes_from_creating_to_up(network: impl I2pNetwork) {
    let leg = network.leg(network.options());
    let mut state = leg.leg.session_state();
    assert_eq!(*state.borrow(), SessionState::Down);
    network.hold_sessions(true);
    let route = leg.route.clone();
    let preparing = tokio::spawn(async move { route.prepare().await });
    state
        .wait_for(|state| *state == SessionState::Creating)
        .await
        .unwrap();
    network.hold_sessions(false);
    preparing.await.unwrap().unwrap();
    assert!(matches!(*state.borrow(), SessionState::Up(_)));
    destination_of(&leg);
    leg.route.shutdown().await;
}

/// A peer is reached by the hash of its destination.
pub async fn a_peer_is_reached_by_hash(network: impl I2pNetwork) {
    let (dialer, peer) = (up(&network).await, up(&network).await);
    let them = destination_of(&peer).hash();
    let listener = peer.leg.listen().await.unwrap();
    network.accepting(them).await;
    let dialed = dialer
        .leg
        .open(
            super::Peer::Hash(them),
            0,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await
        .unwrap();
    carries(dialed.stream, &*listener, destination_of(&dialer).hash()).await;
    dialer.route.shutdown().await;
    peer.route.shutdown().await;
}

/// A peer is reached by its whole destination.
pub async fn a_peer_is_reached_by_destination(network: impl I2pNetwork) {
    let (dialer, peer) = (up(&network).await, up(&network).await);
    let them = destination_of(&peer);
    let listener = peer.leg.listen().await.unwrap();
    network.accepting(them.hash()).await;
    let dialed = dialer
        .leg
        .open(
            super::Peer::Destination(&them),
            0,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await
        .unwrap();
    carries(dialed.stream, &*listener, destination_of(&dialer).hash()).await;
    dialer.route.shutdown().await;
    peer.route.shutdown().await;
}

/// What an open sends first reaches the peer once, before anything the
/// stream sends after it.
pub async fn the_first_bytes_arrive_once_before_the_rest(network: impl I2pNetwork) {
    let (dialer, peer) = (up(&network).await, up(&network).await);
    let them = destination_of(&peer).hash();
    let listener = peer.leg.listen().await.unwrap();
    network.accepting(them).await;
    let first = [0x13; 68];
    let dialed = dialer
        .leg
        .open(
            super::Peer::Hash(them),
            0,
            crate::i2p::session::Caller::SHARED,
            super::session::FirstBytes::new(&first).unwrap(),
        )
        .await
        .unwrap();
    let mut outgoing = dialed.stream;
    outgoing.write_all(b"next").await.unwrap();
    outgoing.shutdown().await.unwrap();
    let (mut accepted, _) = listener.accept_identified().await.unwrap();
    let mut got = Vec::new();
    accepted.stream.read_to_end(&mut got).await.unwrap();
    assert_eq!(got.len(), first.len() + 4);
    assert_eq!(&got[..first.len()], &first);
    assert_eq!(&got[first.len()..], b"next");
    dialer.route.shutdown().await;
    peer.route.shutdown().await;
}

/// A tracker written as a `.i2p` name, and one written as a `.b32.i2p`
/// name, are both reached through the route.
pub async fn a_tracker_is_reached_by_name_and_by_b32_name(network: impl I2pNetwork) {
    let (dialer, tracker) = (up(&network).await, up(&network).await);
    let at = destination_of(&tracker);
    network.add_name("tracker.i2p", at.clone());
    let listener = tracker.leg.listen().await.unwrap();
    let me = destination_of(&dialer).hash();
    for host in ["tracker.i2p".to_owned(), at.hash().b32_host()] {
        network.accepting(at.hash()).await;
        let stream = dialer.route.dial(&host, 80).await.unwrap();
        carries(stream, &*listener, me).await;
    }
    dialer.route.shutdown().await;
    tracker.route.shutdown().await;
}

/// Inbound and outbound tunnel settings that differ reach the router as
/// they were set.
pub async fn inbound_and_outbound_tunnels_reach_the_router_as_set(network: impl I2pNetwork) {
    let options = network.asymmetric();
    assert_ne!(options.inbound, options.outbound);
    let leg = network.leg(options);
    leg.route.prepare().await.unwrap();
    assert_eq!(network.sessions_asked(), vec![options]);
    leg.route.shutdown().await;
}

/// A closed listener stops waiting for peers and no longer holds the
/// session, which stays up; a new listener takes the next peer.
pub async fn a_closed_listener_lets_go(network: impl I2pNetwork) {
    let (leg, peer) = (up(&network).await, up(&network).await);
    let me = destination_of(&leg).hash();
    let listener = leg.leg.listen().await.unwrap();
    network.accepting(me).await;
    // A listening leg keeps its session.
    assert!(!leg.route.retire_unused().await);
    drop(listener);
    network.not_accepting(me).await;
    assert!(matches!(
        *leg.leg.session_state().borrow(),
        SessionState::Up(_)
    ));

    let again = leg.leg.listen().await.unwrap();
    network.accepting(me).await;
    let dialed = peer
        .leg
        .open(
            super::Peer::Hash(me),
            0,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await
        .unwrap();
    carries(dialed.stream, &*again, destination_of(&peer).hash()).await;
    drop(again);
    network.not_accepting(me).await;
    leg.route.shutdown().await;
    peer.route.shutdown().await;
}

/// A session the router ends takes the leg down and ends its streams; the
/// leg then opens nothing until a new session is up.
pub async fn a_session_the_router_ends_ends_its_streams(network: impl I2pNetwork) {
    let (leg, peer) = (up(&network).await, up(&network).await);
    let them = destination_of(&peer).hash();
    let listener = peer.leg.listen().await.unwrap();
    network.accepting(them).await;
    let mut dialed = leg
        .leg
        .open(
            super::Peer::Hash(them),
            0,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await
        .unwrap()
        .stream;
    let (accepted, _) = listener.accept_identified().await.unwrap();

    network.end_sessions();
    down(&leg).await;
    let mut rest = Vec::new();
    assert!(!matches!(dialed.read_to_end(&mut rest).await, Ok(read) if read > 0));
    drop(accepted);
    let refused = leg
        .leg
        .open(
            super::Peer::Hash(them),
            0,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(DialError::I2p(Fault::NoSession(
                crate::i2p::session::NoSessionCause::Ended
            )))
        ),
        "{}",
        failed(&refused)
    );
    leg.route.shutdown().await;
    peer.route.shutdown().await;
}

/// A session the leg ends goes down, and the leg opens nothing after.
pub async fn a_session_the_leg_ends_goes_down(network: impl I2pNetwork) {
    let (leg, peer) = (up(&network).await, up(&network).await);
    let them = destination_of(&peer);
    leg.route.shutdown().await;
    down(&leg).await;
    let refused = leg
        .leg
        .open(
            super::Peer::Destination(&them),
            0,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(DialError::I2p(Fault::NoSession(
                crate::i2p::session::NoSessionCause::Shut
            )))
        ),
        "{}",
        failed(&refused)
    );
    assert!(matches!(
        leg.leg.listen().await,
        Err(TunnelError::Engine(_))
    ));
    assert!(matches!(
        leg.route.prepare().await,
        Err(TunnelError::Engine(_))
    ));
    peer.route.shutdown().await;
}

/// A route edit during session creation wakes the preparer. Releasing the
/// pending request cannot bring back a retired leg.
pub async fn shutdown_during_creation_is_permanent(network: impl I2pNetwork) {
    network.hold_sessions(true);
    let leg = network.leg(network.options());
    let mut state = leg.leg.session_state();
    let (result, ()) = tokio::join!(leg.route.prepare(), async {
        state
            .wait_for(|state| *state == SessionState::Creating)
            .await
            .unwrap();
        leg.route.shutdown().await;
    });
    assert!(matches!(result, Err(TunnelError::Engine(_))));
    network.hold_sessions(false);
    assert!(matches!(
        leg.route.prepare().await,
        Err(TunnelError::Engine(_))
    ));
    assert_eq!(*state.borrow(), SessionState::Down);
}

/// The route owns accepted and dialled streams independently of the
/// underlying session. A retained handle must stop working at cutover.
pub async fn a_revoked_route_ends_its_streams_and_listener(network: impl I2pNetwork) {
    use crate::pipe::{Naming, Revocable, SessionHop};
    use std::time::Duration;

    let stage = |leg: &LegUnderTest| {
        let timeout = Duration::from_secs(90);
        Revocable::new(Arc::new(SessionHop {
            id: 1,
            provider: leg.route.clone(),
            inner: Arc::new(crate::test_support::loopback::egress(1, timeout)),
            timeout,
            naming: Naming::ProxyOnly { suffix: ".i2p" },
            capacity: Default::default(),
            sockets: Default::default(),
            activity: Default::default(),
            transport: None,
            path: Default::default(),
            endpoint: None,
            tunnel_dns: Vec::new(),
            resolver: None,
            forwarding: Default::default(),
            failure: Default::default(),
        }))
    };
    let (client, server) = (up(&network).await, up(&network).await);
    let target = destination_of(&server);
    let (outbound, inbound) = (stage(&client), stage(&server));
    let dialer = outbound.i2p_leg().unwrap();
    let receiver = inbound.i2p_leg().unwrap();
    let listener = receiver.listen().await.unwrap();
    network.accepting(target.hash()).await;
    let mut sent = dialer
        .open(
            super::Peer::Destination(&target),
            0,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await
        .unwrap()
        .stream;
    sent.write_all(b"ok").await.unwrap();
    let mut received = listener.accept().await.unwrap().stream;
    assert_eq!(received.read_u8().await.unwrap(), b'o');
    network.accepting(target.hash()).await;
    let mut waiting = listener.accept();
    assert!(
        waiting
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );

    inbound.revoke();
    assert!(matches!(waiting.await, Err(TunnelError::Engine(_))));
    assert!(matches!(
        receiver.listen().await,
        Err(TunnelError::Engine(_))
    ));
    assert!(received.read_u8().await.is_err());
    assert!(received.write_all(b"old").await.is_err());
    outbound.revoke();
    assert!(sent.write_all(b"old").await.is_err());
    assert!(outbound.i2p_leg().is_none());
    assert!(matches!(
        dialer
            .open(
                super::Peer::Destination(&target),
                0,
                crate::i2p::session::Caller::SHARED,
                crate::i2p::session::FirstBytes::NONE
            )
            .await,
        Err(DialError::Skipped(_))
    ));
    assert!(matches!(
        dialer
            .open(
                super::Peer::Hash(target.hash()),
                0,
                crate::i2p::session::Caller::SHARED,
                crate::i2p::session::FirstBytes::NONE
            )
            .await,
        Err(DialError::Skipped(_))
    ));
    client.route.shutdown().await;
    server.route.shutdown().await;
}

/// Each failure has its own typed error, the same from every
/// implementation.
pub async fn each_failure_has_its_typed_error(network: impl I2pNetwork) {
    // No session yet: nothing is opened or listened on.
    let idle = network.leg(network.options());
    for host in [
        "localhost",
        "127.0.0.1",
        "::1",
        "example.com",
        "bad name.i2p",
    ] {
        let dialed = idle.route.dial(host, 80).await;
        assert!(
            matches!(dial_fault(&dialed), Some(Fault::Name(_))),
            "{host}: {:?}",
            dialed.err()
        );
    }
    assert!(network.sessions_asked().is_empty());
    assert_eq!(*idle.leg.session_state().borrow(), SessionState::Down);
    let refused = idle
        .leg
        .open(
            super::Peer::Hash(DestHash::new([7; 32])),
            0,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(DialError::I2p(Fault::NoSession(
                crate::i2p::session::NoSessionCause::NotOpened
            )))
        ),
        "{}",
        failed(&refused)
    );
    let listening = idle.leg.listen().await;
    assert!(
        matches!(listening, Err(TunnelError::Engine(_))),
        "{:?}",
        listening.err()
    );

    // A peer no one holds is the destination's failure.
    let leg = up(&network).await;
    let nobody = network.leg(network.options());
    nobody.route.prepare().await.unwrap();
    let gone = destination_of(&nobody);
    nobody.route.shutdown().await;
    down(&nobody).await;
    let by_hash = leg
        .leg
        .open(
            super::Peer::Hash(gone.hash()),
            0,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await;
    assert!(
        matches!(by_hash, Err(DialError::I2p(Fault::Unreached(_)))),
        "{}",
        failed(&by_hash)
    );
    let by_destination = leg
        .leg
        .open(
            super::Peer::Destination(&gone),
            0,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await;
    assert!(
        matches!(by_destination, Err(DialError::I2p(Fault::Unreached(_)))),
        "{}",
        failed(&by_destination)
    );

    // A name no one answers, and a host that is not I2P, fail the dial.
    for host in ["missing.i2p", "example.com"] {
        let dialed = leg.route.dial(host, 80).await;
        assert!(
            dial_fault(&dialed).is_some_and(|fault| fault.is_destinations()),
            "{host}: {:?}",
            dialed.err()
        );
    }
    leg.route.shutdown().await;

    // A router that is down gives no session.
    network.set_available(false);
    let stranded = network.leg(network.options());
    let prepared = stranded.route.prepare().await;
    assert!(
        matches!(prepared, Err(TunnelError::Engine(_))),
        "{prepared:?}"
    );
    assert_eq!(*stranded.leg.session_state().borrow(), SessionState::Down);
    stranded.route.shutdown().await;
}

/// One test of each contract case against the network `$network` builds,
/// built afresh for each.
#[macro_export]
macro_rules! i2p_leg_contract {
    ($network:expr) => {
        $crate::i2p_leg_contract!(@cases $network;
            a_session_goes_from_creating_to_up,
            a_peer_is_reached_by_hash,
            a_peer_is_reached_by_destination,
            the_first_bytes_arrive_once_before_the_rest,
            a_tracker_is_reached_by_name_and_by_b32_name,
            inbound_and_outbound_tunnels_reach_the_router_as_set,
            a_closed_listener_lets_go,
            a_session_the_router_ends_ends_its_streams,
            a_session_the_leg_ends_goes_down,
            shutdown_during_creation_is_permanent,
            a_revoked_route_ends_its_streams_and_listener,
            each_failure_has_its_typed_error,
        );
    };
    (@cases $network:expr; $($case:ident),* $(,)?) => {
        $(
            #[tokio::test]
            async fn $case() {
                $crate::i2p::contract::$case($network).await;
            }
        )*
    };
}
