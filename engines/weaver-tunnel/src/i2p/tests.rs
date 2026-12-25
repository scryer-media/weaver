use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::contract::dial_fault;
use super::fixture::{SamBridgeDouble, SamCommand, Scripted, destination};
use super::*;
use crate::{
    TunnelError, TunnelProvider,
    pipe::{DialError, Inbound, PeerIdentity, PortForwarding},
};
use weaver_i2p_proto::session::{Fault, NameFault, Protocol, RouterFault};

const BRIDGE_HOST: &str = "127.0.0.1";
const BRIDGE_PORT: u16 = 7656;

fn leg(bridge: &SamBridgeDouble) -> I2pTunnelProvider {
    leg_with(bridge, I2pSessionOptions::default())
}

fn leg_with(bridge: &SamBridgeDouble, options: I2pSessionOptions) -> I2pTunnelProvider {
    I2pTunnelProvider::new(
        SamBridge {
            host: BRIDGE_HOST.into(),
            port: BRIDGE_PORT,
        },
        options,
        bridge.transport(),
    )
}

fn retry(failures: u32) -> std::time::Duration {
    crate::pipe::cooldown_from(SESSION_RETRY_FIRST, failures)
}

async fn up(state: &mut tokio::sync::watch::Receiver<SessionState>) -> LocalSession {
    match &*state
        .wait_for(|state| matches!(state, SessionState::Up(_)))
        .await
        .unwrap()
    {
        SessionState::Up(session) => session.clone(),
        _ => unreachable!(),
    }
}

fn connects(bridge: &SamBridgeDouble) -> usize {
    bridge.state(|state| state.connects().len())
}

fn commands_like(bridge: &SamBridgeDouble, prefix: &str) -> Vec<String> {
    bridge.state(|state| {
        state
            .commands()
            .iter()
            .filter(|line| line.starts_with(prefix))
            .cloned()
            .collect()
    })
}

// How a session that failed failed, as the error carries it.
fn session_fault(error: &TunnelError) -> Option<Fault> {
    let crate::HopFault::I2pSessionFailed { fault, .. } = crate::HopFault::of(error)? else {
        return None;
    };
    Some(*fault)
}

// Whether `error` is an unreachable bridge, or a session held back after one.
fn bridge_unreachable(error: &TunnelError) -> bool {
    if let Some(crate::HopFault::I2pRetryLater {
        last: Some(last), ..
    }) = crate::HopFault::of(error)
    {
        return bridge_unreachable(last);
    }
    matches!(
        crate::HopFault::of(error),
        Some(crate::HopFault::I2pBridgeUnreachable { .. })
    )
}
#[test]
fn i2p_base64_uses_dash_and_tilde() {
    // Standard base64 of these bytes is "+//+".
    assert_eq!(base64_encode(&[0xfb, 0xff, 0xfe]), "-~~-");
    assert_eq!(base64_decode("-~~-").unwrap(), vec![0xfb, 0xff, 0xfe]);
    assert_eq!(base64_encode(b"f"), "Zg==");
    assert_eq!(base64_decode("Zg").unwrap(), b"f");
    assert_eq!(base64_decode("+//+"), Err(DestinationError::NotBase64));
}

#[test]
fn base32_follows_rfc_4648_lowercase_unpadded() {
    for (input, expected) in [
        ("", ""),
        ("f", "my"),
        ("fo", "mzxq"),
        ("foo", "mzxw6"),
        ("foob", "mzxw6yq"),
        ("fooba", "mzxw6ytb"),
        ("foobar", "mzxw6ytboi"),
    ] {
        assert_eq!(base32_encode(input.as_bytes()), expected);
    }
    let hash = [0xa5u8; 32];
    let encoded = base32_encode(&hash);
    assert_eq!(encoded.len(), 52);
    assert_eq!(base32_decode_hash(&encoded), Some(hash));
    assert_eq!(base32_decode_hash(&encoded.to_uppercase()), Some(hash));
    assert_eq!(base32_decode_hash(&encoded[..51]), None);
    assert_eq!(base32_decode_hash(&format!("{}1", &encoded[..51])), None);
}

#[test]
fn sha256_matches_the_standard_vector() {
    let hash = sha256(b"abc");
    assert_eq!(
        base32_encode(&hash),
        // SHA-256("abc") = ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad
        base32_encode(&[
            0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
            0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
            0xf2, 0x00, 0x15, 0xad,
        ])
    );
}

#[test]
fn a_destination_hashes_to_its_b32_name() {
    let destination = destination(1);
    assert_eq!(destination.as_base64().len(), 524);
    // Computed independently: SHA-256 of the 391 bytes, RFC 4648 base32.
    let host = "y7oyormm55jvgxlerssqufiocx3u7ntnhgcmb3udsyaol64ps7la.b32.i2p";
    assert_eq!(destination.hash().b32_host(), host);
    assert_eq!(
        crate::i2p::hash_of_b32_host(&host.to_uppercase()),
        Some(destination.hash())
    );
    assert_eq!(
        Destination::from_base64(destination.as_base64()).unwrap(),
        destination
    );
    // Logs see neither the name nor the destination.
    let shown = format!("{destination:?}");
    assert!(!shown.contains("y7oyormm"), "{shown}");
    assert!(!shown.contains(destination.as_base64()), "{shown}");
}

#[test]
fn only_well_formed_destinations_are_read() {
    let mut bytes = base64_decode(destination(1).as_base64()).unwrap();
    bytes.push(0);
    assert_eq!(
        Destination::from_bytes(&bytes),
        Err(DestinationError::Malformed)
    );
    assert_eq!(
        Destination::from_bytes(&bytes[..386]),
        Err(DestinationError::Malformed)
    );
    assert_eq!(
        Destination::from_base64("not base64!"),
        Err(DestinationError::NotBase64)
    );
}

#[test]
fn tunnel_options_are_refused_outside_their_bounds() {
    let default = TunnelShape::default();
    assert_eq!(
        (
            default.quantity(),
            default.length(),
            default.length_variance()
        ),
        (3, 3, 0)
    );
    for (quantity, length, variance) in [(1, 0, -7), (16, 7, 7)] {
        let shape = TunnelShape::new(quantity, length, variance).unwrap();
        assert_eq!(
            (
                i32::from(shape.quantity()),
                i32::from(shape.length()),
                i32::from(shape.length_variance())
            ),
            (quantity, length, variance)
        );
    }
    for (quantity, length, variance) in [
        (0, 3, 0),
        (17, 3, 0),
        (3, -1, 0),
        (3, 8, 0),
        (3, 3, -8),
        (3, 3, 8),
        (300, 3, 0),
    ] {
        assert!(
            matches!(
                TunnelShape::new(quantity, length, variance),
                Err(TunnelError::Configuration(_))
            ),
            "{quantity} {length} {variance}"
        );
    }
}

#[tokio::test]
async fn session_create_sends_exactly_libtorrents_line() {
    let bridge = SamBridgeDouble::new();
    let options = I2pSessionOptions {
        inbound: TunnelShape::new(2, 1, -1).unwrap(),
        outbound: TunnelShape::new(4, 5, 2).unwrap(),
    };
    let leg = leg_with(&bridge, options);
    leg.prepare().await.unwrap();
    let ids = bridge.state(|state| state.session_ids());
    let [id] = ids.as_slice() else {
        panic!("one session: {ids:?}");
    };
    assert_eq!(id.len(), 40);
    assert!(id.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_eq!(
        bridge.state(|state| state.commands().to_vec()),
        vec![
            "HELLO VERSION MIN=3.1 MAX=3.1".to_string(),
            format!(
                "SESSION CREATE STYLE=STREAM ID={id} DESTINATION=TRANSIENT SIGNATURE_TYPE=7 \
                 i2cp.leaseSetEncType=6,4 inbound.quantity=2 outbound.quantity=4 \
                 inbound.length=1 outbound.length=5 inbound.lengthVariance=-1 \
                 outbound.lengthVariance=2"
            ),
            "NAMING LOOKUP NAME=ME".to_string(),
        ]
    );
    // The session's destination is the public one, not the private keys
    // the SESSION STATUS reply carries.
    assert_eq!(
        leg.local_destination(),
        bridge.state(|state| state.session_destination(id))
    );
    assert_eq!(leg.local_hash(), Some(destination(1).hash()));
    assert_eq!(leg.kind(), Some(crate::metrics::TunnelKind::I2p));
    assert_eq!(leg.describe(), "I2P SAM bridge 127.0.0.1:7656");
    // A second prepare keeps the session up.
    leg.prepare().await.unwrap();
    assert_eq!(connects(&bridge), 1);
    leg.shutdown().await;
}

#[tokio::test]
async fn a_stream_carries_bytes_both_ways_and_the_acceptor_learns_the_hash() {
    let bridge = SamBridgeDouble::new();
    let (dialer, listener) = (leg(&bridge), leg(&bridge));
    dialer.prepare().await.unwrap();
    listener.prepare().await.unwrap();
    let (me, them) = (dialer.local_hash().unwrap(), listener.local_hash().unwrap());
    assert_eq!(listener.forwarding(), PortForwarding::None);
    let listening = Inbound::listen(&listener, 6881, true).await.unwrap();
    bridge
        .wait_for(|state| state.waiting_accepts(them) == 1)
        .await;

    let mut outgoing = dialer.dial(&them.b32_host(), 6881).await.unwrap();
    outgoing.write_all(b"ping").await.unwrap();
    let (accepted, peer) = listening.accept_identified().await.unwrap();
    assert_eq!(peer, Some(PeerIdentity::I2p(me)));
    assert!(accepted.peer.is_none());
    let mut incoming = accepted.stream;
    let mut ping = [0u8; 4];
    incoming.read_exact(&mut ping).await.unwrap();
    assert_eq!(&ping, b"ping");
    incoming.write_all(b"pong").await.unwrap();
    let mut pong = [0u8; 4];
    outgoing.read_exact(&mut pong).await.unwrap();
    assert_eq!(&pong, b"pong");

    // The next accept is already waiting.
    bridge
        .wait_for(|state| state.waiting_accepts(them) == 1)
        .await;
    // The name goes to the router in STREAM CONNECT, unlooked-up, and the
    // port is not carried.
    let connects_sent = commands_like(&bridge, "STREAM CONNECT");
    assert_eq!(connects_sent.len(), 1);
    assert!(connects_sent[0].ends_with(&format!(" DESTINATION={}", them.b32_host())));
    assert_eq!(commands_like(&bridge, "NAMING LOOKUP").len(), 2);
    // Nothing but the bridge was ever dialled.
    bridge.state(|state| {
        assert!(
            state
                .connects()
                .iter()
                .all(|(host, port)| host == BRIDGE_HOST && *port == BRIDGE_PORT),
            "{:?}",
            state.connects()
        );
    });
    drop(listening);
    dialer.shutdown().await;
    listener.shutdown().await;
}

#[tokio::test]
async fn names_are_looked_up_at_the_router() {
    let bridge = SamBridgeDouble::new();
    let tracker = destination(77);
    bridge.add_name("tracker.i2p", tracker.clone());
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();

    assert_eq!(leg.lookup("Tracker.I2P").await.unwrap(), tracker);
    assert_eq!(leg.lookup("tracker.i2p").await.unwrap(), tracker);
    // Nothing is cached: each lookup asks.
    assert_eq!(
        commands_like(&bridge, "NAMING LOOKUP NAME=tracker.i2p").len(),
        2
    );
    // A `.b32.i2p` name resolves too.
    assert_eq!(
        leg.lookup(&tracker.hash().b32_host()).await.unwrap(),
        tracker
    );

    // A failure leaves the session up.
    for _ in 0..2 {
        assert!(matches!(
            leg.lookup("missing.i2p").await,
            Err(DialError::I2p(Fault::Name(NameFault::Unknown)))
        ));
    }
    assert_eq!(
        commands_like(&bridge, "NAMING LOOKUP NAME=missing.i2p").len(),
        2
    );
    assert!(leg.local_destination().is_some());

    // An answer that does not hash to the `.b32.i2p` name asked is refused.
    let forged = destination(5).hash().b32_host();
    bridge.add_name(&forged, destination(6));
    assert!(leg.lookup(&forged).await.is_err());
    assert!(leg.lookup(&forged).await.is_err());
    assert_eq!(
        commands_like(&bridge, &format!("NAMING LOOKUP NAME={forged}")).len(),
        2
    );
    leg.shutdown().await;
}

#[tokio::test]
async fn a_host_that_is_not_i2p_is_refused_with_nothing_sent() {
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    // Refused before the leg is even up, and after.
    for prepared in [false, true] {
        if prepared {
            leg.prepare().await.unwrap();
        }
        let before = bridge.state(|state| (state.connects().len(), state.commands().len()));
        for host in [
            "example.com",
            "192.0.2.1",
            "tracker.i2p.example.com",
            "i2p",
            ".i2p",
            "bad name.i2p",
            "bad\nname.i2p",
            "x=y.i2p",
        ] {
            assert!(
                matches!(
                    dial_fault(&leg.dial(host, 80).await),
                    Some(Fault::Name(NameFault::Invalid))
                ),
                "{host:?}"
            );
        }
        let long = format!("{}.i2p", "a".repeat(MAX_NAME));
        assert!(leg.dial(&long, 80).await.is_err());
        assert_eq!(
            bridge.state(|state| (state.connects().len(), state.commands().len())),
            before
        );
    }
    leg.shutdown().await;
}

#[tokio::test]
async fn an_over_long_line_fails_the_connection() {
    let bridge = SamBridgeDouble::new();
    bridge.script(SamCommand::Hello, Scripted::Raw(vec![b'A'; MAX_LINE + 1]));
    let leg = leg(&bridge);
    let error = leg.prepare().await.unwrap_err();
    assert_eq!(
        session_fault(&error),
        Some(Fault::Router(RouterFault::Protocol(Protocol::LineTooLong))),
        "{error}"
    );
    assert!(leg.local_destination().is_none());

    // A line of exactly the cap is read (and, not being a reply, refused
    // as malformed).
    let bridge = SamBridgeDouble::new();
    let mut line = vec![b'A'; MAX_LINE];
    line.push(b'\n');
    bridge.script(SamCommand::Hello, Scripted::Raw(line));
    let error = leg_with(&bridge, I2pSessionOptions::default())
        .prepare()
        .await
        .unwrap_err();
    assert_eq!(
        session_fault(&error),
        Some(Fault::Router(RouterFault::Protocol(Protocol::Malformed))),
        "{error}"
    );
}

#[tokio::test(start_paused = true)]
async fn an_accepted_peer_that_is_not_a_destination_is_dropped() {
    let bridge = SamBridgeDouble::new();
    let (dialer, listener) = (leg(&bridge), leg(&bridge));
    dialer.prepare().await.unwrap();
    listener.prepare().await.unwrap();
    let them = listener.local_hash().unwrap();
    bridge.script(
        SamCommand::StreamAccept,
        Scripted::Raw(b"STREAM STATUS RESULT=OK\nnot-a-destination\n".to_vec()),
    );
    let listening = Inbound::listen(&listener, 0, false).await.unwrap();
    let accepted = tokio::spawn(async move {
        let accepted = listening.accept_identified().await.map(|(_, peer)| peer);
        (listening, accepted)
    });
    // The bad peer is dropped and the next accept waits in its place.
    bridge
        .wait_for(|state| state.waiting_accepts(them) == 1)
        .await;
    let _outgoing = dialer.dial(&them.b32_host(), 0).await.unwrap();
    let (_listening, peer) = accepted.await.unwrap();
    assert_eq!(
        peer.unwrap(),
        Some(PeerIdentity::I2p(dialer.local_hash().unwrap()))
    );
    dialer.shutdown().await;
    listener.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_dropped_session_fails_closed_until_prepared_again() {
    let bridge = SamBridgeDouble::new();
    let (dialer, listener) = (leg(&bridge), leg(&bridge));
    dialer.prepare().await.unwrap();
    listener.prepare().await.unwrap();
    let them = listener.local_hash().unwrap();
    bridge.add_name("site.i2p", listener.local_destination().unwrap());
    let listening = Inbound::listen(&listener, 0, false).await.unwrap();
    bridge
        .wait_for(|state| state.waiting_accepts(them) == 1)
        .await;
    let old = bridge.state(|state| state.session_ids());

    bridge.drop_sessions();
    dialer.session_ended().await;
    listener.session_ended().await;

    // Nothing is accepted or looked up, and nothing reaches the bridge,
    // until a prepare. A dial prepares for itself.
    let before = connects(&bridge);
    assert!(dialer.local_destination().is_none());
    assert!(dialer.lookup("other.i2p").await.is_err());
    assert!(Inbound::listen(&listener, 0, false).await.is_err());
    assert_eq!(connects(&bridge), before);
    // The listener outlives the session: its accept waits for the next
    // one, asking nothing until then.
    let next = tokio::spawn(async move {
        let accepted = listening.accept().await.map(|dialed| dialed.stream);
        (listening, accepted)
    });
    assert_eq!(connects(&bridge), before);

    // Prepare brings a new session up, under a new destination, and the
    // same listener accepts on it.
    dialer.prepare().await.unwrap();
    listener.prepare().await.unwrap();
    let new = bridge.state(|state| state.session_ids());
    assert!(new.iter().all(|id| !old.contains(id)), "{old:?} {new:?}");
    let them = listener.local_hash().unwrap();
    bridge
        .wait_for(|state| state.waiting_accepts(them) == 1)
        .await;
    let mut outgoing = dialer.dial(&them.b32_host(), 80).await.unwrap();
    outgoing.write_all(b"again").await.unwrap();
    let (_listening, accepted) = next.await.unwrap();
    let mut incoming = accepted.unwrap();
    let mut again = [0u8; 5];
    incoming.read_exact(&mut again).await.unwrap();
    assert_eq!(&again, b"again");
    dialer.shutdown().await;
    listener.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_session_backs_off_before_trying_again() {
    let bridge = SamBridgeDouble::new();
    // The hybrid list is refused, and then the list without it.
    for _ in 0..2 {
        bridge.script(
            SamCommand::SessionCreate,
            Scripted::Result("I2P_ERROR".into()),
        );
    }
    let leg = leg(&bridge);
    let error = leg.prepare().await.unwrap_err();
    assert_eq!(
        session_fault(&error),
        Some(Fault::Router(RouterFault::Sam(SamResult::I2pError))),
        "{error}"
    );
    assert_eq!(connects(&bridge), 2);
    // The bridge kept its end open; the leg closed its own.
    bridge
        .wait_for(|state| state.closed_after_refusal() == 2)
        .await;

    // Within the cooldown, prepare fails at once and sends nothing.
    assert!(leg.prepare().await.is_err());
    tokio::time::advance(retry(1) / 2).await;
    assert!(leg.prepare().await.is_err());
    assert_eq!(connects(&bridge), 2);

    // One cooldown, as for one failure; the next session goes straight to
    // the list without the hybrid type.
    tokio::time::advance(retry(1)).await;
    leg.prepare().await.unwrap();
    assert_eq!(connects(&bridge), 3);
    assert_eq!(
        commands_like(&bridge, "SESSION CREATE")
            .iter()
            .map(|line| line.contains(" i2cp.leaseSetEncType=6,4 "))
            .collect::<Vec<_>>(),
        [true, false, false]
    );
    leg.shutdown().await;
}

// A bridge that refuses the hybrid list is asked once more without it, and
// the leg never asks it for the hybrid type again.
#[tokio::test]
async fn a_bridge_that_refuses_the_hybrid_type_is_asked_without_it_from_then_on() {
    let bridge = SamBridgeDouble::new();
    bridge.script(
        SamCommand::SessionCreate,
        Scripted::Result("I2P_ERROR".into()),
    );
    let leg = leg(&bridge);
    let mut state = leg.session_state();
    leg.prepare().await.unwrap();
    let session = up(&mut state).await;
    assert!(!session.hybrid_requested);
    assert_eq!(connects(&bridge), 2);

    leg.retire().await;
    bridge
        .wait_for(|state| state.session_ids().is_empty())
        .await;
    leg.prepare().await.unwrap();
    assert!(!up(&mut state).await.hybrid_requested);
    let creates = commands_like(&bridge, "SESSION CREATE");
    assert_eq!(creates.len(), 3);
    assert!(creates[0].contains(" i2cp.leaseSetEncType=6,4 "));
    for create in &creates[1..] {
        assert!(create.contains(" i2cp.leaseSetEncType=4,0 "), "{create}");
    }
    leg.shutdown().await;
}

// A bridge that closes the connection in answer to the hybrid list, as a
// Java router does for a type it does not have, is asked once more without
// it, and never again with it.
#[tokio::test]
async fn a_bridge_that_closes_on_the_hybrid_type_is_asked_without_it_from_then_on() {
    let bridge = SamBridgeDouble::new();
    bridge.script(SamCommand::SessionCreate, Scripted::Raw(Vec::new()));
    let leg = leg(&bridge);
    let mut state = leg.session_state();
    leg.prepare().await.unwrap();
    assert!(!up(&mut state).await.hybrid_requested);
    assert_eq!(connects(&bridge), 2);

    leg.retire().await;
    bridge
        .wait_for(|state| state.session_ids().is_empty())
        .await;
    leg.prepare().await.unwrap();
    assert!(!up(&mut state).await.hybrid_requested);
    let creates = commands_like(&bridge, "SESSION CREATE");
    assert_eq!(creates.len(), 3);
    assert!(
        creates[0].contains(" i2cp.leaseSetEncType=6,4 "),
        "{}",
        creates[0]
    );
    for create in &creates[1..] {
        assert!(create.contains(" i2cp.leaseSetEncType=4,0 "), "{create}");
    }
    leg.shutdown().await;
}

// A close in answer to the list without the hybrid type is a failure, as
// any other: it is not asked a third time.
#[tokio::test(start_paused = true)]
async fn a_close_on_the_list_without_the_hybrid_type_fails_the_session() {
    let bridge = SamBridgeDouble::new();
    for _ in 0..2 {
        bridge.script(SamCommand::SessionCreate, Scripted::Raw(Vec::new()));
    }
    let leg = leg(&bridge);
    assert!(leg.prepare().await.is_err());
    assert_eq!(connects(&bridge), 2);
    let creates = commands_like(&bridge, "SESSION CREATE");
    assert_eq!(creates.len(), 2);
    assert!(
        creates[0].contains(" i2cp.leaseSetEncType=6,4 "),
        "{}",
        creates[0]
    );
    assert!(
        creates[1].contains(" i2cp.leaseSetEncType=4,0 "),
        "{}",
        creates[1]
    );

    // After one cooldown the next session asks without the hybrid type.
    tokio::time::advance(retry(1)).await;
    let mut state = leg.session_state();
    leg.prepare().await.unwrap();
    assert!(!up(&mut state).await.hybrid_requested);
    let creates = commands_like(&bridge, "SESSION CREATE");
    assert_eq!(creates.len(), 3);
    assert!(
        creates[2].contains(" i2cp.leaseSetEncType=4,0 "),
        "{}",
        creates[2]
    );
    leg.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn backoff_grows_with_each_failure() {
    let bridge = SamBridgeDouble::new();
    bridge.set_reachable(false);
    let leg = leg(&bridge);
    assert!(leg.prepare().await.is_err());
    tokio::time::advance(retry(1)).await;
    assert!(leg.prepare().await.is_err());
    assert_eq!(connects(&bridge), 2);
    // The second failure waits longer than the first.
    tokio::time::advance(retry(1)).await;
    assert!(leg.prepare().await.is_err());
    assert_eq!(connects(&bridge), 2);
    bridge.set_reachable(true);
    tokio::time::advance(retry(2) - retry(1)).await;
    leg.prepare().await.unwrap();
    assert_eq!(connects(&bridge), 3);
    assert_eq!(retry(1), SESSION_RETRY_FIRST);
    assert_eq!(retry(30), SESSION_RETRY_FIRST * 10);

    // A session that came up starts the ladder over.
    bridge.set_reachable(false);
    bridge.drop_sessions();
    leg.session_ended().await;
    assert!(leg.prepare().await.is_err());
    bridge.set_reachable(true);
    tokio::time::advance(retry(1)).await;
    leg.prepare().await.unwrap();
    leg.shutdown().await;
}

// A router that ends each session as it comes up is asked for the first
// replacement at once, and waits for each one in a row after it. A session
// that lasted, or one the leg let go itself, starts that over.
#[tokio::test(start_paused = true)]
async fn sessions_the_router_cuts_short_back_off() {
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    let cut = async || {
        bridge.drop_sessions();
        leg.session_ended().await;
    };
    leg.prepare().await.unwrap();
    cut().await;
    leg.prepare().await.unwrap();
    assert_eq!(connects(&bridge), 2);

    for in_a_row in 1..=2 {
        cut().await;
        let before = connects(&bridge);
        assert!(leg.prepare().await.is_err());
        tokio::time::advance(retry(in_a_row) / 2).await;
        assert!(leg.prepare().await.is_err());
        assert_eq!(connects(&bridge), before);
        tokio::time::advance(retry(in_a_row) / 2).await;
        leg.prepare().await.unwrap();
        assert_eq!(connects(&bridge), before + 1);
    }

    // One that lasted is replaced at once, and so is the next cut short.
    tokio::time::advance(SESSION_RETRY_FIRST).await;
    for _ in 0..2 {
        cut().await;
        leg.prepare().await.unwrap();
    }
    // The leg's own closes are never counted.
    for _ in 0..3 {
        leg.retire().await;
        leg.prepare().await.unwrap();
    }
    leg.shutdown().await;
}

#[tokio::test]
async fn shutdown_closes_the_session_for_good() {
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    leg.shutdown().await;
    bridge
        .wait_for(|state| state.session_ids().is_empty())
        .await;
    assert!(leg.prepare().await.is_err());
    assert!(leg.dial("site.i2p", 80).await.is_err());
}

#[tokio::test]
async fn retire_lets_the_session_go_and_prepare_brings_another() {
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    leg.retire().await;
    bridge
        .wait_for(|state| state.session_ids().is_empty())
        .await;
    assert!(leg.local_destination().is_none());
    leg.prepare().await.unwrap();
    assert!(leg.local_destination().is_some());
    leg.shutdown().await;
}

#[tokio::test]
async fn datagrams_are_refused() {
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    let inbound: Arc<dyn Inbound> = Arc::new(leg.clone());
    assert!(matches!(
        inbound.bind_datagrams(6881).await,
        Err(TunnelError::Configuration(_))
    ));
    leg.shutdown().await;
}

// On the leg's seam, a SAM leg refuses a datagram port with the seam's
// typed cause and asks the bridge nothing for it: a UDP tracker on I2P is
// never carried by an external router.
#[tokio::test]
async fn the_seam_refuses_a_datagram_port_typed() {
    use weaver_i2p_proto::session::{DatagramKind, DatagramKinds, Unsupported};

    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    let asked = bridge.state(|state| (state.connects().len(), state.commands().len()));
    let raw = DatagramKinds::NONE.with(DatagramKind::Raw);
    let refused = I2pLeg::bind_datagrams(&leg, 6880, raw).await.err();
    assert!(matches!(
        refused,
        Some(DialError::I2p(Fault::Unsupported(Unsupported::Datagrams(
            DatagramKind::Raw
        ))))
    ));
    // Nor does it take Datagram1, for a DHT: the kind asked for is named.
    let signed = DatagramKinds::NONE.with(DatagramKind::Datagram1);
    let refused = I2pLeg::bind_datagrams(&leg, 6880, signed).await.err();
    assert!(matches!(
        refused,
        Some(DialError::I2p(Fault::Unsupported(Unsupported::Datagrams(
            DatagramKind::Datagram1
        ))))
    ));
    // It lists no kind, sent or taken: the I2P DHT runs on the built-in
    // router alone.
    let capabilities = leg.capabilities();
    assert!(capabilities.sends.is_empty() && capabilities.takes.is_empty());
    assert_eq!(
        bridge.state(|state| (state.connects().len(), state.commands().len())),
        asked
    );
    leg.shutdown().await;
}

#[tokio::test]
async fn a_refused_stream_is_the_destinations_failure() {
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    // A destination with no accept waiting cannot be reached.
    let nobody = destination(99);
    bridge.add_name("nobody.i2p", nobody);
    assert!(
        dial_fault(&leg.dial("nobody.i2p", 80).await).is_some_and(|fault| fault.is_destinations())
    );
    // The session stays up.
    assert!(leg.local_destination().is_some());
    leg.shutdown().await;
}

#[test]
fn replies_are_read_as_libtorrent_reads_them() {
    use super::sam::{Reply, SamError};
    let reply = Reply::parse(
        "NAMING REPLY RESULT=OK NAME=ME VALUE=abc~- EXTRA=\"a b\" OTHER=x",
        ("NAMING", "REPLY"),
    )
    .unwrap();
    assert_eq!(reply.value(), Some("abc~-"));
    let quoted = Reply::parse("NAMING REPLY VALUE=\"a b\" RESULT=OK", ("NAMING", "REPLY")).unwrap();
    assert_eq!(quoted.value(), Some("a b"));
    assert!(matches!(
        Reply::parse("HELLO REPLY RESULT=OK", ("STREAM", "STATUS")),
        Err(SamError::Malformed)
    ));
    for (result, expected) in [
        ("CANT_REACH_PEER", SamResult::CantReachPeer),
        ("I2P_ERROR", SamResult::I2pError),
        ("INVALID_KEY", SamResult::InvalidKey),
        ("INVALID_ID", SamResult::InvalidId),
        ("TIMEOUT", SamResult::Timeout),
        ("KEY_NOT_FOUND", SamResult::KeyNotFound),
        ("DUPLICATED_ID", SamResult::DuplicatedId),
        ("DUPLICATED_DEST", SamResult::DuplicatedDest),
        ("PEER_NOT_FOUND", SamResult::PeerNotFound),
        ("LEASESET_NOT_FOUND", SamResult::LeasesetNotFound),
        ("NOVERSION", SamResult::NoVersion),
        ("SOMETHING_ELSE", SamResult::Unknown),
    ] {
        let line = format!("STREAM STATUS RESULT={result} MESSAGE=\"no route\"");
        match Reply::parse(&line, ("STREAM", "STATUS")) {
            Err(SamError::Refused(got)) => assert_eq!(got, expected, "{result}"),
            _ => panic!("{result} refused"),
        }
    }
}

// Every reply the specification defines with a RESULT must carry exactly
// one: a reply with none, or with a second, fails instead of passing for
// OK, and a second fails even when the first refused.
#[test]
fn a_reply_carries_exactly_one_result() {
    use super::sam::{Reply, SamError};
    for (words, fields) in [
        (("HELLO", "REPLY"), "VERSION=3.1"),
        (("SESSION", "STATUS"), "DESTINATION=abc"),
        (("STREAM", "STATUS"), "MESSAGE=\"a b\""),
        (("NAMING", "REPLY"), "NAME=ME VALUE=abc"),
    ] {
        let kind = format!("{} {}", words.0, words.1);
        let missing = format!("{kind} {fields}");
        assert!(
            matches!(Reply::parse(&missing, words), Err(SamError::NoResult)),
            "{kind} without RESULT"
        );
        for twice in [
            format!("{kind} RESULT=OK {fields} RESULT=OK"),
            format!("{kind} RESULT=OK RESULT=I2P_ERROR {fields}"),
            format!("{kind} RESULT=I2P_ERROR {fields} RESULT=OK"),
        ] {
            assert!(
                matches!(Reply::parse(&twice, words), Err(SamError::SecondResult)),
                "{twice}"
            );
        }
        let present = format!("{kind} RESULT=OK {fields}");
        assert!(Reply::parse(&present, words).is_ok(), "{kind} with RESULT");
        let refused = format!("{kind} {fields} RESULT=I2P_ERROR");
        assert!(
            matches!(
                Reply::parse(&refused, words),
                Err(SamError::Refused(SamResult::I2pError))
            ),
            "{kind} refused"
        );
    }
    // A STREAM STATUS where an accepted peer's line belongs is the bridge's
    // failure, with or without its RESULT.
    for line in ["STREAM STATUS", "STREAM STATUS RESULT=OK RESULT=OK"] {
        assert!(super::sam::accepted_peer(line).is_err(), "{line}");
    }
}

// A failed STREAM CONNECT says what the bridge answered of the open; any
// other failure is the bridge's, and only a refused request leaves the
// connection in step.
#[test]
fn a_failed_open_names_the_bridges_cause() {
    use super::sam::SamError;
    use weaver_i2p_proto::session::{Protocol, RouterFault, Unreached};
    let router = |fault| Fault::Router(fault);
    for (error, open, refusal) in [
        (
            SamError::Refused(SamResult::LeasesetNotFound),
            Fault::Unreached(Unreached::NotFound),
            true,
        ),
        (
            SamError::Refused(SamResult::NoVersion),
            router(RouterFault::Sam(SamResult::NoVersion)),
            true,
        ),
        (
            SamError::Destination(DestinationError::Malformed),
            router(RouterFault::Protocol(Protocol::NotADestination)),
            true,
        ),
        (
            SamError::CommandTooLong,
            Fault::Name(NameFault::TooLong),
            true,
        ),
        (
            SamError::Closed,
            router(RouterFault::Protocol(Protocol::Closed)),
            false,
        ),
        (
            SamError::Io(std::io::ErrorKind::ConnectionReset.into()),
            router(RouterFault::Transport(std::io::ErrorKind::ConnectionReset)),
            false,
        ),
        (
            SamError::TooLong,
            router(RouterFault::Protocol(Protocol::LineTooLong)),
            false,
        ),
        (
            SamError::Malformed,
            router(RouterFault::Protocol(Protocol::Malformed)),
            false,
        ),
        (
            SamError::NoResult,
            router(RouterFault::Protocol(Protocol::Malformed)),
            false,
        ),
        (
            SamError::SecondResult,
            router(RouterFault::Protocol(Protocol::Malformed)),
            false,
        ),
    ] {
        assert_eq!(error.open_fault(), open, "{error}");
        assert_eq!(error.is_refusal(), refusal, "{error}");
    }
}

#[test]
fn an_accepted_peer_line_is_its_first_word() {
    let peer = destination(4);
    let line = format!("{} FROM_PORT=0 TO_PORT=0", peer.as_base64());
    assert_eq!(super::sam::accepted_peer(&line).unwrap(), peer);
    assert!(super::sam::accepted_peer("").is_err());
}

#[tokio::test]
async fn the_session_private_keys_are_never_kept_or_shown() {
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    let id = bridge.state(|state| state.session_ids())[0].clone();
    let private = bridge
        .state(|state| state.session_private_keys(&id))
        .unwrap();
    let public = bridge
        .state(|state| state.session_destination(&id))
        .unwrap();
    assert_ne!(private, public.as_base64());
    let mine = leg.local_destination().unwrap();
    assert_eq!(mine, public);
    assert_eq!(mine.hash(), public.hash());
    for shown in [
        format!("{mine:?}"),
        format!("{:?}", leg.local_hash()),
        format!("{:?}", *leg.session_state().borrow()),
        leg.describe(),
    ] {
        assert!(!shown.contains(&private), "{shown}");
        assert!(!shown.contains(&private[..64]), "{shown}");
    }
    leg.shutdown().await;

    // Nor in what a refused or broken SESSION CREATE reports.
    let secret = base64_encode(&[0x33; 700]);
    for reply in [
        format!("SESSION STATUS RESULT=I2P_ERROR DESTINATION={secret} MESSAGE=\"{secret}\"\n"),
        format!("SESSION STATUS RESULT=OK DESTINATION={secret}\n"),
        format!("SESSION STATUS DESTINATION={secret}"),
    ] {
        let bridge = SamBridgeDouble::new();
        // A refusal is asked again without the hybrid type, and refused
        // again.
        for _ in 0..2 {
            bridge.script(
                SamCommand::SessionCreate,
                Scripted::Raw(reply.clone().into_bytes()),
            );
        }
        let leg = leg_with(&bridge, I2pSessionOptions::default());
        let error = leg.prepare().await.unwrap_err();
        assert!(!error.to_string().contains(&secret[..64]), "{error}");
        assert!(!format!("{error:?}").contains(&secret[..64]), "{error:?}");
        assert!(leg.local_destination().is_none());
    }
}

#[tokio::test]
async fn a_whole_destination_is_opened_without_a_lookup_and_is_never_a_host() {
    let bridge = SamBridgeDouble::new();
    let (dialer, listener) = (leg(&bridge), leg(&bridge));
    dialer.prepare().await.unwrap();
    listener.prepare().await.unwrap();
    let them = listener.local_destination().unwrap();
    let listening = Inbound::listen(&listener, 0, false).await.unwrap();
    assert!(them.as_base64().len() >= FULL_DESTINATION);
    for _ in 0..2 {
        bridge
            .wait_for(|state| state.waiting_accepts(them.hash()) == 1)
            .await;
        let opened = I2pLeg::open(
            &dialer,
            crate::i2p::Peer::Destination(&them),
            0,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await
        .unwrap();
        let mut outgoing = opened.stream.into_tunnel();
        outgoing.write_all(b"x").await.unwrap();
        let (accepted, peer) = listening.accept_identified().await.unwrap();
        assert_eq!(peer, Some(PeerIdentity::I2p(dialer.local_hash().unwrap())));
        let mut byte = [0u8; 1];
        let mut incoming = accepted.stream;
        incoming.read_exact(&mut byte).await.unwrap();
    }
    // Only NAME=ME was ever looked up.
    assert_eq!(
        commands_like(&bridge, "NAMING LOOKUP").len(),
        2,
        "{:?}",
        commands_like(&bridge, "NAMING LOOKUP")
    );

    // A destination is opened by what it is, never dialled as a host: one
    // given as a host, and a host as long as one, is refused unsent.
    bridge
        .wait_for(|state| state.waiting_accepts(them.hash()) == 1)
        .await;
    let before = bridge.state(|state| (state.connects().len(), state.commands().len()));
    for host in [
        them.as_base64().to_owned(),
        format!("{}.i2p", them.as_base64()),
        "A".repeat(FULL_DESTINATION + 1),
        "A".repeat(FULL_DESTINATION + 4),
        format!("{}.i2p", "A".repeat(600)),
        "A".repeat(MAX_COMMAND + 1),
        format!("{}!", &them.as_base64()[..FULL_DESTINATION]),
    ] {
        assert!(
            matches!(
                dial_fault(&dialer.dial(&host, 0).await),
                Some(Fault::Name(_))
            ),
            "{}",
            host.len()
        );
    }
    // A destination whose command would pass the cap is refused unsent.
    let mut huge = vec![1u8; 384];
    huge.extend_from_slice(&[5, 0x10, 0x00]);
    huge.extend_from_slice(&[0; 0x1000]);
    let huge = Destination::from_bytes(&huge).unwrap();
    assert!(matches!(
        I2pLeg::open(
            &dialer,
            crate::i2p::Peer::Destination(&huge),
            0,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE
        )
        .await,
        Err(DialError::I2p(Fault::Name(NameFault::TooLong)))
    ));
    assert_eq!(
        bridge.state(|state| (state.connects().len(), state.commands().len())),
        before
    );
    drop(listening);
    dialer.shutdown().await;
    listener.shutdown().await;
}

#[tokio::test]
async fn an_accepted_peer_line_may_carry_ports() {
    let bridge = SamBridgeDouble::new();
    let listener = leg(&bridge);
    listener.prepare().await.unwrap();
    let peer = destination(42);
    bridge.script(
        SamCommand::StreamAccept,
        Scripted::Raw(
            format!(
                "STREAM STATUS RESULT=OK\n{} FROM_PORT=0 TO_PORT=0\n",
                peer.as_base64()
            )
            .into_bytes(),
        ),
    );
    let listening = Inbound::listen(&listener, 0, false).await.unwrap();
    let (_, identity) = listening.accept_identified().await.unwrap();
    assert_eq!(identity, Some(PeerIdentity::I2p(peer.hash())));
    listener.shutdown().await;
}

#[tokio::test]
async fn lookups_wait_their_turn_and_fail_alone() {
    let bridge = SamBridgeDouble::new();
    bridge.add_name("a.i2p", destination(50));
    bridge.add_name("b.i2p", destination(51));
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    let (a, missing, b) = tokio::join!(
        leg.lookup("a.i2p"),
        leg.lookup("missing.i2p"),
        leg.lookup("b.i2p")
    );
    assert_eq!(a.unwrap(), destination(50));
    assert_eq!(b.unwrap(), destination(51));
    assert!(matches!(
        missing,
        Err(DialError::I2p(Fault::Name(NameFault::Unknown)))
    ));
    // All went over the one control connection, which stays up.
    assert_eq!(connects(&bridge), 1);
    assert!(leg.local_destination().is_some());
    leg.shutdown().await;
}

#[tokio::test]
async fn a_new_session_publishes_its_new_destination() {
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    let mut changes = leg.session_state();
    assert_eq!(*changes.borrow_and_update(), SessionState::Down);
    leg.prepare().await.unwrap();
    let first = up(&mut changes).await;
    assert_eq!(Some(first.destination.clone()), leg.local_destination());

    bridge.drop_sessions();
    changes
        .wait_for(|state| *state == SessionState::Down)
        .await
        .unwrap();

    leg.prepare().await.unwrap();
    let second = up(&mut changes).await;
    assert_ne!(first.destination, second.destination);
    assert!(second.generation > first.generation);
    assert_eq!(Some(second.destination), leg.local_destination());

    leg.retire().await;
    changes
        .wait_for(|state| *state == SessionState::Down)
        .await
        .unwrap();
    leg.shutdown().await;
}

#[tokio::test]
async fn quoted_replies_are_read() {
    let bridge = SamBridgeDouble::new();
    bridge.set_quoted(true);
    let tracker = destination(8);
    bridge.add_name("tracker.i2p", tracker.clone());
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    assert_eq!(leg.local_hash(), Some(destination(1).hash()));
    assert_eq!(leg.lookup("tracker.i2p").await.unwrap(), tracker);
    leg.shutdown().await;
}

#[tokio::test]
async fn a_lookup_answer_without_a_value_is_never_the_name() {
    for reply in [
        "NAMING REPLY RESULT=OK NAME=tracker.i2p",
        "NAMING REPLY RESULT=OK NAME=tracker.i2p VALUE=",
        "NAMING REPLY RESULT=OK NAME=tracker.i2p VALUE=\"\"",
    ] {
        let bridge = SamBridgeDouble::new();
        let leg = leg(&bridge);
        leg.prepare().await.unwrap();
        bridge.script(SamCommand::NamingLookup, Scripted::Line(reply.into()));
        assert!(leg.lookup("tracker.i2p").await.is_err(), "{reply}");
        // Nothing was cached for it.
        bridge.add_name("tracker.i2p", destination(9));
        leg.session_ended().await;
        leg.prepare().await.unwrap();
        assert_eq!(leg.lookup("tracker.i2p").await.unwrap(), destination(9));
        leg.shutdown().await;
    }
    // Nor is the session's own destination taken from one.
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    bridge.script(
        SamCommand::NamingLookup,
        Scripted::Line("NAMING REPLY RESULT=OK NAME=ME".into()),
    );
    assert!(leg.prepare().await.is_err());
    assert!(leg.local_destination().is_none());
}

#[tokio::test]
async fn a_lookup_answer_that_is_not_a_destination_fails_that_lookup() {
    let bridge = SamBridgeDouble::new();
    bridge.add_name("good.i2p", destination(60));
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    let short = base64_encode(&[7u8; 386]);
    let long_cert = {
        let mut bytes = base64_decode(destination(61).as_base64()).unwrap();
        bytes.push(0);
        base64_encode(&bytes)
    };
    for value in ["not+i2p/base64", short.as_str(), long_cert.as_str()] {
        bridge.script(
            SamCommand::NamingLookup,
            Scripted::Line(format!("NAMING REPLY RESULT=OK NAME=bad.i2p VALUE={value}")),
        );
        assert!(leg.lookup("bad.i2p").await.is_err(), "{value}");
    }
    // The session is still up and answers the next.
    assert_eq!(leg.lookup("good.i2p").await.unwrap(), destination(60));
    assert_eq!(connects(&bridge), 1);
    leg.shutdown().await;
}

#[tokio::test]
async fn a_refused_hello_leaves_nothing_behind() {
    let bridge = SamBridgeDouble::new();
    bridge.script(SamCommand::Hello, Scripted::Result("I2P_ERROR".into()));
    let leg = leg(&bridge);
    assert!(leg.prepare().await.is_err());
    bridge
        .wait_for(|state| state.closed_after_refusal() == 1)
        .await;
    // No session: a lookup fails at once, unsent.
    assert!(leg.lookup("tracker.i2p").await.is_err());
    assert!(commands_like(&bridge, "NAMING LOOKUP").is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_refused_hello_does_not_block_the_next_session() {
    let bridge = SamBridgeDouble::new();
    bridge.script(SamCommand::Hello, Scripted::Result("I2P_ERROR".into()));
    let leg = leg(&bridge);
    assert!(leg.prepare().await.is_err());
    tokio::time::advance(retry(1)).await;
    leg.prepare().await.unwrap();
    assert!(leg.local_destination().is_some());
    leg.shutdown().await;
}

#[tokio::test]
async fn queued_lookups_fail_when_the_control_connection_ends() {
    let bridge = SamBridgeDouble::new();
    for name in ["a.i2p", "b.i2p", "c.i2p"] {
        bridge.add_name(name, destination(70));
    }
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    // The first lookup is answered by the bridge closing the connection.
    bridge.script(SamCommand::NamingLookup, Scripted::Raw(Vec::new()));
    let (a, b, c) = tokio::join!(
        leg.lookup("a.i2p"),
        leg.lookup("b.i2p"),
        leg.lookup("c.i2p")
    );
    assert!(a.is_err() && b.is_err() && c.is_err(), "{a:?} {b:?} {c:?}");
    leg.session_ended().await;
    assert!(leg.local_destination().is_none());
    // With no session, a lookup fails at once.
    assert!(leg.lookup("a.i2p").await.is_err());
}

#[tokio::test]
async fn a_held_lookup_fails_when_the_session_is_dropped() {
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    bridge.script(SamCommand::NamingLookup, Scripted::Hold);
    let held = tokio::spawn({
        let leg = leg.clone();
        async move { leg.lookup("slow.i2p").await }
    });
    let queued = tokio::spawn({
        let leg = leg.clone();
        async move {
            // Behind the held one on the control connection.
            leg.lookup("other.i2p").await
        }
    });
    bridge
        .wait_for(|state| {
            state
                .commands()
                .iter()
                .any(|line| line == "NAMING LOOKUP NAME=slow.i2p")
        })
        .await;
    bridge.drop_sessions();
    assert!(held.await.unwrap().is_err());
    assert!(queued.await.unwrap().is_err());
}

#[tokio::test]
async fn a_late_end_of_a_replaced_session_leaves_the_new_one_alone() {
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    let old = bridge.state(|state| state.session_ids());
    bridge.script(SamCommand::NamingLookup, Scripted::Hold);
    let held = tokio::spawn({
        let leg = leg.clone();
        async move { leg.lookup("slow.i2p").await }
    });
    bridge
        .wait_for(|state| {
            state
                .commands()
                .iter()
                .any(|line| line == "NAMING LOOKUP NAME=slow.i2p")
        })
        .await;
    // Replacing the session closes the old control connection.
    leg.retire().await;
    bridge
        .wait_for(|state| state.session_ids().iter().all(|id| !old.contains(id)))
        .await;
    leg.prepare().await.unwrap();
    let new = up(&mut leg.session_state()).await;
    // The old session's lookup ends, and nothing of it reaches the new one.
    assert!(held.await.unwrap().is_err());
    assert_eq!(*leg.session_state().borrow(), SessionState::Up(new.clone()));
    assert_eq!(leg.local_destination(), Some(new.destination.clone()));
    bridge.add_name("next.i2p", destination(80));
    assert_eq!(leg.lookup("next.i2p").await.unwrap(), destination(80));
    leg.shutdown().await;
}

#[tokio::test]
async fn an_over_long_lookup_fails_alone() {
    let bridge = SamBridgeDouble::new();
    bridge.add_name("bar.i2p", destination(90));
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    let long = format!("{}.i2p", "a".repeat(2000));
    let (long, bar) = tokio::join!(leg.lookup(&long), leg.lookup("bar.i2p"));
    assert!(matches!(
        long,
        Err(DialError::I2p(Fault::Name(NameFault::TooLong)))
    ));
    assert_eq!(bar.unwrap(), destination(90));
    assert!(commands_like(&bridge, "NAMING LOOKUP NAME=aaaa").is_empty());
    assert!(leg.local_destination().is_some());
    leg.shutdown().await;
}

#[tokio::test]
async fn unreachable_peers_are_the_destinations_failure_and_bridge_faults_are_not() {
    use weaver_i2p_proto::session::{RouterFault, SamResult, Unreached};
    for (code, fault) in [
        ("PEER_NOT_FOUND", Fault::Unreached(Unreached::NotFound)),
        ("LEASESET_NOT_FOUND", Fault::Unreached(Unreached::NotFound)),
        ("CANT_REACH_PEER", Fault::Unreached(Unreached::Unanswered)),
        ("TIMEOUT", Fault::Unreached(Unreached::Unanswered)),
        ("KEY_NOT_FOUND", Fault::Name(NameFault::Unknown)),
        (
            "NOVERSION",
            Fault::Router(RouterFault::Sam(SamResult::NoVersion)),
        ),
        (
            "DUPLICATED_DEST",
            Fault::Router(RouterFault::Sam(SamResult::DuplicatedDest)),
        ),
        (
            "DUPLICATED_ID",
            Fault::Router(RouterFault::Sam(SamResult::DuplicatedId)),
        ),
    ] {
        let bridge = SamBridgeDouble::new();
        let leg = leg(&bridge);
        leg.prepare().await.unwrap();
        bridge.script(SamCommand::StreamConnect, Scripted::Result(code.into()));
        let opened = I2pLeg::open(
            &leg,
            crate::i2p::Peer::Hash(destination(9).hash()),
            80,
            crate::i2p::session::Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await;
        let Err(DialError::I2p(said)) = opened else {
            panic!("{code} was not refused by the router");
        };
        assert_eq!(said, fault, "{code}");
        assert_eq!(
            said.is_destinations(),
            matches!(fault, Fault::Unreached(_) | Fault::Name(_))
        );
        leg.shutdown().await;
    }
    // A bridge that does not speak 3.1, or will not create the session,
    // fails the session.
    for (command, code, result) in [
        (SamCommand::Hello, "NOVERSION", SamResult::NoVersion),
        (
            SamCommand::SessionCreate,
            "DUPLICATED_DEST",
            SamResult::DuplicatedDest,
        ),
    ] {
        let bridge = SamBridgeDouble::new();
        // A refused create is asked again without the hybrid type.
        for _ in 0..2 {
            bridge.script(command, Scripted::Result(code.into()));
        }
        let error = leg(&bridge).prepare().await.unwrap_err();
        assert_eq!(
            session_fault(&error),
            Some(Fault::Router(RouterFault::Sam(result))),
            "{code}: {error}"
        );
    }
}

#[tokio::test]
async fn names_are_dialled_by_the_router_in_parallel_with_no_lookup() {
    let bridge = SamBridgeDouble::new();
    let (dialer, listener) = (leg(&bridge), leg(&bridge));
    dialer.prepare().await.unwrap();
    listener.prepare().await.unwrap();
    let them = listener.local_destination().unwrap();
    bridge.add_name("site.i2p", them.clone());
    // The control connection is busy with a lookup that is never answered.
    bridge.script(SamCommand::NamingLookup, Scripted::Hold);
    let held = tokio::spawn({
        let dialer = dialer.clone();
        async move { dialer.lookup("slow.i2p").await }
    });
    bridge
        .wait_for(|state| {
            state
                .commands()
                .iter()
                .any(|line| line == "NAMING LOOKUP NAME=slow.i2p")
        })
        .await;

    // Three accepts wait, and three dials go at once, each on its own
    // connection, none behind the held lookup.
    let listening = Inbound::listen(&listener, 0, false).await.unwrap();
    let mut accepted = Vec::new();
    let accepting = tokio::spawn(async move {
        for _ in 0..3 {
            accepted.push(listening.accept_identified().await.unwrap().1);
        }
        accepted
    });
    // Two by host, and a whole destination opened as one.
    let dials = [
        Some("Site.I2P".to_string()),
        Some(them.hash().b32_host()),
        None,
    ];
    let mut opened = Vec::new();
    for (index, host) in dials.into_iter().enumerate() {
        bridge
            .wait_for(|state| state.waiting_accepts(them.hash()) == 1)
            .await;
        let dialer = dialer.clone();
        let them = them.clone();
        opened.push(tokio::spawn(async move {
            match host {
                Some(host) => dialer.dial(&host, 80).await.map(drop).is_ok(),
                None => I2pLeg::open(
                    &dialer,
                    crate::i2p::Peer::Destination(&them),
                    80,
                    crate::i2p::session::Caller::SHARED,
                    crate::i2p::session::FirstBytes::NONE,
                )
                .await
                .is_ok(),
            }
        }));
        bridge
            .wait_for(|state| {
                state
                    .commands()
                    .iter()
                    .filter(|line| line.starts_with("STREAM CONNECT"))
                    .count()
                    == index + 1
            })
            .await;
    }
    for dial in opened {
        assert!(dial.await.unwrap());
    }
    let peers = accepting.await.unwrap();
    assert!(
        peers
            .iter()
            .all(|peer| *peer == Some(PeerIdentity::I2p(dialer.local_hash().unwrap())))
    );
    let sent: Vec<_> = commands_like(&bridge, "STREAM CONNECT")
        .iter()
        .map(|line| line.rsplit_once("DESTINATION=").unwrap().1.to_owned())
        .collect();
    assert_eq!(
        sent,
        vec![
            "site.i2p".to_string(),
            them.hash().b32_host(),
            them.as_base64().to_owned(),
        ]
    );
    // The only lookups were the two sessions' own and the held one.
    assert_eq!(commands_like(&bridge, "NAMING LOOKUP").len(), 3);
    assert!(!held.is_finished());

    // A dial by hash names its `.b32.i2p` address.
    listener.shutdown().await;
    let error = match I2pLeg::open(
        &dialer,
        crate::i2p::Peer::Hash(them.hash()),
        0,
        crate::i2p::session::Caller::SHARED,
        crate::i2p::session::FirstBytes::NONE,
    )
    .await
    {
        Ok(_) => panic!("the listener is gone"),
        Err(error) => error,
    };
    assert!(
        matches!(&error, DialError::I2p(fault) if fault.is_destinations()),
        "{error}"
    );
    assert!(
        commands_like(&bridge, "STREAM CONNECT")
            .last()
            .unwrap()
            .ends_with(&format!("DESTINATION={}", them.hash().b32_host()))
    );
    dialer.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn accepts_failing_after_their_ok_back_off() {
    let bridge = SamBridgeDouble::new();
    let (dialer, listener) = (leg(&bridge), leg(&bridge));
    dialer.prepare().await.unwrap();
    listener.prepare().await.unwrap();
    let them = listener.local_hash().unwrap();
    bridge.set_fail_accepts(true);
    let started = tokio::time::Instant::now();
    let listening = Inbound::listen(&listener, 0, false).await.unwrap();
    let accepting = tokio::spawn(async move {
        let accepted = listening.accept_identified().await.map(|(_, peer)| peer);
        (listening, accepted)
    });
    // Each failure waits longer before the next accept is opened.
    let failures = 6;
    bridge
        .wait_for(|state| {
            state
                .commands()
                .iter()
                .filter(|line| line.starts_with("STREAM ACCEPT"))
                .count()
                == failures
        })
        .await;
    let waited: std::time::Duration = (1..failures as u32)
        .map(|failures| crate::pipe::cooldown_from(ACCEPT_RETRY_FIRST, failures))
        .sum();
    assert!(started.elapsed() >= waited, "{:?}", started.elapsed());
    // One connection per accept and nothing else; the session stayed up.
    assert_eq!(connects(&bridge), 2 + failures);
    assert!(listener.local_destination().is_some());

    bridge.set_fail_accepts(false);
    bridge
        .wait_for(|state| state.waiting_accepts(them) == 1)
        .await;
    let _outgoing = dialer.dial(&them.b32_host(), 0).await.unwrap();
    let (_listening, peer) = accepting.await.unwrap();
    assert_eq!(
        peer.unwrap(),
        Some(PeerIdentity::I2p(dialer.local_hash().unwrap()))
    );
    dialer.shutdown().await;
    listener.shutdown().await;
}

#[tokio::test]
async fn callers_share_one_session_create_and_never_abandon_it() {
    let bridge = SamBridgeDouble::new();
    bridge.set_hold_sessions(true);
    let leg = leg(&bridge);
    let mut state = leg.session_state();
    let preparing: Vec<_> = (0..3)
        .map(|_| {
            let leg = leg.clone();
            tokio::spawn(async move { leg.prepare().await })
        })
        .collect();
    bridge
        .wait_for(|state| {
            state
                .commands()
                .iter()
                .any(|line| line.starts_with("SESSION CREATE"))
        })
        .await;
    assert_eq!(*state.borrow_and_update(), SessionState::Creating);
    // A caller that gives up leaves the attempt running.
    let mut preparing = preparing.into_iter();
    let gave_up = preparing.next().unwrap();
    gave_up.abort();
    assert!(gave_up.await.unwrap_err().is_cancelled());
    assert_eq!(*state.borrow_and_update(), SessionState::Creating);

    bridge.set_hold_sessions(false);
    for waiting in preparing {
        waiting.await.unwrap().unwrap();
    }
    let session = up(&mut state).await;
    assert_eq!(Some(session.destination), leg.local_destination());
    assert_eq!(commands_like(&bridge, "SESSION CREATE").len(), 1);
    assert_eq!(connects(&bridge), 1);

    // A session asked for by a caller that left still comes up.
    let bridge = SamBridgeDouble::new();
    bridge.set_hold_sessions(true);
    let leg = super::tests::leg(&bridge);
    let gave_up = tokio::spawn({
        let leg = leg.clone();
        async move { leg.prepare().await }
    });
    bridge
        .wait_for(|state| {
            state
                .commands()
                .iter()
                .any(|line| line.starts_with("SESSION CREATE"))
        })
        .await;
    gave_up.abort();
    bridge.set_hold_sessions(false);
    up(&mut leg.session_state()).await;
    leg.prepare().await.unwrap();
    assert_eq!(commands_like(&bridge, "SESSION CREATE").len(), 1);
    leg.shutdown().await;
}

#[tokio::test]
async fn a_listener_or_an_open_stream_keeps_the_session_through_retire() {
    let bridge = SamBridgeDouble::new();
    let (dialer, listener) = (leg(&bridge), leg(&bridge));
    dialer.prepare().await.unwrap();
    listener.prepare().await.unwrap();
    let them = listener.local_hash().unwrap();
    let listening = Inbound::listen(&listener, 0, false).await.unwrap();
    bridge
        .wait_for(|state| state.waiting_accepts(them) == 1)
        .await;

    // A listener with no stream keeps its destination.
    assert!(!listener.retire_unused().await);
    assert_eq!(listener.local_hash(), Some(them));

    let outgoing = dialer.dial(&them.b32_host(), 0).await.unwrap();
    let incoming = listening.accept().await.unwrap();
    // An open stream keeps the dialer's session, and the accepted one the
    // listener's once the listener is gone.
    let me = dialer.local_hash();
    assert!(!dialer.retire_unused().await);
    assert_eq!(dialer.local_hash(), me);
    drop(listening);
    assert!(!listener.retire_unused().await);
    assert_eq!(listener.local_hash(), Some(them));

    // With none left, retire lets each go.
    drop(incoming);
    drop(outgoing);
    assert!(listener.retire_unused().await);
    assert!(dialer.retire_unused().await);
    assert!(listener.local_hash().is_none());
    assert!(dialer.local_hash().is_none());
    dialer.shutdown().await;
    listener.shutdown().await;
}

#[tokio::test]
async fn bytes_after_the_reply_stay_in_the_stream() {
    // On connect: the OK and the peer's first bytes in one write.
    let bridge = SamBridgeDouble::new();
    let (dialer, listener) = (leg(&bridge), leg(&bridge));
    dialer.prepare().await.unwrap();
    listener.prepare().await.unwrap();
    let them = listener.local_hash().unwrap();
    let listening = Inbound::listen(&listener, 0, false).await.unwrap();
    bridge
        .wait_for(|state| state.waiting_accepts(them) == 1)
        .await;
    bridge.script(
        SamCommand::StreamConnect,
        Scripted::Line("STREAM STATUS RESULT=OK\nearly".into()),
    );
    let mut outgoing = dialer.dial(&them.b32_host(), 0).await.unwrap();
    let mut early = [0u8; 6];
    outgoing.read_exact(&mut early).await.unwrap();
    assert_eq!(&early, b"early\n");
    // The stream carries on past them.
    let mut incoming = listening.accept().await.unwrap().stream;
    incoming.write_all(b"later").await.unwrap();
    let mut later = [0u8; 5];
    outgoing.read_exact(&mut later).await.unwrap();
    assert_eq!(&later, b"later");
    bridge
        .wait_for(|state| state.waiting_accepts(them) == 1)
        .await;
    drop(listening);

    // On accept: the OK, the peer's line and its first bytes in one write.
    let peer = destination(40);
    let mut reply = format!("STREAM STATUS RESULT=OK\n{}\n", peer.as_base64()).into_bytes();
    reply.extend_from_slice(b"first bytes");
    bridge.script(SamCommand::StreamAccept, Scripted::Raw(reply));
    let listening = Inbound::listen(&listener, 0, false).await.unwrap();
    let (mut accepted, identity) = listening.accept_identified().await.unwrap();
    assert_eq!(identity, Some(PeerIdentity::I2p(peer.hash())));
    let mut bytes = Vec::new();
    accepted.stream.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, b"first bytes");
    dialer.shutdown().await;
    listener.shutdown().await;
}

#[tokio::test]
async fn a_dial_brings_the_session_up_and_a_session_coming_up_says_so() {
    let bridge = SamBridgeDouble::new();
    bridge.set_hold_sessions(true);
    let leg = leg(&bridge);
    assert!(leg.unready().is_none());
    let dialing = tokio::spawn({
        let leg = leg.clone();
        async move { leg.dial("site.i2p", 80).await }
    });
    bridge
        .wait_for(|state| {
            state
                .commands()
                .iter()
                .any(|line| line.starts_with("SESSION CREATE"))
        })
        .await;
    let Some(unready) = leg.unready() else {
        panic!("a session coming up is not ready");
    };
    assert!(
        matches!(
            crate::HopFault::of(&unready),
            Some(crate::HopFault::I2pSessionCreating { .. })
        ),
        "{unready}"
    );
    bridge.set_hold_sessions(false);
    // No one is at the name: the dial reached the router, which said so.
    let dialed = dialing.await.unwrap();
    assert!(
        dial_fault(&dialed).is_some_and(|fault| fault.is_destinations()),
        "the dial did not reach the router"
    );
    assert!(leg.unready().is_none());
    assert!(leg.local_destination().is_some());
    assert_eq!(commands_like(&bridge, "STREAM CONNECT").len(), 1);
    assert!(commands_like(&bridge, "NAMING LOOKUP NAME=site").is_empty());
    leg.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn an_unreachable_bridge_is_named_as_one_and_a_whole_destination_is_never_shown() {
    let bridge = SamBridgeDouble::new();
    bridge.set_reachable(false);
    let leg = leg(&bridge);
    // The first attempt is refused as unreachable, and so is the one held
    // back after it.
    let error = leg.prepare().await.unwrap_err();
    assert!(bridge_unreachable(&error), "{error}");
    let error = leg.prepare().await.unwrap_err();
    assert!(bridge_unreachable(&error), "{error}");

    bridge.set_reachable(true);
    tokio::time::advance(retry(2)).await;
    leg.prepare().await.unwrap();
    let whole = destination(9).as_base64().to_owned();
    bridge.script(
        SamCommand::StreamConnect,
        Scripted::Result("CANT_REACH_PEER".into()),
    );
    let Err(error) = leg.dial(&whole, 80).await else {
        panic!("a refused stream dialled");
    };
    assert!(!error.to_string().contains(&whole), "{error}");
    leg.shutdown().await;
}
