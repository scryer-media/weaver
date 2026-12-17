use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::fixture::{SamBridgeDouble, SamCommand, Scripted, destination};
use super::*;
use crate::{
    TunnelError, TunnelProvider,
    pipe::{Inbound, PeerIdentity, PortForwarding},
};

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
        DestinationHash::from_b32_host(&host.to_uppercase()),
        Some(destination.hash())
    );
    assert_eq!(
        Destination::from_base64(destination.as_base64()).unwrap(),
        destination
    );
    // Logs see the start of the name, never the destination.
    let shown = format!("{destination:?}");
    assert!(shown.contains("y7oyormm"), "{shown}");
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
                 i2cp.leaseSetEncType=4,0 inbound.quantity=2 outbound.quantity=4 \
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
    assert_eq!(leg.kind(), None);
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
    let listening = listener.listen(6881, true).await.unwrap();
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
    // The port is not carried; only the destination is.
    let connects_sent = commands_like(&bridge, "STREAM CONNECT");
    let them_base64 = listener.local_destination().unwrap();
    assert_eq!(connects_sent.len(), 1);
    assert!(connects_sent[0].ends_with(&format!(" DESTINATION={}", them_base64.as_base64())));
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
async fn names_are_looked_up_at_the_router_and_answers_cached() {
    let bridge = SamBridgeDouble::new();
    let tracker = destination(77);
    bridge.add_name("tracker.i2p", tracker.clone());
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();

    assert_eq!(leg.lookup("Tracker.I2P").await.unwrap(), tracker);
    assert_eq!(leg.lookup("tracker.i2p").await.unwrap(), tracker);
    assert_eq!(
        commands_like(&bridge, "NAMING LOOKUP NAME=tracker.i2p").len(),
        1
    );
    // A `.b32.i2p` name resolves too.
    assert_eq!(
        leg.lookup(&tracker.hash().b32_host()).await.unwrap(),
        tracker
    );

    // A failure is not cached, and leaves the session up.
    for _ in 0..2 {
        assert!(matches!(
            leg.lookup("missing.i2p").await,
            Err(TunnelError::Dial { .. })
        ));
    }
    assert_eq!(
        commands_like(&bridge, "NAMING LOOKUP NAME=missing.i2p").len(),
        2
    );
    assert!(leg.local_destination().is_some());

    // An answer that does not hash to the `.b32.i2p` name asked is refused,
    // and not cached.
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
                matches!(leg.dial(host, 80).await, Err(TunnelError::Dial { .. })),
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
    assert!(error.to_string().contains("longer than"), "{error}");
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
    assert!(error.to_string().contains("malformed"), "{error}");
}

#[tokio::test]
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
    let listening = listener.listen(0, false).await.unwrap();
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

#[tokio::test]
async fn a_dropped_session_fails_closed_until_prepared_again() {
    let bridge = SamBridgeDouble::new();
    let (dialer, listener) = (leg(&bridge), leg(&bridge));
    dialer.prepare().await.unwrap();
    listener.prepare().await.unwrap();
    let them = listener.local_hash().unwrap();
    bridge.add_name("site.i2p", listener.local_destination().unwrap());
    let listening = listener.listen(0, false).await.unwrap();
    bridge
        .wait_for(|state| state.waiting_accepts(them) == 1)
        .await;
    let old = bridge.state(|state| state.session_ids());

    bridge.drop_sessions();
    dialer.session_ended().await;
    listener.session_ended().await;

    // Nothing is dialled, accepted or looked up, and nothing reaches the
    // bridge, until a prepare.
    let before = connects(&bridge);
    assert!(dialer.local_destination().is_none());
    assert!(dialer.dial("site.i2p", 80).await.is_err());
    assert!(dialer.lookup("other.i2p").await.is_err());
    assert!(listening.accept().await.is_err());
    assert!(listening.accept().await.is_err());
    assert!(listener.listen(0, false).await.is_err());
    assert_eq!(connects(&bridge), before);

    // Prepare brings a new session up, under a new destination.
    dialer.prepare().await.unwrap();
    listener.prepare().await.unwrap();
    let new = bridge.state(|state| state.session_ids());
    assert!(new.iter().all(|id| !old.contains(id)), "{old:?} {new:?}");
    let them = listener.local_hash().unwrap();
    let listening = listener.listen(0, false).await.unwrap();
    bridge
        .wait_for(|state| state.waiting_accepts(them) == 1)
        .await;
    let mut outgoing = dialer.dial(&them.b32_host(), 80).await.unwrap();
    outgoing.write_all(b"again").await.unwrap();
    let mut incoming = listening.accept().await.unwrap().stream;
    let mut again = [0u8; 5];
    incoming.read_exact(&mut again).await.unwrap();
    assert_eq!(&again, b"again");
    dialer.shutdown().await;
    listener.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_session_backs_off_before_trying_again() {
    let bridge = SamBridgeDouble::new();
    bridge.script(
        SamCommand::SessionCreate,
        Scripted::Result("I2P_ERROR".into()),
    );
    let leg = leg(&bridge);
    let error = leg.prepare().await.unwrap_err();
    assert!(error.to_string().contains("I2P_ERROR"), "{error}");
    assert_eq!(connects(&bridge), 1);

    // Within the cooldown, prepare fails at once and sends nothing.
    assert!(leg.prepare().await.is_err());
    tokio::time::advance(crate::pipe::cooldown(1) / 2).await;
    assert!(leg.prepare().await.is_err());
    assert_eq!(connects(&bridge), 1);

    tokio::time::advance(crate::pipe::cooldown(1)).await;
    leg.prepare().await.unwrap();
    assert_eq!(connects(&bridge), 2);
    leg.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn backoff_grows_with_each_failure() {
    let bridge = SamBridgeDouble::new();
    bridge.set_reachable(false);
    let leg = leg(&bridge);
    assert!(leg.prepare().await.is_err());
    tokio::time::advance(crate::pipe::cooldown(1)).await;
    assert!(leg.prepare().await.is_err());
    assert_eq!(connects(&bridge), 2);
    // The second failure waits longer than the first.
    tokio::time::advance(crate::pipe::cooldown(1)).await;
    assert!(leg.prepare().await.is_err());
    assert_eq!(connects(&bridge), 2);
    bridge.set_reachable(true);
    tokio::time::advance(crate::pipe::cooldown(2) - crate::pipe::cooldown(1)).await;
    leg.prepare().await.unwrap();
    assert_eq!(connects(&bridge), 3);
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

#[tokio::test]
async fn a_refused_stream_is_the_destinations_failure() {
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    leg.prepare().await.unwrap();
    // A destination with no accept waiting cannot be reached.
    let nobody = destination(99);
    bridge.add_name("nobody.i2p", nobody);
    assert!(matches!(
        leg.dial("nobody.i2p", 80).await,
        Err(TunnelError::Dial { .. })
    ));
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
    // A reply with no RESULT succeeds, as libtorrent's does.
    assert!(Reply::parse("HELLO REPLY VERSION=3.1", ("HELLO", "REPLY")).is_ok());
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
        ("PEER_NOT_FOUND", SamResult::Unknown),
    ] {
        let line = format!("STREAM STATUS RESULT={result} MESSAGE=\"no route\"");
        match Reply::parse(&line, ("STREAM", "STATUS")) {
            Err(SamError::Refused(got)) => assert_eq!(got, expected, "{result}"),
            _ => panic!("{result} refused"),
        }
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
        format!("{:?}", *leg.destination_changes().borrow()),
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
        bridge.script(SamCommand::SessionCreate, Scripted::Raw(reply.into_bytes()));
        let leg = leg_with(&bridge, I2pSessionOptions::default());
        let error = leg.prepare().await.unwrap_err();
        assert!(!error.to_string().contains(&secret[..64]), "{error}");
        assert!(!format!("{error:?}").contains(&secret[..64]), "{error:?}");
        assert!(leg.local_destination().is_none());
    }
}

#[tokio::test]
async fn a_whole_destination_is_dialled_without_a_lookup() {
    let bridge = SamBridgeDouble::new();
    let (dialer, listener) = (leg(&bridge), leg(&bridge));
    dialer.prepare().await.unwrap();
    listener.prepare().await.unwrap();
    let them = listener.local_destination().unwrap();
    let listening = listener.listen(0, false).await.unwrap();
    assert!(them.as_base64().len() >= FULL_DESTINATION);
    for host in [
        them.as_base64().to_owned(),
        format!("{}.i2p", them.as_base64()),
        format!("{}.I2P", them.as_base64()),
    ] {
        bridge
            .wait_for(|state| state.waiting_accepts(them.hash()) == 1)
            .await;
        let mut outgoing = dialer.dial(&host, 0).await.unwrap();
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

    // A host as long as a destination that is not one is refused unsent.
    bridge
        .wait_for(|state| state.waiting_accepts(them.hash()) == 1)
        .await;
    let before = bridge.state(|state| (state.connects().len(), state.commands().len()));
    for host in [
        "A".repeat(FULL_DESTINATION + 1),
        "A".repeat(FULL_DESTINATION + 4),
        format!("{}.i2p", "A".repeat(600)),
        "A".repeat(MAX_COMMAND + 1),
        format!("{}!", &them.as_base64()[..FULL_DESTINATION]),
    ] {
        assert!(
            matches!(dialer.dial(&host, 0).await, Err(TunnelError::Dial { .. })),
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
        dialer.connect(&huge).await,
        Err(TunnelError::Dial { .. })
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
    let listening = listener.listen(0, false).await.unwrap();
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
    assert!(matches!(missing, Err(TunnelError::Dial { .. })));
    // All went over the one control connection, which stays up.
    assert_eq!(connects(&bridge), 1);
    assert!(leg.local_destination().is_some());
    leg.shutdown().await;
}

#[tokio::test]
async fn a_new_session_publishes_its_new_destination() {
    let bridge = SamBridgeDouble::new();
    let leg = leg(&bridge);
    let mut changes = leg.destination_changes();
    assert!(changes.borrow_and_update().is_none());
    leg.prepare().await.unwrap();
    let first = changes
        .wait_for(Option::is_some)
        .await
        .unwrap()
        .clone()
        .unwrap();
    assert_eq!(Some(first.clone()), leg.local_destination());

    bridge.drop_sessions();
    changes.wait_for(Option::is_none).await.unwrap();

    leg.prepare().await.unwrap();
    let second = changes
        .wait_for(Option::is_some)
        .await
        .unwrap()
        .clone()
        .unwrap();
    assert_ne!(first, second);
    assert_eq!(Some(second), leg.local_destination());

    leg.retire().await;
    changes.wait_for(Option::is_none).await.unwrap();
    leg.shutdown().await;
}
