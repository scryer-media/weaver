// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::i2p::contract::{I2pNetwork, LegUnderTest};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weaver_i2p_proto::DestHash;
use weaver_i2p_proto::session::{DatagramKind, Origin, Unsupported};
use weaver_i2p_router::address::loopback::Network;

const RAW: DatagramKinds = DatagramKinds::NONE.with(DatagramKind::Raw);

crate::i2p_leg_contract!(Harness::new());

#[tokio::test]
async fn cancelled_prepare_and_shutdown_while_starting_do_not_publish_a_session() {
    let network = Network::new();
    network.hold_sessions(true);
    let leg = BuiltInLeg::new(network.handle(), I2pSessionOptions::default()).unwrap();
    let state = leg.session_state();
    let mut open = leg.prepare();
    assert!(
        open.as_mut()
            .poll(&mut Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    assert_eq!(*state.borrow(), SessionState::Creating);
    assert!(!leg.retire_unused().await);
    drop(open);
    assert_eq!(*state.borrow(), SessionState::Down);
    let mut again = leg.prepare();
    assert!(
        again
            .as_mut()
            .poll(&mut Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    let (result, ()) = tokio::join!(again, leg.shutdown());
    assert!(result.is_err());
    assert_eq!(*state.borrow(), SessionState::Down);
    assert!(leg.prepare().await.is_err());
}

#[tokio::test]
async fn shutdown_invalidates_listener_and_non_i2p_dials_never_open_the_router() {
    let network = Network::new();
    let leg = BuiltInLeg::new(network.handle(), I2pSessionOptions::default()).unwrap();
    for (host, cause) in [
        ("127.0.0.1", NameFault::Invalid),
        ("localhost", NameFault::Invalid),
        ("unrouted.example", NameFault::Invalid),
        ("not-known.i2p", NameFault::Unknown),
    ] {
        let Err(error) = leg.dial(host, 80).await else {
            panic!("{host} was dialled")
        };
        assert!(
            matches!(
                crate::HopFault::of(&error),
                Some(crate::HopFault::Dial(failed))
                    if matches!(**failed, DialError::I2p(Fault::Name(said)) if said == cause)
            ),
            "{host}: {error}"
        );
    }
    assert!(network.sessions_asked().is_empty());
    assert!(Inbound::bind_datagrams(&leg, 80).await.is_err());
    leg.prepare().await.unwrap();
    let listener = Inbound::listen(&leg, 0, false).await.unwrap();
    leg.retire().await;
    assert!(matches!(*leg.session_state().borrow(), SessionState::Up(_)));
    leg.shutdown().await;
    assert!(listener.accept().await.is_err());
}

// Knows one name, and records each it was asked for.
struct Beyond {
    known: DestHash,
    asked: parking_lot::Mutex<Vec<String>>,
}

#[async_trait]
impl NameLookup for Beyond {
    async fn hash_of(&self, name: &str) -> Option<DestHash> {
        self.asked.lock().push(name.to_owned());
        (name == "book.i2p").then_some(self.known)
    }
}

// The table answers first; what it has not is asked for beyond it, in the
// form names are kept in; and a name neither has starts no session.
#[tokio::test]
async fn a_name_the_table_has_not_is_looked_for_beyond_it() {
    let harness = Harness::new();
    let peer = harness.leg(I2pSessionOptions::default());
    peer.route.prepare().await.unwrap();
    let SessionState::Up(at) = peer.leg.session_state().borrow().clone() else {
        panic!("the peer has no session")
    };
    harness.add_name("table.i2p", at.destination.clone());
    let known = at.destination.hash();
    let beyond = Arc::new(Beyond {
        known,
        asked: Default::default(),
    });
    let leg = BuiltInLeg::with_names(
        harness.network.handle(),
        I2pSessionOptions::default(),
        harness.names.clone(),
    )
    .with_lookup(beyond.clone());
    let sessions = harness.sessions_asked().len();
    let Err(DialError::I2p(Fault::Name(NameFault::Unknown))) = leg
        .open(Peer::Name("no.i2p"), 80, Caller::SHARED, FirstBytes::NONE)
        .await
    else {
        panic!("an unknown name was dialled")
    };
    assert_eq!(harness.sessions_asked().len(), sessions);
    leg.prepare().await.unwrap();
    let listening = peer.leg.listen().await.unwrap();
    for name in ["table.i2p", "Book.I2P"] {
        harness.accepting(known).await;
        let (opened, taken) = tokio::join!(
            leg.open(Peer::Name(name), 80, Caller::SHARED, FirstBytes::NONE),
            listening.accept(),
        );
        assert!(opened.is_ok() && taken.is_ok(), "{name}");
    }
    assert_eq!(*beyond.asked.lock(), ["no.i2p", "book.i2p"]);
}

struct Harness {
    network: Network,
    names: Arc<NamesLock>,
}

impl Harness {
    fn new() -> Self {
        let network = Network::new();
        let names = network.handle().names().unwrap();
        Self {
            network,
            names: Arc::new(NamesLock::new(names)),
        }
    }
}

fn observed(value: Shape) -> TunnelShape {
    TunnelShape::new(
        value.quantity.into(),
        value.length.into(),
        value.variance.into(),
    )
    .unwrap()
}

#[async_trait]
impl I2pNetwork for Harness {
    fn leg(&self, options: I2pSessionOptions) -> LegUnderTest {
        let route = Arc::new(BuiltInLeg::with_names(
            self.network.handle(),
            options,
            self.names.clone(),
        ));
        LegUnderTest {
            leg: route.clone(),
            route,
        }
    }

    fn hold_sessions(&self, hold: bool) {
        self.network.hold_sessions(hold);
    }

    fn set_available(&self, available: bool) {
        self.network.set_available(available);
    }

    fn add_name(&self, name: &str, destination: Destination) {
        self.names.lock().set(name, destination.hash()).unwrap();
    }

    fn sessions_asked(&self) -> Vec<I2pSessionOptions> {
        self.network
            .sessions_asked()
            .into_iter()
            .map(|options| I2pSessionOptions {
                inbound: observed(options.inbound),
                outbound: observed(options.outbound),
            })
            .collect()
    }

    async fn accepting(&self, hash: DestHash) {
        self.network.accepting(hash, true).await;
    }

    async fn not_accepting(&self, hash: DestHash) {
        self.network.accepting(hash, false).await;
    }

    fn end_sessions(&self) {
        self.network.end_sessions();
    }
}

#[test]
fn an_open_failure_names_its_cause_in_the_dial_error() {
    use weaver_i2p_router::address::{LeaseSetType, Refusal, Unreached};
    assert!(matches!(
        failed(Error::Open(Unreached::Unanswered)),
        DialError::I2p(Fault::Unreached(Unreached::Unanswered))
    ));
    let refused_type = Unreached::Refused(Refusal::Format(LeaseSetType::Original));
    assert!(matches!(
        failed(Error::Open(refused_type)),
        DialError::I2p(Fault::Unreached(cause)) if cause == refused_type
    ));
    assert!(matches!(
        failed(Error::Down),
        DialError::I2p(Fault::Lost(Lost::RouterDown(RouterDownCause::Ended)))
    ));
    assert!(matches!(
        failed(Error::Name(names::Error::UnknownName)),
        DialError::I2p(Fault::Name(NameFault::Unknown))
    ));
}

// What the leg answers of itself, read back from the engine's error.
fn built_in(error: &TunnelError) -> Option<BuiltInFault> {
    match crate::HopFault::of(error)? {
        crate::HopFault::I2pBuiltIn(fault) => Some(*fault),
        _ => None,
    }
}

#[tokio::test]
async fn the_leg_names_its_own_state_apart_from_the_routers() {
    let network = Network::new();
    let leg = BuiltInLeg::new(network.handle(), I2pSessionOptions::default()).unwrap();
    // No address was opened: the leg has none, and the router is up.
    let Err(error) = I2pLeg::listen(&leg).await else {
        panic!("a leg with no address listened")
    };
    assert_eq!(built_in(&error), Some(BuiltInFault::NoAddress), "{error}");
    let Err(error) = I2pLeg::open(
        &leg,
        Peer::Hash(DestHash::new([7; 32])),
        80,
        Caller::SHARED,
        crate::i2p::session::FirstBytes::NONE,
    )
    .await
    else {
        panic!("a leg with no address opened")
    };
    assert!(
        matches!(
            error,
            DialError::I2p(Fault::NoSession(NoSessionCause::NotOpened))
        ),
        "{error}"
    );
    leg.shutdown().await;
    for error in [
        leg.prepare().await.unwrap_err(),
        I2pLeg::listen(&leg)
            .await
            .err()
            .expect("a shut leg listened"),
    ] {
        assert_eq!(built_in(&error), Some(BuiltInFault::LegClosed), "{error}");
    }
    for error in [
        I2pLeg::open(
            &leg,
            Peer::Hash(DestHash::new([7; 32])),
            80,
            Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await
        .err()
        .expect("a shut leg opened"),
        I2pLeg::bind_datagrams(&leg, 6881, RAW)
            .await
            .err()
            .expect("a shut leg bound a port"),
    ] {
        assert!(
            matches!(
                error,
                DialError::I2p(Fault::NoSession(NoSessionCause::Shut))
            ),
            "{error}"
        );
    }
}

// Each table the router says is full is named apart.
#[test]
fn a_full_router_names_its_table() {
    for (error, table) in [
        (Error::Busy, Table::Address),
        (Error::Sessions, Table::Sessions),
        (Error::Records, Table::Records),
        (Error::Name(names::Error::Full), Table::Names),
        (Error::Listener(ListenerCause::PortTaken), Table::Ports),
    ] {
        assert!(
            matches!(failed(error), DialError::I2p(Fault::Busy(named)) if named == table),
            "{error}"
        );
    }
}

// Of the router's listener causes only a port bound already is busy; a
// listener let go is the address's listening ended.
#[test]
fn only_a_taken_port_is_a_busy_listener() {
    for (cause, expected) in [
        (ListenerCause::PortTaken, Fault::Busy(Table::Ports)),
        (ListenerCause::ChannelClosed, Fault::Lost(Lost::Closed)),
        (ListenerCause::ListenFailed, Fault::Lost(Lost::Closed)),
    ] {
        assert_eq!(fault(Error::Listener(cause)), expected, "{cause:?}");
    }
}

#[tokio::test]
async fn a_datagram_port_bound_twice_is_busy_as_the_router_says_it() {
    let network = Network::new();
    let leg = BuiltInLeg::new(network.handle(), I2pSessionOptions::default()).unwrap();
    leg.prepare().await.unwrap();
    let _bound = I2pLeg::bind_datagrams(&leg, 6881, RAW).await.unwrap();
    let Err(error) = I2pLeg::bind_datagrams(&leg, 6881, RAW).await else {
        panic!("a bound port was bound again")
    };
    assert!(
        matches!(error, DialError::I2p(Fault::Busy(Table::Ports))),
        "{error}"
    );
    // One mapping for the router's answer, wherever it comes from.
    assert!(matches!(
        failed(Error::Listener(ListenerCause::PortTaken)),
        DialError::I2p(Fault::Busy(Table::Ports))
    ));
}

// A DHT node binds its query port for Datagram1 and the next for raw
// replies; a kind no port receives is refused by name, and an empty set
// as the router refuses it.
#[tokio::test]
async fn a_datagram_port_takes_only_kinds_the_router_receives() {
    let network = Network::new();
    let leg = BuiltInLeg::new(network.handle(), I2pSessionOptions::default()).unwrap();
    leg.prepare().await.unwrap();
    let capabilities = I2pLeg::capabilities(&leg);
    assert!(
        capabilities.takes.has(DatagramKind::Datagram1)
            && capabilities.takes.has(DatagramKind::Raw)
    );
    for kind in DatagramKind::ALL {
        assert!(capabilities.sends.has(kind), "{kind:?}");
    }
    for kind in [DatagramKind::Datagram2, DatagramKind::Datagram3] {
        assert!(!capabilities.takes.has(kind), "{kind:?}");
    }
    let signed = DatagramKinds::NONE.with(DatagramKind::Datagram1);
    let _queries = I2pLeg::bind_datagrams(&leg, 6881, signed).await.unwrap();
    let _replies = I2pLeg::bind_datagrams(&leg, 6882, RAW).await.unwrap();
    for (takes, kind) in [
        (RAW.with(DatagramKind::Datagram2), DatagramKind::Datagram2),
        (
            signed.with(DatagramKind::Datagram3),
            DatagramKind::Datagram3,
        ),
    ] {
        let Err(error) = I2pLeg::bind_datagrams(&leg, 6883, takes).await else {
            panic!("{kind:?} was bound")
        };
        assert!(
            matches!(error, DialError::I2p(Fault::Unsupported(Unsupported::Datagrams(k))) if k == kind),
            "{error}"
        );
    }
    let Err(error) = I2pLeg::bind_datagrams(&leg, 6883, DatagramKinds::NONE).await else {
        panic!("a port that takes nothing was bound")
    };
    assert!(matches!(error, DialError::I2p(Fault::Settings)), "{error}");
}

#[tokio::test]
async fn a_names_table_held_through_a_panic_still_answers_by_name() {
    let harness = Harness::new();
    let names = harness.names.clone();
    let _ = std::thread::spawn(move || {
        let _held = names.lock();
        panic!("held through a panic");
    })
    .join();
    assert!(!harness.names.is_locked());
    let leg = harness.leg(I2pSessionOptions::default()).leg;
    let Err(error) = leg
        .open(
            Peer::Name("not-known.i2p"),
            80,
            Caller::SHARED,
            crate::i2p::session::FirstBytes::NONE,
        )
        .await
    else {
        panic!("an unknown name was opened")
    };
    assert!(
        matches!(error, DialError::I2p(Fault::Name(NameFault::Unknown))),
        "{error}"
    );
}

#[test]
fn a_router_that_cannot_start_says_why() {
    let reasons = [
        Reason::NeedsSources,
        Reason::InvalidSources,
        Reason::BootstrapFailed,
        Reason::UnreadableIdentity,
        Reason::NoTransport,
        Reason::Storage,
        Reason::RandomUnavailable,
        Reason::LocalRecord,
    ];
    let said: std::collections::HashSet<String> = reasons
        .into_iter()
        .map(|reason| RouterUnavailable::Blocked(reason).to_string())
        .collect();
    assert_eq!(said.len(), reasons.len(), "{said:?}");
    // An open on the session carries the same reason, past the leg.
    for (reason, blocked) in [
        (Reason::NeedsSources, Blocked::NeedsSources),
        (Reason::InvalidSources, Blocked::InvalidSources),
        (Reason::BootstrapFailed, Blocked::BootstrapFailed),
        (Reason::UnreadableIdentity, Blocked::UnreadableIdentity),
        (Reason::NoTransport, Blocked::NoTransport),
        (Reason::Storage, Blocked::Storage),
        (Reason::LocalRecord, Blocked::LocalRecord),
    ] {
        assert_eq!(
            RouterUnavailable::Blocked(reason).fault(),
            Fault::Lost(Lost::RouterDown(RouterDownCause::Blocked(blocked)))
        );
    }
    let error: TunnelError = RouterUnavailable::Failed.into();
    assert_eq!(
        built_in(&error),
        Some(BuiltInFault::Unavailable(RouterUnavailable::Failed))
    );
}

fn hash_of(leg: &BuiltInLeg) -> DestHash {
    match &*leg.session_state().borrow() {
        SessionState::Up(session) => session.destination.hash(),
        other => panic!("no session: {other:?}"),
    }
}

// A raw datagram one address sends reaches the other's port bound for raw,
// with protocol 18's kind and both ports, carried by the sender's session;
// sent to a port bound for Datagram1 it is never handed on. A Datagram1
// sent beside it reaches the port that takes it, not the raw one.
#[tokio::test]
async fn a_raw_datagram_reaches_only_a_port_bound_for_raw_on_another_address() {
    let network = Network::new();
    let asker = BuiltInLeg::new(network.handle(), I2pSessionOptions::default()).unwrap();
    let answerer = BuiltInLeg::new(network.handle(), I2pSessionOptions::default()).unwrap();
    asker.prepare().await.unwrap();
    answerer.prepare().await.unwrap();
    let (asker_hash, answerer_hash) = (hash_of(&asker), hash_of(&answerer));
    let signed = DatagramKinds::NONE.with(DatagramKind::Datagram1);
    let queries = I2pLeg::bind_datagrams(&asker, 7000, signed).await.unwrap();
    let replies = I2pLeg::bind_datagrams(&asker, 7001, RAW).await.unwrap();
    let from = I2pLeg::bind_datagrams(&answerer, 9000, signed)
        .await
        .unwrap();
    // Raw to the Datagram1 port first: it must not come out there.
    for (to_port, payload) in [(7000, &b"misdirected"[..]), (7001, b"reply")] {
        let sent = from
            .send(Peer::Hash(asker_hash), to_port, Sender::Raw, payload)
            .unwrap();
        assert_eq!(sent, asker_hash);
    }
    from.send(Peer::Hash(asker_hash), 7000, Sender::Repliable, b"query")
        .unwrap();
    let raw = replies.recv().await.unwrap();
    assert_eq!(
        (raw.kind, raw.peer, raw.from_port, &raw.payload[..]),
        (
            DatagramKind::Raw,
            Origin::Known(answerer_hash),
            9000,
            &b"reply"[..]
        )
    );
    // The Datagram1 sent after the misdirected raw one is the next and only
    // datagram the query port hands on.
    let query = queries.recv().await.unwrap();
    assert_eq!(
        (query.kind, query.peer, query.from_port, &query.payload[..]),
        (
            DatagramKind::Datagram1,
            Origin::Known(answerer_hash),
            9000,
            &b"query"[..]
        )
    );
    from.send(Peer::Hash(asker_hash), 7001, Sender::Raw, b"last")
        .unwrap();
    assert_eq!(&replies.recv().await.unwrap().payload[..], b"last");
}

/// The marked reader is waiting before the first half is written, and one
/// read gives it all eight bytes: it was not woken for the first four.
async fn held(
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
) {
    let mut bytes = [0; 64];
    let (read, ()) = tokio::join!(biased; reader.read(&mut bytes), async {
        writer.write_all(b"half").await.unwrap();
        writer.flush().await.unwrap();
        writer.write_all(b"full").await.unwrap();
        writer.flush().await.unwrap();
    });
    assert_eq!(&bytes[..read.unwrap()], b"halffull");
}

#[tokio::test]
async fn built_in_streams_carry_the_router_read_mark() {
    let network = Network::new();
    let [dialer, peer] =
        [(); 2].map(|()| BuiltInLeg::new(network.handle(), I2pSessionOptions::default()).unwrap());
    dialer.prepare().await.unwrap();
    peer.prepare().await.unwrap();
    let them = hash_of(&peer);
    let listener = I2pLeg::listen(&peer).await.unwrap();
    network.accepting(them, true).await;
    let dialed = I2pLeg::open(
        &dialer,
        Peer::Hash(them),
        80,
        Caller::SHARED,
        FirstBytes::NONE,
    )
    .await
    .unwrap();
    let mut outgoing = dialed.stream;
    outgoing.write_all(b"open").await.unwrap();
    outgoing.flush().await.unwrap();
    let (accepted, _) = listener.accept_identified().await.unwrap();
    let mut incoming = accepted.stream;
    let mut open = [0; 4];
    incoming.read_exact(&mut open).await.unwrap();
    assert_eq!(&open, b"open");

    let dialed_mark = dialed.read_mark.expect("a dialled stream carries a mark");
    let accepted_mark = accepted
        .read_mark
        .expect("an accepted stream carries a mark");
    accepted_mark.set(8);
    held(&mut outgoing, &mut incoming).await;
    dialed_mark.set(8);
    held(&mut incoming, &mut outgoing).await;
    dialer.shutdown().await;
    peer.shutdown().await;
}
