use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::fake::{FakeEndpoint, FakeI2p};
use super::*;
use crate::listen::Accept;
use crate::network::I2pLeg;
use crate::peer_book::PEER_BOOK_LIMIT;
use crate::stream_connect::SingleStatAtomic;

fn transport(endpoint: &Arc<FakeEndpoint>) -> Arc<I2pTransport> {
    Arc::new(I2pTransport::new(
        Arc::clone(endpoint) as Arc<dyn I2pLeg>,
        Arc::new(PeerBook::new(PEER_BOOK_LIMIT)),
        None,
    ))
}

async fn dial(from: &I2pTransport, to: PeerHandle) -> crate::Result<Option<Link>> {
    let stat = SingleStatAtomic::default();
    let expired = AtomicBool::new(false);
    from.dial(to, Tally::new(&stat, &expired)).await
}

// A dial reaches the peer the book names, over a link of kind I2P; the
// other side takes it as a link from our destination, entered in its own
// book. Bytes cross both ways.
#[tokio::test]
async fn a_dial_reaches_the_destination_the_book_names() {
    let (a, b) = FakeI2p::pair();
    let (ours, theirs) = (transport(&a), transport(&b));
    let to = ours.intern(b.hash().unwrap()).unwrap();
    assert!(ours.may_dial(to, Transports::Any));
    let mut link = dial(&ours, to).await.unwrap().unwrap();
    assert_eq!(link.kind, ConnectionKind::I2p);
    assert_eq!(link.peer, to);

    let mut taken = theirs.acceptor().accept().await.unwrap();
    assert_eq!(taken.kind, ConnectionKind::I2p);
    assert_eq!(
        theirs.book.endpoint(taken.peer),
        Some(Endpoint::I2p(a.hash().unwrap()))
    );
    link.write.write_all(b"hello").await.unwrap();
    let mut got = [0; 5];
    taken.read.read_exact(&mut got).await.unwrap();
    assert_eq!(&got, b"hello");
    assert_eq!(b.accepted.load(Ordering::Relaxed), 1);
}

// Only an I2P peer is dialled, and only while we have a destination; an
// address, a web seed and a WebRTC peer are never.
#[tokio::test]
async fn only_an_i2p_peer_is_dialled_and_only_with_a_destination() {
    let (a, b) = FakeI2p::pair();
    let ours = transport(&a);
    let to = ours.intern(b.hash().unwrap()).unwrap();
    for other in [
        PeerHandle::from(std::net::SocketAddr::from(([192, 0, 2, 1], 6881))),
        PeerHandle::WebSeed(0),
        PeerHandle::Rtc(std::net::SocketAddr::from(([1, 2, 3, 4], 6881)).into()),
    ] {
        assert!(!ours.may_dial(other, Transports::Any), "{other}");
        assert!(dial(&ours, other).await.unwrap().is_none());
    }
    a.close();
    ours.no_local().await;
    assert!(!ours.ready());
    assert!(!ours.may_dial(to, Transports::Any));
    assert!(dial(&ours, to).await.unwrap().is_none());
    assert_eq!(a.connects.load(Ordering::Relaxed), 0);
}

// Our own destination is never entered, and a link from it is dropped
// (libtorrent `peer_list::add_i2p_peer`).
#[tokio::test]
async fn our_own_destination_is_never_a_peer() {
    let net = FakeI2p::default();
    let a = net.endpoint(1);
    let ours = transport(&a);
    let own = a.hash().unwrap();
    assert_eq!(ours.intern(own), None);
    // A link from ourselves: dropped, and the next one is taken.
    let other = net.endpoint(2);
    let _self_link = a.connect(own).await.unwrap();
    let _from_other = other.connect(own).await.unwrap();
    let taken = ours.acceptor().accept().await.unwrap();
    assert_eq!(
        ours.book.endpoint(taken.peer),
        Some(Endpoint::I2p(other.hash().unwrap()))
    );
    assert_eq!(a.accepted.load(Ordering::Relaxed), 2);
}

// A refused connect fails the dial as a connect failure, counted as one
// attempt; a slow one takes the time the endpoint gives it.
#[tokio::test(start_paused = true)]
async fn a_failed_or_slow_connect_is_counted() {
    let (a, b) = FakeI2p::pair();
    let ours = transport(&a);
    let to = ours.intern(b.hash().unwrap()).unwrap();
    a.fail_next(1);
    let stat = SingleStatAtomic::default();
    let expired = AtomicBool::new(false);
    let failed = ours.dial(to, Tally::new(&stat, &expired)).await;
    let Err(failed) = failed else {
        panic!("the dial connected");
    };
    assert!(matches!(failed, Error::I2pConnect(_)), "{failed:?}");
    assert!(failed.is_dial_failure());
    let counted = stat.snapshot();
    // The fake's refusal is a SYN no one answered.
    assert_eq!((counted.attempts, counted.timeouts), (1, 1));

    a.set_delay(Duration::from_secs(30));
    let start = tokio::time::Instant::now();
    assert!(dial(&ours, to).await.unwrap().is_some());
    assert_eq!(start.elapsed(), Duration::from_secs(30));
}

// A new destination ends every link made under the one before, both ways,
// and dials go on from the new one.
#[tokio::test]
async fn a_new_destination_ends_the_links_of_the_old() {
    let (a, b) = FakeI2p::pair();
    let (ours, theirs) = (transport(&a), transport(&b));
    let to = ours.intern(b.hash().unwrap()).unwrap();
    let mut out = dial(&ours, to).await.unwrap().unwrap();
    let mut taken = theirs.acceptor().accept().await.unwrap();

    a.open(2);
    let mut byte = [0; 1];
    let ended = out.read.read(&mut byte).await.unwrap_err();
    assert_eq!(ended.kind(), io::ErrorKind::ConnectionAborted);
    // Their side's destination is unchanged: its link ends as ours closes.
    drop(out);
    assert_eq!(taken.read.read(&mut byte).await.unwrap(), 0);

    b.open(2);
    let to = ours.intern(b.hash().unwrap()).unwrap();
    let link = dial(&ours, to).await.unwrap().unwrap();
    assert_eq!(link.kind, ConnectionKind::I2p);
    let _ = taken.write.shutdown().await;
}
