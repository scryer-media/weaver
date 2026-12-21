// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

struct ControlledSocket {
    stopped: tokio::sync::watch::Sender<bool>,
    sent: tokio::sync::mpsc::UnboundedSender<(Vec<u8>, SocketAddr)>,
    results: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<io::Result<()>>>,
    mtu: Option<u16>,
}

#[async_trait::async_trait]
impl TunnelSocket for ControlledSocket {
    async fn send_to(&self, bytes: &[u8], target: SocketAddr) -> io::Result<()> {
        self.sent.send((bytes.to_vec(), target)).unwrap();
        self.results.lock().await.recv().await.unwrap()
    }

    async fn recv_from(&self, _: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        std::future::pending().await
    }

    fn local_addr(&self) -> Option<SocketAddr> {
        Some(([192, 0, 2, 1], 6881).into())
    }

    fn link_mtu(&self) -> Option<u16> {
        self.mtu
    }

    fn is_closed(&self) -> bool {
        *self.stopped.borrow()
    }

    async fn closed(&self) {
        let _ = self.stopped.subscribe().wait_for(|stopped| *stopped).await;
    }
}

type Observed = tokio::sync::mpsc::UnboundedReceiver<(Vec<u8>, SocketAddr)>;
type SendResults = tokio::sync::mpsc::UnboundedSender<io::Result<()>>;

fn controlled(mtu: Option<u16>) -> (Arc<ControlledSocket>, Observed, SendResults) {
    let (sent, observed) = tokio::sync::mpsc::unbounded_channel();
    let (results, received) = tokio::sync::mpsc::unbounded_channel();
    (
        Arc::new(ControlledSocket {
            stopped: tokio::sync::watch::Sender::new(false),
            sent,
            results: tokio::sync::Mutex::new(received),
            mtu,
        }),
        observed,
        results,
    )
}

#[derive(Default)]
struct Woken(AtomicUsize);

impl std::task::Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn polled(
    sender: &mut dyn DatagramSend,
    bytes: &[u8],
    target: SocketAddr,
    wake: &Arc<Woken>,
) -> Poll<io::Result<usize>> {
    let waker = Waker::from(Arc::clone(wake));
    sender.poll_send_to(&mut Context::from_waker(&waker), bytes, target)
}

fn accepted(socket: &Carried, bytes: &[u8], target: SocketAddr) {
    let mut sender = socket.send_handle().unwrap();
    assert!(
        matches!(polled(&mut sender, bytes, target, &Arc::default()), Poll::Ready(Ok(len)) if len == bytes.len())
    );
}

#[tokio::test]
async fn carried_utp_acceptance_uses_the_carrier_fifo_for_async_and_polled_sends() {
    let (socket, mut observed, results) = controlled(Some(1280));
    let carried = Carried::new(socket, ([0, 0, 0, 0], 0).into(), true);
    let first = ([198, 51, 100, 1], 7001).into();
    let second = ([198, 51, 100, 2], 7002).into();
    assert_eq!(carried.link_mtu(), Some(1280));
    assert_eq!(carried.send_to(b"handshake", first).await.unwrap(), 9);
    let waker = Waker::from(Arc::new(Woken::default()));
    assert!(matches!(
        carried.sender().unwrap().poll_send_to_vectored(
            &mut Context::from_waker(&waker),
            &[IoSlice::new(b"da"), IoSlice::new(b"ta")],
            second,
        ),
        Poll::Ready(Ok(4))
    ));
    assert_eq!(
        observed.recv().await.unwrap(),
        (b"handshake".to_vec(), first)
    );
    assert!(
        observed.try_recv().is_err(),
        "only one carrier send is active"
    );
    results.send(Ok(())).unwrap();
    assert_eq!(observed.recv().await.unwrap(), (b"data".to_vec(), second));
    carried.shutdown().await.unwrap();
}

#[tokio::test]
async fn carried_utp_packet_bound_includes_the_active_send_and_wakes_the_oldest_flow() {
    let (socket, mut observed, results) = controlled(None);
    let carried = Carried::new(socket, ([0, 0, 0, 0], 0).into(), true);
    let target = ([198, 51, 100, 1], 7001).into();
    accepted(&carried, b"a", target);
    observed.recv().await.unwrap();
    for _ in 1..CARRIED_SEND_PACKETS {
        accepted(&carried, b"a", target);
    }
    let one = Arc::<Woken>::default();
    let two = Arc::<Woken>::default();
    let three = Arc::<Woken>::default();
    let mut one_sender = carried.send_handle().unwrap();
    let mut two_sender = carried.send_handle().unwrap();
    let mut three_sender = carried.send_handle().unwrap();
    assert!(polled(&mut one_sender, b"b", target, &one).is_pending());
    assert!(polled(&mut two_sender, b"c", target, &two).is_pending());
    assert!(polled(&mut three_sender, b"d", target, &three).is_pending());
    let waker = Waker::from(Arc::clone(&one));
    assert!(
        one_sender
            .poll_enqueue(
                &mut Context::from_waker(&waker),
                1,
                target,
                || panic!("a full queue must not copy a packet"),
                || panic!("a full queue must not keep a departure"),
            )
            .is_pending()
    );
    let sends = carried.sends.as_ref().unwrap();
    assert_eq!(sends.pending.lock().unwrap().count, CARRIED_SEND_PACKETS);
    results.send(Ok(())).unwrap();
    observed.recv().await.unwrap();
    assert_eq!(one.0.load(Ordering::SeqCst), 1);
    assert_eq!(two.0.load(Ordering::SeqCst), 0);
    assert_eq!(three.0.load(Ordering::SeqCst), 0);
    assert!(matches!(
        polled(&mut one_sender, b"b", target, &one),
        Poll::Ready(Ok(1))
    ));
    results.send(Ok(())).unwrap();
    observed.recv().await.unwrap();
    assert_eq!(two.0.load(Ordering::SeqCst), 1);
    assert_eq!(three.0.load(Ordering::SeqCst), 0);
    carried.shutdown().await.unwrap();
    assert_eq!(three.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn carried_utp_a_waiter_that_loses_its_room_registers_again() {
    let (socket, mut observed, results) = controlled(None);
    let carried = Carried::new(socket, ([0, 0, 0, 0], 0).into(), true);
    let target = ([198, 51, 100, 1], 7001).into();
    accepted(&carried, b"a", target);
    observed.recv().await.unwrap();
    for _ in 1..CARRIED_SEND_PACKETS {
        accepted(&carried, b"a", target);
    }
    let waiter = Arc::<Woken>::default();
    let mut sender = carried.send_handle().unwrap();
    assert!(polled(&mut sender, b"b", target, &waiter).is_pending());
    results.send(Ok(())).unwrap();
    observed.recv().await.unwrap();
    assert_eq!(waiter.0.load(Ordering::SeqCst), 1);
    accepted(&carried, b"c", target);
    assert!(polled(&mut sender, b"b", target, &waiter).is_pending());
    results.send(Ok(())).unwrap();
    observed.recv().await.unwrap();
    assert_eq!(waiter.0.load(Ordering::SeqCst), 2);
    carried.shutdown().await.unwrap();
}

#[tokio::test]
async fn carried_utp_byte_bound_includes_the_active_send() {
    let (socket, mut observed, _results) = controlled(None);
    let carried = Carried::new(socket, ([0, 0, 0, 0], 0).into(), true);
    let target = ([198, 51, 100, 1], 7001).into();
    let bytes = vec![0; 4096];
    accepted(&carried, &bytes, target);
    observed.recv().await.unwrap();
    for _ in 1..CARRIED_SEND_BYTES / bytes.len() {
        accepted(&carried, &bytes, target);
    }
    let mut sender = carried.send_handle().unwrap();
    assert!(polled(&mut sender, b"a", target, &Arc::default()).is_pending());
    {
        let pending = carried.sends.as_ref().unwrap().pending.lock().unwrap();
        assert_eq!(pending.bytes, CARRIED_SEND_BYTES);
        assert!(pending.count < CARRIED_SEND_PACKETS);
    }
    carried.shutdown().await.unwrap();
}

#[tokio::test]
async fn carried_utp_mtu_rejection_accounts_for_each_ip_family_before_acceptance() {
    for (target, headers) in [
        (SocketAddr::from(([198, 51, 100, 1], 7001)), 28),
        ("[2001:db8::1]:7001".parse().unwrap(), 48),
    ] {
        let (socket, mut observed, _results) = controlled(Some(1280));
        let carried = Carried::new(socket, ([0, 0, 0, 0], 0).into(), true);
        let oversized = vec![0; 1280 - headers + 1];
        let mut sender = carried.send_handle().unwrap();
        let Poll::Ready(Err(error)) = polled(&mut sender, &oversized, target, &Arc::default())
        else {
            panic!("the oversized packet was accepted")
        };
        assert!(weaver_torrent::network::is_message_size_error(&error));
        assert_eq!(
            carried
                .sends
                .as_ref()
                .unwrap()
                .pending
                .lock()
                .unwrap()
                .count,
            0
        );
        accepted(&carried, &oversized[..oversized.len() - 1], target);
        assert_eq!(observed.recv().await.unwrap().0.len(), 1280 - headers);
        carried.shutdown().await.unwrap();
    }
}

// A send that fails on a socket still open, as a host ENOBUFS or EPERM on
// the relay does, loses its packet; the socket rests before its next send,
// doubling from 100 ms, and carries on. A send that succeeds ends the run of
// failures.
#[tokio::test(start_paused = true)]
async fn carried_utp_a_send_error_on_an_open_socket_rests_and_carries_on() {
    // Queues `bytes` and waits for the worker to hand it to the tunnel; when
    // it did.
    async fn handed(
        carried: &Carried,
        observed: &mut Observed,
        bytes: &[u8],
    ) -> tokio::time::Instant {
        let target: SocketAddr = PEER.into();
        accepted(carried, bytes, target);
        assert_eq!(observed.recv().await.unwrap(), (bytes.to_vec(), target));
        tokio::time::Instant::now()
    }
    let failures: [fn() -> io::Error; 2] = [
        || io::Error::other("no buffer space available"),
        || io::Error::new(io::ErrorKind::PermissionDenied, "operation not permitted"),
    ];
    for failure in failures {
        let (socket, mut observed, results) = controlled(Some(1280));
        let carried = Carried::new(socket, ([0, 0, 0, 0], 0).into(), true);
        let first = handed(&carried, &mut observed, b"one").await;
        results.send(Err(failure())).unwrap();
        let second = handed(&carried, &mut observed, b"two").await;
        assert_eq!(second - first, std::time::Duration::from_millis(100));
        results.send(Err(failure())).unwrap();
        let third = handed(&carried, &mut observed, b"three").await;
        assert_eq!(third - second, std::time::Duration::from_millis(200));
        results.send(Ok(())).unwrap();
        let fourth = handed(&carried, &mut observed, b"four").await;
        assert_eq!(fourth, third, "no rest after a send that succeeded");
        results.send(Err(failure())).unwrap();
        let fifth = handed(&carried, &mut observed, b"five").await;
        assert_eq!(
            fifth - fourth,
            std::time::Duration::from_millis(100),
            "the rest starts again from the first"
        );
        results.send(Ok(())).unwrap();
        {
            let sends = carried.sends.as_ref().unwrap();
            assert!(!sends.pending.lock().unwrap().stopped);
            assert!(!*sends.terminal.borrow());
        }
        carried.shutdown().await.unwrap();
    }
}

#[test]
fn carried_send_rests_double_from_the_first_to_the_most() {
    let rests: Vec<u64> = (1..=8)
        .map(|failures| carried_send_rest(failures).as_millis() as u64)
        .collect();
    assert_eq!(rests, [100, 200, 400, 800, 1600, 3200, 5000, 5000]);
}

// A send that fails on a closed socket with no rebind ends the socket, as
// before: every later send and receive fails, and nothing queued leaves.
#[tokio::test]
async fn carried_utp_a_send_error_on_a_closed_socket_with_no_rebind_ends_it() {
    let mut first = tunnel_end(6881);
    let carried = Carried::new(first.end.clone(), ([0, 0, 0, 0], 6881).into(), true);
    let peer: SocketAddr = PEER.into();
    first.end.stopped.send_replace(true);
    accepted(&carried, b"lost", peer);
    accepted(&carried, b"queued", peer);
    let sends = carried.sends.as_ref().unwrap();
    let _ = sends.terminal.subscribe().wait_for(|ended| *ended).await;
    assert!(sends.pending.lock().unwrap().stopped);
    let receive_error = carried.recv_from(&mut [0; 1]).await.unwrap_err();
    assert_eq!(receive_error.kind(), io::ErrorKind::BrokenPipe);
    for _ in 0..2 {
        let error = carried.send_to(b"later", peer).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    }
    assert!(first.sent.try_recv().is_err(), "nothing left the socket");
    carried.shutdown().await.unwrap();
}

#[tokio::test]
async fn carried_utp_deferred_target_error_fails_only_that_packet() {
    for failure in [
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "the tunnel has no address in that destination's family",
        ),
        io::Error::new(io::ErrorKind::AddrNotAvailable, "unaddressable"),
        io::Error::new(io::ErrorKind::HostUnreachable, "unreachable"),
        io::Error::new(io::ErrorKind::NetworkUnreachable, "unreachable"),
        // Too large for the path: the next packet leaves at once.
        weaver_torrent::network::message_size_error(),
    ] {
        let (socket, mut observed, results) = controlled(Some(1280));
        let carried = Carried::new(socket, ([0, 0, 0, 0], 0).into(), true);
        let refused = "[2001:db8::1]:7001".parse().unwrap();
        let other = ([198, 51, 100, 2], 7002).into();
        accepted(&carried, b"refused", refused);
        assert_eq!(
            observed.recv().await.unwrap(),
            (b"refused".to_vec(), refused)
        );
        accepted(&carried, b"queued", other);
        results.send(Err(failure)).unwrap();
        assert_eq!(observed.recv().await.unwrap(), (b"queued".to_vec(), other));
        results.send(Ok(())).unwrap();
        assert_eq!(carried.send_to(b"later", other).await.unwrap(), 5);
        assert_eq!(observed.recv().await.unwrap(), (b"later".to_vec(), other));
        {
            let pending = carried.sends.as_ref().unwrap().pending.lock().unwrap();
            assert!(!pending.stopped);
            assert_eq!(pending.count, 1);
            assert_eq!(pending.bytes, 5);
        }
        carried.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn carried_utp_shutdown_is_joined_repeatable_and_releases_retained_socket_resources() {
    let (socket, mut observed, _results) = controlled(Some(1280));
    let weak = Arc::downgrade(&socket);
    let carried = Carried::new(socket, ([0, 0, 0, 0], 0).into(), true);
    accepted(&carried, b"blocked", ([198, 51, 100, 1], 7001).into());
    observed.recv().await.unwrap();
    let mut canceled = carried.shutdown();
    let mut survivor = carried.shutdown();
    let canceled_task = Arc::new(Woken::default());
    let canceled_task_weak = Arc::downgrade(&canceled_task);
    let canceled_wake = Waker::from(Arc::clone(&canceled_task));
    let survivor_wake = Waker::from(Arc::new(Woken::default()));
    assert!(
        canceled
            .as_mut()
            .poll(&mut Context::from_waker(&canceled_wake))
            .is_pending()
    );
    assert!(
        survivor
            .as_mut()
            .poll(&mut Context::from_waker(&survivor_wake))
            .is_pending()
    );
    drop(canceled);
    drop(canceled_wake);
    drop(canceled_task);
    assert!(canceled_task_weak.upgrade().is_none());
    survivor.await.unwrap();
    carried.shutdown().await.unwrap();
    assert!(weak.upgrade().is_none());
    assert!(carried.socket.borrow().is_none());
    assert!(carried.worker.lock().unwrap().task.is_none());
}

#[tokio::test]
async fn carried_utp_canceled_senders_unregister_while_live_senders_still_progress() {
    let (socket, mut observed, results) = controlled(None);
    let carried = Carried::new(socket, ([0, 0, 0, 0], 0).into(), true);
    let target = ([198, 51, 100, 1], 7001).into();
    accepted(&carried, b"held", target);
    observed.recv().await.unwrap();
    for _ in 1..CARRIED_SEND_PACKETS {
        accepted(&carried, b"queued", target);
    }
    let waiters = || {
        carried
            .sends
            .as_ref()
            .unwrap()
            .pending
            .lock()
            .unwrap()
            .waiters
            .len()
    };
    let mut one = carried.send_handle().unwrap();
    let mut two = carried.send_handle().unwrap();
    let one_wake = Arc::new(Woken::default());
    let two_wake = Arc::new(Woken::default());
    assert!(polled(&mut one, b"one", target, &one_wake).is_pending());
    assert!(polled(&mut two, b"two", target, &two_wake).is_pending());
    assert_eq!(waiters(), 2);

    for _ in 0..1024 {
        let mut canceled = carried.send_handle().unwrap();
        let previous_task = Arc::new(Woken::default());
        let previous_weak = Arc::downgrade(&previous_task);
        assert!(polled(&mut canceled, b"canceled", target, &previous_task).is_pending());
        drop(previous_task);
        let replacement_task = Arc::new(Woken::default());
        let replacement_weak = Arc::downgrade(&replacement_task);
        assert!(polled(&mut canceled, b"canceled", target, &replacement_task).is_pending());
        assert!(
            previous_weak.upgrade().is_none(),
            "repoll replaces the owned registration's waker"
        );
        assert_eq!(waiters(), 3);
        drop(canceled);
        drop(replacement_task);
        assert!(replacement_weak.upgrade().is_none());
        assert_eq!(waiters(), 2);

        let canceled_task = Arc::new(Woken::default());
        let canceled_weak = Arc::downgrade(&canceled_task);
        let waker = Waker::from(Arc::clone(&canceled_task));
        let mut canceled = carried.send_to(b"canceled async send", target);
        assert!(
            canceled
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert_eq!(waiters(), 3);
        drop(canceled);
        drop(waker);
        drop(canceled_task);
        assert!(canceled_weak.upgrade().is_none());
        assert_eq!(waiters(), 2);
    }

    let waker = Waker::from(Arc::new(Woken::default()));
    let raw = carried.poll_send_to(&mut Context::from_waker(&waker), b"raw", target);
    assert!(matches!(raw, Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::Unsupported));
    assert_eq!(waiters(), 2);
    assert!(
        observed.try_recv().is_err(),
        "the same carrier send remains blocked throughout churn"
    );

    results.send(Ok(())).unwrap();
    observed.recv().await.unwrap();
    results.send(Ok(())).unwrap();
    observed.recv().await.unwrap();
    assert!(one_wake.0.load(Ordering::SeqCst) > 0);
    assert!(two_wake.0.load(Ordering::SeqCst) > 0);
    assert!(matches!(
        polled(&mut one, b"one", target, &one_wake),
        Poll::Ready(Ok(3))
    ));
    assert!(matches!(
        polled(&mut two, b"two", target, &two_wake),
        Poll::Ready(Ok(3))
    ));
    assert_eq!(waiters(), 0);
    carried.shutdown().await.unwrap();
}

// The departures recorded for the uTP data packets a test queues.
#[derive(Default)]
struct Departed {
    at: Mutex<Vec<Option<tokio::time::Instant>>>,
    recorded: tokio::sync::Notify,
}

impl weaver_torrent::network::RecordsDeparture for Departed {
    fn record(&self, at: Option<tokio::time::Instant>) {
        self.at.lock().unwrap().push(at);
        self.recorded.notify_one();
    }
}

impl Departed {
    // Waits until `count` departures are recorded; what they are.
    async fn first(&self, count: usize) -> Vec<Option<tokio::time::Instant>> {
        loop {
            let at = self.at.lock().unwrap().clone();
            if at.len() >= count {
                return at;
            }
            self.recorded.notified().await;
        }
    }
}

// libtorrent stamps a uTP packet as late as it can, just before its send
// (utp_stream.cpp v2.0.15:1789-1793), and times it from then. A data packet
// queued for the tunnel at t0 while the worker is held on a packet ahead,
// and handed to the tunnel at t1, departs at t1. One the tunnel refuses for
// its target, one in the tunnel's hands and one still queued when the
// socket stops never left.
#[tokio::test(start_paused = true)]
async fn carried_utp_a_data_packet_departs_when_the_worker_hands_it_to_the_tunnel() {
    let (socket, mut observed, results) = controlled(None);
    let carried = Carried::new(socket, ([0, 0, 0, 0], 0).into(), true);
    let target = ([198, 51, 100, 1], 7001).into();
    let refused = "[2001:db8::1]:7001".parse().unwrap();
    // The worker is held on the packet ahead.
    accepted(&carried, b"ahead", target);
    observed.recv().await.unwrap();

    let departed = Arc::new(Departed::default());
    let mut sender = carried.send_handle().unwrap();
    let waker = Waker::from(Arc::new(Woken::default()));
    let mut queue = |bytes: &'static [u8], to: SocketAddr| {
        let departure = weaver_torrent::network::Departure::new(departed.clone());
        sender.poll_enqueue(
            &mut Context::from_waker(&waker),
            bytes.len(),
            to,
            || bytes.to_vec(),
            || Some(departure),
        )
    };
    let queued_at = tokio::time::Instant::now();
    for (bytes, to) in [
        (&b"data"[..], target),
        (&b"refused"[..], refused),
        (&b"in hand"[..], target),
        (&b"queued"[..], target),
    ] {
        assert!(matches!(queue(bytes, to), Poll::Ready(Ok(len)) if len == bytes.len()));
    }
    assert!(departed.at.lock().unwrap().is_empty());

    // The worker's turn comes 250 ms later.
    tokio::time::advance(std::time::Duration::from_millis(250)).await;
    let handed_at = tokio::time::Instant::now();
    assert!(handed_at > queued_at);
    results.send(Ok(())).unwrap();
    assert_eq!(observed.recv().await.unwrap(), (b"data".to_vec(), target));
    results.send(Ok(())).unwrap();
    assert_eq!(departed.first(1).await, [Some(handed_at)]);

    assert_eq!(
        observed.recv().await.unwrap(),
        (b"refused".to_vec(), refused)
    );
    results
        .send(Err(io::Error::new(
            io::ErrorKind::NetworkUnreachable,
            "unreachable",
        )))
        .unwrap();
    assert_eq!(departed.first(2).await, [Some(handed_at), None]);

    // The next is handed to the tunnel too; the socket stops before that
    // send ends, with the last still queued.
    observed.recv().await.unwrap();
    carried.shutdown().await.unwrap();
    assert_eq!(departed.first(4).await, [Some(handed_at), None, None, None]);
}

// A socket inside a tunnel that can stop: once `stopped` is set every send
// and receive on it fails, as a socket of a replaced tunnel's does.
struct TunnelEnd {
    local: SocketAddr,
    stopped: tokio::sync::watch::Sender<bool>,
    sent: tokio::sync::mpsc::UnboundedSender<(Vec<u8>, SocketAddr)>,
    arriving: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<(Vec<u8>, SocketAddr)>>,
}

fn tunnel_stopped() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "the tunnel has stopped")
}

#[async_trait::async_trait]
impl TunnelSocket for TunnelEnd {
    async fn send_to(&self, bytes: &[u8], target: SocketAddr) -> io::Result<()> {
        if self.is_closed() {
            return Err(tunnel_stopped());
        }
        self.sent.send((bytes.to_vec(), target)).unwrap();
        Ok(())
    }

    async fn recv_from(&self, buffer: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        let mut arriving = self.arriving.lock().await;
        tokio::select! {
            () = self.closed() => Err(tunnel_stopped()),
            arrived = arriving.recv() => {
                let (bytes, from) = arrived.unwrap();
                buffer[..bytes.len()].copy_from_slice(&bytes);
                Ok((bytes.len(), from))
            }
        }
    }

    fn local_addr(&self) -> Option<SocketAddr> {
        Some(self.local)
    }

    fn link_mtu(&self) -> Option<u16> {
        Some(1280)
    }

    fn is_closed(&self) -> bool {
        *self.stopped.borrow()
    }

    async fn closed(&self) {
        let _ = self.stopped.subscribe().wait_for(|stopped| *stopped).await;
    }
}

// The test's side of a `TunnelEnd`: what arrives on it, and what it sent.
struct TunnelSide {
    end: Arc<TunnelEnd>,
    arrive: tokio::sync::mpsc::UnboundedSender<(Vec<u8>, SocketAddr)>,
    sent: Observed,
}

fn tunnel_end(port: u16) -> TunnelSide {
    let (sent, observed) = tokio::sync::mpsc::unbounded_channel();
    let (arrive, arriving) = tokio::sync::mpsc::unbounded_channel();
    TunnelSide {
        end: Arc::new(TunnelEnd {
            local: ([10, 2, 0, 2], port).into(),
            stopped: tokio::sync::watch::Sender::new(false),
            sent,
            arriving: tokio::sync::Mutex::new(arriving),
        }),
        arrive,
        sent: observed,
    }
}

type Rebound = Result<Arc<dyn TunnelSocket>, weaver_tunnel::TunnelError>;

// A rebind that answers with `answers` in turn, then never, and tells each
// port it was asked for.
fn rebinds_to(answers: Vec<Rebound>) -> (Rebind, tokio::sync::mpsc::UnboundedReceiver<u16>) {
    let answers = Arc::new(Mutex::new(VecDeque::from(answers)));
    let (asked, ports) = tokio::sync::mpsc::unbounded_channel();
    let rebind: Rebind = Box::new(move |port| {
        let answer = answers.lock().unwrap().pop_front();
        asked.send(port).unwrap();
        Box::pin(async move {
            match answer {
                Some(answer) => answer,
                None => std::future::pending().await,
            }
        })
    });
    (rebind, ports)
}

const PEER: ([u8; 4], u16) = ([198, 51, 100, 1], 7001);

#[tokio::test]
async fn a_carried_send_in_flight_reports_permanent_revocation() {
    let (first, mut observed, results) = controlled(None);
    let (rebind, _asked) = rebinds_to(vec![]);
    let stage = Arc::new(Revocable::new(system_dialer()));
    let mut socket = Carried::new(first.clone(), ([0, 0, 0, 0], 6881).into(), false);
    socket.stage = Some(stage.clone());
    let socket = socket.rebinding(rebind);
    let mut pending = socket.send_to(b"waiting", PEER.into());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    assert_eq!(observed.try_recv().unwrap().0, b"waiting");
    stage.revoke();
    first.stopped.send_replace(true);
    results.send(Err(tunnel_stopped())).unwrap();
    assert!(pending.await.is_err());
}

#[tokio::test]
async fn a_carried_sender_refuses_a_revoked_stage_before_the_keeper_runs() {
    let first = tunnel_end(6881);
    let (rebind, _asked) = rebinds_to(vec![]);
    let stage = Arc::new(Revocable::new(system_dialer()));
    let mut socket = Carried::new(first.end, ([0, 0, 0, 0], 6881).into(), true);
    socket.stage = Some(stage.clone());
    let socket = socket.rebinding(rebind);
    let mut sender = socket.send_handle().unwrap();
    // The session can hold this sender across the reload. No yield here,
    // so local acceptance cannot rely on the keeper having drained the FIFO.
    stage.revoke();
    assert!(matches!(
        polled(&mut sender, b"stale", PEER.into(), &Arc::default()),
        Poll::Ready(Err(_))
    ));
    socket.shutdown().await.unwrap();
}

// A socket of the session with no send queue, as the DHT's and the UDP
// trackers' are: its tunnel stops while a receive waits, and the receive is
// answered by the socket bound in the replacement, on the same port.
#[tokio::test]
async fn a_carried_socket_is_bound_again_when_its_tunnel_is_replaced() {
    let first = tunnel_end(6881);
    let mut second = tunnel_end(6881);
    let (rebind, mut asked) = rebinds_to(vec![Ok(second.end.clone())]);
    let carried =
        Carried::new(first.end.clone(), ([0, 0, 0, 0], 6881).into(), false).rebinding(rebind);
    let peer: SocketAddr = PEER.into();

    first.end.stopped.send_replace(true);
    second.arrive.send((b"reply".to_vec(), peer)).unwrap();
    let mut buffer = [0u8; 16];
    let (len, from) = carried.recv_from(&mut buffer).await.unwrap();
    assert_eq!((&buffer[..len], from), (&b"reply"[..], peer));
    assert_eq!(asked.recv().await, Some(6881), "bound on the port it held");
    assert_eq!(carried.bind_addr(), second.end.local);

    assert_eq!(carried.send_to(b"query", peer).await.unwrap(), 5);
    assert_eq!(second.sent.recv().await.unwrap(), (b"query".to_vec(), peer));
}

// The session's uTP socket, whose sends go through its worker: a packet
// handed to a stopped tunnel is lost, the socket is not ended, and the next
// leaves through the socket bound in the replacement.
#[tokio::test]
async fn a_carried_utp_socket_sends_on_through_the_replacement_tunnel() {
    let mut first = tunnel_end(6881);
    let mut second = tunnel_end(6881);
    let (rebind, _asked) = rebinds_to(vec![Ok(second.end.clone())]);
    let carried =
        Carried::new(first.end.clone(), ([0, 0, 0, 0], 6881).into(), true).rebinding(rebind);
    let peer: SocketAddr = PEER.into();

    accepted(&carried, b"before", peer);
    assert_eq!(first.sent.recv().await.unwrap(), (b"before".to_vec(), peer));

    first.end.stopped.send_replace(true);
    second.arrive.send((b"ack".to_vec(), peer)).unwrap();
    let mut buffer = [0u8; 16];
    let (len, _) = carried.recv_from(&mut buffer).await.unwrap();
    assert_eq!(&buffer[..len], b"ack");

    accepted(&carried, b"after", peer);
    assert_eq!(second.sent.recv().await.unwrap(), (b"after".to_vec(), peer));
    carried.shutdown().await.unwrap();
}

// A replacement tunnel that is not up yet refuses the bind. The socket
// asks again, and is bound once the tunnel answers.
#[tokio::test(start_paused = true)]
async fn a_carried_socket_asks_again_until_the_replacement_tunnel_binds_it() {
    let first = tunnel_end(6881);
    let second = tunnel_end(6881);
    let (rebind, mut asked) = rebinds_to(vec![
        Err(weaver_tunnel::HopFault::Above("not up".into()).engine()),
        Err(weaver_tunnel::HopFault::Above("not up".into()).engine()),
        Ok(second.end.clone()),
    ]);
    let carried =
        Carried::new(first.end.clone(), ([0, 0, 0, 0], 6881).into(), false).rebinding(rebind);
    let peer: SocketAddr = PEER.into();

    first.end.stopped.send_replace(true);
    second.arrive.send((b"reply".to_vec(), peer)).unwrap();
    let mut buffer = [0u8; 16];
    let (len, _) = carried.recv_from(&mut buffer).await.unwrap();
    assert_eq!(&buffer[..len], b"reply");
    for _ in 0..3 {
        assert_eq!(asked.recv().await, Some(6881));
    }
}

// While its tunnel is being replaced the socket is a link that is down: a
// packet sent is lost, and the send is not an error.
#[tokio::test]
async fn a_carried_socket_loses_what_is_sent_while_its_tunnel_is_replaced() {
    let first = tunnel_end(6881);
    let (rebind, mut asked) = rebinds_to(Vec::new());
    let carried =
        Carried::new(first.end.clone(), ([0, 0, 0, 0], 6881).into(), false).rebinding(rebind);
    let peer: SocketAddr = PEER.into();

    first.end.stopped.send_replace(true);
    assert_eq!(carried.send_to(b"lost", peer).await.unwrap(), 4);
    // The bind is out and unanswered: the socket is parked.
    assert_eq!(asked.recv().await, Some(6881));
    assert_eq!(carried.send_to(b"lost", peer).await.unwrap(), 4);
}

// A socket with no rebind keeps the tunnel's own answer: a stopped tunnel
// fails its receive.
#[tokio::test]
async fn a_carried_socket_with_no_rebind_fails_with_its_tunnel() {
    let first = tunnel_end(6881);
    let carried = Carried::new(first.end.clone(), ([0, 0, 0, 0], 6881).into(), false);
    first.end.stopped.send_replace(true);
    let error = carried.recv_from(&mut [0u8; 16]).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
}
