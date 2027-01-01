// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::net::Ipv4Addr;

use crate::network::{DatagramSocket, KernelUdp};

async fn receive_numbers(receiver: &KernelUdp, count: u32) -> Vec<u32> {
    let mut buf = [0u8; 8];
    let mut got = Vec::new();
    for _ in 0..count {
        let (len, _) = receiver.recv_from(&mut buf).await.unwrap();
        got.push(u32::from_be_bytes(buf[..len].try_into().unwrap()));
    }
    got
}

// Sends from one task, each way a socket sends, keep their order.
#[tokio::test]
async fn datagrams_go_out_in_the_order_sent() {
    let sender = crate::test_support::loopback_kernel_udp();
    let receiver = crate::test_support::loopback_kernel_udp();
    let to = receiver.bind_addr();
    let mut number = 0u32;
    while number < 32 {
        sender.send_to(&number.to_be_bytes(), to).await.unwrap();
        let next = (number + 1).to_be_bytes();
        std::future::poll_fn(|cx| sender.poll_send_to(cx, &next, to))
            .await
            .unwrap();
        number += 2;
    }
    let sent: Vec<u32> = (0..32).collect();
    assert_eq!(receive_numbers(&receiver, 32).await, sent);
}

// A receiver that waits is woken by a datagram, whichever way it waits.
#[tokio::test]
async fn a_waiting_receive_is_woken() {
    let sender = crate::test_support::loopback_kernel_udp();
    let receiver = crate::test_support::loopback_kernel_udp();
    let ours = std::net::SocketAddr::from((Ipv4Addr::LOCALHOST, receiver.bind_addr().port()));
    let (mut head, mut spill) = ([0u8; 4], [0u8; 16]);
    let mut split = std::pin::pin!(std::future::poll_fn(|cx| {
        receiver.poll_recv_split(cx, &mut head, &mut spill)
    }));
    assert!(futures::poll!(&mut split).is_pending());
    sender.send_to(b"one", ours).await.unwrap();
    assert_eq!(split.await.unwrap().0, 3);

    let mut buf = [0u8; 16];
    let mut any = receiver.recv_from(&mut buf);
    assert!(futures::poll!(&mut any).is_pending());
    sender.send_to(b"four", ours).await.unwrap();
    assert_eq!(any.await.unwrap().0, 4);
}

#[cfg(any(target_os = "linux", target_os = "android"))]
mod room {
    use std::{
        cell::Cell,
        io,
        os::{
            fd::{AsRawFd, RawFd},
            unix::net::UnixDatagram,
        },
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering::Relaxed},
        },
        task::{Context, Poll, Wake, Waker},
    };

    use nix::libc;

    use super::{DatagramSocket, receive_numbers};
    use crate::network::polled::Polled;

    // What the process's reactors watch `socket` for, on its descriptor
    // and on any other of the same kernel socket: the events of each
    // registration, from the kernel's own list of them. A reactor holds its
    // list on several descriptors, so each registration is taken once.
    fn watched(socket: &impl AsRawFd) -> Vec<u32> {
        let name = |fd: RawFd| std::fs::read_link(format!("/proc/self/fd/{fd}")).ok();
        let ours = name(socket.as_raw_fd()).unwrap();
        let mut events = std::collections::BTreeMap::new();
        for entry in std::fs::read_dir("/proc/self/fd").unwrap() {
            let fd: RawFd = entry
                .unwrap()
                .file_name()
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            if name(fd).is_none_or(|name| name.to_str() != Some("anon_inode:[eventpoll]")) {
                continue;
            }
            // Another test's reactor may be gone by now.
            let Ok(list) = std::fs::read_to_string(format!("/proc/self/fdinfo/{fd}")) else {
                continue;
            };
            for line in list.lines() {
                let fields: Vec<&str> = line.split_whitespace().collect();
                if let ["tfd:", target, "events:", mask, "data:", data, ..] = fields[..]
                    && name(target.parse().unwrap()).as_ref() == Some(&ours)
                {
                    let mask = u32::from_str_radix(mask, 16).unwrap();
                    events.insert((target.to_owned(), data.to_owned()), mask);
                }
            }
        }
        events.into_values().collect()
    }

    fn is_for(events: u32, wanted: libc::c_int) -> bool {
        events & u32::try_from(wanted).unwrap() != 0
    }

    // The kernel wakes a reactor only for events it watches for: one that
    // never watches a socket for writability is not woken by its sends.
    #[tokio::test]
    async fn a_socket_with_room_is_never_watched_for_it() {
        let sender = crate::test_support::loopback_kernel_udp();
        let receiver = crate::test_support::loopback_kernel_udp();
        let to = receiver.bind_addr();
        for number in 0..100u32 {
            sender.send_to(&number.to_be_bytes(), to).await.unwrap();
            let events = watched(sender.socket());
            assert_eq!(events.len(), 1);
            assert!(is_for(events[0], libc::EPOLLIN));
            assert!(!is_for(events[0], libc::EPOLLOUT));
        }
        let sent: Vec<u32> = (0..100).collect();
        assert_eq!(receive_numbers(&receiver, 100).await, sent);
        assert_eq!(sender.socket().waits.load(Relaxed), 0);
    }

    // The same for a plain socket bound through a leg.
    #[tokio::test]
    async fn a_plain_socket_a_leg_bound_is_never_watched_for_room() {
        let leg = crate::network::leg_gate_tests::leg();
        let bound = crate::network::leg_gate_tests::bound(&leg);
        let ours = bound.socket.try_clone().unwrap();
        let sender = crate::network::leg_datagrams(bound).unwrap();
        let receiver = crate::test_support::loopback_kernel_udp();
        for number in 0..100u32 {
            sender
                .send_to(&number.to_be_bytes(), receiver.bind_addr())
                .await
                .unwrap();
        }
        let events = watched(&ours);
        assert_eq!(events.len(), 1);
        assert!(is_for(events[0], libc::EPOLLIN));
        assert!(!is_for(events[0], libc::EPOLLOUT));
        let sent: Vec<u32> = (0..100).collect();
        assert_eq!(receive_numbers(&receiver, 100).await, sent);
    }

    #[derive(Default)]
    struct Wakes {
        count: AtomicUsize,
        woken: tokio::sync::Notify,
    }

    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.count.fetch_add(1, Relaxed);
            self.woken.notify_one();
        }
    }

    // A pair whose one end refuses a send once the other holds unread all
    // it may: UDP over loopback leaves the send buffer at once and is never
    // refused.
    struct Full {
        sender: Polled<UnixDatagram>,
        receiver: UnixDatagram,
        // Datagrams sent, numbered from 0.
        held: u32,
    }

    fn full() -> Full {
        let (sender, receiver) = UnixDatagram::pair().unwrap();
        sender.set_nonblocking(true).unwrap();
        receiver.set_nonblocking(true).unwrap();
        let mut held = 0u32;
        loop {
            match sender.send(&held.to_be_bytes()) {
                Ok(_) => held += 1,
                Err(error) => {
                    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
                    break;
                }
            }
        }
        Full {
            sender: Polled::new(sender).unwrap(),
            receiver,
            held,
        }
    }

    impl Full {
        fn drain(&self) -> Vec<u32> {
            let mut buf = [0u8; 8];
            let mut got = Vec::new();
            loop {
                match self.receiver.recv(&mut buf) {
                    Ok(len) => got.push(u32::from_be_bytes(buf[..len].try_into().unwrap())),
                    Err(error) => {
                        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
                        return got;
                    }
                }
            }
        }
    }

    // One refused send: one wait, one system call however often it is
    // polled, one wake when room comes, and no wait left behind it.
    #[tokio::test]
    async fn a_refused_send_waits_once_for_room_and_then_goes() {
        let full = full();
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        let calls = Cell::new(0);
        let last = full.held.to_be_bytes();
        let send = |cx: &mut Context<'_>| {
            full.sender.poll_send(cx, || {
                calls.set(calls.get() + 1);
                nix::unistd::write(&full.sender, &last).map_err(io::Error::from)
            })
        };
        for _ in 0..5 {
            assert!(send(&mut cx).is_pending());
        }
        // The reactor has its turn, and finds nothing.
        tokio::task::yield_now().await;
        assert!(send(&mut cx).is_pending());
        assert_eq!(calls.get(), 1);
        assert_eq!(wakes.count.load(Relaxed), 0);
        assert_eq!(full.sender.waits.load(Relaxed), 1);
        let events = watched(&full.sender);
        assert_eq!(events.len(), 2);
        assert_eq!(
            events
                .iter()
                .filter(|&&events| is_for(events, libc::EPOLLOUT))
                .count(),
            1
        );

        let before: Vec<u32> = (0..full.held).collect();
        assert_eq!(full.drain(), before);
        wakes.woken.notified().await;
        assert!(matches!(send(&mut cx), Poll::Ready(Ok(4))));
        assert_eq!(full.drain(), [full.held]);
        assert_eq!(calls.get(), 2);
        assert_eq!(wakes.count.load(Relaxed), 1);
        assert_eq!(full.sender.waits.load(Relaxed), 1);
        let events = watched(&full.sender);
        assert_eq!(events.len(), 1);
        assert!(!is_for(events[0], libc::EPOLLOUT));
    }

    // Sends far past what the other end holds all arrive, in order, though
    // the kernel refuses many of them.
    #[tokio::test]
    async fn sends_refused_again_and_again_all_arrive_in_order() {
        const MORE: u32 = 2000;
        let full = full();
        let first = full.held;
        let done = Cell::new(false);
        let sends = async {
            for number in first..first + MORE {
                let bytes = number.to_be_bytes();
                let give = || nix::unistd::write(&full.sender, &bytes).map_err(io::Error::from);
                let sent = if number % 2 == 0 {
                    full.sender.send(give).await
                } else {
                    let mut give = give;
                    std::future::poll_fn(|cx| full.sender.poll_send(cx, &mut give)).await
                };
                assert_eq!(sent.unwrap(), 4);
            }
            done.set(true);
        };
        // Nothing is read until a send is refused.
        let receives = async {
            let mut got = Vec::new();
            let mut refused = 0;
            while !done.get() {
                let waits = full.sender.waits.load(Relaxed);
                if waits > refused {
                    refused = waits;
                    got.extend(full.drain());
                }
                tokio::task::yield_now().await;
            }
            got.extend(full.drain());
            got
        };
        let ((), got) = tokio::join!(sends, receives);
        let sent: Vec<u32> = (0..first + MORE).collect();
        assert_eq!(got, sent);
        assert!(full.sender.waits.load(Relaxed) > 1);
        assert_eq!(watched(&full.sender).len(), 1);
    }

    // Any number of tasks may wait for room, on one wait; one that gives up
    // leaves the others waiting.
    #[tokio::test]
    async fn every_task_waiting_for_room_is_woken_when_it_comes() {
        let full = full();
        let bytes = full.held.to_be_bytes();
        let give = || nix::unistd::write(&full.sender, &bytes).map_err(io::Error::from);
        let mut first = Box::pin(full.sender.send(give));
        let mut second = Box::pin(full.sender.send(give));
        {
            let mut given_up = Box::pin(full.sender.send(give));
            assert!(futures::poll!(&mut given_up).is_pending());
        }
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        assert_eq!(full.sender.waits.load(Relaxed), 1);
        assert_eq!(full.drain().len(), usize::try_from(full.held).unwrap());
        let (first, second) = tokio::join!(first, second);
        assert_eq!((first.unwrap(), second.unwrap()), (4, 4));
        assert_eq!(full.drain(), [full.held, full.held]);
        assert_eq!(watched(&full.sender).len(), 1);
    }

    // A send that waits for nothing begins no wait, and neither joins nor
    // disturbs the wait of one that does.
    #[tokio::test]
    async fn a_send_that_waits_for_nothing_leaves_the_wait_of_another_alone() {
        let full = full();
        let [waited, tried] = [1, 2].map(|n| (full.held + n).to_be_bytes());
        let calls = Cell::new(0);
        let attempt = || {
            full.sender.try_send(|| {
                calls.set(calls.get() + 1);
                nix::unistd::write(&full.sender, &tried).map_err(io::Error::from)
            })
        };
        assert_eq!(attempt().unwrap_err().kind(), io::ErrorKind::WouldBlock);
        assert_eq!(full.sender.waits.load(Relaxed), 0);
        assert_eq!(watched(&full.sender).len(), 1);

        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        let send = |cx: &mut Context<'_>| {
            full.sender.poll_send(cx, || {
                nix::unistd::write(&full.sender, &waited).map_err(io::Error::from)
            })
        };
        assert!(send(&mut cx).is_pending());
        // The kernel is not asked again while another waits for room.
        assert_eq!(attempt().unwrap_err().kind(), io::ErrorKind::WouldBlock);
        assert_eq!(calls.get(), 1);
        assert_eq!(full.sender.waits.load(Relaxed), 1);

        full.drain();
        wakes.woken.notified().await;
        assert_eq!(attempt().unwrap(), 4);
        assert!(matches!(send(&mut cx), Poll::Ready(Ok(4))));
        assert_eq!(full.drain(), [full.held + 2, full.held + 1]);
        assert_eq!(wakes.count.load(Relaxed), 1);
        assert_eq!(watched(&full.sender).len(), 1);
    }

    // One thread waits for room and one does not, on one socket: every
    // datagram of the first arrives, those of the second arrive or were
    // refused, and each thread's keep their order.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_threads_on_one_socket_each_keep_their_order() {
        const EACH: u32 = 20_000;
        const TRIED: u32 = 1 << 31;
        const LAST: u32 = u32::MAX;
        let Full {
            sender, receiver, ..
        } = full();
        let write = |sender: &Polled<UnixDatagram>, number: u32| {
            nix::unistd::write(sender, &number.to_be_bytes()).map_err(io::Error::from)
        };
        let sender = Arc::new(sender);
        let waits = tokio::spawn({
            let sender = sender.clone();
            async move {
                for number in 0..EACH {
                    std::future::poll_fn(|cx| sender.poll_send(cx, || write(&sender, number)))
                        .await
                        .unwrap();
                }
            }
        });
        let trying = sender.clone();
        let tries = std::thread::spawn(move || {
            let sender = trying;
            let mut went = Vec::new();
            for number in TRIED..TRIED + EACH {
                match sender.try_send(|| write(&sender, number)) {
                    Ok(_) => went.push(number),
                    Err(error) => assert_eq!(error.kind(), io::ErrorKind::WouldBlock),
                }
            }
            went
        });
        // Reads until the last, sent once both have ended.
        receiver.set_nonblocking(false).unwrap();
        let reads = std::thread::spawn(move || {
            let mut got = Vec::new();
            let mut buf = [0u8; 8];
            loop {
                assert_eq!(receiver.recv(&mut buf).unwrap(), 4);
                match u32::from_be_bytes(buf[..4].try_into().unwrap()) {
                    LAST => return got,
                    number => got.push(number),
                }
            }
        });
        waits.await.unwrap();
        let went = tries.join().unwrap();
        sender.send(|| write(&sender, LAST)).await.unwrap();
        let mut got = reads.join().unwrap();
        // The first are what filled the socket.
        got.drain(
            ..got
                .iter()
                .skip(1)
                .position(|&n| n == 0 || n >= TRIED)
                .unwrap()
                + 1,
        );
        let (tried, waited): (Vec<u32>, Vec<u32>) = got.into_iter().partition(|&n| n >= TRIED);
        assert_eq!(waited, (0..EACH).collect::<Vec<_>>());
        assert_eq!(tried, went);
    }
}
