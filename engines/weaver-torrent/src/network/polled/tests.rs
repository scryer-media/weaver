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
    // registration, from the kernel's own list of them.
    fn watched(socket: &impl AsRawFd) -> Vec<u32> {
        let name = |fd: RawFd| std::fs::read_link(format!("/proc/self/fd/{fd}")).ok();
        let ours = name(socket.as_raw_fd()).unwrap();
        let mut events = Vec::new();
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
                if let ["tfd:", target, "events:", mask, ..] = fields[..]
                    && name(target.parse().unwrap()).as_ref() == Some(&ours)
                {
                    events.push(u32::from_str_radix(mask, 16).unwrap());
                }
            }
        }
        events.sort_unstable();
        events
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
        let bound = crate::network::leg_gate_tests::bound(&crate::network::leg_gate_tests::leg());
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
        const MORE: u32 = 500;
        let full = full();
        let first = full.held;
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
        };
        let receives = async {
            let mut got = Vec::new();
            while got.len() < usize::try_from(first + MORE).unwrap() {
                got.extend(full.drain());
                tokio::task::yield_now().await;
            }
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
}
