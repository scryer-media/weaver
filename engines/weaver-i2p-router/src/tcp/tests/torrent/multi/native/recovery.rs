// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Recovery trials keep one application stream across the whole test.
use crate::driver::Diagnostics;
use std::{
    collections::HashMap,
    io,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker, ready},
    time::Instant,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::TcpStream,
    sync::{Notify, watch},
};

#[derive(Default)]
pub(super) struct Gate {
    next: AtomicUsize,
    readers: Mutex<Option<HashMap<usize, Waker>>>,
    withheld: Notify,
}

impl Gate {
    fn reader(self: &Arc<Self>) -> Reader {
        Reader {
            gate: self.clone(),
            id: self.next.fetch_add(1, Ordering::Relaxed),
        }
    }

    fn arm(&self) {
        *self.readers.lock().unwrap() = Some(HashMap::new());
    }

    fn release(&self) -> usize {
        let blocked = self.readers.lock().unwrap().take().unwrap();
        let count = blocked.len();
        for reader in blocked.into_values() {
            reader.wake();
        }
        count
    }
}

// One registration per live link. A new read future can provide a
// different waker even though it is polling the very same socket.
struct Reader {
    gate: Arc<Gate>,
    id: usize,
}

impl Reader {
    fn poll_open(
        &self,
        cx: &mut Context<'_>,
        peek: impl FnOnce(&mut Context<'_>) -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<()>> {
        // Register under the same lock as release. Before the first
        // readable byte the socket itself owns the wakeup.
        let mut readers = self.gate.readers.lock().unwrap();
        let Some(blocked) = readers.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        if let Some(waker) = blocked.get_mut(&self.id) {
            waker.clone_from(cx.waker());
            return Poll::Pending;
        }
        if ready!(peek(cx))? == 0 {
            return Poll::Ready(Ok(()));
        }
        blocked.insert(self.id, cx.waker().clone());
        drop(readers);
        self.gate.withheld.notify_one();
        Poll::Pending
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        if let Some(blocked) = self.gate.readers.lock().unwrap().as_mut() {
            blocked.remove(&self.id);
        }
    }
}

pub(super) struct Link {
    socket: TcpStream,
    reader: Reader,
}

impl Link {
    pub(super) fn new(socket: TcpStream, gate: &Arc<Gate>) -> Self {
        Self {
            socket,
            reader: gate.reader(),
        }
    }
}

impl AsyncRead for Link {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // Prove a return byte was withheld without consuming any part
        // of the encrypted NTCP2 frame.
        ready!(self.reader.poll_open(cx, |cx| {
            self.socket.poll_peek(cx, &mut ReadBuf::new(&mut [0]))
        }))?;
        Pin::new(&mut self.socket).poll_read(cx, buf)
    }
}

impl AsyncWrite for Link {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.socket).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

async fn restore(gate: &Gate, status: &mut watch::Receiver<Diagnostics>) {
    gate.withheld.notified().await;
    // Take a fresh baseline after a real return byte is blocked. A stale
    // diagnostics sample from warmup cannot serve as evidence of a repair.
    status.borrow_and_update();
    status.changed().await.unwrap();
    let before = status.borrow_and_update().stream_resend_bytes;
    let after = status
        .wait_for(|d| d.stream_resend_bytes > before)
        .await
        .unwrap()
        .stream_resend_bytes;
    let blocked = gate.release();
    eprintln!("blackout_readers={blocked} repair_bytes={}", after - before);
}

async fn exchange(stream: &mut crate::Stream, frame: &mut [u8]) {
    stream.write_all(frame).await.unwrap();
    stream.flush().await.unwrap();
    stream.read_exact(frame).await.unwrap();
}

pub(super) async fn exercise(
    (client, stream): &mut (TcpStream, crate::Stream),
    status: &mut watch::Receiver<Diagnostics>,
    gate: Option<Arc<Gate>>,
) {
    const WARMUP: u32 = 4;
    let mut frame = vec![0; 32768];
    let initial = status.borrow().builds;
    let began = Instant::now();
    let mut rotated = false;
    let mut recovered = 0;
    // Keep sending through a full tunnel lifetime on fast paths. At
    // 32 GiB all sequence prefixes still differ from the '+' receipt.
    // Reserve the final iteration for that receipt, including at the cap.
    let limit = if gate.is_some() { 65_536 } else { 1_048_576 };
    for wave in 0u32..=limit {
        frame[0] = client.read_u8().await.unwrap();
        if frame[0] == b'+' {
            break;
        }
        assert!(wave < limit, "missing completion acknowledgement");
        client.read_exact(&mut frame[1..]).await.unwrap();
        assert_eq!(frame[..4], wave.to_be_bytes());
        if let Some(gate) = gate.as_ref().filter(|_| wave == WARMUP) {
            gate.arm();
            let echo = exchange(stream, &mut frame);
            tokio::pin!(echo);
            tokio::select! {
                _ = &mut echo => panic!("echo bypassed the return blackout"),
                _ = restore(gate, status) => echo.await,
            }
            // A transparent bridge would echo a zero sequence prefix.
            // Only attest after withholding, repair and return delivery.
            client.write_u8(b'B').await.unwrap();
        } else {
            exchange(stream, &mut frame).await;
        }
        // The external origin compares the entire echo before advancing.
        client.write_all(&frame).await.unwrap();
        if wave < WARMUP {
            continue;
        }
        if gate.is_some() {
            recovered += 1;
            continue;
        }
        // Every initially live path must have expired. Also require the
        // router and address pools to have refilled in both directions.
        let now = status.borrow().builds;
        if rotated {
            recovered += 1;
        } else if began.elapsed() >= crate::tunnels::LIFETIME
            && now.inbound == 3
            && now.outbound == 3
            && now.pending == 0
            && now.success >= initial.success + 6
        {
            rotated = true;
            eprintln!(
                "replacement_wave={wave} new_builds={}",
                now.success - initial.success
            );
        }
        client
            .write_u8(if rotated { b'R' } else { b'.' })
            .await
            .unwrap();
    }
    assert!(recovered > 0, "no data verified after recovery");
    eprintln!("post_recovery_verified_waves={recovered}");
    super::bridge::complete(client, stream).await.unwrap();
}

#[test]
fn blackout_wakes_only_the_latest_reader_of_each_live_link() {
    #[derive(Default)]
    struct Count(AtomicUsize);
    impl std::task::Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let gate = Arc::new(Gate::default());
    let (first, second, closed) = (gate.reader(), gate.reader(), gate.reader());
    let mut cx = Context::from_waker(Waker::noop());
    let mut withheld = Box::pin(gate.withheld.notified());
    gate.arm();
    assert!(first.poll_open(&mut cx, |_| Poll::Pending).is_pending());
    assert!(withheld.as_mut().poll(&mut cx).is_pending());

    let register = |reader: &Reader, count: &Arc<Count>| {
        let waker = Waker::from(count.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(
            reader
                .poll_open(&mut cx, |_| Poll::Ready(Ok(1)))
                .is_pending()
        );
    };
    let stale = Arc::new(Count::default());
    register(&first, &stale);
    assert!(withheld.as_mut().poll(&mut cx).is_ready());
    for _ in 0..64 {
        register(&first, &Arc::new(Count::default()));
    }
    register(&closed, &stale);
    drop(closed);
    assert_eq!(Arc::strong_count(&stale), 1);
    let latest = Arc::new(Count::default());
    register(&first, &latest);
    register(&second, &latest);
    assert_eq!(gate.release(), 2);
    assert_eq!(stale.0.load(Ordering::Relaxed), 0);
    assert_eq!(latest.0.load(Ordering::Relaxed), 2);
    assert!(first.poll_open(&mut cx, |_| unreachable!()).is_ready());
}
