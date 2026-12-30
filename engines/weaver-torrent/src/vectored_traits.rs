// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::{future::poll_fn, io::IoSliceMut, pin::Pin, task::Poll};

use tokio::io::AsyncRead;

pub trait AsyncReadVectored: AsyncRead + Unpin {
    fn poll_read_vectored(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<std::io::Result<usize>>;

    /// Asks the stream not to wake its reader before `bytes` are buffered,
    /// unless it ends or fails first: the reader can do nothing with fewer.
    /// A read still returns what is buffered. A stream that cannot hold a
    /// mark wakes on every byte, as it did.
    fn set_read_mark(&mut self, _bytes: usize) {}
}

impl<T: ?Sized + AsyncReadVectored> AsyncReadVectored for &mut T {
    fn poll_read_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut **self).poll_read_vectored(cx, vec)
    }

    fn set_read_mark(&mut self, bytes: usize) {
        (**self).set_read_mark(bytes);
    }
}

impl<T: ?Sized + AsyncReadVectored> AsyncReadVectored for Box<T> {
    fn poll_read_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut **self).poll_read_vectored(cx, vec)
    }

    fn set_read_mark(&mut self, bytes: usize) {
        (**self).set_read_mark(bytes);
    }
}

pub trait AsyncReadVectoredExt {
    async fn read_vectored(&mut self, vec: &mut [IoSliceMut<'_>]) -> std::io::Result<usize>;
}

impl<T: AsyncReadVectored> AsyncReadVectoredExt for T {
    async fn read_vectored(&mut self, vec: &mut [IoSliceMut<'_>]) -> std::io::Result<usize> {
        poll_fn(|cx| Pin::new(&mut *self).poll_read_vectored(cx, vec)).await
    }
}

impl AsyncReadVectored for tokio::net::tcp::OwnedReadHalf {
    fn poll_read_vectored(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        loop {
            match this.try_read_vectored(vec) {
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::task::ready!(this.as_ref().poll_read_ready(cx)?);
                    continue;
                }
                res => return Poll::Ready(res),
            }
        }
    }

    /// The socket's receive low-water mark (`SO_RCVLOWAT`): its readiness
    /// waits for `bytes`, and an end or an error is told at once.
    #[cfg(unix)]
    fn set_read_mark(&mut self, bytes: usize) {
        use nix::libc;
        use std::os::fd::AsRawFd;
        let value = libc::c_int::try_from(bytes.max(1)).unwrap_or(libc::c_int::MAX);
        let Ok(len) = libc::socklen_t::try_from(std::mem::size_of::<libc::c_int>()) else {
            return;
        };
        // SAFETY: the descriptor is this socket's and open while `self` is;
        // SO_RCVLOWAT takes a c_int, which `value` is, at its own size.
        let set = unsafe {
            libc::setsockopt(
                self.as_ref().as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVLOWAT,
                std::ptr::from_ref(&value).cast(),
                len,
            )
        };
        #[cfg(test)]
        MARKS_SET.with(|marks| marks.set(marks.get() + 1));
        if set != 0 {
            tracing::trace!(
                error = %std::io::Error::last_os_error(),
                "the socket took no read mark"
            );
        }
    }
}

#[cfg(test)]
thread_local! {
    static MARKS_SET: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The read marks set on kernel sockets by this thread so far.
#[cfg(all(test, unix))]
pub(crate) fn marks_set() -> u64 {
    MARKS_SET.with(std::cell::Cell::get)
}

impl AsyncReadVectored for weaver_utp::UtpStreamReadHalf {
    fn poll_read_vectored(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<std::io::Result<usize>> {
        weaver_utp::UtpStreamReadHalf::poll_read_vectored(self, cx, vec)
    }

    fn set_read_mark(&mut self, bytes: usize) {
        weaver_utp::UtpStreamReadHalf::set_read_mark(self, bytes);
    }
}

pub struct AsyncReadToVectoredCompat<T>(T);

impl<T: AsyncRead + Unpin> AsyncRead for AsyncReadToVectoredCompat<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
    }
}

impl<T: AsyncRead + Unpin> AsyncReadVectored for AsyncReadToVectoredCompat<T> {
    fn poll_read_vectored(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let first_non_empty = match vec.iter_mut().find(|s| !s.is_empty()) {
            Some(s) => &mut **s,
            None => return Poll::Ready(Ok(0)),
        };
        let mut rbuf = tokio::io::ReadBuf::new(first_non_empty);
        std::task::ready!(self.poll_read(cx, &mut rbuf)?);
        Poll::Ready(Ok(rbuf.filled().len()))
    }
}

pub trait AsyncReadVectoredIntoCompat: Sized {
    fn into_vectored_compat(self) -> AsyncReadToVectoredCompat<Self>;
}

impl<T: AsyncRead + Unpin + Sized> AsyncReadVectoredIntoCompat for T {
    fn into_vectored_compat(self) -> AsyncReadToVectoredCompat<Self> {
        AsyncReadToVectoredCompat(self)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use nix::libc;
    use std::os::fd::AsRawFd;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Wake, Waker};
    use tokio::io::AsyncWriteExt;

    /// A waker that counts its wakes and passes them on.
    struct Counting {
        wakes: AtomicUsize,
        inner: Waker,
    }

    impl Wake for Counting {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.wakes.fetch_add(1, Ordering::Relaxed);
            self.inner.wake_by_ref();
        }
    }

    // The bytes the socket holds that no read took yet.
    fn unread(fd: std::os::fd::RawFd) -> usize {
        let mut n: libc::c_int = 0;
        // SAFETY: FIONREAD writes one c_int, `n`, for an open socket.
        let got = unsafe { libc::ioctl(fd, libc::FIONREAD, &mut n) };
        assert_eq!(got, 0, "{}", std::io::Error::last_os_error());
        usize::try_from(n).unwrap()
    }

    fn sockopt(fd: std::os::fd::RawFd, name: libc::c_int) -> libc::c_int {
        let mut value: libc::c_int = 0;
        let mut len = libc::socklen_t::try_from(std::mem::size_of::<libc::c_int>()).unwrap();
        // SAFETY: the option is a c_int, read into `value` at its size.
        let got = unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                name,
                std::ptr::from_mut(&mut value).cast(),
                &mut len,
            )
        };
        assert_eq!(got, 0, "{}", std::io::Error::last_os_error());
        value
    }

    /// A loopback connection: the dialling end's halves, through the
    /// crate's kernel sockets, and the accepted end's socket.
    async fn pair() -> (
        (
            crate::type_aliases::BoxAsyncReadVectored,
            crate::type_aliases::BoxAsyncWrite,
        ),
        tokio::net::TcpStream,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (sender, accepted) = tokio::join!(crate::test_support::tcp(addr), async {
            listener.accept().await.unwrap().0
        });
        (sender.unwrap(), accepted)
    }

    /// A block sent over loopback in `write`-byte writes, each in the
    /// reader's socket before the next is sent, read with the reader's mark
    /// at `mark`: the reader's wakes until it has the whole block.
    async fn wakes_for_a_block(write: usize, mark: Option<usize>) -> usize {
        const BLOCK: usize = 16 * 1024;
        let ((_sent_to, mut sender), receiver) = pair().await;
        let fd = receiver.as_raw_fd();
        let (mut reader, _keep) = receiver.into_split();
        if let Some(mark) = mark {
            reader.set_read_mark(mark);
        }
        let read = Arc::new(AtomicUsize::new(0));
        let wakes = Arc::new(AtomicUsize::new(0));
        // Told when the reader first waits. A write it took before that
        // would leave less than its mark to come.
        let (waits, waiting) = tokio::sync::oneshot::channel();
        let reading = tokio::spawn({
            let (read, wakes) = (read.clone(), wakes.clone());
            async move {
                let mut buf = vec![0u8; BLOCK];
                let mut counting: Option<Arc<Counting>> = None;
                let mut waits = Some(waits);
                while read.load(Ordering::Relaxed) < BLOCK {
                    let n = std::future::poll_fn(|cx| {
                        let waker = counting
                            .get_or_insert_with(|| {
                                Arc::new(Counting {
                                    wakes: AtomicUsize::new(0),
                                    inner: cx.waker().clone(),
                                })
                            })
                            .clone();
                        let waker = Waker::from(waker);
                        let mut cx = std::task::Context::from_waker(&waker);
                        let at = read.load(Ordering::Relaxed);
                        let polled = Pin::new(&mut reader)
                            .poll_read_vectored(&mut cx, &mut [IoSliceMut::new(&mut buf[at..])]);
                        if polled.is_pending()
                            && let Some(waits) = waits.take()
                        {
                            waits.send(()).unwrap();
                        }
                        polled
                    })
                    .await
                    .unwrap();
                    assert_ne!(n, 0, "the stream ended");
                    read.fetch_add(n, Ordering::Relaxed);
                }
                wakes.store(
                    counting.map_or(0, |c| c.wakes.load(Ordering::Relaxed)),
                    Ordering::Relaxed,
                );
            }
        });
        waiting.await.unwrap();
        let block = vec![7u8; BLOCK];
        let mut sent = 0;
        for piece in block.chunks(write) {
            sender.write_all(piece).await.unwrap();
            sent += piece.len();
            // The write is in the reader's socket, or read from it.
            while unread(fd) + read.load(Ordering::Relaxed) < sent {
                tokio::task::yield_now().await;
            }
            // The reader has had its turn at what is in.
            tokio::task::yield_now().await;
        }
        reading.await.unwrap();
        wakes.load(Ordering::Relaxed)
    }

    // A block in small writes wakes a reader whose mark is the block once,
    // when it is all in; with no mark, its writes wake the reader each.
    #[tokio::test]
    async fn a_kernel_socket_wakes_its_reader_at_its_mark() {
        let before = marks_set();
        let marked = wakes_for_a_block(1812, Some(16 * 1024)).await;
        assert_eq!(marks_set() - before, 1, "one setsockopt for one mark");
        assert_eq!(marked, 1, "the block woke its reader {marked} times");
        let unmarked = wakes_for_a_block(1812, None).await;
        assert!(
            unmarked > 1,
            "with no mark the block woke its reader {unmarked} times"
        );
    }

    // The end of the stream wakes a reader below its mark, and reads as the
    // end once the bytes before it are taken.
    #[tokio::test]
    async fn a_kernel_socket_tells_its_end_below_the_mark() {
        let ((sent_to, mut sender), receiver) = pair().await;
        let (mut reader, _keep) = receiver.into_split();
        reader.set_read_mark(16 * 1024);
        sender.write_all(&[1u8; 100]).await.unwrap();
        sender.shutdown().await.unwrap();
        drop((sent_to, sender));
        let mut buf = [0u8; 256];
        let mut got = 0;
        loop {
            let n = std::future::poll_fn(|cx| {
                Pin::new(&mut reader).poll_read_vectored(cx, &mut [IoSliceMut::new(&mut buf)])
            })
            .await
            .unwrap();
            if n == 0 {
                break;
            }
            got += n;
        }
        assert_eq!(got, 100);
    }

    // A mark past the socket's receive buffer is held to what the buffer
    // can hold, so a reader never waits on bytes the sender cannot send.
    #[tokio::test]
    async fn a_mark_past_the_receive_buffer_is_held_to_it() {
        let (_sender, receiver) = pair().await;
        let fd = receiver.as_raw_fd();
        let (mut reader, _keep) = receiver.into_split();
        let buffer = sockopt(fd, libc::SO_RCVBUF);
        reader.set_read_mark(usize::try_from(buffer).unwrap() * 4);
        let mark = sockopt(fd, libc::SO_RCVLOWAT);
        let buffer_after = sockopt(fd, libc::SO_RCVBUF);
        eprintln!("SO_RCVBUF {buffer} -> {buffer_after}, SO_RCVLOWAT {mark}");
        assert!(
            mark <= buffer_after,
            "mark {mark} past the buffer {buffer_after}"
        );
    }
}
