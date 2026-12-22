// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A kernel datagram socket and its place in a runtime's reactor. Each send
//! and receive is a closure that makes one system call: it is run again,
//! once the socket is ready, for as long as it fails with `WouldBlock`.

pub(crate) use sys::Polled;

// Linux reports a socket registered for writability writable again each time
// a datagram it sent is freed, which wakes the reactor's thread for every
// datagram sent. So the socket is registered to be read alone, and sends go
// straight to the kernel. Only one the kernel refuses for want of room waits
// for writability, on a duplicate of the descriptor, since the reactor holds
// each descriptor once.
#[cfg(any(target_os = "linux", target_os = "android"))]
mod sys {
    use std::{
        io,
        os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd},
        sync::Arc,
        task::{Context, Poll, ready},
    };

    use tokio::{
        io::{Interest, unix::AsyncFd},
        runtime::Handle,
        task::coop,
    };

    type Room = Arc<AsyncFd<OwnedFd>>;

    pub(crate) struct Polled<S: AsRawFd = std::net::UdpSocket> {
        socket: AsyncFd<S>,
        // The wait for room in the send buffer, shared by every send that
        // waits: there from a send the kernel refused until the socket is
        // writable again, when the first to see that drops it.
        room: parking_lot::Mutex<Option<Room>>,
        // The runtime the socket is registered with, and each wait too.
        runtime: Handle,
        // Waits registered since the socket was.
        #[cfg(test)]
        pub(super) waits: std::sync::atomic::AtomicUsize,
    }

    impl<S: AsFd + AsRawFd> Polled<S> {
        /// `socket`, which does not block, registered with the runtime
        /// entered.
        pub(crate) fn new(socket: S) -> io::Result<Self> {
            Ok(Self {
                // SAFETY: `S` owns its descriptor, open for as long as it
                // lives, and the `AsyncFd` never gives it out by value or
                // mutably.
                socket: unsafe { AsyncFd::register_with_interest(socket, Interest::READABLE) }?,
                room: parking_lot::Mutex::new(None),
                runtime: Handle::current(),
                #[cfg(test)]
                waits: std::sync::atomic::AtomicUsize::new(0),
            })
        }

        /// `take` once there is something to receive. One task at a time
        /// waits here.
        pub(crate) fn poll_recv<R>(
            &self,
            cx: &mut Context<'_>,
            mut take: impl FnMut() -> io::Result<R>,
        ) -> Poll<io::Result<R>> {
            loop {
                let mut ready = ready!(self.socket.poll_read_ready(cx))?;
                if let Ok(taken) = ready.try_io(|_| take()) {
                    return Poll::Ready(taken);
                }
            }
        }

        /// `take` once there is something to receive, alongside any number
        /// of other tasks.
        pub(crate) async fn recv<R>(
            &self,
            mut take: impl FnMut() -> io::Result<R>,
        ) -> io::Result<R> {
            self.socket
                .async_io(Interest::READABLE | Interest::ERROR, |_| take())
                .await
        }

        /// Until there may be something to receive, alongside any number of
        /// other tasks.
        pub(crate) async fn readable(&self) -> io::Result<()> {
            self.socket
                .readable()
                .await
                .map(|mut ready| ready.retain_ready())
        }

        /// `take` now, if there may be something to receive.
        pub(crate) fn try_recv<R>(&self, mut take: impl FnMut() -> io::Result<R>) -> io::Result<R> {
            self.socket.try_io(Interest::READABLE, |_| take())
        }

        /// `give` once the kernel has room for it. One task at a time waits
        /// here.
        pub(crate) fn poll_send<R>(
            &self,
            cx: &mut Context<'_>,
            mut give: impl FnMut() -> io::Result<R>,
        ) -> Poll<io::Result<R>> {
            let turn = ready!(coop::poll_proceed(cx));
            let mut waiting = self.room.lock().clone();
            loop {
                if let Some(room) = waiting {
                    let writable = ready!(room.poll_write_ready(cx)).map(drop);
                    self.end_wait(&room);
                    writable?;
                }
                match give() {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        waiting = Some(self.wait()?);
                    }
                    given => {
                        turn.made_progress();
                        return Poll::Ready(given);
                    }
                }
            }
        }

        /// `give` once the kernel has room for it, alongside any number of
        /// other tasks.
        pub(crate) async fn send<R>(
            &self,
            mut give: impl FnMut() -> io::Result<R>,
        ) -> io::Result<R> {
            std::future::poll_fn(|cx| coop::poll_proceed(cx).map(|turn| turn.made_progress()))
                .await;
            let mut waiting = self.room.lock().clone();
            loop {
                if let Some(room) = waiting {
                    let writable = room.writable().await.map(drop);
                    self.end_wait(&room);
                    writable?;
                }
                match give() {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        waiting = Some(self.wait()?);
                    }
                    given => return given,
                }
            }
        }

        /// `give` now, or `WouldBlock`: waits for nothing and leaves no
        /// waker, so it may run alongside the sends that wait. Behind one
        /// that does, the kernel is asked again only once it has had room.
        pub(crate) fn try_send<R>(&self, mut give: impl FnMut() -> io::Result<R>) -> io::Result<R> {
            let Some(room) = self.room.lock().clone() else {
                return give();
            };
            let given = room.try_io(Interest::WRITABLE, |_| give());
            if !matches!(&given, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
                self.end_wait(&room);
            }
            given
        }

        // The wait under way, or one begun now: the reactor reports a
        // socket already writable as it is registered, so room that came
        // since the refusal is not missed.
        fn wait(&self) -> io::Result<Room> {
            let mut held = self.room.lock();
            if let Some(room) = &*held {
                return Ok(room.clone());
            }
            let descriptor = self.socket.as_fd().try_clone_to_owned()?;
            let _entered = self.runtime.enter();
            // SAFETY: an `OwnedFd` holds one open descriptor for as long as
            // it lives, and the `AsyncFd` never gives it out by value or
            // mutably.
            let room = Arc::new(unsafe {
                AsyncFd::register_with_interest(descriptor, Interest::WRITABLE)
            }?);
            #[cfg(test)]
            self.waits
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            *held = Some(room.clone());
            Ok(room)
        }

        fn end_wait(&self, over: &Room) {
            let mut held = self.room.lock();
            if held.as_ref().is_some_and(|room| Arc::ptr_eq(room, over)) {
                *held = None;
            }
        }
    }

    impl<S: AsRawFd> AsFd for Polled<S> {
        fn as_fd(&self) -> BorrowedFd<'_> {
            self.socket.as_fd()
        }
    }

    impl<S: AsRawFd> AsRawFd for Polled<S> {
        fn as_raw_fd(&self) -> RawFd {
            self.socket.as_raw_fd()
        }
    }
}

// Other hosts do not report a socket writable again for a datagram sent:
// Apple's keep none of a datagram socket's sends in its send buffer, and
// Windows' reactor reports readiness once until a call is refused.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
mod sys {
    use std::{
        io,
        task::{Context, Poll, ready},
    };

    use tokio::io::Interest;

    pub(crate) struct Polled(tokio::net::UdpSocket);

    impl Polled {
        /// `socket`, which does not block, registered with the runtime
        /// entered.
        pub(crate) fn new(socket: std::net::UdpSocket) -> io::Result<Self> {
            tokio::net::UdpSocket::from_std(socket).map(Self)
        }

        /// `take` once there is something to receive. One task at a time
        /// waits here.
        pub(crate) fn poll_recv<R>(
            &self,
            cx: &mut Context<'_>,
            mut take: impl FnMut() -> io::Result<R>,
        ) -> Poll<io::Result<R>> {
            loop {
                ready!(self.0.poll_recv_ready(cx))?;
                match self.0.try_io(Interest::READABLE, &mut take) {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                    taken => return Poll::Ready(taken),
                }
            }
        }

        /// `take` once there is something to receive, alongside any number
        /// of other tasks.
        pub(crate) async fn recv<R>(&self, take: impl FnMut() -> io::Result<R>) -> io::Result<R> {
            self.0
                .async_io(Interest::READABLE | Interest::ERROR, take)
                .await
        }

        /// Until there may be something to receive, alongside any number of
        /// other tasks.
        pub(crate) async fn readable(&self) -> io::Result<()> {
            self.0.readable().await
        }

        /// `take` now, if there may be something to receive.
        pub(crate) fn try_recv<R>(&self, take: impl FnMut() -> io::Result<R>) -> io::Result<R> {
            self.0.try_io(Interest::READABLE, take)
        }

        /// `give` once the kernel has room for it. One task at a time waits
        /// here.
        pub(crate) fn poll_send<R>(
            &self,
            cx: &mut Context<'_>,
            mut give: impl FnMut() -> io::Result<R>,
        ) -> Poll<io::Result<R>> {
            loop {
                ready!(self.0.poll_send_ready(cx))?;
                match self.0.try_io(Interest::WRITABLE, &mut give) {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                    given => return Poll::Ready(given),
                }
            }
        }

        /// `give` once the kernel has room for it, alongside any number of
        /// other tasks.
        pub(crate) async fn send<R>(&self, give: impl FnMut() -> io::Result<R>) -> io::Result<R> {
            self.0.async_io(Interest::WRITABLE, give).await
        }

        /// `give` now, or `WouldBlock`: waits for nothing and leaves no
        /// waker, so it may run alongside the sends that wait.
        pub(crate) fn try_send<R>(&self, give: impl FnMut() -> io::Result<R>) -> io::Result<R> {
            self.0.try_io(Interest::WRITABLE, give)
        }
    }

    #[cfg(unix)]
    impl std::os::fd::AsFd for Polled {
        fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
            self.0.as_fd()
        }
    }

    #[cfg(unix)]
    impl std::os::fd::AsRawFd for Polled {
        fn as_raw_fd(&self) -> std::os::fd::RawFd {
            self.0.as_raw_fd()
        }
    }

    #[cfg(windows)]
    impl std::os::windows::io::AsSocket for Polled {
        fn as_socket(&self) -> std::os::windows::io::BorrowedSocket<'_> {
            self.0.as_socket()
        }
    }

    #[cfg(windows)]
    impl std::os::windows::io::AsRawSocket for Polled {
        fn as_raw_socket(&self) -> std::os::windows::io::RawSocket {
            self.0.as_raw_socket()
        }
    }
}

#[cfg(test)]
mod tests;
