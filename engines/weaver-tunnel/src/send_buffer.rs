// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The kernel send buffer of a torrent peer's TCP socket: the size the
// operator asks for, what the host granted, and what a session's peer
// sockets waited on while they had bytes to send.
//
// The size is the most a socket may hold unacknowledged, so on a long path
// it bounds the rate. Unset, the socket is left as the host makes it, which
// on Linux grows the buffer by itself; a size, however small, ends that.
use std::{
    num::NonZeroU32,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use socket2::SockRef;
use tokio::{io::AsyncWrite, net::tcp::OwnedWriteHalf};

use crate::pipe::{Purpose, SocketClass};

// The send buffer each torrent peer socket asks its host for, 0 for none. A
// change applies to the next socket dialled or listened on.
static TORRENT_SEND_BYTES: AtomicU32 = AtomicU32::new(0);

// Put `bytes` in force as the send buffer of every torrent peer socket
// opened from now on, 0 to leave each as the host makes it. Says whether
// that changed the size in force.
pub fn set_torrent_send_bytes(bytes: u32) -> bool {
    TORRENT_SEND_BYTES.swap(bytes, Ordering::Relaxed) != bytes
}

// The send buffer a kernel socket for `purpose` asks for, or `None` to leave
// it as the host makes it. A proxy's endpoint asks for it when the one
// connection it carries is a torrent's.
pub fn send_bytes(purpose: &Purpose) -> Option<NonZeroU32> {
    match purpose {
        Purpose::Torrent
        | Purpose::ProxyEndpoint {
            carrying: Some(SocketClass::Torrent),
            ..
        } => NonZeroU32::new(TORRENT_SEND_BYTES.load(Ordering::Relaxed)),
        Purpose::Nntp { .. }
        | Purpose::NntpProbe { .. }
        | Purpose::ProxyEndpoint { .. }
        | Purpose::Feed { .. }
        | Purpose::Outbound
        | Purpose::Share { .. }
        | Purpose::ShareHost
        | Purpose::I2pRouterLink
        | Purpose::TorrentHttp
        | Purpose::TorrentWebSeed
        | Purpose::Probe
        | Purpose::Dns
        | Purpose::Datagram => None,
    }
}

// What came of asking a host for a socket's send buffer, each size in the
// bytes asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendBuffer {
    Granted { asked: NonZeroU32, granted: u32 },
    // The host holds sockets to less than was asked for.
    Capped { asked: NonZeroU32, granted: u32 },
    Failed { asked: NonZeroU32 },
}

impl SendBuffer {
    // Ask for `asked` on `socket`, and read what it got.
    pub(crate) fn ask<'s>(socket: impl Into<SockRef<'s>>, asked: NonZeroU32) -> Self {
        let socket = socket.into();
        let size = usize::try_from(asked.get()).unwrap_or(usize::MAX);
        let held = socket
            .set_send_buffer_size(size)
            .and_then(|()| socket.send_buffer_size());
        match held {
            Ok(held) => Self::read(asked, held),
            Err(error) => {
                tracing::debug!(asked, %error, "a socket kept its own send buffer");
                Self::Failed { asked }
            }
        }
    }

    // Linux holds, and reads back, twice what was asked for, the other half
    // being its own bookkeeping.
    fn read(asked: NonZeroU32, held: usize) -> Self {
        let held = if cfg!(any(target_os = "linux", target_os = "android")) {
            held / 2
        } else {
            held
        };
        let granted = u32::try_from(held).unwrap_or(u32::MAX);
        if granted < asked.get() {
            Self::Capped { asked, granted }
        } else {
            Self::Granted { asked, granted }
        }
    }
}

// Set `listener` to `asked`, which every connection it accepts takes from
// it, and say what it got.
pub fn size_listener(
    listener: &tokio::net::TcpListener,
    asked: Option<NonZeroU32>,
) -> Option<SendBuffer> {
    asked.map(|asked| SendBuffer::ask(listener, asked))
}

// How long sockets had bytes to send or to be acknowledged, and how much of
// it each limit held them back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SendTime {
    pub busy: Duration,
    // Waited for room in the send buffer.
    pub send_buffer: Duration,
    // Waited for the far side to take more.
    pub receive_window: Duration,
}

// What a session's peer sockets were granted, and what they waited on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PeerSendTotals {
    // The sockets that asked for a size, by what came of it.
    pub granted: u64,
    pub capped: u64,
    pub failed: u64,
    // The size the newest of them asked for, and the least and the most any
    // of them got.
    pub asked: Option<NonZeroU32>,
    pub smallest: Option<u32>,
    pub largest: Option<u32>,
    // Set once a socket was read, on a host that keeps these times.
    pub time: Option<SendTime>,
}

#[derive(Debug, Default)]
pub struct PeerSends(Mutex<PeerSendTotals>);

impl PeerSends {
    // Count a peer's socket, unless it asked for no size.
    pub fn opened(&self, buffer: Option<SendBuffer>) {
        let Some(buffer) = buffer else { return };
        let mut totals = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (asked, granted) = match buffer {
            SendBuffer::Granted { asked, granted } => {
                totals.granted += 1;
                (asked, Some(granted))
            }
            SendBuffer::Capped { asked, granted } => {
                totals.capped += 1;
                (asked, Some(granted))
            }
            SendBuffer::Failed { asked } => {
                totals.failed += 1;
                (asked, None)
            }
        };
        totals.asked = Some(asked);
        if let Some(granted) = granted {
            totals.smallest = Some(totals.smallest.map_or(granted, |least| least.min(granted)));
            totals.largest = totals.largest.max(Some(granted));
        }
    }

    pub fn totals(&self) -> PeerSendTotals {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // `half`, whose socket's waits are added here where the host tells them.
    pub fn watch(self: &Arc<Self>, half: OwnedWriteHalf) -> Box<dyn AsyncWrite + Unpin + Send> {
        #[cfg(target_os = "linux")]
        return Box::new(waits::Watched::new(half, Arc::clone(self)));
        #[cfg(not(target_os = "linux"))]
        Box::new(half)
    }
}

#[cfg(target_os = "linux")]
mod waits {
    use std::{
        io, mem,
        os::fd::AsRawFd,
        pin::Pin,
        sync::{Arc, PoisonError},
        task::{Context, Poll},
        time::{Duration, Instant},
    };

    use tokio::{
        io::AsyncWrite,
        net::{TcpStream, tcp::OwnedWriteHalf},
    };

    use super::{PeerSends, SendTime};

    // The least time between two reads of one socket while it is open.
    const EVERY: Duration = Duration::from_secs(1);

    // A socket's write half, read when a write finds the send buffer full,
    // at most once every `EVERY`, and once when it goes.
    pub(super) struct Watched {
        half: OwnedWriteHalf,
        sends: Arc<PeerSends>,
        counted: SendTime,
        read_at: Option<Instant>,
    }

    impl Watched {
        pub(super) fn new(half: OwnedWriteHalf, sends: Arc<PeerSends>) -> Self {
            Self {
                half,
                sends,
                counted: SendTime::default(),
                read_at: None,
            }
        }

        fn full(&mut self) {
            let now = Instant::now();
            if self
                .read_at
                .is_none_or(|at| now.duration_since(at) >= EVERY)
            {
                self.read_at = Some(now);
                self.count();
            }
        }

        // Add what the socket waited since it was last read.
        fn count(&mut self) {
            let Some(now) = send_time(self.half.as_ref()) else {
                return;
            };
            let before = mem::replace(&mut self.counted, now);
            let mut totals = self.sends.0.lock().unwrap_or_else(PoisonError::into_inner);
            let time = totals.time.get_or_insert_default();
            time.busy += now.busy.saturating_sub(before.busy);
            time.send_buffer += now.send_buffer.saturating_sub(before.send_buffer);
            time.receive_window += now.receive_window.saturating_sub(before.receive_window);
        }

        fn noting<T>(&mut self, written: Poll<T>) -> Poll<T> {
            if written.is_pending() {
                self.full();
            }
            written
        }
    }

    impl Drop for Watched {
        fn drop(&mut self) {
            self.count();
        }
    }

    impl AsyncWrite for Watched {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            let written = Pin::new(&mut self.half).poll_write(cx, buf);
            self.noting(written)
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bufs: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            let written = Pin::new(&mut self.half).poll_write_vectored(cx, bufs);
            self.noting(written)
        }

        fn is_write_vectored(&self) -> bool {
            self.half.is_write_vectored()
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.half).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.half).poll_shutdown(cx)
        }
    }

    // The kernel's own account of `socket`, or `None` from a kernel that
    // keeps none.
    #[allow(unsafe_code)]
    pub(super) fn send_time(socket: &TcpStream) -> Option<SendTime> {
        const NEEDED: usize =
            mem::offset_of!(libc::tcp_info, tcpi_sndbuf_limited) + mem::size_of::<u64>();
        let mut length = libc::socklen_t::try_from(mem::size_of::<libc::tcp_info>()).ok()?;
        // SAFETY: `tcp_info` is plain integers, for which all zeroes is a
        // value. The descriptor is `socket`'s, open for the call, and the
        // kernel writes at most `length` bytes, the struct's own size.
        let (answer, info) = unsafe {
            let mut info: libc::tcp_info = mem::zeroed();
            let answer = libc::getsockopt(
                socket.as_raw_fd(),
                libc::IPPROTO_TCP,
                libc::TCP_INFO,
                (&raw mut info).cast(),
                &raw mut length,
            );
            (answer, info)
        };
        let told = usize::try_from(length).is_ok_and(|length| length >= NEEDED);
        (answer == 0 && told).then(|| SendTime {
            busy: Duration::from_micros(info.tcpi_busy_time),
            send_buffer: Duration::from_micros(info.tcpi_sndbuf_limited),
            receive_window: Duration::from_micros(info.tcpi_rwnd_limited),
        })
    }
}

#[cfg(test)]
#[path = "send_buffer_tests.rs"]
mod tests;
