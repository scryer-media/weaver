// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The route's I2P leg as the session holds it: the leg's session state
//! followed as this side's destination, peers dialled by the hash of
//! theirs, and one listener at ours, whichever router stands behind the
//! leg.

use std::io::{self, IoSliceMut};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::{mpsc, watch};
use weaver_tunnel::bridge::ConnectionOutcome;
use weaver_tunnel::i2p::session::{Fault, FirstBytes, NoSessionCause};
use weaver_tunnel::i2p::{I2pLeg, Peer, SESSION_RETRY_FIRST, SessionState};
use weaver_tunnel::pipe::{
    DialError, Dialed, DialedStream, InboundListener, PeerIdentity, cooldown_from,
};

use crate::network::DestHash;
use crate::type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite};
use crate::vectored_traits::{AsyncReadVectored, AsyncReadVectoredIntoCompat};

pub(crate) type Halves = (BoxAsyncReadVectored, BoxAsyncWrite);
type Accepted = (Halves, DestHash);

/// This side of the session: what peers dial to reach it. Each session
/// seen up after none, or after another, is a new generation, whatever
/// the router numbers it.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Local {
    pub generation: u64,
    /// The full destination, base64 as I2P writes it: what a tracker is
    /// told in `ip=`.
    pub destination: Arc<str>,
    /// The destination's hash: what peers are told of it.
    pub hash: DestHash,
}

// A destination is never written: a log names its generation.
impl std::fmt::Debug for Local {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Local")
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

struct Abort<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for Abort<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The leg, held for the session. It keeps one listener at the session's
/// destination, opened the first time a peer is asked for. Opening that
/// listener brings the session up, so a session that only seeds is
/// reachable without having dialled anyone.
pub(crate) struct I2pSession {
    leg: Arc<dyn I2pLeg>,
    local: watch::Receiver<Option<Local>>,
    _follower: Abort<()>,
    // What the listener's task hands on: one stream at a time waits here
    // for `accept`, so an accept dropped before it takes one loses none.
    inbox: tokio::sync::Mutex<mpsc::Receiver<Accepted>>,
    // The sender the listener's task takes when it starts, and the task.
    listening: Mutex<Listening>,
}

struct Listening {
    handing: Option<mpsc::Sender<Accepted>>,
    _task: Option<Abort<()>>,
}

impl I2pSession {
    pub fn new(leg: Arc<dyn I2pLeg>) -> Self {
        let state = leg.session_state();
        let mut follower = Follower::default();
        let (publish, local) = watch::channel(follower.local(&state.borrow()));
        let follow = tokio::spawn(follower.run(state, publish));
        let (handing, inbox) = mpsc::channel(1);
        Self {
            leg,
            local,
            _follower: Abort(follow),
            inbox: tokio::sync::Mutex::new(inbox),
            listening: Mutex::new(Listening {
                handing: Some(handing),
                _task: None,
            }),
        }
    }

    /// This side of the session, None while it has none (not yet open, or
    /// lost).
    pub fn local(&self) -> watch::Receiver<Option<Local>> {
        self.local.clone()
    }

    /// A stream to the destination whose hash is `to`, for `caller`, that
    /// sends `first` before anything else.
    pub async fn connect(
        &self,
        to: DestHash,
        caller: weaver_tunnel::i2p::session::Caller,
        first: FirstBytes<'_>,
    ) -> Result<Halves, DialError> {
        // The open runs as a task of its own: its future is not Sync, and
        // the session's are.
        let leg = Arc::clone(&self.leg);
        let first = first.bytes().to_vec();
        let mut open = Abort(tokio::spawn(async move {
            let Some(first) = FirstBytes::new(&first) else {
                return Err(DialError::Destination(io::ErrorKind::InvalidInput.into()));
            };
            leg.open(Peer::Hash(to), 0, caller, first).await
        }));
        let dialed = match (&mut open.0).await {
            Ok(opened) => opened?,
            Err(error) => match error.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                // Only a runtime that is ending cancels it.
                Err(_) => {
                    return Err(DialError::I2p(Fault::NoSession(NoSessionCause::Shut)));
                }
            },
        };
        Ok(counted(dialed))
    }

    /// The next stream a peer opened, with the hash of its destination.
    pub async fn accept(&self) -> io::Result<Accepted> {
        self.start_listening();
        self.inbox
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, ListenerStopped))
    }

    // The listener's task, started the first time a peer is asked for.
    fn start_listening(&self) {
        let mut listening = self
            .listening
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(handing) = listening.handing.take() {
            let task = tokio::spawn(listen(Arc::clone(&self.leg), handing));
            listening._task = Some(Abort(task));
        }
    }
}

// Turns the leg's session state into the session's `local`.
#[derive(Default)]
struct Follower {
    generation: u64,
    current: Option<(u64, DestHash)>,
}

impl Follower {
    fn local(&mut self, state: &SessionState) -> Option<Local> {
        let SessionState::Up(session) = state else {
            self.current = None;
            return None;
        };
        let hash = session.destination.hash();
        let key = (session.generation, hash);
        if self.current != Some(key) {
            self.current = Some(key);
            self.generation += 1;
        }
        Some(Local {
            generation: self.generation,
            destination: session.destination.as_base64().into(),
            hash,
        })
    }

    // Wakes on each change of the state alone; ends when the leg's state
    // ends, leaving no destination, or when the session is dropped.
    async fn run(
        mut self,
        mut state: watch::Receiver<SessionState>,
        publish: watch::Sender<Option<Local>>,
    ) {
        while state.changed().await.is_ok() {
            let local = self.local(&state.borrow_and_update());
            publish.send_if_modified(|now| {
                let changed = *now != local;
                *now = local;
                changed
            });
        }
        publish.send_replace(None);
    }
}

// Keeps one listener at the session's destination and hands on each stream
// it accepts with its peer's hash. A listener that cannot be opened is
// asked for again after the leg's own wait before a session is asked for
// again, or as soon as a session is up. A session that ends takes its
// listener with it: the next is opened at once, which asks the leg for a
// new session, since a leg brings no session up on its own.
async fn listen(leg: Arc<dyn I2pLeg>, handing: mpsc::Sender<Accepted>) {
    let mut state = leg.session_state();
    let mut failures = 0u32;
    loop {
        let seen = up_generation(&state.borrow_and_update());
        let listener = match leg.listen().await {
            Ok(listener) => listener,
            Err(error) => {
                failures = failures.saturating_add(1);
                tracing::debug!(%error, "the I2P leg could not listen");
                let wait = cooldown_from(SESSION_RETRY_FIRST, failures);
                tokio::select! {
                    () = tokio::time::sleep(wait) => {}
                    up = state.wait_for(|now| {
                        up_generation(now).is_some_and(|up| Some(up) != seen)
                    }) => {
                        if up.is_err() {
                            return;
                        }
                    }
                }
                continue;
            }
        };
        failures = 0;
        match serve(&*listener, &mut state, &handing).await {
            Served::SessionEnded => {}
            Served::Failed(error) => {
                failures = failures.saturating_add(1);
                tracing::debug!(%error, "the I2P listener failed");
                drop(listener);
                tokio::time::sleep(cooldown_from(SESSION_RETRY_FIRST, failures)).await;
            }
            Served::Unwanted => return,
        }
    }
}

enum Served {
    // The session the listener was opened on went down.
    SessionEnded,
    // The listener answered an error.
    Failed(weaver_tunnel::TunnelError),
    // Nothing takes the streams any more, or the leg's state is gone.
    Unwanted,
}

async fn serve(
    listener: &dyn InboundListener,
    state: &mut watch::Receiver<SessionState>,
    handing: &mpsc::Sender<Accepted>,
) -> Served {
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept_identified() => accepted,
            down = ended(state) => {
                return match down {
                    Ok(()) => Served::SessionEnded,
                    Err(_) => Served::Unwanted,
                };
            }
        };
        let (dialed, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => return Served::Failed(error),
        };
        let Some(PeerIdentity::I2p(hash)) = peer else {
            tracing::debug!("closing an I2P stream that names no peer");
            continue;
        };
        if handing.send((counted(dialed), hash)).await.is_err() {
            return Served::Unwanted;
        }
    }
}

// Until the session the listener serves is no longer up: down, being
// created, or replaced by another, however the changes were coalesced. A
// state that is never up under this listener leaves it be: the listener
// waits for a session itself.
async fn ended(state: &mut watch::Receiver<SessionState>) -> Result<(), watch::error::RecvError> {
    let serving = state
        .wait_for(|now| up_generation(now).is_some())
        .await
        .map(|now| up_generation(&now))?;
    state.wait_for(|now| up_generation(now) != serving).await?;
    Ok(())
}

fn up_generation(state: &SessionState) -> Option<u64> {
    match state {
        SessionState::Up(session) => Some(session.generation),
        SessionState::Down | SessionState::Creating => None,
    }
}

// A stream the leg opened or accepted, its bytes read counted as the route
// counts a TCP peer link's.
fn counted(dialed: Dialed) -> Halves {
    let (read, write) = match dialed.stream {
        DialedStream::Socket(socket) => {
            let (read, write) = socket.into_split();
            (
                Box::new(read) as BoxAsyncReadVectored,
                Box::new(write) as BoxAsyncWrite,
            )
        }
        DialedStream::Tunnel(stream) => {
            let (read, write) = tokio::io::split(stream);
            let read: BoxAsyncReadVectored = Box::new(read.into_vectored_compat());
            let read: BoxAsyncReadVectored = match dialed.read_mark {
                Some(mark) => Box::new(Marking { read, mark }),
                None => read,
            };
            (read, Box::new(write) as BoxAsyncWrite)
        }
    };
    let read = Counted {
        read,
        outcome: dialed.outcome,
    };
    (Box::new(read), write)
}

struct Counted {
    read: BoxAsyncReadVectored,
    outcome: Arc<ConnectionOutcome>,
}

impl AsyncRead for Counted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.read).poll_read(cx, buf);
        self.outcome.read(buf.filled().len() - before);
        polled
    }
}

impl AsyncReadVectored for Counted {
    fn poll_read_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.read).poll_read_vectored(cx, vec);
        if let Poll::Ready(Ok(read)) = polled {
            self.outcome.read(read);
        }
        polled
    }

    fn set_read_mark(&mut self, bytes: usize) {
        self.read.set_read_mark(bytes);
    }
}

// A tunnel stream's read half whose read mark goes to the socket beneath
// it through the handle the stream was opened with.
struct Marking {
    read: BoxAsyncReadVectored,
    mark: weaver_tunnel::ReadMark,
}

impl AsyncRead for Marking {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.read).poll_read(cx, buf)
    }
}

impl AsyncReadVectored for Marking {
    fn poll_read_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.read).poll_read_vectored(cx, vec)
    }

    fn set_read_mark(&mut self, bytes: usize) {
        self.mark.set(bytes);
    }
}

#[cfg(test)]
mod tests;

/// The I2P listener ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the I2P listener has stopped")]
struct ListenerStopped;
