// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A leg's I2P exit as the torrent engine reaches it: the session's I2P
//! peers are dialled and accepted through the route's `I2pLeg`, whichever
//! router stands behind it.

use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::{mpsc, watch};
use weaver_torrent::network::{
    BoxAsyncReadVectored, BoxAsyncWrite, BoxFuture, DestHash, I2pEndpoint, I2pLocal,
};
use weaver_tunnel::i2p::{I2pLeg, Peer, SESSION_RETRY_FIRST, SessionState};
use weaver_tunnel::pipe::{DialError, Dialed, InboundListener, PeerIdentity, cooldown_from};

use super::{Abort, Counted, halves};

type Halves = (BoxAsyncReadVectored, BoxAsyncWrite);
type Accepted = (Halves, DestHash);

/// The I2P endpoint of a leg whose exit is an I2P hop. It follows the
/// leg's session as the engine's `local`, dials peers by the hash of their
/// destination, and keeps one listener at the session's destination,
/// opened the first time a peer is asked for. Opening that listener brings
/// the session up, so a session that only seeds is reachable without
/// having dialled anyone.
pub struct LegI2p {
    leg: Arc<dyn I2pLeg>,
    local: watch::Receiver<Option<I2pLocal>>,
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

impl LegI2p {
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

// Turns the leg's session state into the engine's `local`. A generation is
// the endpoint's own: each session seen up after none, or after another, is
// a new one, whatever the router numbers it.
#[derive(Default)]
struct Follower {
    generation: u64,
    current: Option<(u64, DestHash)>,
}

impl Follower {
    fn local(&mut self, state: &SessionState) -> Option<I2pLocal> {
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
        Some(I2pLocal {
            generation: self.generation,
            destination: session.destination.as_base64().into(),
            hash,
        })
    }

    // Wakes on each change of the state alone; ends when the leg's state
    // ends, leaving no destination, or when the endpoint is dropped.
    async fn run(
        mut self,
        mut state: watch::Receiver<SessionState>,
        publish: watch::Sender<Option<I2pLocal>>,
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
                    Ok(_) => Served::SessionEnded,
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

// A stream the leg opened or accepted, its bytes read counted as the leg
// counts a TCP peer link's. It has no address, so no path is held by one.
fn counted(dialed: Dialed) -> Halves {
    let (read, write) = halves(dialed.stream, dialed.read_mark);
    let read = Counted {
        read,
        outcome: dialed.outcome,
        _rides: None,
    };
    (Box::new(read) as BoxAsyncReadVectored, write)
}

// What a failed dial says, without the peer it was to: a hash is never
// written.
fn dial_failed(error: &DialError) -> io::Error {
    let (kind, said) = match error {
        DialError::Destination(_) | DialError::Refused(_) => (
            io::ErrorKind::ConnectionRefused,
            "the I2P peer could not be reached",
        ),
        DialError::I2p(fault) if fault.is_destinations() => (
            io::ErrorKind::ConnectionRefused,
            "the I2P peer could not be reached",
        ),
        DialError::I2p(_) => (io::ErrorKind::Other, "the I2P leg failed"),
        DialError::Timeout { .. } => (io::ErrorKind::TimedOut, "the I2P dial timed out"),
        DialError::AtCapacity(_) | DialError::SessionBudget => {
            (io::ErrorKind::WouldBlock, "the I2P leg has no room")
        }
        DialError::Skipped(_) => (io::ErrorKind::NotConnected, "the I2P leg is not open"),
        DialError::Bind(_) | DialError::Egress(_) | DialError::Hop { .. } | DialError::Fatal(_) => {
            (io::ErrorKind::Other, "the I2P leg failed")
        }
    };
    io::Error::new(kind, said)
}

impl I2pEndpoint for LegI2p {
    fn local(&self) -> watch::Receiver<Option<I2pLocal>> {
        self.local.clone()
    }

    fn connect(&self, to: DestHash) -> BoxFuture<'_, io::Result<Halves>> {
        Box::pin(async move {
            // The dial runs as a task of its own: its future is not Sync,
            // and the session's are.
            let leg = Arc::clone(&self.leg);
            let mut dial = Abort(tokio::spawn(
                async move { leg.open(Peer::Hash(to), 0).await },
            ));
            let dialed = (&mut dial.0)
                .await
                .map_err(io::Error::other)?
                .map_err(|error| dial_failed(&error))?;
            Ok(counted(dialed))
        })
    }

    fn accept(&self) -> BoxFuture<'_, io::Result<Accepted>> {
        self.start_listening();
        Box::pin(async move {
            self.inbox.lock().await.recv().await.ok_or_else(|| {
                io::Error::new(io::ErrorKind::BrokenPipe, "the I2P listener has stopped")
            })
        })
    }
}

#[cfg(test)]
#[path = "i2p_tests.rs"]
mod tests;
