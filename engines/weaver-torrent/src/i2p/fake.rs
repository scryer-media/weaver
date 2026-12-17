// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! In-process I2P endpoints for tests: each has a destination on one shared
//! fake network, and a connect to another's hash opens an in-memory stream
//! its accept takes. A test sets how long a connect takes, makes the next
//! ones fail, takes a destination away or gives a new one.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::{mpsc, watch};

use crate::network::{BoxFuture, I2pEndpoint, I2pHash, I2pLocal};
use crate::type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite};

type Halves = (BoxAsyncReadVectored, BoxAsyncWrite);
type Incoming = (tokio::io::DuplexStream, I2pHash);

/// The fake network endpoints reach each other on.
#[derive(Default, Clone)]
pub(crate) struct FakeI2p {
    listening: Arc<Mutex<HashMap<I2pHash, mpsc::UnboundedSender<Incoming>>>>,
}

/// One endpoint of the network.
pub(crate) struct FakeEndpoint {
    net: FakeI2p,
    seed: u8,
    local: watch::Sender<Option<I2pLocal>>,
    incoming_tx: mpsc::UnboundedSender<Incoming>,
    incoming: tokio::sync::Mutex<mpsc::UnboundedReceiver<Incoming>>,
    delay: Mutex<Duration>,
    failing: Mutex<usize>,
    // While it holds, a connect waits before it opens a stream.
    gate: watch::Sender<bool>,
    // The connects waiting at the gate.
    at_gate: watch::Sender<usize>,
    // While it holds, a link that reached it waits before its accept
    // takes it.
    accept_gate: watch::Sender<bool>,
    /// Connects asked of it.
    pub connects: AtomicUsize,
    /// Links it accepted.
    pub accepted: AtomicUsize,
}

impl FakeI2p {
    /// Two endpoints on one network, each with a destination.
    pub fn pair() -> (Arc<FakeEndpoint>, Arc<FakeEndpoint>) {
        let net = Self::default();
        (net.endpoint(1), net.endpoint(2))
    }

    /// An endpoint on the network, its destination at generation 1 made from
    /// `seed`.
    pub fn endpoint(&self, seed: u8) -> Arc<FakeEndpoint> {
        let (incoming_tx, incoming) = mpsc::unbounded_channel();
        let endpoint = Arc::new(FakeEndpoint {
            net: self.clone(),
            seed,
            local: watch::Sender::new(None),
            incoming_tx,
            incoming: tokio::sync::Mutex::new(incoming),
            delay: Mutex::new(Duration::ZERO),
            failing: Mutex::new(0),
            gate: watch::Sender::new(false),
            at_gate: watch::Sender::new(0),
            accept_gate: watch::Sender::new(false),
            connects: AtomicUsize::new(0),
            accepted: AtomicUsize::new(0),
        });
        endpoint.open(1);
        endpoint
    }
}

impl FakeEndpoint {
    /// The destination of generation `generation`.
    pub fn local_at(seed: u8, generation: u64) -> I2pLocal {
        let mut hash = [seed; 32];
        hash[..8].copy_from_slice(&generation.to_le_bytes());
        I2pLocal {
            generation,
            destination: format!("dest{seed}~gen{generation}-AAAA").into(),
            hash: I2pHash(hash),
        }
    }

    /// A destination of generation `generation`, in place of the one it has.
    pub fn open(&self, generation: u64) {
        self.close();
        let local = Self::local_at(self.seed, generation);
        self.net
            .listening
            .lock()
            .insert(local.hash, self.incoming_tx.clone());
        self.local.send_replace(Some(local));
    }

    /// No destination: no peer reaches it, and it dials none.
    pub fn close(&self) {
        if let Some(old) = self.local.send_replace(None) {
            self.net.listening.lock().remove(&old.hash);
        }
    }

    /// Its destination now.
    pub fn hash(&self) -> Option<I2pHash> {
        self.local.borrow().as_ref().map(|l| l.hash)
    }

    /// Each connect takes `delay` from now on.
    pub fn set_delay(&self, delay: Duration) {
        *self.delay.lock() = delay;
    }

    /// The next `n` connects are refused.
    pub fn fail_next(&self, n: usize) {
        *self.failing.lock() = n;
    }

    /// Connects wait before they open a stream, until
    /// [`Self::release_connects`].
    pub fn hold_connects(&self) {
        self.gate.send_replace(true);
    }

    /// The connects held go on, and those after do not wait.
    pub fn release_connects(&self) {
        self.gate.send_replace(false);
    }

    /// Links that reach it wait before its accept takes them, until
    /// [`Self::release_accepts`].
    pub fn hold_accepts(&self) {
        self.accept_gate.send_replace(true);
    }

    /// The links held are taken, and those after do not wait.
    pub fn release_accepts(&self) {
        self.accept_gate.send_replace(false);
    }

    /// Resolves once `n` connects wait at the gate.
    pub async fn connects_held(&self, n: usize) {
        let _ = self.at_gate.subscribe().wait_for(|held| *held >= n).await;
    }
}

// A connect waiting at the gate, counted until it goes on or is dropped.
struct AtGate<'a>(&'a watch::Sender<usize>);

impl Drop for AtGate<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|held| *held -= 1);
    }
}

impl I2pEndpoint for FakeEndpoint {
    fn local(&self) -> watch::Receiver<Option<I2pLocal>> {
        self.local.subscribe()
    }

    fn connect(&self, to: I2pHash) -> BoxFuture<'_, io::Result<Halves>> {
        Box::pin(async move {
            self.connects.fetch_add(1, Ordering::Relaxed);
            let mut gate = self.gate.subscribe();
            if *gate.borrow_and_update() {
                self.at_gate.send_modify(|held| *held += 1);
                let _at_gate = AtGate(&self.at_gate);
                let _ = gate.wait_for(|held| !held).await;
            }
            let delay = *self.delay.lock();
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let refused = {
                let mut failing = self.failing.lock();
                let refused = *failing > 0;
                *failing = failing.saturating_sub(1);
                refused
            };
            if refused {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            let Some(from) = self.hash() else {
                return Err(io::Error::other("no destination"));
            };
            let Some(theirs) = self.net.listening.lock().get(&to).cloned() else {
                return Err(io::ErrorKind::HostUnreachable.into());
            };
            let (ours, their_end) = tokio::io::duplex(1 << 16);
            theirs
                .send((their_end, from))
                .map_err(|_| io::Error::from(io::ErrorKind::ConnectionRefused))?;
            Ok(crate::peer_info_reader::tests::halves(ours))
        })
    }

    fn accept(&self) -> BoxFuture<'_, io::Result<(Halves, I2pHash)>> {
        Box::pin(async move {
            let (stream, from) = self
                .incoming
                .lock()
                .await
                .recv()
                .await
                .ok_or_else(|| io::Error::other("closed"))?;
            let _ = self.accept_gate.subscribe().wait_for(|held| !held).await;
            self.accepted.fetch_add(1, Ordering::Relaxed);
            Ok((crate::peer_info_reader::tests::halves(stream), from))
        })
    }
}
