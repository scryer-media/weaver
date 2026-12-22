// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The boundary between a route leg and a live destination. Each session
//! gets fresh queues. Dropping the last handle closes the command queue.
//! Closing the router end invalidates even already queued accept results.

use crate::{
    Capabilities, DestHash, Generation, Opened,
    budget::{Budget, Charge, Class},
    driver::metrics::Discard,
    names,
};
use bytes::Bytes;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use weaver_i2p_proto::session::{Caller, FirstBytes};

pub(crate) const PENDING: usize = 32;
pub(crate) const FIFO_SLACK: usize = 4;
// What an open address holds in Control from its open: the blocks of its
// command mailbox.
const ENDPOINT_BYTES: usize = pump::MAILBOX_BLOCKS * pump::mailbox_block::<Command>();
const OPEN_TIMEOUT: Duration = Duration::from_secs(120);
// The pump answers every dial, lookup and SYN together, with its cause
// by this deadline from when it takes the dial: the lookup's bound, then
// a minute for the SYN and its resends.
const DIAL_TIMEOUT: Duration =
    Duration::from_secs(weaver_i2p_proto::session::LOOKUP_BOUND.as_secs() + 60);
/// The longest a stream open takes to answer. A caller waits this long, a
/// little past the pump's deadline, so the pump's cause ends the dial and
/// not the caller's own timer.
pub const OPEN_BOUND: Duration = Duration::from_secs(DIAL_TIMEOUT.as_secs() + 5);

mod datagrams;
mod pump;
mod records;
mod sessions;
mod spent;
pub(crate) use pump::DIAL_BYTES;
pub(crate) use records::PEER_BYTES;
pub(crate) mod transport;
pub use datagrams::{DatagramPort, MAX_PAYLOAD, PORTS, RECEIVES, Received, SENDS, Sender};

#[cfg(feature = "test-support")]
pub mod bridge;
#[cfg(any(test, feature = "test-support"))]
pub mod loopback;
#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    /// The router stopped, or is not running.
    #[error("I2P router unavailable")]
    Down,
    /// This address is gone: its owner closed it, or its route let it go.
    #[error("I2P address closed")]
    Closed,
    #[error("invalid I2P tunnel settings")]
    Settings,
    #[error("I2P address capacity exhausted")]
    Busy,
    /// No garlic session could be held for the peer: the session budget
    /// is spent and every session it could end carries a live stream.
    #[error("no room for another I2P garlic session")]
    Sessions,
    /// No peer record could be held: the address's rows or its directory
    /// bytes are spent and every row it could drop has a live stream.
    #[error("no room for another I2P peer record")]
    Records,
    #[error("I2P destination unreachable")]
    Unreachable,
    /// Why an open or a connect to a destination failed.
    #[error("I2P destination unreachable: {0}")]
    Open(Unreached),
    #[error("I2P listener unavailable: {0}")]
    Listener(ListenerCause),
    #[error("random source unavailable")]
    Random,
    #[error(transparent)]
    Name(#[from] names::Error),
}

/// Why an address has no listener to give.
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
pub enum ListenerCause {
    /// The datagram port asked for is bound already.
    #[error("the port is bound already")]
    PortTaken,
    /// The listener's channel closed.
    #[error("the listener was closed")]
    ChannelClosed,
    /// The address's streams took no listener.
    #[error("the address took no listener")]
    ListenFailed,
}

pub use weaver_i2p_proto::session::{LeaseSetType, Refusal, Unreached};

pub type Result<T> = std::result::Result<T, Error>;

/// An inbound message an address did not take: the error, and why.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Dropped {
    pub(crate) error: Error,
    pub(crate) reason: Discard,
}

impl Dropped {
    /// A full or stopping router is the reason, whatever the step.
    pub(crate) fn of(error: Error, reason: Discard) -> Self {
        let reason = match error {
            Error::Busy | Error::Sessions | Error::Records => Discard::Busy,
            Error::Down | Error::Closed | Error::Random => Discard::Stopped,
            Error::Settings
            | Error::Unreachable
            | Error::Open(_)
            | Error::Listener(_)
            | Error::Name(_) => reason,
        };
        Self { error, reason }
    }
    pub(crate) fn new(reason: Discard) -> Self {
        Self::of(Error::Unreachable, reason)
    }
}

impl From<Dropped> for Error {
    fn from(dropped: Dropped) -> Self {
        dropped.error
    }
}

/// Names the reason a failed step of an inbound message discards it.
pub(crate) trait Because<T> {
    fn because(self, reason: Discard) -> std::result::Result<T, Dropped>;
}
impl<T> Because<T> for Result<T> {
    fn because(self, reason: Discard) -> std::result::Result<T, Dropped> {
        self.map_err(|error| Dropped::of(error, reason))
    }
}
impl<T> Because<T> for Option<T> {
    fn because(self, reason: Discard) -> std::result::Result<T, Dropped> {
        self.ok_or(Dropped::new(reason))
    }
}

pub(crate) const MAX_QUANTITY: u8 = 16;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Shape {
    pub quantity: u8,
    pub length: u8,
    pub variance: i8,
}
impl Default for Shape {
    fn default() -> Self {
        Self {
            quantity: 3,
            length: 3,
            variance: 0,
        }
    }
}
impl Shape {
    fn validate(self, max_hops: u8) -> Result<()> {
        if !(1..=MAX_QUANTITY).contains(&self.quantity)
            || self.length == 0
            || self.length.saturating_add(self.variance.unsigned_abs()) > max_hops
        {
            return Err(Error::Settings);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Options {
    pub inbound: Shape,
    pub outbound: Shape,
}

#[derive(Clone)]
struct Route {
    running: Option<watch::Receiver<()>>,
    caps: watch::Receiver<Capabilities>,
    generation: Generation,
}

impl Route {
    fn check(&self) -> Result<()> {
        if self
            .running
            .as_ref()
            .is_some_and(|s| s.has_changed().is_err())
        {
            return Err(Error::Down);
        }
        if !Capabilities::current(&self.caps, self.generation, None) {
            return Err(Error::Closed);
        }
        Ok(())
    }
    // Why the route ended, once [`Self::revoked`] says it has.
    fn ended(&self) -> Error {
        self.check().err().unwrap_or(Error::Closed)
    }
    async fn revoked(&self) {
        let mut caps = self.caps.clone();
        tokio::select! {
            _=caps.wait_for(|current| !current.permits(self.generation, None))=>{},
            _=async{match self.running.clone(){Some(mut s)=>{let _=s.changed().await;},None=>std::future::pending().await}}=>{},
        }
    }
}

#[derive(Clone)]
pub struct RouterHandle {
    tx: mpsc::Sender<Open>,
    slots: Arc<Semaphore>,
    route: Route,
    budget: Budget,
}

pub(crate) struct Open {
    pub options: Options,
    pub reply: oneshot::Sender<Result<Bytes>>,
    pub endpoint: Endpoint,
}

pub(crate) enum Command {
    Connect {
        peer: DestHash,
        port: u16,
        /// Whose open this is: pending lookups are shared fairly between
        /// callers.
        caller: Caller,
        /// What the SYN carries: at most `FirstBytes::MAX` bytes.
        first: Bytes,
        reply: oneshot::Sender<Result<Opened>>,
        /// Closes when the caller stops waiting.
        gone: oneshot::Receiver<()>,
    },
    Listen {
        incoming: mpsc::UnboundedSender<(DestHash, Opened)>,
        handed: Arc<Handed>,
        /// Answers with what the listener rings when it takes a stream
        /// from a pump that waits for one.
        reply: oneshot::Sender<Result<Arc<Notify>>>,
    },
    BindDatagrams {
        port: u16,
        takes: weaver_i2p_proto::session::DatagramKinds,
        incoming: mpsc::Sender<Received>,
        reply: oneshot::Sender<Result<()>>,
    },
    SendDatagram(datagrams::Outgoing),
}

/// Streams handed to a listener and not yet taken. The pump hands one over
/// while fewer than its share are out; past that it waits, and the
/// listener's next take wakes it.
#[derive(Default)]
pub(crate) struct Handed {
    count: AtomicUsize,
    starved: AtomicBool,
    // One past the count at which the pump can give back a block of the
    // channel, or zero.
    give_back: AtomicUsize,
}

impl Handed {
    /// Whether one more may go out while `share` may. When not, the next
    /// take wakes the pump.
    pub(crate) fn may_hand(&self, share: usize) -> bool {
        if self.count.load(Ordering::SeqCst) < share {
            return true;
        }
        self.starved.store(true, Ordering::SeqCst);
        // A take between the load and the store found no one waiting.
        self.count.load(Ordering::SeqCst) < share
    }

    /// Count one stream out, before it is sent.
    pub(crate) fn hand(&self) {
        self.count.fetch_add(1, Ordering::SeqCst);
    }

    /// Count one stream taken. True when the pump waits for it, or when
    /// the pump can give back a block of the channel.
    pub(crate) fn taken(&self) -> bool {
        let left = self.count.fetch_sub(1, Ordering::SeqCst) - 1;
        let starved = self.starved.swap(false, Ordering::SeqCst);
        starved || self.give_back.load(Ordering::SeqCst) == left + 1
    }

    /// Rings the pump when the count falls to `at`, or never.
    pub(crate) fn give_back_at(&self, at: Option<usize>) {
        self.give_back
            .store(at.map_or(0, |at| at + 1), Ordering::SeqCst);
    }

    pub(crate) fn count(&self) -> usize {
        self.count.load(Ordering::SeqCst)
    }
}

pub(crate) struct Endpoint {
    owner: watch::Receiver<bool>,
    pub commands: mpsc::Receiver<Command>,
    _permit: OwnedSemaphorePermit,
    _charge: Arc<Charge>,
}

#[derive(Clone)]
pub struct AddressHandle {
    owner: watch::Sender<bool>,
    local: Bytes,
    hash: DestHash,
    tx: mpsc::Sender<Command>,
    route: Route,
    budget: Budget,
    _charge: Arc<Charge>,
}

pub struct Listener {
    owner: AddressHandle,
    incoming: mpsc::UnboundedReceiver<(DestHash, Opened)>,
    handed: Arc<Handed>,
    ready: Arc<Notify>,
}

fn admission<T>(error: mpsc::error::TrySendError<T>) -> Error {
    match error {
        mpsc::error::TrySendError::Full(_) => Error::Busy,
        mpsc::error::TrySendError::Closed(_) => Error::Down,
    }
}

impl RouterHandle {
    pub(crate) fn bind(
        budget: Budget,
        caps: watch::Receiver<Capabilities>,
        generation: Generation,
        limit: usize,
    ) -> Result<(Self, mpsc::Receiver<Open>)> {
        if !(1..=64).contains(&limit) {
            return Err(Error::Settings);
        }
        let route = Route {
            caps,
            generation,
            running: None,
        };
        route.check()?;
        let (tx, rx) = mpsc::channel(limit);
        Ok((
            Self {
                tx,
                slots: Arc::new(Semaphore::new(limit)),
                route,
                budget,
            },
            rx,
        ))
    }

    pub fn names(&self) -> Result<names::Names> {
        names::Names::new(&self.budget).map_err(Error::Name)
    }

    pub async fn open_address(&self, options: Options) -> Result<AddressHandle> {
        self.route.check()?;
        // The inbound creator consumes one of the eight build slots.
        options.inbound.validate(7)?;
        options.outbound.validate(8)?;
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Busy)?;
        let charge = Arc::new(
            self.budget
                .charge(Class::Control, ENDPOINT_BYTES)
                .map_err(|_| Error::Busy)?,
        );
        let (tx, commands) = mpsc::channel(PENDING);
        let (owner, lifetime) = watch::channel(false);
        let endpoint = Endpoint {
            owner: lifetime,
            commands,
            _permit: permit,
            _charge: charge.clone(),
        };
        let (reply, rx) = oneshot::channel();
        self.tx
            .try_send(Open {
                options,
                reply,
                endpoint,
            })
            .map_err(admission)?;
        let local = tokio::select! {
            biased;
            _=self.route.revoked()=>return Err(self.route.ended()),
            result=rx=>result.map_err(|_|Error::Down)??,
            _=tokio::time::sleep(OPEN_TIMEOUT)=>return Err(Error::Unreachable),
        };
        self.route.check()?;
        let hash = names::destination(&local)?;
        Ok(AddressHandle {
            owner,
            local,
            hash,
            tx,
            route: self.route.clone(),
            budget: self.budget.clone(),
            _charge: charge,
        })
    }
}

impl AddressHandle {
    fn check(&self) -> Result<()> {
        if self.tx.is_closed() {
            return Err(Error::Down);
        }
        if *self.owner.borrow() {
            return Err(Error::Closed);
        }
        self.route.check()
    }
    // Why the address ended, once [`Self::closed`] says it has.
    fn ended(&self) -> Error {
        self.check().err().unwrap_or(Error::Closed)
    }
    /// Revoke all clones and listeners sharing this destination.
    pub fn close(&self) {
        self.owner.send_replace(true);
    }

    pub fn local(&self) -> Result<(&[u8], DestHash)> {
        self.check()?;
        Ok((&self.local, self.hash))
    }
    pub async fn closed(&self) {
        let mut owner = self.owner.subscribe();
        tokio::select! {
            _=self.tx.closed()=>{},
            _=self.route.revoked()=>{},
            _=owner.wait_for(|closed| *closed)=>{},
        }
    }
    async fn receive<T>(&self, rx: oneshot::Receiver<Result<T>>) -> Result<T> {
        tokio::select! {
            biased;
            _=self.closed()=>Err(self.ended()),
            value=rx=>{self.check()?;value.map_err(|_|Error::Down)?},
        }
    }
    pub async fn connect_hash(&self, peer: DestHash, port: u16, caller: Caller) -> Result<Opened> {
        self.connect_first(peer, port, caller, FirstBytes::NONE)
            .await
    }
    /// As [`Self::connect_hash`], with `first` in the stream's SYN, so the
    /// peer has it before anything the stream sends after.
    pub async fn connect_first(
        &self,
        peer: DestHash,
        port: u16,
        caller: Caller,
        first: FirstBytes<'_>,
    ) -> Result<Opened> {
        self.check()?;
        let (reply, rx) = oneshot::channel();
        // Held until this call returns or is dropped.
        let (_waiting, gone) = oneshot::channel();
        self.tx
            .try_send(Command::Connect {
                peer,
                port,
                caller,
                first: Bytes::copy_from_slice(first.bytes()),
                reply,
                gone,
            })
            .map_err(admission)?;
        tokio::select! {
            result=self.receive(rx)=>result,
            _=tokio::time::sleep(OPEN_BOUND)=>Err(Error::Unreachable),
        }
    }
    pub async fn connect(
        &self,
        destination: &[u8],
        port: u16,
        caller: Caller,
        first: FirstBytes<'_>,
    ) -> Result<Opened> {
        self.connect_first(names::destination(destination)?, port, caller, first)
            .await
    }
    pub async fn listen(&self) -> Result<Listener> {
        self.check()?;
        let (reply, rx) = oneshot::channel();
        // Up to half the address's live Streams share is handed over at a
        // time, counted in `handed`; the rest wait in the stream table's
        // backlog. The channel holds only what is out, so nothing here is
        // sized from the share at listen time.
        let (incoming, accepted) = mpsc::unbounded_channel();
        let handed = Arc::new(Handed::default());
        self.tx
            .try_send(Command::Listen {
                incoming,
                handed: handed.clone(),
                reply,
            })
            .map_err(admission)?;
        let ready = self.receive(rx).await?;
        Ok(Listener {
            owner: self.clone(),
            incoming: accepted,
            handed,
            ready,
        })
    }
}

impl Listener {
    pub async fn accept(&mut self) -> Result<(DestHash, Opened)> {
        tokio::select! {
            biased;
            _=self.owner.closed()=>Err(self.owner.ended()),
            item=self.incoming.recv()=>{
                let item = item.ok_or(Error::Listener(ListenerCause::ChannelClosed))?;
                if self.handed.taken() {
                    self.ready.notify_one();
                }
                self.owner.check()?;
                Ok(item)
            },
        }
    }
}
