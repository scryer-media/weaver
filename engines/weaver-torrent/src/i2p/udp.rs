// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! UDP trackers on I2P (proposal 160, i2p-www `spec/udp-announces.rst`),
//! spoken to as i2psnark speaks to them (`UDPTrackerClient.java`), over one
//! datagram port of the session's leg that every torrent shares.
//!
//! - A connect goes as a Datagram2 (signed), an announce as a Datagram3
//!   (hashed), each and every resend to the URL's port, whatever port a
//!   reply came from; replies are raw, to our port (udp-announces.rst:143-160;
//!   UDPTrackerClient.java:285-292,341,385-391,416-431,695-697: the
//!   connect reply's port is kept at 785-787 and never read).
//! - A reply is matched by its transaction id, and taken only from the
//!   destination the request went to.
//! - A tracker's connection id lasts the lifetime its connect reply gives,
//!   60 s when it gives none and never less (udp-announces.rst:219-227;
//!   UDPTrackerClient.java:80,514-533).
//! - A tracker's interval is raised to 15 minutes
//!   ([`super::TRACKER_MIN_INTERVAL`]), as an HTTP tracker's on I2P is.
//! - One connect to a tracker is in progress at a time; an announce that
//!   waited on one that failed sends none of its own
//!   (UDPTrackerClient.java:203-247). A connect has three quarters of the
//!   announce's time (UDPTrackerClient.java:156-157).
//! - A request is sent again, the same bytes under the same id, after 15 s
//!   without a reply, until less than a second of its time is left
//!   (UDPTrackerClient.java:81,348-381).
//! - An error reply, or one of the wrong action, ends the tracker's
//!   connection id (UDPTrackerClient.java:480-509,818-825).

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{debug, debug_span};

use weaver_tunnel::i2p::session::{DatagramKind, DatagramKinds, Fault, Received, Sender};
use weaver_tunnel::i2p::{I2pDatagrams, I2pLeg, Peer};
use weaver_tunnel::pipe::DialError;

use crate::network::DestHash;
use crate::tracker::tracker_comms_udp::{
    ACTION_ANNOUNCE, ACTION_CONNECT, ACTION_ERROR, AnnounceFields, ConnectionId, Random, Request,
    TransactionId, WireFault, new_transaction_id, system_random,
};

/// The port our requests leave from and replies come to: i2psnark's, one
/// below its streaming port and clear of the DHT's
/// (UDPTrackerClient.java:98). An announce names it as its `port`
/// (udp-announces.rst:259).
pub(crate) const PORT: u16 = 6880;

/// A tracker's port when its URL names none (udp-announces.rst:166-170).
pub(crate) const DEFAULT_TRACKER_PORT: u16 = 6969;

/// A connection id's lifetime when the tracker gives none, and the least it
/// may give.
const LIFETIME: Duration = Duration::from_secs(60);

/// How long a request waits for its reply before it is sent again.
const RESEND: Duration = Duration::from_secs(15);

/// A request is not sent again with this little of its time left.
const LAST_SEND: Duration = Duration::from_secs(1);

/// The most requests that wait for a reply at once, over every torrent. A
/// request past it waits for a place, in the order requests came, within
/// its own time.
pub(crate) const PENDING: usize = 4096;

/// The most trackers whose connection is kept.
const TRACKERS: usize = 1024;

/// The largest request: an announce with a full URL data option.
const REQUEST_MAX: usize = 98 + 2 + 255;

/// Why an announce to a UDP tracker on I2P got no answer.
#[derive(Debug, thiserror::Error)]
pub enum UdpFault {
    /// The leg bound no datagram port.
    #[error("no datagram port on the route's I2P: {0}")]
    Bind(#[source] DialError),
    /// The request could not be written.
    #[error("the request was not written: {0}")]
    Unwritten(#[source] WireFault),
    /// The leg did not send the request.
    #[error("the request was not sent: {0}")]
    Send(#[source] DialError),
    /// The port closed while the request waited, for the router's cause
    /// when it gave one.
    #[error("the datagram port closed")]
    Closed(Option<Fault>),
    /// As many trackers as are kept hold a connection.
    #[error("too many UDP trackers on I2P hold a connection")]
    Busy,
    /// The system's random source gave no transaction id; nothing was
    /// sent.
    #[error("the system's random source failed")]
    Random,
    /// No reply came in the announce's time.
    #[error("the tracker did not answer")]
    Unanswered,
    /// The announce's time ran out while another request's connect to the
    /// same tracker waited for its reply.
    #[error("the tracker did not answer the connect another request made in time")]
    ConnectPending,
    /// The connect another request made to the same tracker, which this
    /// one waited on, failed.
    #[error("the connect another request made to the tracker failed")]
    ConnectFailed,
    /// As many requests as are kept waited for replies until the
    /// announce's time ran out: nothing was sent.
    #[error("no place to wait for a UDP tracker reply on I2P came free in time")]
    NoPlace,
    /// The tracker's error reply.
    #[error("tracker returned failure: {0}")]
    Refused(TrackerMessage),
    /// A reply that is not one to the request.
    #[error("the tracker's reply was not one to the request")]
    Unparsed,
}

impl UdpFault {
    /// This fault of an announce to the tracker at `url`: what the tracker
    /// said keeps no secret part of `url` ([`TrackerMessage::said_by`]).
    pub(crate) fn said_by(self, url: &url::Url) -> Self {
        match self {
            Self::Refused(said) => Self::Refused(said.said_by(url)),
            fault @ (Self::Bind(_)
            | Self::Unwritten(_)
            | Self::Send(_)
            | Self::Closed(_)
            | Self::Busy
            | Self::Random
            | Self::Unanswered
            | Self::ConnectPending
            | Self::ConnectFailed
            | Self::NoPlace
            | Self::Unparsed) => fault,
        }
    }

    /// The cause the router gave, when the request failed for one.
    pub fn router(&self) -> Option<Fault> {
        match self {
            Self::Bind(DialError::I2p(fault)) | Self::Send(DialError::I2p(fault)) => Some(*fault),
            Self::Closed(fault) => *fault,
            Self::Bind(_)
            | Self::Unwritten(_)
            | Self::Send(_)
            | Self::Busy
            | Self::Random
            | Self::Unanswered
            | Self::ConnectPending
            | Self::ConnectFailed
            | Self::NoPlace
            | Self::Refused(_)
            | Self::Unparsed => None,
        }
    }
}

/// A tracker's answer to an announce.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Answer {
    pub interval: u32,
    pub leechers: u32,
    pub seeders: u32,
    /// The peers it named, by the hashes of their destinations.
    pub peers: Vec<DestHash>,
}

/// The session's UDP trackers on I2P.
pub(crate) struct UdpTrackers {
    shared: Arc<Shared>,
    _stop: DropGuard,
}

/// The trackers asked, by host and port.
type Trackers = HashMap<(Box<str>, u16), Arc<Tracker>>;

struct Shared {
    leg: Arc<dyn I2pLeg>,
    // What transaction ids are drawn from.
    random: Random,
    stop: CancellationToken,
    // The bound port, while its reads go on.
    bound: tokio::sync::Mutex<Option<Arc<dyn I2pDatagrams>>>,
    pending: Mutex<HashMap<TransactionId, Waiter>>,
    // A place in `pending`, one per request, handed out in the order asked.
    places: tokio::sync::Semaphore,
    trackers: Mutex<Trackers>,
}

/// What a request's reply is handed: the reply, or the cause its port
/// closed for.
type Delivered = Result<Reply, Option<Fault>>;

struct Waiter {
    // The destination the request went to, once sent.
    from: Option<DestHash>,
    reply: oneshot::Sender<Delivered>,
}

struct Reply {
    payload: Bytes,
}

struct Tracker {
    conn: tokio::sync::Mutex<Conn>,
    // Connects to it that ended, counted.
    ended: AtomicU64,
}

#[derive(Default)]
struct Conn {
    id: Option<(ConnectionId, Instant)>,
}

impl Conn {
    fn valid(&self, now: Instant) -> Option<ConnectionId> {
        self.id.filter(|(_, until)| *until > now).map(|(id, _)| id)
    }
}

impl UdpTrackers {
    /// The trackers spoken to over `leg`'s datagrams. No port is bound
    /// until the first announce.
    pub fn new(leg: Arc<dyn I2pLeg>) -> Self {
        Self::with_random(leg, system_random())
    }

    /// As [`Self::new`], transaction ids drawn from `random`.
    pub(crate) fn with_random(leg: Arc<dyn I2pLeg>, random: Random) -> Self {
        let stop = CancellationToken::new();
        Self {
            shared: Arc::new(Shared {
                leg,
                random,
                stop: stop.clone(),
                bound: tokio::sync::Mutex::new(None),
                pending: Mutex::default(),
                places: tokio::sync::Semaphore::new(PENDING),
                trackers: Mutex::default(),
            }),
            _stop: stop.drop_guard(),
        }
    }

    /// Announces `fields` to the tracker at `host` and `port`, within
    /// `deadline`. `fields.port` is to be [`PORT`].
    pub async fn announce(
        &self,
        host: &str,
        port: u16,
        fields: AnnounceFields,
        deadline: Instant,
    ) -> Result<Answer, UdpFault> {
        let tracker = self.shared.tracker(host, port)?;
        let id = self.connection(&tracker, host, port, deadline).await?;
        let reply = self
            .exchange(
                host,
                port,
                Sender::Hashed,
                &Request::Announce(id, fields),
                deadline,
            )
            .await?;
        let answer = read_announce(&reply.payload);
        if answer.is_err() {
            tracker.conn.lock().await.id = None;
        }
        answer
    }

    /// Requests that wait for a reply now.
    #[cfg(test)]
    pub fn pending(&self) -> usize {
        self.shared.pending.lock().len()
    }

    // The tracker's connection id: the one it holds, or one a connect
    // gets.
    async fn connection(
        &self,
        tracker: &Tracker,
        host: &str,
        port: u16,
        deadline: Instant,
    ) -> Result<ConnectionId, UdpFault> {
        let seen = tracker.ended.load(Ordering::Acquire);
        let mut conn = tokio::time::timeout_at(deadline, tracker.conn.lock())
            .await
            .map_err(|_| UdpFault::ConnectPending)?;
        let now = Instant::now();
        if let Some(id) = conn.valid(now) {
            return Ok(id);
        }
        if tracker.ended.load(Ordering::Acquire) != seen {
            return Err(UdpFault::ConnectFailed);
        }
        let until = now + deadline.saturating_duration_since(now) * 3 / 4;
        let reply = self
            .exchange(host, port, Sender::Signed, &Request::Connect, until)
            .await;
        tracker.ended.fetch_add(1, Ordering::Release);
        conn.id = None;
        let reply = reply?;
        let (id, lifetime) = read_connect(&reply.payload)?;
        conn.id = Some((id, Instant::now() + lifetime));
        Ok(id)
    }

    // Sends `request` to `to_port` on `host` until its reply comes or
    // `deadline` nears.
    async fn exchange(
        &self,
        host: &str,
        to_port: u16,
        sender: Sender,
        request: &Request,
        deadline: Instant,
    ) -> Result<Reply, UdpFault> {
        let (waiting, mut reply) = self.shared.register(deadline).await?;
        let mut buf = [0u8; REQUEST_MAX];
        let len = request
            .serialize(waiting.tid, &mut buf)
            .map_err(UdpFault::Unwritten)?;
        loop {
            let port = self.bound().await?;
            self.shared
                .send(&*port, waiting.tid, host, to_port, sender, &buf[..len])?;
            drop(port);
            let wait = RESEND.min(deadline.saturating_duration_since(Instant::now()));
            match tokio::time::timeout(wait, &mut reply).await {
                Ok(Ok(Ok(reply))) => return Ok(reply),
                Ok(Ok(Err(fault))) => return Err(UdpFault::Closed(fault)),
                Ok(Err(_)) => return Err(UdpFault::Closed(None)),
                Err(_) if deadline.saturating_duration_since(Instant::now()) <= LAST_SEND => {
                    return Err(UdpFault::Unanswered);
                }
                Err(_) => {}
            }
        }
    }

    // The bound port, bound now when none is.
    async fn bound(&self) -> Result<Arc<dyn I2pDatagrams>, UdpFault> {
        let mut slot = self.shared.bound.lock().await;
        if let Some(port) = &*slot {
            return Ok(Arc::clone(port));
        }
        let port: Arc<dyn I2pDatagrams> = Arc::from(
            self.shared
                .leg
                .bind_datagrams(PORT, DatagramKinds::NONE.with(DatagramKind::Raw))
                .await
                .map_err(UdpFault::Bind)?,
        );
        *slot = Some(Arc::clone(&port));
        let (shared, reading) = (Arc::clone(&self.shared), Arc::clone(&port));
        crate::core::spawn_utils::spawn_with_cancel(
            debug_span!("i2p_udp_trackers"),
            "i2p_udp_trackers",
            self.shared.stop.clone(),
            async move { shared.read(reading).await },
        );
        Ok(port)
    }
}

// A request's waiter, removed when the request ends, and then its place.
struct Waiting<'a> {
    shared: &'a Shared,
    tid: TransactionId,
    _place: tokio::sync::SemaphorePermit<'a>,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.shared.pending.lock().remove(&self.tid);
    }
}

impl Shared {
    fn tracker(&self, host: &str, port: u16) -> Result<Arc<Tracker>, UdpFault> {
        let key = (host.to_ascii_lowercase().into_boxed_str(), port);
        let mut trackers = self.trackers.lock();
        if let Some(tracker) = trackers.get(&key) {
            return Ok(Arc::clone(tracker));
        }
        if trackers.len() >= TRACKERS {
            // A tracker no announce holds now keeps nothing worth more than
            // a connect.
            trackers.retain(|_, tracker| Arc::strong_count(tracker) > 1);
            if trackers.len() >= TRACKERS {
                return Err(UdpFault::Busy);
            }
        }
        let tracker = Arc::new(Tracker {
            conn: tokio::sync::Mutex::default(),
            ended: AtomicU64::new(0),
        });
        trackers.insert(key, Arc::clone(&tracker));
        Ok(tracker)
    }

    // A waiter for one request, once a place is free, by `deadline`.
    async fn register(
        &self,
        deadline: Instant,
    ) -> Result<(Waiting<'_>, oneshot::Receiver<Delivered>), UdpFault> {
        let place = match tokio::time::timeout_at(deadline, self.places.acquire()).await {
            Ok(Ok(place)) => place,
            // The places are never closed; were they, none would come free.
            Ok(Err(_closed)) => return Err(UdpFault::Closed(None)),
            Err(_elapsed) => return Err(UdpFault::NoPlace),
        };
        let (reply, delivered) = oneshot::channel();
        let mut pending = self.pending.lock();
        let tid = loop {
            let tid = new_transaction_id(&self.random).map_err(|_| UdpFault::Random)?;
            if let Entry::Vacant(slot) = pending.entry(tid) {
                slot.insert(Waiter { from: None, reply });
                break tid;
            }
        };
        Ok((
            Waiting {
                shared: self,
                tid,
                _place: place,
            },
            delivered,
        ))
    }

    // Sends one request, its waiter told the destination it went to before
    // a reply can be matched to it.
    fn send(
        &self,
        port: &dyn I2pDatagrams,
        tid: TransactionId,
        host: &str,
        to_port: u16,
        sender: Sender,
        payload: &[u8],
    ) -> Result<(), UdpFault> {
        let mut pending = self.pending.lock();
        let to = port
            .send(Peer::Name(host), to_port, sender, payload)
            .map_err(UdpFault::Send)?;
        if let Some(waiter) = pending.get_mut(&tid) {
            waiter.from = Some(to);
        }
        Ok(())
    }

    // Reads replies until the port closes, then lets the next announce bind
    // another.
    async fn read(&self, port: Arc<dyn I2pDatagrams>) -> Result<(), std::convert::Infallible> {
        loop {
            match port.recv().await {
                Ok(got) => self.deliver(got),
                Err(error) => {
                    debug!("the datagram port of UDP trackers on I2P closed: {error}");
                    let fault = match error {
                        DialError::I2p(fault) => Some(fault),
                        DialError::Skipped(_)
                        | DialError::AtCapacity(_)
                        | DialError::SessionBudget
                        | DialError::Bind(_)
                        | DialError::Egress(_)
                        | DialError::Hop { .. }
                        | DialError::Destination(_)
                        | DialError::Refused(_)
                        | DialError::I2pNameOffI2p { .. }
                        | DialError::NotAnI2pName { .. }
                        | DialError::Timeout { .. }
                        | DialError::Fatal(_) => None,
                    };
                    let mut slot = self.bound.lock().await;
                    if slot.as_ref().is_some_and(|bound| Arc::ptr_eq(bound, &port)) {
                        *slot = None;
                    }
                    let waiting = std::mem::take(&mut *self.pending.lock());
                    for (_, waiter) in waiting {
                        let _ = waiter.reply.send(Err(fault));
                    }
                    return Ok(());
                }
            }
        }
    }

    // Hands a reply to the request whose id it carries, sent to the
    // destination it came from.
    fn deliver(&self, got: Received) {
        let Some(tid) = word(&got.payload, 4) else {
            return;
        };
        let mut pending = self.pending.lock();
        let Entry::Occupied(waiter) = pending.entry(tid) else {
            return;
        };
        if waiter.get().from != got.peer.known() {
            return;
        }
        let _ = waiter.remove().reply.send(Ok(Reply {
            payload: got.payload,
        }));
    }
}

fn word(payload: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(*payload.get(at..)?.first_chunk()?))
}

// The reply's action, checked against `expected`; an error reply is the
// tracker's refusal.
fn checked(payload: &[u8], expected: u32) -> Result<(), UdpFault> {
    match word(payload, 0) {
        Some(action) if action == expected => Ok(()),
        Some(ACTION_ERROR) => Err(UdpFault::Refused(TrackerMessage::read(
            payload.get(8..).unwrap_or_default(),
        ))),
        _ => Err(UdpFault::Unparsed),
    }
}

/// A tracker's own text in an error reply, redacted as it is read: shown
/// to the operator, never decided on. Its secrets go in two steps: any URL in
/// it as it is read, and what it says back of its tracker's own URL once that
/// is at hand ([`Self::said_by`]), so it is not to be shown before that.
#[derive(Clone, PartialEq, Eq)]
pub struct TrackerMessage(Box<str>);

impl TrackerMessage {
    /// The text up to the first NUL, redacted.
    fn read(text: &[u8]) -> Self {
        let text = text.split(|b| *b == 0).next().unwrap_or_default();
        Self::redacted(&String::from_utf8_lossy(text))
    }

    /// `text`, redacted.
    pub(crate) fn redacted(text: &str) -> Self {
        Self(crate::tracker::redacted_tracker_text(text).into())
    }

    /// The words, said by the tracker at `url`: no secret part of `url` in
    /// them.
    pub(crate) fn said_by(&self, url: &url::Url) -> Self {
        Self(crate::tracker::tracker_words(url, &self.0).into())
    }
}

// A reply is traced before its tracker's URL is at hand: its words are left
// out.
impl std::fmt::Debug for TrackerMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TrackerMessage(…)")
    }
}

impl std::fmt::Display for TrackerMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// A connect reply's connection id and its lifetime.
fn read_connect(payload: &[u8]) -> Result<(ConnectionId, Duration), UdpFault> {
    checked(payload, ACTION_CONNECT)?;
    let id = payload
        .get(8..)
        .and_then(<[u8]>::first_chunk)
        .ok_or(UdpFault::Unparsed)?;
    let id = ConnectionId::from_be_bytes(*id);
    let lifetime = match payload.get(16..18) {
        Some(secs) => Duration::from_secs(u16::from_be_bytes([secs[0], secs[1]]).into()),
        None => LIFETIME,
    };
    Ok((id, lifetime.max(LIFETIME)))
}

/// An announce reply. Its peers are 32-byte hashes; an all-zero one ends
/// them, and what follows it is passed over (udp-announces.rst:290-317).
fn read_announce(payload: &[u8]) -> Result<Answer, UdpFault> {
    checked(payload, ACTION_ANNOUNCE)?;
    let (Some(interval), Some(leechers), Some(seeders)) =
        (word(payload, 8), word(payload, 12), word(payload, 16))
    else {
        return Err(UdpFault::Unparsed);
    };
    let peers = payload[20..]
        .as_chunks::<32>()
        .0
        .iter()
        .copied()
        .take_while(|hash| *hash != [0; 32])
        .map(DestHash::new)
        .collect();
    Ok(Answer {
        interval,
        leechers,
        seeders,
        peers,
    })
}

#[cfg(test)]
#[path = "udp/tests.rs"]
mod tests;
