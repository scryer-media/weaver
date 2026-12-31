// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::{
    collections::{HashMap, hash_map::Entry},
    ffi::CStr,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};

use crate::core::{
    hash_id::Id20,
    net::{DatagramSocket, NoNames, Resolver, is_closed_socket_error, is_datagram_error},
    spawn_utils::spawn_with_cancel,
};
use parking_lot::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::{debug, debug_span, trace, warn};

use crate::i2p::udp::TrackerMessage;
use crate::tracker::tracker_comms_http::TrackerRequestEvent;

pub(crate) const ACTION_CONNECT: u32 = 0;
pub(crate) const ACTION_ANNOUNCE: u32 = 1;
pub(crate) const ACTION_ERROR: u32 = 3;

pub const EVENT_NONE: u32 = 0;
pub const EVENT_COMPLETED: u32 = 1;
pub const EVENT_STARTED: u32 = 2;
pub const EVENT_STOPPED: u32 = 3;
/// Past BEP 15's events: libtorrent writes its `event_t::paused` as is
/// (`udp_tracker_connection::send_udp_announce`).
pub const EVENT_PAUSED: u32 = 4;

/// The `event` field of a UDP announce (BEP 15).
pub(crate) fn udp_event(event: Option<TrackerRequestEvent>) -> u32 {
    match event {
        None => EVENT_NONE,
        Some(TrackerRequestEvent::Completed) => EVENT_COMPLETED,
        Some(TrackerRequestEvent::Started) => EVENT_STARTED,
        Some(TrackerRequestEvent::Stopped) => EVENT_STOPPED,
        Some(TrackerRequestEvent::Paused) => EVENT_PAUSED,
    }
}

pub type ConnectionId = u64;
pub(crate) const CONNECTION_ID_MAGIC: ConnectionId = 0x41727101980;

pub type TransactionId = u32;

/// Where random bytes are drawn from: the system's source
/// ([`system_random`]), or the bytes a deterministic test injects.
pub(crate) type Random = Arc<dyn Fn(&mut [u8]) -> Result<(), getrandom::Error> + Send + Sync>;

/// The system's random source.
pub(crate) fn system_random() -> Random {
    Arc::new(getrandom::fill)
}

/// The random source failed; the request was not sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the system's random source failed")]
pub(crate) struct RandomFailed;

/// A transaction id drawn from `random`.
pub(crate) fn new_transaction_id(random: &Random) -> Result<TransactionId, RandomFailed> {
    let mut bytes = [0; 4];
    random(&mut bytes).map_err(|_| RandomFailed)?;
    Ok(TransactionId::from_be_bytes(bytes))
}

#[derive(Debug)]
pub struct AnnounceFields {
    pub info_hash: Id20,
    pub peer_id: Id20,
    pub downloaded: u64,
    pub left: u64,
    pub uploaded: u64,
    pub event: u32,
    pub key: u32,
    /// How many peers to ask for.
    pub num_want: u32,
    pub port: u16,
    /// The tracker URL's path and query, sent as the URL data option
    /// (BEP 41); none when empty.
    pub url_data: String,
}

/// The URL data option's type (BEP 41).
const OPTION_URL_DATA: u8 = 2;

/// The URL data of an announce to `url`: its path and query, as libtorrent
/// takes them from the URL (`udp_tracker_connection::send_udp_announce`).
pub(crate) fn url_data(url: &url::Url) -> String {
    let mut data = url.path().to_owned();
    if let Some(query) = url.query() {
        data.push('?');
        data.push_str(query);
    }
    data
}

#[derive(Debug)]
pub enum Request {
    Connect,
    Announce(ConnectionId, AnnounceFields),
}

impl Request {
    pub fn serialize(
        &self,
        transaction_id: TransactionId,
        buf: &mut [u8],
    ) -> Result<usize, WireFault> {
        struct W<'a> {
            buf: &'a mut [u8],
            offset: usize,
        }
        impl W<'_> {
            fn extend_from_slice(&mut self, s: &[u8]) -> Result<(), WireFault> {
                if self.buf.len() < self.offset + s.len() {
                    return Err(WireFault::NoSpace);
                }
                self.buf[self.offset..self.offset + s.len()].copy_from_slice(s);
                self.offset += s.len();
                Ok(())
            }
        }

        let mut w = W { buf, offset: 0 };

        match self {
            Request::Connect => {
                w.extend_from_slice(&CONNECTION_ID_MAGIC.to_be_bytes())?;
                w.extend_from_slice(&ACTION_CONNECT.to_be_bytes())?;
                w.extend_from_slice(&transaction_id.to_be_bytes())?;
            }
            Request::Announce(connection_id, fields) => {
                w.extend_from_slice(&connection_id.to_be_bytes())?;
                w.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes())?;
                w.extend_from_slice(&transaction_id.to_be_bytes())?;
                w.extend_from_slice(&fields.info_hash.0)?;
                w.extend_from_slice(&fields.peer_id.0)?;
                w.extend_from_slice(&fields.downloaded.to_be_bytes())?;
                w.extend_from_slice(&fields.left.to_be_bytes())?;
                w.extend_from_slice(&fields.uploaded.to_be_bytes())?;
                w.extend_from_slice(&fields.event.to_be_bytes())?;
                w.extend_from_slice(&0u32.to_be_bytes())?; // ip address 0
                w.extend_from_slice(&fields.key.to_be_bytes())?;
                w.extend_from_slice(&fields.num_want.to_be_bytes())?;
                w.extend_from_slice(&fields.port.to_be_bytes())?;
                let data = fields.url_data.as_bytes();
                // One option's length is a byte: libtorrent sends no more
                // than 255 bytes, in one option
                // (`udp_tracker_connection::send_udp_announce`).
                let len = u8::try_from(data.len()).unwrap_or(u8::MAX);
                if len > 0 {
                    w.extend_from_slice(&[OPTION_URL_DATA, len])?;
                    w.extend_from_slice(&data[..usize::from(len)])?;
                }
            }
        }
        Ok(w.offset)
    }
}

#[derive(Debug)]
pub struct AnnounceResponse {
    pub interval: u32,
    pub leechers: u32,
    pub seeders: u32,
    pub addrs: Vec<SocketAddr>,
}

#[derive(Debug)]
pub enum Response {
    Connect(ConnectionId),
    Announce(AnnounceResponse),
    #[allow(dead_code)]
    Error(TrackerMessage),
    Unknown,
}

fn split_slice(s: &[u8], first_len: usize) -> Option<(&[u8], &[u8])> {
    if s.len() < first_len {
        return None;
    }
    Some(s.split_at(first_len))
}

fn s_to_arr<const T: usize>(buf: &[u8]) -> [u8; T] {
    let mut arr = [0u8; T];
    arr.copy_from_slice(buf);
    arr
}

/// Why a UDP tracker datagram could not be written or read, by cause. The
/// [`UdpTrackerFault`] a request ends with is built from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum WireFault {
    /// The request does not fit the buffer it is written into.
    #[error("the request does not fit its buffer")]
    NoSpace,
    /// The reply ends before this field.
    #[error("the reply ends before its {0}")]
    Short(Field),
    /// A reply of an action BEP 15 does not define.
    #[error("unsupported action {0}")]
    UnknownAction(u32),
    /// A reply of a known action with this many bytes past its end.
    #[error("{0} bytes past the end of the reply")]
    Trailing(usize),
}

/// A field of a UDP tracker reply (BEP 15).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    Action,
    TransactionId,
    ConnectionId,
    Interval,
    Leechers,
    Seeders,
    PeerAddress,
    PeerPort,
}

impl std::fmt::Display for Field {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Action => "action",
            Self::TransactionId => "transaction id",
            Self::ConnectionId => "connection id",
            Self::Interval => "interval",
            Self::Leechers => "leechers",
            Self::Seeders => "seeders",
            Self::PeerAddress => "peer address",
            Self::PeerPort => "peer port",
        })
    }
}

impl From<WireFault> for UdpTrackerFault {
    fn from(fault: WireFault) -> Self {
        match fault {
            WireFault::NoSpace => Self::Oversized,
            WireFault::Short(_) | WireFault::UnknownAction(_) | WireFault::Trailing(_) => {
                Self::Unparsed
            }
        }
    }
}

trait ParseNum: Sized {
    /// The number `buf` starts with, as `field`, and the bytes after it.
    fn parse_num(buf: &[u8], field: Field) -> Result<(Self, &[u8]), WireFault>;
}

macro_rules! parse_impl {
    ($ty:tt, $size:expr) => {
        impl ParseNum for $ty {
            fn parse_num(buf: &[u8], field: Field) -> Result<($ty, &[u8]), WireFault> {
                let (bytes, rest) = split_slice(buf, $size).ok_or(WireFault::Short(field))?;
                let num = $ty::from_be_bytes(s_to_arr(bytes));
                Ok((num, rest))
            }
        }
    };
}

parse_impl!(u32, 4);
parse_impl!(u64, 8);
parse_impl!(u128, 16);
parse_impl!(u16, 2);
parse_impl!(i32, 4);
parse_impl!(i64, 8);
parse_impl!(i16, 2);

/// The transaction id every reply carries in its second word.
fn reply_transaction_id(buf: &[u8]) -> Result<TransactionId, WireFault> {
    let (_action, buf) = u32::parse_num(buf, Field::Action)?;
    let (tid, _) = u32::parse_num(buf, Field::TransactionId)?;
    Ok(tid)
}

/// Whether an announce reply from `tracker` lists IPv6 peers (18 bytes each)
/// rather than IPv4 ones (6 bytes each). BEP 15 ties the format to the
/// family of the tracker's address, so it is read from the address the
/// request went to, an IPv4-mapped IPv6 address counting as IPv4; never from
/// the address the reply arrived from, which a dual-stack socket reports
/// mapped.
fn lists_ipv6_peers(tracker: SocketAddr) -> bool {
    tracker.ip().to_canonical().is_ipv6()
}

impl Response {
    pub fn parse(buf: &[u8], is_ipv6: bool) -> Result<(TransactionId, Self), WireFault> {
        let (action, buf) = u32::parse_num(buf, Field::Action)?;
        let (tid, buf) = u32::parse_num(buf, Field::TransactionId)?;

        let response = match Self::parse_response(action, is_ipv6, buf) {
            Ok(r) => r,
            Err(e) => {
                debug!("error parsing: {e}");
                Response::Unknown
            }
        };

        Ok((tid, response))
    }

    fn parse_response(action: u32, is_ipv6: bool, mut buf: &[u8]) -> Result<Self, WireFault> {
        let response = match action {
            ACTION_CONNECT => {
                let (connection_id, b) = u64::parse_num(buf, Field::ConnectionId)?;
                buf = b;
                Response::Connect(connection_id)
            }
            ACTION_ANNOUNCE => {
                let (interval, b) = u32::parse_num(buf, Field::Interval)?;
                let (leechers, b) = u32::parse_num(b, Field::Leechers)?;
                let (seeders, mut b) = u32::parse_num(b, Field::Seeders)?;
                let mut addrs = Vec::new();
                while !b.is_empty() {
                    let (addr, b2) = if is_ipv6 {
                        let (ip, b2) = u128::parse_num(b, Field::PeerAddress)?;
                        (IpAddr::V6(Ipv6Addr::from(ip)), b2)
                    } else {
                        let (ip, b2) = u32::parse_num(b, Field::PeerAddress)?;
                        (IpAddr::V4(Ipv4Addr::from(ip)), b2)
                    };
                    b = b2;

                    let (port, b2) = u16::parse_num(b, Field::PeerPort)?;
                    b = b2;
                    addrs.push(SocketAddr::new(addr, port));
                }
                buf = b;
                Response::Announce(AnnounceResponse {
                    interval,
                    leechers,
                    seeders,
                    addrs,
                })
            }
            ACTION_ERROR => {
                let msg = CStr::from_bytes_with_nul(buf)
                    .ok()
                    .and_then(|s| s.to_str().ok())
                    .or_else(|| std::str::from_utf8(buf).ok())
                    .unwrap_or("<invalid UTF-8>");
                return Ok(Response::Error(TrackerMessage::redacted(msg)));
            }
            _ => return Err(WireFault::UnknownAction(action)),
        };

        if !buf.is_empty() {
            return Err(WireFault::Trailing(buf.len()));
        }

        Ok(response)
    }
}

struct ConnectionIdMeta {
    id: ConnectionId,
    created: Instant,
}

#[derive(Default)]
struct ClientLocked {
    connections: HashMap<SocketAddr, ConnectionIdMeta>,
    // Each request's raw reply goes back to it to parse, as only the request
    // knows the tracker address that fixes the reply's peer format. The
    // address is the tracker's, which the reply must come from.
    transactions: HashMap<TransactionId, (SocketAddr, tokio::sync::oneshot::Sender<Vec<u8>>)>,
}

struct ClientShared {
    sock: Arc<dyn DatagramSocket>,
    // What transaction ids are drawn from.
    random: Random,
    locked: RwLock<ClientLocked>,
}

/// Why a request to a UDP tracker brought no answer to it, by cause. The
/// text names no tracker: its URL and address stay out of it.
#[derive(Debug, thiserror::Error)]
pub enum UdpTrackerFault {
    /// The system's random source gave no transaction id; nothing was
    /// sent.
    #[error("the system's random source failed")]
    Random,
    /// Every transaction id drawn was one in use; nothing was sent.
    #[error("no transaction id free of those in use was drawn")]
    Busy,
    /// The request does not fit its datagram; nothing was sent.
    #[error("the request does not fit its datagram")]
    Oversized,
    /// The socket did not send the request.
    #[error("the request was not sent")]
    Send(#[source] std::io::Error),
    /// No reply came in the request's time.
    #[error("the tracker did not answer")]
    Unanswered,
    /// The socket's reader stopped while the request waited.
    #[error("the UDP tracker socket stopped reading")]
    Closed,
    /// The tracker's error reply (BEP 15 action 3).
    #[error("tracker returned failure: {0}")]
    Refused(TrackerMessage),
    /// A reply of no known action, or one that could not be read.
    #[error("the tracker's reply could not be read")]
    Unparsed,
    /// A reply of a known action, but not the one the request asks for.
    #[error("the tracker's reply was of another action than the request's")]
    OtherAction,
}

impl UdpTrackerFault {
    /// This fault of an announce to the tracker at `url`: what the tracker
    /// said keeps no secret part of `url` ([`TrackerMessage::said_by`]).
    pub(crate) fn said_by(self, url: &url::Url) -> Self {
        match self {
            Self::Refused(said) => Self::Refused(said.said_by(url)),
            fault @ (Self::Random
            | Self::Busy
            | Self::Oversized
            | Self::Send(_)
            | Self::Unanswered
            | Self::Closed
            | Self::Unparsed
            | Self::OtherAction) => fault,
        }
    }
}

#[derive(Clone)]
pub struct UdpTrackerClient {
    state: Arc<ClientShared>,
    // Looks up the hostnames of the trackers asked through this handle: a
    // torrent's own resolver on the handle its trackers hold.
    resolver: Arc<dyn Resolver>,
}

struct TransactionIdGuard<'a> {
    tid: TransactionId,
    state: &'a ClientShared,
}

impl Drop for TransactionIdGuard<'_> {
    fn drop(&mut self) {
        let mut g = self.state.locked.write();
        g.transactions.remove(&self.tid);
    }
}

// Whether `from` is `tracker`, an IPv4 address and its IPv4-mapped IPv6 form
// being one: a dual-stack socket reports either.
fn same_endpoint(tracker: SocketAddr, from: SocketAddr) -> bool {
    tracker.port() == from.port() && tracker.ip().to_canonical() == from.ip().to_canonical()
}

impl UdpTrackerClient {
    /// Create a client that sends and receives tracker traffic through
    /// `socket`.
    ///
    /// Tracker hostnames are looked up through `resolver`; with none, only
    /// trackers named by their address are asked.
    pub fn new_with_socket(
        cancel_token: CancellationToken,
        socket: Arc<dyn DatagramSocket>,
        resolver: Option<Arc<dyn Resolver>>,
    ) -> Self {
        let resolver = resolver.unwrap_or_else(|| Arc::new(NoNames));
        Self::spawn(cancel_token, socket, resolver, system_random())
    }

    /// A client whose transaction ids are drawn from `random`.
    #[cfg(test)]
    pub(crate) fn new_with_random(
        cancel_token: CancellationToken,
        socket: Arc<dyn DatagramSocket>,
        random: Random,
    ) -> Self {
        Self::spawn(cancel_token, socket, Arc::new(NoNames), random)
    }

    fn spawn(
        cancel_token: CancellationToken,
        sock: Arc<dyn DatagramSocket>,
        resolver: Arc<dyn Resolver>,
        random: Random,
    ) -> Self {
        let client = Self {
            state: Arc::new(ClientShared {
                sock,
                random,
                locked: RwLock::new(Default::default()),
            }),
            resolver,
        };

        spawn_with_cancel(debug_span!("udp_tracker"), "udp_tracker", cancel_token, {
            let client = client.clone();
            async move { client.run().await }
        });

        client
    }

    /// This client on the same socket, looking tracker hostnames up
    /// through `resolver`: the handle one torrent's trackers are asked
    /// through.
    pub fn with_resolver(&self, resolver: Arc<dyn Resolver>) -> Self {
        Self {
            state: self.state.clone(),
            resolver,
        }
    }

    /// The resolver for tracker hostnames.
    pub(crate) fn resolver(&self) -> &dyn Resolver {
        &*self.resolver
    }

    // Reads replies until the socket closes. A failed read never brings
    // the next one at once: an error the socket keeps returning would
    // otherwise spin here and write a warning per turn.
    async fn run(self) -> anyhow::Result<()> {
        let mut buf = [0u8; 16384];
        let mut failures = 0u32;
        loop {
            let (len, addr) = match self.state.sock.recv_from(&mut buf).await {
                Ok(r) => {
                    failures = 0;
                    r
                }
                // One datagram went wrong; the socket works on.
                Err(e) if is_datagram_error(&e) => {
                    debug!("ignoring UDP tracker receive error: {e:#}");
                    continue;
                }
                // A socket that has stopped answers every read with this.
                Err(e) if is_closed_socket_error(&e) => {
                    warn!(
                        "the UDP tracker socket has closed; UDP trackers get no more replies: {e:#}"
                    );
                    return Ok(());
                }
                Err(e) => {
                    failures = failures.saturating_add(1);
                    let wait = recv_retry_wait(failures);
                    weaver_log_throttle::warn_throttled!(
                        every = Duration::from_secs(60),
                        failures,
                        retry_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
                        "receiving from the UDP tracker socket failed; trying again: {e:#}"
                    );
                    tokio::time::sleep(wait).await;
                    continue;
                }
            };

            let tid = match reply_transaction_id(&buf[..len]) {
                Ok(tid) => tid,
                Err(e) => {
                    debug!(?addr, "error parsing UDP response: {e}");
                    continue;
                }
            };

            trace!(?tid, len, ?addr, "received");

            // A reply counts only from the tracker the request went to
            // (libtorrent udp_tracker_connection.cpp:356-370, v2.0.15); one
            // from anywhere else is dropped and the request still waits.
            // libtorrent skips the check only for a request a proxy resolved,
            // and Weaver resolves every tracker itself.
            let t = {
                let mut g = self.state.locked.write();
                match g.transactions.entry(tid) {
                    Entry::Occupied(waiting) if same_endpoint(waiting.get().0, addr) => {
                        Some(waiting.remove().1)
                    }
                    Entry::Occupied(waiting) => {
                        debug!(tid, ?addr, tracker = ?waiting.get().0, "reply from an address the request did not go to");
                        continue;
                    }
                    Entry::Vacant(_) => None,
                }
            };
            match t {
                Some(tx) => match tx.send(buf[..len].to_vec()) {
                    Ok(_) => {}
                    Err(_) => {
                        debug!(tid, "reader dead");
                    }
                },
                None => {
                    debug!(tid, "nowhere to send response");
                }
            };
        }
    }

    /// The connection id of `addr`, asked for when none is held, its
    /// reply awaited for `receive`.
    pub(crate) async fn get_connection_id(
        &self,
        addr: SocketAddr,
        receive: Duration,
    ) -> Result<ConnectionId, UdpTrackerFault> {
        if let Some(m) = self.state.locked.read().connections.get(&addr)
            && m.created.elapsed() < Duration::from_secs(60)
        {
            return Ok(m.id);
        }

        let response = self.request(addr, Request::Connect, receive).await?;
        match response {
            Response::Connect(connection_id) => {
                self.state.locked.write().connections.insert(
                    addr,
                    ConnectionIdMeta {
                        id: connection_id,
                        created: Instant::now(),
                    },
                );
                Ok(connection_id)
            }
            Response::Announce(_) | Response::Error(_) | Response::Unknown => {
                Err(UdpTrackerFault::OtherAction)
            }
        }
    }

    // Sends `request` to `addr` and waits `receive` for its reply
    // (libtorrent `udp_tracker_connection`'s read timeout).
    async fn request(
        &self,
        addr: SocketAddr,
        request: Request,
        receive: Duration,
    ) -> Result<Response, UdpTrackerFault> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let tid_g = self.reserve_transaction_id(addr, tx)?;

        let mut write_buf = [0u8; 1024];
        let len = request.serialize(tid_g.tid, &mut write_buf)?;
        self.state
            .sock
            .send_to(&write_buf[..len], addr)
            .await
            .map_err(UdpTrackerFault::Send)?;

        let reply = tokio::time::timeout(receive, rx)
            .await
            .map_err(|_| UdpTrackerFault::Unanswered)?
            .map_err(|_| UdpTrackerFault::Closed)?;
        let (_, response) = Response::parse(&reply, lists_ipv6_peers(addr))?;
        trace!(tid = tid_g.tid, ?response, ?addr, "parsed");
        match response {
            Response::Error(said) => Err(UdpTrackerFault::Refused(said)),
            Response::Unknown => Err(UdpTrackerFault::Unparsed),
            Response::Connect(_) | Response::Announce(_) => Ok(response),
        }
    }

    fn reserve_transaction_id(
        &self,
        tracker: SocketAddr,
        tx: tokio::sync::oneshot::Sender<Vec<u8>>,
    ) -> Result<TransactionIdGuard<'_>, UdpTrackerFault> {
        let mut g = self.state.locked.write();
        for _ in 0..10 {
            let t = new_transaction_id(&self.state.random)
                .map_err(|RandomFailed| UdpTrackerFault::Random)?;
            match g.transactions.entry(t) {
                Entry::Occupied(_) => continue,
                Entry::Vacant(vac) => {
                    vac.insert((tracker, tx));
                    return Ok(TransactionIdGuard {
                        tid: t,
                        state: &self.state,
                    });
                }
            }
        }
        Err(UdpTrackerFault::Busy)
    }

    /// Announces `fields` to `tracker`, waiting `receive` for each reply.
    pub async fn announce(
        &self,
        tracker: SocketAddr,
        fields: AnnounceFields,
        receive: Duration,
    ) -> Result<AnnounceResponse, UdpTrackerFault> {
        let connection_id = self.get_connection_id(tracker, receive).await?;
        let request = Request::Announce(connection_id, fields);
        let response = self.request(tracker, request, receive).await?;
        match response {
            Response::Announce(r) => Ok(r),
            Response::Connect(_) | Response::Error(_) | Response::Unknown => {
                Err(UdpTrackerFault::OtherAction)
            }
        }
    }
}

const RECV_RETRY_MAX: Duration = Duration::from_secs(30);

// The wait after the `failures`th read in a row to fail: doubling from the
// first, up to the most.
fn recv_retry_wait(failures: u32) -> Duration {
    crate::core::net::datagram_retry_wait(failures, RECV_RETRY_MAX)
}

#[cfg(test)]
mod tests {
    use std::{net::SocketAddr, sync::Arc, time::Duration};

    use crate::core::{hash_id::Id20, net::DatagramSocket};
    use tokio_util::sync::CancellationToken;

    use crate::tracker::tracker_comms_udp::{
        ACTION_CONNECT, AnnounceFields, CONNECTION_ID_MAGIC, EVENT_NONE, Request, Response,
        UdpTrackerClient,
    };

    #[tokio::test]
    async fn test_connect_through_custom_socket() {
        const CONNECTION_ID: u64 = 0x1122_3344_5566_7788;

        let tracker = crate::test_support::loopback_udp().await;
        let tracker_addr = tracker.bind_addr();

        let client_sock = crate::test_support::loopback_udp().await;
        let client_addr = client_sock.bind_addr();

        let token = CancellationToken::new();
        let client = UdpTrackerClient::new_with_socket(token.clone(), client_sock, None);

        let fake_tracker = async {
            let mut buf = [0u8; 1024];
            let (len, from): (usize, SocketAddr) = tracker.recv_from(&mut buf).await.unwrap();
            assert_eq!(from, client_addr);
            assert_eq!(len, 16);
            assert_eq!(buf[..8], CONNECTION_ID_MAGIC.to_be_bytes());
            assert_eq!(buf[8..12], ACTION_CONNECT.to_be_bytes());
            let tid = &buf[12..16];

            let mut reply = Vec::new();
            reply.extend_from_slice(&ACTION_CONNECT.to_be_bytes());
            reply.extend_from_slice(tid);
            reply.extend_from_slice(&CONNECTION_ID.to_be_bytes());
            tracker.send_to(&reply, from).await.unwrap();
        };

        let (connection_id, ()) = tokio::join!(
            client.get_connection_id(tracker_addr, crate::tracker::tracker_comms::RECEIVE_TIMEOUT),
            fake_tracker
        );
        assert_eq!(connection_id.unwrap(), CONNECTION_ID);
        token.cancel();
    }

    // A connect's transaction id is the source's bytes; a draw that fails
    // fails the request, typed, and sends nothing: the first datagram the
    // tracker reads is the next request's.
    #[tokio::test]
    async fn transaction_ids_are_drawn_from_the_source() {
        let tracker = crate::test_support::loopback_udp().await;
        let tracker_addr = tracker.bind_addr();
        let draws = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let random: super::Random = Arc::new({
            let draws = Arc::clone(&draws);
            move |bytes: &mut [u8]| match draws.fetch_add(1, std::sync::atomic::Ordering::Relaxed) {
                0 => Err(getrandom::Error::UNEXPECTED),
                _ => {
                    bytes.copy_from_slice(&0x0a0b_0c0d_u32.to_be_bytes());
                    Ok(())
                }
            }
        });
        let token = CancellationToken::new();
        let client = UdpTrackerClient::new_with_random(
            token.clone(),
            crate::test_support::loopback_udp().await,
            random,
        );

        let failed = client
            .get_connection_id(tracker_addr, crate::tracker::tracker_comms::RECEIVE_TIMEOUT)
            .await
            .unwrap_err();
        assert!(
            matches!(failed, super::UdpTrackerFault::Random),
            "{failed:#}"
        );

        let fake_tracker = async {
            let mut buf = [0u8; 1024];
            let (len, from) = tracker.recv_from(&mut buf).await.unwrap();
            assert_eq!(len, 16);
            assert_eq!(buf[12..16], [0x0a, 0x0b, 0x0c, 0x0d]);
            let mut reply = ACTION_CONNECT.to_be_bytes().to_vec();
            reply.extend_from_slice(&buf[12..16]);
            reply.extend_from_slice(&9u64.to_be_bytes());
            tracker.send_to(&reply, from).await.unwrap();
        };
        let (connection_id, ()) = tokio::join!(
            client.get_connection_id(tracker_addr, crate::tracker::tracker_comms::RECEIVE_TIMEOUT),
            fake_tracker
        );
        assert_eq!(connection_id.unwrap(), 9);
        token.cancel();
    }

    // A tracker's error reply comes back as its typed cause, the text
    // redacted to the URL's scheme, host and port, as does the whole
    // error's text.
    #[tokio::test]
    async fn an_error_reply_is_a_refusal_whose_text_keeps_no_passkey() {
        let tracker = crate::test_support::loopback_udp().await;
        let tracker_addr = tracker.bind_addr();
        let token = CancellationToken::new();
        let client = UdpTrackerClient::new_with_socket(
            token.clone(),
            crate::test_support::loopback_udp().await,
            None,
        );
        let fake_tracker = async {
            let mut buf = [0u8; 1024];
            let (_, from) = tracker.recv_from(&mut buf).await.unwrap();
            let mut reply = super::ACTION_ERROR.to_be_bytes().to_vec();
            reply.extend_from_slice(&buf[12..16]);
            reply.extend_from_slice(b"bad passkey udp://t.example:6969/abcdef123/announce\0");
            tracker.send_to(&reply, from).await.unwrap();
        };
        let (failed, ()) = tokio::join!(
            client.get_connection_id(tracker_addr, crate::tracker::tracker_comms::RECEIVE_TIMEOUT),
            fake_tracker
        );
        let failed = failed.unwrap_err();
        let super::UdpTrackerFault::Refused(said) = &failed else {
            panic!("{failed:?}");
        };
        assert_eq!(
            said.to_string(),
            "bad passkey udp://t.example:6969/\u{2026}"
        );
        let shown = format!("{:#}", anyhow::Error::from(failed));
        assert!(!shown.contains("abcdef123"), "{shown}");
        token.cancel();
    }

    #[test]
    fn test_announce_request_carries_the_event() {
        use crate::tracker::tracker_comms_http::TrackerRequestEvent as E;
        for (event, wire) in [
            (None, 0u32),
            (Some(E::Completed), 1),
            (Some(E::Started), 2),
            (Some(E::Stopped), 3),
            (Some(E::Paused), 4),
        ] {
            let request = Request::Announce(
                1,
                AnnounceFields {
                    info_hash: Id20::new([1; 20]),
                    peer_id: Id20::new([2; 20]),
                    downloaded: 0,
                    left: 0,
                    uploaded: 0,
                    event: super::udp_event(event),
                    key: 0,
                    num_want: 7,
                    port: 6881,
                    url_data: String::new(),
                },
            );
            let mut buf = [0u8; 128];
            let len = request.serialize(0, &mut buf).unwrap();
            assert_eq!(len, 98);
            // connection id, action, transaction id, info hash, peer id,
            // downloaded, left, uploaded, then the event (BEP 15).
            assert_eq!(buf[80..84], wire.to_be_bytes());
            // Then ip, key, num_want and port.
            assert_eq!(buf[92..96], 7u32.to_be_bytes());
        }
    }

    fn announce_with(url_data: &str) -> (usize, [u8; 512]) {
        let request = Request::Announce(
            1,
            AnnounceFields {
                info_hash: Id20::new([1; 20]),
                peer_id: Id20::new([2; 20]),
                downloaded: 0,
                left: 0,
                uploaded: 0,
                event: 0,
                key: 0,
                num_want: 7,
                port: 6881,
                url_data: url_data.to_owned(),
            },
        );
        let mut buf = [0u8; 512];
        let len = request.serialize(0, &mut buf).unwrap();
        (len, buf)
    }

    // The URL data option follows the port: type 2, its length in a byte,
    // then the path and query as the URL gives them (BEP 41; libtorrent
    // `udp_tracker_connection::send_udp_announce`). None goes with none.
    #[test]
    fn an_announce_carries_the_trackers_path_and_query() {
        let url = url::Url::parse("udp://tracker.test:6969/announce/k3y?passkey=a%20b").unwrap();
        let data = super::url_data(&url);
        assert_eq!(data, "/announce/k3y?passkey=a%20b");
        let (len, buf) = announce_with(&data);
        assert_eq!(len, 98 + 2 + data.len());
        assert_eq!(buf[98], 2);
        assert_eq!(usize::from(buf[99]), data.len());
        assert_eq!(&buf[100..len], data.as_bytes());

        let bare = url::Url::parse("udp://tracker.test:6969").unwrap();
        assert_eq!(super::url_data(&bare), "");
        assert_eq!(announce_with("").0, 98);
    }

    // URL data past 255 bytes is cut to 255, in one option.
    #[test]
    fn url_data_is_cut_to_255_bytes() {
        let long = format!("/{}", "a".repeat(300));
        let (len, buf) = announce_with(&long);
        assert_eq!(len, 98 + 2 + 255);
        assert_eq!(buf[98..100], [2, 255]);
        assert_eq!(&buf[100..len], &long.as_bytes()[..255]);
        let (len, buf) = announce_with(&long[..255]);
        assert_eq!(len, 98 + 2 + 255);
        assert_eq!(buf[99], 255);
    }

    // A reply that cannot be read, and a request that does not fit, say why
    // by variant; the request's fault is built from it.
    #[test]
    fn a_reply_or_request_that_cannot_be_used_says_why() {
        use super::{Field, UdpTrackerFault, WireFault, reply_transaction_id};
        let words = |words: &[u32]| -> Vec<u8> {
            words.iter().flat_map(|word| word.to_be_bytes()).collect()
        };
        assert_eq!(
            reply_transaction_id(&[0, 0]).unwrap_err(),
            WireFault::Short(Field::Action)
        );
        assert_eq!(
            Response::parse(&words(&[super::ACTION_ANNOUNCE]), false).unwrap_err(),
            WireFault::Short(Field::TransactionId)
        );
        assert_eq!(
            Response::parse_response(super::ACTION_ANNOUNCE, false, &words(&[1800, 1]))
                .unwrap_err(),
            WireFault::Short(Field::Seeders)
        );
        assert_eq!(
            Response::parse_response(super::ACTION_ANNOUNCE, false, &words(&[1800, 1, 2, 7]))
                .unwrap_err(),
            WireFault::Short(Field::PeerPort)
        );
        assert_eq!(
            Response::parse_response(super::ACTION_CONNECT, false, &words(&[1, 2, 3])).unwrap_err(),
            WireFault::Trailing(4)
        );
        assert_eq!(
            Response::parse_response(9, false, &[]).unwrap_err(),
            WireFault::UnknownAction(9)
        );
        assert_eq!(
            Request::Connect.serialize(0, &mut [0; 15]).unwrap_err(),
            WireFault::NoSpace
        );
        assert!(matches!(
            UdpTrackerFault::from(WireFault::NoSpace),
            UdpTrackerFault::Oversized
        ));
        for unread in [
            WireFault::Short(Field::Interval),
            WireFault::UnknownAction(9),
            WireFault::Trailing(1),
        ] {
            assert!(matches!(
                UdpTrackerFault::from(unread),
                UdpTrackerFault::Unparsed
            ));
        }
    }

    #[test]
    fn test_parse_announce() {
        let b = include_bytes!("../../resources/test/udp-tracker-announce-response.bin");
        let (tid, response) = Response::parse(b, false).unwrap();
        dbg!(tid, response);
    }

    // A UDP tracker's error that echoes its announce URL keeps only the
    // URL's scheme, host and port: the passkey in it reaches no log or view.
    #[test]
    fn a_udp_error_naming_its_url_keeps_no_passkey() {
        let mut b = Vec::new();
        b.extend_from_slice(&super::ACTION_ERROR.to_be_bytes());
        b.extend_from_slice(&7u32.to_be_bytes());
        b.extend_from_slice(b"unknown passkey for udp://t.example:6969/abcdef123/announce\0");
        let (_, response) = Response::parse(&b, false).unwrap();
        match response {
            Response::Error(said) => {
                assert_eq!(
                    said.to_string(),
                    "unknown passkey for udp://t.example:6969/\u{2026}"
                )
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn test_parse_announce_counts() {
        let mut b = Vec::new();
        b.extend_from_slice(&super::ACTION_ANNOUNCE.to_be_bytes());
        b.extend_from_slice(&7u32.to_be_bytes()); // transaction id
        b.extend_from_slice(&1800u32.to_be_bytes()); // interval
        b.extend_from_slice(&5u32.to_be_bytes()); // leechers
        b.extend_from_slice(&3u32.to_be_bytes()); // seeders
        b.extend_from_slice(&[127, 0, 0, 1, 0x1a, 0xe1]);
        let (tid, response) = Response::parse(&b, false).unwrap();
        assert_eq!(tid, 7);
        match response {
            Response::Announce(r) => {
                assert_eq!(r.interval, 1800);
                assert_eq!(r.leechers, 5);
                assert_eq!(r.seeders, 3);
                assert_eq!(r.addrs, vec!["127.0.0.1:6881".parse().unwrap()]);
            }
            other => panic!("unexpected response {other:?}"),
        }
    }

    fn announce_reply(tid: &[u8], peers: &[SocketAddr]) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&super::ACTION_ANNOUNCE.to_be_bytes());
        b.extend_from_slice(tid);
        b.extend_from_slice(&1800u32.to_be_bytes()); // interval
        b.extend_from_slice(&0u32.to_be_bytes()); // leechers
        b.extend_from_slice(&1u32.to_be_bytes()); // seeders
        for peer in peers {
            match peer {
                SocketAddr::V4(a) => b.extend_from_slice(&a.ip().octets()),
                SocketAddr::V6(a) => b.extend_from_slice(&a.ip().octets()),
            }
            b.extend_from_slice(&peer.port().to_be_bytes());
        }
        b
    }

    #[test]
    fn test_parse_ipv6_announce() {
        let peers: Vec<SocketAddr> = vec![
            "[2001:db8::2]:6881".parse().unwrap(),
            "[2001:db8::3]:51413".parse().unwrap(),
        ];
        let b = announce_reply(&9u32.to_be_bytes(), &peers);
        assert_eq!(b.len(), 20 + 2 * 18);
        let (tid, response) = Response::parse(&b, true).unwrap();
        assert_eq!(tid, 9);
        match response {
            Response::Announce(r) => assert_eq!(r.addrs, peers),
            other => panic!("unexpected response {other:?}"),
        }
    }

    /// A socket whose every read fails with `kind`. Each read bumps `reads`,
    /// and dropping it fires `dropped`.
    struct FailingSocket {
        kind: std::io::ErrorKind,
        reads: tokio::sync::watch::Sender<u32>,
        dropped: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl Drop for FailingSocket {
        fn drop(&mut self) {
            if let Some(dropped) = self.dropped.take() {
                let _ = dropped.send(());
            }
        }
    }

    impl DatagramSocket for FailingSocket {
        fn bind_addr(&self) -> SocketAddr {
            (std::net::Ipv6Addr::UNSPECIFIED, 0).into()
        }

        fn recv_from<'a>(
            &'a self,
            _buf: &'a mut [u8],
        ) -> crate::core::net::BoxFuture<'a, std::io::Result<(usize, SocketAddr)>> {
            self.reads.send_modify(|reads| *reads += 1);
            let kind = self.kind;
            Box::pin(async move { Err(std::io::Error::new(kind, "failing")) })
        }

        fn send_to<'a>(
            &'a self,
            buf: &'a [u8],
            _target: SocketAddr,
        ) -> crate::core::net::BoxFuture<'a, std::io::Result<usize>> {
            Box::pin(async move { Ok(buf.len()) })
        }

        fn poll_send_to(
            &self,
            _cx: &mut std::task::Context<'_>,
            _buf: &[u8],
            _target: SocketAddr,
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Ready(Err(std::io::ErrorKind::Unsupported.into()))
        }
    }

    fn failing(
        kind: std::io::ErrorKind,
    ) -> (
        Arc<FailingSocket>,
        tokio::sync::watch::Receiver<u32>,
        tokio::sync::oneshot::Receiver<()>,
    ) {
        let (reads, reads_rx) = tokio::sync::watch::channel(0);
        let (dropped, dropped_rx) = tokio::sync::oneshot::channel();
        let socket = Arc::new(FailingSocket {
            kind,
            reads,
            dropped: Some(dropped),
        });
        (socket, reads_rx, dropped_rx)
    }

    // A socket that has stopped fails every read at once. The reader stops
    // after the first, and lets the socket go, instead of reading again.
    #[tokio::test]
    async fn a_closed_socket_ends_the_reader_after_one_read() {
        let (socket, reads, dropped) = failing(std::io::ErrorKind::BrokenPipe);
        let token = CancellationToken::new();
        let client = UdpTrackerClient::new_with_socket(token.clone(), socket, None);
        drop(client);
        dropped.await.unwrap();
        assert_eq!(*reads.borrow(), 1);
    }

    // Any other failing read waits before the next, doubling each time: a
    // socket that keeps failing is read a handful of times a minute, not in
    // a loop.
    #[tokio::test(start_paused = true)]
    async fn a_failing_read_waits_longer_before_each_retry() {
        let (socket, mut reads, _dropped) = failing(std::io::ErrorKind::Other);
        let token = CancellationToken::new();
        let started = tokio::time::Instant::now();
        let _client = UdpTrackerClient::new_with_socket(token.clone(), socket, None);
        reads.wait_for(|reads| *reads >= 8).await.unwrap();
        // Seven waits came before the eighth read: 100 ms doubling.
        let waited: Duration = (0..7).map(|n| Duration::from_millis(100 << n)).sum();
        assert!(started.elapsed() >= waited, "{:?}", started.elapsed());
        token.cancel();
    }

    /// An in-process socket: what the client sends comes out of `sent`, and
    /// what is put into `replies` is what it receives.
    struct FakeSocket {
        sent: tokio::sync::mpsc::UnboundedSender<(Vec<u8>, SocketAddr)>,
        replies: parking_lot::Mutex<tokio::sync::mpsc::UnboundedReceiver<(Vec<u8>, SocketAddr)>>,
    }

    impl DatagramSocket for FakeSocket {
        fn bind_addr(&self) -> SocketAddr {
            (std::net::Ipv6Addr::UNSPECIFIED, 0).into()
        }

        fn recv_from<'a>(
            &'a self,
            buf: &'a mut [u8],
        ) -> crate::core::net::BoxFuture<'a, std::io::Result<(usize, SocketAddr)>> {
            Box::pin(async move {
                let (reply, from) = std::future::poll_fn(|cx| self.replies.lock().poll_recv(cx))
                    .await
                    .ok_or_else(|| std::io::Error::other("no more replies"))?;
                buf[..reply.len()].copy_from_slice(&reply);
                Ok((reply.len(), from))
            })
        }

        fn send_to<'a>(
            &'a self,
            buf: &'a [u8],
            target: SocketAddr,
        ) -> crate::core::net::BoxFuture<'a, std::io::Result<usize>> {
            let sent = self.sent.send((buf.to_vec(), target));
            Box::pin(async move {
                sent.map_err(|_| std::io::Error::other("the tracker is gone"))?;
                Ok(buf.len())
            })
        }

        fn poll_send_to(
            &self,
            _cx: &mut std::task::Context<'_>,
            _buf: &[u8],
            _target: SocketAddr,
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Ready(Err(std::io::ErrorKind::Unsupported.into()))
        }
    }

    #[tokio::test]
    async fn test_announce_reply_format_follows_the_tracker_address() {
        let v4_tracker: SocketAddr = "192.0.2.1:6969".parse().unwrap();
        let v6_tracker: SocketAddr = "[2001:db8::1]:6969".parse().unwrap();
        let v4_peer: SocketAddr = "192.0.2.7:6881".parse().unwrap();
        let v6_peer: SocketAddr = "[2001:db8::7]:6881".parse().unwrap();

        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
        let (reply_tx, reply_rx) = tokio::sync::mpsc::unbounded_channel();
        let token = CancellationToken::new();
        let client = UdpTrackerClient::new_with_socket(
            token.clone(),
            Arc::new(FakeSocket {
                sent: sent_tx,
                replies: parking_lot::Mutex::new(reply_rx),
            }),
            None,
        );

        // Each tracker lists one peer of its own family. A dual-stack socket
        // reports the IPv4 tracker's replies as from its IPv4-mapped address.
        let tracker = async move {
            while let Some((request, to)) = sent_rx.recv().await {
                let tid = &request[12..16];
                let action = u32::from_be_bytes(*request[8..12].as_array().unwrap());
                let reply = if action == ACTION_CONNECT {
                    let mut b = ACTION_CONNECT.to_be_bytes().to_vec();
                    b.extend_from_slice(tid);
                    b.extend_from_slice(&7u64.to_be_bytes());
                    b
                } else if to == v4_tracker {
                    announce_reply(tid, &[v4_peer])
                } else {
                    announce_reply(tid, &[v6_peer])
                };
                let from = match to {
                    SocketAddr::V4(a) => SocketAddr::new(a.ip().to_ipv6_mapped().into(), a.port()),
                    v6 => v6,
                };
                reply_tx.send((reply, from)).unwrap();
            }
        };
        let tracker = tokio::spawn(tracker);

        let fields = || AnnounceFields {
            info_hash: Id20::new([1; 20]),
            peer_id: Id20::new([2; 20]),
            downloaded: 0,
            left: 0,
            uploaded: 0,
            event: EVENT_NONE,
            key: 0,
            num_want: 200,
            port: 6881,
            url_data: String::new(),
        };
        let r = client
            .announce(
                v4_tracker,
                fields(),
                crate::tracker::tracker_comms::RECEIVE_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(r.addrs, vec![v4_peer]);
        let r = client
            .announce(
                v6_tracker,
                fields(),
                crate::tracker::tracker_comms::RECEIVE_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(r.addrs, vec![v6_peer]);

        token.cancel();
        drop(client);
        tracker.abort();
    }

    #[tokio::test]
    async fn a_reply_from_an_address_the_request_did_not_go_to_is_ignored() {
        let tracker_addr: SocketAddr = "192.0.2.1:6969".parse().unwrap();
        let elsewhere = [
            "192.0.2.9:6969".parse::<SocketAddr>().unwrap(),
            "192.0.2.1:6970".parse().unwrap(),
        ];
        let peer: SocketAddr = "198.51.100.7:6881".parse().unwrap();
        let forged_peer: SocketAddr = "198.51.100.9:6881".parse().unwrap();
        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
        let (reply_tx, reply_rx) = tokio::sync::mpsc::unbounded_channel();
        let token = CancellationToken::new();
        let client = UdpTrackerClient::new_with_socket(
            token.clone(),
            Arc::new(FakeSocket {
                sent: sent_tx,
                replies: parking_lot::Mutex::new(reply_rx),
            }),
            None,
        );

        // Every request is answered first from another host and from another
        // port of the tracker's host, each with the request's transaction id
        // and other counts, then by the tracker itself. The client reads one
        // packet at a time, so the forged replies reach it first.
        let tracker = async move {
            while let Some((request, to)) = sent_rx.recv().await {
                let tid = &request[12..16];
                let action = u32::from_be_bytes(*request[8..12].as_array().unwrap());
                let connect = |id: u64| {
                    let mut b = ACTION_CONNECT.to_be_bytes().to_vec();
                    b.extend_from_slice(tid);
                    b.extend_from_slice(&id.to_be_bytes());
                    b
                };
                for from in elsewhere {
                    let forged = if action == ACTION_CONNECT {
                        connect(99)
                    } else {
                        announce_reply(tid, &[forged_peer])
                    };
                    reply_tx.send((forged, from)).unwrap();
                }
                let reply = if action == ACTION_CONNECT {
                    connect(7)
                } else {
                    // The connection id the tracker gave, not a forged one.
                    assert_eq!(request[..8], 7u64.to_be_bytes());
                    announce_reply(tid, &[peer])
                };
                reply_tx.send((reply, to)).unwrap();
            }
        };
        let tracker = tokio::spawn(tracker);

        let r = client
            .announce(
                tracker_addr,
                AnnounceFields {
                    info_hash: Id20::new([1; 20]),
                    peer_id: Id20::new([2; 20]),
                    downloaded: 0,
                    left: 0,
                    uploaded: 0,
                    event: EVENT_NONE,
                    key: 0,
                    num_want: 7,
                    port: 6881,
                    url_data: String::new(),
                },
                crate::tracker::tracker_comms::RECEIVE_TIMEOUT,
            )
            .await
            .unwrap();
        assert_eq!(r.addrs, vec![peer]);
        token.cancel();
        drop(client);
        tracker.abort();
    }
}
