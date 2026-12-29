// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The proxy a browser reaches sites on I2P through: HTTP/1.1, requests that
//! name their whole URL, `http` to an I2P host, and a `CONNECT` to one, whose
//! bytes pass both ways unread. Every other host is refused before anything is
//! dialled or looked up, but for [`CHECK_HOST`], which the proxy answers
//! itself.
//! It neither binds nor dials: its host gives it a listener, says who may
//! use it, and opens each site's stream. Connections are accepted and ended
//! as the SOCKS5 front's are, and a site is asked as every HTTP host on I2P
//! is ([`super::http`]), within the same bounds.
//!
//! What would tell a site about the browser or its network is taken off a
//! request, as i2pd's proxy does. Bodies pass through as they come, either
//! way, and are never held whole. A stream that brought a site's whole answer
//! waits a while for the next request to it.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use hyper::body::{Body as _, Bytes, Frame, Incoming, SizeHint};
pub use hyper::header::HeaderValue;
use hyper::header::{self, HeaderMap, HeaderName};
use hyper::http::request::Parts;
use hyper::http::uri::{Authority, Scheme as UriScheme};
use hyper::rt::{Read as _, Write as _};
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper::{Method, Request, Response, StatusCode, Uri, Version};
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::Sleep;
use weaver_i2p_router::AcceptError;

use self::idle::Idle;
use super::http::{
    self, Answer, Connection, Framing, HEAD_CAP, HEADERS, HttpFault, Line, NoBody, Scheme, Target,
    Unanswered, exchange, host_header,
};
use super::is_i2p_name;
use crate::error::DialCause;
use crate::front::{self, Front};
use crate::hyper_io::{Io, Timer};
use crate::metrics::{self, BrowsingAnswer, BrowsingBytes, BrowsingRequest, BrowsingStream};
use crate::pipe::DialError;
use crate::{TunnelStream, metrics::record_browsing_refusal};

mod idle;

/// The most connections of browsers served at once, and requests asked
/// through [`Reach::fetch`] with them.
pub const CONNECTIONS: usize = 128;
/// The most streams to sites open at once: one for each of those, and those
/// that wait for a request.
pub const STREAMS: usize = CONNECTIONS + idle::MOST;
/// How many past them are told so at once.
const TURNED_AWAY: usize = 32;
/// The longest one of those is kept, for its answer to arrive.
const TURNED_AWAY_FOR: Duration = Duration::from_secs(1);
/// How long the listener rests when the host is out of sockets.
const ACCEPT_REST: Duration = Duration::from_secs(1);
/// How long a browser has to send a request's head on a connection, from
/// the connection's start or the answer before.
pub const HEAD_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a site's stream, or a browser that is written to, may go without
/// moving a byte. A tunnel's stream is a site's: with none either way for this
/// long, the tunnel ends.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(120);
/// How many times as long as the answer before the next one's first byte may
/// take on a stream that waited.
const FIRST_BYTE_TIMES: u32 = 4;
/// The least time it is given, however fast the one before came.
const FIRST_BYTE_LEAST: Duration = Duration::from_secs(3);
/// The most, however slow.
const FIRST_BYTE_MOST: Duration = Duration::from_secs(30);
/// The user agent every site is told, the one i2pd's proxy sends for all of
/// its users.
pub const USER_AGENT: &str = "MYOB/6.66 (AN/ON)";
/// The host that tells a page whether its browser uses the proxy: the proxy
/// answers it, and a name in `.invalid` is found nowhere else.
pub const CHECK_HOST: &str = "weaver-i2p-check.invalid";
/// What the proxy asks a browser to sign in to.
const CHALLENGE: &str = "Basic realm=\"Weaver I2P\"";

/// Whether a request may use the proxy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admission {
    Granted,
    /// It has no login, or a wrong one.
    LoginNeeded,
    /// Its address gave too many wrong logins.
    TooManyFailures,
    /// The host takes no other device, and answers it with this JSON.
    OtherDevicesOff(Bytes),
}

/// Who may use the proxy.
pub trait Gate: Send + Sync + 'static {
    /// Asked for every request, before anything else of it is looked at.
    /// `credentials` is the request's `Proxy-Authorization`.
    fn admit(&self, peer: SocketAddr, credentials: Option<&HeaderValue>) -> Admission;
}

/// Why a site had no stream.
#[derive(Debug)]
pub enum Unopened {
    /// The host has no route to I2P now.
    NoRoute,
    /// Its route opened none.
    Dial(DialError),
}

/// Opens streams to sites. It bounds each open itself.
#[async_trait]
pub trait Sites: Send + Sync + 'static {
    /// `host` is an I2P name.
    async fn open(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, Unopened>;
}

/// Why a request, or a connection, got no answer from a site.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    OtherDevice,
    Login,
    TooManyFailures,
    /// The most connections were being served.
    Full,
    /// What came was not a request within its bounds.
    Malformed,
    /// A request to the proxy itself: its target is no whole URL.
    NotProxied,
    /// A scheme other than `http`.
    Scheme,
    OffI2p,
    UnknownName,
    Unreachable,
    RouteDown,
    TimedOut,
    /// The site's answer broke off, or was not HTTP within its bounds.
    BadAnswer,
}

impl Refusal {
    pub const ALL: [Self; 13] = [
        Self::OtherDevice,
        Self::Login,
        Self::TooManyFailures,
        Self::Full,
        Self::Malformed,
        Self::NotProxied,
        Self::Scheme,
        Self::OffI2p,
        Self::UnknownName,
        Self::Unreachable,
        Self::RouteDown,
        Self::TimedOut,
        Self::BadAnswer,
    ];

    pub const fn status(self) -> StatusCode {
        match self {
            Self::OtherDevice | Self::NotProxied | Self::Scheme | Self::OffI2p => {
                StatusCode::FORBIDDEN
            }
            Self::Login => StatusCode::PROXY_AUTHENTICATION_REQUIRED,
            Self::TooManyFailures => StatusCode::TOO_MANY_REQUESTS,
            Self::Full | Self::RouteDown => StatusCode::SERVICE_UNAVAILABLE,
            Self::Malformed => StatusCode::BAD_REQUEST,
            Self::UnknownName | Self::Unreachable | Self::BadAnswer => StatusCode::BAD_GATEWAY,
            Self::TimedOut => StatusCode::GATEWAY_TIMEOUT,
        }
    }

    /// What the browser shows in the site's place.
    pub const fn text(self) -> &'static str {
        match self {
            Self::OtherDevice => "Other devices are not allowed to use this proxy.\n",
            Self::Login => "Sign in with the I2P browsing username and password.\n",
            Self::TooManyFailures => "Too many failed sign-ins. Try again in a minute.\n",
            Self::Full => "The I2P proxy is serving as many connections as it can.\n",
            Self::Malformed => "The request could not be read.\n",
            Self::NotProxied => "This port is a proxy for I2P sites.\n",
            Self::Scheme => "Only http:// addresses are carried on I2P.\n",
            Self::OffI2p => "This proxy reaches .i2p sites only.\n",
            Self::UnknownName => "No I2P site is known by this name.\n",
            Self::Unreachable => "The I2P site did not answer.\n",
            Self::RouteDown => "The I2P router is not ready.\n",
            Self::TimedOut => "The I2P site took too long to answer.\n",
            Self::BadAnswer => "The I2P site's answer could not be read.\n",
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OtherDevice => "other_device",
            Self::Login => "login",
            Self::TooManyFailures => "too_many_failures",
            Self::Full => "full",
            Self::Malformed => "malformed",
            Self::NotProxied => "not_proxied",
            Self::Scheme => "scheme",
            Self::OffI2p => "off_i2p",
            Self::UnknownName => "unknown_name",
            Self::Unreachable => "unreachable",
            Self::RouteDown => "route_down",
            Self::TimedOut => "timed_out",
            Self::BadAnswer => "bad_answer",
        }
    }
}

impl From<Unopened> for Refusal {
    fn from(unopened: Unopened) -> Self {
        match unopened {
            Unopened::NoRoute => Self::RouteDown,
            Unopened::Dial(error) => HttpFault::Open(error).into(),
        }
    }
}

impl From<HttpFault> for Refusal {
    fn from(fault: HttpFault) -> Self {
        match fault {
            HttpFault::Https | HttpFault::Scheme => Self::Scheme,
            HttpFault::NoHost => Self::NotProxied,
            HttpFault::OffI2p => Self::OffI2p,
            HttpFault::Request => Self::Malformed,
            HttpFault::Open(DialError::Timeout { .. }) => Self::TimedOut,
            HttpFault::Open(error) => match error.dial_cause() {
                Some(DialCause::Name(_)) => Self::UnknownName,
                Some(
                    DialCause::Refused
                    | DialCause::ChannelRefused(_)
                    | DialCause::Session(_)
                    | DialCause::DestinationSilent
                    | DialCause::ChannelSilent
                    | DialCause::TunnelSilent
                    | DialCause::ConnectSilent
                    | DialCause::Unaddressable
                    | DialCause::Unreachable
                    | DialCause::NoSocket
                    | DialCause::NoUsableAddress,
                ) => Self::Unreachable,
                None => Self::RouteDown,
            },
            HttpFault::Answer(
                Answer::Head
                | Answer::Incomplete
                | Answer::Closed
                | Answer::Encoding
                | Answer::Broken,
            )
            | HttpFault::Redirect(_) => Self::BadAnswer,
        }
    }
}

/// What all that browse share, who reach sites the same way: room for
/// [`CONNECTIONS`] at once, and the streams that wait for a request. Those
/// are closed with the last [`Reach`], and take none of the room.
#[derive(Clone)]
pub struct Slots {
    room: Arc<Semaphore>,
    idle: Arc<Mutex<Weak<Idle>>>,
}

impl Default for Slots {
    fn default() -> Self {
        Self {
            room: Arc::new(Semaphore::new(CONNECTIONS)),
            idle: Arc::default(),
        }
    }
}

impl Slots {
    // The streams that wait, those of every `Reach` there is now.
    fn idle(&self) -> Arc<Idle> {
        let mut shared = self.idle.lock();
        shared.upgrade().unwrap_or_else(|| {
            let idle = Arc::default();
            *shared = Arc::downgrade(&idle);
            idle
        })
    }
}

/// The one way a site is asked, whoever browses it.
#[derive(Clone)]
pub struct Reach {
    sites: Arc<dyn Sites>,
    slots: Slots,
    idle: Arc<Idle>,
}

impl Reach {
    pub fn new(sites: Arc<dyn Sites>, slots: Slots) -> Self {
        let idle = slots.idle();
        Self { sites, slots, idle }
    }

    /// Ask a site as the proxy does for a browser. The request names its
    /// whole URL, and who may make it is the caller's to have checked. It
    /// takes one of the slots until the answer's body is dropped.
    pub async fn fetch<B>(&self, request: Request<B>) -> Result<Response<SiteBody>, Refusal>
    where
        B: hyper::body::Body<Data = Bytes> + Send + Unpin + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let fetched = async {
            let slot = Arc::clone(&self.slots.room)
                .try_acquire_owned()
                .map_err(|_| Refusal::Full)?;
            let (head, body) = request.into_parts();
            match Asked::of(&head.method, &head.uri)? {
                Asked::Site(site) => self.ask(head, site, body, Some(slot)).await,
                // Neither is a page of a site.
                Asked::Check(_) | Asked::Tunnel { .. } => Err(Refusal::OffI2p),
            }
        }
        .await;
        if let Err(refusal) = &fetched {
            record_browsing_refusal(*refusal);
        }
        fetched
    }

    async fn ask<B>(
        &self,
        mut head: Parts,
        site: Site,
        body: B,
        slot: Option<OwnedSemaphorePermit>,
    ) -> Result<Response<SiteBody>, Refusal>
    where
        B: hyper::body::Body<Data = Bytes> + Send + Unpin + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        clean_request(&mut head.headers, &site)?;
        let Site { place, path } = site;
        let shares = matches!(head.method, Method::GET | Method::HEAD) && body.is_end_stream();
        let mut request = Request::new(NoBody);
        *request.method_mut() = head.method;
        *request.uri_mut() = path;
        *request.headers_mut() = head.headers;
        let (answer, carrier) = if shares {
            self.ask_shared(request, place).await?
        } else {
            let stream = self.open(&place.host, place.dialled()).await?;
            metrics::record_browsing_request(BrowsingRequest::Http);
            let request = request.map(|NoBody| Sent(body));
            let (answer, connection) = exchange(Stalls::both(stream), request, true)
                .await
                .map_err(|error| unanswered(&error))?;
            let carrier = Carrier::Once {
                _connection: connection,
            };
            (answer, carrier)
        };
        let mut answer = answer.map(|body| SiteBody {
            body,
            carrier,
            _slot: slot,
        });
        *answer.version_mut() = Version::default();
        answer.extensions_mut().clear();
        drop_hop_by_hop(answer.headers_mut());
        Ok(answer)
    }

    // Send a request that may be sent twice on a stream that waits, or on one
    // opened for it. Dropped at any point, it closes the stream it was on.
    async fn ask_shared(
        &self,
        request: Request<NoBody>,
        place: Place,
    ) -> Result<(Response<Incoming>, Carrier), Refusal> {
        let mut asked_before = false;
        if let Some(mut line) = self.idle.take(&place).await {
            metrics::record_browsing_stream(BrowsingStream::Reused);
            metrics::record_browsing_request(BrowsingRequest::Http);
            let limit = first_byte_limit(line.first_byte_took());
            let asked = tokio::time::Instant::now();
            match line.send_within(request.clone(), limit).await {
                Ok(answer) => {
                    metrics::record_browsing_answer(BrowsingAnswer::Reused, asked.elapsed());
                    return Ok(self.carried(answer, line, place));
                }
                // The stream was dead, and is closed here.
                Err(Unanswered::Failed) => {}
                Err(Unanswered::Silent) => {
                    metrics::record_browsing_stream(BrowsingStream::Silent);
                }
                Err(Unanswered::InAnswer(error)) => return Err(unanswered(&error)),
            }
            asked_before = true;
        }
        let opening = tokio::time::Instant::now();
        let stream = self.open(&place.host, place.dialled()).await?;
        if !asked_before {
            metrics::record_browsing_request(BrowsingRequest::Http);
        }
        let asked = async {
            let mut line = Line::open(Stalls::both(stream), true).await?;
            let answer = line.send(request).await?;
            Ok((answer, line))
        };
        let (answer, line) = asked
            .await
            .map_err(|error: hyper::Error| unanswered(&error))?;
        metrics::record_browsing_answer(BrowsingAnswer::Opened, opening.elapsed());
        Ok(self.carried(answer, line, place))
    }

    // `answer`, with what becomes of the stream it comes on.
    fn carried(
        &self,
        answer: Response<Incoming>,
        line: Line<NoBody>,
        place: Place,
    ) -> (Response<Incoming>, Carrier) {
        let carrier = match Afterwards::of(&answer) {
            Afterwards::Waits => Carrier::Shared {
                line,
                place,
                idle: Arc::downgrade(&self.idle),
            },
            Afterwards::SiteCloses | Afterwards::EndsTheBody | Afterwards::NoAnswer => {
                Carrier::Once {
                    _connection: line.into_connection(),
                }
            }
        };
        // One with no body has been read already.
        let carrier = if answer.body().is_end_stream() {
            carrier.read(BodyRead::Whole)
        } else {
            carrier
        };
        (answer, carrier)
    }

    async fn open(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, Refusal> {
        let stream = self.sites.open(host, port).await?;
        metrics::record_browsing_stream(BrowsingStream::Opened);
        Ok(stream)
    }
}

// How long a stream that waited has to bring the first byte of its next answer,
// from how long the one before took. It may be dead with no close ever come.
fn first_byte_limit(took: Option<Duration>) -> Duration {
    took.map_or(FIRST_BYTE_MOST, |took| {
        took.saturating_mul(FIRST_BYTE_TIMES)
            .clamp(FIRST_BYTE_LEAST, FIRST_BYTE_MOST)
    })
}

// What becomes of a stream once the answer on it was read, as the answer's
// head has it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Afterwards {
    // It waits for the site's next request.
    Waits,
    // The site said it closes it.
    SiteCloses,
    // Its close is what ends the body.
    EndsTheBody,
    // The head is of no final answer.
    NoAnswer,
}

impl Afterwards {
    fn of(answer: &Response<Incoming>) -> Self {
        if answer.status().is_informational() {
            return Self::NoAnswer;
        }
        let says = |option: &str| {
            connection_options(answer.headers()).any(|said| said.eq_ignore_ascii_case(option))
        };
        // HTTP before 1.1 closes unless it says otherwise.
        if says("close") || (answer.version() != Version::HTTP_11 && !says("keep-alive")) {
            return Self::SiteCloses;
        }
        // An answer with no body needs no framing.
        if answer.body().is_end_stream() {
            return Self::Waits;
        }
        match Framing::of(answer.headers()) {
            Framing::Length | Framing::Chunked => Self::Waits,
            Framing::Close => Self::EndsTheBody,
        }
    }
}

// How far an answer's body was read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BodyRead {
    Partly,
    // To the end its framing gives it.
    Whole,
    Failed,
}

// The stream an answer's body comes on.
enum Carrier {
    // Closed with the body.
    Once {
        _connection: Connection,
    },
    // Goes to `idle` once the body was read whole, and is closed with the
    // body before that.
    Shared {
        line: Line<NoBody>,
        place: Place,
        idle: Weak<Idle>,
    },
    // It went, to wait or closed.
    Gone,
}

impl Carrier {
    // The carrier once the body was read as far as `read`.
    fn read(self, read: BodyRead) -> Self {
        match (self, read) {
            (Self::Shared { line, place, idle }, BodyRead::Whole) => {
                if let Some(idle) = idle.upgrade() {
                    idle.put(place, line);
                }
                Self::Gone
            }
            (Self::Shared { .. }, BodyRead::Failed) => Self::Gone,
            (carrier @ Self::Shared { .. }, BodyRead::Partly) => carrier,
            (
                carrier @ (Self::Once { .. } | Self::Gone),
                BodyRead::Partly | BodyRead::Whole | BodyRead::Failed,
            ) => carrier,
        }
    }
}

/// The proxy its connections share.
pub struct Proxy {
    gate: Arc<dyn Gate>,
    reach: Reach,
}

// A connection counted open until it is dropped.
struct Open;

impl Open {
    fn new() -> Self {
        metrics::record_browsing_opened();
        Self
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        metrics::record_browsing_closed();
    }
}

#[async_trait]
impl Front for Proxy {
    const HELD: usize = CONNECTIONS + TURNED_AWAY;

    fn slots(&self) -> &Arc<Semaphore> {
        &self.reach.slots.room
    }

    async fn carry(self: Arc<Self>, stream: TcpStream, peer: SocketAddr) {
        // Requests and answers are small and waited for.
        stream.set_nodelay(true).ok();
        self.carry_on(stream, peer).await;
    }

    async fn turn_away(self: Arc<Self>, mut stream: TcpStream) {
        let refusal = Refusal::Full;
        record_browsing_refusal(refusal);
        let text = refusal.text();
        let answer = format!(
            "HTTP/1.1 {}\r\nContent-Type: text/plain; charset=utf-8\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{text}",
            refusal.status(),
            text.len(),
        );
        if stream.write_all(answer.as_bytes()).await.is_ok() && stream.shutdown().await.is_ok() {
            // A close with its request unread would take the answer back.
            tokio::time::timeout(TURNED_AWAY_FOR, async {
                let mut request = [0; 1024];
                while matches!(stream.read(&mut request).await, Ok(read) if read > 0) {}
            })
            .await
            .ok();
        }
    }

    fn accept_failed(&self, error: io::Error) -> Option<Duration> {
        match AcceptError::classify(error) {
            AcceptError::Again(_) => Some(Duration::ZERO),
            AcceptError::Transient(_) => Some(ACCEPT_REST),
            AcceptError::Final(error) => {
                tracing::warn!(%error, "the I2P browsing proxy stopped accepting");
                None
            }
            AcceptError::Route(_) => None,
        }
    }
}

impl Proxy {
    pub fn new(gate: Arc<dyn Gate>, reach: Reach) -> Arc<Self> {
        Arc::new(Self { gate, reach })
    }

    /// Serve browsers on `listener` until `shutdown` is notified or the
    /// listener dies. Its end, or its drop, ends every connection.
    pub async fn serve(self: Arc<Self>, listener: TcpListener, shutdown: Arc<Notify>) {
        front::serve(self, listener, shutdown).await;
    }

    async fn carry_on<S>(self: Arc<Self>, stream: S, peer: SocketAddr)
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let _open = Open::new();
        let tunnel = Arc::new(Mutex::new(None));
        let opened = Arc::clone(&tunnel);
        let service = hyper::service::service_fn(move |request| {
            let (proxy, opened) = (Arc::clone(&self), Arc::clone(&opened));
            async move { Ok::<_, std::convert::Infallible>(proxy.answer(request, peer, &opened).await) }
        });
        // Only a write that stalls ends a browser's connection: while a site
        // is waited for it is still, and rightly.
        let io = Io::new(Stalls::writes(stream), Arc::default());
        let served = hyper::server::conn::http1::Builder::new()
            .timer(Timer)
            .header_read_timeout(HEAD_TIMEOUT)
            .max_buf_size(HEAD_CAP)
            .max_headers(HEADERS)
            .serve_connection(io, service)
            .with_upgrades()
            .await;
        if let Err(error) = served
            && error.is_parse()
        {
            record_browsing_refusal(Refusal::Malformed);
        }
        // Carried here, in the connection's own task: the tunnel keeps its slot
        // for as long as it lasts, and ends when the front ends the task.
        let tunnel = tunnel.lock().take();
        if let Some(tunnel) = tunnel {
            tunnel.carry().await;
        }
    }

    // A `CONNECT` that is granted leaves its tunnel in `opened`.
    async fn answer(
        &self,
        request: Request<Incoming>,
        peer: SocketAddr,
        opened: &Mutex<Option<Tunnel>>,
    ) -> Response<Body> {
        match self.forward(request, peer, opened).await {
            Ok(answer) => answer,
            Err(Refused { refusal, json }) => {
                record_browsing_refusal(refusal);
                refused(refusal, json)
            }
        }
    }

    async fn forward(
        &self,
        mut request: Request<Incoming>,
        peer: SocketAddr,
        opened: &Mutex<Option<Tunnel>>,
    ) -> Result<Response<Body>, Refused> {
        let credentials = request.headers().get(header::PROXY_AUTHORIZATION);
        match self.gate.admit(peer, credentials) {
            Admission::Granted => {}
            Admission::LoginNeeded => return Err(Refusal::Login.into()),
            Admission::TooManyFailures => return Err(Refusal::TooManyFailures.into()),
            Admission::OtherDevicesOff(json) => {
                return Err(Refused {
                    refusal: Refusal::OtherDevice,
                    json: Some(json),
                });
            }
        }
        let site = match Asked::of(request.method(), request.uri())? {
            Asked::Site(site) => site,
            Asked::Check(check) => return Ok(checked(check)),
            Asked::Tunnel { host, port } => {
                let site = self.reach.open(&host, port).await?;
                metrics::record_browsing_request(BrowsingRequest::Tunnel);
                *opened.lock() = Some(Tunnel {
                    browser: hyper::upgrade::on(&mut request),
                    site,
                });
                return Ok(Response::new(Body::Text(None)));
            }
        };
        let (head, body) = request.into_parts();
        // Its connection has a slot already.
        let answer = self.reach.ask(head, site, body, None).await?;
        Ok(answer.map(Body::Site))
    }
}

// A refusal, and the host's own answer where it has one.
struct Refused {
    refusal: Refusal,
    json: Option<Bytes>,
}

impl From<Refusal> for Refused {
    fn from(refusal: Refusal) -> Self {
        Self {
            refusal,
            json: None,
        }
    }
}

fn refused(refusal: Refusal, json: Option<Bytes>) -> Response<Body> {
    let (kind, text) = match json {
        Some(json) => ("application/json", json),
        None => (
            "text/plain; charset=utf-8",
            Bytes::from_static(refusal.text().as_bytes()),
        ),
    };
    let mut answer = Response::new(Body::Text(Some(text)));
    *answer.status_mut() = refusal.status();
    let headers = answer.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(kind));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if refusal == Refusal::Login {
        headers.insert(
            header::PROXY_AUTHENTICATE,
            HeaderValue::from_static(CHALLENGE),
        );
    }
    answer
}

// The answer of `CHECK_HOST`, which a page of any address may read. It says
// nothing but that the request came this way.
fn checked(check: Check) -> Response<Body> {
    let mut answer = Response::new(Body::Text(None));
    *answer.status_mut() = StatusCode::NO_CONTENT;
    let headers = answer.headers_mut();
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(ALLOW_PRIVATE_NETWORK, HeaderValue::from_static("true"));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    match check {
        Check::Asked => {}
        Check::Preflight => {
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_METHODS,
                HeaderValue::from_static("GET, HEAD"),
            );
        }
    }
    answer
}

// Why a stream that was opened gave no answer.
fn unanswered(error: &hyper::Error) -> Refusal {
    let mut cause = std::error::Error::source(error);
    while let Some(error) = cause {
        if let Some(error) = error.downcast_ref::<io::Error>()
            && error.kind() == io::ErrorKind::TimedOut
        {
            return Refusal::TimedOut;
        }
        cause = error.source();
    }
    HttpFault::Answer(Answer::of(error)).into()
}

// What a request is for.
enum Asked {
    Site(Site),
    // `CHECK_HOST`, which is no site.
    Check(Check),
    // A `CONNECT` to an I2P name.
    Tunnel { host: String, port: u16 },
}

enum Check {
    Asked,
    // What a browser may ask before it does.
    Preflight,
}

// The site a request is for, and what it is asked.
struct Site {
    place: Place,
    path: Uri,
}

// Where a site is.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Place {
    host: String,
    // The port its URL names, when it is not HTTP's own.
    port: Option<u16>,
}

impl Asked {
    fn of(method: &Method, uri: &Uri) -> Result<Self, Refusal> {
        if method == Method::CONNECT {
            return Self::tunnel(uri);
        }
        let (Some(scheme), Some(authority)) = (uri.scheme_str(), uri.authority()) else {
            return Err(Refusal::NotProxied);
        };
        let place = Place::of(authority);
        let scheme = Scheme::of(scheme);
        if scheme == Scheme::Http && place.host == CHECK_HOST {
            match *method {
                Method::GET | Method::HEAD => return Ok(Self::Check(Check::Asked)),
                Method::OPTIONS => return Ok(Self::Check(Check::Preflight)),
                // Refused below, as any host off I2P is.
                _ => {}
            }
        }
        http::peer_of(&Target {
            scheme,
            host: Some(&place.host),
            port: place.port,
            path: uri.path(),
            query: uri.query(),
        })?;
        let path = match uri.path_and_query() {
            Some(path) => Uri::from(path.clone()),
            None => Uri::from_static("/"),
        };
        Ok(Self::Site(Site { place, path }))
    }

    // A `CONNECT`'s target is a host and a port, and nothing else.
    fn tunnel(uri: &Uri) -> Result<Self, Refusal> {
        let (None, None, Some(authority)) = (uri.scheme(), uri.path_and_query(), uri.authority())
        else {
            return Err(Refusal::Malformed);
        };
        let Some(port) = authority.port_u16().filter(|port| *port != 0) else {
            return Err(Refusal::Malformed);
        };
        if authority.host().is_empty() || authority.as_str().contains('@') {
            return Err(Refusal::Malformed);
        }
        let Place { host, port: _ } = Place::of(authority);
        if !is_i2p_name(&host) {
            return Err(Refusal::OffI2p);
        }
        Ok(Self::Tunnel { host, port })
    }
}

impl Site {
    fn target(&self) -> Target<'_> {
        Target {
            scheme: Scheme::Http,
            host: Some(&self.place.host),
            port: self.place.port,
            path: self.path.path(),
            query: self.path.query(),
        }
    }
}

impl Place {
    // The host and port of an authority however it is written: in lower case,
    // with no trailing dot, and no port where it is HTTP's own.
    fn of(authority: &Authority) -> Self {
        let host = authority.host().to_ascii_lowercase();
        Self {
            host: host.trim_suffix('.').to_owned(),
            port: authority.port_u16().filter(|port| *port != http::PORT),
        }
    }

    // The port its streams are opened to.
    fn dialled(&self) -> u16 {
        self.port.unwrap_or(http::PORT)
    }
}

const ALLOW_PRIVATE_NETWORK: HeaderName =
    HeaderName::from_static("access-control-allow-private-network");
const FORWARDED: HeaderName = HeaderName::from_static("forwarded");
const KEEP_ALIVE: HeaderName = HeaderName::from_static("keep-alive");
const PROXY_CONNECTION: HeaderName = HeaderName::from_static("proxy-connection");

// Take off what tells a site about the browser, its network or the proxy.
fn clean_request(headers: &mut HeaderMap, site: &Site) -> Result<(), Refusal> {
    drop_hop_by_hop(headers);
    drop_named(headers, |name| {
        name.starts_with("proxy-") || name.starts_with("x-forwarded-")
    });
    for name in [header::VIA, header::FROM, FORWARDED] {
        headers.remove(name);
    }
    let same_site = {
        let mut given = headers.get_all(header::REFERER).iter();
        match (given.next(), given.next()) {
            (Some(referer), None) => Uri::try_from(referer.as_bytes()).is_ok_and(|referer| {
                referer.scheme() == Some(&UriScheme::HTTP)
                    && referer.authority().map(Place::of).as_ref() == Some(&site.place)
            }),
            (None, _) | (Some(_), Some(_)) => false,
        }
    };
    if !same_site {
        headers.remove(header::REFERER);
    }
    headers.insert(header::USER_AGENT, HeaderValue::from_static(USER_AGENT));
    // The stream may carry the site's next request too.
    headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
    // The URL names the site; a `Host` that differs is not believed.
    headers.insert(header::HOST, host_header(&site.target())?);
    Ok(())
}

// What the `Connection` headers name, in turn.
fn connection_options(headers: &HeaderMap) -> impl Iterator<Item = &str> {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
}

// Take off what is between one hop and the next: the headers that are always
// so, and those `Connection` names. Each side frames its own message.
fn drop_hop_by_hop(headers: &mut HeaderMap) {
    let named: Vec<HeaderName> = connection_options(headers)
        .filter_map(|name| name.parse().ok())
        // These say what the message is, and are not a hop's to take off.
        .filter(|name| !matches!(*name, header::HOST | header::CONTENT_LENGTH))
        .collect();
    for name in named {
        headers.remove(name);
    }
    for name in [
        header::CONNECTION,
        KEEP_ALIVE,
        PROXY_CONNECTION,
        header::PROXY_AUTHENTICATE,
        header::PROXY_AUTHORIZATION,
        header::TE,
        header::TRAILER,
        header::TRANSFER_ENCODING,
        header::UPGRADE,
    ] {
        headers.remove(name);
    }
}

fn drop_named(headers: &mut HeaderMap, drops: impl Fn(&str) -> bool) {
    let named: Vec<HeaderName> = headers
        .keys()
        .filter(|name| drops(name.as_str()))
        .cloned()
        .collect();
    for name in named {
        headers.remove(name);
    }
}

fn counted<E>(
    polled: Poll<Option<Result<Frame<Bytes>, E>>>,
    way: BrowsingBytes,
) -> Poll<Option<Result<Frame<Bytes>, E>>> {
    if let Poll::Ready(Some(Ok(frame))) = &polled
        && let Some(data) = frame.data_ref()
    {
        metrics::record_browsing_bytes(way, data.len() as u64);
    }
    polled
}

// What a site is sent, passed on as it comes and counted.
struct Sent<B>(B);

impl<B: hyper::body::Body<Data = Bytes> + Unpin> hyper::body::Body for Sent<B> {
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, B::Error>>> {
        counted(Pin::new(&mut self.0).poll_frame(cx), BrowsingBytes::Sent)
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.0.size_hint()
    }
}

/// What a site answers, passed on as it comes and counted. Its stream is
/// kept as long as the body is read, and may wait for another request once it
/// was read to its end. A body dropped before that closes it.
pub struct SiteBody {
    body: Incoming,
    carrier: Carrier,
    _slot: Option<OwnedSemaphorePermit>,
}

impl hyper::body::Body for SiteBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        let polled = Pin::new(&mut self.body).poll_frame(cx);
        let read = match &polled {
            Poll::Pending => BodyRead::Partly,
            Poll::Ready(None) => BodyRead::Whole,
            Poll::Ready(Some(Err(_))) => BodyRead::Failed,
            // A body of a known length is not asked for its end.
            Poll::Ready(Some(Ok(_))) if self.body.is_end_stream() => BodyRead::Whole,
            Poll::Ready(Some(Ok(_))) => BodyRead::Partly,
        };
        let carrier = std::mem::replace(&mut self.carrier, Carrier::Gone);
        self.carrier = carrier.read(read);
        counted(polled, BrowsingBytes::Received)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

// A `CONNECT` that was granted: the browser's connection, once its answer is
// sent, and the site's stream.
struct Tunnel {
    browser: OnUpgrade,
    site: Box<dyn TunnelStream>,
}

impl Tunnel {
    // Pass bytes both ways until either side ends or fails, or none moves for
    // `IDLE_TIMEOUT`. The browser has its answer, so there is nobody left to
    // tell why.
    async fn carry(self) {
        let Ok(browser) = self.browser.await else {
            return;
        };
        let (mut from_browser, mut to_browser) = tokio::io::split(Browser(browser));
        let (mut from_site, mut to_site) = tokio::io::split(Stalls::both(self.site));
        // The side that did not end is told of the end, once it has every byte.
        let sent = async {
            tokio::io::copy(&mut from_browser, &mut to_site).await?;
            to_site.shutdown().await
        };
        let received = async {
            tokio::io::copy(&mut from_site, &mut to_browser).await?;
            to_browser.shutdown().await
        };
        tokio::select! {
            _ = sent => {}
            _ = received => {}
        }
    }
}

// The browser's side of a tunnel, counted as bodies are.
struct Browser(Upgraded);

impl AsyncRead for Browser {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let read = {
            let mut room = hyper::rt::ReadBuf::new(buf.initialize_unfilled());
            std::task::ready!(Pin::new(&mut self.0).poll_read(cx, room.unfilled()))?;
            room.filled().len()
        };
        buf.advance(read);
        metrics::record_browsing_bytes(BrowsingBytes::Sent, read as u64);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Browser {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.0).poll_write(cx, buf);
        if let Poll::Ready(Ok(wrote)) = &polled {
            metrics::record_browsing_bytes(BrowsingBytes::Received, *wrote as u64);
        }
        polled
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

// The body of an answer to a browser.
enum Body {
    // The proxy's own words.
    Text(Option<Bytes>),
    Site(SiteBody),
}

impl hyper::body::Body for Body {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        match self.get_mut() {
            Self::Text(text) => Poll::Ready(text.take().map(|text| Ok(Frame::data(text)))),
            Self::Site(body) => Pin::new(body).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Text(text) => text.is_none(),
            Self::Site(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Text(text) => {
                SizeHint::with_exact(text.as_ref().map_or(0, |text| text.len() as u64))
            }
            Self::Site(body) => body.size_hint(),
        }
    }
}

// A stream that fails with `TimedOut` once it was waited on for
// `IDLE_TIMEOUT` with no byte moved either way.
struct Stalls<S> {
    stream: S,
    // Whether a read that waits is waited on, or only a write.
    reads: bool,
    // Whether a read is waited on now.
    reading: bool,
    waiting: Option<Pin<Box<Sleep>>>,
}

impl<S> Stalls<S> {
    fn both(stream: S) -> Self {
        Self {
            stream,
            reads: true,
            reading: false,
            waiting: None,
        }
    }

    fn writes(stream: S) -> Self {
        Self {
            stream,
            reads: false,
            reading: false,
            waiting: None,
        }
    }

    fn waited<T>(
        &mut self,
        polled: Poll<io::Result<T>>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<T>> {
        if polled.is_ready() {
            // A read still waited on has its time anew: nobody asks for it
            // again before a byte comes, so its timer is set here.
            match &mut self.waiting {
                Some(waiting) if self.reading => {
                    waiting
                        .as_mut()
                        .reset(tokio::time::Instant::now() + IDLE_TIMEOUT);
                    let _ = waiting.as_mut().poll(cx);
                }
                _ => self.waiting = None,
            }
            return polled;
        }
        let waiting = self
            .waiting
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(IDLE_TIMEOUT)));
        waiting
            .as_mut()
            .poll(cx)
            .map(|()| Err(io::ErrorKind::TimedOut.into()))
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Stalls<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        let polled = Pin::new(&mut this.stream).poll_read(cx, buf);
        if this.reads {
            this.reading = polled.is_pending();
            this.waited(polled, cx)
        } else {
            polled
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Stalls<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        let polled = Pin::new(&mut this.stream).poll_write(cx, buf);
        this.waited(polled, cx)
    }

    // Nothing to flush is no byte moved: a flush that is done leaves a read
    // waited on as long as it was.
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        match Pin::new(&mut this.stream).poll_flush(cx) {
            Poll::Ready(flushed) => Poll::Ready(flushed),
            Poll::Pending => this.waited(Poll::Pending, cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        match Pin::new(&mut this.stream).poll_shutdown(cx) {
            Poll::Ready(shut) => Poll::Ready(shut),
            Poll::Pending => this.waited(Poll::Pending, cx),
        }
    }
}

#[cfg(test)]
mod tests;
