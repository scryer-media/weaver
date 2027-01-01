// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! HTTP/1.1 to a host on I2P, on one stream the route's I2P leg opens for
//! the request: one connection a request, kept by no pool. The host is the
//! router's to find, by its name or the hash a `.b32.i2p` name spells;
//! nothing here looks a name up or dials. Only plain `http` is carried.
//!
//! The request goes out as the route's HTTP client would write it: the
//! caller's headers in their order, then `accept: */*`, then the encodings
//! the client reads when the caller names none and asks for no range,
//! then `host` when the caller sets none, then `connection: close` when
//! the caller sets no `connection`, as i2psnark's GET says it
//! (I2PSocketEepGet.java:257-260): the stream carries the one request. It
//! is opened to the URL's port, or 80 when it names none, as i2psnark's is
//! (I2PSocketEepGet.java:142-144, 201). An answer in one of those
//! encodings is handed on as it came, for the caller to decode by its
//! [`Reply::encoding`]. The answer's head is bounded before it is parsed:
//! [`HEAD_CAP`] bytes and [`HEADERS`] headers. How far a GET got is kept
//! in its [`Progress`], so one that ends short of its answer, by a
//! fault or by its caller's bound, is told by the part it ended in
//! ([`I2pGetEnd`]).

use std::future::poll_fn;
use std::io;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use hyper::body::{Body as _, Bytes, Frame, Incoming, SizeHint};
use hyper::client::conn::http1;
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::{Request, Response, StatusCode, Uri};
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::Instant;

use super::session::{Caller, Fault, FirstBytes, Unreached};
use super::{I2pLeg, Peer, hash_of_b32_host, is_i2p_name};
use crate::hyper_io::Io;
use crate::pipe::{DialError, DialedStream};

/// The most bytes of an answer's head read before it is refused.
pub const HEAD_CAP: usize = 16 * 1024;
/// The most headers an answer may carry.
pub const HEADERS: usize = 64;
/// What the route's client asks for when the caller names no encoding.
const ENCODINGS: &str = "zstd,gzip,deflate,br";
/// The port a stream is opened to when the URL names none: HTTP's
/// (I2PSocketEepGet.java:142-144).
pub(super) const PORT: u16 = 80;

/// Why a GET on I2P had no answer.
#[derive(Debug, thiserror::Error)]
pub enum HttpFault {
    /// An `https` URL: I2P carries plain HTTP alone.
    #[error("https is not carried on I2P")]
    Https,
    /// A scheme that is not HTTP.
    #[error("not an HTTP URL")]
    Scheme,
    /// A URL with no host.
    #[error("the URL has no host")]
    NoHost,
    /// A host off I2P: a route that exits on I2P reaches I2P hosts alone.
    #[error("the host is not on I2P, and the route reaches I2P alone")]
    OffI2p,
    /// The leg opened no stream to the host.
    #[error("no stream to the I2P host: {0}")]
    Open(#[source] DialError),
    /// The request could not be written.
    #[error("the request cannot be written")]
    Request,
    /// The answer was not HTTP that is read.
    #[error("the I2P host's answer: {0}")]
    Answer(Answer),
    /// A redirect left I2P, or went past the most followed.
    #[error("the I2P host's redirect: {0}")]
    Redirect(Redirected),
}

impl HttpFault {
    /// The cause the router gave, when the stream was not opened for one.
    pub fn router(&self) -> Option<Fault> {
        match self {
            Self::Open(DialError::I2p(fault)) => Some(*fault),
            Self::Https
            | Self::Scheme
            | Self::NoHost
            | Self::OffI2p
            | Self::Open(_)
            | Self::Request
            | Self::Answer(_)
            | Self::Redirect(_) => None,
        }
    }
}

/// What was wrong with an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Answer {
    /// Its head is not an HTTP/1.1 head within [`HEAD_CAP`] bytes and
    /// [`HEADERS`] headers.
    #[error("its head is too large or not HTTP")]
    Head,
    /// The stream ended before the answer did.
    #[error("it ended early")]
    Incomplete,
    /// The stream was closed before an answer began.
    #[error("the stream closed")]
    Closed,
    /// Its body is not in the encoding it names.
    #[error("its body is not in its encoding")]
    Encoding,
    /// The connection failed in a way hyper does not name.
    #[error("the connection failed")]
    Broken,
}

impl Answer {
    pub(super) fn of(error: &hyper::Error) -> Self {
        if error.is_parse() || error.is_parse_status() {
            Self::Head
        } else if error.is_incomplete_message() {
            Self::Incomplete
        } else if error.is_closed() || error.is_canceled() {
            Self::Closed
        } else {
            Self::Broken
        }
    }
}

/// How a redirect failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Redirected {
    /// It named no location that reads as a URL.
    #[error("it names no location")]
    NoLocation,
    /// It pointed off I2P.
    #[error("it points off I2P")]
    OffI2p,
    /// It was one more than are followed.
    #[error("too many redirects")]
    TooMany,
}

/// The part of a GET on I2P under way when it ended short of its answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum I2pPhase {
    /// The router's open, not yet answered: it looks the host's lease set
    /// up and opens the stream in one call, and does not say which of the
    /// two is under way.
    #[default]
    Opening,
    /// The lookup of the host's lease set, as the router answered.
    Lookup,
    /// The stream's open, the lease set found, as the router answered.
    Open,
    /// The request's write, the stream open.
    Send,
    /// The answer's head, the request sent.
    Head,
    /// The answer's body, its head read.
    Body(Framed),
}

impl I2pPhase {
    /// The part of an open the router's `fault` ended it in.
    const fn of_router(fault: Fault) -> Self {
        match fault {
            Fault::Unreached(
                Unreached::NotFound
                | Unreached::NoReply
                | Unreached::Refused(_)
                | Unreached::NoTunnels
                | Unreached::Recently(_),
            )
            | Fault::Name(_) => Self::Lookup,
            Fault::Unreached(Unreached::Unanswered | Unreached::Session) => Self::Open,
            Fault::NotReady
            | Fault::NoSession(_)
            | Fault::Lost(_)
            | Fault::Busy(_)
            | Fault::Settings
            | Fault::Random
            | Fault::Unsupported(_)
            | Fault::DatagramTooLarge { .. }
            | Fault::Router(_) => Self::Opening,
        }
    }
}

impl std::fmt::Display for I2pPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Opening => f.write_str("the stream's open"),
            Self::Lookup => f.write_str("the lookup"),
            Self::Open => f.write_str("the stream's open, the host found"),
            Self::Send => f.write_str("the request's write"),
            Self::Head => f.write_str("the answer's head"),
            Self::Body(framed) => write!(
                f,
                "the answer's body, after a {} head with {}",
                framed.status, framed.framing
            ),
        }
    }
}

/// What an answer's head said of its body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Framed {
    /// The status code it gave.
    pub status: u16,
    pub framing: Framing,
}

/// How an answer's head says its body ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Framing {
    /// At the length its `Content-Length` gives.
    Length,
    /// At its last chunk: a `Transfer-Encoding` that ends in `chunked`.
    Chunked,
    /// When the stream closes: it names neither.
    Close,
}

impl Framing {
    /// How `headers` frame the body, as RFC 9112 6.3 reads them: a
    /// transfer coding that ends in `chunked` ahead of any length.
    pub(super) fn of(headers: &HeaderMap) -> Self {
        let chunked = headers
            .get_all(header::TRANSFER_ENCODING)
            .iter()
            .next_back()
            .and_then(|coding| coding.to_str().ok())
            .and_then(|coding| coding.rsplit(',').next())
            .is_some_and(|last| last.trim().eq_ignore_ascii_case("chunked"));
        if chunked {
            Self::Chunked
        } else if headers.contains_key(header::CONTENT_LENGTH) {
            Self::Length
        } else {
            Self::Close
        }
    }
}

impl std::fmt::Display for Framing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Length => "a length",
            Self::Chunked => "chunks",
            Self::Close => "no length",
        })
    }
}

/// Why a GET on I2P ended short of its answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum I2pEndCause {
    /// The bound its caller gave the part ran out.
    RanOut,
    /// The router opened no stream, for this cause.
    Router(Fault),
    /// The route below the router opened no stream.
    Route,
    /// The answer, or the stream it came on, failed.
    Answer(Answer),
}

/// A GET on I2P that ended short of its answer: the part under way, and
/// why.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the GET on I2P ended in {phase}")]
pub struct I2pGetEnd {
    pub phase: I2pPhase,
    pub cause: I2pEndCause,
}

impl I2pGetEnd {
    /// The end `fault` made of the GET `progress` follows; None for a fault
    /// that came before the router was asked.
    pub fn of(progress: &Progress, fault: &HttpFault) -> Option<Self> {
        let (phase, cause) = match fault {
            HttpFault::Open(DialError::I2p(fault)) => {
                (I2pPhase::of_router(*fault), I2pEndCause::Router(*fault))
            }
            HttpFault::Open(_) => (I2pPhase::Opening, I2pEndCause::Route),
            HttpFault::Answer(answer) => (progress.phase(), I2pEndCause::Answer(*answer)),
            HttpFault::Https
            | HttpFault::Scheme
            | HttpFault::NoHost
            | HttpFault::OffI2p
            | HttpFault::Request
            | HttpFault::Redirect(_) => return None,
        };
        Some(Self { phase, cause })
    }

    /// The end of the GET `progress` follows once its caller's bound ran
    /// out.
    pub fn ran_out(progress: &Progress) -> Self {
        Self {
            phase: progress.phase(),
            cause: I2pEndCause::RanOut,
        }
    }
}

/// When the connection one request rides was opened: here a GET's stream, or
/// another connection whose opener stamps it.
#[derive(Clone, Debug, Default)]
pub struct Opened(Arc<parking_lot::Mutex<Option<tokio::time::Instant>>>);

impl Opened {
    /// When the connection was opened; None until it is.
    pub fn at(&self) -> Option<tokio::time::Instant> {
        *self.0.lock()
    }

    /// Stamps the connection open now.
    pub fn stamp(&self) {
        *self.0.lock() = Some(tokio::time::Instant::now());
    }
}

/// How far a GET on I2P has got, shared with its caller, which bounds it:
/// when the stream opened, and the part under way.
#[derive(Clone, Debug, Default)]
pub struct Progress {
    opened: Opened,
    phase: Arc<parking_lot::Mutex<I2pPhase>>,
}

impl Progress {
    /// When the stream opened.
    pub fn opened(&self) -> &Opened {
        &self.opened
    }

    /// The part under way.
    pub fn phase(&self) -> I2pPhase {
        *self.phase.lock()
    }

    fn enter(&self, phase: I2pPhase) {
        *self.phase.lock() = phase;
    }
}

/// The scheme of a URL a GET is asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scheme {
    Http,
    Https,
    /// Any scheme that is not HTTP.
    Other,
}

impl Scheme {
    /// The scheme a URL's `scheme` names, in lower case as a parsed URL
    /// gives it.
    pub fn of(scheme: &str) -> Self {
        match scheme {
            "http" => Self::Http,
            "https" => Self::Https,
            _ => Self::Other,
        }
    }
}

/// What a GET asks for, as the parts of its parsed URL.
#[derive(Clone, Copy, Debug)]
pub struct Target<'a> {
    pub scheme: Scheme,
    pub host: Option<&'a str>,
    /// The port the URL names, when it is not its scheme's own.
    pub port: Option<u16>,
    pub path: &'a str,
    pub query: Option<&'a str>,
}

/// The far end a URL on I2P names: the hash a `.b32.i2p` name spells, or
/// the name for the router to look up. None off I2P.
pub(super) fn peer_of<'a>(target: &Target<'a>) -> Result<Peer<'a>, HttpFault> {
    match target.scheme {
        Scheme::Http => {}
        Scheme::Https => return Err(HttpFault::Https),
        Scheme::Other => return Err(HttpFault::Scheme),
    }
    let host = target.host.ok_or(HttpFault::NoHost)?;
    if !is_i2p_name(host) {
        return Err(HttpFault::OffI2p);
    }
    Ok(match hash_of_b32_host(host) {
        Some(hash) => Peer::Hash(hash),
        None => Peer::Name(host),
    })
}

/// A GET of `target` on `leg` for `caller`, with `headers` in their order;
/// `title_case` writes each header name with its words capitalised.
/// `progress` follows it, its stream stamped open when it is. The answer
/// once its head is read.
pub async fn get(
    leg: &dyn I2pLeg,
    target: Target<'_>,
    mut headers: HeaderMap,
    title_case: bool,
    progress: Option<&Progress>,
    caller: Caller,
) -> Result<Reply, HttpFault> {
    let peer = peer_of(&target)?;
    let uri = match target.query {
        Some(query) => format!("{}?{query}", target.path),
        None => target.path.to_owned(),
    };
    let uri = Uri::try_from(uri).map_err(|_| HttpFault::Request)?;
    complete(&mut headers, &target)?;
    let decode = headers.get(header::ACCEPT_ENCODING) == Some(&HeaderValue::from_static(ENCODINGS));
    let dialed = leg
        .open(peer, target.port.unwrap_or(PORT), caller, FirstBytes::NONE)
        .await
        .map_err(HttpFault::Open)?;
    if let Some(progress) = progress {
        progress.opened.stamp();
        progress.enter(I2pPhase::Send);
    }
    let stream = Sending {
        stream: dialed.stream,
        progress: progress.cloned(),
        wrote: false,
    };
    let mut request = Request::get(uri)
        .body(NoBody)
        .map_err(|_| HttpFault::Request)?;
    *request.headers_mut() = headers;
    let (response, connection) = exchange(stream, request, title_case)
        .await
        .map_err(|error| HttpFault::Answer(Answer::of(&error)))?;
    let (mut head, body) = response.into_parts();
    if let Some(progress) = progress {
        progress.enter(I2pPhase::Body(Framed {
            status: head.status.as_u16(),
            framing: Framing::of(&head.headers),
        }));
    }
    let encoding = decode
        .then(|| Encoding::of(head.headers.get(header::CONTENT_ENCODING)))
        .flatten();
    if encoding.is_some() {
        head.headers.remove(header::CONTENT_ENCODING);
        head.headers.remove(header::CONTENT_LENGTH);
    }
    Ok(Reply {
        status: head.status,
        headers: head.headers,
        encoding,
        body: Body(body),
        connection,
    })
}

/// Send `request` on `stream`, a connection of its own, and read its answer's
/// head, bounded as [`HEAD_CAP`] and [`HEADERS`] say. The body comes as long
/// as the connection is kept.
pub(super) async fn exchange<S, B>(
    stream: S,
    request: Request<B>,
    title_case: bool,
) -> Result<(Response<Incoming>, Connection), hyper::Error>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    B: hyper::body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let mut line = Line::open(stream, title_case).await?;
    let answer = line.send(request).await?;
    Ok((answer, line.into_connection()))
}

/// A stream to a host that carries requests one after another, each once the
/// answer before it was read to its end. Its drop closes the stream.
pub(super) struct Line<B> {
    requests: http1::SendRequest<B>,
    // The bytes that came on the stream.
    read: Arc<AtomicUsize>,
    first: Arc<Mutex<FirstByte>>,
    connection: Connection,
}

/// Why a request that was given a time to be answered in had no answer's
/// head.
#[derive(Debug)]
pub(super) enum Unanswered {
    /// The stream failed before a byte of the answer came.
    Failed,
    /// No byte of it came in that time.
    Silent,
    /// It began, and broke off or was not HTTP.
    InAnswer(hyper::Error),
}

impl<B> Line<B>
where
    B: hyper::body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    /// Speak HTTP on `stream`, as [`exchange`] does.
    pub(super) async fn open<S>(stream: S, title_case: bool) -> Result<Self, hyper::Error>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let read = Arc::<AtomicUsize>::default();
        let first = Arc::<Mutex<FirstByte>>::default();
        let stream = Timed {
            stream,
            first: Arc::clone(&first),
        };
        let (requests, connection) = http1::Builder::new()
            .title_case_headers(title_case)
            .max_buf_size(HEAD_CAP)
            .max_headers(HEADERS)
            .handshake(Io::new(stream, Arc::clone(&read)))
            .await?;
        let connection = Connection(tokio::spawn(async move {
            let _ = connection.await;
        }));
        Ok(Self {
            requests,
            read,
            first,
            connection,
        })
    }

    /// Send `request`, and read its answer's head.
    pub(super) async fn send(
        &mut self,
        request: Request<B>,
    ) -> Result<Response<Incoming>, hyper::Error> {
        *self.first.lock() = FirstByte::Awaited {
            asked: Instant::now(),
        };
        self.requests.send_request(request).await
    }

    /// Send `request` as [`Self::send`] does, its answer's first byte due
    /// within `limit`. Once a byte came, the stream's own limits alone hold.
    /// After an error, or dropped before its end, the stream is to be closed.
    pub(super) async fn send_within(
        &mut self,
        request: Request<B>,
        limit: Duration,
    ) -> Result<Response<Incoming>, Unanswered> {
        let read = Arc::clone(&self.read);
        let before = read.load(Ordering::Relaxed);
        let nothing_came = || read.load(Ordering::Relaxed) == before;
        let mut sent = pin!(self.send(request));
        // The send races the limit. The limit holds nothing, so its drop loses
        // nothing. The send is dropped only on the return below, where no byte
        // came: hyper then closes the stream, as does the drop of this `Line`,
        // which its caller gives up on `Silent`. A stream with half a request
        // on it never goes back to wait.
        let answer = match tokio::time::timeout(limit, sent.as_mut()).await {
            Ok(answer) => answer,
            Err(_) if nothing_came() => return Err(Unanswered::Silent),
            Err(_) => sent.await,
        };
        answer.map_err(|error| {
            if nothing_came() {
                Unanswered::Failed
            } else {
                Unanswered::InAnswer(error)
            }
        })
    }

    /// Wait until the stream takes a request. An error once it is closed, or
    /// brought bytes that are no answer.
    pub(super) async fn ready(&mut self) -> Result<(), hyper::Error> {
        self.requests.ready().await
    }

    pub(super) fn is_closed(&self) -> bool {
        self.requests.is_closed()
    }

    /// How long the first byte of the latest answer took, from the request
    /// being sent. None while no byte of it came.
    pub(super) fn first_byte_took(&self) -> Option<Duration> {
        match *self.first.lock() {
            FirstByte::NotAsked | FirstByte::Awaited { .. } => None,
            FirstByte::Came { took } => Some(took),
        }
    }

    /// Its connection, which takes no request more.
    pub(super) fn into_connection(self) -> Connection {
        self.connection
    }
}

// The first byte of the answer to the request sent last on a stream.
#[derive(Clone, Copy, Default)]
enum FirstByte {
    #[default]
    NotAsked,
    Awaited {
        asked: Instant,
    },
    Came {
        took: Duration,
    },
}

// A line's stream, which notes when each answer's first byte comes.
struct Timed<S> {
    stream: S,
    first: Arc<Mutex<FirstByte>>,
}

impl<S: AsyncRead + Unpin> AsyncRead for Timed<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let read = Pin::new(&mut self.stream).poll_read(cx, buf);
        if buf.filled().len() > before {
            let mut first = self.first.lock();
            match *first {
                FirstByte::Awaited { asked } => {
                    *first = FirstByte::Came {
                        took: asked.elapsed(),
                    };
                }
                FirstByte::NotAsked | FirstByte::Came { .. } => {}
            }
        }
        read
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Timed<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

// A GET's stream, which moves its progress on to the answer's head once
// the request written on it is flushed: hyper flushes once the request is
// all written.
struct Sending {
    stream: DialedStream,
    progress: Option<Progress>,
    wrote: bool,
}

impl AsyncRead for Sending {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Sending {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.wrote |= matches!(written, Poll::Ready(Ok(n)) if n > 0);
        written
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let flushed = Pin::new(&mut self.stream).poll_flush(cx);
        if matches!(flushed, Poll::Ready(Ok(())))
            && self.wrote
            && let Some(progress) = self.progress.take()
        {
            progress.enter(I2pPhase::Head);
        }
        flushed
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

// The headers the route's client adds to the caller's, in its order, and
// `connection: close` last.
fn complete(headers: &mut HeaderMap, target: &Target<'_>) -> Result<(), HttpFault> {
    if !headers.contains_key(header::ACCEPT) {
        headers.insert(header::ACCEPT, HeaderValue::from_static("*/*"));
    }
    if !headers.contains_key(header::ACCEPT_ENCODING) && !headers.contains_key(header::RANGE) {
        headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static(ENCODINGS));
    }
    if !headers.contains_key(header::HOST) {
        headers.insert(header::HOST, host_header(target)?);
    }
    if !headers.contains_key(header::CONNECTION) {
        headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    Ok(())
}

/// The `Host` a request for `target` carries.
pub(super) fn host_header(target: &Target<'_>) -> Result<HeaderValue, HttpFault> {
    let host = target.host.ok_or(HttpFault::NoHost)?;
    let host = match target.port {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    HeaderValue::from_str(&host).map_err(|_| HttpFault::Request)
}

/// An answer from a host on I2P, its body unread.
pub struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    /// The encoding the body is in, when it is one the request asked for as
    /// the route's client does: the caller decodes it, and the headers no
    /// longer name it or the encoded length. None for a body to read as it
    /// comes.
    pub encoding: Option<Encoding>,
    pub body: Body,
    /// The connection the body comes on: kept as long as the body is read.
    pub connection: Connection,
}

/// An answer's body, as it came on the stream.
pub struct Body(Incoming);

impl Body {
    /// The body's next bytes, trailers passed over; None once it ended.
    pub async fn chunk(&mut self) -> Result<Option<Bytes>, Answer> {
        loop {
            let frame = poll_fn(|cx| Pin::new(&mut self.0).poll_frame(cx)).await;
            match frame {
                None => return Ok(None),
                Some(Err(error)) => return Err(Answer::of(&error)),
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        return Ok(Some(data));
                    }
                }
            }
        }
    }
}

/// The encodings the route's client reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encoding {
    Gzip,
    Deflate,
    Brotli,
    Zstd,
}

impl Encoding {
    // The encoding `named` names; None for none, `identity` or one not
    // read, whose body is passed on as it came, as the client passes it.
    fn of(named: Option<&HeaderValue>) -> Option<Self> {
        let named = named?.to_str().ok()?.trim();
        if named.eq_ignore_ascii_case("gzip") || named.eq_ignore_ascii_case("x-gzip") {
            Some(Self::Gzip)
        } else if named.eq_ignore_ascii_case("deflate") {
            Some(Self::Deflate)
        } else if named.eq_ignore_ascii_case("br") {
            Some(Self::Brotli)
        } else if named.eq_ignore_ascii_case("zstd") {
            Some(Self::Zstd)
        } else {
            None
        }
    }
}

/// A request with no body.
#[derive(Clone, Copy)]
pub(super) struct NoBody;

impl hyper::body::Body for NoBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        Poll::Ready(None)
    }

    fn is_end_stream(&self) -> bool {
        true
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(0)
    }
}

/// A GET's connection, ended when it is dropped.
pub struct Connection(tokio::task::JoinHandle<()>);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod hosted;
#[cfg(test)]
mod tests;
