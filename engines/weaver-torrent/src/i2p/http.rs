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
//! encodings is read decoded. The answer's head is bounded before it is
//! parsed: [`HEAD_CAP`] bytes and [`HEADERS`] headers. How far a GET got
//! is kept in its [`Progress`], so one that ends short of its answer, by a
//! fault or by its caller's bound, is told by the part it ended in
//! ([`I2pGetEnd`]).

use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::StreamExt;
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::client::conn::http1;
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::{Request, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use url::Url;
use weaver_tunnel::i2p::session::{Caller, Fault};
use weaver_tunnel::i2p::{I2pLeg, Peer};
use weaver_tunnel::pipe::{DialError, DialedStream};

use crate::core::net::Opened;

/// The most bytes of an answer's head read before it is refused.
pub(crate) const HEAD_CAP: usize = 16 * 1024;
/// The most headers an answer may carry.
pub(crate) const HEADERS: usize = 64;
/// The bytes asked of a decoder at a time.
const READ: usize = 16 * 1024;
/// What the route's client asks for when the caller names no encoding.
const ENCODINGS: &str = "zstd,gzip,deflate,br";
/// The port a stream is opened to when the URL names none: HTTP's
/// (I2PSocketEepGet.java:142-144).
const PORT: u16 = 80;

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
    fn of(error: &hyper::Error) -> Self {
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
        use weaver_tunnel::i2p::session::Unreached;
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
    fn of(headers: &HeaderMap) -> Self {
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
    pub(crate) fn of(progress: &Progress, fault: &HttpFault) -> Option<Self> {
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
    pub(crate) fn ran_out(progress: &Progress) -> Self {
        Self {
            phase: progress.phase(),
            cause: I2pEndCause::RanOut,
        }
    }
}

/// How far a GET on I2P has got, shared with its caller, which bounds it:
/// when the stream opened, and the part under way.
#[derive(Clone, Debug, Default)]
pub(crate) struct Progress {
    opened: Opened,
    phase: Arc<parking_lot::Mutex<I2pPhase>>,
}

impl Progress {
    /// When the stream opened.
    pub(crate) fn opened(&self) -> &Opened {
        &self.opened
    }

    /// The part under way.
    pub(crate) fn phase(&self) -> I2pPhase {
        *self.phase.lock()
    }

    fn enter(&self, phase: I2pPhase) {
        *self.phase.lock() = phase;
    }
}

/// The far end a URL on I2P names: the hash a `.b32.i2p` name spells, or
/// the name for the router to look up. None off I2P.
pub(crate) fn peer_of(url: &Url) -> Result<Peer<'_>, HttpFault> {
    match url.scheme() {
        "http" => {}
        "https" => return Err(HttpFault::Https),
        _ => return Err(HttpFault::Scheme),
    }
    let host = url.host_str().ok_or(HttpFault::NoHost)?;
    if !crate::core::net::is_i2p_name(host) {
        return Err(HttpFault::OffI2p);
    }
    Ok(match weaver_tunnel::i2p::hash_of_b32_host(host) {
        Some(hash) => Peer::Hash(hash),
        None => Peer::Name(host),
    })
}

/// A GET of `url` on `leg` for `caller`, with `headers` in their order;
/// `title_case` writes each header name with its words capitalised.
/// `progress` follows it, its stream stamped open when it is. The answer
/// once its head is read.
pub(crate) async fn get(
    leg: &dyn I2pLeg,
    url: &Url,
    mut headers: HeaderMap,
    title_case: bool,
    progress: Option<&Progress>,
    caller: Caller,
) -> Result<I2pReply, HttpFault> {
    let peer = peer_of(url)?;
    let target = match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_owned(),
    };
    let target = Uri::try_from(target).map_err(|_| HttpFault::Request)?;
    complete(&mut headers, url)?;
    let decode = headers.get(header::ACCEPT_ENCODING) == Some(&HeaderValue::from_static(ENCODINGS));
    let dialed = leg
        .open(
            peer,
            url.port().unwrap_or(PORT),
            caller,
            weaver_tunnel::i2p::session::FirstBytes::NONE,
        )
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
    let (mut send, connection) = http1::Builder::new()
        .title_case_headers(title_case)
        .max_buf_size(HEAD_CAP)
        .max_headers(HEADERS)
        .handshake::<_, NoBody>(TokioIo::new(stream))
        .await
        .map_err(|error| HttpFault::Answer(Answer::of(&error)))?;
    let driver = Arc::new(Abort(tokio::spawn(async move {
        let _ = connection.await;
    })));
    let mut request = Request::get(target)
        .body(NoBody)
        .map_err(|_| HttpFault::Request)?;
    *request.headers_mut() = headers;
    let response = send
        .send_request(request)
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
    let body = match encoding {
        None => Bodied::Plain(body),
        Some(encoding) => {
            head.headers.remove(header::CONTENT_ENCODING);
            head.headers.remove(header::CONTENT_LENGTH);
            let ended = Arc::default();
            Bodied::Decoded {
                decoder: encoding.decoder(body, Arc::clone(&ended)),
                buf: Vec::new(),
                ended,
            }
        }
    };
    Ok(I2pReply {
        status: head.status,
        headers: head.headers,
        body,
        _driver: driver,
    })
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

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.wrote |= matches!(written, Poll::Ready(Ok(n)) if n > 0);
        written
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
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
fn complete(headers: &mut HeaderMap, url: &Url) -> Result<(), HttpFault> {
    if !headers.contains_key(header::ACCEPT) {
        headers.insert(header::ACCEPT, HeaderValue::from_static("*/*"));
    }
    if !headers.contains_key(header::ACCEPT_ENCODING) && !headers.contains_key(header::RANGE) {
        headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static(ENCODINGS));
    }
    if !headers.contains_key(header::HOST) {
        let host = url.host_str().ok_or(HttpFault::NoHost)?;
        let host = match url.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_owned(),
        };
        headers.insert(
            header::HOST,
            HeaderValue::from_str(&host).map_err(|_| HttpFault::Request)?,
        );
    }
    if !headers.contains_key(header::CONNECTION) {
        headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    Ok(())
}

/// An answer from a host on I2P, its body unread.
pub(crate) struct I2pReply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    body: Bodied,
    // The connection, ended when the answer goes.
    _driver: Arc<Abort>,
}

impl I2pReply {
    /// The body's next bytes; None once it ended.
    pub(crate) async fn chunk(&mut self) -> Result<Option<Bytes>, HttpFault> {
        match &mut self.body {
            Bodied::Plain(body) => next_data(body).await.map_err(HttpFault::Answer),
            Bodied::Decoded {
                decoder,
                buf,
                ended,
            } => {
                // One buffer a body, taken at its first read and gone with it;
                // each chunk is a copy of what was read into it.
                if buf.is_empty() {
                    buf.resize(READ, 0);
                }
                // A read that fails with no fault of the answer's failed
                // in the decoder: the bytes are not in their encoding.
                let read = decoder.read(buf).await.map_err(|_| {
                    HttpFault::Answer(ended.get().copied().unwrap_or(Answer::Encoding))
                })?;
                if read == 0 {
                    return Ok(None);
                }
                Ok(Some(Bytes::copy_from_slice(&buf[..read])))
            }
        }
    }
}

// A body's next data frame, trailers passed over.
async fn next_data(body: &mut Incoming) -> Result<Option<Bytes>, Answer> {
    loop {
        let frame = poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx)).await;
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

enum Bodied {
    Plain(Incoming),
    Decoded {
        decoder: Pin<Box<dyn AsyncRead + Send>>,
        buf: Vec<u8>,
        /// The answer's fault, when reading it failed under the decoder.
        ended: Arc<OnceLock<Answer>>,
    },
}

// The encodings the route's client reads.
#[derive(Clone, Copy)]
enum Encoding {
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

    // A reader of `body` in this encoding. A fault of the answer is kept
    // in `ended`, for `chunk` to read, and fails the read with no cause of
    // its own.
    fn decoder(
        self,
        body: Incoming,
        ended: Arc<OnceLock<Answer>>,
    ) -> Pin<Box<dyn AsyncRead + Send>> {
        let chunks = futures::stream::unfold((body, ended), |(mut body, ended)| async move {
            match next_data(&mut body).await {
                Ok(Some(data)) => Some((Ok(data), (body, ended))),
                Ok(None) => None,
                Err(answer) => {
                    let _ = ended.set(answer);
                    Some((Err(io::Error::from(io::ErrorKind::Other)), (body, ended)))
                }
            }
        })
        .boxed();
        let read = tokio_util::io::StreamReader::new(chunks);
        use async_compression::tokio::bufread;
        match self {
            Self::Gzip => Box::pin(bufread::GzipDecoder::new(read)),
            Self::Deflate => Box::pin(bufread::ZlibDecoder::new(read)),
            Self::Brotli => Box::pin(bufread::BrotliDecoder::new(read)),
            Self::Zstd => Box::pin(bufread::ZstdDecoder::new(read)),
        }
    }
}

// A request with no body.
struct NoBody;

impl Body for NoBody {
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

struct Abort(tokio::task::JoinHandle<()>);

impl Drop for Abort {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
pub(crate) mod tests;
