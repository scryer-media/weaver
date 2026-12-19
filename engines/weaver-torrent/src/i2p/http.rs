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
//! then `host` when the caller sets none. An answer in one of those
//! encodings is read decoded. The answer's head is bounded before it is
//! parsed: [`HEAD_CAP`] bytes and [`HEADERS`] headers.

use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::StreamExt;
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::client::conn::http1;
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::{Request, StatusCode, Uri};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use url::Url;
use weaver_tunnel::i2p::session::Fault;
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

/// A GET of `url` on `leg`, with `headers` in their order; `title_case`
/// writes each header name with its words capitalised. `opened` is stamped
/// when the stream is open. The answer once its head is read.
pub(crate) async fn get(
    leg: &dyn I2pLeg,
    url: &Url,
    mut headers: HeaderMap,
    title_case: bool,
    opened: Option<&Opened>,
) -> Result<I2pReply, HttpFault> {
    let peer = peer_of(url)?;
    let target = match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_owned(),
    };
    let target = Uri::try_from(target).map_err(|_| HttpFault::Request)?;
    complete(&mut headers, url)?;
    let decode = headers.get(header::ACCEPT_ENCODING) == Some(&HeaderValue::from_static(ENCODINGS));
    // A stream to a host on I2P names no port: 0 is the router's default.
    let dialed = leg
        .open(peer, 0, weaver_tunnel::i2p::session::Caller::SHARED)
        .await
        .map_err(HttpFault::Open)?;
    if let Some(opened) = opened {
        opened.stamp();
    }
    let (mut send, connection) = http1::Builder::new()
        .title_case_headers(title_case)
        .max_buf_size(HEAD_CAP)
        .max_headers(HEADERS)
        .handshake::<_, NoBody>(Io(dialed.stream))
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
    let encoding = decode
        .then(|| Encoding::of(head.headers.get(header::CONTENT_ENCODING)))
        .flatten();
    let body = match encoding {
        None => Bodied::Plain(body),
        Some(encoding) => {
            head.headers.remove(header::CONTENT_ENCODING);
            head.headers.remove(header::CONTENT_LENGTH);
            Bodied::Decoded(encoding.decoder(body))
        }
    };
    Ok(I2pReply {
        status: head.status,
        headers: head.headers,
        body,
        _driver: driver,
    })
}

// The headers the route's client adds to the caller's, in its order.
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
            Bodied::Plain(body) => next_data(body).await,
            Bodied::Decoded(decoder) => {
                let mut buf = vec![0; READ];
                let read = decoder.read(&mut buf).await.map_err(|error| {
                    HttpFault::Answer(
                        error
                            .get_ref()
                            .and_then(|inner| inner.downcast_ref::<Answer>())
                            .copied()
                            .unwrap_or(Answer::Encoding),
                    )
                })?;
                if read == 0 {
                    return Ok(None);
                }
                buf.truncate(read);
                Ok(Some(Bytes::from(buf)))
            }
        }
    }
}

// A body's next data frame, trailers passed over.
async fn next_data(body: &mut Incoming) -> Result<Option<Bytes>, HttpFault> {
    loop {
        let frame = poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx)).await;
        match frame {
            None => return Ok(None),
            Some(Err(error)) => return Err(HttpFault::Answer(Answer::of(&error))),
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
    Decoded(Pin<Box<dyn AsyncRead + Send>>),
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

    fn decoder(self, body: Incoming) -> Pin<Box<dyn AsyncRead + Send>> {
        let chunks = futures::stream::unfold(body, |mut body| async move {
            match next_data(&mut body).await {
                Ok(Some(data)) => Some((Ok(data), body)),
                Ok(None) => None,
                Err(HttpFault::Answer(answer)) => Some((Err(io::Error::other(answer)), body)),
                Err(_) => Some((Err(io::Error::other(Answer::Broken)), body)),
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

// The stream as hyper reads and writes it.
struct Io(DialedStream);

impl hyper::rt::Read for Io {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        // SAFETY: the bytes `read` fills are initialised by the read before
        // `advance` counts them, and none it leaves is read.
        let filled = unsafe {
            let mut read = ReadBuf::uninit(buf.as_mut());
            match Pin::new(&mut self.0).poll_read(cx, &mut read) {
                Poll::Ready(Ok(())) => read.filled().len(),
                other => return other,
            }
        };
        unsafe { buf.advance(filled) };
        Poll::Ready(Ok(()))
    }
}

impl hyper::rt::Write for Io {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

#[cfg(test)]
pub(crate) mod tests;
