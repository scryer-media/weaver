// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A GET of a URL on I2P, made by the tunnel crate's
//! [`http`](weaver_tunnel::i2p::http) on one stream of the route's I2P leg.
//! Here its URL is put in that module's terms, and an answer in an encoding
//! the request asked for is read decoded; nothing here writes or reads HTTP.

use std::io;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use futures::StreamExt;
use http::{HeaderMap, StatusCode};
use tokio::io::{AsyncRead, AsyncReadExt};
use url::Url;
use weaver_tunnel::i2p::I2pLeg;
use weaver_tunnel::i2p::http::{
    Answer, Body, Connection, Encoding, HttpFault, Progress, Scheme, Target,
};
use weaver_tunnel::i2p::session::Caller;

/// The bytes asked of a decoder at a time.
const READ: usize = 16 * 1024;

/// A GET of `url` on `leg` for `caller`, with `headers` in their order;
/// `title_case` writes each header name with its words capitalised.
/// `progress` follows it, its stream stamped open when it is. The answer
/// once its head is read.
pub(crate) async fn get(
    leg: &dyn I2pLeg,
    url: &Url,
    headers: HeaderMap,
    title_case: bool,
    progress: Option<&Progress>,
    caller: Caller,
) -> Result<I2pReply, HttpFault> {
    let target = Target {
        scheme: Scheme::of(url.scheme()),
        host: url.host_str(),
        port: url.port(),
        path: url.path(),
        query: url.query(),
    };
    let reply =
        weaver_tunnel::i2p::http::get(leg, target, headers, title_case, progress, caller).await?;
    let body = match reply.encoding {
        None => Bodied::Plain(reply.body),
        Some(encoding) => {
            let ended = Arc::default();
            Bodied::Decoded {
                decoder: decoder(encoding, reply.body, Arc::clone(&ended)),
                buf: Vec::new(),
                ended,
            }
        }
    };
    Ok(I2pReply {
        status: reply.status,
        headers: reply.headers,
        body,
        _connection: reply.connection,
    })
}

/// An answer from a host on I2P, its body unread.
pub(crate) struct I2pReply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    body: Bodied,
    // The connection, ended when the answer goes.
    _connection: Connection,
}

impl I2pReply {
    /// The body's next bytes; None once it ended.
    pub(crate) async fn chunk(&mut self) -> Result<Option<Bytes>, HttpFault> {
        match &mut self.body {
            Bodied::Plain(body) => body.chunk().await.map_err(HttpFault::Answer),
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

enum Bodied {
    Plain(Body),
    Decoded {
        decoder: Pin<Box<dyn AsyncRead + Send>>,
        buf: Vec<u8>,
        /// The answer's fault, when reading it failed under the decoder.
        ended: Arc<OnceLock<Answer>>,
    },
}

// A reader of `body` in `encoding`. A fault of the answer is kept in
// `ended`, for `chunk` to read, and fails the read with no cause of its
// own.
fn decoder(
    encoding: Encoding,
    body: Body,
    ended: Arc<OnceLock<Answer>>,
) -> Pin<Box<dyn AsyncRead + Send>> {
    let chunks = futures::stream::unfold((body, ended), |(mut body, ended)| async move {
        match body.chunk().await {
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
    match encoding {
        Encoding::Gzip => Box::pin(bufread::GzipDecoder::new(read)),
        Encoding::Deflate => Box::pin(bufread::ZlibDecoder::new(read)),
        Encoding::Brotli => Box::pin(bufread::BrotliDecoder::new(read)),
        Encoding::Zstd => Box::pin(bufread::ZstdDecoder::new(read)),
    }
}

#[cfg(test)]
mod tests;
