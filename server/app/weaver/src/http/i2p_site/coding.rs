// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How a site's answer is packed, and unpacking one that is read here.

use std::io::{self, Write};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, header};
use brotli::enc::StandardAlloc;
use brotli::{BrotliDecompressStream, BrotliResult, BrotliState};
use bytes::Bytes;
use flate2::write::{DeflateDecoder, MultiGzDecoder, ZlibDecoder};
use graphql_turbo::futures_util::{StreamExt, stream};

use super::{Unreadable, chunk};
use crate::http::assets::accepted_quality;

// The most bytes a page or a style sheet unpacks to.
pub(super) const MAX_UNPACKED_BYTES: usize = 32 * 1024 * 1024;
// A decoder is given this many bytes at a time, and may make so many of them,
// which bounds how long one call to a decoder runs.
const STEP_BYTES: usize = 4 * 1024;
pub(super) const MAX_STEP_UNPACKED_BYTES: usize = 1024 * 1024;
// The most bytes made of each one that has come, however small the parts it
// comes in, past the first [`MAX_STEP_UNPACKED_BYTES`].
const MAX_RATIO: usize = 256;
// The window browsers hold a Zstandard answer to: 8 MiB. Brotli's own bound
// is 16 MiB.
const MAX_ZSTD_WINDOW_LOG: u32 = 23;
// How much of an answer is read for its first bytes.
const MAX_OPENING_PACKED_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Coding {
    Identity,
    Gzip,
    Deflate,
    Brotli,
    Zstd,
    // One that is not known here, or more than one.
    Other,
}

impl Coding {
    pub(super) fn of(headers: &HeaderMap) -> Self {
        let mut coding = Self::Identity;
        for value in headers.get_all(header::CONTENT_ENCODING) {
            let Ok(value) = value.to_str() else {
                return Self::Other;
            };
            for name in value.split(',').map(str::trim) {
                if name.is_empty() || name.eq_ignore_ascii_case("identity") {
                    continue;
                }
                coding = match coding {
                    Self::Identity => Self::named(name),
                    Self::Gzip | Self::Deflate | Self::Brotli | Self::Zstd | Self::Other => {
                        Self::Other
                    }
                };
            }
        }
        coding
    }

    fn named(name: &str) -> Self {
        let is = |known: &str| name.eq_ignore_ascii_case(known);
        if is("gzip") || is("x-gzip") {
            Self::Gzip
        } else if is("deflate") {
            Self::Deflate
        } else if is("br") {
            Self::Brotli
        } else if is("zstd") {
            Self::Zstd
        } else {
            Self::Other
        }
    }
}

// The codings a site is asked for: those of the four read here that the
// browser takes, as what is passed on as it is, it unpacks. A browser takes
// two of them over HTTPS alone. A part of a file is a part of it unpacked.
pub(super) fn asked(browser: &HeaderMap) -> HeaderValue {
    let accepted = browser
        .get(header::ACCEPT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .filter(|_| !browser.contains_key(header::RANGE))
        .unwrap_or_default();
    let taken: Vec<&str> = ["gzip", "deflate", "br", "zstd"]
        .into_iter()
        .filter(|coding| accepted_quality(accepted, coding) > 0.0)
        .collect();
    HeaderValue::try_from(taken.join(", "))
        .ok()
        .filter(|taken| !taken.is_empty())
        .unwrap_or(HeaderValue::from_static("identity"))
}

// `body` unpacked as it comes, which breaks off past `most` bytes, or past
// [`MAX_RATIO`].
pub(super) fn unpacked(body: Body, coding: Coding, most: usize) -> Body {
    if coding == Coding::Identity {
        return body;
    }
    let room = Room {
        most,
        earned: MAX_STEP_UNPACKED_BYTES,
    };
    let state = (body, Bytes::new(), Unpacker::new(coding), room);
    Body::from_stream(stream::try_unfold(Some(state), |state| async move {
        let Some((mut body, mut packed, mut unpacker, mut room)) = state else {
            return Ok(None);
        };
        loop {
            if packed.is_empty() {
                match chunk(&mut body).await {
                    Some(Ok(next)) => packed = next,
                    Some(Err(_)) => return Err(Unreadable),
                    None => {
                        let last = Bytes::from(unpacker.end(room.left())?);
                        return Ok((!last.is_empty()).then_some((last, None)));
                    }
                }
            }
            let step = packed.split_to(packed.len().min(STEP_BYTES));
            room.earn(step.len());
            let out = unpacker.push(&step, room.left())?;
            // What has come may be many steps, between which others run.
            tokio::task::yield_now().await;
            if !out.is_empty() {
                room.take(out.len());
                return Ok(Some((
                    Bytes::from(out),
                    Some((body, packed, unpacker, room)),
                )));
            }
        }
    }))
}

// What an answer may still unpack to.
struct Room {
    most: usize,
    // What the bytes that have come allow for, less what was made of them.
    earned: usize,
}

impl Room {
    fn earn(&mut self, packed: usize) {
        self.earned = self.earned.saturating_add(packed.saturating_mul(MAX_RATIO));
    }

    fn left(&self) -> usize {
        self.most.min(self.earned)
    }

    fn take(&mut self, made: usize) {
        self.most = self.most.saturating_sub(made);
        self.earned = self.earned.saturating_sub(made);
    }
}

// The first `wanted` bytes or more of what `body` unpacks to, and `body` as
// it was. Fewer where it has no more, or does not unpack.
pub(super) async fn opened(
    mut body: Body,
    coding: Coding,
    wanted: usize,
) -> Result<(Vec<u8>, Body), axum::Error> {
    let mut unpacker = Unpacker::new(coding);
    let mut opening = Vec::new();
    let mut read = Vec::new();
    let mut size = 0;
    'read: while opening.len() < wanted && size < MAX_OPENING_PACKED_BYTES {
        let Some(chunk) = chunk(&mut body).await else {
            break;
        };
        let chunk = chunk?;
        size += chunk.len();
        read.push(Ok(chunk.clone()));
        for step in chunk.chunks(STEP_BYTES) {
            match unpacker.push(step, MAX_STEP_UNPACKED_BYTES) {
                Ok(out) => opening.extend(out),
                Err(Unreadable) => break 'read,
            }
            if opening.len() >= wanted {
                break;
            }
        }
    }
    let whole = stream::iter(read).chain(body.into_data_stream());
    Ok((opening, Body::from_stream(whole)))
}

// What a decoder writes to, up to a bound.
#[derive(Default)]
struct Sink {
    out: Vec<u8>,
    room: usize,
}

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.room = self
            .room
            .checked_sub(bytes.len())
            .ok_or(io::ErrorKind::FileTooLarge)?;
        self.out.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

enum Unpacker {
    // Nothing has come yet to make a decoder for.
    Unmet(Coding),
    Plain(Sink),
    Gzip(MultiGzDecoder<Sink>),
    Zlib(ZlibDecoder<Sink>),
    // What some sites send as `deflate`, and browsers take.
    Deflate(DeflateDecoder<Sink>),
    Brotli(Box<Brotli>),
    Zstd(zstd::stream::write::Decoder<'static, Sink>),
}

struct Brotli {
    state: BrotliState<StandardAlloc, StandardAlloc, StandardAlloc>,
    buffer: Vec<u8>,
    ended: bool,
    sink: Sink,
}

impl Unpacker {
    fn new(coding: Coding) -> Self {
        Self::Unmet(coding)
    }

    // The decoder for an answer in `coding` that begins with `first`.
    fn met(coding: Coding, first: u8) -> io::Result<Self> {
        let sink = Sink::default();
        Ok(match coding {
            Coding::Identity => Self::Plain(sink),
            Coding::Gzip => Self::Gzip(MultiGzDecoder::new(sink)),
            // A zlib header names its method, 8, in the low half of its
            // first byte.
            Coding::Deflate if first & 0x0f == 8 => Self::Zlib(ZlibDecoder::new(sink)),
            Coding::Deflate => Self::Deflate(DeflateDecoder::new(sink)),
            Coding::Brotli => Self::Brotli(Box::new(Brotli {
                // One that takes no window past the 16 MiB.
                state: BrotliState::new_strict(
                    StandardAlloc::default(),
                    StandardAlloc::default(),
                    StandardAlloc::default(),
                ),
                buffer: vec![0; 16 * 1024],
                ended: false,
                sink,
            })),
            Coding::Zstd => {
                let mut decoder = zstd::stream::write::Decoder::new(sink)?;
                decoder.window_log_max(MAX_ZSTD_WINDOW_LOG)?;
                Self::Zstd(decoder)
            }
            Coding::Other => return Err(io::ErrorKind::Unsupported.into()),
        })
    }

    // What `packed`, at most [`STEP_BYTES`] of the answer, unpacks to, of
    // which there may be `most` bytes.
    fn push(&mut self, packed: &[u8], most: usize) -> Result<Vec<u8>, Unreadable> {
        if let Self::Unmet(coding) = *self {
            let Some(first) = packed.first() else {
                return Ok(Vec::new());
            };
            *self = Self::met(coding, *first).map_err(|_| Unreadable)?;
        }
        self.take(most, |unpacker| match unpacker {
            Self::Unmet(_) => Ok(()),
            Self::Plain(sink) => sink.write_all(packed),
            Self::Gzip(decoder) => decoder.write_all(packed).and_then(|()| decoder.flush()),
            Self::Zlib(decoder) => decoder.write_all(packed).and_then(|()| decoder.flush()),
            Self::Deflate(decoder) => decoder.write_all(packed).and_then(|()| decoder.flush()),
            Self::Brotli(brotli) => brotli.push(packed),
            Self::Zstd(decoder) => decoder.write_all(packed).and_then(|()| decoder.flush()),
        })
    }

    // The rest, the answer having ended. One that ends short of where its
    // coding does is refused, but for one of no bytes at all, as the answer
    // to a HEAD is.
    fn end(&mut self, most: usize) -> Result<Vec<u8>, Unreadable> {
        self.take(most, |unpacker| match unpacker {
            Self::Unmet(_) | Self::Plain(_) => Ok(()),
            Self::Gzip(decoder) => decoder.try_finish(),
            Self::Zlib(decoder) => decoder.try_finish(),
            Self::Deflate(decoder) => decoder.try_finish(),
            Self::Brotli(brotli) if brotli.ended => Ok(()),
            Self::Brotli(_) => Err(io::ErrorKind::UnexpectedEof.into()),
            Self::Zstd(decoder) => decoder.do_finish(),
        })
    }

    fn take(
        &mut self,
        most: usize,
        step: impl FnOnce(&mut Self) -> io::Result<()>,
    ) -> Result<Vec<u8>, Unreadable> {
        if let Some(sink) = self.sink() {
            sink.room = most.min(MAX_STEP_UNPACKED_BYTES);
        }
        step(self).map_err(|_| Unreadable)?;
        let sink = self.sink();
        Ok(sink.map_or_else(Vec::new, |sink| std::mem::take(&mut sink.out)))
    }

    fn sink(&mut self) -> Option<&mut Sink> {
        match self {
            Self::Unmet(_) => None,
            Self::Plain(sink) => Some(sink),
            Self::Gzip(decoder) => Some(decoder.get_mut()),
            Self::Zlib(decoder) => Some(decoder.get_mut()),
            Self::Deflate(decoder) => Some(decoder.get_mut()),
            Self::Brotli(brotli) => Some(&mut brotli.sink),
            Self::Zstd(decoder) => Some(decoder.get_mut()),
        }
    }
}

impl Brotli {
    fn push(&mut self, packed: &[u8]) -> io::Result<()> {
        let (mut left, mut read, mut total) = (packed.len(), 0, 0);
        // What follows the end of the answer is none of it.
        while !self.ended {
            let (mut room, mut written) = (self.buffer.len(), 0);
            let result = BrotliDecompressStream(
                &mut left,
                &mut read,
                packed,
                &mut room,
                &mut written,
                &mut self.buffer,
                &mut total,
                &mut self.state,
            );
            let out = self.buffer.get(..written).unwrap_or_default();
            self.sink.write_all(out)?;
            match result {
                // It asks for more though it still has some to give, where
                // the buffer was too small for it.
                BrotliResult::NeedsMoreInput if room > 0 => break,
                BrotliResult::NeedsMoreInput | BrotliResult::NeedsMoreOutput => {}
                BrotliResult::ResultSuccess => self.ended = true,
                BrotliResult::ResultFailure => return Err(io::ErrorKind::InvalidData.into()),
            }
        }
        Ok(())
    }
}
