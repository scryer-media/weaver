// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The article encoder, shared by the job's pipeline workers. It takes one
// part's raw bytes, and for a file's last part of several the whole file's
// CRC32, and makes the part's yEnc: `=ybegin`, `=ypart`, the body and
// `=yend` with the part's CRC32. It encodes on the calling thread, never
// reads a file, never asks for anything and keeps nothing: the article goes
// onto the ready stack with its bytes reserved from the posting buffer. Its
// only back-pressure is `ship` waiting for room in the buffer.

use weaver_nntp::post_article::{PostArticleError, PostPart, write_tail, write_ybegin};
use weaver_yenc::BodyEncoder;
use weaver_yenc::crc::Crc32;

use super::ledger::{Ledger, Post};
use super::stack::ReadyArticle;
use super::{READ_CHUNK_BYTES, TAIL_BYTES, YBEGIN_BYTES};
use crate::buffer::{OverBudget, PostingBuffer, Reservation};
use crate::geometry::FileParts;

// One part to encode.
pub(crate) struct ArticleInput<'a> {
    // The file, the part and the try it goes out under.
    pub(crate) post: Post,
    // The file's yEnc name.
    pub(crate) name: &'a str,
    pub(crate) parts: &'a FileParts,
    // The part's bytes, exactly its range of the file.
    pub(crate) raw: &'a [u8],
    // The whole file's CRC32, on a file's last part of several.
    pub(crate) file_crc32: Option<u32>,
}

#[derive(Debug)]
pub(crate) enum ShipError {
    // The job is stopping: nothing was shipped.
    Halted,
    // `try_ship` found no room in the buffer now.
    NoRoom,
    // The article could never fit in the buffer.
    OverBudget(OverBudget),
    // The part's values cannot make an article.
    Article(PostArticleError),
}

pub(crate) struct Encoder<'l, 'b> {
    buffer: &'b PostingBuffer,
    line_length: usize,
    ledger: &'l Ledger<'b>,
}

impl<'l, 'b> Encoder<'l, 'b> {
    pub(super) fn new(
        buffer: &'b PostingBuffer,
        line_length: usize,
        ledger: &'l Ledger<'b>,
    ) -> Self {
        Self {
            buffer,
            line_length,
            ledger,
        }
    }

    // The bytes `input`'s article is reserved for: the most its encoding can
    // take.
    fn reservation_bytes(&self, input: &ArticleInput<'_>) -> u64 {
        let encoder = BodyEncoder::new(self.line_length).expect("checked at the job's start");
        (YBEGIN_BYTES + input.name.len() + encoder.max_output(input.raw.len()) + TAIL_BYTES) as u64
    }

    // Encode `input` onto the ready stack, waiting for room in the buffer.
    // Returns the part's CRC32.
    pub(crate) fn ship(&self, input: ArticleInput<'_>) -> Result<u32, ShipError> {
        let bytes = self.reservation_bytes(&input);
        let shared = &self.ledger.shared;
        let reservation = match self.buffer.reserve_while(bytes, &|| !shared.halted()) {
            Ok(Some(reservation)) => reservation,
            Ok(None) => return Err(ShipError::Halted),
            Err(over) => return Err(ShipError::OverBudget(over)),
        };
        self.encode_onto(input, reservation)
    }

    // `ship`, only if the buffer has room now.
    pub(crate) fn try_ship(&self, input: ArticleInput<'_>) -> Result<u32, ShipError> {
        let bytes = self.reservation_bytes(&input);
        if bytes > self.buffer.budget() {
            return Err(ShipError::OverBudget(OverBudget {
                asked: bytes,
                budget: self.buffer.budget(),
            }));
        }
        match self.buffer.try_reserve(bytes) {
            Some(reservation) => self.encode_onto(input, reservation),
            None => Err(ShipError::NoRoom),
        }
    }

    fn encode_onto(
        &self,
        input: ArticleInput<'_>,
        mut reservation: Reservation<'b>,
    ) -> Result<u32, ShipError> {
        let mut bytes = Vec::with_capacity(reservation.bytes() as usize);
        let (ybegin_end, pcrc32) =
            encode(&input, self.line_length, &mut bytes).map_err(ShipError::Article)?;
        // The reservation covers what the article holds.
        let held = bytes.capacity() as u64;
        if held > reservation.bytes() {
            let _ = reservation.try_grow(held - reservation.bytes());
        }
        let mut post = input.post;
        post.read_crc32.get_or_insert(pcrc32);
        let article = ReadyArticle {
            post,
            file_size: input.parts.file_size(),
            total_parts: input.parts.count(),
            raw_len: input.raw.len() as u64,
            bytes,
            ybegin_end,
            reserved: reservation.bytes(),
        };
        self.ledger.push_ready(reservation, article);
        Ok(pcrc32)
    }
}

// Append `input`'s article to `out`, from `=ybegin` to `=yend`. Returns where
// its `=ypart` line ends and the part's CRC32.
pub(super) fn encode(
    input: &ArticleInput<'_>,
    line_length: usize,
    out: &mut Vec<u8>,
) -> Result<(usize, u32), PostArticleError> {
    let range = input.parts.range(input.post.part);
    let len = range.end - range.start;
    debug_assert_eq!(len, input.raw.len() as u64);
    let part = PostPart {
        name: input.name,
        file_size: input.parts.file_size(),
        part: input.post.part + 1,
        total_parts: input.parts.count(),
        begin: range.start,
        line_length,
        file_crc32: None,
    };
    write_ybegin(&part, len, out)?;
    let ybegin_end = out.len();
    let mut encoder = BodyEncoder::new(line_length).expect("checked at the job's start");
    let mut crc = Crc32::new();
    for chunk in input.raw.chunks(READ_CHUNK_BYTES) {
        crc.update(chunk);
        encoder
            .encode(chunk, out)
            .expect("the line length was checked");
    }
    encoder.finish(out).expect("the line length was checked");
    let pcrc32 = crc.finalize();
    write_tail(&part, pcrc32, len, input.file_crc32, out)?;
    Ok((ybegin_end, pcrc32))
}
