// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use bytes::{Buf, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::error::NntpError;
use crate::response_fault::ResponseFault;

// Maximum size for a single response line (generous limit).
const MAX_LINE_LENGTH: usize = 16 * 1024;

// Maximum size for a multi-line response body (256 MB).
const MAX_MULTILINE_LENGTH: usize = 256 * 1024 * 1024;

// Maximum size for the block of a CAPABILITIES or HEAD reply. Real capability
// listings are hundreds of bytes and article headers a few KiB.
pub(crate) const SMALL_REPLY_LENGTH: usize = 1024 * 1024;

// The longest line that ends a block: `.\r\n`.
const TERMINATOR_LENGTH: usize = 3;

// A chunk from streaming multiline decode.
#[derive(Debug, PartialEq, Eq)]
pub enum StreamChunk {
    // A chunk of decoded data. More may follow.
    Data(BytesMut),
    // The multiline block has ended (terminator found).
    End,
}

// Frames produced by the NNTP codec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NntpFrame {
    // A single response line (without the trailing CRLF).
    Line(String),
    // A complete multi-line data block (dot-unstuffed, without terminating ".\r\n").
    MultiLineData(BytesMut),
}

// NNTP codec that operates in two modes:
//
// 1. **Line mode** (default): reads CRLF-terminated lines, yields `NntpFrame::Line`.
// 2. **Multi-line mode**: reads until the `.\r\n` terminator on its own line,
//    performs dot-unstuffing, yields `NntpFrame::MultiLineData`.
//
// The caller switches modes via `set_multiline(true)` after receiving a status
// code that indicates a multi-line response follows.
pub struct NntpCodec {
    multiline: bool,
    streaming_multiline: bool,
    // When true, multiline data is returned without dot-unstuffing.
    // The caller is responsible for handling dot-stuffed lines.
    raw_multiline: bool,
    // The most bytes the block being read may hold, set once per reply.
    multiline_limit: usize,
    // Scan progress for raw multiline bodies.
    //
    // BODY fetches append to the same buffer across many socket reads. In raw
    // mode we don't mutate the accumulated bytes until the terminator arrives,
    // so rescanning from byte 0 on every read turns terminator detection into
    // repeated full-buffer work. Remember the next line start instead.
    scan_from: ScanFrom,
    // When a streaming decode sees data and the final terminator in the same
    // chunk, emit `Data` first and then a synthetic `End` on the next call.
    streaming_end_pending: bool,
}

// How far a block that has not ended was looked through, so the next read's
// bytes are all that is looked at then.
#[derive(Debug, Default)]
struct ScanFrom {
    // Where its last line starts.
    line: usize,
    // Up to where that line holds no line end.
    searched: usize,
    // How many bytes were looked at in all.
    #[cfg(test)]
    looked_at: usize,
}

impl ScanFrom {
    // The end of the line at `line`, if it is in `buf`.
    fn line_end(&mut self, buf: &[u8]) -> Option<usize> {
        let from = self.searched.max(self.line).min(buf.len());
        let found = memchr::memchr(b'\n', &buf[from..]).map(|at| from + at);
        #[cfg(test)]
        {
            self.looked_at += found.map_or(buf.len(), |end| end + 1) - from;
        }
        self.searched = found.unwrap_or(buf.len());
        found
    }

    fn next_line(&mut self, start: usize) {
        self.line = start;
        self.searched = start;
    }
}

#[derive(Debug)]
struct MultilineScan {
    data_end: usize,
    terminator_len: usize,
    copied: Option<BytesMut>,
}

impl NntpCodec {
    // Create a new codec in line mode.
    pub fn new() -> Self {
        NntpCodec {
            multiline: false,
            streaming_multiline: false,
            raw_multiline: false,
            multiline_limit: MAX_MULTILINE_LENGTH,
            scan_from: ScanFrom::default(),
            streaming_end_pending: false,
        }
    }

    // Hold the next block to `limit` bytes. Leaving multi-line mode puts the
    // ordinary limit back.
    pub(crate) fn set_multiline_limit(&mut self, limit: usize) {
        self.multiline_limit = limit;
    }

    // Switch to multi-line mode for reading the next data block.
    pub fn set_multiline(&mut self, multiline: bool) {
        self.multiline = multiline;
        if !multiline {
            self.multiline_limit = MAX_MULTILINE_LENGTH;
            self.scan_from = ScanFrom::default();
            self.streaming_end_pending = false;
        }
    }

    // Enable raw multiline mode: data is returned without dot-unstuffing.
    // The dot-terminator is still detected and stripped, but dot-stuffed
    // lines retain their leading dot. This allows the caller to handle
    // dot-unstuffing inline (e.g., during yEnc decode).
    pub fn set_raw_multiline(&mut self, raw: bool) {
        self.raw_multiline = raw;
        if !raw {
            self.scan_from = ScanFrom::default();
        }
    }

    // Whether the codec is currently in multi-line mode.
    pub fn is_multiline(&self) -> bool {
        self.multiline
    }

    // Whether the codec is currently in streaming multiline mode.
    pub fn is_streaming_multiline(&self) -> bool {
        self.streaming_multiline
    }

    // Whether the codec is currently expecting multiline data in either mode.
    pub fn is_reading_multiline(&self) -> bool {
        self.multiline || self.streaming_multiline
    }

    // Set the codec into streaming multiline mode.
    pub fn set_streaming_multiline(&mut self, streaming: bool) {
        self.streaming_multiline = streaming;
        if !streaming {
            self.streaming_end_pending = false;
        }
    }

    // Decode the next chunk in streaming multiline mode.
    //
    // Yields complete lines (dot-unstuffed) as `Data` chunks.
    // Yields `End` when the `.\r\n` terminator is found.
    pub fn decode_streaming_chunk(
        &mut self,
        src: &mut BytesMut,
    ) -> Result<Option<StreamChunk>, NntpError> {
        if self.streaming_end_pending {
            self.streaming_end_pending = false;
            return Ok(Some(StreamChunk::End));
        }

        let Some(scan) = scan_multiline_chunk(src, true) else {
            return Ok(None);
        };

        let chunk = take_multiline_output(src, scan);
        if chunk.terminator_len > 0 {
            self.streaming_multiline = false;
            if chunk.data.is_empty() {
                return Ok(Some(StreamChunk::End));
            }
            self.streaming_end_pending = true;
        }
        Ok(Some(StreamChunk::Data(chunk.data)))
    }

    // Decode the next raw chunk in streaming multiline mode.
    //
    // Yields data ending on a complete line boundary without dot-unstuffing.
    // This is used by the download hot path so yEnc decoding can happen while
    // the BODY is still streaming in.
    pub fn decode_streaming_raw_chunk(
        &mut self,
        src: &mut BytesMut,
    ) -> Result<Option<StreamChunk>, NntpError> {
        if self.streaming_end_pending {
            self.streaming_end_pending = false;
            return Ok(Some(StreamChunk::End));
        }

        let Some(scan) = scan_multiline_raw_stream(src, &mut self.scan_from) else {
            return Ok(None);
        };

        if scan.data_end > MAX_MULTILINE_LENGTH {
            return Err(ResponseFault::BlockTooLarge.into());
        }

        let chunk = take_multiline_output(src, scan);
        self.scan_from = ScanFrom::default();
        if chunk.terminator_len > 0 {
            self.streaming_multiline = false;
            self.raw_multiline = false;
            if chunk.data.is_empty() {
                return Ok(Some(StreamChunk::End));
            }
            self.streaming_end_pending = true;
        }
        Ok(Some(StreamChunk::Data(chunk.data)))
    }

    // Decode a single line terminated by `\r\n` or bare `\n`.
    fn decode_line(&self, src: &mut BytesMut) -> Result<Option<NntpFrame>, NntpError> {
        if let Some((pos, term_len)) = find_line_ending(src) {
            if pos > MAX_LINE_LENGTH {
                return Err(ResponseFault::LineTooLong.into());
            }
            let line_bytes = src.split_to(pos);
            // Skip the line terminator (\r\n or \n)
            src.advance(term_len);
            // Fast path: try valid UTF-8 first (>99% of NNTP is ASCII).
            // from_utf8_lossy_owned takes ownership of the Vec on success — no extra copy.
            let line = String::from_utf8_lossy_owned(line_bytes.to_vec());
            Ok(Some(NntpFrame::Line(line)))
        } else {
            // Not enough data yet
            if src.len() > MAX_LINE_LENGTH {
                return Err(ResponseFault::LineTooLong.into());
            }
            Ok(None)
        }
    }

    // Decode a multi-line data block terminated by `\r\n.\r\n` (or bare `\n` variants).
    fn decode_multiline(&mut self, src: &mut BytesMut) -> Result<Option<NntpFrame>, NntpError> {
        // The end is looked for once in each byte, however many reads bring
        // the block, and the dots are taken out once it is found. Nothing past
        // the limit is looked at: what lies there is either too much of this
        // block or the replies behind it.
        let limit = self.multiline_limit;
        let reach = src.len().min(limit.saturating_add(TERMINATOR_LENGTH));
        match scan_multiline_raw(&src[..reach], &mut self.scan_from) {
            Some(scan) => {
                if scan.data_end > limit {
                    return Err(ResponseFault::BlockTooLarge.into());
                }
                let scan = if self.raw_multiline {
                    scan
                } else {
                    unstuffed(src, scan)
                };
                let chunk = take_multiline_output(src, scan);
                self.scan_from = ScanFrom::default();
                Ok(Some(NntpFrame::MultiLineData(chunk.data)))
            }
            None => {
                if src.len() > limit {
                    return Err(ResponseFault::BlockTooLarge.into());
                }
                Ok(None)
            }
        }
    }
}

impl Default for NntpCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl Decoder for NntpCodec {
    type Item = NntpFrame;
    type Error = NntpError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if self.multiline {
            let result = self.decode_multiline(src)?;
            if result.is_some() {
                // Automatically switch back to line mode after yielding multi-line data.
                self.multiline = false;
            }
            Ok(result)
        } else {
            self.decode_line(src)
        }
    }
}

impl Encoder<bytes::Bytes> for NntpCodec {
    type Error = NntpError;

    fn encode(&mut self, item: bytes::Bytes, dst: &mut BytesMut) -> Result<(), Self::Error> {
        dst.extend_from_slice(&item);
        Ok(())
    }
}

// Find the position of the first line terminator (`\r\n` or bare `\n`) in the buffer.
//
// Returns `(position, terminator_length)` where `terminator_length` is 2 for `\r\n`
// and 1 for bare `\n`. Position points to the start of the line content (i.e., the
// byte offset of the `\r` in `\r\n` or the `\n` for bare `\n`).
fn find_line_ending(buf: &[u8]) -> Option<(usize, usize)> {
    // Search for any \n — it's either bare \n or the \n in \r\n.
    let nl_pos = memchr::memchr(b'\n', buf)?;
    if nl_pos > 0 && buf[nl_pos - 1] == b'\r' {
        Some((nl_pos - 1, 2)) // \r\n
    } else {
        Some((nl_pos, 1)) // bare \n
    }
}

fn scan_multiline_chunk(buf: &[u8], allow_partial: bool) -> Option<MultilineScan> {
    if buf.is_empty() {
        return None;
    }

    let mut cursor = 0usize;
    let mut last_complete_end = 0usize;
    let mut copy_cursor = 0usize;
    let mut copied: Option<BytesMut> = None;

    while cursor < buf.len() {
        let Some(line_rel_end) = memchr::memchr(b'\n', &buf[cursor..]) else {
            break;
        };
        let line_end = cursor + line_rel_end;
        let content_end = if line_end > cursor && buf[line_end - 1] == b'\r' {
            line_end - 1
        } else {
            line_end
        };
        let line_total_end = line_end + 1;

        if cursor < content_end && buf[cursor] == b'.' {
            // A line consisting of just "." is the multiline terminator.
            if content_end == cursor + 1 {
                if let Some(ref mut output) = copied
                    && copy_cursor < cursor
                {
                    output.extend_from_slice(&buf[copy_cursor..cursor]);
                }
                return Some(MultilineScan {
                    data_end: cursor,
                    terminator_len: line_total_end - cursor,
                    copied,
                });
            }

            let output = copied.get_or_insert_with(|| {
                let mut output = BytesMut::with_capacity(buf.len());
                if copy_cursor < cursor {
                    output.extend_from_slice(&buf[copy_cursor..cursor]);
                }
                output
            });
            output.extend_from_slice(&buf[cursor + 1..line_total_end]);
            copy_cursor = line_total_end;
        }

        cursor = line_total_end;
        last_complete_end = cursor;
    }

    if allow_partial && last_complete_end > 0 {
        if let Some(ref mut output) = copied
            && copy_cursor < last_complete_end
        {
            output.extend_from_slice(&buf[copy_cursor..last_complete_end]);
        }
        return Some(MultilineScan {
            data_end: last_complete_end,
            terminator_len: 0,
            copied,
        });
    }

    None
}

// Scan for the dot-terminator without dot-unstuffing.
// Returns the byte offset of the terminator line start and its length,
// or None if not found yet.
fn scan_multiline_raw(buf: &[u8], from: &mut ScanFrom) -> Option<MultilineScan> {
    if buf.is_empty() {
        from.next_line(0);
        return None;
    }

    let mut scan_cursor = from.line.min(buf.len());

    while scan_cursor < buf.len() {
        let Some(line_end) = from.line_end(buf) else {
            break;
        };
        let content_end = if line_end > scan_cursor && buf[line_end - 1] == b'\r' {
            line_end - 1
        } else {
            line_end
        };
        let line_total_end = line_end + 1;

        // Check for single-dot terminator line.
        if scan_cursor < content_end && buf[scan_cursor] == b'.' && content_end == scan_cursor + 1 {
            return Some(MultilineScan {
                data_end: scan_cursor,
                terminator_len: line_total_end - scan_cursor,
                copied: None, // raw mode: no copies
            });
        }

        scan_cursor = line_total_end;
        from.next_line(scan_cursor);
    }

    None
}

fn scan_multiline_raw_stream(buf: &[u8], from: &mut ScanFrom) -> Option<MultilineScan> {
    if buf.is_empty() {
        from.next_line(0);
        return None;
    }

    let mut scan_cursor = from.line.min(buf.len());
    let mut last_complete_end = 0usize;

    while scan_cursor < buf.len() {
        let Some(line_end) = from.line_end(buf) else {
            break;
        };
        let content_end = if line_end > scan_cursor && buf[line_end - 1] == b'\r' {
            line_end - 1
        } else {
            line_end
        };
        let line_total_end = line_end + 1;

        if scan_cursor < content_end && buf[scan_cursor] == b'.' && content_end == scan_cursor + 1 {
            return Some(MultilineScan {
                data_end: scan_cursor,
                terminator_len: line_total_end - scan_cursor,
                copied: None,
            });
        }

        scan_cursor = line_total_end;
        from.next_line(scan_cursor);
        last_complete_end = scan_cursor;
    }

    if last_complete_end > 0 {
        return Some(MultilineScan {
            data_end: last_complete_end,
            terminator_len: 0,
            copied: None,
        });
    }

    None
}

// A whole block `scan` found in `buf`, with the dot a server adds to a line
// that starts with one taken out.
fn unstuffed(buf: &[u8], scan: MultilineScan) -> MultilineScan {
    let end = scan.data_end + scan.terminator_len;
    buf.get(..end)
        .and_then(|block| scan_multiline_chunk(block, false))
        .unwrap_or(scan)
}

struct TakenMultiline {
    data: BytesMut,
    terminator_len: usize,
}

fn take_multiline_output(src: &mut BytesMut, scan: MultilineScan) -> TakenMultiline {
    let data = if let Some(copied) = scan.copied {
        src.advance(scan.data_end + scan.terminator_len);
        copied
    } else {
        let data = src.split_to(scan.data_end);
        if scan.terminator_len > 0 {
            src.advance(scan.terminator_len);
        }
        data
    };

    TakenMultiline {
        data,
        terminator_len: scan.terminator_len,
    }
}

// Perform NNTP dot-unstuffing on raw multi-line data.
//
// Per RFC 3977 Section 3.1.1: if a line begins with a dot, the first dot is
// removed (it was added by the server to avoid confusion with the terminator).
pub fn dot_unstuff(data: &[u8]) -> BytesMut {
    let mut i = 0usize;
    let mut line_start = true;
    let mut used_copy = false;
    let mut segment_start = 0usize;
    let mut segments = Vec::new();

    while i < data.len() {
        if line_start && data[i] == b'.' {
            used_copy = true;
            if segment_start < i {
                segments.push((segment_start, i));
            }
            segment_start = i + 1;
            line_start = false;
            i += 1;
            continue;
        }
        line_start = data[i] == b'\n';
        i += 1;
    }

    if !used_copy {
        return BytesMut::from(data);
    }

    if segment_start < data.len() {
        segments.push((segment_start, data.len()));
    }

    let mut output = BytesMut::with_capacity(data.len());
    for (start, end) in segments {
        output.extend_from_slice(&data[start..end]);
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn decode_single_line() {
        let mut codec = NntpCodec::new();
        let mut buf = BytesMut::from("200 Welcome\r\n");
        let frame = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(frame, NntpFrame::Line("200 Welcome".into()));
        assert!(buf.is_empty());
    }

    #[test]
    fn decode_partial_line() {
        let mut codec = NntpCodec::new();
        let mut buf = BytesMut::from("200 Welco");
        assert!(codec.decode(&mut buf).unwrap().is_none());
        // Add the rest
        buf.extend_from_slice(b"me\r\n");
        let frame = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(frame, NntpFrame::Line("200 Welcome".into()));
    }

    #[test]
    fn decode_line_rejects_oversized_status_line() {
        let mut codec = NntpCodec::new();
        let long = format!("200 {}\r\n", "x".repeat(MAX_LINE_LENGTH + 1));
        let mut buf = BytesMut::from(long.as_bytes());
        let err = codec.decode(&mut buf).unwrap_err();
        assert!(matches!(err, NntpError::MalformedResponse(_)));
    }

    #[test]
    fn decode_multiple_lines() {
        let mut codec = NntpCodec::new();
        let mut buf = BytesMut::from("200 OK\r\n281 Auth OK\r\n");

        let frame1 = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(frame1, NntpFrame::Line("200 OK".into()));

        let frame2 = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(frame2, NntpFrame::Line("281 Auth OK".into()));

        assert!(buf.is_empty());
    }

    #[test]
    fn decode_multiline_simple() {
        let mut codec = NntpCodec::new();
        codec.set_multiline(true);

        let mut buf = BytesMut::from("line one\r\nline two\r\n.\r\n");
        let frame = codec.decode(&mut buf).unwrap().unwrap();

        match frame {
            NntpFrame::MultiLineData(data) => {
                assert_eq!(&data[..], b"line one\r\nline two\r\n");
            }
            _ => panic!("expected MultiLineData"),
        }
        assert!(buf.is_empty());
        // Should auto-switch back to line mode
        assert!(!codec.is_multiline());
    }

    #[test]
    fn decode_multiline_empty() {
        let mut codec = NntpCodec::new();
        codec.set_multiline(true);

        let mut buf = BytesMut::from(".\r\n");
        let frame = codec.decode(&mut buf).unwrap().unwrap();

        match frame {
            NntpFrame::MultiLineData(data) => {
                assert!(data.is_empty());
            }
            _ => panic!("expected MultiLineData"),
        }
    }

    #[test]
    fn decode_multiline_dot_unstuffing() {
        let mut codec = NntpCodec::new();
        codec.set_multiline(true);

        // Server sends "..hello" (dot-stuffed) -> should become ".hello"
        let mut buf = BytesMut::from("..hello\r\nnormal\r\n.\r\n");
        let frame = codec.decode(&mut buf).unwrap().unwrap();

        match frame {
            NntpFrame::MultiLineData(data) => {
                assert_eq!(&data[..], b".hello\r\nnormal\r\n");
            }
            _ => panic!("expected MultiLineData"),
        }
    }

    #[test]
    fn decode_multiline_partial() {
        let mut codec = NntpCodec::new();
        codec.set_multiline(true);

        let mut buf = BytesMut::from("data here\r\n");
        assert!(codec.decode(&mut buf).unwrap().is_none());

        buf.extend_from_slice(b"more data\r\n.\r\n");
        let frame = codec.decode(&mut buf).unwrap().unwrap();

        match frame {
            NntpFrame::MultiLineData(data) => {
                assert_eq!(&data[..], b"data here\r\nmore data\r\n");
            }
            _ => panic!("expected MultiLineData"),
        }
    }

    // A reply that comes a few bytes at a time and does not end: each byte is
    // looked at once, whether its lines are many or it is all one line.
    #[test]
    fn a_block_in_many_reads_is_looked_through_once() {
        for line in ["..stuffed\r\n", "one line without an end "] {
            let mut codec = NntpCodec::new();
            codec.set_multiline(true);
            let mut buf = BytesMut::new();
            let sent = line.repeat(500);
            for read in sent.as_bytes().chunks(7) {
                buf.extend_from_slice(read);
                assert!(codec.decode(&mut buf).unwrap().is_none());
            }
            assert_eq!(codec.scan_from.looked_at, sent.len());

            buf.extend_from_slice(b"\r\n.\r");
            assert!(codec.decode(&mut buf).unwrap().is_none());
            buf.extend_from_slice(b"\n200 next\r\n");
            let Some(NntpFrame::MultiLineData(data)) = codec.decode(&mut buf).unwrap() else {
                panic!("the block has ended");
            };
            let whole = format!("{sent}\r\n");
            assert_eq!(data, whole.replace("..stuffed", ".stuffed").as_bytes());
            assert_eq!(&buf[..], b"200 next\r\n");
        }
    }

    // A block past its limit is refused with nothing beyond the limit looked
    // at, whether it came in one read or many.
    #[test]
    fn a_block_past_its_limit_is_refused_without_a_look_at_the_rest() {
        let sent = "HDR\r\n".repeat(200);
        for read_size in [7, sent.len()] {
            let mut codec = NntpCodec::new();
            codec.set_multiline(true);
            codec.set_multiline_limit(100);
            let mut buf = BytesMut::new();
            let error = sent
                .as_bytes()
                .chunks(read_size)
                .find_map(|read| {
                    buf.extend_from_slice(read);
                    codec.decode(&mut buf).err()
                })
                .expect("the block never ends within its limit");
            assert!(matches!(
                error,
                NntpError::MalformedResponse(ResponseFault::BlockTooLarge)
            ));
            assert!(codec.scan_from.looked_at <= 100 + TERMINATOR_LENGTH);
        }
    }

    // The limit is the block's own: one that fills it passes, and the replies
    // already waiting behind it are not counted.
    #[test]
    fn a_block_at_its_limit_passes_with_more_replies_behind_it() {
        let block = "HDR\r\n".repeat(20);
        let behind = "223 0 <next@test>\r\n".repeat(50);
        let mut codec = NntpCodec::new();
        codec.set_multiline(true);
        codec.set_multiline_limit(block.len());
        let mut buf = BytesMut::from(format!("{block}.\r\n{behind}").as_bytes());
        let Some(NntpFrame::MultiLineData(data)) = codec.decode(&mut buf).unwrap() else {
            panic!("the block is whole");
        };
        assert_eq!(data, block.as_bytes());
        assert_eq!(buf, behind.as_bytes());
    }

    // A limit lasts for one reply.
    #[test]
    fn a_reply_after_a_small_one_has_the_ordinary_limit() {
        let mut codec = NntpCodec::new();
        codec.set_multiline(true);
        codec.set_multiline_limit(SMALL_REPLY_LENGTH);
        codec.set_multiline(false);

        codec.set_multiline(true);
        let block = "x".repeat(SMALL_REPLY_LENGTH + 1);
        let mut buf = BytesMut::from(format!("{block}\r\n.\r\n").as_bytes());
        assert!(codec.decode(&mut buf).unwrap().is_some());
    }

    #[test]
    fn decode_multiline_handles_split_terminator() {
        let mut codec = NntpCodec::new();
        codec.set_multiline(true);

        let mut buf = BytesMut::from("body line\r\n.");
        assert!(codec.decode(&mut buf).unwrap().is_none());

        buf.extend_from_slice(b"\r\n");
        let frame = codec.decode(&mut buf).unwrap().unwrap();
        match frame {
            NntpFrame::MultiLineData(data) => {
                assert_eq!(&data[..], b"body line\r\n");
            }
            _ => panic!("expected MultiLineData"),
        }
    }

    #[test]
    fn dot_unstuff_identity_no_dots() {
        let input = b"hello\r\nworld\r\n";
        let result = dot_unstuff(input);
        assert_eq!(&result[..], input);
    }

    #[test]
    fn dot_unstuff_leading_dots() {
        let input = b"..stuffed\r\n...two dots\r\n";
        let result = dot_unstuff(input);
        assert_eq!(&result[..], b".stuffed\r\n..two dots\r\n");
    }

    #[test]
    fn dot_unstuff_dot_in_middle_of_line() {
        // Dots not at the start of a line should be preserved.
        let input = b"no.dots.here\r\n";
        let result = dot_unstuff(input);
        assert_eq!(&result[..], b"no.dots.here\r\n");
    }

    #[test]
    fn encode_command() {
        let mut codec = NntpCodec::new();
        let mut buf = BytesMut::new();
        let cmd = Bytes::from("BODY <test@example.com>\r\n");
        codec.encode(cmd, &mut buf).unwrap();
        assert_eq!(&buf[..], b"BODY <test@example.com>\r\n");
    }

    #[test]
    fn streaming_decode_simple_body() {
        let mut codec = NntpCodec::new();
        codec.set_streaming_multiline(true);

        let mut buf = BytesMut::from("line one\r\nline two\r\n.\r\n");
        let first = codec.decode_streaming_chunk(&mut buf).unwrap().unwrap();
        match first {
            StreamChunk::Data(data) => {
                assert_eq!(&data[..], b"line one\r\nline two\r\n");
            }
            StreamChunk::End => panic!("expected Data, got End"),
        }
        let second = codec.decode_streaming_chunk(&mut buf).unwrap().unwrap();
        assert_eq!(second, StreamChunk::End);
        assert!(!codec.streaming_multiline);
        assert!(buf.is_empty());
    }

    #[test]
    fn streaming_decode_empty_body() {
        let mut codec = NntpCodec::new();
        codec.set_streaming_multiline(true);

        let mut buf = BytesMut::from(".\r\n");
        let chunk = codec.decode_streaming_chunk(&mut buf).unwrap().unwrap();
        assert_eq!(chunk, StreamChunk::End);
        assert!(!codec.streaming_multiline);
        assert!(buf.is_empty());
    }

    #[test]
    fn streaming_decode_dot_unstuffing() {
        let mut codec = NntpCodec::new();
        codec.set_streaming_multiline(true);

        // "..hello" is dot-stuffed, should become ".hello"
        let mut buf = BytesMut::from("..hello\r\nnormal\r\n.\r\n");
        let first = codec.decode_streaming_chunk(&mut buf).unwrap().unwrap();
        match first {
            StreamChunk::Data(data) => {
                assert_eq!(&data[..], b".hello\r\nnormal\r\n");
            }
            StreamChunk::End => panic!("expected Data"),
        }
        let second = codec.decode_streaming_chunk(&mut buf).unwrap().unwrap();
        assert_eq!(second, StreamChunk::End);
        assert!(buf.is_empty());
    }

    #[test]
    fn streaming_decode_partial_data() {
        let mut codec = NntpCodec::new();
        codec.set_streaming_multiline(true);

        // First: partial data with no complete line
        let mut buf = BytesMut::from("partial");
        let result = codec.decode_streaming_chunk(&mut buf).unwrap();
        assert!(result.is_none());
        assert!(codec.streaming_multiline); // still streaming

        // Add a complete line but no terminator
        buf.extend_from_slice(b" line\r\nmore ");
        let chunk = codec.decode_streaming_chunk(&mut buf).unwrap().unwrap();
        match chunk {
            StreamChunk::Data(data) => {
                assert_eq!(&data[..], b"partial line\r\n");
            }
            StreamChunk::End => panic!("expected Data"),
        }
        // "more " should remain in the buffer
        assert_eq!(&buf[..], b"more ");
        assert!(codec.streaming_multiline); // still streaming

        // Now finish with terminator
        buf.extend_from_slice(b"data\r\n.\r\n");
        let chunk = codec.decode_streaming_chunk(&mut buf).unwrap().unwrap();
        match chunk {
            StreamChunk::Data(data) => {
                assert_eq!(&data[..], b"more data\r\n");
            }
            StreamChunk::End => panic!("expected Data"),
        }
        let end = codec.decode_streaming_chunk(&mut buf).unwrap().unwrap();
        assert_eq!(end, StreamChunk::End);
        assert!(!codec.streaming_multiline);
        assert!(buf.is_empty());
    }

    #[test]
    fn streaming_raw_decode_emits_end_after_final_data_chunk() {
        let mut codec = NntpCodec::new();
        codec.set_streaming_multiline(true);
        codec.set_raw_multiline(true);

        let mut buf = BytesMut::from("line one\r\nline two\r\n.\r\n");
        let first = codec.decode_streaming_raw_chunk(&mut buf).unwrap().unwrap();
        match first {
            StreamChunk::Data(data) => {
                assert_eq!(&data[..], b"line one\r\nline two\r\n");
            }
            StreamChunk::End => panic!("expected Data"),
        }
        let second = codec.decode_streaming_raw_chunk(&mut buf).unwrap().unwrap();
        assert_eq!(second, StreamChunk::End);
        assert!(buf.is_empty());
    }

    #[test]
    fn streaming_raw_decode_handles_split_terminator() {
        let mut codec = NntpCodec::new();
        codec.set_streaming_multiline(true);
        codec.set_raw_multiline(true);

        let mut buf = BytesMut::from("line one\r\n.");
        let first = codec.decode_streaming_raw_chunk(&mut buf).unwrap().unwrap();
        match first {
            StreamChunk::Data(data) => assert_eq!(&data[..], b"line one\r\n"),
            StreamChunk::End => panic!("expected Data"),
        }
        assert_eq!(&buf[..], b".");

        buf.extend_from_slice(b"\r\n");
        let second = codec.decode_streaming_raw_chunk(&mut buf).unwrap().unwrap();
        assert_eq!(second, StreamChunk::End);
        assert!(buf.is_empty());
    }

    #[test]
    fn line_then_multiline_sequence() {
        let mut codec = NntpCodec::new();
        let mut buf = BytesMut::from("222 body follows\r\nthe body data\r\n.\r\n");

        // First: read the status line
        let line = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(line, NntpFrame::Line("222 body follows".into()));

        // Switch to multiline for the body
        codec.set_multiline(true);
        let body = codec.decode(&mut buf).unwrap().unwrap();
        match body {
            NntpFrame::MultiLineData(data) => {
                assert_eq!(&data[..], b"the body data\r\n");
            }
            _ => panic!("expected MultiLineData"),
        }
    }

    // --- Bare \n tests ---

    #[test]
    fn decode_single_line_bare_lf() {
        let mut codec = NntpCodec::new();
        let mut buf = BytesMut::from("200 Welcome\n");
        let frame = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(frame, NntpFrame::Line("200 Welcome".into()));
        assert!(buf.is_empty());
    }

    #[test]
    fn decode_multiline_bare_lf() {
        let mut codec = NntpCodec::new();
        codec.set_multiline(true);

        let mut buf = BytesMut::from("line one\nline two\n.\n");
        let frame = codec.decode(&mut buf).unwrap().unwrap();

        match frame {
            NntpFrame::MultiLineData(data) => {
                assert_eq!(&data[..], b"line one\nline two\n");
            }
            _ => panic!("expected MultiLineData"),
        }
        assert!(buf.is_empty());
        assert!(!codec.is_multiline());
    }

    #[test]
    fn decode_multiline_empty_bare_lf() {
        let mut codec = NntpCodec::new();
        codec.set_multiline(true);

        let mut buf = BytesMut::from(".\n");
        let frame = codec.decode(&mut buf).unwrap().unwrap();

        match frame {
            NntpFrame::MultiLineData(data) => {
                assert!(data.is_empty());
            }
            _ => panic!("expected MultiLineData"),
        }
    }

    #[test]
    fn streaming_decode_bare_lf() {
        let mut codec = NntpCodec::new();
        codec.set_streaming_multiline(true);

        let mut buf = BytesMut::from("line one\nline two\n.\n");
        let chunk = codec.decode_streaming_chunk(&mut buf).unwrap().unwrap();
        match chunk {
            StreamChunk::Data(data) => {
                assert_eq!(&data[..], b"line one\nline two\n");
            }
            StreamChunk::End => panic!("expected Data, got End"),
        }
        assert!(!codec.streaming_multiline);
        assert!(buf.is_empty());
    }

    #[test]
    fn streaming_decode_empty_body_bare_lf() {
        let mut codec = NntpCodec::new();
        codec.set_streaming_multiline(true);

        let mut buf = BytesMut::from(".\n");
        let chunk = codec.decode_streaming_chunk(&mut buf).unwrap().unwrap();
        assert_eq!(chunk, StreamChunk::End);
        assert!(!codec.streaming_multiline);
        assert!(buf.is_empty());
    }

    #[test]
    fn decode_mixed_crlf_and_bare_lf() {
        // Status line with \r\n, body lines with mixed terminators, terminator with \n
        let mut codec = NntpCodec::new();
        let mut buf = BytesMut::from("222 body follows\r\nfirst line\nsecond line\r\n.\n");

        let line = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(line, NntpFrame::Line("222 body follows".into()));

        codec.set_multiline(true);
        let body = codec.decode(&mut buf).unwrap().unwrap();
        match body {
            NntpFrame::MultiLineData(data) => {
                assert_eq!(&data[..], b"first line\nsecond line\r\n");
            }
            _ => panic!("expected MultiLineData"),
        }
        assert!(buf.is_empty());
    }

    #[test]
    fn decode_mixed_terminators_multiline() {
        // Body uses \n, but terminator uses \r\n
        let mut codec = NntpCodec::new();
        codec.set_multiline(true);

        let mut buf = BytesMut::from("line one\nline two\n.\r\n");
        let frame = codec.decode(&mut buf).unwrap().unwrap();

        match frame {
            NntpFrame::MultiLineData(data) => {
                assert_eq!(&data[..], b"line one\nline two\n");
            }
            _ => panic!("expected MultiLineData"),
        }
        assert!(buf.is_empty());
    }

    #[test]
    fn streaming_decode_mixed_terminators() {
        let mut codec = NntpCodec::new();
        codec.set_streaming_multiline(true);

        // Mix of \r\n and \n lines, terminator with bare \n
        let mut buf = BytesMut::from("first\r\nsecond\nthird\r\n.\n");
        let chunk = codec.decode_streaming_chunk(&mut buf).unwrap().unwrap();
        match chunk {
            StreamChunk::Data(data) => {
                assert_eq!(&data[..], b"first\r\nsecond\nthird\r\n");
            }
            StreamChunk::End => panic!("expected Data, got End"),
        }
        assert!(!codec.streaming_multiline);
        assert!(buf.is_empty());
    }
}
