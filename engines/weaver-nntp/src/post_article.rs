// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The one place a posted article's text is built: the header lines, an empty
// line, and one yEnc part from the `weaver_yenc` encoder.
//
// No dot-stuffing pass exists. Every header line begins with its header name,
// the yEnc framing lines begin with "=", and the encoder escapes a "." at the
// start of a body line (rapidyenc's rule, `encode/kernel/tables.rs`), so no
// line of a built article can begin with ".". The tests prove it for the body
// on every encoder tier this host has. The article is returned without the
// terminating ".\r\n"; the posting lane writes that.

use std::io::Write;

use thiserror::Error;
use weaver_yenc::crc::Crc32;
use weaver_yenc::{EncodeError, encode_body_append};

// Shortest and longest yEnc line a built article may use.
pub const MIN_LINE_LENGTH: usize = 64;
pub const MAX_LINE_LENGTH: usize = 997;

// The longest header line, without its CRLF (RFC 5322 section 2.1.1).
pub const MAX_HEADER_LINE_OCTETS: usize = 998;

// The header values of one article.
pub struct PostHeaders<'a> {
    pub from: &'a str,
    pub newsgroups: &'a [String],
    pub subject: &'a str,
    // With or without angle brackets; written bracketed.
    pub message_id: &'a str,
    pub date_unix: u64,
}

// Where one part sits in its file, and how it is encoded.
pub struct PostPart<'a> {
    // The yEnc `name=`.
    pub name: &'a str,
    pub file_size: u64,
    // 1-based.
    pub part: u32,
    pub total_parts: u32,
    // 0-based offset of this part in the file.
    pub begin: u64,
    // 64..=997.
    pub line_length: usize,
    // The whole file's CRC32, written as `crc32=` on the last part's
    // `=yend`. Required on the last part of a file of several parts and
    // refused on any other part. A file of one part writes its part CRC there
    // itself; a value given for it must equal that CRC.
    pub file_crc32: Option<u32>,
}

// What building an article learned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuiltArticle {
    // CRC32 of the part's raw bytes, as written in `pcrc32=`.
    pub pcrc32: u32,
    // Bytes from "=ybegin" through the CRLF ending "=yend".
    pub body_bytes: usize,
}

// Why an article was not built. Nothing usable is left in `out`.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PostArticleError {
    #[error("{header} is empty")]
    EmptyValue { header: &'static str },
    #[error("{header} contains a CR, LF or NUL")]
    ForbiddenByte { header: &'static str },
    #[error("Message-ID is not one local part, an @ and a domain without whitespace or brackets")]
    BadMessageId,
    #[error("the {header} line is {octets} octets, over {MAX_HEADER_LINE_OCTETS}")]
    HeaderTooLong { header: &'static str, octets: usize },
    #[error("the =ybegin line is {octets} octets, over {MAX_HEADER_LINE_OCTETS}")]
    YbeginTooLong { octets: usize },
    #[error("Newsgroups names no group")]
    NoNewsgroups,
    #[error("Newsgroups entry {group:?} is empty or contains a comma or whitespace")]
    BadNewsgroup { group: String },
    #[error("line length {line_length} is outside {MIN_LINE_LENGTH}..={MAX_LINE_LENGTH}")]
    LineLength { line_length: usize },
    #[error("the part has no bytes")]
    EmptyPart,
    #[error("part {part} of {total_parts} is not a part number")]
    PartNumber { part: u32, total_parts: u32 },
    #[error("{len} bytes at offset {begin} run past the file's {file_size} bytes")]
    PartOutsideFile {
        begin: u64,
        len: u64,
        file_size: u64,
    },
    #[error("part {part} of {total_parts} is the last part and has no file CRC32")]
    FileCrcMissing { part: u32, total_parts: u32 },
    #[error("part {part} of {total_parts} is not the last part and has a file CRC32")]
    FileCrcNotLast { part: u32, total_parts: u32 },
    #[error("file CRC32 {given:08x} of a one-part file is not its part CRC32 {pcrc32:08x}")]
    FileCrcMismatch { given: u32, pcrc32: u32 },
    #[error("yEnc encoder refused the part: {0}")]
    Encode(String),
}

// Build one article into `out`, which is cleared first.
pub fn build_article(
    headers: &PostHeaders,
    part: &PostPart,
    raw: &[u8],
    out: &mut Vec<u8>,
) -> Result<BuiltArticle, PostArticleError> {
    let line_length = part.line_length;
    build_with(headers, part, raw, out, |raw, out| {
        let mut column = 0;
        encode_body_append(line_length, &mut column, raw, out, true)
    })
}

// Append the head of one article to `out`: its header lines, the empty line,
// and the `=ybegin` and `=ypart` lines of a part of `part_bytes` bytes. The
// body and `write_tail` follow it. `part.file_crc32` is not read: the tail
// carries the file's CRC. Nothing is appended when the article is refused.
pub fn write_head(
    headers: &PostHeaders,
    part: &PostPart,
    part_bytes: u64,
    out: &mut Vec<u8>,
) -> Result<(), PostArticleError> {
    check(headers, part, part_bytes, None)?;
    head(headers, part, part_bytes, out);
    Ok(())
}

// Append the tail of one article to `out`: the CRLF ending the body's last
// line and the `=yend` line of a part of `part_bytes` bytes whose CRC32 is
// `pcrc32`. `file_crc32` is the whole file's CRC32, written as `crc32=` on
// a last part: required on the last part of a file of several parts and
// refused on any other part. A file of one part writes its part CRC there
// itself; a value given for it must equal that CRC. Nothing is appended when
// the tail is refused.
pub fn write_tail(
    part: &PostPart,
    pcrc32: u32,
    part_bytes: u64,
    file_crc32: Option<u32>,
    out: &mut Vec<u8>,
) -> Result<(), PostArticleError> {
    check_file_crc(part, file_crc32)?;
    let file_crc32 = match (part.total_parts, file_crc32) {
        (1, None) => pcrc32,
        (1, Some(given)) if given == pcrc32 => given,
        (1, Some(given)) => return Err(PostArticleError::FileCrcMismatch { given, pcrc32 }),
        // `check_file_crc` has refused every other combination.
        (_, given) => given.unwrap_or_default(),
    };
    let _ = write!(
        out,
        "\r\n=yend size={} part={} pcrc32={:08x}",
        part_bytes, part.part, pcrc32
    );
    if part.part == part.total_parts {
        let _ = write!(out, " crc32={file_crc32:08x}");
    }
    out.extend_from_slice(b"\r\n");
    Ok(())
}

// The framing around one encoder call. `encode` appends the yEnc body of
// `raw` to `out` as one call that ends the article.
fn build_with(
    headers: &PostHeaders,
    part: &PostPart,
    raw: &[u8],
    out: &mut Vec<u8>,
    encode: impl FnOnce(&[u8], &mut Vec<u8>) -> Result<usize, EncodeError>,
) -> Result<BuiltArticle, PostArticleError> {
    out.clear();
    let len = raw.len() as u64;
    check(headers, part, len, Some(part.file_crc32))?;
    let body_start = head(headers, part, len, out);

    let mut crc = Crc32::new();
    crc.update(raw);
    let pcrc32 = crc.finalize();
    if let Err(error) = encode(raw, out) {
        out.clear();
        return Err(PostArticleError::Encode(error.to_string()));
    }
    if let Err(error) = write_tail(part, pcrc32, len, part.file_crc32, out) {
        out.clear();
        return Err(error);
    }

    Ok(BuiltArticle {
        pcrc32,
        body_bytes: out.len() - body_start,
    })
}

// Append the header lines, the empty line and the yEnc framing of a checked
// part to `out`, and return where the body section (`=ybegin`) starts.
fn head(headers: &PostHeaders, part: &PostPart, len: u64, out: &mut Vec<u8>) -> usize {
    header_lines(headers, out);
    let body_start = out.len();
    ybegin_lines(part, len, out);
    body_start
}

// Append the header lines of one article and the empty line that ends them.
// The yEnc body follows: `write_ybegin`, the encoded part and `write_tail`.
// Nothing is appended when a value is refused.
pub fn write_headers(headers: &PostHeaders, out: &mut Vec<u8>) -> Result<(), PostArticleError> {
    check_headers(headers)?;
    header_lines(headers, out);
    Ok(())
}

// Append the `=ybegin` and `=ypart` lines of a part of `part_bytes` bytes.
// `part.file_crc32` is not read: the tail carries the file's CRC. Nothing is
// appended when the part is refused.
pub fn write_ybegin(
    part: &PostPart,
    part_bytes: u64,
    out: &mut Vec<u8>,
) -> Result<(), PostArticleError> {
    check_part(part, part_bytes, None)?;
    ybegin_lines(part, part_bytes, out);
    Ok(())
}

fn header_lines(headers: &PostHeaders, out: &mut Vec<u8>) {
    let head_start = out.len();
    header_line(out, "From", headers.from);
    out.extend_from_slice(b"Newsgroups: ");
    for (index, group) in headers.newsgroups.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        out.extend_from_slice(group.as_bytes());
    }
    out.extend_from_slice(b"\r\n");
    header_line(out, "Subject", headers.subject);
    out.extend_from_slice(b"Message-ID: <");
    out.extend_from_slice(bare_message_id(headers.message_id).as_bytes());
    out.extend_from_slice(b">\r\n");
    out.extend_from_slice(b"Date: ");
    write_rfc5322_date(out, headers.date_unix);
    out.extend_from_slice(b"\r\n");
    debug_assert!(
        out[head_start..]
            .split(|&byte| byte == b'\n')
            .all(|line| line.first() != Some(&b'.')),
        "a header line begins with a dot"
    );
    out.extend_from_slice(b"\r\n");
}

// The yEnc framing `weaver_yenc::encode_part` writes; the tail adds the whole
// file's CRC to `=yend` when it is known.
fn ybegin_lines(part: &PostPart, len: u64, out: &mut Vec<u8>) {
    let _ = ybegin_line(part, out);
    let _ = write!(
        out,
        "\r\n=ypart begin={} end={}\r\n",
        part.begin + 1,
        part.begin + len,
    );
}

// The `=ybegin` line of `part`, without its CRLF.
fn ybegin_line(part: &PostPart, out: &mut impl Write) -> std::io::Result<()> {
    write!(
        out,
        "=ybegin part={} total={} line={} size={} name={}",
        part.part, part.total_parts, part.line_length, part.file_size, part.name,
    )
}

// The octets of `part`'s `=ybegin` line, without its CRLF, as the article
// writes it. Nothing is allocated.
pub fn ybegin_line_octets(part: &PostPart) -> usize {
    let mut count = Count(0);
    let _ = ybegin_line(part, &mut count);
    count.0
}

// The octets of a header line `{header}: {value}` whose value is
// `value_octets` long, without its CRLF.
pub const fn header_line_octets(header: &str, value_octets: usize) -> usize {
    header.len() + 2 + value_octets
}

// A writer that keeps only how many bytes it was given.
struct Count(usize);

impl Write for Count {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 += buf.len();
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// `file_crc32` is `Some(value)` to check the file CRC32 rules too, in their
// place among the others, and `None` to leave them to the tail.
fn check(
    headers: &PostHeaders,
    part: &PostPart,
    len: u64,
    file_crc32: Option<Option<u32>>,
) -> Result<(), PostArticleError> {
    check_headers(headers)?;
    check_part(part, len, file_crc32)
}

fn check_headers(headers: &PostHeaders) -> Result<(), PostArticleError> {
    check_value("From", headers.from)?;
    check_value("Subject", headers.subject)?;
    let message_id = bare_message_id(headers.message_id);
    check_value("Message-ID", message_id)?;
    check_message_id(message_id)?;
    if headers.newsgroups.is_empty() {
        return Err(PostArticleError::NoNewsgroups);
    }
    for group in headers.newsgroups {
        check_value("Newsgroups", group)?;
        if group.contains(',') || group.chars().any(char::is_whitespace) {
            return Err(PostArticleError::BadNewsgroup {
                group: group.clone(),
            });
        }
    }
    let newsgroups_len =
        headers.newsgroups.iter().map(String::len).sum::<usize>() + headers.newsgroups.len() - 1;
    for (header, value_len) in [
        ("From", headers.from.len()),
        ("Newsgroups", newsgroups_len),
        ("Subject", headers.subject.len()),
        // Written bracketed.
        ("Message-ID", message_id.len() + 2),
    ] {
        let octets = header_line_octets(header, value_len);
        if octets > MAX_HEADER_LINE_OCTETS {
            return Err(PostArticleError::HeaderTooLong { header, octets });
        }
    }
    Ok(())
}

fn check_part(
    part: &PostPart,
    len: u64,
    file_crc32: Option<Option<u32>>,
) -> Result<(), PostArticleError> {
    check_value("yEnc name", part.name)?;
    if !(MIN_LINE_LENGTH..=MAX_LINE_LENGTH).contains(&part.line_length) {
        return Err(PostArticleError::LineLength {
            line_length: part.line_length,
        });
    }
    if len == 0 {
        return Err(PostArticleError::EmptyPart);
    }
    if part.part == 0 || part.part > part.total_parts {
        return Err(PostArticleError::PartNumber {
            part: part.part,
            total_parts: part.total_parts,
        });
    }
    if let Some(file_crc32) = file_crc32 {
        check_file_crc(part, file_crc32)?;
    }
    if part
        .begin
        .checked_add(len)
        .is_none_or(|end| end > part.file_size)
    {
        return Err(PostArticleError::PartOutsideFile {
            begin: part.begin,
            len,
            file_size: part.file_size,
        });
    }
    // The body's first line is held to a header line's bound.
    let octets = ybegin_line_octets(part);
    if octets > MAX_HEADER_LINE_OCTETS {
        return Err(PostArticleError::YbeginTooLong { octets });
    }
    Ok(())
}

// The file CRC32 rules: required on the last part of a file of several
// parts, refused on any other part.
fn check_file_crc(part: &PostPart, file_crc32: Option<u32>) -> Result<(), PostArticleError> {
    if part.total_parts > 1 {
        let is_last = part.part == part.total_parts;
        match (is_last, file_crc32) {
            (true, None) => {
                return Err(PostArticleError::FileCrcMissing {
                    part: part.part,
                    total_parts: part.total_parts,
                });
            }
            (false, Some(_)) => {
                return Err(PostArticleError::FileCrcNotLast {
                    part: part.part,
                    total_parts: part.total_parts,
                });
            }
            _ => {}
        }
    }
    Ok(())
}

fn check_value(header: &'static str, value: &str) -> Result<(), PostArticleError> {
    if value.is_empty() {
        return Err(PostArticleError::EmptyValue { header });
    }
    if value.bytes().any(|byte| matches!(byte, b'\r' | b'\n' | 0)) {
        return Err(PostArticleError::ForbiddenByte { header });
    }
    Ok(())
}

// `local@domain`: one `@`, something on each side, and no whitespace or angle
// bracket anywhere.
fn check_message_id(message_id: &str) -> Result<(), PostArticleError> {
    let well_formed = !message_id
        .chars()
        .any(|ch| ch.is_whitespace() || ch == '<' || ch == '>')
        && message_id.split_once('@').is_some_and(|(local, domain)| {
            !local.is_empty() && !domain.is_empty() && !domain.contains('@')
        });
    if well_formed {
        Ok(())
    } else {
        Err(PostArticleError::BadMessageId)
    }
}

fn header_line(out: &mut Vec<u8>, name: &str, value: &str) {
    out.extend_from_slice(name.as_bytes());
    out.extend_from_slice(b": ");
    out.extend_from_slice(value.as_bytes());
    out.extend_from_slice(b"\r\n");
}

// The message-id with one enclosing pair of angle brackets removed.
fn bare_message_id(message_id: &str) -> &str {
    message_id
        .strip_prefix('<')
        .and_then(|inner| inner.strip_suffix('>'))
        .unwrap_or(message_id)
}

const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

// RFC 5322 date-time in UTC, for example `Mon, 07 Dec 2026 19:00:00 +0000`.
fn write_rfc5322_date(out: &mut Vec<u8>, unix: u64) {
    let days = unix / 86_400;
    let seconds = unix % 86_400;
    let (year, month, day) = civil_from_days(days);
    // 1970-01-01 was a Thursday.
    let weekday = WEEKDAYS[((days + 4) % 7) as usize];
    let _ = write!(
        out,
        "{weekday}, {day:02} {} {year:04} {:02}:{:02}:{:02} +0000",
        MONTHS[(month - 1) as usize],
        seconds / 3600,
        seconds % 3600 / 60,
        seconds % 60,
    );
}

// Year, month (1..=12) and day (1..=31) of a count of days since
// 1970-01-01, in the proleptic Gregorian calendar.
fn civil_from_days(days: u64) -> (u64, u64, u64) {
    // Count from 0000-03-01, so the leap day ends each 400-year era.
    let z = days + 719_468;
    let era = z / 146_097;
    let day_of_era = z % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests;
