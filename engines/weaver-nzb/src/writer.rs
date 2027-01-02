// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt::Write as _;

use crate::error::{NzbError, NzbField, NzbWriteRefusal};
use crate::parser::{MAX_DECLARED_BYTES, MAX_NZB_FILES, MAX_NZB_SEGMENTS, MAX_NZB_XML_BYTES};
use crate::types::{Nzb, NzbFile, NzbSegment};

// A segment's declared bytes must stay below this. An encoded article is far
// smaller; a value this large is a mistake, not a part.
pub const SEGMENT_BYTES_LIMIT: u32 = 8 * 1024 * 1024;

const PROLOGUE: &str = concat!(
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n",
    "<!DOCTYPE nzb PUBLIC \"-//newzBin//DTD NZB 1.1//EN\" ",
    "\"http://www.newzbin.com/DTD/nzb/nzb-1.1.dtd\">\n",
    "<nzb xmlns=\"http://www.newzbin.com/DTD/2003/nzb\">\n",
);

// Write `nzb` as an NZB 1.1 document: UTF-8, tab indented, `\n` line ends,
// the same bytes for the same value. Refuses a document Weaver's parser would
// refuse or change, as far as the refusals below reach; see `NzbWriteRefusal`.
pub fn write_nzb(nzb: &Nzb) -> Result<Vec<u8>, NzbError> {
    check_limits(nzb)?;
    for (index, file) in nzb.files.iter().enumerate() {
        check_file(index, file)?;
    }

    let mut out = String::with_capacity(estimated_len(nzb));
    out.push_str(PROLOGUE);
    write_head(&mut out, nzb)?;
    for (index, file) in nzb.files.iter().enumerate() {
        write_file(&mut out, index, file)?;
    }
    out.push_str("</nzb>\n");

    if out.len() > MAX_NZB_XML_BYTES {
        return Err(NzbError::Unwritable {
            field: NzbField::Document,
            file: None,
            refusal: NzbWriteRefusal::DocumentTooLarge {
                bytes: out.len(),
                limit: MAX_NZB_XML_BYTES,
            },
        });
    }
    Ok(out.into_bytes())
}

fn check_limits(nzb: &Nzb) -> Result<(), NzbError> {
    let document = |refusal| NzbError::Unwritable {
        field: NzbField::Document,
        file: None,
        refusal,
    };
    if nzb.files.is_empty() {
        return Err(NzbError::EmptyNzb);
    }
    if nzb.files.len() > MAX_NZB_FILES {
        return Err(document(NzbWriteRefusal::TooManyFiles {
            count: nzb.files.len(),
            limit: MAX_NZB_FILES,
        }));
    }
    let mut segments = 0usize;
    let mut declared = 0u64;
    for segment in nzb.files.iter().flat_map(|file| &file.segments) {
        // The parser counts every message-ID it holds against its cap.
        segments = segments.saturating_add(segment.message_ids.len());
        declared = declared.saturating_add(u64::from(segment.bytes));
    }
    if segments > MAX_NZB_SEGMENTS {
        return Err(document(NzbWriteRefusal::TooManySegments {
            count: segments,
            limit: MAX_NZB_SEGMENTS,
        }));
    }
    if declared > MAX_DECLARED_BYTES {
        return Err(document(NzbWriteRefusal::DeclaredBytes {
            total: declared,
            limit: MAX_DECLARED_BYTES,
        }));
    }
    Ok(())
}

fn check_file(index: usize, file: &NzbFile) -> Result<(), NzbError> {
    let refuse = |field, refusal| NzbError::Unwritable {
        field,
        file: Some(index),
        refusal,
    };
    if file.poster.is_empty() {
        return Err(refuse(NzbField::Poster, NzbWriteRefusal::Empty));
    }
    if file.subject.is_empty() {
        return Err(refuse(NzbField::Subject, NzbWriteRefusal::Empty));
    }
    if file.groups.is_empty() {
        return Err(refuse(NzbField::Groups, NzbWriteRefusal::Empty));
    }
    if file.segments.is_empty() {
        return Err(refuse(NzbField::Segments, NzbWriteRefusal::NoSegments));
    }
    for segment in &file.segments {
        if segment.message_ids.is_empty()
            || segment
                .message_ids
                .iter()
                .any(|id| unbracketed(id).is_empty())
        {
            return Err(refuse(
                NzbField::MessageId,
                NzbWriteRefusal::NoMessageId {
                    number: segment.number,
                },
            ));
        }
        if segment.bytes == 0 || segment.bytes >= SEGMENT_BYTES_LIMIT {
            return Err(refuse(
                NzbField::Bytes,
                NzbWriteRefusal::SegmentBytes {
                    number: segment.number,
                    bytes: segment.bytes,
                },
            ));
        }
    }
    Ok(())
}

fn write_head(out: &mut String, nzb: &Nzb) -> Result<(), NzbError> {
    let meta = &nzb.meta;
    let passwords = meta.password.iter().chain(
        meta.passwords
            .iter()
            .filter(|password| meta.password.as_ref() != Some(*password)),
    );
    let mut entries = meta
        .title
        .iter()
        .map(|title| ("title", NzbField::Title, title.as_str()))
        .chain(passwords.map(|password| ("password", NzbField::Password, password.as_str())))
        .chain(
            meta.tags
                .iter()
                .map(|(key, value)| (key.as_str(), NzbField::Tag, value.as_str())),
        )
        .peekable();
    if entries.peek().is_none() {
        return Ok(());
    }

    out.push_str("\t<head>\n");
    for (key, field, value) in entries {
        out.push_str("\t\t<meta type=\"");
        escape(out, key).map_err(|refusal| head_refusal(key_field(field), refusal))?;
        out.push_str("\">");
        escape(out, value).map_err(|refusal| head_refusal(field, refusal))?;
        out.push_str("</meta>\n");
    }
    out.push_str("\t</head>\n");
    Ok(())
}

fn key_field(field: NzbField) -> NzbField {
    match field {
        NzbField::Tag => NzbField::TagKey,
        other => other,
    }
}

fn head_refusal(field: NzbField, refusal: NzbWriteRefusal) -> NzbError {
    NzbError::Unwritable {
        field,
        file: None,
        refusal,
    }
}

fn write_file(out: &mut String, index: usize, file: &NzbFile) -> Result<(), NzbError> {
    let refuse = |field| {
        move |refusal| NzbError::Unwritable {
            field,
            file: Some(index),
            refusal,
        }
    };

    out.push_str("\t<file poster=\"");
    escape(out, &file.poster).map_err(refuse(NzbField::Poster))?;
    let _ = write!(out, "\" date=\"{}\" subject=\"", file.date);
    escape(out, &file.subject).map_err(refuse(NzbField::Subject))?;
    out.push_str("\">\n\t\t<groups>\n");
    for group in &file.groups {
        out.push_str("\t\t\t<group>");
        escape(out, group).map_err(refuse(NzbField::Group))?;
        out.push_str("</group>\n");
    }
    out.push_str("\t\t</groups>\n\t\t<segments>\n");

    let mut segments: Vec<&NzbSegment> = file.segments.iter().collect();
    segments.sort_by_key(|segment| segment.number);
    for segment in segments {
        for id in &segment.message_ids {
            let _ = write!(
                out,
                "\t\t\t<segment bytes=\"{}\" number=\"{}\">",
                segment.bytes, segment.number
            );
            escape(out, unbracketed(id)).map_err(refuse(NzbField::MessageId))?;
            out.push_str("</segment>\n");
        }
    }
    out.push_str("\t\t</segments>\n\t</file>\n");
    Ok(())
}

// A message-ID without one enclosing pair of angle brackets.
fn unbracketed(id: &str) -> &str {
    id.strip_prefix('<')
        .and_then(|rest| rest.strip_suffix('>'))
        .unwrap_or(id)
}

// Append `text` escaped for element text and for a double-quoted attribute
// value alike. Tab, line feed and carriage return are written as character
// references so the reader keeps them as they were. A character XML 1.0 does
// not allow is refused.
fn escape(out: &mut String, text: &str) -> Result<(), NzbWriteRefusal> {
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\t' => out.push_str("&#9;"),
            '\n' => out.push_str("&#10;"),
            '\r' => out.push_str("&#13;"),
            '\u{0}'..='\u{1f}' | '\u{fffe}' | '\u{ffff}' => {
                return Err(NzbWriteRefusal::ForbiddenCharacter(u32::from(ch)));
            }
            other => out.push(other),
        }
    }
    Ok(())
}

fn estimated_len(nzb: &Nzb) -> usize {
    nzb.files
        .iter()
        .map(|file| {
            let ids: usize = file
                .segments
                .iter()
                .flat_map(|segment| &segment.message_ids)
                .map(|id| id.len() + 64)
                .sum();
            file.subject.len() + file.poster.len() + 128 + ids
        })
        .sum::<usize>()
        .saturating_add(PROLOGUE.len() + 256)
        .min(MAX_NZB_XML_BYTES)
}

#[cfg(test)]
mod tests;
