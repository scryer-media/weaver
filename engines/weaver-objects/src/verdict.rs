// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What an extraction failure means for the job, decided where the failure is
// still a typed library error.
//
// No supplied password opens it (`NeedsPassword`); the
// archive's bytes are wrong, a checksum that does not match, a block that
// does not decode, a read that came back short, so a repair of those bytes
// can change the answer (`Unrepairable` until one does); structural ZIP
// validation rejects it (`InvalidArchive`); or the format is unsupported.
//

use std::io;

use ::zip::result::ZipError;
use weaver_graph::{Emit, Why};

// The text of the error that ended a run, as `Emit::Failed` carries it to
// the job's log: at most `FAILED_TEXT` bytes, cut at a character.
const FAILED_TEXT: usize = 512;

pub(crate) fn failed(text: &str) -> String {
    let mut end = text.len().min(FAILED_TEXT);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

const PASSWORD: Emit = Emit::NeedsPassword;
const DAMAGED: Emit = Emit::Refuse(Why::Unrepairable);
const TERMINAL: Emit = Emit::Refuse(Why::Unsupported);

// What a run's failure says when the run decodes under a password: a
// failure that would ask for one, under a password the header or a stored
// folder proved (`proven`), is damage in the bytes, as in a plain folder.
// A different password per folder is not catered for: the proven one is the
// password.
pub(crate) fn sevenz_under(error: &sevenz_turbo::Error, proven: bool) -> Emit {
    match sevenz(error) {
        Emit::NeedsPassword if proven => DAMAGED,
        said => said,
    }
}

// Both the sparse header reader and a full decode must distinguish a
// resource refusal from damage or a rejected password.
pub(crate) fn sevenz_size(error: &sevenz_turbo::Error) -> Option<Why> {
    use sevenz_turbo::Error;
    match error {
        Error::EndHeaderTooLarge {
            limit_bytes,
            declared_bytes,
        } => Some(Why::TooLarge {
            needed: Some(*declared_bytes),
            allowed: Some(*limit_bytes),
        }),
        Error::MaxMemLimited { max_kb, actaul_kb } => Some(Why::TooLarge {
            needed: (*actaul_kb as u64).checked_mul(1024),
            allowed: (*max_kb as u64).checked_mul(1024),
        }),
        // The folder's coders need more memory than a decode may hold.
        Error::MemoryLimited {
            limit_bytes,
            required_bytes,
        } => Some(Why::TooLarge {
            needed: Some(*required_bytes),
            allowed: Some(*limit_bytes),
        }),
        // Header allocations and windows refused before borrowing.
        Error::LimitExceeded {
            what: sevenz_turbo::Limit::MemoryBytes | sevenz_turbo::Limit::LentWindowBytes,
            limit,
            requested,
        } => Some(Why::TooLarge {
            needed: Some(*requested),
            allowed: Some(*limit),
        }),
        _ => None,
    }
}

pub(crate) fn sevenz(error: &sevenz_turbo::Error) -> Emit {
    use sevenz_turbo::{BlockErrorKind, Error};
    if let Some(why) = sevenz_size(error) {
        return Emit::Refuse(why);
    }
    match error {
        // A decode that fails under a candidate key, or a checksum of an
        // enciphered folder that fails, says the key or the bytes are wrong,
        // and a run reads bytes no repair has verified yet. With nothing to
        // prove the key it is taken as the key, and the next candidate is
        // tried; a repair landing behind what the run read sends the job's
        // cursor back to the first candidate (`Passwords::rewind`), so a
        // candidate failed on damage is tried again on the repaired bytes.
        // Under a key the store proved, it is the bytes: `sevenz_under`.
        Error::PasswordRequired | Error::MaybeBadPassword(_) => PASSWORD,
        Error::BlockDecode {
            kind: BlockErrorKind::Corrupted | BlockErrorKind::ChecksumMismatch,
            ..
        } => DAMAGED,
        // A block carries the error it failed on, so its cause answers; a
        // read that came back wrong or short inside it is damage in the block.
        Error::BlockDecode { cause, .. } => match cause.as_ref() {
            Error::Io(error, _)
                if matches!(
                    error.kind(),
                    io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof
                ) =>
            {
                DAMAGED
            }
            cause => sevenz(cause),
        },
        Error::ChecksumVerificationFailed | Error::NextHeaderCrcMismatch | Error::Corrupted(_) => {
            DAMAGED
        }
        // A window the run's lender refused: a filesystem's refusal asks for
        // the window in RAM, any other stands.
        Error::WindowAllocatorFailed { bytes, error } => {
            Emit::Refuse(crate::lent::refused(*bytes, error.kind(), None))
        }
        Error::Io(error, _) | Error::FileOpen(error, _) => self::io(error),
        _ => TERMINAL,
    }
}

// A decode that needs more memory than it may hold, from an I/O error: an
// LZMA decoder's limit, with the sizes it states, memory the allocator
// would not give, which states none, or a window the run's lender would not
// lend (`crate::lent::refused`).
pub(crate) fn too_large(error: &io::Error) -> Option<Why> {
    use lzma_turbo::xz::{XzError, XzErrorKind};
    let limit = |error: &lzma_turbo::Error| match *error {
        lzma_turbo::Error::MemoryLimit { needed, limit, .. } => Some(Why::TooLarge {
            needed: Some(needed),
            allowed: Some(limit),
        }),
        _ => None,
    };
    let inner = error.get_ref();
    // A dictionary the run's lender refused, as lzma-turbo's readers hand
    // the lender's own error back.
    if let Some(error) =
        inner.and_then(|inner| inner.downcast_ref::<lzma_turbo::WindowAllocError>())
    {
        return Some(crate::lent::refused(
            error.needed(),
            error.allocator_error().kind(),
            None,
        ));
    }
    if let Some(error) = inner.and_then(|inner| inner.downcast_ref::<XzError>()) {
        match &error.kind {
            XzErrorKind::MemoryLimit { needed, limit, .. } => {
                return Some(Why::TooLarge {
                    needed: Some(*needed),
                    allowed: Some(*limit),
                });
            }
            XzErrorKind::Lzma(error) => {
                if let Some(why) = limit(error) {
                    return Some(why);
                }
            }
            // A dictionary the run's lender refused, read again from a
            // reader that already failed on it: a filesystem's refusal asks
            // for the window in RAM, any other stands.
            XzErrorKind::WindowAlloc { needed, kind, .. } => {
                return Some(crate::lent::refused(*needed, *kind, None));
            }
            _ => {}
        }
    }
    if let Some(why) = inner
        .and_then(|inner| inner.downcast_ref::<lzma_turbo::Error>())
        .and_then(limit)
    {
        return Some(why);
    }
    (error.kind() == io::ErrorKind::OutOfMemory).then_some(Why::TooLarge {
        needed: None,
        allowed: None,
    })
}

// An entry the library refuses to open without a password is the zip form of
// an encrypted member no supplied password decrypts.
pub(crate) fn zip(error: &ZipError) -> Emit {
    match error {
        ZipError::Io(error) => self::io(error),
        ZipError::InvalidPassword => PASSWORD,
        ZipError::UnsupportedArchive(why) if *why == ZipError::PASSWORD_REQUIRED => PASSWORD,
        ZipError::InvalidArchive(detail) if zip_8_6_unicode_extra_field_checksum(detail) => DAMAGED,
        ZipError::InvalidArchive(_) => Emit::Refuse(Why::InvalidArchive),
        _ => TERMINAL,
    }
}

// A read that failed inside an entry.
pub(crate) fn zip_read(error: &io::Error, encrypted: bool) -> Emit {
    match error.kind() {
        // A run reads verified bytes only, so a checksum that fails in
        // enciphered content cannot be damage: what is left is the key.
        io::ErrorKind::InvalidData if encrypted => PASSWORD,
        _ => self::io(error),
    }
}

// An I/O error: from the typed error it carries when it carries one, and from
// the rendering of a crate that hands its cause over only as text.
pub(crate) fn io(error: &io::Error) -> Emit {
    if let Some(inner) = error.get_ref() {
        if let Some(error) = inner.downcast_ref::<sevenz_turbo::Error>() {
            return sevenz(error);
        }
        if let Some(error) = inner.downcast_ref::<ZipError>() {
            return zip(error);
        }
        if let Some(error) = inner.downcast_ref::<io::Error>() {
            return self::io(error);
        }
    }
    if let Some(why) = too_large(error) {
        return Emit::Refuse(why);
    }
    let text = error.to_string();
    let damaged = std_read_exact_eof(&text)
        || zstd_0_13_checksum_mismatch(&text)
        || zip_8_6_crc32_mismatch(error);
    if damaged { DAMAGED } else { TERMINAL }
}

// Causes that reach weaver only as rendered text. Each reads one crate's
// rendering of one cause, because that crate hands the cause over as text and
// nothing else, and each is pinned by a test against the rendering the pinned
// crate version produces, so a bump that rewords it fails the test rather
// than moving a failure from one answer to another.

// std: `Read::read_exact` past the end of its reader. Its error is a constant
// with no typed cause beyond `UnexpectedEof`, which other short reads share
// with their own wording. Matched as a substring because a reader may embed it
// in a message of its own.
fn std_read_exact_eof(text: &str) -> bool {
    text.contains("failed to fill whole buffer")
}

// zstd 0.13 (libzstd 1.5.7): a frame whose content checksum does not match
// is an `io::Error` carrying `ZSTD_getErrorName`'s text. zstd exposes no
// typed error code through its `Read` adapters.
fn zstd_0_13_checksum_mismatch(text: &str) -> bool {
    text.contains("Restored data doesn't match checksum")
}

// zip 8.6.0: a member whose CRC-32 does not match is an `InvalidData`
// `io::Error` with this text, raised from its `Crc32Reader`.
fn zip_8_6_crc32_mismatch(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::InvalidData && error.to_string().contains("Invalid checksum")
}

// zip 8.6.0: an Info-ZIP Unicode extra field whose CRC-32 does not match the
// name it shadows is `ZipError::InvalidArchive` with this detail.
fn zip_8_6_unicode_extra_field_checksum(detail: &str) -> bool {
    detail.starts_with("CRC32 checksum failed on Unicode extra field")
}

#[cfg(test)]
mod tests;
