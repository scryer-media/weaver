// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Store-or-compress decisions for 7z members, taken from file contents.
//!
//! A member is stored when it is empty, when its head carries an archive or
//! compressed-stream signature, or when it is compressed media (images,
//! audio, video and web fonts that are already compressed). Every other
//! member is compressed. Detection reads magic bytes only; a file name never
//! decides.
//!
//! Reads are bounded: [`HEAD_BYTES`] per file, up to [`BYTES_PER_FILE`] when
//! an ID3 tag must be skipped, and [`TOTAL_BYTES`] for one job. A file past
//! the job budget is compressed, as an unknown file is.

use std::io;
use std::path::Path;

use crate::files::{SourceFile, SourceFiles};

/// Bytes read from the start of each member.
pub const HEAD_BYTES: usize = 4096;
/// Most bytes read from one member.
pub const BYTES_PER_FILE: usize = 65_536;
/// Most bytes read for one job's members.
pub const TOTAL_BYTES: u64 = 32 * 1024 * 1024;

/// What a member's head says it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// No bytes at all.
    Empty,
    /// Already-compressed images, audio, video or fonts.
    CompressedMedia,
    /// An archive or compressed stream.
    CompressedArchive,
    /// Uncompressed PCM or float WAV audio.
    RawAudio,
    /// Uncompressed bitmap pixels.
    RawImage,
    /// Valid text with no binary control bytes.
    Text,
    /// An executable or shared-code image.
    Executable,
    /// Nothing reliable in the sample, or the job's read budget was spent.
    Unknown,
}

impl Kind {
    /// Whether a member of this kind is stored rather than compressed.
    #[must_use]
    pub const fn stored(self) -> bool {
        matches!(
            self,
            Self::Empty | Self::CompressedMedia | Self::CompressedArchive
        )
    }
}

/// The detection for one sample of a file's head.
///
/// `sample` is the start of the file; `file_size` is the whole file's
/// length. A sample longer than [`BYTES_PER_FILE`] is cut to it.
#[must_use]
pub fn detect(sample: &[u8], file_size: u64) -> Kind {
    let bytes = &sample[..sample.len().min(BYTES_PER_FILE)];
    if file_size == 0 {
        return Kind::Empty;
    }
    if container(bytes) {
        return Kind::CompressedArchive;
    }
    if executable(bytes) {
        return Kind::Executable;
    }
    if raw_audio(bytes) {
        return Kind::RawAudio;
    }
    if raw_bitmap(bytes) {
        return Kind::RawImage;
    }
    match media_type(bytes) {
        Some(Media::Compressed) => return Kind::CompressedMedia,
        Some(Media::Other) => return Kind::Unknown,
        None => {}
    }
    let complete = file_size <= bytes.len() as u64;
    if text_sample(bytes, complete) {
        return Kind::Text;
    }
    Kind::Unknown
}

/// Reads one budget of member heads and detects each.
pub struct Sniffer {
    budget: u64,
}

impl Default for Sniffer {
    fn default() -> Self {
        Self::new()
    }
}

impl Sniffer {
    /// A sniffer with the whole job budget.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            budget: TOTAL_BYTES,
        }
    }

    /// Detects one member, `name` below `files`. Blocking: call it off the async runtime.
    ///
    /// # Errors
    /// The member cannot be opened or read.
    pub fn sniff(
        &mut self,
        files: &dyn SourceFiles,
        name: &Path,
        file_size: u64,
    ) -> io::Result<Kind> {
        if file_size == 0 {
            return Ok(Kind::Empty);
        }
        let file = files.open(name)?;
        let head = self.read(&*file, 0, HEAD_BYTES, file_size)?;
        let Some(head) = head else {
            return Ok(Kind::Unknown);
        };
        let Some(end) = id3_end(&head) else {
            return Ok(detect(&head, file_size));
        };
        // The tag's end lies past the head: read the bytes after it, as a
        // detector that skips ID3 tags does, within the per-file bound.
        if end >= head.len() && end < BYTES_PER_FILE && (end as u64) < file_size {
            let want = (BYTES_PER_FILE - end).min(HEAD_BYTES);
            if let Some(after) = self.read(&*file, end as u64, want, file_size)? {
                // A container after the tag is recognised but not media.
                let media =
                    !container(&after) && matches!(media_type(&after), Some(Media::Compressed));
                return Ok(if media {
                    Kind::CompressedMedia
                } else {
                    Kind::Unknown
                });
            }
        }
        Ok(detect(&head, file_size))
    }

    fn read(
        &mut self,
        file: &dyn SourceFile,
        at: u64,
        want: usize,
        file_size: u64,
    ) -> io::Result<Option<Vec<u8>>> {
        let left = file_size.saturating_sub(at);
        let len = (want as u64).min(left);
        if len > self.budget {
            self.budget = 0;
            return Ok(None);
        }
        self.budget -= len;
        let mut bytes = vec![0_u8; usize::try_from(len).unwrap_or(want)];
        let mut filled = 0;
        while filled < bytes.len() {
            let read = file.read_at(at + filled as u64, &mut bytes[filled..])?;
            if read == 0 {
                break;
            }
            filled += read;
        }
        bytes.truncate(filled);
        Ok(Some(bytes))
    }
}

fn at(bytes: &[u8], offset: usize, text: &[u8]) -> bool {
    bytes.get(offset..offset + text.len()) == Some(text)
}

fn u16_le(bytes: &[u8], offset: usize) -> Option<u16> {
    Some(u16::from_le_bytes(
        bytes.get(offset..offset + 2)?.try_into().ok()?,
    ))
}

fn u32_le(bytes: &[u8], offset: usize) -> Option<u32> {
    Some(u32::from_le_bytes(
        bytes.get(offset..offset + 4)?.try_into().ok()?,
    ))
}

/// Archive and compressed-stream signatures. Contents are never decoded.
fn container(bytes: &[u8]) -> bool {
    const SIGNATURES: [&[u8]; 10] = [
        &[0x50, 0x4b, 3, 4],
        &[0x50, 0x4b, 5, 6],
        &[0x50, 0x4b, 7, 8],
        &[0x1f, 0x8b],
        &[0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c],
        &[0x52, 0x61, 0x72, 0x21, 0x1a, 0x07],
        &[0xfd, 0x37, 0x7a, 0x58, 0x5a, 0],
        &[0x42, 0x5a, 0x68],
        &[0x28, 0xb5, 0x2f, 0xfd],
        &[4, 0x22, 0x4d, 0x18],
    ];
    SIGNATURES.iter().any(|magic| bytes.starts_with(magic))
}

/// ELF, PE (MZ) and Mach-O heads. The kind only; no instruction filter is
/// chosen, since compressed members use plain LZMA2.
fn executable(bytes: &[u8]) -> bool {
    if bytes.starts_with(&[0x7f, b'E', b'L', b'F']) || bytes.starts_with(b"MZ") {
        return true;
    }
    let Some(magic) = bytes.get(..4) else {
        return false;
    };
    let magic = u32::from_be_bytes([magic[0], magic[1], magic[2], magic[3]]);
    [0xfeed_face, 0xcefa_edfe, 0xfeed_facf, 0xcffa_edfe].contains(&magic)
}

/// A WAV whose format chunk names uncompressed PCM or float samples.
fn raw_audio(bytes: &[u8]) -> bool {
    if bytes.len() < 12 || !at(bytes, 0, b"RIFF") || !at(bytes, 8, b"WAVE") {
        return false;
    }
    let mut pos = 12_usize;
    for _ in 0..64 {
        if pos + 8 > bytes.len() {
            break;
        }
        let Some(size) = u32_le(bytes, pos + 4) else {
            break;
        };
        if at(bytes, pos, b"fmt ") && size >= 16 && pos + 24 <= bytes.len() {
            let field = |offset| u16_le(bytes, pos + offset).unwrap_or(0);
            let (format, channels, bits) = (field(8), field(10), field(22));
            return [1, 3].contains(&format)
                && channels > 0
                && channels <= 32
                && bits > 0
                && bits <= 64
                && bits % 8 == 0
                && u32::from(field(20)) == u32::from(channels) * u32::from(bits / 8);
        }
        let size = size as usize;
        if size > bytes.len() - pos - 8 {
            break;
        }
        pos += 8 + size + size % 2;
    }
    false
}

/// A bitmap with an uncompressed pixel layout.
fn raw_bitmap(bytes: &[u8]) -> bool {
    bytes.len() >= 54
        && at(bytes, 0, b"BM")
        && u32_le(bytes, 14).is_some_and(|header| header >= 40)
        && u32_le(bytes, 30).is_some_and(|compression| [0, 3, 6].contains(&compression))
}

enum Media {
    /// Compressed images, audio, fonts, or a video container other than AVI
    /// and MXF.
    Compressed,
    /// A recognised format whose compressibility the header does not settle.
    Other,
}

/// Where an ID3v2 tag ends, when the bytes start with one.
fn id3_end(bytes: &[u8]) -> Option<usize> {
    if bytes.len() < 10 || !at(bytes, 0, b"ID3") {
        return None;
    }
    let size = bytes[6..10]
        .iter()
        .fold(0_usize, |size, byte| (size << 7) | usize::from(byte & 0x7f));
    let footer = if bytes[5] & 0x10 == 0 { 0 } else { 10 };
    Some(10 + size + footer)
}

/// Recognised media formats, by signature.
fn media_type(bytes: &[u8]) -> Option<Media> {
    if let Some(end) = id3_end(bytes) {
        // Detection continues after the tag. A container there is a
        // recognised format that is not media.
        let after = bytes.get(end..)?;
        if container(after) {
            return Some(Media::Other);
        }
        return media_type(after).or(Some(Media::Other));
    }
    let compressed = Some(Media::Compressed);
    // Images.
    if bytes.starts_with(&[0xff, 0xd8, 0xff])
        || bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a])
        || bytes.starts_with(b"GIF8")
        || (at(bytes, 0, b"RIFF") && at(bytes, 8, b"WEBP"))
        || bytes.starts_with(&[0xff, 0x0a])
        || bytes.starts_with(&[
            0, 0, 0, 0x0c, b'J', b'X', b'L', b' ', 0x0d, 0x0a, 0x87, 0x0a,
        ])
        || bytes.starts_with(&[0x49, 0x49, 0xbc])
        || bytes.starts_with(&[0xff, 0x4f, 0xff, 0x51])
    {
        return compressed;
    }
    if bytes.starts_with(&[
        0, 0, 0, 0x0c, b'j', b'P', b' ', b' ', 0x0d, 0x0a, 0x87, 0x0a,
    ]) {
        // JPEG 2000 family; Motion JPEG 2000 is video. All are compressed.
        return compressed;
    }
    // Audio.
    if bytes.starts_with(b"fLaC")
        || bytes.starts_with(b"MAC ")
        || bytes.starts_with(b"wvpk")
        || bytes.starts_with(&[0x0b, 0x77])
        || bytes.starts_with(b"#!AMR")
    {
        return compressed;
    }
    if bytes.len() >= 2 && bytes[0] == 0xff && bytes[1] & 0xe0 == 0xe0 {
        // MPEG audio frame sync: ADTS AAC, or MPEG layer I, II or III.
        let layer = bytes[1] & 0x06;
        if bytes[1] & 0x16 == 0x10 || layer != 0 {
            return compressed;
        }
    }
    if at(bytes, 0, b"OggS") {
        return Some(ogg(bytes));
    }
    // Fonts.
    if bytes.starts_with(b"wOFF") || bytes.starts_with(b"wOF2") {
        return compressed;
    }
    // Video and ISO media.
    if at(bytes, 4, b"ftyp") {
        return Some(iso_media(bytes));
    }
    if [b"moov", b"mdat", b"free", b"wide"]
        .iter()
        .any(|atom| at(bytes, 4, *atom))
    {
        return compressed;
    }
    if bytes.starts_with(&[0x1a, 0x45, 0xdf, 0xa3])
        || bytes.starts_with(b"FLV\x01")
        || bytes.starts_with(&[0, 0, 1, 0xba])
        || bytes.starts_with(&[0, 0, 1, 0xb3])
        || bytes.starts_with(&[0x30, 0x26, 0xb2, 0x75, 0x8e, 0x66, 0xcf, 0x11])
        || (bytes.len() > 188 && bytes[0] == 0x47 && bytes[188] == 0x47)
        || (bytes.len() > 196 && bytes[4] == 0x47 && bytes[196] == 0x47)
    {
        return compressed;
    }
    if at(bytes, 0, b"RIFF") {
        // WAVE, AVI and other RIFF forms: recognised, not stored.
        return Some(Media::Other);
    }
    None
}

/// Ogg streams: Theora, OGM video, FLAC, Speex, Vorbis and Opus are
/// compressed; any other Ogg stream is not settled by its head.
fn ogg(bytes: &[u8]) -> Media {
    let known: [&[u8]; 6] = [
        b"\x80theora",
        b"\x01video",
        b"\x7fFLAC",
        b"Speex  ",
        b"\x01vorbis",
        b"OpusHead",
    ];
    if known.iter().any(|codec| at(bytes, 28, codec)) {
        Media::Compressed
    } else {
        Media::Other
    }
}

/// ISO base media files, by their major brand.
fn iso_media(bytes: &[u8]) -> Media {
    let Some(brand) = bytes.get(8..12) else {
        // A truncated box is MP4 video.
        return Media::Compressed;
    };
    let brand = String::from_utf8_lossy(brand).replace('\0', " ");
    let brand = brand.trim();
    match brand {
        // Canon raw images and Flash audio/protected forms other than those
        // in the compressed set are recognised but not settled.
        "crx" | "F4P" | "F4B" | "F4A" | "M4P" => Media::Other,
        _ => Media::Compressed,
    }
}

/// Valid UTF-8, or UTF-16 with a byte-order mark, with no binary control
/// bytes. A sample cut inside a character is text when the file goes on.
fn text_sample(bytes: &[u8], complete: bool) -> bool {
    let utf16 = match bytes {
        [0xff, 0xfe, ..] => Some(false),
        [0xfe, 0xff, ..] => Some(true),
        _ => None,
    };
    let control =
        |c: char| matches!(c, '\u{0}'..='\u{8}' | '\u{b}' | '\u{e}'..='\u{1f}' | '\u{7f}');
    if let Some(big) = utf16 {
        let body = &bytes[2..];
        let even = body.len() - body.len() % 2;
        if complete && even != body.len() {
            return false;
        }
        let units = body[..even].as_chunks::<2>().0.iter().map(|&pair| {
            if big {
                u16::from_be_bytes(pair)
            } else {
                u16::from_le_bytes(pair)
            }
        });
        let mut text = String::new();
        let decoded: Vec<_> = char::decode_utf16(units).collect();
        let count = decoded.len();
        for (index, unit) in decoded.into_iter().enumerate() {
            match unit {
                Ok(c) => text.push(c),
                // A lone high surrogate at the cut is the rest of the file.
                Err(error)
                    if !complete
                        && index + 1 == count
                        && (0xd800..0xdc00).contains(&error.unpaired_surrogate()) => {}
                Err(_) => return false,
            }
        }
        return !text.is_empty() && !text.chars().any(control);
    }
    let text = match std::str::from_utf8(bytes) {
        Ok(text) => text,
        Err(error) if !complete && error.error_len().is_none() => {
            // Only the cut is incomplete.
            std::str::from_utf8(&bytes[..error.valid_up_to()]).unwrap_or_default()
        }
        Err(_) => return false,
    };
    !text.is_empty() && !text.chars().any(control)
}

#[cfg(test)]
mod tests;
