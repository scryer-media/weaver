// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The job's 7z archive, written to its staging folder.
//
// In 7z mode the inputs go into one archive, `{job}.7z`, never split. Its
// entries carry each file's name and bytes and nothing else: no times and no
// attributes, so the same inputs make the same archive every time and a
// resumed run can write it again byte for byte. Empty files and empty
// folders go in as entries of their own. Each input is read through a
// reader that stops at a cancel and yields exactly the bytes the plan
// recorded, so a cancel lands within one read, and a file that grew or
// shrank is refused rather than archived.

use std::cell::RefCell;
use std::fs::File;
use std::io::Read;
use std::path::Path;

use sevenz_turbo::encoder_options::{EncoderOptions, Lzma2Options, ZstandardOptions};
use sevenz_turbo::{
    ArchiveEntry, ArchiveWriter, EncoderConfiguration, EncoderMethod, SourceReader,
};
use thiserror::Error;

use crate::cancel::PostCancel;
use crate::walk::{WalkedFile, open_walked};

// The levels each codec takes.
pub const MAX_LZMA2_LEVEL: u8 = 9;
pub const MIN_ZSTD_LEVEL: u8 = 1;
pub const MAX_ZSTD_LEVEL: u8 = 22;

// How the archive codes its bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SevenZCodec {
    Store,
    Lzma2 { level: u8 },
    Zstd { level: u8 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SevenZSettings {
    pub codec: SevenZCodec,
    // One folder for every file, rather than one folder per file.
    pub solid: bool,
}

impl Default for SevenZSettings {
    fn default() -> Self {
        Self {
            codec: SevenZCodec::Store,
            solid: false,
        }
    }
}

// What is posted: the inputs as they are, or one 7z archive of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Packaging {
    #[default]
    Direct,
    SevenZ(SevenZSettings),
}

// The archive's file name for a job.
pub fn archive_name(job: &str) -> String {
    format!("{job}.7z")
}

// The signature header every archive starts with.
const SIGNATURE_BYTES: u64 = 32;
// The header's own records, and each entry's records beside its name: sizes,
// CRC, folder and coder records.
const HEADER_BYTES: u64 = 256;
const HEADER_PER_ENTRY: u64 = 64;
// A compressing coder's framing on bytes it cannot shrink: one part in this
// many, and a fixed amount per folder.
const FRAMING_SHARE: u64 = 1024;
const FRAMING_PER_FOLDER: u64 = 64;

// What goes into an archive.
#[derive(Debug, Clone, Copy)]
pub struct ArchiveInputs<'a> {
    pub files: &'a [WalkedFile],
    pub empty_files: &'a [String],
    pub empty_dirs: &'a [String],
}

// The most bytes the archive of these entries can take. A stored archive is
// its payload and its header; a compressing codec is booked at the same, as
// if nothing compressed, with room for the framing it adds to bytes it
// cannot shrink.
pub fn archive_estimate(inputs: ArchiveInputs<'_>, settings: &SevenZSettings) -> u64 {
    let ArchiveInputs {
        files,
        empty_files,
        empty_dirs,
    } = inputs;
    let payload: u64 = files.iter().map(|file| file.size).sum();
    let entries = (files.len() + empty_files.len() + empty_dirs.len()) as u64;
    // Names are stored as UTF-16 with a terminator.
    let names: u64 = files
        .iter()
        .map(|file| file.name.as_str())
        .chain(empty_files.iter().map(String::as_str))
        .chain(empty_dirs.iter().map(String::as_str))
        .map(|name| 2 * (name.encode_utf16().count() as u64 + 1))
        .sum();
    let framing = match settings.codec {
        SevenZCodec::Store => 0,
        SevenZCodec::Lzma2 { .. } | SevenZCodec::Zstd { .. } => {
            let folders = if settings.solid {
                1
            } else {
                files.len() as u64
            };
            payload / FRAMING_SHARE + folders * FRAMING_PER_FOLDER
        }
    };
    SIGNATURE_BYTES + HEADER_BYTES + entries * HEADER_PER_ENTRY + names + payload + framing
}

#[derive(Debug, Error)]
pub enum ArchiveError {
    #[error("7z: {0}")]
    SevenZ(sevenz_turbo::Error),
    #[error("{name}: {source}")]
    Read {
        name: String,
        source: std::io::Error,
    },
    #[error("{name} changed since the job was planned")]
    InputChanged { name: String },
    #[error("cancelled")]
    Cancelled,
}

// The coder chain for `codec`. LZMA2 codes on `lzma2_threads` threads.
pub(crate) fn content_methods(codec: SevenZCodec, lzma2_threads: u32) -> EncoderConfiguration {
    match codec {
        SevenZCodec::Store => EncoderConfiguration::new(EncoderMethod::COPY),
        SevenZCodec::Lzma2 { level } => {
            let options = if lzma2_threads > 1 {
                Lzma2Options::from_level_mt(u32::from(level), lzma2_threads, 0)
            } else {
                Lzma2Options::from_level(u32::from(level))
            };
            EncoderConfiguration::new(EncoderMethod::LZMA2)
                .with_options(EncoderOptions::Lzma2(options))
        }
        SevenZCodec::Zstd { level } => EncoderConfiguration::new(EncoderMethod::ZSTD).with_options(
            EncoderOptions::Zstd(ZstandardOptions::from_level(u32::from(level))),
        ),
    }
}

// The bytes the LZMA2 coder holds at `level` on one thread: its dictionary,
// match finder tables, probability arrays and block buffers, as the coder
// sevenz-turbo writes with estimates them for the props sevenz-turbo gives
// the level. None for the other codecs, which hold a fixed few megabytes.
pub fn lzma2_memory_bytes(codec: SevenZCodec) -> Option<u64> {
    let SevenZCodec::Lzma2 { level } = codec else {
        return None;
    };
    let props = lzma_turbo::LzmaEncProps::new().with_level(u32::from(level.min(MAX_LZMA2_LEVEL)));
    // A level's props are always in range; a refusal is counted as all memory.
    Some(
        lzma_turbo::Lzma2Encoder::new(&props)
            .map_or(u64::MAX, |mut encoder| encoder.mem_usage_per_thread()),
    )
}

// The LZMA2 thread count the job's archive is written with. One thread
// codes one stream, the same bytes on every machine; more threads code
// dictionary-sized blocks apart, the same at any count above one but not
// the bytes one thread writes.
pub(crate) const LZMA2_THREADS: u32 = 1;

// Write the archive of `inputs` to `path`. `file_done` is told each file's
// index once all of its bytes are read.
pub(crate) fn write_archive(
    path: &Path,
    inputs: ArchiveInputs<'_>,
    settings: &SevenZSettings,
    cancel: &PostCancel,
    file_done: &dyn Fn(usize),
) -> Result<(), ArchiveError> {
    write_archive_with(path, inputs, settings, LZMA2_THREADS, cancel, file_done)
}

pub(crate) fn write_archive_with(
    path: &Path,
    inputs: ArchiveInputs<'_>,
    settings: &SevenZSettings,
    lzma2_threads: u32,
    cancel: &PostCancel,
    file_done: &dyn Fn(usize),
) -> Result<(), ArchiveError> {
    let ArchiveInputs {
        files,
        empty_files,
        empty_dirs,
    } = inputs;
    if cancel.is_cancelled() {
        return Err(ArchiveError::Cancelled);
    }
    let mut writer = ArchiveWriter::create(path).map_err(ArchiveError::SevenZ)?;
    writer.set_content_methods(vec![content_methods(settings.codec, lzma2_threads)]);
    let failure = RefCell::new(None);
    let readers = files.iter().enumerate().map(|(index, file)| InputReader {
        file,
        index,
        open: None,
        done: false,
        left: file.size,
        cancel,
        failure: &failure,
        file_done,
    });
    let entry = |file: &WalkedFile| {
        let mut entry = ArchiveEntry::new_file(&file.name);
        entry.size = file.size;
        entry
    };
    let pushed = if settings.solid {
        writer
            .push_archive_entries(
                files.iter().map(entry).collect(),
                readers.map(SourceReader::new).collect(),
            )
            .map(|_| ())
    } else {
        let mut pushed = Ok(());
        for (file, reader) in files.iter().zip(readers) {
            if cancel.is_cancelled() {
                return Err(ArchiveError::Cancelled);
            }
            pushed = writer
                .push_archive_entry(entry(file), Some(reader))
                .map(|_| ());
            if pushed.is_err() {
                break;
            }
        }
        pushed
    };
    if let Err(error) = pushed {
        return Err(failure.into_inner().unwrap_or(ArchiveError::SevenZ(error)));
    }
    if cancel.is_cancelled() {
        return Err(ArchiveError::Cancelled);
    }
    for name in empty_files {
        writer
            .push_archive_entry::<File>(ArchiveEntry::new_file(name), None)
            .map_err(ArchiveError::SevenZ)?;
    }
    for name in empty_dirs {
        writer
            .push_archive_entry::<File>(ArchiveEntry::new_directory(name), None)
            .map_err(ArchiveError::SevenZ)?;
    }
    writer
        .finish()
        .map_err(|error| ArchiveError::SevenZ(error.into()))?;
    Ok(())
}

// One input as the writer reads it: opened on its first read, exactly the
// bytes the plan recorded, and stopped by a cancel.
struct InputReader<'a> {
    file: &'a WalkedFile,
    index: usize,
    open: Option<File>,
    // Every byte was read and the file was found to end there.
    done: bool,
    left: u64,
    cancel: &'a PostCancel,
    // The reason a read failed, which the writer's own error does not carry.
    failure: &'a RefCell<Option<ArchiveError>>,
    file_done: &'a dyn Fn(usize),
}

impl InputReader<'_> {
    fn fail(&self, error: ArchiveError) -> std::io::Error {
        let message = error.to_string();
        self.failure.borrow_mut().get_or_insert(error);
        std::io::Error::other(message)
    }

    fn read_some(&mut self, buf: &mut [u8]) -> Result<usize, ArchiveError> {
        if self.done {
            return Ok(0);
        }
        if self.cancel.is_cancelled() {
            return Err(ArchiveError::Cancelled);
        }
        let file = match &mut self.open {
            Some(file) => file,
            None => {
                // Not a regular file of its walked size is a changed input.
                let opened = open_walked(&self.file.path, self.file.size).map_err(|source| {
                    if source.kind() == std::io::ErrorKind::InvalidData {
                        ArchiveError::InputChanged {
                            name: self.file.name.clone(),
                        }
                    } else {
                        ArchiveError::Read {
                            name: self.file.name.clone(),
                            source,
                        }
                    }
                })?;
                self.open.insert(opened)
            }
        };
        if self.left == 0 {
            // The file must end where the plan said it does.
            let mut probe = [0u8; 1];
            let more = file.read(&mut probe).map_err(|source| ArchiveError::Read {
                name: self.file.name.clone(),
                source,
            })?;
            if more != 0 {
                return Err(ArchiveError::InputChanged {
                    name: self.file.name.clone(),
                });
            }
            self.open = None;
            self.done = true;
            (self.file_done)(self.index);
            return Ok(0);
        }
        let want = buf
            .len()
            .min(usize::try_from(self.left).unwrap_or(usize::MAX));
        let read = file
            .read(&mut buf[..want])
            .map_err(|source| ArchiveError::Read {
                name: self.file.name.clone(),
                source,
            })?;
        if read == 0 {
            return Err(ArchiveError::InputChanged {
                name: self.file.name.clone(),
            });
        }
        self.left -= read as u64;
        Ok(read)
    }
}

impl Read for InputReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        self.read_some(buf).map_err(|error| self.fail(error))
    }
}

#[cfg(test)]
mod tests;
