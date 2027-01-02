// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The job's 7z archive: what goes in it, how each member is coded, where its
// bytes fall, and what a resumed run needs of a half-written one.
//
// In 7z mode the inputs go into one archive, `{job}.7z`, never split. Its
// entries carry each file's name and bytes and nothing else: no times and no
// attributes. Each member with bytes is a folder of its own: stored (copied)
// when the job does not compress, or when a sniff of its head finds it
// already compressed; otherwise LZMA2 at level 3. The archive is laid out
// with the stored folders first, from byte 32, then the LZMA2 folders from
// `coded_at`, then the end header, stored. Empty files and folders are
// entries with no stream.
//
// An encrypted archive puts AES-256 first in every folder's coder chain and
// encrypts the end header with it, so the member names are hidden too. Each
// stored folder then takes its size rounded up to 16 bytes. The salt and
// every folder's IV are derived from the job's seed, so a resumed run writes
// the bytes already posted; the password is the run's, never the plan's.

use std::io::Read;

use sevenz_turbo::Password;
use sevenz_turbo::encoder_options::{AesEncoderOptions, EncoderOptions, Lzma2Options};
use sevenz_turbo::{
    ArchiveEntry, BlockRecord, EncoderConfiguration, EncoderMethod, StoredProgress, StreamedBlock,
    WriterCheckpoint,
};
use thiserror::Error;

use crate::cancel::PostCancel;
use crate::files::{SourceFile, SourceFiles};
use crate::identity::JobSeed;
use crate::sniff::Sniffer;
use crate::walk::{OpenWalkedError, WalkedFile, open_walked};

// The LZMA2 level a compressed member is coded at.
pub const LZMA2_LEVEL: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SevenZSettings {
    // Members the sniff does not find compressed are coded with LZMA2;
    // otherwise every member is stored.
    pub compress: bool,
    // Every folder and the end header are encrypted with the run's password.
    pub encrypt: bool,
}

// The password an encrypted archive is written under, and whether the NZB
// names it. Given to each run; never part of the plan.
#[derive(Clone, PartialEq, Eq)]
pub struct ArchivePassword {
    pub text: String,
    pub in_nzb: bool,
}

impl std::fmt::Debug for ArchivePassword {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArchivePassword")
            .field("in_nzb", &self.in_nzb)
            .finish_non_exhaustive()
    }
}

// An AES block: what an encrypted stored folder's size is rounded up to.
const AES_BLOCK: u64 = 16;
// An encrypted folder's AES coder record (salt, IV, sizes), and the end
// header's padding with its own encoded-header record.
const AES_PER_FOLDER: u64 = 64;
const AES_HEADER_BYTES: u64 = 128;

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
pub(crate) const SIGNATURE_BYTES: u64 = 32;
// The header's own records, and each entry's records beside its name: sizes,
// CRC, folder and coder records.
const HEADER_BYTES: u64 = 256;
const HEADER_PER_ENTRY: u64 = 64;
// LZMA2's framing on bytes it cannot shrink: one part in this many, and a
// fixed amount per folder.
const FRAMING_SHARE: u64 = 1024;
const FRAMING_PER_FOLDER: u64 = 64;

// The bytes one LZMA2 block takes at `LZMA2_LEVEL`: four dictionaries, held
// between 1 MiB and 256 MiB, as lzma-turbo sizes a block.
pub fn lzma2_block_bytes() -> u64 {
    let props = lzma_turbo::LzmaEncProps::new().with_level(LZMA2_LEVEL);
    lzma_turbo::auto_block_size(props.dict_size())
}

// How a compressed member of `size` bytes is coded on a machine of `cores`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lzma2Plan {
    pub threads: u32,
    pub block: u64,
}

// One thread on one core, or for a member smaller than one block; else a
// thread per block, as many as there are cores. LZMA2 codes the same bytes
// at any thread count above one, but not the bytes one thread codes.
pub fn lzma2_plan(size: u64, cores: usize) -> Lzma2Plan {
    let block = lzma2_block_bytes();
    let blocks = size.div_ceil(block.max(1));
    let threads = if cores <= 1 || size < block {
        1
    } else {
        u32::try_from(blocks.min(cores as u64)).unwrap_or(u32::MAX)
    };
    Lzma2Plan { threads, block }
}

// The cores LZMA2 may use on this machine.
pub(crate) fn cores() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZero::get)
}

// The coder chain of a compressed member.
pub(crate) fn lzma2_methods(
    plan: Lzma2Plan,
    aes: Option<&AesEncoderOptions>,
) -> Vec<EncoderConfiguration> {
    let options = if plan.threads > 1 {
        Lzma2Options::from_level_mt(LZMA2_LEVEL, plan.threads, plan.block)
    } else {
        Lzma2Options::from_level(LZMA2_LEVEL)
    };
    with_aes(
        aes,
        EncoderConfiguration::new(EncoderMethod::LZMA2)
            .with_options(EncoderOptions::Lzma2(options)),
    )
}

// The coder chain of a stored member.
pub(crate) fn stored_methods(aes: Option<&AesEncoderOptions>) -> Vec<EncoderConfiguration> {
    with_aes(aes, EncoderConfiguration::new(EncoderMethod::COPY))
}

// AES, when the archive is encrypted, ahead of `coder`.
fn with_aes(
    aes: Option<&AesEncoderOptions>,
    coder: EncoderConfiguration,
) -> Vec<EncoderConfiguration> {
    match aes {
        Some(aes) => vec![EncoderConfiguration::from(aes.clone()), coder],
        None => vec![coder],
    }
}

// The AES coder of an archive under `password`: its salt from the archive's
// seed, its IVs left to the writer's IV seed, the key at 7-Zip's work factor.
// One `Password` for the whole run, so its key is derived once.
pub(crate) fn aes_options(archive: &PlannedArchive, password: &str) -> AesEncoderOptions {
    AesEncoderOptions {
        password: Password::from(password),
        iv: [0; 16],
        salt: archive.salt,
        num_cycles_power: AesEncoderOptions::DEFAULT_NUM_CYCLES_POWER,
    }
}

// The bytes the LZMA2 coder holds for its largest member on this machine:
// per thread, as lzma-turbo estimates it for level 3, times its threads.
// None when no member is compressed.
pub fn lzma2_memory_bytes(archive: &PlannedArchive, files: &[WalkedFile]) -> Option<u64> {
    let largest = files
        .iter()
        .zip(&archive.stored)
        .filter(|(_, stored)| !**stored)
        .map(|(file, _)| file.size)
        .max()?;
    let props = lzma_turbo::LzmaEncProps::new().with_level(LZMA2_LEVEL);
    // A level's props are always in range; a refusal is counted as all memory.
    let per_thread = lzma_turbo::Lzma2Encoder::new(&props)
        .map_or(u64::MAX, |mut encoder| encoder.mem_usage_per_thread());
    let threads = lzma2_plan(largest, cores()).threads;
    Some(per_thread.saturating_mul(u64::from(threads)))
}

// The archive a 7z-mode job posts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedArchive {
    pub name: String,
    // By plan file: stored, or coded with LZMA2.
    pub stored: Vec<bool>,
    // The seed every AES IV of the archive is derived from.
    pub iv_seed: [u8; 32],
    // Encrypted with AES-256 under the run's password, and the key's salt.
    pub encrypted: bool,
    pub salt: [u8; 16],
    // Where the first LZMA2 folder starts: past the start header and every
    // stored folder.
    pub coded_at: u64,
    // The most bytes it can take; see `archive_estimate`.
    pub estimate_bytes: u64,
}

// What goes into an archive.
#[derive(Debug, Clone, Copy)]
pub struct ArchiveInputs<'a> {
    pub files: &'a [WalkedFile],
    pub empty_files: &'a [String],
    pub empty_dirs: &'a [String],
}

// The seed an archive's IVs are derived from, from the job's own.
pub(crate) fn iv_seed(seed: &JobSeed) -> [u8; 32] {
    blake3::derive_key("weaver posting 7z folder IV seed", &seed.0)
}

// The salt an archive's key is derived with, from the job's seed.
pub(crate) fn aes_salt(seed: &JobSeed) -> [u8; 16] {
    let key = blake3::derive_key("weaver posting 7z AES salt", &seed.0);
    let mut salt = [0; 16];
    salt.copy_from_slice(&key[..16]);
    salt
}

// The bytes a stored folder of `size` takes.
fn stored_bytes(size: u64, encrypted: bool) -> u64 {
    if encrypted {
        size.saturating_add(AES_BLOCK - 1) / AES_BLOCK * AES_BLOCK
    } else {
        size
    }
}

// Where the LZMA2 folders start, after the stored ones.
pub(crate) fn coded_at(files: &[WalkedFile], stored: &[bool], encrypted: bool) -> u64 {
    files
        .iter()
        .zip(stored)
        .filter(|(_, stored)| **stored)
        .fold(SIGNATURE_BYTES, |at, (file, _)| {
            at.saturating_add(stored_bytes(file.size, encrypted))
        })
}

// Which members are stored: all of them when the job does not compress,
// else those a sniff of their head finds empty or compressed.
pub(crate) fn member_decisions(
    source: &dyn SourceFiles,
    files: &[WalkedFile],
    settings: SevenZSettings,
) -> Result<Vec<bool>, ArchiveError> {
    if !settings.compress {
        return Ok(vec![true; files.len()]);
    }
    let mut sniffer = Sniffer::new();
    files
        .iter()
        .map(|file| {
            sniffer
                .sniff(source, &file.path, file.size)
                .map(|kind| kind.stored())
                .map_err(|source| ArchiveError::Read {
                    name: file.name.clone(),
                    source,
                })
        })
        .collect()
}

// The archive of `inputs` with each member stored as `stored` says.
pub(crate) fn planned_archive(
    name: &str,
    inputs: ArchiveInputs<'_>,
    stored: Vec<bool>,
    seed: &JobSeed,
    encrypted: bool,
) -> PlannedArchive {
    let estimate_bytes = archive_estimate(inputs, &stored, encrypted);
    PlannedArchive {
        name: archive_name(name),
        coded_at: coded_at(inputs.files, &stored, encrypted),
        stored,
        iv_seed: iv_seed(seed),
        encrypted,
        salt: aes_salt(seed),
        estimate_bytes,
    }
}

// The most bytes the archive of these entries can take: its payload and its
// header, a compressed member booked as if nothing compressed, with room for
// the framing LZMA2 adds to bytes it cannot shrink, and, encrypted, each
// folder's AES padding and record and the end header's.
pub fn archive_estimate(inputs: ArchiveInputs<'_>, stored: &[bool], encrypted: bool) -> u64 {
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
    let (coded, folders) = files
        .iter()
        .zip(stored)
        .filter(|(_, stored)| !**stored)
        .fold((0u64, 0u64), |(bytes, count), (file, _)| {
            (bytes + file.size, count + 1)
        });
    let framing = coded / FRAMING_SHARE + folders * FRAMING_PER_FOLDER;
    let aes = if encrypted {
        files.len() as u64 * (AES_BLOCK + AES_PER_FOLDER) + AES_HEADER_BYTES
    } else {
        0
    };
    SIGNATURE_BYTES + HEADER_BYTES + entries * HEADER_PER_ENTRY + names + payload + framing + aes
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
    #[error("staging: {0}")]
    Staging(std::io::Error),
    #[error("cancelled")]
    Cancelled,
}

// An archive entry, as a checkpoint holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedEntry {
    pub name: String,
    pub directory: bool,
    pub has_stream: bool,
    pub size: u64,
    pub crc: Option<u32>,
    pub compressed_size: u64,
}

// A folder the header records, as a checkpoint holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedBlock {
    pub coders: Vec<u8>,
    pub unpack_sizes: Vec<u64>,
    pub crc: u32,
    pub packed_len: u64,
    pub packed_crc: u32,
    pub sub_sizes: Vec<u64>,
    pub sub_crcs: Vec<u32>,
}

// The stored member being written, and how far it got.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedProgress {
    pub entry: SavedEntry,
    pub plaintext_len: u64,
    pub crc: u32,
    pub packed_crc: u32,
    pub last_block: Option<[u8; 16]>,
}

// The archive writer's records, while it writes the stored members.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedWriter {
    pub entries: Vec<SavedEntry>,
    pub blocks: Vec<SavedBlock>,
    pub open: Option<SavedProgress>,
}

// How far the archive is written. Without it a restart writes the archive
// again from its start.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ArchiveCheckpoint {
    // The LZMA2 folders coded, in order, each with its entry: without them a
    // restart codes every compressed member again.
    pub streamed: Vec<(SavedBlock, SavedEntry)>,
    // The archive's length, once predicted: without it a restart that
    // stopped inside a stored member could not size the file.
    pub total: Option<u64>,
    // The writer's records over the stored members: without them a restart
    // writes every stored member again.
    pub writer: Option<SavedWriter>,
}

impl SavedEntry {
    pub(crate) fn of(entry: &ArchiveEntry) -> Self {
        Self {
            name: entry.name.clone(),
            directory: entry.is_directory,
            has_stream: entry.has_stream,
            size: entry.size,
            crc: entry.has_crc.then_some(entry.crc as u32),
            compressed_size: entry.compressed_size,
        }
    }

    pub(crate) fn entry(&self) -> ArchiveEntry {
        let mut entry = if self.directory {
            ArchiveEntry::new_directory(&self.name)
        } else {
            ArchiveEntry::new_file(&self.name)
        };
        entry.has_stream = self.has_stream;
        entry.size = self.size;
        entry.compressed_size = self.compressed_size;
        if let Some(crc) = self.crc {
            entry.has_crc = true;
            entry.crc = u64::from(crc);
        }
        entry
    }
}

impl SavedBlock {
    pub(crate) fn of(record: &BlockRecord) -> Self {
        Self {
            coders: record.coders().to_vec(),
            unpack_sizes: record.unpack_sizes().to_vec(),
            crc: record.crc(),
            packed_len: record.packed_len(),
            packed_crc: record.packed_crc(),
            sub_sizes: record.sub_stream_sizes().to_vec(),
            sub_crcs: record.sub_stream_crcs().to_vec(),
        }
    }

    pub(crate) fn record(&self) -> Result<BlockRecord, sevenz_turbo::Error> {
        BlockRecord::new(
            self.coders.clone(),
            self.unpack_sizes.clone(),
            self.crc,
            self.packed_len,
            self.packed_crc,
            self.sub_sizes.clone(),
            self.sub_crcs.clone(),
        )
    }
}

impl ArchiveCheckpoint {
    // The LZMA2 folders coded, as the writer takes them.
    pub(crate) fn streamed_blocks(&self) -> Result<Vec<StreamedBlock>, sevenz_turbo::Error> {
        self.streamed
            .iter()
            .map(|(block, entry)| StreamedBlock::new(block.record()?, vec![entry.entry()]))
            .collect()
    }
}

impl SavedWriter {
    pub(crate) fn of(checkpoint: &WriterCheckpoint) -> Self {
        Self {
            entries: checkpoint.entries().iter().map(SavedEntry::of).collect(),
            blocks: checkpoint.blocks().iter().map(SavedBlock::of).collect(),
            open: checkpoint
                .open_entry()
                .map(|(entry, progress)| SavedProgress {
                    entry: SavedEntry::of(entry),
                    plaintext_len: progress.plaintext_len(),
                    crc: progress.crc(),
                    packed_crc: progress.packed_crc(),
                    last_block: progress.last_block(),
                }),
        }
    }

    pub(crate) fn checkpoint(
        &self,
        iv_seed: [u8; 32],
    ) -> Result<WriterCheckpoint, sevenz_turbo::Error> {
        let blocks = self
            .blocks
            .iter()
            .map(SavedBlock::record)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(WriterCheckpoint::new(
            self.entries.iter().map(SavedEntry::entry).collect(),
            blocks,
            Some(iv_seed),
            self.open.as_ref().map(|open| {
                (
                    open.entry.entry(),
                    StoredProgress::new(
                        open.plaintext_len,
                        open.crc,
                        open.packed_crc,
                        open.last_block,
                    ),
                )
            }),
        ))
    }
}

// One input as LZMA2 reads it: opened on its first read, exactly the bytes
// the plan recorded, and stopped by a cancel.
pub(crate) struct InputReader<'a> {
    source: &'a dyn SourceFiles,
    file: &'a WalkedFile,
    open: Option<Box<dyn SourceFile>>,
    // Every byte was read and the file was found to end there.
    done: bool,
    left: u64,
    cancel: &'a PostCancel,
    // The reason a read failed, which the coder's own error does not carry.
    pub(crate) failure: Option<ArchiveError>,
}

impl<'a> InputReader<'a> {
    pub(crate) fn new(
        source: &'a dyn SourceFiles,
        file: &'a WalkedFile,
        cancel: &'a PostCancel,
    ) -> Self {
        Self {
            source,
            file,
            open: None,
            done: false,
            left: file.size,
            cancel,
            failure: None,
        }
    }

    fn read_some(&mut self, buf: &mut [u8]) -> Result<usize, ArchiveError> {
        if self.done {
            return Ok(0);
        }
        if self.cancel.is_cancelled() {
            return Err(ArchiveError::Cancelled);
        }
        let file = match &self.open {
            Some(file) => file,
            None => {
                let opened = open_input(self.source, self.file)?;
                #[cfg(test)]
                crate::driver::read_log::read(&self.source.base().join(&self.file.path), 0);
                self.open.insert(opened)
            }
        };
        if self.left == 0 {
            input_ends(self.file, &**file)?;
            self.open = None;
            self.done = true;
            return Ok(0);
        }
        let want = buf
            .len()
            .min(usize::try_from(self.left).unwrap_or(usize::MAX));
        let read = file
            .read_at(self.file.size - self.left, &mut buf[..want])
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

// What the archive's writer is told of a failed input: `failure` holds why.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("an input of the archive could not be read")]
struct InputFailed;

impl Read for InputReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        self.read_some(buf).map_err(|error| {
            self.failure.get_or_insert(error);
            std::io::Error::other(InputFailed)
        })
    }
}

// Open a member to read it: not a regular file of its walked size is a
// changed input.
pub(crate) fn open_input(
    source: &dyn SourceFiles,
    file: &WalkedFile,
) -> Result<Box<dyn SourceFile>, ArchiveError> {
    open_walked(source, &file.path, file.size).map_err(|error| match error {
        OpenWalkedError::Io(source) if source.kind() != std::io::ErrorKind::InvalidData => {
            ArchiveError::Read {
                name: file.name.clone(),
                source,
            }
        }
        OpenWalkedError::SizeChanged { .. } | OpenWalkedError::Io(_) => {
            ArchiveError::InputChanged {
                name: file.name.clone(),
            }
        }
    })
}

// The member must end where the plan said it does.
pub(crate) fn input_ends(file: &WalkedFile, open: &dyn SourceFile) -> Result<(), ArchiveError> {
    let mut probe = [0u8; 1];
    let more = open
        .read_at(file.size, &mut probe)
        .map_err(|source| ArchiveError::Read {
            name: file.name.clone(),
            source,
        })?;
    if more != 0 {
        return Err(ArchiveError::InputChanged {
            name: file.name.clone(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
