// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fs::File;
use std::io::{self, Read, Seek};
use std::path::{Component, Path, PathBuf};

use tempfile::TempDir;
use weaver_model::files::{FileRole, archive_base_name};

use weaver_server_base::security::RuntimeSecurityConfig;
use weaver_server_disk::store::{Disk, DiskFile, Location, OpenMode};

mod fault;

pub use fault::{
    ArchiveKind, IntakeError, MemberRejected, PermanentFault, TransientFault, UnsafePath,
};
use fault::{NzbTooLarge, RarMemberFault};

// Files read whole, as they are; their bytes say what they hold. A `.magnet`
// file holds one magnet URI.
const PLAIN_SUFFIXES: [&str; 3] = [".nzb", ".torrent", ".magnet"];
const MAX_NZB_MEMBERS_PER_INPUT: usize = 256;
const MAX_TOTAL_NZB_BYTES_PER_INPUT: u64 = 512 * 1024 * 1024;
// The refused members an input names one by one, and the text they may read
// as together. Those past either are counted.
const MAX_HELD_FAULTS: usize = MAX_NZB_MEMBERS_PER_INPUT;
const MAX_HELD_FAULT_TEXT: usize = 64 * 1024;
// Largest end header a 7z input dropped into a watch folder may declare.
// The header is buffered whole before it can be parsed, and an input that
// carries NZBs describes at most a few hundred members.
const MAX_7Z_INPUT_END_HEADER_BYTES: u64 = 64 * 1024 * 1024;
// Largest decoder footprint a 7z input may ask for. 7-Zip's own `-mx9`
// writes a 64 MiB dictionary; this leaves room for an operator's hand-set
// one without letting a header allocate gigabytes.
const MAX_7Z_INPUT_DECODER_BYTES: u64 = 512 * 1024 * 1024;

trait ReadSeek: Read + Seek + Send {}
impl<T: Read + Seek + Send> ReadSeek for T {}

#[derive(Debug, Clone)]
pub struct ExtractedNzb {
    pub filename: String,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Default)]
pub struct IntakeOutput {
    pub nzbs: Vec<ExtractedNzb>,
    /// Why members were not taken. The first are named and the others
    /// counted, in a last one: an archive may hold any number of them.
    pub permanent_errors: Vec<PermanentFault>,
    total_nzb_bytes: u64,
    // The text the faults held read as, and the members refused past them.
    held_fault_text: usize,
    more_refused: u64,
}

impl IntakeOutput {
    fn one(nzb: ExtractedNzb) -> Self {
        let total_nzb_bytes = nzb.bytes.len() as u64;
        Self {
            nzbs: vec![nzb],
            total_nzb_bytes,
            ..Self::default()
        }
    }

    // A member is not taken.
    fn refuse(&mut self, fault: PermanentFault) {
        if self.more_refused == 0 && self.permanent_errors.len() < MAX_HELD_FAULTS {
            let text = self.held_fault_text.saturating_add(fault.to_string().len());
            if text <= MAX_HELD_FAULT_TEXT {
                self.held_fault_text = text;
                self.permanent_errors.push(fault);
                return;
            }
        }
        self.more_refused = self.more_refused.saturating_add(1);
    }

    // No member after this is read, which is told whatever else is.
    fn stop(&mut self, fault: PermanentFault) {
        self.permanent_errors.push(fault);
    }

    fn one_checked(nzb: ExtractedNzb, per_member_limit: u64) -> Result<Self, IntakeError> {
        let mut output = Self::default();
        output.push_nzb(nzb, per_member_limit)?;
        Ok(output)
    }

    // Why a member of `len` bytes could not be accepted, if it could not.
    //
    // The same arithmetic [`Self::push_nzb`] enforces, asked before the bytes
    // exist so a member that cannot fit is never materialised into memory
    // just to be rejected. `push_nzb` stays the authority — this is an
    // optimisation in front of it, never a replacement for it.
    fn rejection_for(&self, len: u64, per_member_limit: u64) -> Option<MemberRejected> {
        if self.nzbs.len() >= MAX_NZB_MEMBERS_PER_INPUT {
            return Some(MemberRejected::TooMany);
        }
        let limit = total_nzb_bytes_limit(per_member_limit);
        if self.total_nzb_bytes.saturating_add(len) > limit {
            return Some(MemberRejected::TooLarge { limit });
        }
        None
    }

    fn push_nzb(&mut self, nzb: ExtractedNzb, per_member_limit: u64) -> Result<(), MemberRejected> {
        let len = nzb.bytes.len() as u64;
        if let Some(rejection) = self.rejection_for(len, per_member_limit) {
            return Err(rejection);
        }
        self.total_nzb_bytes = self.total_nzb_bytes.saturating_add(len);
        self.nzbs.push(nzb);
        Ok(())
    }
}

pub fn is_supported_candidate(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|value| value.to_str()) else {
        return false;
    };
    let lower = name.to_ascii_lowercase();
    is_plain(&lower)
        || lower.ends_with(".nzb.gz")
        || lower.ends_with(".nzb.zst")
        || lower.ends_with(".nzb.zstd")
        || matches!(
            FileRole::from_filename(name),
            FileRole::RarVolume { volume_number: 0 }
                | FileRole::SevenZipArchive
                | FileRole::SevenZipSplit { number: 0 }
                | FileRole::ZipArchive
                | FileRole::TarArchive
                | FileRole::TarGzArchive
                | FileRole::TarBz2Archive
                | FileRole::TarXzArchive
                | FileRole::GzArchive
                | FileRole::DeflateArchive
                | FileRole::BrotliArchive
                | FileRole::ZstdArchive
                | FileRole::Bzip2Archive
                | FileRole::XzArchive
                | FileRole::SplitFile { number: 0 }
        )
}

fn is_plain(lower_name: &str) -> bool {
    PLAIN_SUFFIXES
        .iter()
        .any(|suffix| lower_name.ends_with(suffix))
}

pub fn related_candidate_paths(path: &Path) -> Result<Vec<PathBuf>, IntakeError> {
    let Some(name) = path.file_name().and_then(|value| value.to_str()) else {
        return Ok(vec![path.to_path_buf()]);
    };
    match FileRole::from_filename(name) {
        FileRole::RarVolume { volume_number: 0 } => adjacent_archive_parts(path, name, |role| {
            matches!(role, FileRole::RarVolume { .. })
        }),
        FileRole::SevenZipSplit { number: 0 } => adjacent_archive_parts(path, name, |role| {
            matches!(role, FileRole::SevenZipSplit { .. })
        }),
        FileRole::SplitFile { number: 0 } => adjacent_archive_parts(path, name, |role| {
            matches!(role, FileRole::SplitFile { .. })
        }),
        _ => Ok(vec![path.to_path_buf()]),
    }
}

#[cfg(test)]
pub fn read_nzbs_from_path(path: &Path) -> Result<IntakeOutput, IntakeError> {
    let name = path
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or(IntakeError::Permanent(PermanentFault::NotUtf8))?
        .to_string();
    read_nzbs_from_path_with_name(path, &name)
}

pub fn read_nzbs_from_path_with_name(path: &Path, name: &str) -> Result<IntakeOutput, IntakeError> {
    // Despite the test-oriented name, this is the existing runtime env reader
    // plus safe defaults when no security env vars are present.
    let limit = RuntimeSecurityConfig::from_env_or_default_for_tests().nzb_decompressed_limit_bytes;
    if is_plain(&name.to_ascii_lowercase()) {
        return Ok(IntakeOutput::one(ExtractedNzb {
            filename: name.to_string(),
            bytes: read_file_limited(path, limit)?,
        }));
    }

    match FileRole::from_filename(name) {
        FileRole::ZipArchive => extract_zip_nzbs(path, limit),
        FileRole::TarArchive => extract_tar_nzbs(open_input(path)?, limit),
        FileRole::TarGzArchive => {
            let file = open_input(path)?;
            let reader = flate2::read::GzDecoder::new(file);
            extract_tar_nzbs(reader, limit)
        }
        FileRole::TarBz2Archive => {
            let file = open_input(path)?;
            let reader = bzip2::read::BzDecoder::new(file);
            extract_tar_nzbs(reader, limit)
        }
        FileRole::TarXzArchive => {
            let file = open_input(path)?;
            let reader = crate::ingest::xz_multistream_decoder(
                file,
                crate::ingest::XZ_DECODER_MEMORY_LIMIT_BYTES,
            )
            .map_err(|error| IntakeError::Permanent(PermanentFault::Xz(error)))?;
            extract_tar_nzbs(reader, limit)
        }
        FileRole::GzArchive => {
            let file = open_input(path)?;
            let reader = flate2::read::GzDecoder::new(file);
            IntakeOutput::one_checked(single_stream_nzb(name, &[".gz"], reader, limit)?, limit)
        }
        FileRole::DeflateArchive => {
            let file = open_input(path)?;
            let reader = flate2::read::DeflateDecoder::new(file);
            IntakeOutput::one_checked(
                single_stream_nzb(name, &[".deflate"], reader, limit)?,
                limit,
            )
        }
        FileRole::BrotliArchive => {
            let file = open_input(path)?;
            let reader = brotli::Decompressor::new(file, 4096);
            IntakeOutput::one_checked(single_stream_nzb(name, &[".br"], reader, limit)?, limit)
        }
        FileRole::ZstdArchive => {
            let file = open_input(path)?;
            let reader = zstd::stream::read::Decoder::new(file)
                .map_err(|error| IntakeError::Permanent(PermanentFault::Zstd(error)))?;
            IntakeOutput::one_checked(
                single_stream_nzb(name, &[".zstd", ".zst"], reader, limit)?,
                limit,
            )
        }
        FileRole::Bzip2Archive => {
            let file = open_input(path)?;
            let reader = bzip2::read::BzDecoder::new(file);
            IntakeOutput::one_checked(single_stream_nzb(name, &[".bz2"], reader, limit)?, limit)
        }
        FileRole::XzArchive => {
            let file = open_input(path)?;
            let reader = crate::ingest::xz_multistream_decoder(
                file,
                crate::ingest::XZ_DECODER_MEMORY_LIMIT_BYTES,
            )
            .map_err(|error| IntakeError::Permanent(PermanentFault::Xz(error)))?;
            IntakeOutput::one_checked(single_stream_nzb(name, &[".xz"], reader, limit)?, limit)
        }
        FileRole::SevenZipArchive | FileRole::SevenZipSplit { number: 0 } => {
            extract_7z_nzbs(path, name, limit)
        }
        FileRole::RarVolume { volume_number: 0 } => extract_rar_nzbs(path, name, limit),
        FileRole::SplitFile { number: 0 } => extract_split_nzb(path, name, limit),
        FileRole::RarVolume { .. }
        | FileRole::SevenZipSplit { .. }
        | FileRole::SplitFile { .. } => Err(IntakeError::Transient(TransientFault::NotFirstVolume)),
        _ => Err(IntakeError::Permanent(PermanentFault::UnsupportedInput(
            name.to_string(),
        ))),
    }
    .and_then(require_nzb_entries)
}

/// Whether `name` names an archive [`read_nzbs_from_archive`] reads: a zip,
/// a tar (plain or gzip, bzip2 or xz compressed) or a single-volume 7z.
pub fn is_nzb_archive_name(name: &str) -> bool {
    matches!(
        FileRole::from_filename(name),
        FileRole::ZipArchive
            | FileRole::TarArchive
            | FileRole::TarGzArchive
            | FileRole::TarBz2Archive
            | FileRole::TarXzArchive
            | FileRole::SevenZipArchive
    )
}

/// The NZBs an archive named `name` holds, read from `reader` under the
/// bounds a watched archive is read under. Only the archives
/// [`is_nzb_archive_name`] accepts are read.
pub fn read_nzbs_from_archive<R: Read + Seek + Send + 'static>(
    name: &str,
    reader: R,
) -> Result<IntakeOutput, IntakeError> {
    let limit = RuntimeSecurityConfig::from_env_or_default_for_tests().nzb_decompressed_limit_bytes;
    match FileRole::from_filename(name) {
        FileRole::ZipArchive => extract_zip_nzbs_from(reader, limit),
        FileRole::TarArchive => extract_tar_nzbs(reader, limit),
        FileRole::TarGzArchive => extract_tar_nzbs(flate2::read::GzDecoder::new(reader), limit),
        FileRole::TarBz2Archive => extract_tar_nzbs(bzip2::read::BzDecoder::new(reader), limit),
        FileRole::TarXzArchive => {
            let reader = crate::ingest::xz_multistream_decoder(
                reader,
                crate::ingest::XZ_DECODER_MEMORY_LIMIT_BYTES,
            )
            .map_err(|error| IntakeError::Permanent(PermanentFault::Xz(error)))?;
            extract_tar_nzbs(reader, limit)
        }
        FileRole::SevenZipArchive => extract_7z_nzbs_from(Box::new(reader), limit),
        _ => Err(IntakeError::Permanent(PermanentFault::UnsupportedArchive(
            name.to_string(),
        ))),
    }
    .and_then(require_nzb_entries)
}

fn require_nzb_entries(mut output: IntakeOutput) -> Result<IntakeOutput, IntakeError> {
    if output.more_refused > 0 {
        let more = PermanentFault::MoreRefused(output.more_refused);
        output.permanent_errors.push(more);
    }
    if output.nzbs.is_empty() {
        if output.permanent_errors.is_empty() {
            Err(IntakeError::Permanent(PermanentFault::NoNzbs))
        } else {
            Err(IntakeError::Permanent(PermanentFault::AllRefused(
                output.permanent_errors,
            )))
        }
    } else {
        Ok(output)
    }
}

// The input as the archive readers and decoders take one: a file they read
// and seek themselves.
fn open_input(path: &Path) -> Result<File, IntakeError> {
    Disk::local()
        .open_blocking(&Location::local(path), OpenMode::Read)
        .and_then(DiskFile::into_local)
        .map_err(|error| transient_io(error.into()))
}

fn read_file_limited(path: &Path, limit: u64) -> Result<Vec<u8>, IntakeError> {
    let file = open_input(path)?;
    read_limited(file, limit).map_err(transient_io)
}

fn read_limited<R: Read>(mut reader: R, limit: u64) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = [0_u8; 64 * 1024];
    loop {
        let read = reader.read(&mut buf)?;
        if read == 0 {
            return Ok(out);
        }
        let next = out.len().saturating_add(read);
        if next as u64 > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                NzbTooLarge { limit },
            ));
        }
        out.extend_from_slice(&buf[..read]);
    }
}

fn single_stream_nzb<R: Read>(
    input_name: &str,
    suffixes: &[&str],
    reader: R,
    limit: u64,
) -> Result<ExtractedNzb, IntakeError> {
    let filename = strip_ascii_case_suffixes(input_name, suffixes)
        .unwrap_or(input_name)
        .to_string();
    let bytes = read_limited(reader, limit).map_err(|error| {
        IntakeError::Permanent(PermanentFault::Decompress {
            name: input_name.to_string(),
            error,
        })
    })?;
    Ok(ExtractedNzb { filename, bytes })
}

fn extract_zip_nzbs(path: &Path, limit: u64) -> Result<IntakeOutput, IntakeError> {
    extract_zip_nzbs_from(open_input(path)?, limit)
}

fn extract_zip_nzbs_from<R: Read + Seek>(
    reader: R,
    limit: u64,
) -> Result<IntakeOutput, IntakeError> {
    let mut archive = zip::ZipArchive::new(reader)
        .map_err(|error| IntakeError::Permanent(PermanentFault::Zip(error)))?;
    // A zip whose local headers name other files than its directory lists
    // shows each reader something else; none of it is taken.
    archive
        .validate_header_consistency()
        .map_err(|error| IntakeError::Permanent(PermanentFault::Zip(error)))?;
    let mut output = IntakeOutput::default();

    for i in 0..archive.len() {
        let mut entry = match archive.by_index(i) {
            Ok(entry) => entry,
            Err(error) => {
                output.refuse(PermanentFault::ZipEntry { entry: i, error });
                continue;
            }
        };
        if entry.is_dir() {
            continue;
        }
        let entry_name = match entry.name() {
            Ok(name) => name.into_owned(),
            Err(error) => {
                output.refuse(PermanentFault::ZipEntryName { entry: i, error });
                continue;
            }
        };
        let safe_path = match validate_archive_entry_path(&entry_name, ArchiveKind::Zip) {
            Ok(path) => path,
            Err(error) => {
                output.refuse(error.into());
                continue;
            }
        };
        let Some(codec) = nzb_member_codec(&safe_path) else {
            continue;
        };
        match read_nzb_member(codec, &mut entry, limit) {
            Ok(bytes) => {
                if let Err(error) = output.push_nzb(
                    ExtractedNzb {
                        filename: codec.nzb_name(&safe_path),
                        bytes,
                    },
                    limit,
                ) {
                    output.stop(error.into());
                    break;
                }
            }
            Err(error) => output.refuse(PermanentFault::Member {
                archive: ArchiveKind::Zip,
                name: entry_name,
                error,
            }),
        }
    }

    Ok(output)
}

fn extract_tar_nzbs<R: Read>(reader: R, limit: u64) -> Result<IntakeOutput, IntakeError> {
    let mut archive = tar::Archive::new(reader);
    let mut output = IntakeOutput::default();

    let tar_entries = archive
        .entries()
        .map_err(|error| IntakeError::Permanent(PermanentFault::Tar(error)))?;
    for entry in tar_entries {
        let mut entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                output.stop(PermanentFault::TarEntry(error));
                break;
            }
        };
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let raw_path = match entry.path() {
            Ok(path) => path,
            Err(error) => {
                output.refuse(PermanentFault::TarEntryPath(error));
                continue;
            }
        };
        let raw_name = raw_path.to_string_lossy().to_string();
        if raw_name.contains('\\') {
            output.refuse(PermanentFault::Backslash(UnsafePath {
                archive: ArchiveKind::Tar,
                name: raw_name,
            }));
            continue;
        }
        let safe_path = match validate_archive_entry_path(&raw_name, ArchiveKind::Tar) {
            Ok(path) => path,
            Err(error) => {
                output.refuse(error.into());
                continue;
            }
        };
        let Some(codec) = nzb_member_codec(&safe_path) else {
            continue;
        };
        match read_nzb_member(codec, &mut entry, limit) {
            Ok(bytes) => {
                if let Err(error) = output.push_nzb(
                    ExtractedNzb {
                        filename: codec.nzb_name(&safe_path),
                        bytes,
                    },
                    limit,
                ) {
                    output.stop(error.into());
                    break;
                }
            }
            Err(error) => output.refuse(PermanentFault::Member {
                archive: ArchiveKind::Tar,
                name: raw_name,
                error,
            }),
        }
    }

    Ok(output)
}

fn extract_7z_nzbs(path: &Path, name: &str, limit: u64) -> Result<IntakeOutput, IntakeError> {
    let role = FileRole::from_filename(name);
    let reader: Box<dyn ReadSeek> = match role {
        FileRole::SevenZipSplit { number: 0 } => {
            let parts = adjacent_archive_parts(path, name, |role| {
                matches!(role, FileRole::SevenZipSplit { .. })
            })?;
            Box::new(
                weaver_server_disk::pipeline::archive::split_reader::SplitFileReader::open(&parts)
                    .map_err(transient_io)?,
            )
        }
        _ => Box::new(open_input(path)?),
    };
    extract_7z_nzbs_from(reader, limit)
}

fn extract_7z_nzbs_from(
    reader: Box<dyn ReadSeek>,
    limit: u64,
) -> Result<IntakeOutput, IntakeError> {
    let temp =
        TempDir::new().map_err(|error| IntakeError::Transient(TransientFault::NoTempDir(error)))?;
    let password = sevenz_turbo::Password::empty();
    let mut output = IntakeOutput::default();
    let mut cap_reached = false;

    let mut extract_fn = |entry: &sevenz_turbo::ArchiveEntry,
                          reader: &mut dyn Read,
                          _dest: &PathBuf|
     -> Result<bool, sevenz_turbo::Error> {
        // No member is taken any more: the rest of this folder is not
        // decoded, nor is any after it.
        if cap_reached {
            return Ok(false);
        }
        // An anti-item is a deletion marker with no data; read as a member it
        // would be an empty NZB.
        if entry.is_directory() || entry.is_anti_item() {
            return Ok(true);
        }
        let safe_path = match validate_archive_entry_path(entry.name(), ArchiveKind::SevenZip) {
            Ok(path) => path,
            Err(error) => {
                output.refuse(error.into());
                return Ok(true);
            }
        };
        if let Some(codec) = nzb_member_codec(&safe_path) {
            if output.nzbs.len() >= MAX_NZB_MEMBERS_PER_INPUT {
                output.stop(MemberRejected::TooMany.into());
                cap_reached = true;
                return Ok(false);
            }
            match read_nzb_member(codec, reader, limit) {
                Ok(bytes) => {
                    if let Err(error) = output.push_nzb(
                        ExtractedNzb {
                            filename: codec.nzb_name(&safe_path),
                            bytes,
                        },
                        limit,
                    ) {
                        output.stop(error.into());
                        cap_reached = true;
                        return Ok(false);
                    }
                }
                Err(error) => output.refuse(PermanentFault::Member {
                    archive: ArchiveKind::SevenZip,
                    name: entry.name().to_string(),
                    error,
                }),
            }
        }
        Ok(true)
    };

    // Bounded before anything is allocated on the header's say-so: the
    // input came from a folder anyone with write access can drop into.
    let limits = sevenz_turbo::ArchiveLimits {
        memory_limit_bytes: MAX_7Z_INPUT_DECODER_BYTES,
        max_end_header_bytes: MAX_7Z_INPUT_END_HEADER_BYTES,
        ..sevenz_turbo::ArchiveLimits::default()
    };
    let destination = temp.path().to_path_buf();
    let result = sevenz_turbo::ArchiveReader::with_limits(reader, password, limits).and_then(
        |mut archive_reader| {
            archive_reader.for_each_entries(|entry, reader| extract_fn(entry, reader, &destination))
        },
    );
    if let Err(error) = result {
        if output.nzbs.is_empty() {
            return Err(fault::seven_zip(error));
        }
        output.stop(PermanentFault::SevenZip(Box::new(error)));
    }
    Ok(output)
}

fn extract_rar_nzbs(path: &Path, name: &str, limit: u64) -> Result<IntakeOutput, IntakeError> {
    let first = open_input(path)?;
    let mut archive = unrar_rs::RarArchive::open(first)
        .map_err(|error| IntakeError::Permanent(PermanentFault::Rar(Box::new(error))))?;
    archive.set_limits(rar_limits(limit));

    let parts = adjacent_archive_parts(path, name, |role| {
        matches!(role, FileRole::RarVolume { .. })
    })?;
    for part in parts.into_iter().skip(1) {
        let Some(part_name) = part.file_name().and_then(|value| value.to_str()) else {
            continue;
        };
        let FileRole::RarVolume { volume_number } = FileRole::from_filename(part_name) else {
            continue;
        };
        let file = open_input(&part)?;
        archive
            .add_volume(volume_number as usize, Box::new(file))
            .map_err(|error| IntakeError::Permanent(PermanentFault::RarVolume(Box::new(error))))?;
    }

    let mut output = IntakeOutput::default();
    let metadata = archive.metadata();
    for (idx, member) in metadata.members.iter().enumerate() {
        if member.is_directory {
            continue;
        }
        let Some(codec) = nzb_member_codec(Path::new(&member.name)) else {
            continue;
        };
        let safe_path = match validate_archive_entry_path(&member.name, ArchiveKind::Rar) {
            Ok(path) => path,
            Err(error) => {
                output.refuse(error.into());
                continue;
            }
        };
        // The entry decodes the member into the crate's spool — memory below
        // a threshold, a temporary file above it — and this pulls at most one
        // byte past the per-member cap out of that spool. A member over the
        // cap is rejected with only that much of it in memory, so a crafted
        // archive can charge us no more than the cap per rejection, however
        // large the member decodes to.
        let mut bytes = Vec::new();
        let read = archive
            .by_index(idx)
            .map_err(RarMemberFault::from)
            .and_then(|entry| {
                entry
                    .take(limit.saturating_add(1))
                    .read_to_end(&mut bytes)
                    .map_err(RarMemberFault::from)
            });
        match read {
            Ok(_) => {}
            Err(RarMemberFault::Transient(fault)) => return Err(IntakeError::Transient(fault)),
            Err(RarMemberFault::Permanent(error)) => {
                output.refuse(PermanentFault::RarMember {
                    name: member.name.clone(),
                    error,
                });
                continue;
            }
        }
        // Ask the aggregate caps before keeping anything. Same rejection and
        // same stop-processing behaviour as `push_nzb` below, because it is
        // the same arithmetic.
        if let Some(rejection) = output.rejection_for(bytes.len() as u64, limit) {
            output.stop(rejection.into());
            break;
        }
        if bytes.len() as u64 > limit {
            output.refuse(PermanentFault::RarMemberTooLarge {
                name: member.name.clone(),
                limit,
            });
            continue;
        }
        // A compressed member was read whole above, under the same cap; what
        // it decodes to is held to the cap again.
        let bytes = if codec == NzbMemberCodec::Plain {
            bytes
        } else {
            match read_nzb_member(codec, bytes.as_slice(), limit) {
                Ok(bytes) => bytes,
                Err(error) => {
                    output.refuse(PermanentFault::RarMemberDecompress {
                        name: member.name.clone(),
                        error,
                    });
                    continue;
                }
            }
        };
        if let Err(error) = output.push_nzb(
            ExtractedNzb {
                filename: codec.nzb_name(&safe_path),
                bytes,
            },
            limit,
        ) {
            output.stop(error.into());
            break;
        }
    }

    Ok(output)
}

fn total_nzb_bytes_limit(per_member_limit: u64) -> u64 {
    per_member_limit
        .saturating_mul(16)
        .min(MAX_TOTAL_NZB_BYTES_PER_INPUT)
}

fn rar_limits(per_member_limit: u64) -> unrar_rs::Limits {
    let mut limits = unrar_rs::Limits::default();
    limits.max_data_segment = per_member_limit;
    limits.max_unpacked_size = per_member_limit;
    limits
}

fn extract_split_nzb(path: &Path, name: &str, limit: u64) -> Result<IntakeOutput, IntakeError> {
    let parts = adjacent_archive_parts(path, name, |role| {
        matches!(role, FileRole::SplitFile { .. })
    })?;
    let reader = weaver_server_disk::pipeline::archive::split_reader::SplitFileReader::open(&parts)
        .map_err(transient_io)?;
    let filename = strip_ascii_case_suffixes(name, &[".001"])
        .unwrap_or(name)
        .to_string();
    let bytes = read_limited(reader, limit).map_err(transient_io)?;
    IntakeOutput::one_checked(ExtractedNzb { filename, bytes }, limit)
}

fn adjacent_archive_parts(
    path: &Path,
    name: &str,
    matches_role: impl Fn(&FileRole) -> bool,
) -> Result<Vec<PathBuf>, IntakeError> {
    let dir = path
        .parent()
        .ok_or(IntakeError::Transient(TransientFault::NoParent))?;
    let role = FileRole::from_filename(name);
    let base = archive_base_name(name, &role)
        .ok_or_else(|| IntakeError::Permanent(PermanentFault::NoArchiveSet(name.to_string())))?;
    let mut parts = vec![(archive_volume_number(&role), path.to_path_buf())];

    let disk = Disk::local();
    let entries = disk
        .list_blocking(&Location::local(dir))
        .map_err(|error| transient_io(error.into()))?;
    for entry in entries {
        let entry = entry.map_err(|error| transient_io(error.into()))?;
        let part_path = dir.join(entry.name());
        if part_path == path {
            continue;
        }
        if !disk
            .stat_blocking(&entry.at())
            .is_ok_and(|stat| stat.is_plain_file())
        {
            continue;
        }
        let Some(part_name) = part_path.file_name().and_then(|value| value.to_str()) else {
            continue;
        };
        let part_role = FileRole::from_filename(part_name);
        if !matches_role(&part_role) {
            continue;
        }
        if archive_base_name(part_name, &part_role).as_deref() == Some(base.as_str()) {
            let volume = archive_volume_number(&part_role);
            parts.push((volume, part_path));
        }
    }
    parts.sort_by_key(|(volume, _)| *volume);
    Ok(parts.into_iter().map(|(_, path)| path).collect())
}

fn archive_volume_number(role: &FileRole) -> u32 {
    match role {
        FileRole::RarVolume { volume_number } => *volume_number,
        FileRole::SevenZipSplit { number } => *number,
        FileRole::SplitFile { number } => *number,
        _ => 0,
    }
}

fn validate_archive_entry_path(
    raw_name: &str,
    archive: ArchiveKind,
) -> Result<PathBuf, UnsafePath> {
    let refused = || UnsafePath {
        archive,
        name: raw_name.to_string(),
    };
    if raw_name.contains('\0') {
        return Err(refused());
    }
    let normalized = raw_name.replace('\\', "/");
    let normalized = normalized.trim_end_matches('/');
    if normalized.is_empty() {
        return Err(refused());
    }
    let path = Path::new(normalized);
    if path.is_absolute() {
        return Err(refused());
    }

    let mut safe = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => {
                let value = part.to_string_lossy();
                if is_windows_drive_component(&value) {
                    return Err(refused());
                }
                safe.push(part);
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(refused());
            }
        }
    }

    if safe.is_empty() {
        return Err(refused());
    }

    Ok(safe)
}

fn is_windows_drive_component(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
}

/// How an NZB member of an archive is stored: as it is, or compressed with
/// gzip, zstd or xz under a `.nzb.gz`, `.nzb.zst`/`.nzb.zstd` or `.nzb.xz`
/// name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NzbMemberCodec {
    Plain,
    Gzip,
    Zstd,
    Xz,
}

impl NzbMemberCodec {
    fn suffixes(self) -> &'static [&'static str] {
        match self {
            Self::Plain => &[],
            Self::Gzip => &[".gz"],
            Self::Zstd => &[".zstd", ".zst"],
            Self::Xz => &[".xz"],
        }
    }

    /// The member's file name, without the compression suffix.
    fn nzb_name(self, path: &Path) -> String {
        let name = member_filename(path);
        strip_ascii_case_suffixes(&name, self.suffixes())
            .unwrap_or(&name)
            .to_string()
    }
}

/// Whether an archive member is an NZB, and how it is stored. Any other
/// member is skipped.
fn nzb_member_codec(path: &Path) -> Option<NzbMemberCodec> {
    let name = path.file_name()?.to_str()?.to_ascii_lowercase();
    [
        (".nzb", NzbMemberCodec::Plain),
        (".nzb.gz", NzbMemberCodec::Gzip),
        (".nzb.zst", NzbMemberCodec::Zstd),
        (".nzb.zstd", NzbMemberCodec::Zstd),
        (".nzb.xz", NzbMemberCodec::Xz),
    ]
    .into_iter()
    .find_map(|(suffix, codec)| name.ends_with(suffix).then_some(codec))
}

/// A member's NZB bytes, decompressed as its codec says, held to `limit`
/// decompressed bytes.
fn read_nzb_member<R: Read>(codec: NzbMemberCodec, reader: R, limit: u64) -> io::Result<Vec<u8>> {
    match codec {
        NzbMemberCodec::Plain => read_limited(reader, limit),
        NzbMemberCodec::Gzip => read_limited(flate2::read::GzDecoder::new(reader), limit),
        NzbMemberCodec::Zstd => read_limited(zstd::stream::read::Decoder::new(reader)?, limit),
        NzbMemberCodec::Xz => read_limited(
            crate::ingest::xz_multistream_decoder(
                reader,
                crate::ingest::XZ_DECODER_MEMORY_LIMIT_BYTES,
            )?,
            limit,
        ),
    }
}

fn member_filename(path: &Path) -> String {
    path.file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("watch-folder-member.nzb")
        .to_string()
}

fn strip_ascii_case_suffixes<'a>(name: &'a str, suffixes: &[&str]) -> Option<&'a str> {
    let lower = name.to_ascii_lowercase();
    suffixes
        .iter()
        .find(|suffix| lower.ends_with(**suffix))
        .map(|suffix| &name[..name.len() - suffix.len()])
}

fn transient_io(error: io::Error) -> IntakeError {
    IntakeError::Transient(TransientFault::Io(error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Write;

    use lzma_turbo::{LzmaEncProps, XzWriter};

    fn minimal_nzb(name: &str) -> Vec<u8> {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <file poster="test@test.com" date="1234567890" subject="{name} - &quot;file.rar&quot; yEnc (1/1)">
    <groups><group>alt.binaries.test</group></groups>
    <segments><segment bytes="500000" number="1">{name}-seg1@test.com</segment></segments>
  </file>
</nzb>"#
        )
        .into_bytes()
    }

    fn xz_compress(bytes: &[u8]) -> Vec<u8> {
        let props = LzmaEncProps::xz_preset(0, false).unwrap();
        let mut writer = XzWriter::new(Vec::new(), &props).unwrap();
        writer.write_all(bytes).unwrap();
        writer.finish().unwrap()
    }

    #[test]
    fn aggregate_rejection_matches_push_nzb_so_nothing_is_materialised_needlessly() {
        // The pre-check runs before a member's bytes exist, so it has to reject
        // exactly when `push_nzb` would: disagreeing either materialises a
        // member that cannot fit, or drops one that could.
        let limit = 1024;
        let total_limit = total_nzb_bytes_limit(limit);
        let mut output = IntakeOutput::default();

        // Fill the budget exactly — that must still be accepted.
        assert!(output.rejection_for(total_limit, limit).is_none());
        output
            .push_nzb(
                ExtractedNzb {
                    filename: "first.nzb".to_string(),
                    bytes: vec![0u8; total_limit as usize],
                },
                limit,
            )
            .unwrap();

        // One more byte cannot fit. The pre-check says so, with the message
        // `push_nzb` produces for the same member.
        let predicted = output.rejection_for(1, limit).expect("budget is exhausted");
        let enforced = output
            .push_nzb(
                ExtractedNzb {
                    filename: "second.nzb".to_string(),
                    bytes: vec![0u8; 1],
                },
                limit,
            )
            .unwrap_err();
        assert_eq!(predicted, enforced);
        assert_eq!(predicted, MemberRejected::TooLarge { limit: total_limit });
        assert_eq!(
            predicted.to_string(),
            format!("extracted NZB members exceed {total_limit} total bytes")
        );
        assert_eq!(output.nzbs.len(), 1, "a rejected member is never recorded");
    }

    #[test]
    fn member_cap_is_answerable_without_a_size() {
        // At the member cap the pre-check refuses a zero-byte member, which is
        // what lets the RAR loop stop before extracting anything further.
        let limit = 1024 * 1024;
        let mut output = IntakeOutput::default();
        for index in 0..MAX_NZB_MEMBERS_PER_INPUT {
            output
                .push_nzb(
                    ExtractedNzb {
                        filename: format!("{index}.nzb"),
                        bytes: vec![0u8; 1],
                    },
                    limit,
                )
                .unwrap();
        }

        let predicted = output.rejection_for(0, limit).expect("member cap reached");
        let enforced = output
            .push_nzb(
                ExtractedNzb {
                    filename: "overflow.nzb".to_string(),
                    bytes: Vec::new(),
                },
                limit,
            )
            .unwrap_err();
        assert_eq!(predicted, enforced);
        assert_eq!(
            predicted.to_string(),
            "input contains more than 256 NZB members"
        );
    }

    #[test]
    fn reads_raw_nzb() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("release.nzb");
        fs::write(&path, minimal_nzb("raw")).unwrap();

        let output = read_nzbs_from_path(&path).unwrap();

        assert_eq!(output.nzbs.len(), 1);
        assert_eq!(output.nzbs[0].filename, "release.nzb");
    }

    #[test]
    fn reads_xz_nzb() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("release.nzb.xz");
        fs::write(&path, xz_compress(&minimal_nzb("xz"))).unwrap();

        let output = read_nzbs_from_path(&path).unwrap();

        assert_eq!(output.nzbs.len(), 1);
        assert_eq!(output.nzbs[0].filename, "release.nzb");
    }

    #[test]
    fn reads_tar_xz_nzb_bundle() {
        let temp = tempfile::tempdir().unwrap();
        let tar_path = temp.path().join("release.tar");
        let path = temp.path().join("release.tar.xz");
        let file = File::create(&tar_path).unwrap();
        let mut tar = tar::Builder::new(file);
        let bytes = minimal_nzb("tar-xz");
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        tar.append_data(
            &mut header,
            "folder/release.nzb",
            std::io::Cursor::new(bytes),
        )
        .unwrap();
        tar.finish().unwrap();
        fs::write(&path, xz_compress(&fs::read(&tar_path).unwrap())).unwrap();

        let output = read_nzbs_from_path(&path).unwrap();

        assert_eq!(output.nzbs.len(), 1);
        assert_eq!(output.nzbs[0].filename, "release.nzb");
    }

    /// NZBs, one in a folder, beside files that are not NZBs.
    const UPLOAD_MEMBERS: &[(&str, bool)] = &[
        ("one.nzb", true),
        ("readme.txt", false),
        ("folder/two.nzb", true),
        ("folder/cover.jpg", false),
        ("list.nzb.txt", false),
        ("three.nzb.gz", true),
        ("folder/four.nzb.zst", true),
        ("five.NZB.XZ", true),
        ("six.nzb.zstd", true),
        ("notes.txt.gz", false),
    ];

    /// What the NZB `name` decodes to.
    fn upload_nzb_document(name: &str) -> Vec<u8> {
        minimal_nzb(name.rsplit('/').next().unwrap())
    }

    fn upload_member_bytes(name: &str, is_nzb: bool) -> Vec<u8> {
        if !is_nzb {
            return format!("loose {name}").into_bytes();
        }
        let document = upload_nzb_document(name);
        let lower = name.to_ascii_lowercase();
        if lower.ends_with(".gz") {
            let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            gzip.write_all(&document).unwrap();
            gzip.finish().unwrap()
        } else if lower.ends_with(".zst") || lower.ends_with(".zstd") {
            zstd::encode_all(document.as_slice(), 1).unwrap()
        } else if lower.ends_with(".xz") {
            xz_compress(&document)
        } else {
            document
        }
    }

    fn upload_tar(members: &[(&str, bool)]) -> Vec<u8> {
        let mut tar = tar::Builder::new(Vec::new());
        for (name, is_nzb) in members {
            let bytes = upload_member_bytes(name, *is_nzb);
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            tar.append_data(&mut header, name, std::io::Cursor::new(bytes))
                .unwrap();
        }
        tar.into_inner().unwrap()
    }

    fn upload_zip(members: &[(&str, bool)]) -> Vec<u8> {
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        for (name, is_nzb) in members {
            zip.start_file(*name, zip::write::SimpleFileOptions::default())
                .unwrap();
            zip.write_all(&upload_member_bytes(name, *is_nzb)).unwrap();
        }
        zip.finish().unwrap().into_inner()
    }

    fn upload_archives(members: &[(&str, bool)]) -> Vec<(&'static str, Vec<u8>)> {
        let tar = upload_tar(members);
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gzip.write_all(&tar).unwrap();
        let mut bzip = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::fast());
        bzip.write_all(&tar).unwrap();
        vec![
            ("batch.zip", upload_zip(members)),
            ("batch.tar", tar.clone()),
            ("batch.tar.gz", gzip.finish().unwrap()),
            ("batch.tbz2", bzip.finish().unwrap()),
            ("batch.tar.xz", xz_compress(&tar)),
        ]
    }

    #[test]
    fn an_uploaded_archive_yields_only_its_nzbs() {
        for (name, bytes) in upload_archives(UPLOAD_MEMBERS) {
            assert!(is_nzb_archive_name(name), "{name}");
            let output = read_nzbs_from_archive(name, std::io::Cursor::new(bytes))
                .unwrap_or_else(|error| panic!("{name}: {error:?}"));
            let names: Vec<_> = output
                .nzbs
                .iter()
                .map(|nzb| nzb.filename.as_str())
                .collect();
            assert_eq!(
                names,
                [
                    "one.nzb",
                    "two.nzb",
                    "three.nzb",
                    "four.nzb",
                    "five.NZB",
                    "six.nzb"
                ],
                "{name}"
            );
            let members = UPLOAD_MEMBERS.iter().filter(|(_, is_nzb)| *is_nzb);
            for (nzb, (member, _)) in output.nzbs.iter().zip(members) {
                assert_eq!(nzb.bytes, upload_nzb_document(member), "{name}: {member}");
            }
            assert!(output.permanent_errors.is_empty(), "{name}");
        }
    }

    #[test]
    fn a_compressed_member_is_held_to_the_limit_once_decompressed() {
        let document = vec![b'x'; 4096];
        let gzip = {
            let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
            gzip.write_all(&document).unwrap();
            gzip.finish().unwrap()
        };
        let zstd = zstd::encode_all(document.as_slice(), 19).unwrap();
        let xz = xz_compress(&document);
        for (codec, bytes) in [
            (NzbMemberCodec::Gzip, gzip),
            (NzbMemberCodec::Zstd, zstd),
            (NzbMemberCodec::Xz, xz),
        ] {
            assert!(bytes.len() < 1024, "{codec:?}");
            assert_eq!(
                read_nzb_member(codec, bytes.as_slice(), 4096).unwrap(),
                document,
                "{codec:?}"
            );
            assert!(
                read_nzb_member(codec, bytes.as_slice(), 1024).is_err(),
                "{codec:?}"
            );
        }
    }

    #[test]
    fn a_corrupt_compressed_member_is_reported_and_the_rest_are_kept() {
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default();
        zip.start_file("good.nzb", options).unwrap();
        zip.write_all(&minimal_nzb("good.nzb")).unwrap();
        zip.start_file("bad.nzb.zst", options).unwrap();
        zip.write_all(b"not zstd").unwrap();
        let bytes = zip.finish().unwrap().into_inner();

        let output = read_nzbs_from_archive("batch.zip", std::io::Cursor::new(bytes)).unwrap();

        assert_eq!(output.nzbs.len(), 1);
        assert_eq!(output.nzbs[0].filename, "good.nzb");
        assert_eq!(
            output.permanent_errors.len(),
            1,
            "{:?}",
            output.permanent_errors
        );
        assert!(
            output.permanent_errors[0]
                .to_string()
                .contains("bad.nzb.zst")
        );
    }

    #[test]
    fn an_uploaded_archive_without_an_nzb_is_refused() {
        let loose = [("readme.txt", false), ("folder/cover.jpg", false)];
        for (name, bytes) in upload_archives(&loose) {
            assert!(
                matches!(
                    read_nzbs_from_archive(name, std::io::Cursor::new(bytes)),
                    Err(IntakeError::Permanent(_))
                ),
                "{name}"
            );
        }
    }

    #[test]
    fn only_zip_tar_and_7z_names_are_upload_archives() {
        for name in ["a.zip", "a.tar", "a.tgz", "a.tar.bz2", "a.txz", "a.7z"] {
            assert!(is_nzb_archive_name(name), "{name}");
        }
        for name in ["a.nzb", "a.nzb.gz", "a.rar", "a.7z.001", "a.torrent"] {
            assert!(!is_nzb_archive_name(name), "{name}");
        }
        assert!(matches!(
            read_nzbs_from_archive("a.rar", std::io::Cursor::new(Vec::new())),
            Err(IntakeError::Permanent(_))
        ));
    }

    #[test]
    fn reads_multi_nzb_zip() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("batch.zip");
        let file = File::create(&path).unwrap();
        let mut zip = zip::ZipWriter::new(file);
        let options = zip::write::SimpleFileOptions::default();
        zip.start_file("one.nzb", options).unwrap();
        zip.write_all(&minimal_nzb("one")).unwrap();
        zip.start_file("folder/two.nzb", options).unwrap();
        zip.write_all(&minimal_nzb("two")).unwrap();
        zip.finish().unwrap();

        let output = read_nzbs_from_path(&path).unwrap();

        assert_eq!(output.nzbs.len(), 2);
        assert_eq!(output.nzbs[0].filename, "one.nzb");
        assert_eq!(output.nzbs[1].filename, "two.nzb");
    }

    #[test]
    fn rejects_a_zip_whose_local_header_names_another_member() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("cloaked.zip");
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default();
        zip.start_file("one.nzb", options).unwrap();
        zip.write_all(&minimal_nzb("one")).unwrap();
        zip.start_file("two.nzb", options).unwrap();
        zip.write_all(&minimal_nzb("two")).unwrap();
        let mut bytes = zip.finish().unwrap().into_inner();
        // The directory's name for the second entry, not its local header's.
        let central = bytes
            .array_windows::<7>()
            .rposition(|window| window == b"two.nzb")
            .unwrap();
        bytes[central..central + 7].copy_from_slice(b"t0o.nzb");
        std::fs::write(&path, bytes).unwrap();

        let error = read_nzbs_from_path(&path).unwrap_err();

        assert!(
            error.to_string().contains("header inconsistency"),
            "{error}"
        );
    }

    #[test]
    fn reads_valid_zip_members_and_reports_permanent_member_errors() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("mixed.zip");
        let file = File::create(&path).unwrap();
        let mut zip = zip::ZipWriter::new(file);
        let options = zip::write::SimpleFileOptions::default();
        zip.start_file("one.nzb", options).unwrap();
        zip.write_all(&minimal_nzb("one")).unwrap();
        zip.start_file("../bad.nzb", options).unwrap();
        zip.write_all(&minimal_nzb("bad")).unwrap();
        zip.finish().unwrap();

        let output = read_nzbs_from_path(&path).unwrap();

        assert_eq!(output.nzbs.len(), 1);
        assert_eq!(output.nzbs[0].filename, "one.nzb");
        assert_eq!(output.permanent_errors.len(), 1);
        assert!(
            output.permanent_errors[0]
                .to_string()
                .contains("unsafe zip entry path")
        );
    }

    // A tar names any number of members that are refused, in few compressed
    // bytes: the first are named, the rest counted, and the NZB after them is
    // still taken.
    #[test]
    fn refused_members_past_a_bound_are_counted_not_held() {
        let tar_of = |name: &str, refused: usize| {
            let mut tar = tar::Builder::new(Vec::new());
            for _ in 0..refused {
                let mut header = tar::Header::new_gnu();
                header.set_size(0);
                header.set_mode(0o644);
                tar.append_data(&mut header, name, std::io::empty())
                    .unwrap();
            }
            let nzb = minimal_nzb("kept");
            let mut header = tar::Header::new_gnu();
            header.set_size(nzb.len() as u64);
            header.set_mode(0o644);
            tar.append_data(&mut header, "kept.nzb", nzb.as_slice())
                .unwrap();
            tar.into_inner().unwrap()
        };
        let long = format!("a\\{}.nzb", "b".repeat(4000));
        for (name, refused) in [("a\\b.nzb", 5000), (long.as_str(), 100)] {
            let output =
                read_nzbs_from_archive("in.tar", io::Cursor::new(tar_of(name, refused))).unwrap();
            assert_eq!(output.nzbs.len(), 1);
            let (last, held) = output.permanent_errors.split_last().unwrap();
            assert!(held.len() <= MAX_HELD_FAULTS);
            let text: usize = held.iter().map(|fault| fault.to_string().len()).sum();
            assert!(text <= MAX_HELD_FAULT_TEXT);
            assert!(
                matches!(last, PermanentFault::MoreRefused(more)
                    if *more == (refused - held.len()) as u64),
                "{last}"
            );
        }

        // Few enough are all named, as they come.
        let output =
            read_nzbs_from_archive("in.tar", io::Cursor::new(tar_of("a\\b.nzb", 3))).unwrap();
        assert_eq!(output.permanent_errors.len(), 3);
    }

    #[test]
    fn rejects_unsafe_zip_member_path() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("unsafe.zip");
        let file = File::create(&path).unwrap();
        let mut zip = zip::ZipWriter::new(file);
        let options = zip::write::SimpleFileOptions::default();
        zip.start_file("../bad.nzb", options).unwrap();
        zip.write_all(&minimal_nzb("bad")).unwrap();
        zip.finish().unwrap();

        let error = read_nzbs_from_path(&path).unwrap_err();

        assert!(error.to_string().contains("unsafe zip entry path"));
    }

    #[test]
    fn intake_output_rejects_too_many_nzb_members() {
        let mut output = IntakeOutput::default();
        for idx in 0..MAX_NZB_MEMBERS_PER_INPUT {
            output
                .push_nzb(
                    ExtractedNzb {
                        filename: format!("{idx}.nzb"),
                        bytes: vec![0],
                    },
                    1024 * 1024,
                )
                .unwrap();
        }

        let error = output
            .push_nzb(
                ExtractedNzb {
                    filename: "overflow.nzb".to_string(),
                    bytes: vec![0],
                },
                1024 * 1024,
            )
            .unwrap_err();

        assert_eq!(error, MemberRejected::TooMany);
    }

    #[test]
    fn intake_output_rejects_total_extracted_nzb_bytes_over_cap() {
        let mut output = IntakeOutput::default();
        for idx in 0..16 {
            output
                .push_nzb(
                    ExtractedNzb {
                        filename: format!("{idx}.nzb"),
                        bytes: vec![0; 10],
                    },
                    10,
                )
                .unwrap();
        }

        let error = output
            .push_nzb(
                ExtractedNzb {
                    filename: "overflow.nzb".to_string(),
                    bytes: vec![0],
                },
                10,
            )
            .unwrap_err();

        assert_eq!(error, MemberRejected::TooLarge { limit: 160 });
        assert_eq!(
            error.to_string(),
            "extracted NZB members exceed 160 total bytes"
        );
    }

    #[test]
    fn rar_limits_bind_data_segment_and_unpacked_size_to_input_limit() {
        let limits = rar_limits(123);

        assert_eq!(limits.max_data_segment, 123);
        assert_eq!(limits.max_unpacked_size, 123);
    }

    #[test]
    fn a_rar_member_waits_only_for_what_can_still_come() {
        let missing = unrar_rs::RarError::MissingVolume {
            volume: 2,
            member: "release.nzb".to_string(),
        };
        let words = missing.to_string();
        let RarMemberFault::Transient(fault) = RarMemberFault::from(missing) else {
            panic!("a missing volume is waited for");
        };
        assert_eq!(fault.to_string(), words);

        let copied = unrar_rs::RarError::CorruptArchive {
            detail: "RAR file-copy source member 1 appears after a.nzb and is not available yet"
                .to_string(),
        };
        assert!(matches!(
            RarMemberFault::from(io::Error::other(copied)),
            RarMemberFault::Transient(TransientFault::Rar(_))
        ));
        assert!(matches!(
            RarMemberFault::from(io::Error::from(io::ErrorKind::PermissionDenied)),
            RarMemberFault::Transient(TransientFault::Io(_))
        ));
        for refused in [
            unrar_rs::RarError::CorruptArchive {
                detail: "bad block".to_string(),
            },
            unrar_rs::RarError::resource_limit(
                unrar_rs::LimitKind::UnpackedSize,
                5,
                4,
                Some("release.nzb".to_string()),
            ),
        ] {
            assert!(matches!(
                RarMemberFault::from(refused),
                RarMemberFault::Permanent(_)
            ));
        }
    }

    // A 7z's index is at its end, so one still being written ends early.
    #[test]
    fn a_7z_still_being_written_is_tried_again_and_no_7z_is_not() {
        let read = |bytes: Vec<u8>| read_nzbs_from_archive("a.7z", std::io::Cursor::new(bytes));
        let cut = read(b"7z\xBC\xAF\x27\x1C\x00\x04".to_vec()).unwrap_err();
        assert!(
            matches!(cut, IntakeError::Transient(TransientFault::SevenZip(_))),
            "{cut}"
        );
        let refused = read(vec![b'x'; 64]).unwrap_err();
        assert!(
            matches!(refused, IntakeError::Permanent(PermanentFault::SevenZip(_))),
            "{refused}"
        );
        assert!(
            refused
                .to_string()
                .starts_with("permanent intake error: 7z extraction failed: "),
            "{refused}"
        );
    }

    // What a scan report and the upload page say of a refused input.
    #[test]
    fn an_intake_fault_reads_as_its_cause_says() {
        let unsafe_path = || UnsafePath {
            archive: ArchiveKind::Tar,
            name: "../a.nzb".to_string(),
        };
        let failed = || io::Error::other("it failed");
        for (fault, words) in [
            (
                PermanentFault::from(unsafe_path()),
                "permanent intake error: unsafe tar entry path: ../a.nzb",
            ),
            (
                PermanentFault::Backslash(unsafe_path()),
                "unsafe tar entry path: ../a.nzb",
            ),
            (
                PermanentFault::NoNzbs,
                "input did not contain any NZB files",
            ),
            (
                PermanentFault::Member {
                    archive: ArchiveKind::SevenZip,
                    name: "a.nzb".to_string(),
                    error: failed(),
                },
                "failed to read 7z NZB member a.nzb: it failed",
            ),
            (
                PermanentFault::AllRefused(vec![
                    PermanentFault::TarEntry(failed()),
                    PermanentFault::RarMemberTooLarge {
                        name: "b.nzb".to_string(),
                        limit: 9,
                    },
                ]),
                "failed to read tar entry: it failed; RAR NZB member b.nzb exceeds 9 bytes",
            ),
        ] {
            assert_eq!(fault.to_string(), words);
        }
        assert_eq!(
            TransientFault::NotFirstVolume.to_string(),
            "waiting for first archive volume"
        );
        assert!(std::mem::size_of::<IntakeError>() < 128);
    }
}
