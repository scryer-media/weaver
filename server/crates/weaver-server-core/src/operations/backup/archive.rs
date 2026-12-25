// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashSet;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use argon2::{Algorithm, Argon2, Params, Version};

use super::manifest::{BackupManifest, BackupServiceError, io_err, validate_manifest_structure};
use super::permissions::set_file_owner_only;
use weaver_server_base::security::RuntimeSecurityConfig;
use weaver_server_disk::store::{Cause, Disk, DiskFile, Location, OpenMode};

// A file its reader, a decoder or an archive library reads itself.
fn open_local(path: &Path) -> Result<File, std::io::Error> {
    Ok(Disk::local()
        .open_blocking(&Location::local(path), OpenMode::Read)
        .and_then(DiskFile::into_local)?)
}

#[cfg(test)]
pub(crate) fn write_plain_archive(
    dest: &Path,
    manifest: &BackupManifest,
    backup_db_path: &Path,
) -> Result<(), std::io::Error> {
    let file = File::create(dest)?;
    let encoder = zstd::stream::write::Encoder::new(file, 19)?;
    let mut tar = tar::Builder::new(encoder);

    let manifest_bytes = weaver_json::to_vec_pretty(manifest)?;
    let mut header = tar::Header::new_gnu();
    header.set_size(manifest_bytes.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    tar.append_data(&mut header, "manifest.json", manifest_bytes.as_slice())?;
    tar.append_path_with_name(backup_db_path, "backup.db")?;

    let encoder = tar.into_inner()?;
    encoder.finish()?;
    Ok(())
}

const BUNDLE_MAGIC: [u8; 8] = [0x57, 0x42, 0x45, 0x5f, 0x96, 0x31, 0xc4, 0x2a];
const BUNDLE_ENCRYPTION_VERSION: u8 = 2;
const BUNDLE_CHUNK_SIZE: usize = 1024 * 1024;
const BUNDLE_TAG_SIZE: usize = 16;
const BUNDLE_MAX_CIPHERTEXT_CHUNK: usize = BUNDLE_CHUNK_SIZE + BUNDLE_TAG_SIZE;
const BUNDLE_SALT_SIZE: usize = 16;
const BUNDLE_NONCE_PREFIX_SIZE: usize = 4;
const BUNDLE_METADATA_SIZE: usize = BUNDLE_SALT_SIZE + BUNDLE_NONCE_PREFIX_SIZE;
const MAX_BUNDLE_ARCHIVE_ENTRIES: usize = 250_000;
const MAX_BUNDLE_RAW_ARCHIVE_ENTRIES: usize = MAX_BUNDLE_ARCHIVE_ENTRIES * 2;
const MAX_BUNDLE_PATH_BYTES: usize = 4_096;
const MAX_BUNDLE_CUMULATIVE_PATH_BYTES: usize = 64 * 1024 * 1024;
const MAX_BUNDLE_LONG_NAME_BYTES: usize =
    MAX_BUNDLE_CUMULATIVE_PATH_BYTES + MAX_BUNDLE_ARCHIVE_ENTRIES;
const MAX_BACKUP_ZSTD_WINDOW_LOG: u32 = 26;
// Top-level directory pre-0.9 bundles used for extension packages. Weaver no
// longer writes it; the name survives only to recognize and skip those entries.
const LEGACY_MANAGED_PACKAGE_DIR: &str = "managed-extensions";

pub(super) use weaver_server_composition::operations::backup::archive::BackupCancellation;

struct AtomicOutputWriter {
    temp: tempfile::NamedTempFile,
    writer: BufWriter<File>,
    destination: PathBuf,
    cancellation: super::archive::BackupCancellation,
}

impl AtomicOutputWriter {
    fn new(destination: &Path) -> Result<Self, std::io::Error> {
        let parent = destination.parent().unwrap_or_else(|| Path::new("."));
        Disk::local().create_dir_all_blocking(&Location::local(parent))?;
        let temp = tempfile::Builder::new()
            .prefix(".weaver-backup-")
            .tempfile_in(parent)?;
        set_file_owner_only(temp.path())?;
        let writer = BufWriter::new(temp.reopen()?);
        Ok(Self {
            temp,
            writer,
            destination: destination.to_path_buf(),
            cancellation: super::archive::BackupCancellation::new(),
        })
    }

    fn finish(mut self) -> Result<(), std::io::Error> {
        if self.cancellation.is_cancelled() {
            return Err(std::io::Error::other("backup cancelled"));
        }
        self.writer.flush()?;
        let file = self
            .writer
            .into_inner()
            .map_err(|error| error.into_error())?;
        file.sync_all()?;
        drop(file);
        if self.cancellation.is_cancelled() {
            return Err(std::io::Error::other("backup cancelled"));
        }
        self.temp
            .persist(&self.destination)
            .map_err(|error| error.error)?;
        set_file_owner_only(&self.destination)?;
        #[cfg(unix)]
        {
            let parent = self.destination.parent().unwrap_or_else(|| Path::new("."));
            let parent = Location::local(parent);
            Disk::local().sync_blocking(&parent)?.noted(&parent);
        }
        Ok(())
    }
}

impl Write for AtomicOutputWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.cancellation.is_cancelled() {
            return Err(std::io::Error::other("backup cancelled"));
        }
        self.writer.write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()
    }
}

struct BundleChunkWriter<W> {
    writer: W,
    cipher: Aes256Gcm,
    metadata: [u8; BUNDLE_METADATA_SIZE],
    nonce_prefix: [u8; BUNDLE_NONCE_PREFIX_SIZE],
    chunk_index: u64,
    buffer: Vec<u8>,
}

impl<W: Write> BundleChunkWriter<W> {
    fn new(mut writer: W, password: &str) -> Result<Self, std::io::Error> {
        let mut salt = [0_u8; BUNDLE_SALT_SIZE];
        let mut nonce_prefix = [0_u8; BUNDLE_NONCE_PREFIX_SIZE];
        getrandom::fill(&mut salt).map_err(std::io::Error::other)?;
        getrandom::fill(&mut nonce_prefix).map_err(std::io::Error::other)?;
        let mut metadata = [0_u8; BUNDLE_METADATA_SIZE];
        metadata[..BUNDLE_SALT_SIZE].copy_from_slice(&salt);
        metadata[BUNDLE_SALT_SIZE..].copy_from_slice(&nonce_prefix);
        let key = derive_bundle_key(password, &salt)?;
        let cipher = Aes256Gcm::new_from_slice(&key).map_err(std::io::Error::other)?;

        writer.write_all(&BUNDLE_MAGIC)?;
        writer.write_all(&[BUNDLE_ENCRYPTION_VERSION])?;
        writer.write_all(&(BUNDLE_METADATA_SIZE as u32).to_be_bytes())?;
        writer.write_all(&metadata)?;
        Ok(Self {
            writer,
            cipher,
            metadata,
            nonce_prefix,
            chunk_index: 0,
            buffer: Vec::with_capacity(BUNDLE_CHUNK_SIZE),
        })
    }

    fn write_chunk(&mut self, plaintext: &[u8]) -> Result<(), std::io::Error> {
        let nonce_bytes = bundle_nonce(self.nonce_prefix, self.chunk_index);
        let aad = bundle_aad(&self.metadata, self.chunk_index);
        let nonce = Nonce::try_from(nonce_bytes.as_slice()).map_err(std::io::Error::other)?;
        let ciphertext = self
            .cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: plaintext,
                    aad: &aad,
                },
            )
            .map_err(|_| std::io::Error::other("failed to encrypt backup chunk"))?;
        let length = u32::try_from(ciphertext.len())
            .map_err(|_| std::io::Error::other("encrypted backup chunk is too large"))?;
        self.writer.write_all(&length.to_be_bytes())?;
        self.writer.write_all(&ciphertext)?;
        self.chunk_index = self
            .chunk_index
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other("backup chunk index overflow"))?;
        Ok(())
    }

    fn flush_buffer(&mut self) -> Result<(), std::io::Error> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let buffer = std::mem::take(&mut self.buffer);
        self.write_chunk(&buffer)
    }

    fn finish(mut self) -> Result<W, std::io::Error> {
        self.flush_buffer()?;
        self.write_chunk(&[])?;
        self.writer.flush()?;
        Ok(self.writer)
    }
}

impl<W: Write> Write for BundleChunkWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let mut consumed = 0;
        while consumed < bytes.len() {
            let available = BUNDLE_CHUNK_SIZE - self.buffer.len();
            let count = available.min(bytes.len() - consumed);
            self.buffer
                .extend_from_slice(&bytes[consumed..consumed + count]);
            consumed += count;
            if self.buffer.len() == BUNDLE_CHUNK_SIZE {
                self.flush_buffer()?;
            }
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.flush_buffer()?;
        self.writer.flush()
    }
}

type BundleStreamError = Arc<Mutex<Option<BackupServiceError>>>;

struct BundleChunkReader<R> {
    reader: R,
    cipher: Aes256Gcm,
    metadata: [u8; BUNDLE_METADATA_SIZE],
    nonce_prefix: [u8; BUNDLE_NONCE_PREFIX_SIZE],
    chunk_index: u64,
    plaintext: Vec<u8>,
    offset: usize,
    finished: bool,
    error: BundleStreamError,
}

impl<R: Read> BundleChunkReader<R> {
    fn new(mut reader: R, password: &str) -> Result<(Self, BundleStreamError), BackupServiceError> {
        let mut magic = [0_u8; BUNDLE_MAGIC.len()];
        reader.read_exact(&mut magic).map_err(io_err)?;
        if magic != BUNDLE_MAGIC {
            return Err(BackupServiceError::Validation(
                "backup does not use the logical bundle envelope".into(),
            ));
        }
        let mut version = [0_u8; 1];
        reader.read_exact(&mut version).map_err(io_err)?;
        if version[0] != BUNDLE_ENCRYPTION_VERSION {
            return Err(BackupServiceError::Validation(format!(
                "unsupported encrypted backup version {}",
                version[0]
            )));
        }
        let mut metadata_length = [0_u8; 4];
        reader.read_exact(&mut metadata_length).map_err(io_err)?;
        if u32::from_be_bytes(metadata_length) as usize != BUNDLE_METADATA_SIZE {
            return Err(BackupServiceError::Validation(
                "backup encryption metadata is invalid".into(),
            ));
        }
        let mut metadata = [0_u8; BUNDLE_METADATA_SIZE];
        reader.read_exact(&mut metadata).map_err(io_err)?;
        let mut salt = [0_u8; BUNDLE_SALT_SIZE];
        salt.copy_from_slice(&metadata[..BUNDLE_SALT_SIZE]);
        let mut nonce_prefix = [0_u8; BUNDLE_NONCE_PREFIX_SIZE];
        nonce_prefix.copy_from_slice(&metadata[BUNDLE_SALT_SIZE..]);
        let key = derive_bundle_key(password, &salt).map_err(io_err)?;
        let cipher = Aes256Gcm::new_from_slice(&key)
            .map_err(|error| BackupServiceError::Io(error.to_string()))?;
        let error = Arc::new(Mutex::new(None));
        Ok((
            Self {
                reader,
                cipher,
                metadata,
                nonce_prefix,
                chunk_index: 0,
                plaintext: Vec::new(),
                offset: 0,
                finished: false,
                error: Arc::clone(&error),
            },
            error,
        ))
    }

    fn fill(&mut self) -> Result<(), BackupServiceError> {
        if self.finished {
            return Ok(());
        }
        let mut length = [0_u8; 4];
        let mut read = 0;
        while read < length.len() {
            match self.reader.read(&mut length[read..]).map_err(io_err)? {
                0 if read == 0 => {
                    return Err(BackupServiceError::Validation(
                        "encrypted backup is missing its authenticated terminator".into(),
                    ));
                }
                0 => {
                    return Err(BackupServiceError::Validation(
                        "encrypted backup chunk length is truncated".into(),
                    ));
                }
                count => read += count,
            }
        }
        let length = u32::from_be_bytes(length) as usize;
        if !(BUNDLE_TAG_SIZE..=BUNDLE_MAX_CIPHERTEXT_CHUNK).contains(&length) {
            return Err(BackupServiceError::Validation(
                "encrypted backup payload length is invalid".into(),
            ));
        }
        let mut ciphertext = vec![0_u8; length];
        self.reader.read_exact(&mut ciphertext).map_err(|_| {
            BackupServiceError::Validation("encrypted backup payload is truncated".into())
        })?;
        let nonce = bundle_nonce(self.nonce_prefix, self.chunk_index);
        let aad = bundle_aad(&self.metadata, self.chunk_index);
        let nonce =
            Nonce::try_from(nonce.as_slice()).map_err(|_| BackupServiceError::InvalidPassword)?;
        self.plaintext = self
            .cipher
            .decrypt(
                &nonce,
                Payload {
                    msg: &ciphertext,
                    aad: &aad,
                },
            )
            .map_err(|_| BackupServiceError::InvalidPassword)?;
        self.offset = 0;
        self.chunk_index = self
            .chunk_index
            .checked_add(1)
            .ok_or_else(|| BackupServiceError::Validation("backup chunk index overflow".into()))?;
        if self.plaintext.is_empty() {
            let mut trailing = [0_u8; 1];
            if self.reader.read(&mut trailing).map_err(io_err)? != 0 {
                return Err(BackupServiceError::Validation(
                    "encrypted backup has data after its authenticated terminator".into(),
                ));
            }
            self.finished = true;
        }
        Ok(())
    }
}

impl<R: Read> Read for BundleChunkReader<R> {
    fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
        while self.offset >= self.plaintext.len() && !self.finished {
            if let Err(error) = self.fill() {
                let mut recorded = self
                    .error
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner());
                if recorded.is_none() {
                    *recorded = Some(error.clone());
                }
                return Err(std::io::Error::other(error));
            }
        }
        if self.offset >= self.plaintext.len() || output.is_empty() {
            return Ok(0);
        }
        let available = &self.plaintext[self.offset..];
        let count = available.len().min(output.len());
        output[..count].copy_from_slice(&available[..count]);
        self.offset += count;
        Ok(count)
    }
}

type BundleWriteEntry = (PathBuf, PathBuf, bool);

fn bundle_write_entries(staging_root: &Path) -> Result<Vec<BundleWriteEntry>, std::io::Error> {
    let manifest_path = staging_root.join("manifest.json");
    let manifest: BackupManifest =
        weaver_json::from_slice(&Disk::local().read_blocking(&Location::local(&manifest_path))?)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    validate_manifest_structure(&manifest)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;

    let mut entries = vec![
        (manifest_path, PathBuf::from("manifest.json"), false),
        (
            staging_root.join("instance-secrets.json"),
            PathBuf::from("instance-secrets.json"),
            false,
        ),
    ];
    let tables_dir = staging_root.join("tables");
    let mut tables = Disk::local()
        .list_blocking(&Location::local(&tables_dir))?
        .collect::<Result<Vec<_>, _>>()?;
    tables.sort_by(|one, other| one.name().cmp(&other.name()));
    let actual_tables = tables
        .iter()
        .filter_map(|entry| {
            entry
                .name()
                .to_str()
                .and_then(|name| name.strip_suffix(".ndjson"))
                .map(ToOwned::to_owned)
        })
        .collect::<HashSet<_>>();
    if actual_tables.len() != tables.len()
        || actual_tables != manifest.tables.keys().cloned().collect()
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "backup table files do not match the manifest",
        ));
    }
    entries.extend(tables.into_iter().map(|table| {
        (
            tables_dir.join(table.name()),
            Path::new("tables").join(table.name()),
            false,
        )
    }));

    let expansion_limit =
        RuntimeSecurityConfig::from_env_or_default_for_tests().backup_upload_limit_bytes;
    let mut seen = HashSet::new();
    let mut path_bytes = 0_usize;
    let mut total = 0_u64;
    if entries.len() > MAX_BUNDLE_ARCHIVE_ENTRIES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("backup archive contains more than {MAX_BUNDLE_ARCHIVE_ENTRIES} entries"),
        ));
    }
    for (source, destination, _) in &entries {
        record_portable_bundle_path(destination, &mut seen, &mut path_bytes)
            .map_err(|message| std::io::Error::new(std::io::ErrorKind::InvalidData, message))?;
        let stat = Disk::local().stat_entry_blocking(&Location::local(source))?;
        if !stat.is_plain_file() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("{} is not a regular file", source.display()),
            ));
        }
        if matches!(
            destination.to_str(),
            Some("manifest.json" | "instance-secrets.json")
        ) && stat.len > 1024 * 1024
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("{} exceeds 1 MiB", destination.display()),
            ));
        }
        total = total.checked_add(stat.len).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "backup archive is too large",
            )
        })?;
        if total > expansion_limit {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("backup archive expands beyond {expansion_limit} bytes"),
            ));
        }
    }
    Ok(entries)
}

#[cfg(test)]
pub(crate) fn write_bundle_archive(
    destination: &Path,
    password: &str,
    staging_root: &Path,
) -> Result<(), std::io::Error> {
    write_bundle_archive_cancellable(
        destination,
        password,
        staging_root,
        super::archive::BackupCancellation::new(),
    )
}

pub(crate) fn write_bundle_archive_cancellable(
    destination: &Path,
    password: &str,
    staging_root: &Path,
    cancellation: super::archive::BackupCancellation,
) -> Result<(), std::io::Error> {
    let entries = bundle_write_entries(staging_root)?;
    let mut atomic = AtomicOutputWriter::new(destination)?;
    atomic.cancellation = cancellation;
    let encrypted = BundleChunkWriter::new(atomic, password)?;
    let encoder = zstd::stream::write::Encoder::new(encrypted, 3)?;
    let mut archive = tar::Builder::new(encoder);
    for (source, destination, preserve_executable) in entries {
        append_regular_file(&mut archive, &source, destination, preserve_executable)?;
    }
    let encoder = archive.into_inner()?;
    let encrypted = encoder.finish()?;
    let atomic = encrypted.finish()?;
    atomic.finish()?;
    let upload_limit =
        RuntimeSecurityConfig::from_env_or_default_for_tests().backup_upload_limit_bytes;
    let artifact = Location::local(destination);
    let artifact_bytes = Disk::local().stat_blocking(&artifact)?.len;
    if artifact_bytes > upload_limit {
        let _ = Disk::local().remove_file_blocking(&artifact);
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("encrypted backup exceeds {upload_limit} bytes"),
        ));
    }
    Ok(())
}

pub(crate) fn unpack_bundle_archive(
    input: &Path,
    output_dir: &Path,
    password: Option<String>,
) -> Result<BackupManifest, BackupServiceError> {
    let upload_limit =
        RuntimeSecurityConfig::from_env_or_default_for_tests().backup_upload_limit_bytes;
    let stat = Disk::local()
        .stat_blocking(&Location::local(input))
        .map_err(io_err)?;
    if stat.len > upload_limit {
        return Err(BackupServiceError::Validation(format!(
            "encrypted backup exceeds {upload_limit} bytes"
        )));
    }
    let password = password
        .filter(|value| !value.trim().is_empty())
        .ok_or(BackupServiceError::PasswordRequired)?;
    let file = open_local(input).map_err(io_err)?;
    let (encrypted, stream_error) = BundleChunkReader::new(BufReader::new(file), &password)?;
    let mut decoder = zstd::stream::read::Decoder::new(encrypted).map_err(|error| {
        take_bundle_stream_error(&stream_error).unwrap_or_else(|| map_bundle_stream_error(error))
    })?;
    decoder
        .window_log_max(MAX_BACKUP_ZSTD_WINDOW_LOG)
        .map_err(map_bundle_stream_error)?;
    let manifest = unpack_bundle_entries(&mut decoder, output_dir)
        .map_err(|error| take_bundle_stream_error(&stream_error).unwrap_or(error))?;
    consume_zero_tar_padding(&mut decoder)
        .map_err(|error| take_bundle_stream_error(&stream_error).unwrap_or(error))?;
    let mut encrypted = decoder.finish();
    let trailing_plaintext =
        std::io::copy(&mut encrypted, &mut std::io::sink()).map_err(|error| {
            take_bundle_stream_error(&stream_error)
                .unwrap_or_else(|| map_bundle_stream_error(error))
        })?;
    if trailing_plaintext != 0 {
        return Err(BackupServiceError::Validation(
            "backup contains plaintext after its zstd frame".into(),
        ));
    }
    Ok(manifest)
}

fn consume_zero_tar_padding<R: Read>(reader: &mut R) -> Result<(), BackupServiceError> {
    let mut buffer = [0_u8; 16 * 1024];
    let mut total = 0_usize;
    loop {
        let read = reader.read(&mut buffer).map_err(map_bundle_stream_error)?;
        if read == 0 {
            return Ok(());
        }
        total = total.saturating_add(read);
        if total > 1024 || buffer[..read].iter().any(|byte| *byte != 0) {
            return Err(BackupServiceError::Validation(
                "backup contains undeclared data after its tar archive".into(),
            ));
        }
    }
}

fn record_portable_bundle_path(
    path: &Path,
    seen: &mut HashSet<String>,
    cumulative_path_bytes: &mut usize,
) -> Result<(), &'static str> {
    let encoded_path_bytes = path.as_os_str().as_encoded_bytes().len();
    *cumulative_path_bytes = cumulative_path_bytes
        .checked_add(encoded_path_bytes)
        .ok_or("backup paths are too large")?;
    if !is_portable_archive_path(path)
        || path.components().count() > 64
        || encoded_path_bytes > MAX_BUNDLE_PATH_BYTES
        || *cumulative_path_bytes > MAX_BUNDLE_CUMULATIVE_PATH_BYTES
    {
        return Err("backup archive contains an unsafe path");
    }
    let collision_key = path
        .components()
        .filter_map(|component| match component {
            Component::Normal(component) => component.to_str(),
            _ => None,
        })
        .map(str::to_lowercase)
        .collect::<Vec<_>>()
        .join("/");
    if !seen.insert(collision_key) {
        return Err("backup archive contains a duplicate or case-colliding path");
    }
    Ok(())
}

fn is_portable_archive_path(path: &Path) -> bool {
    path.components().all(|component| {
        let Component::Normal(component) = component else {
            return false;
        };
        let Some(component) = component.to_str() else {
            return false;
        };
        !component.is_empty()
            && !component.contains(['\\', ':', '\0'])
            && !component.chars().any(char::is_control)
            && !component.ends_with(['.', ' '])
            && !is_windows_device_name(component)
    })
}

fn is_windows_device_name(component: &str) -> bool {
    let stem = component
        .split_once('.')
        .map_or(component, |(stem, _)| stem)
        .to_ascii_uppercase();
    if matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL" | "CLOCK$") {
        return true;
    }
    ["COM", "LPT"].iter().any(|prefix| {
        stem.strip_prefix(prefix).is_some_and(|suffix| {
            matches!(
                suffix,
                "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
    })
}

// Whether this entry is an extension package from a pre-0.9 bundle.
//
// Those entries are recognized so they can be skipped rather than rejected as
// undeclared: the rest of the bundle is the operator's real data, and refusing
// the whole restore over a payload nothing reads any more would cost them far
// more than the packages are worth. Path safety is already enforced for every
// entry before this is consulted.
fn is_legacy_managed_package_path(path: &Path) -> bool {
    path.components().next()
        == Some(Component::Normal(std::ffi::OsStr::new(
            LEGACY_MANAGED_PACKAGE_DIR,
        )))
}

fn unpack_bundle_entries<R: Read>(
    reader: R,
    output_dir: &Path,
) -> Result<BackupManifest, BackupServiceError> {
    let mut archive = tar::Archive::new(reader);
    let expansion_limit =
        RuntimeSecurityConfig::from_env_or_default_for_tests().backup_upload_limit_bytes;
    let mut seen = HashSet::new();
    let mut manifest = None::<BackupManifest>;
    let mut total = 0_u64;
    let mut raw_entry_count = 0_usize;
    let mut file_entry_count = 0_usize;
    let mut path_bytes = 0_usize;
    let mut long_name_bytes = 0_usize;
    let mut pending_long_name = None::<PathBuf>;
    for item in archive
        .entries()
        .map_err(map_bundle_stream_error)?
        .raw(true)
    {
        let mut entry = item.map_err(map_bundle_stream_error)?;
        raw_entry_count = raw_entry_count.saturating_add(1);
        if raw_entry_count > MAX_BUNDLE_RAW_ARCHIVE_ENTRIES {
            return Err(BackupServiceError::Validation(format!(
                "backup archive contains more than {MAX_BUNDLE_RAW_ARCHIVE_ENTRIES} raw entries"
            )));
        }
        let size = entry.header().size().map_err(map_bundle_stream_error)?;
        let kind = entry.header().entry_type();
        if kind.is_gnu_longname() {
            if pending_long_name.is_some() || size > (MAX_BUNDLE_PATH_BYTES as u64 + 1) {
                return Err(BackupServiceError::Validation(
                    "backup archive contains an invalid GNU long-name record".into(),
                ));
            }
            long_name_bytes = long_name_bytes.checked_add(size as usize).ok_or_else(|| {
                BackupServiceError::Validation(
                    "backup archive contains too much long-name metadata".into(),
                )
            })?;
            if long_name_bytes > MAX_BUNDLE_LONG_NAME_BYTES {
                return Err(BackupServiceError::Validation(
                    "backup archive contains too much long-name metadata".into(),
                ));
            }
            let mut bytes = Vec::with_capacity(size as usize);
            entry
                .read_to_end(&mut bytes)
                .map_err(map_bundle_stream_error)?;
            if bytes.last() == Some(&0) {
                bytes.pop();
            }
            if bytes.is_empty() || bytes.contains(&0) {
                return Err(BackupServiceError::Validation(
                    "backup archive contains an invalid GNU long-name record".into(),
                ));
            }
            let name = String::from_utf8(bytes).map_err(|_| {
                BackupServiceError::Validation("backup path is not valid UTF-8".into())
            })?;
            pending_long_name = Some(PathBuf::from(name));
            continue;
        }
        if !kind.is_file() {
            return Err(BackupServiceError::Validation(
                "backup archive contains an unsupported entry: non-regular file type".into(),
            ));
        }
        file_entry_count = file_entry_count.saturating_add(1);
        if file_entry_count > MAX_BUNDLE_ARCHIVE_ENTRIES {
            return Err(BackupServiceError::Validation(format!(
                "backup archive contains more than {MAX_BUNDLE_ARCHIVE_ENTRIES} files"
            )));
        }
        total = total
            .checked_add(size)
            .ok_or_else(|| BackupServiceError::Validation("backup archive is too large".into()))?;
        if total > expansion_limit {
            return Err(BackupServiceError::Validation(format!(
                "backup archive expands beyond {expansion_limit} bytes"
            )));
        }
        let path = match pending_long_name.take() {
            Some(path) => path,
            None => entry.path().map_err(map_bundle_stream_error)?.into_owned(),
        };
        record_portable_bundle_path(&path, &mut seen, &mut path_bytes)
            .map_err(|message| BackupServiceError::Validation(message.into()))?;
        let name = path.to_str().ok_or_else(|| {
            BackupServiceError::Validation("backup path is not valid UTF-8".into())
        })?;
        if name == "manifest.json" {
            if manifest.is_some() || seen.len() != 1 || size > 1024 * 1024 {
                return Err(BackupServiceError::Validation(
                    "manifest.json must be the first entry and at most 1 MiB".into(),
                ));
            }
            let mut bytes = Vec::with_capacity(size as usize);
            entry
                .read_to_end(&mut bytes)
                .map_err(map_bundle_stream_error)?;
            let parsed = weaver_json::from_slice::<BackupManifest>(&bytes)
                .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
            if !parsed.format_version.is_bundle_v2() {
                return Err(BackupServiceError::UnsupportedFormat(
                    parsed.format_version.to_string(),
                ));
            }
            validate_manifest_structure(&parsed)?;
            Disk::local()
                .write_blocking(&Location::local(output_dir.join("manifest.json")), &bytes)
                .map_err(io_err)?;
            manifest = Some(parsed);
            continue;
        }
        let manifest = manifest.as_ref().ok_or_else(|| {
            BackupServiceError::Validation(
                "backup is missing manifest.json as its first entry".into(),
            )
        })?;
        if name == "instance-secrets.json" && size > 1024 * 1024 {
            return Err(BackupServiceError::Validation(
                "instance-secrets.json exceeds 1 MiB".into(),
            ));
        }
        // Skipped, not unpacked: the body is left unread and the iterator moves
        // to the next entry. Everything protective above — the entry, size, and
        // path-safety limits — has already been applied to it.
        if is_legacy_managed_package_path(&path) {
            continue;
        }
        let declared = name == "instance-secrets.json"
            || path
                .strip_prefix("tables")
                .ok()
                .and_then(|relative| relative.to_str())
                .is_some_and(|relative| {
                    relative
                        .strip_suffix(".ndjson")
                        .is_some_and(|table| manifest.tables.contains_key(table))
                });
        if !declared {
            return Err(BackupServiceError::Validation(format!(
                "backup archive contains undeclared entry {name}"
            )));
        }
        let destination = output_dir.join(&path);
        if let Some(parent) = destination.parent() {
            Disk::local()
                .create_dir_all_blocking(&Location::local(parent))
                .map_err(io_err)?;
        }
        unpack_regular_file_new(&mut entry, &destination)?;
    }
    if pending_long_name.is_some() {
        return Err(BackupServiceError::Validation(
            "backup archive ends with an unresolved GNU long-name record".into(),
        ));
    }
    let manifest = manifest
        .ok_or_else(|| BackupServiceError::Validation("backup is missing manifest.json".into()))?;
    Ok(manifest)
}

fn map_bundle_stream_error(error: std::io::Error) -> BackupServiceError {
    let mut source = Some(&error as &(dyn std::error::Error + 'static));
    while let Some(current) = source {
        if let Some(backup) = current.downcast_ref::<BackupServiceError>() {
            return backup.clone();
        }
        source = current.source();
    }
    if matches!(
        error.kind(),
        std::io::ErrorKind::InvalidData | std::io::ErrorKind::UnexpectedEof
    ) {
        BackupServiceError::Validation(error.to_string())
    } else {
        BackupServiceError::Io(error.to_string())
    }
}

fn take_bundle_stream_error(
    error: &Arc<Mutex<Option<BackupServiceError>>>,
) -> Option<BackupServiceError> {
    error
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .take()
}

pub(crate) fn is_bundle_encrypted(path: &Path) -> Result<bool, BackupServiceError> {
    let mut header = [0_u8; BUNDLE_MAGIC.len()];
    let read = Disk::local()
        .open_blocking(&Location::local(path), OpenMode::Read)
        .and_then(|file| file.read_at(0, &mut header))
        .map_err(io_err)?;
    Ok(read == header.len() && header == BUNDLE_MAGIC)
}

fn append_regular_file<W: Write>(
    archive: &mut tar::Builder<W>,
    source: &Path,
    destination: impl AsRef<Path>,
    preserve_executable: bool,
) -> Result<(), std::io::Error> {
    let stat = Disk::local().stat_entry_blocking(&Location::local(source))?;
    if !stat.is_plain_file() {
        return Err(std::io::Error::other(format!(
            "{} is not a regular file",
            source.display()
        )));
    }
    let mut file = open_local(source)?;
    let mut header = tar::Header::new_gnu();
    header.set_size(stat.len);
    #[cfg(unix)]
    let mode = {
        use std::os::unix::fs::PermissionsExt as _;
        let executable = stat
            .permissions
            .is_some_and(|permissions| permissions.mode() & 0o111 != 0);
        if preserve_executable && executable {
            0o700
        } else {
            0o600
        }
    };
    #[cfg(not(unix))]
    let mode = {
        let _ = preserve_executable;
        0o600
    };
    header.set_mode(mode);
    header.set_entry_type(tar::EntryType::Regular);
    header.set_cksum();
    archive.append_data(&mut header, destination, &mut file)
}

fn unpack_regular_file_new<R: Read>(
    entry: &mut tar::Entry<'_, R>,
    destination: &Path,
) -> Result<(), BackupServiceError> {
    let executable = entry.header().mode().map_err(map_bundle_stream_error)? & 0o111 != 0;
    let disk = Disk::local();
    let at = Location::local(destination);
    let made = disk
        .open_blocking(&at, OpenMode::CreateNewPrivate)
        .and_then(DiskFile::into_local);
    let mut file = match made {
        Ok(file) => file,
        Err(error) if error.cause() == Cause::Exists => {
            return Err(BackupServiceError::Validation(
                "backup archive contains a duplicate or filesystem-colliding path".into(),
            ));
        }
        Err(error) => return Err(io_err(error)),
    };
    let result = (|| {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            disk.set_permissions_blocking(
                &at,
                std::fs::Permissions::from_mode(if executable { 0o700 } else { 0o600 }),
            )
            .map_err(io_err)?;
        }
        #[cfg(not(unix))]
        {
            let _ = executable;
            set_file_owner_only(destination).map_err(io_err)?;
        }
        std::io::copy(entry, &mut file).map_err(map_bundle_stream_error)?;
        file.flush().map_err(io_err)
    })();
    if result.is_err() {
        drop(file);
        let _ = disk.remove_file_blocking(&at);
    }
    result
}

fn derive_bundle_key(password: &str, salt: &[u8]) -> Result<[u8; 32], std::io::Error> {
    let params = Params::new(65_536, 3, 1, Some(32))
        .map_err(|error| std::io::Error::other(error.to_string()))?;
    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let mut key = [0_u8; 32];
    argon2
        .hash_password_into(password.as_bytes(), salt, &mut key)
        .map_err(|error| std::io::Error::other(error.to_string()))?;
    Ok(key)
}

fn bundle_nonce(prefix: [u8; BUNDLE_NONCE_PREFIX_SIZE], index: u64) -> [u8; 12] {
    let mut nonce = [0_u8; 12];
    nonce[..BUNDLE_NONCE_PREFIX_SIZE].copy_from_slice(&prefix);
    nonce[BUNDLE_NONCE_PREFIX_SIZE..].copy_from_slice(&index.to_be_bytes());
    nonce
}

fn bundle_aad(metadata: &[u8; BUNDLE_METADATA_SIZE], index: u64) -> Vec<u8> {
    let mut aad = Vec::with_capacity(BUNDLE_MAGIC.len() + 1 + metadata.len() + 8);
    aad.extend_from_slice(&BUNDLE_MAGIC);
    aad.push(BUNDLE_ENCRYPTION_VERSION);
    aad.extend_from_slice(metadata);
    aad.extend_from_slice(&index.to_be_bytes());
    aad
}

// File format: `WEAVER_ENC\0` (10 bytes) + salt (32 bytes) + nonce (12 bytes) + ciphertext+tag
const ENCRYPT_MAGIC: &[u8; 10] = b"WEAVER_ENC";
const SALT_LEN: usize = 32;
const PBKDF2_ROUNDS: u32 = 600_000;

fn derive_key(password: &str, salt: &[u8]) -> [u8; 32] {
    let mut key = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(password.as_bytes(), salt, PBKDF2_ROUNDS, &mut key);
    key
}

pub(crate) fn maybe_decrypt_archive(
    input: &Path,
    password: Option<String>,
    work_dir: &Path,
) -> Result<PathBuf, BackupServiceError> {
    if !is_encrypted(input)? {
        return Ok(input.to_path_buf());
    }

    let password = password
        .filter(|value| !value.is_empty())
        .ok_or(BackupServiceError::PasswordRequired)?;
    let output = work_dir.join("backup.tar.zst");
    decrypt_archive(input, &output, &password)?;
    Ok(output)
}

fn decrypt_archive(input: &Path, output: &Path, password: &str) -> Result<(), BackupServiceError> {
    use aes_gcm::{Aes256Gcm, KeyInit, aead::Aead};

    let limit = RuntimeSecurityConfig::from_env_or_default_for_tests().backup_upload_limit_bytes;
    let disk = Disk::local();
    let archive = Location::local(input);
    let file_size = disk.stat_blocking(&archive).map_err(io_err)?.len;
    if file_size > limit {
        return Err(BackupServiceError::Validation(format!(
            "encrypted backup exceeds {limit} bytes"
        )));
    }

    let data = disk.read_blocking(&archive).map_err(io_err)?;

    let header_len = ENCRYPT_MAGIC.len() + SALT_LEN + 12;
    if data.len() < header_len {
        return Err(BackupServiceError::InvalidPassword);
    }

    let salt = &data[ENCRYPT_MAGIC.len()..ENCRYPT_MAGIC.len() + SALT_LEN];
    let nonce_bytes = &data[ENCRYPT_MAGIC.len() + SALT_LEN..header_len];
    let ciphertext = &data[header_len..];

    let key = derive_key(password, salt);
    let cipher = Aes256Gcm::new_from_slice(&key).map_err(io_err)?;
    let nonce = Nonce::try_from(nonce_bytes).map_err(io_err)?;

    let plaintext = cipher
        .decrypt(&nonce, ciphertext)
        .map_err(|_| BackupServiceError::InvalidPassword)?;

    let decrypted = Location::local(output);
    let file = disk
        .open_blocking(&decrypted, OpenMode::CreateNewPrivate)
        .map_err(io_err)?;
    let result = set_file_owner_only(output)
        .and_then(|()| Ok(file.write_all_at(0, &plaintext)?))
        .and_then(|()| {
            file.sync()?.noted(&decrypted);
            Ok(())
        })
        .map_err(io_err);
    if result.is_err() {
        drop(file);
        let _ = disk.remove_file_blocking(&decrypted);
    }
    result
}

pub(crate) fn unpack_plain_archive(
    input: &Path,
    output_dir: &Path,
) -> Result<BackupManifest, BackupServiceError> {
    let file = open_local(input).map_err(io_err)?;
    let mut decoder = zstd::stream::read::Decoder::new(file).map_err(io_err)?;
    decoder
        .window_log_max(MAX_BACKUP_ZSTD_WINDOW_LOG)
        .map_err(io_err)?;
    let mut archive = tar::Archive::new(decoder);
    let backup_db_limit =
        RuntimeSecurityConfig::from_env_or_default_for_tests().backup_upload_limit_bytes;
    let mut manifest: Option<BackupManifest> = None;
    let mut saw_backup_db = false;
    let mut seen_paths = HashSet::new();
    let mut total_uncompressed_bytes = 0_u64;
    let mut entry_count = 0_usize;
    let mut path_bytes = 0_usize;

    for entry in archive.entries().map_err(io_err)?.raw(true) {
        let mut entry = entry.map_err(io_err)?;
        entry_count = entry_count.saturating_add(1);
        if entry_count > MAX_BUNDLE_ARCHIVE_ENTRIES {
            return Err(BackupServiceError::Validation(format!(
                "backup archive contains more than {MAX_BUNDLE_ARCHIVE_ENTRIES} entries"
            )));
        }
        let size = entry.header().size().map_err(io_err)?;
        let entry_type = entry.header().entry_type();
        if !entry_type.is_file() {
            return Err(BackupServiceError::Validation(
                "backup archive contains an unsupported entry: non-regular file type".to_string(),
            ));
        }
        total_uncompressed_bytes = total_uncompressed_bytes
            .checked_add(size)
            .ok_or_else(|| BackupServiceError::Validation("backup archive is too large".into()))?;
        if total_uncompressed_bytes > backup_db_limit {
            return Err(BackupServiceError::Validation(format!(
                "backup archive expands beyond {backup_db_limit} bytes"
            )));
        }
        let path = entry.path().map_err(io_err)?.into_owned();
        let encoded_path_bytes = path.as_os_str().as_encoded_bytes().len();
        path_bytes = path_bytes
            .checked_add(encoded_path_bytes)
            .ok_or_else(|| BackupServiceError::Validation("backup paths are too large".into()))?;
        if path
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
            || !is_portable_archive_path(&path)
            || path.components().count() > 64
            || encoded_path_bytes > MAX_BUNDLE_PATH_BYTES
            || path_bytes > MAX_BUNDLE_CUMULATIVE_PATH_BYTES
            || !seen_paths.insert(path.clone())
        {
            return Err(BackupServiceError::Validation(
                "backup archive contains an unsafe or duplicate path".into(),
            ));
        }
        let name = path.to_str().ok_or_else(|| {
            BackupServiceError::Validation("backup archive contains a non-utf8 entry".to_string())
        })?;
        match name {
            "manifest.json" => {
                if manifest.is_some() || seen_paths.len() != 1 || size > 1024 * 1024 {
                    return Err(BackupServiceError::Validation(
                        "manifest.json must be the first archive entry and at most 1 MiB".into(),
                    ));
                }
                let mut bytes = Vec::with_capacity(size as usize);
                entry.read_to_end(&mut bytes).map_err(io_err)?;
                let parsed: BackupManifest = weaver_json::from_slice(&bytes)
                    .map_err(|error| BackupServiceError::Validation(error.to_string()))?;
                if !parsed.format_version.is_legacy() {
                    return Err(BackupServiceError::UnsupportedFormat(
                        parsed.format_version.to_string(),
                    ));
                }
                validate_manifest_structure(&parsed)?;
                Disk::local()
                    .write_blocking(&Location::local(output_dir.join("manifest.json")), &bytes)
                    .map_err(io_err)?;
                manifest = Some(parsed);
            }
            "backup.db" => {
                if manifest.is_none() {
                    return Err(BackupServiceError::Validation(
                        "backup archive is missing manifest.json as its first entry".into(),
                    ));
                }
                if saw_backup_db {
                    return Err(BackupServiceError::Validation(
                        "backup archive contains duplicate backup.db".to_string(),
                    ));
                }
                if size > backup_db_limit {
                    return Err(BackupServiceError::Validation(format!(
                        "backup.db exceeds {backup_db_limit} bytes"
                    )));
                }
                saw_backup_db = true;
                unpack_regular_file_new(&mut entry, &output_dir.join("backup.db"))?;
            }
            // The legacy format only ever held these two members; its manifest
            // is refused outright if it declares anything else.
            other => {
                return Err(BackupServiceError::Validation(format!(
                    "backup archive contains unexpected entry {other}"
                )));
            }
        }
    }
    let mut decoder = archive.into_inner();
    consume_zero_tar_padding(&mut decoder)?;
    let mut compressed = decoder.finish();
    if std::io::copy(&mut compressed, &mut std::io::sink()).map_err(io_err)? != 0 {
        return Err(BackupServiceError::Validation(
            "backup contains data after its zstd frame".into(),
        ));
    }
    let manifest = manifest.ok_or_else(|| {
        BackupServiceError::Validation("backup archive is missing manifest.json".to_string())
    })?;
    if !saw_backup_db {
        return Err(BackupServiceError::Validation(
            "backup archive is missing backup.db".to_string(),
        ));
    }
    Ok(manifest)
}

fn is_encrypted(path: &Path) -> Result<bool, BackupServiceError> {
    let mut header = [0u8; 10];
    let read = Disk::local()
        .open_blocking(&Location::local(path), OpenMode::Read)
        .and_then(|file| file.read_at(0, &mut header))
        .map_err(io_err)?;
    Ok(read >= ENCRYPT_MAGIC.len() && header[..ENCRYPT_MAGIC.len()] == *ENCRYPT_MAGIC)
}

#[cfg(test)]
mod bundle_envelope_tests {
    use super::*;

    #[test]
    fn cancelled_archive_never_publishes_and_removes_its_temporary_file() {
        let root = tempfile::tempdir().unwrap();
        let destination = root.path().join("cancelled.enc");
        let mut output = AtomicOutputWriter::new(&destination).unwrap();
        output.write_all(b"partial archive").unwrap();
        let cancellation = output.cancellation.clone();
        cancellation.cancel();
        assert!(output.write_all(b"more").is_err());
        assert!(output.finish().is_err());
        assert!(!destination.exists());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    const HEADER_SIZE: usize =
        BUNDLE_MAGIC.len() + 1 + std::mem::size_of::<u32>() + BUNDLE_METADATA_SIZE;

    fn encrypted_fixture() -> (Vec<u8>, Vec<u8>) {
        let plaintext = (0..(BUNDLE_CHUNK_SIZE * 2 + 73))
            .map(|index| (index.wrapping_mul(31) % 251) as u8)
            .collect::<Vec<_>>();
        let mut writer = BundleChunkWriter::new(Vec::new(), " exact password ").unwrap();
        writer.write_all(&plaintext).unwrap();
        (writer.finish().unwrap(), plaintext)
    }

    fn decrypt(bytes: &[u8], password: &str) -> std::io::Result<Vec<u8>> {
        let (mut reader, _) = BundleChunkReader::new(std::io::Cursor::new(bytes), password)
            .map_err(std::io::Error::other)?;
        let mut plaintext = Vec::new();
        reader.read_to_end(&mut plaintext)?;
        Ok(plaintext)
    }

    fn chunk_ranges(bytes: &[u8]) -> Vec<std::ops::Range<usize>> {
        let mut ranges = Vec::new();
        let mut offset = HEADER_SIZE;
        while offset < bytes.len() {
            let length =
                u32::from_be_bytes(*bytes[offset..offset + 4].as_array().unwrap()) as usize;
            let end = offset + 4 + length;
            ranges.push(offset..end);
            offset = end;
        }
        ranges
    }

    #[test]
    fn bundle_envelope_round_trips_exact_password_bytes() {
        let (encrypted, plaintext) = encrypted_fixture();
        assert_eq!(decrypt(&encrypted, " exact password ").unwrap(), plaintext);
        assert!(decrypt(&encrypted, "exact password").is_err());
    }

    #[test]
    fn bundle_envelope_rejects_tampering_reordering_and_truncation() {
        let (encrypted, _) = encrypted_fixture();

        let mut metadata_tampered = encrypted.clone();
        metadata_tampered[BUNDLE_MAGIC.len() + 1 + 4] ^= 0x80;
        assert!(decrypt(&metadata_tampered, " exact password ").is_err());

        let mut oversized = encrypted.clone();
        oversized[HEADER_SIZE..HEADER_SIZE + 4].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(decrypt(&oversized, " exact password ").is_err());

        let ranges = chunk_ranges(&encrypted);
        assert!(ranges.len() >= 3);
        let mut reordered = encrypted[..HEADER_SIZE].to_vec();
        reordered.extend_from_slice(&encrypted[ranges[1].clone()]);
        reordered.extend_from_slice(&encrypted[ranges[0].clone()]);
        for range in &ranges[2..] {
            reordered.extend_from_slice(&encrypted[range.clone()]);
        }
        assert!(decrypt(&reordered, " exact password ").is_err());

        assert!(decrypt(&encrypted[..encrypted.len() - 3], " exact password ").is_err());
        let terminator = ranges.last().expect("authenticated terminator");
        assert_eq!(terminator.end - terminator.start, 4 + BUNDLE_TAG_SIZE);
        assert!(decrypt(&encrypted[..terminator.start], " exact password ").is_err());

        let mut appended = encrypted.clone();
        appended.push(0);
        assert!(decrypt(&appended, " exact password ").is_err());
    }

    #[test]
    fn tar_trailer_allows_padding_but_rejects_hidden_payload() {
        consume_zero_tar_padding(&mut std::io::Cursor::new(vec![0_u8; 1024])).unwrap();
        assert!(consume_zero_tar_padding(&mut std::io::Cursor::new(vec![0_u8; 1025])).is_err());
        let error = consume_zero_tar_padding(&mut std::io::Cursor::new(b"\0\0hidden".to_vec()))
            .unwrap_err();
        assert!(matches!(
            error,
            BackupServiceError::Validation(message)
                if message.contains("undeclared data after its tar archive")
        ));
    }

    #[test]
    fn archive_paths_reject_cross_platform_case_collisions() {
        let mut seen = HashSet::new();
        let mut path_bytes = 0;
        record_portable_bundle_path(Path::new("tables/Jobs.ndjson"), &mut seen, &mut path_bytes)
            .unwrap();
        assert!(
            record_portable_bundle_path(
                Path::new("tables/jobs.ndjson"),
                &mut seen,
                &mut path_bytes
            )
            .is_err()
        );
    }

    #[test]
    fn archive_paths_are_portable_to_windows() {
        for path in [
            "tables/CON",
            "tables/com1.txt",
            "tables/name:stream",
            "tables/trailing.",
        ] {
            assert!(!is_portable_archive_path(Path::new(path)), "{path}");
        }
        // A backslash inside a component is what a Unix host would write for
        // this name; on Windows the same string is an ordinary two-component
        // path, so only Unix hosts can observe the rejection.
        #[cfg(not(windows))]
        assert!(!is_portable_archive_path(Path::new(
            r"tables\settings.ndjson"
        )));
        assert!(is_portable_archive_path(Path::new(
            "tables/settings.ndjson"
        )));
    }

    #[test]
    fn archive_paths_longer_than_the_tar_name_field_round_trip() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("part.ndjson");
        std::fs::write(&source, b"{}\n").unwrap();
        let destination = PathBuf::from("tables")
            .join("a".repeat(64))
            .join("nested")
            .join("b".repeat(80))
            .join("part.ndjson");
        assert!(destination.as_os_str().len() > 100);

        let mut bytes = Vec::new();
        {
            let mut archive = tar::Builder::new(&mut bytes);
            append_regular_file(&mut archive, &source, &destination, false).unwrap();
            archive.finish().unwrap();
        }

        let mut archive = tar::Archive::new(std::io::Cursor::new(bytes));
        let mut entries = archive.entries().unwrap();
        let entry = entries.next().unwrap().unwrap();
        assert_eq!(entry.path().unwrap(), destination.as_path());
        assert!(entry.header().entry_type().is_file());
        assert!(entries.next().is_none());
    }

    // A bundle written before extension packages were removed, complete with
    // the `managed-extensions/` payload and the inventory that declared it.
    fn legacy_package_bundle() -> Vec<u8> {
        use super::super::manifest::{BACKUP_FORMAT_VERSION, BACKUP_SCOPE};

        let table = "settings";
        let rows = b"{\"key\":\"a\",\"value\":\"b\"}\n";
        let secrets = b"{\"encryption_master_key\":\"k\",\"key_source\":\"test\"}";
        let table_checksum = blake3::hash(rows).to_hex().to_string();
        let secrets_checksum = blake3::hash(secrets).to_hex().to_string();
        let digest = "a".repeat(64);
        let table_part = format!("tables/{table}.ndjson");
        let manifest = weaver_json::json!({
            "format_version": BACKUP_FORMAT_VERSION,
            "scope": BACKUP_SCOPE,
            "created_at_epoch_ms": 0,
            "weaver_schema_version": 0,
            "source_weaver_version": "0.8.3",
            "source_engine": "sqlite",
            "included_tables": [table],
            "tables": {
                table: { "rows": 1, "columns": ["key", "value"], "checksum": table_checksum }
            },
            "part_checksums": {
                table_part: table_checksum,
                "instance-secrets.json": secrets_checksum,
            },
            "source_paths": {
                "data_dir": "/data",
                "intermediate_dir": "/data/intermediate",
                "complete_dir": "/data/complete"
            },
            "encrypted": true,
            "managed_packages": [{
                "digest": format!("blake3:{digest}"),
                "archive_prefix": format!("managed-extensions/blake3/{digest}"),
                "file_count": 1,
                "uncompressed_bytes": 12
            }],
            "notes": []
        });
        let manifest_bytes = weaver_json::to_vec(&manifest).unwrap();

        let mut bytes = Vec::new();
        {
            let mut archive = tar::Builder::new(&mut bytes);
            for (path, payload) in [
                ("manifest.json", manifest_bytes.as_slice()),
                ("instance-secrets.json", secrets.as_slice()),
                (concat!("tables/", "settings", ".ndjson"), rows.as_slice()),
            ] {
                let mut header = tar::Header::new_gnu();
                header.set_size(payload.len() as u64);
                header.set_mode(0o600);
                header.set_cksum();
                archive.append_data(&mut header, path, payload).unwrap();
            }
            let script = b"print('ok')";
            let mut header = tar::Header::new_gnu();
            header.set_size(script.len() as u64);
            header.set_mode(0o700);
            header.set_cksum();
            archive
                .append_data(
                    &mut header,
                    format!("managed-extensions/blake3/{digest}/script.py"),
                    script.as_slice(),
                )
                .unwrap();
            archive.finish().unwrap();
        }
        bytes
    }

    #[test]
    fn a_bundle_carrying_extension_packages_still_restores_without_them() {
        // The whole reason these entries are recognized rather than rejected:
        // the rest of the bundle is the operator's real data, and refusing it
        // over a payload nothing reads any more would cost them the restore.
        let output = tempfile::tempdir().unwrap();
        let manifest =
            unpack_bundle_entries(std::io::Cursor::new(legacy_package_bundle()), output.path())
                .unwrap();

        assert!(output.path().join("tables/settings.ndjson").is_file());
        assert!(output.path().join("instance-secrets.json").is_file());
        // Recognized, and left where it was: nothing extracts into a location
        // no version of Weaver reads any more.
        assert!(!output.path().join("managed-extensions").exists());
        // And the operator is told, rather than left to notice.
        let warning = manifest
            .legacy_package_warning()
            .expect("a carried package warns");
        assert!(warning.contains("scripts directory"), "{warning}");
    }

    #[test]
    fn bundle_unpacker_rejects_oversized_long_name_metadata() {
        let mut bytes = Vec::new();
        {
            let payload = vec![b'a'; MAX_BUNDLE_PATH_BYTES + 2];
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::GNULongName);
            header.set_mode(0o600);
            header.set_size(payload.len() as u64);
            header.set_cksum();
            let mut archive = tar::Builder::new(&mut bytes);
            archive
                .append_data(
                    &mut header,
                    Path::new("././@LongLink"),
                    std::io::Cursor::new(payload),
                )
                .unwrap();
            archive.finish().unwrap();
        }

        let output = tempfile::tempdir().unwrap();
        let error = unpack_bundle_entries(std::io::Cursor::new(bytes), output.path()).unwrap_err();
        assert!(error.to_string().contains("invalid GNU long-name record"));
    }
}
