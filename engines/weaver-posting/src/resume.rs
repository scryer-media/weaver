// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a job needs to resume, as one small value its caller keeps: the
// frozen plan, the archive and the recovery files once made, and the
// driver's last checkpoint. No Message-ID, subject or name is stored: each
// is a function of the seed, the file, the part and its try.
//
// Byte form, little-endian: the magic `WPJR`, a u16 format version (3),
// then the plan, the archive and the recovery files (name, size and BLAKE3
// hash each) and the checkpoint (per file: delivered bitmap, exceptions, and the time its
// first article was accepted). Any other version is refused, and so is a
// name or a setting the plan could not have made. A string is a u32
// length and UTF-8 bytes; a list is a u32 count and its items; an option is
// a byte, 0 or 1, before its value; a duration is u64 seconds and u32
// nanoseconds; a delivered bitmap is a u32 length and the bitmap's own byte
// form. The whole value is at most `MAX_RESUME_BYTES`, written or read.

use std::path::PathBuf;
use std::time::Duration;

use thiserror::Error;

use crate::archive::{ArchiveInputs, Packaging, SevenZCodec, SevenZSettings};
use crate::delivered::{DeliveredDecodeError, DeliveredParts};
use crate::driver::{FileCheckpoint, PartException, PostCheckpoint, PostLimits};
use crate::identity::{IdentityPlan, JobSeed, Obfuscation};
use crate::job::{
    JobPlan, JobSettings, Recovery, check_job_name, planned_archive, validate_settings,
};
use crate::par2_sizing::{MAX_INPUT_BLOCKS, Par2Shape, max_slice_bytes};
use crate::walk::{FileTime, WalkedFile, check_name, duplicate_name};

const MAGIC: &[u8; 4] = b"WPJR";
pub const RESUME_FORMAT_VERSION: u16 = 3;

// The most bytes a resume value takes.
pub const MAX_RESUME_BYTES: usize = 16 * 1024 * 1024;

// The longest wait a resume value may hold.
const MAX_DURATION: Duration = Duration::from_secs(24 * 60 * 60);

// The longest id a server may name (RFC 5536).
const MAX_SERVER_ID_BYTES: usize = 250;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeState {
    pub plan: JobPlan,
    pub progress: ResumeProgress,
}

// How far a run got.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResumeProgress {
    // In 7z mode, the archive in staging once it is written.
    pub archive: Option<RecoveryFile>,
    // The recovery files in staging once they are all written.
    pub recovery: Option<Vec<RecoveryFile>>,
    pub posting: Option<PostCheckpoint>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryFile {
    // A bare file name in the staging folder.
    pub name: String,
    pub size: u64,
    pub blake3: [u8; 32],
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ResumeError {
    #[error("the value is {len} bytes, past the {MAX_RESUME_BYTES} it may take")]
    TooLarge { len: usize },
    #[error("the value is not a posting job's resume state")]
    Magic,
    #[error("format version {found} is not {RESUME_FORMAT_VERSION}")]
    Version { found: u16 },
    #[error("the value ends early")]
    Truncated,
    #[error("{0} bytes follow the value")]
    Trailing(usize),
    #[error("a name is not UTF-8")]
    NotUtf8,
    #[error("the job's folder {0:?} is not UTF-8")]
    BaseNotUtf8(PathBuf),
    #[error("{0}")]
    Value(&'static str),
    #[error("a delivered bitmap: {0}")]
    Delivered(#[from] DeliveredDecodeError),
}

impl ResumeState {
    pub fn encode(&self) -> Result<Vec<u8>, ResumeError> {
        let mut out = Writer(Vec::new());
        out.bytes(MAGIC);
        out.u16(RESUME_FORMAT_VERSION);
        write_plan(&mut out, &self.plan)?;
        out.option(self.progress.archive.as_ref(), write_staged);
        out.option(self.progress.recovery.as_ref(), |out, files| {
            out.u32(files.len() as u32);
            for file in files {
                write_staged(out, file);
            }
        });
        out.option(self.progress.posting.as_ref(), write_checkpoint);
        let bytes = out.0;
        if bytes.len() > MAX_RESUME_BYTES {
            return Err(ResumeError::TooLarge { len: bytes.len() });
        }
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ResumeError> {
        if bytes.len() > MAX_RESUME_BYTES {
            return Err(ResumeError::TooLarge { len: bytes.len() });
        }
        let mut input = Reader(bytes);
        if input.take(MAGIC.len())? != MAGIC {
            return Err(ResumeError::Magic);
        }
        let found = input.u16()?;
        if found != RESUME_FORMAT_VERSION {
            return Err(ResumeError::Version { found });
        }
        let plan = read_plan(&mut input)?;
        let archive = input.option(read_staged)?;
        if archive.is_some() && plan.archive.is_none() {
            return Err(ResumeError::Value("an archive in a direct-mode job"));
        }
        let recovery = input.option(|input| input.list(RECOVERY_LEAST, read_staged))?;
        let posting = input.option(read_checkpoint)?;
        let max_attempt = plan.settings.limits.max_attempt();
        if posting.iter().any(|checkpoint| {
            checkpoint.files.iter().any(|file| {
                file.exceptions
                    .iter()
                    .any(|exception| exception.attempt > max_attempt)
            })
        }) {
            return Err(ResumeError::Value("a try past the job's reposts"));
        }
        if !input.0.is_empty() {
            return Err(ResumeError::Trailing(input.0.len()));
        }
        Ok(Self {
            plan,
            progress: ResumeProgress {
                archive,
                recovery,
                posting,
            },
        })
    }
}

fn write_staged(out: &mut Writer, file: &RecoveryFile) {
    out.str(&file.name);
    out.u64(file.size);
    out.bytes(&file.blake3);
}

fn read_staged(input: &mut Reader<'_>) -> Result<RecoveryFile, ResumeError> {
    let name = input.string()?;
    if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\']) {
        return Err(ResumeError::Value("a staged file is not a bare name"));
    }
    Ok(RecoveryFile {
        name,
        size: input.u64()?,
        blake3: input.take(32)?.try_into().expect("32 bytes"),
    })
}

fn write_plan(out: &mut Writer, plan: &JobPlan) -> Result<(), ResumeError> {
    out.str(&plan.name);
    let base = plan
        .base
        .to_str()
        .ok_or_else(|| ResumeError::BaseNotUtf8(plan.base.clone()))?;
    out.str(base);
    out.u32(plan.files.len() as u32);
    for file in &plan.files {
        out.str(&file.name);
        out.u64(file.size);
        out.u64(file.modified.secs as u64);
        out.u32(file.modified.nanos);
    }
    out.strs(&plan.empty_files);
    out.strs(&plan.empty_dirs);
    out.option(plan.par2.as_ref(), |out, shape| {
        out.u64(shape.slice_bytes);
        out.u32(shape.input_blocks);
        out.u32(shape.recovery_blocks);
        out.u32(shape.volumes.len() as u32);
        for &volume in &shape.volumes {
            out.u32(volume);
        }
    });
    write_settings(out, &plan.settings);
    Ok(())
}

fn read_plan(input: &mut Reader<'_>) -> Result<JobPlan, ResumeError> {
    let name = input.string()?;
    if !check_job_name(&name) {
        return Err(ResumeError::Value("a job's name"));
    }
    let base = PathBuf::from(input.string()?);
    let files = input.list(FILE_LEAST, |input| {
        let name = walked_name(input)?;
        let size = input.u64()?;
        let secs = input.u64()? as i64;
        let nanos = input.u32()?;
        if nanos >= 1_000_000_000 {
            return Err(ResumeError::Value("a modified time's nanoseconds"));
        }
        Ok(WalkedFile {
            path: base.join(&name),
            name,
            size,
            modified: FileTime { secs, nanos },
        })
    })?;
    let empty_files = input.list(STRING_LEAST, walked_name)?;
    let empty_dirs = input.list(STRING_LEAST, walked_name)?;
    if duplicate_name(&files, &empty_files).is_some() {
        return Err(ResumeError::Value("a file's name, twice"));
    }
    let par2 = input.option(|input| {
        Ok(Par2Shape {
            slice_bytes: input.u64()?,
            input_blocks: input.u32()?,
            recovery_blocks: input.u32()?,
            volumes: input.list(U32_LEAST, Reader::u32)?,
        })
    })?;
    let settings = read_settings(input)?;
    let archive = planned_archive(
        &name,
        ArchiveInputs {
            files: &files,
            empty_files: &empty_files,
            empty_dirs: &empty_dirs,
        },
        &settings,
    );
    if let Some(shape) = &par2 {
        let largest = match &archive {
            Some(archive) => archive.estimate_bytes,
            None => files.iter().map(|file| file.size).max().unwrap_or(0),
        };
        check_par2_shape(shape, max_slice_bytes(largest, settings.article_bytes))?;
    }
    Ok(JobPlan {
        name,
        base,
        files,
        empty_files,
        empty_dirs,
        archive,
        par2,
        settings,
    })
}

// Refuse a PAR2 shape the sizing could not have made: a slice of no bytes,
// not a multiple of 4 or past `max_slice`, more than `MAX_INPUT_BLOCKS`
// input or recovery blocks, or volumes that do not hold the recovery blocks.
fn check_par2_shape(shape: &Par2Shape, max_slice: u64) -> Result<(), ResumeError> {
    if shape.slice_bytes == 0 || !shape.slice_bytes.is_multiple_of(4) {
        return Err(ResumeError::Value("a PAR2 slice size"));
    }
    if shape.slice_bytes > max_slice {
        return Err(ResumeError::Value(
            "a PAR2 slice size past the job's largest",
        ));
    }
    if u64::from(shape.input_blocks) > MAX_INPUT_BLOCKS
        || u64::from(shape.recovery_blocks) > MAX_INPUT_BLOCKS
    {
        return Err(ResumeError::Value("a PAR2 block count"));
    }
    let held: u64 = shape.volumes.iter().map(|&blocks| u64::from(blocks)).sum();
    if held != u64::from(shape.recovery_blocks) {
        return Err(ResumeError::Value(
            "PAR2 volumes that do not hold the recovery blocks",
        ));
    }
    Ok(())
}

// A file's or folder's name, refused unless the walk could have made it, so
// that joined to the base it stays inside it.
fn walked_name(input: &mut Reader<'_>) -> Result<String, ResumeError> {
    let name = input.string()?;
    check_name(&name).map_err(|_| ResumeError::Value("a file's name"))?;
    Ok(name)
}

fn write_settings(out: &mut Writer, settings: &JobSettings) {
    out.u64(settings.article_bytes);
    out.u32(settings.line_length as u32);
    let identity = &settings.identity;
    out.bytes(&identity.seed.0);
    out.u8(match identity.obfuscation {
        Obfuscation::None => 0,
        Obfuscation::Names => 1,
        Obfuscation::Full => 2,
    });
    out.str(&identity.from);
    out.option(identity.domain.as_ref(), |out, domain| out.str(domain));
    out.strs(&settings.groups);
    out.u64(settings.date_unix);
    out.u32(settings.lane_count as u32);
    out.u8(u8::from(settings.check));
    out.duration(settings.check_delay);
    let limits = &settings.limits;
    out.u32(limits.rejected_retries);
    out.u32(limits.rejected_reposts);
    out.u32(limits.check_tries);
    out.duration(limits.recheck_delay);
    out.u32(limits.missing_reposts);
    out.u32(limits.resends);
    out.duration(limits.busy_retry);
    out.u8(match settings.recovery {
        Recovery::None => 0,
        Recovery::Par2 => 1,
        Recovery::Par3 => 2,
        Recovery::Par2AndPar3 => 3,
    });
    out.u8(u8::from(settings.keep_staging));
    match settings.packaging {
        Packaging::Direct => out.u8(0),
        Packaging::SevenZ(SevenZSettings { codec, solid }) => {
            out.u8(1);
            let (kind, level) = match codec {
                SevenZCodec::Store => (0, 0),
                SevenZCodec::Lzma2 { level } => (1, level),
                SevenZCodec::Zstd { level } => (2, level),
            };
            out.u8(kind);
            out.u8(level);
            out.u8(u8::from(solid));
        }
    }
}

fn read_settings(input: &mut Reader<'_>) -> Result<JobSettings, ResumeError> {
    let article_bytes = input.u64()?;
    let line_length = input.u32()? as usize;
    let seed = JobSeed(input.take(32)?.try_into().expect("32 bytes"));
    let obfuscation = match input.u8()? {
        0 => Obfuscation::None,
        1 => Obfuscation::Names,
        2 => Obfuscation::Full,
        _ => return Err(ResumeError::Value("an obfuscation level")),
    };
    let from = input.string()?;
    let domain = input.option(Reader::string)?;
    let groups = input.list(STRING_LEAST, Reader::string)?;
    let date_unix = input.u64()?;
    let lane_count = input.u32()? as usize;
    let check = input.flag()?;
    let check_delay = input.duration()?;
    let limits = PostLimits {
        rejected_retries: input.u32()?,
        rejected_reposts: input.u32()?,
        check_tries: input.u32()?,
        recheck_delay: input.duration()?,
        missing_reposts: input.u32()?,
        resends: input.u32()?,
        busy_retry: input.duration()?,
    };
    let recovery = match input.u8()? {
        0 => Recovery::None,
        1 => Recovery::Par2,
        2 => Recovery::Par3,
        3 => Recovery::Par2AndPar3,
        _ => return Err(ResumeError::Value("a recovery kind")),
    };
    let keep_staging = input.flag()?;
    let packaging = match input.u8()? {
        0 => Packaging::Direct,
        1 => {
            let kind = input.u8()?;
            let level = input.u8()?;
            let codec = match kind {
                0 if level == 0 => SevenZCodec::Store,
                1 => SevenZCodec::Lzma2 { level },
                2 => SevenZCodec::Zstd { level },
                _ => return Err(ResumeError::Value("a 7z codec")),
            };
            Packaging::SevenZ(SevenZSettings {
                codec,
                solid: input.flag()?,
            })
        }
        _ => return Err(ResumeError::Value("a packaging")),
    };
    let settings = JobSettings {
        article_bytes,
        line_length,
        identity: IdentityPlan {
            seed,
            obfuscation,
            from,
            domain,
        },
        groups,
        date_unix,
        lane_count,
        check,
        check_delay,
        limits,
        recovery,
        keep_staging,
        packaging,
    };
    validate_settings(&settings).map_err(|error| ResumeError::Value(error.what()))?;
    Ok(settings)
}

fn write_checkpoint(out: &mut Writer, checkpoint: &PostCheckpoint) {
    out.u64(checkpoint.mark);
    out.u32(checkpoint.files.len() as u32);
    for file in &checkpoint.files {
        let bitmap = file.delivered.to_bytes();
        out.u32(bitmap.len() as u32);
        out.bytes(&bitmap);
        out.u32(file.exceptions.len() as u32);
        for exception in &file.exceptions {
            out.u32(exception.part);
            out.u32(exception.attempt);
            out.option(exception.server_id.as_ref(), |out, id| out.str(id));
        }
        out.option(file.first_accepted.as_ref(), |out, &at| out.u64(at));
    }
}

fn read_checkpoint(input: &mut Reader<'_>) -> Result<PostCheckpoint, ResumeError> {
    let mark = input.u64()?;
    let files = input.list(CHECKPOINT_FILE_LEAST, |input| {
        let len = input.u32()? as usize;
        let delivered = DeliveredParts::from_bytes(input.take(len)?)?;
        let exceptions = input.list(EXCEPTION_LEAST, |input| {
            let part = input.u32()?;
            let attempt = input.u32()?;
            let server_id = input.option(Reader::string)?;
            if server_id
                .as_ref()
                .is_some_and(|id| id.is_empty() || id.len() > MAX_SERVER_ID_BYTES)
            {
                return Err(ResumeError::Value("a server's id"));
            }
            if part >= delivered.parts() {
                return Err(ResumeError::Value("an exception past its file's parts"));
            }
            Ok(PartException {
                part,
                attempt,
                server_id,
            })
        })?;
        let first_accepted = input.option(Reader::u64)?;
        Ok(FileCheckpoint {
            delivered,
            exceptions,
            first_accepted,
        })
    })?;
    Ok(PostCheckpoint { mark, files })
}

struct Writer(Vec<u8>);

impl Writer {
    fn bytes(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }

    fn u8(&mut self, value: u8) {
        self.0.push(value);
    }

    fn u16(&mut self, value: u16) {
        self.bytes(&value.to_le_bytes());
    }

    fn u32(&mut self, value: u32) {
        self.bytes(&value.to_le_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.bytes(&value.to_le_bytes());
    }

    fn str(&mut self, value: &str) {
        self.u32(value.len() as u32);
        self.bytes(value.as_bytes());
    }

    fn strs(&mut self, values: &[String]) {
        self.u32(values.len() as u32);
        for value in values {
            self.str(value);
        }
    }

    fn duration(&mut self, value: Duration) {
        self.u64(value.as_secs());
        self.u32(value.subsec_nanos());
    }

    fn option<T>(&mut self, value: Option<&T>, write: impl FnOnce(&mut Self, &T)) {
        match value {
            None => self.u8(0),
            Some(value) => {
                self.u8(1);
                write(self, value);
            }
        }
    }
}

// The fewest bytes one item of each list takes encoded.
// A string: its u32 length.
const STRING_LEAST: usize = 4;
const U32_LEAST: usize = 4;
// A file: name length, size, modified seconds and nanoseconds.
const FILE_LEAST: usize = 4 + 8 + 8 + 4;
// A recovery file: name length, size and BLAKE3.
const RECOVERY_LEAST: usize = 4 + 8 + 32;
// A file's checkpoint: bitmap length, the bitmap's version and part count,
// exception count and the first-accepted option byte.
const CHECKPOINT_FILE_LEAST: usize = 4 + 1 + 4 + 4 + 1;
// An exception: part, attempt and the server option byte.
const EXCEPTION_LEAST: usize = 4 + 4 + 1;

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], ResumeError> {
        if self.0.len() < len {
            return Err(ResumeError::Truncated);
        }
        let (taken, rest) = self.0.split_at(len);
        self.0 = rest;
        Ok(taken)
    }

    fn u8(&mut self) -> Result<u8, ResumeError> {
        Ok(self.take(1)?[0])
    }

    fn flag(&mut self) -> Result<bool, ResumeError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(ResumeError::Value("a flag")),
        }
    }

    fn u16(&mut self) -> Result<u16, ResumeError> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().expect("2")))
    }

    fn u32(&mut self) -> Result<u32, ResumeError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().expect("4")))
    }

    fn u64(&mut self) -> Result<u64, ResumeError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().expect("8")))
    }

    fn string(&mut self) -> Result<String, ResumeError> {
        let len = self.u32()? as usize;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| ResumeError::NotUtf8)
    }

    fn duration(&mut self) -> Result<Duration, ResumeError> {
        let secs = self.u64()?;
        let nanos = self.u32()?;
        if nanos >= 1_000_000_000 {
            return Err(ResumeError::Value("a duration's nanoseconds"));
        }
        let duration = Duration::new(secs, nanos);
        if duration > MAX_DURATION {
            return Err(ResumeError::Value("a duration past a day"));
        }
        Ok(duration)
    }

    // A count, then that many items, each at least `least` bytes encoded.
    // The count is not trusted for an allocation: a count whose items could
    // not fit in the bytes left is refused before anything is reserved.
    fn list<T>(
        &mut self,
        least: usize,
        mut item: impl FnMut(&mut Self) -> Result<T, ResumeError>,
    ) -> Result<Vec<T>, ResumeError> {
        debug_assert!(least > 0);
        let count = self.u32()? as usize;
        if count > self.0.len() / least {
            return Err(ResumeError::Truncated);
        }
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            items.push(item(self)?);
        }
        Ok(items)
    }

    fn option<T>(
        &mut self,
        read: impl FnOnce(&mut Self) -> Result<T, ResumeError>,
    ) -> Result<Option<T>, ResumeError> {
        if self.flag()? {
            read(self).map(Some)
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
