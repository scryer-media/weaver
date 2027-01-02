// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a job needs to resume, as two small values its caller keeps apart:
// the plan, written once when the job is made and never again, and the
// checkpoint, rewritten as the run goes. No Message-ID, subject or name is
// stored: each is a function of the seed, the file, the part and its try.
//
// Byte form, little-endian. The plan: the magic `WPJP`, a u16 format
// version (8), the entries named otherwise than they were read (their
// count, then the first few: set name as read, posted name as an option,
// set name, each cut for display, and a byte of reasons), then the job's
// name, folder, the root its set names are read below (a read path, empty
// for the folder itself), files (each with its set name, its posted name
// when that is not the set name's last part, and the path it is read from
// when that is not its set name below the root), PAR2 and PAR3 shapes and
// settings, in 7z mode the archive's member decisions (a stored flag per
// file) and where its LZMA2 folders start, and last the paths empty files
// are read from where those are not their names below the root (index and
// path). A read path is a u32 length and its parts joined by `/`, as the
// platform names them: bytes on Unix, UTF-8 elsewhere, relative to the
// job's folder. A plan of format 4 has no renames, root, posted names or
// empty-file paths, and a read path only for a job's one file below its
// base; a plan of format 3 has no read paths: each of its files is read from
// its name. Before format 5 a file is posted under its set name. The checkpoint: the magic `WPJC`, a u16
// format version (4), the files the job made in staging (name, size, BLAKE3
// hash and, as an option, the BLAKE3 index pin of a PAR2 set's index file,
// each once whole), then per posted file: delivered bitmap, exceptions, the
// time its first article was accepted, its ship mark, its whole-file CRC32
// and BLAKE3 once known, and its owed checks by server; then, as an option,
// how far a
// 7z archive is written, after its own format tag (1): the LZMA2 folders
// coded with their entries, the archive's length once predicted, and the
// writer's records over the stored members with the one open. Any other
// version or tag is refused, and so is a name, a setting or a folder the
// plan could not have made. A string is a u32 length and UTF-8 bytes; a
// list is a u32 count and its items; an option is a byte, 0 or 1, before its
// value; a duration is u64 seconds and u32 nanoseconds; a delivered bitmap
// is a u32 length and the bitmap's own byte form. Each value is at most
// `MAX_RESUME_BYTES`, written or read.

use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use thiserror::Error;
use weaver_nntp::transfer::StableServerId;

use crate::archive::{
    ArchiveCheckpoint, ArchiveInputs, Packaging, SavedBlock, SavedEntry, SavedProgress,
    SavedWriter, SevenZSettings, coded_at, planned_archive,
};
use crate::delivered::{DeliveredDecodeError, DeliveredParts};
use crate::driver::{FileCheckpoint, PartException, PostCheckpoint, PostLimits, WholeFileHashes};
use crate::geometry::CutStyle;
use crate::identity::{IdentityPlan, JobSeed, Obfuscation};
use crate::job::{JobPlan, JobSettings, Recovery, SettingPart, check_job_name, validate_settings};
use crate::names::{MAX_LISTED_NAME_BYTES, MAX_LISTED_RENAMES, Rename, RenameReasons, Renames};
use crate::par2_sizing::{DEFAULT_RECOVERY_PERCENT, MAX_INPUT_BLOCKS, Par2Shape, max_slice_bytes};
use crate::par3_sizing::{Par3Shape, par3_input_blocks, par3_shape_for};
use crate::walk::{FileTime, LeftOut, WalkedFile, check_name, duplicate_name};

const PLAN_MAGIC: &[u8; 4] = b"WPJP";
const CHECKPOINT_MAGIC: &[u8; 4] = b"WPJC";
// 3: a PAR3 set has its own shape, saved beside the PAR2 one, and is made
// with one metadata copy a file.
// 4: a file read from a path other than its name (a job's one file in a
// folder below its base, posted under its bare name) saves that path.
// 5: names are cleaned when the job is planned, so any file or empty file
// may be read from a path other than its name, saved as the platform's
// bytes; the renames are listed first. A file has a set name, below the
// root its input was picked from, and a posted name.
// 6: the settings save the recovery percentage. An older plan reads as the
// default; its recovery shapes are saved, so the plan posts as made.
// 7: a 7z packaging saves whether the archive is encrypted. An older plan's
// archive is not.
// 8: the settings end with how the job's PAR2 files are cut into articles.
// An older plan's are cut `Fixed`, as its articles so far were.
pub const PLAN_FORMAT_VERSION: u16 = 8;
// The plan formats a saved plan is read in.
pub const PLAN_FORMATS_READ: [u16; 6] = [3, 4, 5, 6, 7, PLAN_FORMAT_VERSION];
// Checkpoint 3: each file lists, by the server that accepted them, the
// parts that still owe a check.
// 4: a PAR2 set's index file saves the pin of the BLAKE3 index packet the set
// was written with.
pub const CHECKPOINT_FORMAT_VERSION: u16 = 4;
// The checkpoint formats a saved checkpoint is read in.
pub const CHECKPOINT_FORMATS_READ: [u16; 1] = [CHECKPOINT_FORMAT_VERSION];

// The format tag of a checkpoint's archive section.
const ARCHIVE_FORMAT_TAG: u8 = 1;

// The longest coder record a 7z folder may hold.
const MAX_CODER_BYTES: usize = 256;

// The most bytes a plan or a checkpoint takes.
pub const MAX_RESUME_BYTES: usize = 16 * 1024 * 1024;

// The longest wait a plan may hold.
const MAX_DURATION: Duration = Duration::from_secs(24 * 60 * 60);

// The most owed checks a checkpoint lists, over all its files: 4 MiB of
// parts. Past it, a check is saved with no server, and on resume any
// server is asked.
pub const MAX_OWED_CHECKS: usize = 1 << 20;

// The longest id a server may name (RFC 5536).
const MAX_SERVER_ID_BYTES: usize = 250;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryFile {
    // A bare file name in the staging folder.
    pub name: String,
    pub size: u64,
    pub blake3: [u8; 32],
    // The PAR2 set's index file, written with the BLAKE3 index packet: the
    // packet's pin, which the NZB carries. Without it a resumed run that
    // keeps the set it staged could not name the pin.
    pub par2_blake3_pin: Option<[u8; 32]>,
}

// What a saved value is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SavedKind {
    #[error("plan")]
    Plan,
    #[error("checkpoint")]
    Checkpoint,
}

// What a saved value holds that the job could not have saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ValueFault {
    #[error("PAR2 volumes that do not hold the recovery blocks")]
    Par2Volumes,
    #[error("a 7z folder")]
    SevenZFolder,
    #[error("a 7z folder's coders")]
    SevenZCoders,
    #[error("a BLAKE3 index pin on a file other than the PAR2 index")]
    PinOffIndex,
    #[error("a PAR2 article cut")]
    Par2Cut,
    #[error("a PAR2 block count")]
    Par2Blocks,
    #[error("a PAR2 slice size")]
    Par2Slice,
    #[error("a PAR2 slice size past the job's largest")]
    Par2SliceTooLarge,
    #[error("a PAR3 block size")]
    Par3Block,
    #[error("a PAR3 input block count")]
    Par3InputBlocks,
    #[error("a PAR3 recovery geometry")]
    Par3Geometry,
    #[error("a compressed member in a stored archive")]
    CompressedInStored,
    #[error("a duration past a day")]
    DurationPastDay,
    #[error("a duration's nanoseconds")]
    DurationNanos,
    #[error("a file outside the job's folder")]
    OutsideFolder,
    #[error("a file's name")]
    FileName,
    #[error("a file's name, twice")]
    FileNameTwice,
    #[error("a file's posted name")]
    PostedName,
    #[error("a file's posted name, twice")]
    PostedNameTwice,
    #[error("a file's read path")]
    ReadPath,
    #[error("a flag")]
    Flag,
    #[error("a job's name")]
    JobName,
    #[error("a listed rename's length")]
    RenameLength,
    #[error("a modified time's nanoseconds")]
    ModifiedNanos,
    #[error("a packaging")]
    Packaging,
    #[error("a part owing two checks")]
    OwedTwice,
    #[error("a recovery kind")]
    RecoveryKind,
    #[error("a recovery shape the job does not make")]
    RecoveryShape,
    #[error("a rename's reasons")]
    RenameReasons,
    #[error("a server's id")]
    ServerId,
    #[error("a ship mark past its file's parts")]
    MarkPastParts,
    #[error("a staged file is not a bare name")]
    StagedName,
    #[error("a try past the job's reposts")]
    TryPastReposts,
    #[error("an archive the packaging does not make")]
    ArchiveShape,
    #[error("an archive's member decisions")]
    MemberDecisions,
    #[error("an archive's progress for a job without one")]
    ProgressWithoutArchive,
    #[error("an archive's progress format")]
    ProgressFormat,
    #[error("an empty file's read path")]
    EmptyReadPath,
    #[error("an exception past its file's parts")]
    ExceptionPastParts,
    #[error("an obfuscation level")]
    Obfuscation,
    #[error("an owed check past its file's parts")]
    OwedPastParts,
    #[error("more owed checks than a checkpoint lists")]
    TooManyOwed,
    #[error("the listed renames")]
    RenameList,
    #[error("where an archive's LZMA2 folders start")]
    CodedStart,
    #[error("{0}")]
    Setting(SettingPart),
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ResumeError {
    #[error("the value is {len} bytes, past the {MAX_RESUME_BYTES} it may take")]
    TooLarge { len: usize },
    #[error("the value is not a posting job's {0}")]
    Magic(SavedKind),
    #[error("format version {found} is not {expected}")]
    Version { found: u16, expected: u16 },
    #[error("the value ends early")]
    Truncated,
    #[error("{0} bytes follow the value")]
    Trailing(usize),
    #[error("a name is not UTF-8")]
    NotUtf8,
    #[error("the job's folder {0:?} is not UTF-8")]
    BaseNotUtf8(PathBuf),
    #[error("{0}")]
    Value(ValueFault),
    #[error("a delivered bitmap: {0}")]
    Delivered(#[from] DeliveredDecodeError),
}

// A job's plan, as it is saved once.
pub fn encode_plan(plan: &JobPlan) -> Result<Vec<u8>, ResumeError> {
    let mut out = Writer(Vec::new());
    out.bytes(PLAN_MAGIC);
    out.u16(PLAN_FORMAT_VERSION);
    write_plan(&mut out, plan)?;
    out.finish()
}

pub fn decode_plan(bytes: &[u8]) -> Result<JobPlan, ResumeError> {
    let (mut input, version) =
        Reader::open(bytes, PLAN_MAGIC, &PLAN_FORMATS_READ, SavedKind::Plan)?;
    let renames = read_renames(&mut input, version)?;
    let mut plan = read_plan(&mut input, version)?;
    plan.renames = renames;
    if version >= 5 {
        read_empty_paths(&mut input, &mut plan)?;
    }
    input.end()?;
    Ok(plan)
}

// The renames a saved plan lists, read from its head alone; none for a plan
// saved before names were cleaned.
pub fn plan_renames(bytes: &[u8]) -> Result<Renames, ResumeError> {
    let (mut input, version) =
        Reader::open(bytes, PLAN_MAGIC, &PLAN_FORMATS_READ, SavedKind::Plan)?;
    read_renames(&mut input, version)
}

fn write_renames(out: &mut Writer, renames: &Renames) {
    out.u32(renames.count as u32);
    out.u32(renames.listed.len() as u32);
    for rename in &renames.listed {
        out.str(&rename.from);
        out.option(rename.to.as_ref(), |out, to| out.str(to));
        out.str(&rename.set_name);
        out.u8(rename.reasons.bits());
    }
}

fn read_renames(input: &mut Reader<'_>, version: u16) -> Result<Renames, ResumeError> {
    if version < 5 {
        return Ok(Renames::default());
    }
    let count = input.u32()? as usize;
    let listed = input.list(RENAME_LEAST, |input| {
        let from = input.string()?;
        let to = input.option(Reader::string)?;
        let set_name = input.string()?;
        if [Some(&from), to.as_ref(), Some(&set_name)]
            .into_iter()
            .flatten()
            .any(|name| name.len() > MAX_LISTED_NAME_BYTES)
        {
            return Err(ResumeError::Value(ValueFault::RenameLength));
        }
        let reasons = RenameReasons::from_bits(input.u8()?)
            .ok_or(ResumeError::Value(ValueFault::RenameReasons))?;
        Ok(Rename {
            from,
            to,
            set_name,
            reasons,
        })
    })?;
    if listed.len() > MAX_LISTED_RENAMES || listed.len() != count.min(MAX_LISTED_RENAMES) {
        return Err(ResumeError::Value(ValueFault::RenameList));
    }
    Ok(Renames { listed, count })
}

// The paths of empty files read from other than their names below `root`,
// by index.
fn write_empty_paths(out: &mut Writer, plan: &JobPlan, root: &Path) -> Result<(), ResumeError> {
    let mut elsewhere = Vec::new();
    for (index, (name, path)) in plan.empty_files.iter().zip(&plan.empty_paths).enumerate() {
        if root.join(name) != *path {
            elsewhere.push((index, read_path(path)?));
        }
    }
    out.u32(elsewhere.len() as u32);
    for (index, read_from) in elsewhere {
        out.u32(index as u32);
        out.raw(&read_from);
    }
    Ok(())
}

fn read_empty_paths(input: &mut Reader<'_>, plan: &mut JobPlan) -> Result<(), ResumeError> {
    let mut after = 0;
    let elsewhere = input.list(U32_LEAST + STRING_LEAST, |input| {
        let index = input.u32()? as usize;
        let path = read_path_bytes(input)?;
        Ok((index, path))
    })?;
    for (index, path) in elsewhere {
        // Ascending, each once, and inside the list.
        if index < after || index >= plan.empty_paths.len() {
            return Err(ResumeError::Value(ValueFault::EmptyReadPath));
        }
        after = index + 1;
        plan.empty_paths[index] = joined_path(&path)?;
    }
    Ok(())
}

impl PostCheckpoint {
    pub fn encode(&self) -> Result<Vec<u8>, ResumeError> {
        let mut out = Writer(Vec::new());
        out.bytes(CHECKPOINT_MAGIC);
        out.u16(CHECKPOINT_FORMAT_VERSION);
        out.u32(self.staging.len() as u32);
        for file in &self.staging {
            write_staged(&mut out, file);
        }
        write_checkpoint(&mut out, self);
        out.option(self.archive.as_ref(), write_archive);
        out.finish()
    }

    // A checkpoint of the job `plan` describes: a try past the plan's
    // reposts is refused.
    pub fn decode(bytes: &[u8], plan: &JobPlan) -> Result<Self, ResumeError> {
        let (mut input, _) = Reader::open(
            bytes,
            CHECKPOINT_MAGIC,
            &CHECKPOINT_FORMATS_READ,
            SavedKind::Checkpoint,
        )?;
        let staging = input.list(RECOVERY_LEAST, read_staged)?;
        // Only the job's PAR2 index file carries a pin.
        let index = plan.par2.as_ref().map(|_| format!("{}.par2", plan.name));
        if staging
            .iter()
            .any(|file| file.par2_blake3_pin.is_some() && Some(&file.name) != index.as_ref())
        {
            return Err(ResumeError::Value(ValueFault::PinOffIndex));
        }
        let files = read_checkpoint(&mut input)?;
        let archive = input.option(read_archive)?;
        if archive.is_some() && plan.archive.is_none() {
            return Err(ResumeError::Value(ValueFault::ProgressWithoutArchive));
        }
        let max_attempt = plan.settings.limits.max_attempt();
        if files.iter().any(|file| {
            file.exceptions
                .iter()
                .any(|exception| exception.attempt > max_attempt)
        }) {
            return Err(ResumeError::Value(ValueFault::TryPastReposts));
        }
        input.end()?;
        Ok(Self {
            staging,
            files,
            archive,
        })
    }
}

fn write_staged(out: &mut Writer, file: &RecoveryFile) {
    out.str(&file.name);
    out.u64(file.size);
    out.bytes(&file.blake3);
    out.option(file.par2_blake3_pin.as_ref(), |out, pin| out.bytes(pin));
}

fn read_staged(input: &mut Reader<'_>) -> Result<RecoveryFile, ResumeError> {
    let name = input.string()?;
    if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\']) {
        return Err(ResumeError::Value(ValueFault::StagedName));
    }
    Ok(RecoveryFile {
        name,
        size: input.u64()?,
        blake3: input.take(32)?.try_into().expect("32 bytes"),
        par2_blake3_pin: input.option(|input| Ok(input.take(32)?.try_into().expect("32 bytes")))?,
    })
}

fn write_plan(out: &mut Writer, plan: &JobPlan) -> Result<(), ResumeError> {
    write_renames(out, &plan.renames);
    out.str(&plan.name);
    let base = plan
        .base
        .to_str()
        .ok_or_else(|| ResumeError::BaseNotUtf8(plan.base.clone()))?;
    out.str(base);
    let root = plan_root(plan);
    out.raw(&if root.as_os_str().is_empty() {
        Vec::new()
    } else {
        read_path(&root)?
    });
    out.u32(plan.files.len() as u32);
    for file in &plan.files {
        out.str(&file.name);
        out.option(
            (file.posted != last_part(&file.name)).then_some(&file.posted),
            |out, posted| out.str(posted),
        );
        let read_from = if root.join(&file.name) == file.path {
            None
        } else {
            Some(read_path(&file.path)?)
        };
        out.option(read_from.as_ref(), |out, path| out.raw(path));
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
    out.option(plan.par3.as_ref(), |out, shape| {
        out.u64(shape.block_bytes);
        out.u64(shape.input_blocks);
        out.u64(shape.recovery_blocks);
        out.u64(shape.cohorts);
        out.u8(shape.capacity_log2);
    });
    write_settings(out, &plan.settings);
    out.option(plan.archive.as_ref(), |out, archive| {
        out.u32(archive.stored.len() as u32);
        for &stored in &archive.stored {
            out.u8(u8::from(stored));
        }
        out.u64(archive.coded_at);
    });
    write_empty_paths(out, plan, &root)
}

// The folder a plan's set names are read below, for most of its entries, as
// a path below the job's folder: the first file's or empty file's path with
// its set name's parts taken off, or empty, the job's folder itself, when it
// has no more parts than its set name. Saving it
// saves no read path for an entry read from its set name below it.
fn plan_root(plan: &JobPlan) -> PathBuf {
    let first = plan
        .files
        .first()
        .map(|file| (file.name.as_str(), file.path.as_path()))
        .or_else(|| {
            plan.empty_files
                .first()
                .zip(plan.empty_paths.first())
                .map(|(name, path)| (name.as_str(), path.as_path()))
        });
    first
        .and_then(|(name, path)| path.ancestors().nth(name.split('/').count()))
        .map_or_else(PathBuf::new, Path::to_path_buf)
}

// A set name's last part.
fn last_part(name: &str) -> &str {
    name.rsplit('/').next().unwrap_or(name)
}

// Where a file is read from, below the job's folder: the parts of `path`
// joined by `/`, as the platform names them.
fn read_path(path: &Path) -> Result<Vec<u8>, ResumeError> {
    let outside = || ResumeError::Value(ValueFault::OutsideFolder);
    let mut joined = Vec::new();
    for component in path.components() {
        let Component::Normal(part) = component else {
            return Err(outside());
        };
        if !joined.is_empty() {
            joined.push(b'/');
        }
        joined.extend_from_slice(&part_bytes(part)?);
    }
    if joined.is_empty() {
        return Err(outside());
    }
    Ok(joined)
}

#[cfg(unix)]
fn part_bytes(part: &std::ffi::OsStr) -> Result<Vec<u8>, ResumeError> {
    use std::os::unix::ffi::OsStrExt;
    Ok(part.as_bytes().to_vec())
}

#[cfg(not(unix))]
fn part_bytes(part: &std::ffi::OsStr) -> Result<Vec<u8>, ResumeError> {
    part.to_str()
        .map(|part| part.as_bytes().to_vec())
        .ok_or(ResumeError::NotUtf8)
}

// A saved read path, refused unless the walk could have read from it:
// parts joined by `/`, none empty, `.` or `..` or holding a NUL byte, so
// that joined to the base it stays inside it.
fn read_path_bytes(input: &mut Reader<'_>) -> Result<Vec<u8>, ResumeError> {
    let len = input.u32()? as usize;
    let path = input.take(len)?.to_vec();
    check_read_path(&path)?;
    Ok(path)
}

fn check_read_path(path: &[u8]) -> Result<(), ResumeError> {
    let refused = || ResumeError::Value(ValueFault::ReadPath);
    if path.is_empty() || path.contains(&0) {
        return Err(refused());
    }
    for part in path.split(|byte| *byte == b'/') {
        if part.is_empty() || part == b"." || part == b".." {
            return Err(refused());
        }
    }
    Ok(())
}

// The path a read path from `read_path_bytes` is, each part one plain
// component of this platform.
fn joined_path(path: &[u8]) -> Result<PathBuf, ResumeError> {
    let mut joined = PathBuf::new();
    for part in path.split(|byte| *byte == b'/') {
        let part = os_part(part)?;
        let mut components = Path::new(part).components();
        if !matches!(
            (components.next(), components.next()),
            (Some(Component::Normal(only)), None) if only == part
        ) {
            return Err(ResumeError::Value(ValueFault::ReadPath));
        }
        joined.push(part);
    }
    Ok(joined)
}

#[cfg(unix)]
fn os_part(part: &[u8]) -> Result<&std::ffi::OsStr, ResumeError> {
    use std::os::unix::ffi::OsStrExt;
    Ok(std::ffi::OsStr::from_bytes(part))
}

#[cfg(not(unix))]
fn os_part(part: &[u8]) -> Result<&std::ffi::OsStr, ResumeError> {
    std::str::from_utf8(part)
        .map(std::ffi::OsStr::new)
        .map_err(|_| ResumeError::NotUtf8)
}

fn read_plan(input: &mut Reader<'_>, version: u16) -> Result<JobPlan, ResumeError> {
    let name = input.string()?;
    if !check_job_name(&name) {
        return Err(ResumeError::Value(ValueFault::JobName));
    }
    let base = PathBuf::from(input.string()?);
    let root = if version >= 5 {
        let len = input.u32()? as usize;
        if len == 0 {
            PathBuf::new()
        } else {
            let path = input.take(len)?.to_vec();
            check_read_path(&path)?;
            joined_path(&path)?
        }
    } else {
        PathBuf::new()
    };
    // Format 3 saves no read path: each file is read from its name.
    let read_paths = version >= 4;
    let file_least = FILE_LEAST + usize::from(read_paths) + usize::from(version >= 5);
    let mut read_elsewhere = false;
    let files = input.list(file_least, |input| {
        let name = walked_name(input)?;
        // Before format 5 a file is posted under its set name.
        let posted = if version >= 5 {
            match input.option(Reader::string)? {
                Some(posted) => {
                    if posted.contains('/') || check_name(&posted).is_err() {
                        return Err(ResumeError::Value(ValueFault::PostedName));
                    }
                    posted
                }
                None => last_part(&name).to_owned(),
            }
        } else {
            name.clone()
        };
        let read_from = if read_paths {
            input.option(read_path_bytes)?
        } else {
            None
        };
        // In format 4 only the walk's bare name of a file below the base
        // differs from where the file is read: the name is the path's last
        // part.
        if let Some(path) = &read_from
            && version == 4
        {
            let bare = path
                .rsplit(|byte| *byte == b'/')
                .next()
                .filter(|_| path.contains(&b'/'));
            if bare != Some(name.as_bytes()) {
                return Err(ResumeError::Value(ValueFault::ReadPath));
            }
            read_elsewhere = true;
        }
        let path = match &read_from {
            Some(read_from) => joined_path(read_from)?,
            None => root.join(&name),
        };
        let size = input.u64()?;
        let secs = input.u64()? as i64;
        let nanos = input.u32()?;
        if nanos >= 1_000_000_000 {
            return Err(ResumeError::Value(ValueFault::ModifiedNanos));
        }
        Ok(WalkedFile {
            path,
            name,
            posted,
            size,
            modified: FileTime { secs, nanos },
        })
    })?;
    let empty_files = input.list(STRING_LEAST, walked_name)?;
    let empty_dirs = input.list(STRING_LEAST, walked_name)?;
    let empty_paths = empty_files.iter().map(|name| root.join(name)).collect();
    if duplicate_name(&files, &empty_files).is_some() {
        return Err(ResumeError::Value(ValueFault::FileNameTwice));
    }
    let mut posted = HashSet::with_capacity(files.len());
    if !files.iter().all(|file| posted.insert(file.posted.as_str())) {
        return Err(ResumeError::Value(ValueFault::PostedNameTwice));
    }
    // The walk names a file by its bare name only when it is the job's one
    // entry.
    if read_elsewhere && (files.len() != 1 || !empty_files.is_empty() || !empty_dirs.is_empty()) {
        return Err(ResumeError::Value(ValueFault::ReadPath));
    }
    let par2 = input.option(|input| {
        Ok(Par2Shape {
            slice_bytes: input.u64()?,
            input_blocks: input.u32()?,
            recovery_blocks: input.u32()?,
            volumes: input.list(U32_LEAST, Reader::u32)?,
        })
    })?;
    let par3 = input.option(|input| {
        Ok(Par3Shape {
            block_bytes: input.u64()?,
            input_blocks: input.u64()?,
            recovery_blocks: input.u64()?,
            cohorts: input.u64()?,
            capacity_log2: input.u8()?,
        })
    })?;
    let settings = read_settings(input, version)?;
    if par2.is_some() != settings.recovery.par2() || par3.is_some() != settings.recovery.par3() {
        return Err(ResumeError::Value(ValueFault::RecoveryShape));
    }
    let decisions = input.option(|input| {
        let stored = input.list(1, Reader::flag)?;
        let at = input.u64()?;
        Ok((stored, at))
    })?;
    let archive = match (settings.packaging, decisions) {
        (Packaging::Direct, None) => None,
        (Packaging::SevenZ(sevenz), Some((stored, at))) => {
            if stored.len() != files.len() {
                return Err(ResumeError::Value(ValueFault::MemberDecisions));
            }
            if !sevenz.compress && stored.iter().any(|stored| !stored) {
                return Err(ResumeError::Value(ValueFault::CompressedInStored));
            }
            if at != coded_at(&files, &stored, sevenz.encrypt) {
                return Err(ResumeError::Value(ValueFault::CodedStart));
            }
            Some(planned_archive(
                &name,
                ArchiveInputs {
                    files: &files,
                    empty_files: &empty_files,
                    empty_dirs: &empty_dirs,
                },
                stored,
                &settings.identity.seed,
                sevenz.encrypt,
            ))
        }
        _ => return Err(ResumeError::Value(ValueFault::ArchiveShape)),
    };
    let sizes: Vec<u64> = match &archive {
        Some(archive) => vec![archive.estimate_bytes],
        None => files.iter().map(|file| file.size).collect(),
    };
    if let Some(shape) = &par2 {
        let largest = sizes.iter().copied().max().unwrap_or(0);
        check_par2_shape(shape, max_slice_bytes(largest, settings.article_bytes))?;
    }
    if let Some(shape) = &par3 {
        check_par3_shape(shape, &sizes, settings.article_bytes)?;
    }
    Ok(JobPlan {
        name,
        base,
        files,
        empty_files,
        empty_paths,
        empty_dirs,
        archive,
        par2,
        par3,
        renames: Renames::default(),
        left_out: LeftOut::default(),
        settings,
    })
}

// Refuse a PAR3 shape the sizing could not have made: a block other than
// the article size, input blocks other than the files lay out in, no
// recovery, or a recovery count, cohorts or capacity other than the geometry
// `par3-rs` resolves for them. The recovery count itself is kept as planned.
fn check_par3_shape(
    shape: &Par3Shape,
    sizes: &[u64],
    article_bytes: u64,
) -> Result<(), ResumeError> {
    if shape.block_bytes != article_bytes {
        return Err(ResumeError::Value(ValueFault::Par3Block));
    }
    if shape.input_blocks != par3_input_blocks(sizes, shape.block_bytes) {
        return Err(ResumeError::Value(ValueFault::Par3InputBlocks));
    }
    if shape.recovery_blocks == 0
        || par3_shape_for(shape.block_bytes, shape.input_blocks, shape.recovery_blocks).as_ref()
            != Ok(shape)
    {
        return Err(ResumeError::Value(ValueFault::Par3Geometry));
    }
    Ok(())
}

// Refuse a PAR2 shape the sizing could not have made: a slice of no bytes,
// not a multiple of 4 or past `max_slice`, more than `MAX_INPUT_BLOCKS`
// input or recovery blocks, or volumes that do not hold the recovery blocks.
fn check_par2_shape(shape: &Par2Shape, max_slice: u64) -> Result<(), ResumeError> {
    if shape.slice_bytes == 0 || !shape.slice_bytes.is_multiple_of(4) {
        return Err(ResumeError::Value(ValueFault::Par2Slice));
    }
    if shape.slice_bytes > max_slice {
        return Err(ResumeError::Value(ValueFault::Par2SliceTooLarge));
    }
    if u64::from(shape.input_blocks) > MAX_INPUT_BLOCKS
        || u64::from(shape.recovery_blocks) > MAX_INPUT_BLOCKS
    {
        return Err(ResumeError::Value(ValueFault::Par2Blocks));
    }
    let held: u64 = shape.volumes.iter().map(|&blocks| u64::from(blocks)).sum();
    if held != u64::from(shape.recovery_blocks) {
        return Err(ResumeError::Value(ValueFault::Par2Volumes));
    }
    Ok(())
}

// A file's or folder's name, refused unless the walk could have made it, so
// that joined to the base it stays inside it.
fn walked_name(input: &mut Reader<'_>) -> Result<String, ResumeError> {
    let name = input.string()?;
    check_name(&name).map_err(|_| ResumeError::Value(ValueFault::FileName))?;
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
    out.u32(settings.recovery_percent);
    out.u8(u8::from(settings.keep_staging));
    match settings.packaging {
        Packaging::Direct => out.u8(0),
        Packaging::SevenZ(SevenZSettings { compress, encrypt }) => {
            out.u8(1);
            out.u8(u8::from(compress));
            out.u8(u8::from(encrypt));
        }
    }
    out.u8(match settings.par2_cut {
        CutStyle::Fixed => 0,
        CutStyle::Par2PacketAligned => 1,
    });
}

fn read_settings(input: &mut Reader<'_>, version: u16) -> Result<JobSettings, ResumeError> {
    let article_bytes = input.u64()?;
    let line_length = input.u32()? as usize;
    let seed = JobSeed(input.take(32)?.try_into().expect("32 bytes"));
    let obfuscation = match input.u8()? {
        0 => Obfuscation::None,
        1 => Obfuscation::Names,
        2 => Obfuscation::Full,
        _ => return Err(ResumeError::Value(ValueFault::Obfuscation)),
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
        _ => return Err(ResumeError::Value(ValueFault::RecoveryKind)),
    };
    let recovery_percent = if version >= 6 {
        input.u32()?
    } else {
        DEFAULT_RECOVERY_PERCENT
    };
    let keep_staging = input.flag()?;
    let packaging = match input.u8()? {
        0 => Packaging::Direct,
        1 => Packaging::SevenZ(SevenZSettings {
            compress: input.flag()?,
            encrypt: version >= 7 && input.flag()?,
        }),
        _ => return Err(ResumeError::Value(ValueFault::Packaging)),
    };
    let par2_cut = if version >= 8 {
        match input.u8()? {
            0 => CutStyle::Fixed,
            1 => CutStyle::Par2PacketAligned,
            _ => return Err(ResumeError::Value(ValueFault::Par2Cut)),
        }
    } else {
        CutStyle::Fixed
    };
    let settings = JobSettings {
        article_bytes,
        par2_cut,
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
        recovery_percent,
        keep_staging,
        packaging,
    };
    validate_settings(&settings)
        .map_err(|error| ResumeError::Value(ValueFault::Setting(error.part())))?;
    Ok(settings)
}

fn write_checkpoint(out: &mut Writer, checkpoint: &PostCheckpoint) {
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
        out.u32(file.mark);
        out.option(file.hashes.as_ref(), |out, hashes| {
            out.u32(hashes.crc32);
            out.bytes(&hashes.blake3);
        });
        write_owed(out, &file.owed);
    }
}

// A file's owed checks, by server: the server count, then for each server
// its stable id, its part count and its parts, ascending. Four bytes a
// part, and eight a server with any.
fn write_owed(out: &mut Writer, owed: &[(u32, StableServerId)]) {
    let mut by_server = owed.to_vec();
    by_server.sort_unstable_by_key(|&(part, stable)| (stable.0, part));
    let groups: Vec<&[(u32, StableServerId)]> = by_server
        .chunk_by(|left, right| left.1 == right.1)
        .collect();
    out.u32(groups.len() as u32);
    for group in groups {
        out.u32(group[0].1.0);
        out.u32(group.len() as u32);
        for &(part, _) in group {
            out.u32(part);
        }
    }
}

// A file's owed checks, by part, ascending; each part of `parts` at most
// once, and each listed under one server.
fn read_owed(
    input: &mut Reader<'_>,
    parts: u32,
) -> Result<Vec<(u32, StableServerId)>, ResumeError> {
    let servers = input.list(OWED_SERVER_LEAST, |input| {
        let server = StableServerId(input.u32()?);
        let parts = input.list(4, Reader::u32)?;
        Ok((server, parts))
    })?;
    let mut owed: Vec<(u32, StableServerId)> = servers
        .into_iter()
        .flat_map(|(server, parts)| parts.into_iter().map(move |part| (part, server)))
        .collect();
    owed.sort_unstable_by_key(|&(part, _)| part);
    if owed.last().is_some_and(|&(part, _)| part >= parts) {
        return Err(ResumeError::Value(ValueFault::OwedPastParts));
    }
    if owed.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(ResumeError::Value(ValueFault::OwedTwice));
    }
    Ok(owed)
}

fn read_checkpoint(input: &mut Reader<'_>) -> Result<Vec<FileCheckpoint>, ResumeError> {
    let mut owed_total = 0usize;
    input.list(CHECKPOINT_FILE_LEAST, |input| {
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
                return Err(ResumeError::Value(ValueFault::ServerId));
            }
            if part >= delivered.parts() {
                return Err(ResumeError::Value(ValueFault::ExceptionPastParts));
            }
            Ok(PartException {
                part,
                attempt,
                server_id,
            })
        })?;
        let first_accepted = input.option(Reader::u64)?;
        let mark = input.u32()?;
        if mark > delivered.parts() {
            return Err(ResumeError::Value(ValueFault::MarkPastParts));
        }
        let hashes = input.option(|input| {
            Ok(WholeFileHashes {
                crc32: input.u32()?,
                blake3: input.take(32)?.try_into().expect("32 bytes"),
            })
        })?;
        let owed = read_owed(input, delivered.parts())?;
        owed_total += owed.len();
        if owed_total > MAX_OWED_CHECKS {
            return Err(ResumeError::Value(ValueFault::TooManyOwed));
        }
        Ok(FileCheckpoint {
            delivered,
            exceptions,
            first_accepted,
            mark,
            hashes,
            owed,
        })
    })
}

fn write_archive(out: &mut Writer, archive: &ArchiveCheckpoint) {
    out.u8(ARCHIVE_FORMAT_TAG);
    out.u32(archive.streamed.len() as u32);
    for (block, entry) in &archive.streamed {
        write_block(out, block);
        write_entry(out, entry);
    }
    out.option(archive.total.as_ref(), |out, &total| out.u64(total));
    out.option(archive.writer.as_ref(), |out, writer| {
        out.u32(writer.entries.len() as u32);
        for entry in &writer.entries {
            write_entry(out, entry);
        }
        out.u32(writer.blocks.len() as u32);
        for block in &writer.blocks {
            write_block(out, block);
        }
        out.option(writer.open.as_ref(), |out, open| {
            write_entry(out, &open.entry);
            out.u64(open.plaintext_len);
            out.u32(open.crc);
            out.u32(open.packed_crc);
            out.option(open.last_block.as_ref(), |out, block| out.bytes(block));
        });
    });
}

fn read_archive(input: &mut Reader<'_>) -> Result<ArchiveCheckpoint, ResumeError> {
    if input.u8()? != ARCHIVE_FORMAT_TAG {
        return Err(ResumeError::Value(ValueFault::ProgressFormat));
    }
    let streamed = input.list(BLOCK_LEAST + ENTRY_LEAST, |input| {
        Ok((read_block(input)?, read_entry(input)?))
    })?;
    let total = input.option(Reader::u64)?;
    let writer = input.option(|input| {
        let entries = input.list(ENTRY_LEAST, read_entry)?;
        let blocks = input.list(BLOCK_LEAST, read_block)?;
        let open = input.option(|input| {
            Ok(SavedProgress {
                entry: read_entry(input)?,
                plaintext_len: input.u64()?,
                crc: input.u32()?,
                packed_crc: input.u32()?,
                last_block: input
                    .option(|input| Ok(input.take(16)?.try_into().expect("16 bytes")))?,
            })
        })?;
        Ok(SavedWriter {
            entries,
            blocks,
            open,
        })
    })?;
    Ok(ArchiveCheckpoint {
        streamed,
        total,
        writer,
    })
}

fn write_entry(out: &mut Writer, entry: &SavedEntry) {
    out.str(&entry.name);
    out.u8(u8::from(entry.directory));
    out.u8(u8::from(entry.has_stream));
    out.u64(entry.size);
    out.option(entry.crc.as_ref(), |out, &crc| out.u32(crc));
    out.u64(entry.compressed_size);
}

fn read_entry(input: &mut Reader<'_>) -> Result<SavedEntry, ResumeError> {
    Ok(SavedEntry {
        name: walked_name(input)?,
        directory: input.flag()?,
        has_stream: input.flag()?,
        size: input.u64()?,
        crc: input.option(Reader::u32)?,
        compressed_size: input.u64()?,
    })
}

fn write_block(out: &mut Writer, block: &SavedBlock) {
    out.u32(block.coders.len() as u32);
    out.bytes(&block.coders);
    out.u64s(&block.unpack_sizes);
    out.u32(block.crc);
    out.u64(block.packed_len);
    out.u32(block.packed_crc);
    out.u64s(&block.sub_sizes);
    out.u32(block.sub_crcs.len() as u32);
    for &crc in &block.sub_crcs {
        out.u32(crc);
    }
}

// A folder's records, refused unless the writer would take them.
fn read_block(input: &mut Reader<'_>) -> Result<SavedBlock, ResumeError> {
    let len = input.u32()? as usize;
    if len > MAX_CODER_BYTES {
        return Err(ResumeError::Value(ValueFault::SevenZCoders));
    }
    let block = SavedBlock {
        coders: input.take(len)?.to_vec(),
        unpack_sizes: input.list(U64_LEAST, Reader::u64)?,
        crc: input.u32()?,
        packed_len: input.u64()?,
        packed_crc: input.u32()?,
        sub_sizes: input.list(U64_LEAST, Reader::u64)?,
        sub_crcs: input.list(U32_LEAST, Reader::u32)?,
    };
    block
        .record()
        .map_err(|_| ResumeError::Value(ValueFault::SevenZFolder))?;
    Ok(block)
}

struct Writer(Vec<u8>);

impl Writer {
    fn finish(self) -> Result<Vec<u8>, ResumeError> {
        if self.0.len() > MAX_RESUME_BYTES {
            return Err(ResumeError::TooLarge { len: self.0.len() });
        }
        Ok(self.0)
    }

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

    // Bytes as a string is written, not held to UTF-8.
    fn raw(&mut self, value: &[u8]) {
        self.u32(value.len() as u32);
        self.bytes(value);
    }

    fn strs(&mut self, values: &[String]) {
        self.u32(values.len() as u32);
        for value in values {
            self.str(value);
        }
    }

    fn u64s(&mut self, values: &[u64]) {
        self.u32(values.len() as u32);
        for &value in values {
            self.u64(value);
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
const U64_LEAST: usize = 8;
// An archive entry: name length, its two flags, size, the CRC option byte
// and packed size.
const ENTRY_LEAST: usize = 4 + 1 + 1 + 8 + 1 + 8;
// A 7z folder: coder length, three list counts, CRC, packed length and
// packed CRC.
const BLOCK_LEAST: usize = 4 + 4 + 4 + 8 + 4 + 4 + 4;
// A file: name length, size, modified seconds and nanoseconds; from format
// 4, one more byte for its read path's option, and from format 5 one for its
// posted name's.
const FILE_LEAST: usize = 4 + 8 + 8 + 4;
// A listed rename: its two names' lengths, the posted name's option byte and
// its reasons.
const RENAME_LEAST: usize = 4 + 1 + 4 + 1;
// A recovery file: name length, size, BLAKE3 and the pin's option byte.
const RECOVERY_LEAST: usize = 4 + 8 + 32 + 1;
// A file's checkpoint: bitmap length, the bitmap's version and part count,
// exception count, the first-accepted option byte, the mark and the hashes'
// option byte.
const CHECKPOINT_FILE_LEAST: usize = 4 + 1 + 4 + 4 + 1 + 4 + 1;
// An exception: part, attempt and the server option byte.
const EXCEPTION_LEAST: usize = 4 + 4 + 1;
// A server's owed checks: its stable id and part count.
const OWED_SERVER_LEAST: usize = 4 + 4;

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    // A reader past a value's magic and version, and the version: one of
    // `readable`, the last of which is the one written.
    fn open(
        bytes: &'a [u8],
        magic: &[u8; 4],
        readable: &[u16],
        what: SavedKind,
    ) -> Result<(Self, u16), ResumeError> {
        if bytes.len() > MAX_RESUME_BYTES {
            return Err(ResumeError::TooLarge { len: bytes.len() });
        }
        let mut input = Reader(bytes);
        if input.take(magic.len())? != magic {
            return Err(ResumeError::Magic(what));
        }
        let found = input.u16()?;
        if !readable.contains(&found) {
            let expected = *readable.last().expect("a version is readable");
            return Err(ResumeError::Version { found, expected });
        }
        Ok((input, found))
    }

    fn end(&self) -> Result<(), ResumeError> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(ResumeError::Trailing(self.0.len()))
        }
    }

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
            _ => Err(ResumeError::Value(ValueFault::Flag)),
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
            return Err(ResumeError::Value(ValueFault::DurationNanos));
        }
        let duration = Duration::new(secs, nanos);
        if duration > MAX_DURATION {
            return Err(ResumeError::Value(ValueFault::DurationPastDay));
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
