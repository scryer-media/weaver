// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The job's PAR2 set, written to its staging folder.
//
// The set is made over the files' real names, the paths relative to the
// job's folder that the walk gave them, with the slice size, recovery count
// and power-of-two volumes `par2_shape` chose. `par2-rs` writes the files;
// it stages each beside its target under a name of its own and removes that
// stage on any failure, so the job owns only the outputs it is handed back.
// Each file carries the BLAKE3 index packet whenever `par2-rs` can write it
// for the set, and the index file is handed back with the packet's pin.
//
// The PAR3 set has its own shape, `par3_shape`'s: a block of the article
// size and its recovery count over those blocks. `par3-rs` plans it first,
// with one copy of the metadata in each recovery file, which names and sizes
// every output before a byte is written; the job checks those names against
// its own, then has the plan write the set into staging under its memory
// budget, its cancel and its progress callback.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use par2_rs::{
    BlockSizing, CancellationToken, CreationSourceAccess, CreationSourceId, CreationSourceSnapshot,
    NamedCreationSource, Par2Creator, Par2CreatorOptions, ProgressCallback, RecoveryAmount,
    VolumeScheme,
};
use thiserror::Error;

use crate::cancel::PostCancel;
use crate::files::{Entry, EntryKind, Forward, MoveError, SourceFile, SourceFiles, StagingFiles};
use crate::par2_sizing::Par2Shape;
use crate::par3_sizing::Par3Shape;
use crate::walk::WalkedFile;

// One file the job made in staging, by its name there, with its BLAKE3 hash as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedFile {
    pub name: String,
    pub size: u64,
    pub blake3: [u8; 32],
    // A PAR2 set's index file, when the set carries the BLAKE3 index packet:
    // the packet's pin. `None` for every other file.
    pub par2_blake3_pin: Option<[u8; 32]>,
}

#[derive(Debug, Error)]
pub enum RecoveryError {
    #[error("PAR2 creation: {0}")]
    Par2(par2_rs::Par2Error),
    #[error(
        "PAR2 creation planned a {found_slice}-byte slice, {found_blocks} input blocks and volumes {found_volumes:?}, not the job's {expected:?}"
    )]
    Layout {
        expected: Par2Shape,
        found_slice: u64,
        found_blocks: u32,
        found_volumes: Vec<u32>,
    },
    #[error("{path}: {source}")]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("{path}: {source}")]
    Stat {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("PAR2 creation wrote no file")]
    NoOutputs,
    #[error("PAR2 creation wrote {path}, whose name is not UTF-8")]
    NameNotUtf8 { path: PathBuf },
    #[error("PAR2 creation was given no file")]
    NoInputs,
    #[error("PAR3 creation: {0}")]
    Par3(par3_rs::runtime::EngineError),
    #[error("PAR3 creation needs {need} bytes, over the {limit} bytes it is given")]
    Par3Memory { need: u64, limit: u64 },
    #[error("PAR3 creation wrote {found:?}, not the job's {expected:?}")]
    Par3Layout {
        expected: Vec<String>,
        found: Vec<String>,
    },
    // A set whose files, in the order they are posted, are not the names the
    // job declared for it at its start.
    #[error("recovery creation wrote {found:?}, not the job's {expected:?}")]
    Names {
        expected: Vec<String>,
        found: Vec<String>,
    },
    #[error("{from} to {to}: {source}")]
    Move {
        from: PathBuf,
        to: PathBuf,
        source: std::io::Error,
    },
    #[error("cancelled")]
    Cancelled,
}

impl From<par2_rs::Par2Error> for RecoveryError {
    fn from(error: par2_rs::Par2Error) -> Self {
        match error {
            par2_rs::Par2Error::Cancelled => Self::Cancelled,
            other => Self::Par2(other),
        }
    }
}

// What creation is given beside the files.
pub struct Par2Request<'a> {
    // The folder the files are below.
    pub source: &'a Arc<dyn SourceFiles>,
    pub staging: &'a dyn StagingFiles,
    // The index is `{stem}.par2`, each volume `{stem}.volA+B.par2`.
    pub stem: &'a str,
    pub shape: &'a Par2Shape,
    // The budget `par2-rs` sizes its forward-processing buffers to.
    pub memory_limit: usize,
    pub progress: Option<ProgressCallback>,
}

// PAR2 creation's reads of its sources, source `i` being the `i`th path.
// What a source is comes from what its name opens, a link followed.
struct Par2Access {
    source: Arc<dyn SourceFiles>,
    paths: Vec<PathBuf>,
}

impl Par2Access {
    fn path(&self, id: CreationSourceId) -> std::io::Result<&Path> {
        usize::try_from(id.0)
            .ok()
            .and_then(|index| self.paths.get(index))
            .map(PathBuf::as_path)
            .ok_or_else(|| std::io::ErrorKind::NotFound.into())
    }

    fn file(&self, id: CreationSourceId) -> std::io::Result<Box<dyn SourceFile>> {
        self.source.open(self.path(id)?)
    }
}

impl CreationSourceAccess for Par2Access {
    fn snapshot(&self, id: CreationSourceId) -> std::io::Result<Option<CreationSourceSnapshot>> {
        match self.path(id).and_then(|path| self.source.opened(path)) {
            Ok(entry) => Ok(par2_snapshot(&entry)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn read_at(&self, id: CreationSourceId, offset: u64, out: &mut [u8]) -> std::io::Result<usize> {
        self.file(id)?.read_at(offset, out)
    }

    fn open(&self, id: CreationSourceId) -> std::io::Result<Option<Box<dyn CreationSourceAccess>>> {
        let file = self.file(id)?;
        Ok(Some(Box::new(OpenPar2Source { id, file })))
    }
}

// One source of a PAR2 set, held open for a run of reads.
struct OpenPar2Source {
    id: CreationSourceId,
    file: Box<dyn SourceFile>,
}

impl CreationSourceAccess for OpenPar2Source {
    fn snapshot(&self, id: CreationSourceId) -> std::io::Result<Option<CreationSourceSnapshot>> {
        if id != self.id {
            return Ok(None);
        }
        Ok(par2_snapshot(&self.file.entry()?))
    }

    fn read_at(&self, id: CreationSourceId, offset: u64, out: &mut [u8]) -> std::io::Result<usize> {
        if id != self.id {
            return Err(std::io::ErrorKind::NotFound.into());
        }
        self.file.read_at(offset, out)
    }
}

// An open source as PAR2 creation compares it with itself later; none when it
// is not a file. The generation is which file it is, and constant where the
// storage does not say.
fn par2_snapshot(entry: &Entry) -> Option<CreationSourceSnapshot> {
    (entry.kind == EntryKind::File).then(|| CreationSourceSnapshot {
        len: entry.len,
        modified: entry.modified,
        generation: entry
            .id
            .map_or(0, |id| (u128::from(id.volume) << 64) ^ id.file),
    })
}

// Write the PAR2 set over `files`, each below the request's source, into
// staging. Returns the index first, then the volumes by size. `made` is
// handed the name in staging of each file written, before any is hashed. The
// set carries the BLAKE3 index packet when `par2-rs` can
// write it for the set, and the index then carries the packet's pin.
pub fn create_par2(
    files: &[WalkedFile],
    request: &Par2Request<'_>,
    cancel: &PostCancel,
    made: &mut dyn FnMut(&Path),
) -> Result<Vec<StagedFile>, RecoveryError> {
    if files.is_empty() {
        return Err(RecoveryError::NoInputs);
    }
    let token = CancellationToken::new();
    let _on_cancel = {
        let token = token.clone();
        cancel.on_cancel(Arc::new(move || token.cancel()))
    };
    if cancel.is_cancelled() {
        return Err(RecoveryError::Cancelled);
    }
    let output = request
        .staging
        .path(Path::new(&format!("{}.par2", request.stem)));
    let mut options = Par2CreatorOptions::with_output(output, None, Vec::new());
    options.block_sizing = BlockSizing::Bytes(request.shape.slice_bytes);
    options.recovery_amount = RecoveryAmount::Count(request.shape.recovery_blocks);
    options.volume_scheme = VolumeScheme::Variable;
    options.memory_limit = Some(request.memory_limit);
    options.cancellation = token;
    options.progress = request.progress.clone();

    // Each file is read through the source and recorded under its set name.
    let access = Par2Access {
        source: Arc::clone(request.source),
        paths: files.iter().map(|file| file.path.clone()).collect(),
    };
    let sources = (0..)
        .map(CreationSourceId)
        .zip(files)
        .map(|(id, file)| NamedCreationSource {
            id,
            name: file.name.clone(),
        })
        .collect();
    let creator = Par2Creator::with_source_access(options, Arc::new(access), sources);
    let plan = creator.plan()?;
    let found_volumes: Vec<u32> = plan
        .volumes
        .iter()
        .map(|volume| volume.recovery_count)
        .collect();
    if plan.slice_size != request.shape.slice_bytes
        || plan.source_slice_count != request.shape.input_blocks
        || found_volumes != request.shape.volumes
    {
        return Err(RecoveryError::Layout {
            expected: request.shape.clone(),
            found_slice: plan.slice_size,
            found_blocks: plan.source_slice_count,
            found_volumes,
        });
    }
    let (outcome, pin) = if creator.blake3_index_supported(&plan) {
        let (outcome, pin) = creator.create_blake3(&plan)?;
        (outcome, Some(*pin.as_bytes()))
    } else {
        (creator.create(&plan)?, None)
    };

    if outcome.output_paths.is_empty() {
        return Err(RecoveryError::NoOutputs);
    }
    // Every output is counted as made before any is read, so a cancel or a
    // failure while hashing leaves none unlisted.
    for path in &outcome.output_paths {
        if let Some(name) = path.file_name() {
            made(Path::new(name));
        }
    }
    let mut staged = Vec::with_capacity(outcome.output_paths.len());
    for path in outcome.output_paths {
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            return Err(RecoveryError::NameNotUtf8 { path });
        };
        let name = name.to_owned();
        let size = staged_size(request.staging, &name)?;
        if cancel.is_cancelled() {
            return Err(RecoveryError::Cancelled);
        }
        let blake3 = staged_hash(request.staging, &name)?;
        let par2_blake3_pin = pin.filter(|_| path == outcome.main_path);
        staged.push(StagedFile {
            name,
            size,
            blake3,
            par2_blake3_pin,
        });
    }
    // The index stays first; the volumes go smallest first.
    staged[1..].sort_by(|a, b| a.size.cmp(&b.size).then_with(|| a.name.cmp(&b.name)));
    Ok(staged)
}

// The names a PAR2 set of `shape` is posted under: the index, then the
// volumes smallest first, as `create_par2` returns them. Volume `i` holds
// `shape.volumes[i]` blocks from the sum of those before it, both numbers
// padded to the widest of their kind (the first-block number to the width
// of the recovery block count), as `par2-rs` names them. A volume's size
// grows with its blocks, so smallest first is fewest blocks first, by name
// among equals.
pub fn par2_names(stem: &str, shape: &Par2Shape) -> Vec<String> {
    let first_width = shape.recovery_blocks.to_string().len();
    let count_width = shape
        .volumes
        .iter()
        .max()
        .map_or(1, |most| most.to_string().len());
    let mut first = 0u64;
    let mut volumes: Vec<(u32, String)> = shape
        .volumes
        .iter()
        .map(|&count| {
            let name = format!("{stem}.vol{first:0first_width$}+{count:0count_width$}.par2");
            first += u64::from(count);
            (count, name)
        })
        .collect();
    volumes.sort();
    std::iter::once(format!("{stem}.par2"))
        .chain(volumes.into_iter().map(|(_, name)| name))
        .collect()
}

// What PAR3 creation is given beside the files.
pub struct Par3Request<'a> {
    // The folder the files are below.
    pub source: &'a Arc<dyn SourceFiles>,
    pub staging: &'a dyn StagingFiles,
    // The index is `{stem}.par3`, each volume `{stem}.volA+B.par3`.
    pub stem: &'a str,
    pub shape: &'a Par3Shape,
    // The budget `par3-rs` plans and writes in. Recovery rows that do not
    // fit beside its other buffers go to a scratch file in staging.
    pub memory_limit: usize,
    pub progress: Option<ProgressCallback>,
}

// The least memory limit `par3-rs` makes the set in, from counts alone,
// before any source is read: `minimum_creation_memory` for a set of
// `counts` with `shape`'s blocks, recovery and geometry, written under
// `stem` in `staging`'s work folder as `create_par3` writes it. The job is
// refused when its machine gives creation less.
pub fn par3_memory_bytes(
    shape: &Par3Shape,
    counts: par3_rs::creation::CreationShape,
    staging: &Path,
    stem: &str,
    memory_limit: usize,
) -> Result<u64, RecoveryError> {
    let work = staging.join(PAR3_WORK_DIR);
    let options = par3_options(shape, par3_execution(memory_limit));
    let need = par3_rs::creation::minimum_creation_memory(
        &options,
        counts,
        &work.join(par3_stem(stem)),
        &work,
    )
    .map_err(RecoveryError::Par3)?;
    Ok(u64::try_from(need).unwrap_or(u64::MAX))
}

// The execution `create_par3` plans and writes in: `memory_limit` for its
// budget and for what its plan may keep.
pub(crate) fn par3_execution(memory_limit: usize) -> par3_rs::runtime::ExecutionOptions {
    let mut execution = par3_rs::runtime::ExecutionOptions::for_creation();
    execution.memory = par3_rs::runtime::MemoryBudget::new(memory_limit);
    execution.retained_bytes = memory_limit;
    execution
}

// The Creator packet's text: the crate's name, no version.
pub(crate) const PAR3_CREATOR: &str = "par3-rs";

// The creation options of a set of `shape`: its block, its recovery count
// and its planned geometry as given, never resolved again from the blocks
// found, so the names and count are the planned ones; volumes of 1, 2, 4,
// ... rows.
pub(crate) fn par3_options(
    shape: &Par3Shape,
    execution: par3_rs::runtime::ExecutionOptions,
) -> par3_rs::creation::CreationOptions {
    par3_rs::creation::CreationOptions {
        block_size: shape.block_bytes,
        recovery_count: shape.recovery_blocks,
        codec: shape.codec(),
        volumes: par3_rs::creation::VolumeLayout::Variable,
        execution,
        creator: PAR3_CREATOR.to_owned(),
        ..par3_rs::creation::CreationOptions::default()
    }
}

// The names a PAR3 set of `shape` is written under: the index, then each
// volume in order. Volumes hold 1, 2, 4, ... rows, and a name counts rows,
// not recovery blocks (a row is a block per cohort); both numbers in a name
// are padded to the widest of their kind, as `CreationPlan::output_paths`
// names them. A stem that ends in `.par3` is not given a second one. The
// names are needed before the plan can be made, so the job reckons them
// here and checks them against the plan's.
pub fn par3_names(stem: &str, shape: &Par3Shape) -> Vec<String> {
    let stem = par3_stem(stem);
    let volumes = shape.volumes();
    let mut starts = Vec::with_capacity(volumes.len());
    let mut start = 0u64;
    for &count in &volumes {
        starts.push(start);
        start += count;
    }
    let start_width = starts.last().map_or(1, |last| last.to_string().len());
    let count_width = volumes
        .iter()
        .max()
        .map_or(1, |most| most.to_string().len());
    std::iter::once(format!("{stem}.par3"))
        .chain(starts.iter().zip(&volumes).map(|(start, count)| {
            format!("{stem}.vol{start:0start_width$}+{count:0count_width$}.par3")
        }))
        .collect()
}

fn par3_stem(stem: &str) -> &str {
    stem.strip_suffix(".par3").unwrap_or(stem)
}

// Write the PAR3 set over `files`, each below the request's source, into
// staging, recording `empty_files` (read from `empty_paths`) and
// `empty_dirs`, named as the files are, so a repair makes them too.
// Each recovery file holds one copy of the metadata. Returns the index
// first, then the volumes by size. The plan names its outputs before it
// writes; they must be the job's. The set is written whole in the job's work
// folder (`PAR3_WORK_DIR` in staging) and only then moved to its names in
// staging, so no file of it sits at a set name before the set is complete.
// `made` is handed the name of each output as it reaches it. A cancel stops
// creation part way. The work folder is gone on every return.
pub fn create_par3(
    files: &[WalkedFile],
    empty_files: &[String],
    empty_paths: &[PathBuf],
    empty_dirs: &[String],
    request: &Par3Request<'_>,
    cancel: &PostCancel,
    made: &mut dyn FnMut(&Path),
) -> Result<Vec<StagedFile>, RecoveryError> {
    use par3_rs::creation::{CreationPlan, CreationSource, MetadataCopies};
    use par3_rs::source::SourceId;

    if files.is_empty() {
        return Err(RecoveryError::NoInputs);
    }
    let mut execution = par3_execution(request.memory_limit);
    let _on_cancel = {
        let token = execution.cancel.clone();
        cancel.on_cancel(Arc::new(move || token.cancel()))
    };
    if cancel.is_cancelled() {
        return Err(RecoveryError::Cancelled);
    }
    let progress = request.progress.clone().map(|callback| {
        let scan_bytes = files.iter().map(|file| file.size).sum();
        Arc::new(Par3Progress::new(
            callback,
            request.shape.block_bytes,
            scan_bytes,
        ))
    });
    if let Some(progress) = &progress {
        let progress = Arc::clone(progress);
        execution.progress = Some(par3_rs::runtime::ProgressCallback::new(move |event| {
            progress.event(event);
        }));
    }

    let mut paths = Vec::with_capacity(files.len() + empty_files.len());
    let mut sources = Vec::with_capacity(files.len() + empty_files.len());
    // Each file and empty file is read from its own path.
    let sources_at = files
        .iter()
        .map(|file| (file.name.as_str(), file.path.clone()))
        .chain(
            empty_files
                .iter()
                .zip(empty_paths)
                .map(|(name, path)| (name.as_str(), path.clone())),
        );
    for (index, (name, path)) in sources_at.enumerate() {
        paths.push(path);
        sources.push(CreationSource {
            name: name.to_owned(),
            source: SourceId(index as u64),
        });
    }
    let access = par3_access(request.source, paths, &execution);
    let options = par3_options(request.shape, execution);
    let mut plan =
        CreationPlan::build_with_directories(access, &sources, empty_dirs, options, None)
            .map_err(par3_error)?;
    plan.set_metadata_copies(MetadataCopies::Once)
        .map_err(par3_error)?;

    // The plan writes into the job's own work folder, never staging: a run
    // killed at any point leaves its files there, where the next run and the
    // job's cleanup remove them whole.
    let _work = WorkDir::fresh(request.staging)?;
    let work = request.staging.path(Path::new(PAR3_WORK_DIR));
    let stem = work.join(par3_stem(request.stem));
    let expected = par3_names(request.stem, request.shape);
    let paths: Vec<PathBuf> = plan.output_paths(&stem).collect();
    let found: Vec<String> = paths
        .iter()
        .map(|path| {
            path.file_name()
                .map_or_else(String::new, |name| name.to_string_lossy().into_owned())
        })
        .collect();
    if found != expected {
        return Err(RecoveryError::Par3Layout { expected, found });
    }
    // The plan's own figure for this run: a set its budget cannot write is
    // refused before anything is written.
    let memory = plan.memory_requirements(&stem, &work).map_err(par3_error)?;
    if memory.minimum_bytes > request.memory_limit {
        return Err(RecoveryError::Par3Memory {
            need: memory.minimum_bytes as u64,
            limit: request.memory_limit as u64,
        });
    }
    if let Some(progress) = &progress {
        let requirements = plan.requirements();
        progress.encode_total(
            requirements
                .recovery_count
                .saturating_mul(request.shape.block_bytes),
        );
    }
    let written = plan.execute(&stem, &work).map_err(par3_error)?;
    drop(plan);
    if written != paths {
        return Err(RecoveryError::Par3Layout {
            expected,
            found: written
                .iter()
                .map(|path| path.display().to_string())
                .collect(),
        });
    }
    if cancel.is_cancelled() {
        return Err(RecoveryError::Cancelled);
    }
    // The whole set is written: each output moves to its name in staging,
    // and is counted as made as it lands, so a failure part way leaves none
    // unlisted.
    for name in &expected {
        place_exclusive(request.staging, name, made)?;
    }
    let mut staged = Vec::with_capacity(expected.len());
    for name in expected {
        if cancel.is_cancelled() {
            return Err(RecoveryError::Cancelled);
        }
        let size = staged_size(request.staging, &name)?;
        let blake3 = staged_hash(request.staging, &name)?;
        staged.push(StagedFile {
            name,
            size,
            blake3,
            par2_blake3_pin: None,
        });
    }
    staged[1..].sort_by(|a, b| a.size.cmp(&b.size).then_with(|| a.name.cmp(&b.name)));
    Ok(staged)
}

// The folder in a job's staging that PAR3 creation writes into before the
// set moves to its names. It is the job's own: the job's staging cleanup
// removes it by this exact name.
pub const PAR3_WORK_DIR: &str = ".par3-work";

// The job's PAR3 work folder for one run: whatever a killed run left in it is
// removed first, and the folder is removed when this is dropped.
struct WorkDir<'a>(&'a dyn StagingFiles);

impl<'a> WorkDir<'a> {
    fn fresh(staging: &'a dyn StagingFiles) -> Result<Self, RecoveryError> {
        remove_work_dir(staging)?;
        let dir = Path::new(PAR3_WORK_DIR);
        staging
            .create_dir(dir)
            .map_err(|source| RecoveryError::Stat {
                path: staging.path(dir),
                source,
            })?;
        Ok(Self(staging))
    }
}

impl Drop for WorkDir<'_> {
    fn drop(&mut self) {
        let _ = remove_work_dir(self.0);
    }
}

fn remove_work_dir(staging: &dyn StagingFiles) -> Result<(), RecoveryError> {
    let dir = Path::new(PAR3_WORK_DIR);
    match staging.remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(RecoveryError::Stat {
            path: staging.path(dir),
            source,
        }),
    }
}

// Move `name` from the work folder to its place in staging without ever
// replacing a file there. A file there is one a killed run left at the job's
// own name in its own staging, listed nowhere, and goes first. `made` is told
// of `name` as soon as it exists.
fn place_exclusive(
    staging: &dyn StagingFiles,
    name: &str,
    made: &mut dyn FnMut(&Path),
) -> Result<(), RecoveryError> {
    let to = Path::new(name);
    let from = Path::new(PAR3_WORK_DIR).join(name);
    let moved = |source| RecoveryError::Move {
        from: staging.path(&from),
        to: staging.path(to),
        source,
    };
    match staging.remove_file(to) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(RecoveryError::Stat {
                path: staging.path(to),
                source,
            });
        }
    }
    match staging.move_new(&from, to) {
        Ok(()) => {
            made(to);
            Ok(())
        }
        Err(MoveError::NotMade(source)) => Err(moved(source)),
        Err(MoveError::NotRemoved(source)) => {
            made(to);
            Err(moved(source))
        }
    }
}

// How PAR3 creation reads `paths`, source `i` being the `i`th. Files on this
// machine are read by `par3-rs`'s own disk access, which knows more of a
// local file than the source tells; files kept elsewhere through the source.
fn par3_access(
    source: &Arc<dyn SourceFiles>,
    paths: Vec<PathBuf>,
    execution: &par3_rs::runtime::ExecutionOptions,
) -> Arc<dyn par3_rs::source::SourceAccess> {
    use par3_rs::source::{DiskSourceAccess, SourceId};
    let local: Option<Vec<PathBuf>> = paths.iter().map(|path| source.local_path(path)).collect();
    match local {
        Some(local) => {
            let mut access = DiskSourceAccess::with_options(execution.clone());
            for (index, path) in local.into_iter().enumerate() {
                access.insert(SourceId(index as u64), path);
            }
            Arc::new(access)
        }
        None => Arc::new(FilesAccess {
            source: Arc::clone(source),
            paths,
            open: Mutex::new(VecDeque::new()),
        }),
    }
}

// The most source files PAR3 creation keeps open at once.
const PAR3_OPEN_SOURCES: usize = 16;

// PAR3 creation's reads of files that are not on this machine: each from its
// open file, the last `PAR3_OPEN_SOURCES` read kept open.
struct FilesAccess {
    source: Arc<dyn SourceFiles>,
    paths: Vec<PathBuf>,
    // The latest used last.
    open: Mutex<VecDeque<(u64, Arc<dyn SourceFile>)>>,
}

impl FilesAccess {
    fn file(&self, id: par3_rs::source::SourceId) -> std::io::Result<Arc<dyn SourceFile>> {
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = match open.iter().position(|(at, _)| *at == id.0) {
            Some(at) => open.remove(at).expect("found above"),
            None => {
                let path = usize::try_from(id.0)
                    .ok()
                    .and_then(|index| self.paths.get(index))
                    .ok_or(std::io::ErrorKind::NotFound)?;
                if open.len() >= PAR3_OPEN_SOURCES {
                    open.pop_front();
                }
                (id.0, Arc::from(self.source.open(path)?))
            }
        };
        let file = Arc::clone(&entry.1);
        open.push_back(entry);
        Ok(file)
    }
}

impl par3_rs::source::SourceAccess for FilesAccess {
    // The generation is a digest of the length, the modified time and, where
    // the storage says which file it is, that.
    fn snapshot(
        &self,
        id: par3_rs::source::SourceId,
    ) -> std::io::Result<Option<par3_rs::source::SourceSnapshot>> {
        let entry = match self.file(id).and_then(|file| file.entry()) {
            Ok(entry) => entry,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if entry.kind != EntryKind::File {
            return Err(crate::walk::not_a_file());
        }
        let modified = crate::walk::FileTime::of(entry.modified()?);
        let mut hasher = blake3::Hasher::new();
        hasher.update(&entry.len.to_le_bytes());
        hasher.update(&modified.secs.to_le_bytes());
        hasher.update(&modified.nanos.to_le_bytes());
        if let Some(file) = entry.id {
            hasher.update(&file.volume.to_le_bytes());
            hasher.update(&file.file.to_le_bytes());
        }
        let digest = hasher.finalize();
        let (head, _) = digest
            .as_bytes()
            .split_first_chunk::<8>()
            .expect("a digest is longer than eight bytes");
        Ok(Some(par3_rs::source::SourceSnapshot {
            len: entry.len,
            generation: u64::from_le_bytes(*head),
        }))
    }

    fn read_at(
        &self,
        id: par3_rs::source::SourceId,
        offset: u64,
        out: &mut [u8],
    ) -> std::io::Result<usize> {
        self.file(id)?.read_at(offset, out)
    }

    fn next_available(
        &self,
        id: par3_rs::source::SourceId,
        offset: u64,
    ) -> std::io::Result<Option<std::ops::Range<u64>>> {
        let len = self.snapshot(id)?.map_or(0, |snapshot| snapshot.len);
        Ok((offset < len).then_some(offset..len))
    }

    // Reads name their offset and share one open file.
    fn positioned_reads(&self, _: par3_rs::source::SourceId) -> bool {
        true
    }
}

fn par3_error(error: par3_rs::runtime::EngineError) -> RecoveryError {
    match error {
        par3_rs::runtime::EngineError::Cancelled => RecoveryError::Cancelled,
        other => RecoveryError::Par3(other),
    }
}

// PAR3 creation's progress, told to the job's callback in the shape PAR2
// creation tells it: the source scan, then the recovery encode, each in
// bytes and in blocks of the set's block size, each rising to its total.
// `par3-rs` reports each hashed chunk and each encode as a scope of its
// own, counting from zero; the scopes' advances are summed here.
struct Par3Progress {
    callback: ProgressCallback,
    block_bytes: u64,
    state: std::sync::Mutex<Par3ProgressState>,
}

struct Par3ProgressState {
    scan: (u64, u64),
    encode: (u64, u64),
    // Once the encode starts, the scan is over: a later read of a source
    // is the encode's, not the scan's.
    encoding: bool,
    // Each open scope's count so far.
    scopes: std::collections::HashMap<u64, u64>,
}

impl Par3Progress {
    fn new(callback: ProgressCallback, block_bytes: u64, scan_bytes: u64) -> Self {
        Self {
            callback,
            block_bytes: block_bytes.max(1),
            state: std::sync::Mutex::new(Par3ProgressState {
                scan: (0, scan_bytes),
                encode: (0, 0),
                encoding: false,
                scopes: std::collections::HashMap::new(),
            }),
        }
    }

    fn encode_total(&self, bytes: u64) {
        self.lock().encode.1 = bytes;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Par3ProgressState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn event(&self, event: par3_rs::runtime::ProgressEvent) {
        use par3_rs::runtime::{ProgressPhase as Phase, Stage};
        let mut state = self.lock();
        let phase = match event.stage {
            Stage::Verify if !state.encoding => par2_rs::ProgressPhase::SourceScan,
            Stage::Encode => {
                state.encoding = true;
                par2_rs::ProgressPhase::RecoveryEncode
            }
            _ => return,
        };
        let step = match event.phase {
            Phase::Begin => {
                state.scopes.insert(event.operation, 0);
                return;
            }
            Phase::End => {
                state.scopes.remove(&event.operation);
                return;
            }
            Phase::Advance => {
                let seen = state.scopes.entry(event.operation).or_insert(0);
                let step = event.completed.saturating_sub(*seen);
                *seen = event.completed.max(*seen);
                step
            }
        };
        if step == 0 {
            return;
        }
        let counts = match phase {
            par2_rs::ProgressPhase::SourceScan => &mut state.scan,
            _ => &mut state.encode,
        };
        counts.0 = counts.0.saturating_add(step);
        let (done, total) = *counts;
        let blocks =
            |bytes: u64| u32::try_from(bytes.div_ceil(self.block_bytes)).unwrap_or(u32::MAX);
        // Told under the lock, so the counts reach the callback in order.
        (self.callback)(par2_rs::ProgressUpdate {
            stage: par2_rs::ProgressStage::Creating,
            current: blocks(done),
            total: blocks(total),
            bytes_processed: done,
            total_bytes: Some(total),
            phase,
        });
    }
}

fn staged_size(staging: &dyn StagingFiles, name: &str) -> Result<u64, RecoveryError> {
    let name = Path::new(name);
    staging
        .look(name)
        .map(|entry| entry.len)
        .map_err(|source| RecoveryError::Stat {
            path: staging.path(name),
            source,
        })
}

fn staged_hash(staging: &dyn StagingFiles, name: &str) -> Result<[u8; 32], RecoveryError> {
    let name = Path::new(name);
    hash_file(staging, name).map_err(|source| RecoveryError::Read {
        path: staging.path(name),
        source,
    })
}

// The BLAKE3 hash of the staged file `name`.
pub(crate) fn hash_file(staging: &dyn StagingFiles, name: &Path) -> std::io::Result<[u8; 32]> {
    let file = staging.open(name)?;
    let mut hasher = blake3::Hasher::new();
    hasher.update_reader(Forward::from(&*file, 0))?;
    Ok(*hasher.finalize().as_bytes())
}
