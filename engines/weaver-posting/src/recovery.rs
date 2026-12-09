// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The job's PAR2 set, written to its staging folder.
//
// The set is made over the files' real names, the paths relative to the
// job's folder that the walk gave them, with the slice size, recovery count
// and power-of-two volumes `par2_shape` chose. `par2-rs` writes the files;
// it stages each beside its target under a name of its own and removes that
// stage on any failure, so the job owns only the outputs it is handed back.
//
// The PAR3 set takes the same slice and recovery count. `par3-rs` writes it
// under its final names, which are known before it starts, so the job lists
// them first.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use par2_rs::{
    BlockSizing, CancellationToken, Par2Creator, Par2CreatorOptions, ProgressCallback,
    RecoveryAmount, VolumeScheme,
};
use thiserror::Error;

use crate::cancel::PostCancel;
use crate::par2_sizing::Par2Shape;
use crate::walk::WalkedFile;

// One file the job made in staging, with its BLAKE3 hash as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedFile {
    pub path: PathBuf,
    pub name: String,
    pub size: u64,
    pub blake3: [u8; 32],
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
    Par3(par3_rs::Par3Error),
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
    pub staging: &'a Path,
    // The index is `{stem}.par2`, each volume `{stem}.volA+B.par2`.
    pub stem: &'a str,
    pub shape: &'a Par2Shape,
    // The budget `par2-rs` sizes its forward-processing buffers to.
    pub memory_limit: usize,
    pub progress: Option<ProgressCallback>,
}

// Write the PAR2 set over `files` into staging. Returns the index first,
// then the volumes by size. `made` is handed each file written, before any
// is hashed.
pub fn create_par2(
    files: &[WalkedFile],
    request: &Par2Request<'_>,
    cancel: &PostCancel,
    made: &mut dyn FnMut(&Path),
) -> Result<Vec<StagedFile>, RecoveryError> {
    if files.is_empty() {
        return Err(RecoveryError::NoInputs);
    }
    let base = par2_base(files);
    let token = CancellationToken::new();
    let _on_cancel = {
        let token = token.clone();
        cancel.on_cancel(Arc::new(move || token.cancel()))
    };
    if cancel.is_cancelled() {
        return Err(RecoveryError::Cancelled);
    }
    let output = request.staging.join(format!("{}.par2", request.stem));
    let mut options = Par2CreatorOptions::with_output(
        output,
        Some(base),
        files.iter().map(|file| file.path.clone()).collect(),
    );
    options.block_sizing = BlockSizing::Bytes(request.shape.slice_bytes);
    options.recovery_amount = RecoveryAmount::Count(request.shape.recovery_blocks);
    options.volume_scheme = VolumeScheme::Variable;
    options.memory_limit = Some(request.memory_limit);
    options.cancellation = token;
    options.progress = request.progress.clone();

    let creator = Par2Creator::new(options);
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
    let outcome = creator.create(&plan)?;

    if outcome.output_paths.is_empty() {
        return Err(RecoveryError::NoOutputs);
    }
    // Every output is counted as made before any is read, so a cancel or a
    // failure while hashing leaves none unlisted.
    for path in &outcome.output_paths {
        made(path);
    }
    let mut staged = Vec::with_capacity(outcome.output_paths.len());
    for path in outcome.output_paths {
        let size = std::fs::metadata(&path)
            .map_err(|source| RecoveryError::Stat {
                path: path.clone(),
                source,
            })?
            .len();
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            return Err(RecoveryError::NameNotUtf8 { path });
        };
        let name = name.to_owned();
        if cancel.is_cancelled() {
            return Err(RecoveryError::Cancelled);
        }
        let blake3 = hash_file(&path).map_err(|source| RecoveryError::Read {
            path: path.clone(),
            source,
        })?;
        staged.push(StagedFile {
            path,
            name,
            size,
            blake3,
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
    pub staging: &'a Path,
    // The index is `{stem}.par3`, each volume `{stem}.volA+B.par3`.
    pub stem: &'a str,
    // The PAR2 set's slice and recovery count, which the PAR3 set takes too.
    pub shape: &'a Par2Shape,
    // The most the encoder may hold: it keeps every recovery block.
    pub memory_limit: u64,
}

// The bytes PAR3 creation holds for `shape`: each recovery block and one
// block of scratch.
pub fn par3_memory_bytes(shape: &Par2Shape) -> u64 {
    (u64::from(shape.recovery_blocks) + 1).saturating_mul(shape.slice_bytes)
}

// The names a PAR3 set of `shape` is written under: the index, then each
// volume in order. Volumes hold 1, 2, 4, ... blocks as the PAR2 volumes do;
// both numbers in a name are padded to the widest of their kind. A stem
// that ends in `.par3` is not given a second one, as `par3-rs` does.
pub fn par3_names(stem: &str, shape: &Par2Shape) -> Vec<String> {
    let stem = stem.strip_suffix(".par3").unwrap_or(stem);
    let mut starts = Vec::with_capacity(shape.volumes.len());
    let mut start = 0u64;
    for &count in &shape.volumes {
        starts.push(start);
        start += u64::from(count);
    }
    let start_width = starts.last().map_or(1, |last| last.to_string().len());
    let count_width = shape
        .volumes
        .iter()
        .max()
        .map_or(1, |most| most.to_string().len());
    std::iter::once(format!("{stem}.par3"))
        .chain(starts.iter().zip(&shape.volumes).map(|(start, count)| {
            format!("{stem}.vol{start:0start_width$}+{count:0count_width$}.par3")
        }))
        .collect()
}

// Write the PAR3 set over `files` into staging, recording `empty_files` and
// `empty_dirs` (named as the files are) so a repair makes them too. Returns
// the index first, then the volumes by size. `par3-rs` writes straight to
// the final names, so each is handed to `made` before creation starts.
// Creation cannot be stopped part way; a cancel is seen before and after.
pub fn create_par3(
    files: &[WalkedFile],
    empty_files: &[String],
    empty_dirs: &[String],
    request: &Par3Request<'_>,
    cancel: &PostCancel,
    made: &mut dyn FnMut(&Path),
) -> Result<Vec<StagedFile>, RecoveryError> {
    if files.is_empty() {
        return Err(RecoveryError::NoInputs);
    }
    if cancel.is_cancelled() {
        return Err(RecoveryError::Cancelled);
    }
    let base = par2_base(files);
    let names: Vec<PathBuf> = files
        .iter()
        .map(|file| PathBuf::from(&file.name))
        .chain(empty_files.iter().map(PathBuf::from))
        .collect();
    let directories: Vec<PathBuf> = empty_dirs.iter().map(PathBuf::from).collect();
    let expected = par3_names(request.stem, request.shape);
    let paths: Vec<PathBuf> = expected
        .iter()
        .map(|name| request.staging.join(name))
        .collect();
    for path in &paths {
        made(path);
    }
    let options = par3_rs::create::CreateOptions::default()
        .with_block_size(request.shape.slice_bytes)
        .with_recovery(par3_rs::create::RecoveryAmount::Blocks(u64::from(
            request.shape.recovery_blocks,
        )))
        .with_limits(
            par3_rs::create::CreateLimits::default()
                .with_codec(par3_rs::CodecLimits::new(request.memory_limit)),
        )
        // The names are the job's own in its own staging folder: one a
        // killed run left is replaced.
        .with_overwrite(true);
    let report = par3_rs::create::create(
        &par3_rs::create::InputSpec::new(&base, &names).with_directories(&directories),
        &request.staging.join(request.stem),
        &options,
    )
    .map_err(RecoveryError::Par3)?;
    if report.files_written != paths {
        return Err(RecoveryError::Par3Layout {
            expected,
            found: report
                .files_written
                .iter()
                .map(|path| path.display().to_string())
                .collect(),
        });
    }
    let mut staged = Vec::with_capacity(paths.len());
    for (path, name) in paths.into_iter().zip(expected) {
        if cancel.is_cancelled() {
            return Err(RecoveryError::Cancelled);
        }
        let size = std::fs::metadata(&path)
            .map_err(|source| RecoveryError::Stat {
                path: path.clone(),
                source,
            })?
            .len();
        let blake3 = hash_file(&path).map_err(|source| RecoveryError::Read {
            path: path.clone(),
            source,
        })?;
        staged.push(StagedFile {
            path,
            name,
            size,
            blake3,
        });
    }
    staged[1..].sort_by(|a, b| a.size.cmp(&b.size).then_with(|| a.name.cmp(&b.name)));
    Ok(staged)
}

// The BLAKE3 hash of the file at `path`.
pub(crate) fn hash_file(path: &Path) -> std::io::Result<[u8; 32]> {
    let mut hasher = blake3::Hasher::new();
    hasher.update_reader(std::fs::File::open(path)?)?;
    Ok(*hasher.finalize().as_bytes())
}

// The folder the files' names are relative to: each name has as many parts
// as the file's path has below it.
fn par2_base(files: &[WalkedFile]) -> PathBuf {
    let first = &files[0];
    let depth = first.name.split('/').count();
    first
        .path
        .ancestors()
        .nth(depth)
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf()
}
