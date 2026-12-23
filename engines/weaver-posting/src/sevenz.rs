// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The 7z payload worker: it writes the job's archive into staging and posts
// it, as one pipeline worker that owns the archive.
//
// In time: the LZMA2 members are coded first, each straight into staging at
// the place its folder takes after the stored ones, so no coded member is
// held in memory. The archive's length is then known (`predict_size`), and
// the file is opened at it. The stored members are written next, from byte
// 32, each source read once: what is written is also handed to the encoder,
// a whole part at a time, when the buffer has room and the ledger lets the
// part go; a part with no room is posted later from staging. Last the
// folders are recorded, the end header and the start header written, and
// the archive is read once in order for its CRC32 and BLAKE3, shipping
// every part not shipped yet, the first and last articles after the rest.
// A part sent back is read again from staging.
//
// A resumed run takes up from the checkpoint's `ArchiveCheckpoint`: the
// coded members it lists are kept, a member cut short is coded again from
// its start, and the stored members carry on from where the writer stood.
// The archive the checkpoint lists whole is posted as it is when it is still
// in staging.

use std::cell::{Cell, RefCell};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use sevenz_turbo::encoder_options::AesEncoderOptions;
use sevenz_turbo::{
    ArchiveEntry, ArchiveWriter, BlockIv, PlannedEntry, SourceReader, StreamedBlock, stream_block,
};
use weaver_yenc::crc::Crc32;
use weaver_yenc::crc32_combine;

use crate::archive::{
    ArchiveCheckpoint, ArchiveError, InputReader, PlannedArchive, SavedBlock, SavedEntry,
    SavedWriter, cores, input_ends, lzma2_methods, lzma2_plan, open_input, stored_methods,
};
use crate::clock::Clock;
use crate::driver::{Claim, Feed, Gate, PostCheckpoint, PostJobError, WholeFileHashes};
use crate::files::{Cursor, EntryKind, SourceFiles, StagingFiles};
use crate::geometry::FileParts;
use crate::job::{ArchiveProgress, JobError, JobPlan};
use crate::resume::RecoveryFile;
use crate::staging::Staging;
use crate::walk::WalkedFile;

// The archive is the job's first file.
pub(crate) const ARCHIVE: u32 = 0;

// How much of a stored member is read and written at a time.
const STORED_CHUNK: usize = 1 << 20;

// What the worker is given.
pub(crate) struct ArchiveWork<'a, 'f, 's> {
    pub(crate) plan: &'a JobPlan,
    // Where the plan's files are.
    pub(crate) source: &'a dyn SourceFiles,
    pub(crate) archive: &'a PlannedArchive,
    // Where the archive is written.
    pub(crate) files: &'a dyn StagingFiles,
    pub(crate) staging: &'a Mutex<&'s mut Staging<'f>>,
    // The checkpoint the run resumed from.
    pub(crate) prior: Option<&'a PostCheckpoint>,
    // The run saves checkpoints: the archive's progress goes into them, at
    // most once an interval while stored members are written.
    pub(crate) saves: bool,
    pub(crate) interval: Duration,
    pub(crate) progress: Option<ArchiveProgress>,
    // The archive once whole, for the recovery workers.
    pub(crate) written: &'a OnceLock<WalkedFile>,
    // The AES coder, when the archive is encrypted.
    pub(crate) aes: Option<&'a AesEncoderOptions>,
}

fn lock<'g, 's, 'a>(
    staging: &'g Mutex<&'s mut Staging<'a>>,
) -> std::sync::MutexGuard<'g, &'s mut Staging<'a>> {
    staging.lock().unwrap_or_else(PoisonError::into_inner)
}

fn archive_error(error: ArchiveError) -> JobError {
    match error {
        ArchiveError::Cancelled => JobError::Cancelled,
        ArchiveError::InputChanged { name } => JobError::InputChanged { name },
        ArchiveError::Staging(source) => JobError::Staging(source),
        error => JobError::Archive(error),
    }
}

fn seven(error: sevenz_turbo::Error) -> JobError {
    JobError::Archive(ArchiveError::SevenZ(error))
}

fn staging(error: std::io::Error) -> JobError {
    JobError::Staging(error)
}

// A post error, or `None` when the job is stopping.
fn post(error: Option<PostJobError>) -> Result<(), JobError> {
    match error {
        None => Ok(()),
        Some(error) => Err(match error {
            PostJobError::Cancelled => JobError::Cancelled,
            error => JobError::Post(error),
        }),
    }
}

// The entry of a member with bytes.
fn entry_of(file: &WalkedFile) -> ArchiveEntry {
    let mut entry = ArchiveEntry::new_file(&file.name);
    entry.size = file.size;
    entry
}

pub(crate) fn sevenz_payload<'a, C: Clock>(
    feed: &Feed<'_, 'a, C>,
    work: ArchiveWork<'a, '_, '_>,
) -> Result<(), JobError> {
    let plan = work.plan;
    let archive = work.archive;
    let files = work.files;
    let path = PathBuf::from(&archive.name);
    lock(work.staging).made(path.clone());
    let listed = work
        .prior
        .and_then(|prior| prior.staging.iter().find(|file| file.name == archive.name))
        .cloned();
    let kept = listed
        .as_ref()
        .filter(|listed| {
            files
                .look(&path)
                .is_ok_and(|found| found.kind == EntryKind::File && found.len == listed.size)
        })
        .map(|listed| listed.size);
    let built = match kept {
        Some(size) => {
            if !feed.open(ARCHIVE, files, &path, size).map_err(post_open)? {
                return Ok(());
            }
            let parts = parts_of(plan, size)?;
            Built {
                parts,
                teed: vec![false; parts.count() as usize],
            }
        }
        None => match build(feed, &work, &path, listed.is_some())? {
            Some(built) => built,
            None => return Ok(()),
        },
    };
    // The recovery sets are made over the archive once it is whole, and,
    // when the checkpoint lists it, once it hashes as listed.
    let whole = || {
        let _ = work.written.set(WalkedFile {
            path: path.clone(),
            name: archive.name.clone(),
            posted: archive.name.clone(),
            size: built.parts.file_size(),
            modified: crate::walk::FileTime { secs: 0, nanos: 0 },
        });
        feed.raise(Gate::PayloadInputs);
    };
    if listed.is_none() {
        whole();
    }
    let Some(hashes) = walk(feed, files, &path, &built, listed.as_ref(), &whole)? else {
        return Ok(());
    };
    // The archive is whole and listed: a resumed run posts it as it is, and
    // needs nothing of how it was written.
    feed.archive_saved(None);
    feed.read_done(ARCHIVE, hashes);
    feed.written(u64::MAX);
    feed.post();
    Ok(())
}

fn post_open(error: PostJobError) -> JobError {
    match error {
        PostJobError::Cancelled => JobError::Cancelled,
        PostJobError::SizeChanged { name, .. } => JobError::InputChanged { name },
        error => JobError::Post(error),
    }
}

fn parts_of(plan: &JobPlan, size: u64) -> Result<FileParts, JobError> {
    FileParts::new(size, plan.settings.article_bytes).map_err(|source| {
        JobError::Post(PostJobError::Geometry {
            name: plan
                .archive
                .as_ref()
                .map(|archive| archive.name.clone())
                .unwrap_or_default(),
            source,
        })
    })
}

// The archive as written: its parts, and those shipped while it was.
struct Built {
    parts: FileParts,
    teed: Vec<bool>,
}

// The members in the archive's order: the stored ones, then the coded ones,
// each by its index in the plan.
struct Members {
    stored: Vec<usize>,
    coded: Vec<usize>,
}

impl Members {
    fn of(archive: &PlannedArchive) -> Self {
        let (stored, coded) = (0..archive.stored.len()).partition(|&index| archive.stored[index]);
        Self { stored, coded }
    }
}

// Whether `saved` describes the archive file of `len` bytes, for `plan`'s
// members: its coded members in order, each at its size, and a writer over
// the stored ones.
fn usable(saved: &ArchiveCheckpoint, len: u64, plan: &JobPlan, members: &Members) -> bool {
    let archive = plan.archive.as_ref().expect("a 7z job plans an archive");
    let same = |entry: &SavedEntry, index: usize| {
        let file = &plan.files[index];
        entry.name == file.name && entry.size == file.size && entry.has_stream && !entry.directory
    };
    if saved.streamed.len() > members.coded.len()
        || !saved
            .streamed
            .iter()
            .zip(&members.coded)
            .all(|((_, entry), &index)| same(entry, index))
    {
        return false;
    }
    let Some(coded_end) = saved
        .streamed
        .iter()
        .try_fold(archive.coded_at, |at, (block, _)| {
            at.checked_add(block.packed_len)
        })
    else {
        return false;
    };
    let Some(total) = saved.total else {
        return saved.writer.is_none() && len >= coded_end;
    };
    let Some(writer) = &saved.writer else {
        return saved.streamed.len() == members.coded.len() && len == total;
    };
    let done = writer.entries.len();
    saved.streamed.len() == members.coded.len()
        && len == total
        && done <= members.stored.len()
        && writer
            .entries
            .iter()
            .zip(&members.stored)
            .all(|(entry, &index)| same(entry, index))
        && writer.open.as_ref().is_none_or(|open| {
            members.stored.get(done).is_some_and(|&index| {
                same(&open.entry, index) && open.plaintext_len <= plan.files[index].size
            })
        })
}

// Write the archive into staging: from where the checkpoint the run resumed
// from stood, unless the checkpoint lists the archive whole (`listed`):
// then it is written from its start and nothing of it is shipped before it
// is found to hash as listed. None when the job stopped first.
fn build<'a, C: Clock>(
    feed: &Feed<'_, 'a, C>,
    work: &ArchiveWork<'a, '_, '_>,
    path: &Path,
    listed: bool,
) -> Result<Option<Built>, JobError> {
    let plan = work.plan;
    let archive = work.archive;
    let members = Members::of(archive);
    let cancel = feed.cancel();
    let handle = work.files.open_to_write(path).map_err(staging)?;
    let mut file = Cursor::new(Arc::clone(&handle));
    let len = handle.entry().map_err(staging)?.len;
    let mut saved = match work.prior.and_then(|prior| prior.archive.as_ref()) {
        Some(saved) if !listed && usable(saved, len, plan, &members) => saved.clone(),
        _ => {
            handle.set_len(0).map_err(staging)?;
            ArchiveCheckpoint::default()
        }
    };

    // The LZMA2 members, each into its place after the stored ones.
    let mut at = saved
        .streamed
        .iter()
        .fold(archive.coded_at, |at, (block, _)| at + block.packed_len);
    for (offset, &index) in members.coded.iter().enumerate().skip(saved.streamed.len()) {
        if feed.halted() {
            return Ok(None);
        }
        let member = &plan.files[index];
        // A member cut short is coded again from its start.
        handle.set_len(at).map_err(staging)?;
        file.seek(SeekFrom::Start(at)).map_err(staging)?;
        let methods = Arc::new(lzma2_methods(lzma2_plan(member.size, cores()), work.aes));
        let mut reader = InputReader::new(work.source, member, cancel);
        let iv = BlockIv::Seeded {
            seed: archive.iv_seed,
            index: (members.stored.len() + offset) as u64,
        };
        let streamed = stream_block(
            methods,
            vec![entry_of(member)],
            vec![SourceReader::new(&mut reader)],
            iv,
            &mut file,
        );
        let block = match streamed {
            Ok(block) => block,
            Err(error) => {
                return Err(archive_error(
                    reader.failure.take().unwrap_or(ArchiveError::SevenZ(error)),
                ));
            }
        };
        let (record, entries) = block.into_parts();
        at += record.packed_len();
        saved.streamed.push((
            SavedBlock::of(&record),
            SavedEntry::of(entries.first().expect("one entry per coded member")),
        ));
        if work.saves {
            handle.sync_data().map_err(staging)?;
            feed.archive_saved(Some(saved.clone()));
        }
        if let Some(progress) = &work.progress {
            progress(index);
        }
    }
    let blocks: Vec<StreamedBlock> = saved.streamed_blocks().map_err(seven)?;
    let stored_entries: Vec<ArchiveEntry> = members
        .stored
        .iter()
        .map(|&index| entry_of(&plan.files[index]))
        .collect();
    let empties: Vec<ArchiveEntry> = plan
        .empty_files
        .iter()
        .map(|name| ArchiveEntry::new_file(name))
        .chain(
            plan.empty_dirs
                .iter()
                .map(|name| ArchiveEntry::new_directory(name)),
        )
        .collect();

    // The writer over the stored members, from the start or where it stood.
    let teed = RefCell::new(Vec::new());
    let failed: RefCell<Option<PostJobError>> = RefCell::new(None);
    let stopped = Cell::new(false);
    let shipping: Rc<RefCell<Option<TeeParts<'_>>>> = Rc::new(RefCell::new(None));
    let tee = Tee {
        file: Cursor::new(Arc::clone(&handle)),
        pos: 0,
        parts: Rc::clone(&shipping),
    };
    let configure = |writer: &mut ArchiveWriter<Tee<'_>>| {
        writer.set_content_methods(stored_methods(work.aes));
        writer.set_store_header(true);
        // Encrypted, the end header is too, so the names are hidden.
        writer.set_encrypt_header(work.aes.is_some());
        writer.set_aes_iv_seed(Some(archive.iv_seed));
    };
    let (mut writer, open) = match saved.writer.take() {
        Some(writer_saved) => {
            let open = writer_saved.open.as_ref().map(|open| open.plaintext_len);
            let done = writer_saved.entries.len();
            let checkpoint = writer_saved.checkpoint(archive.iv_seed).map_err(seven)?;
            let mut writer =
                ArchiveWriter::resume(tee, stored_methods(work.aes), checkpoint).map_err(seven)?;
            configure(&mut writer);
            saved.writer = Some(writer_saved);
            (writer, (done, open))
        }
        None => {
            let mut writer = ArchiveWriter::new(tee).map_err(seven)?;
            configure(&mut writer);
            (writer, (0, None))
        }
    };
    let total = match saved.total {
        Some(total) => total,
        None => {
            let planned: Vec<PlannedEntry<'_>> = stored_entries
                .iter()
                .map(PlannedEntry::Stored)
                .chain(blocks.iter().map(PlannedEntry::Block))
                .chain(empties.iter().map(PlannedEntry::Unstreamed))
                .collect();
            let total = writer.predict_size(&planned).map_err(seven)?.total_len();
            saved.total = Some(total);
            total
        }
    };
    handle.set_len(total).map_err(staging)?;
    if work.saves {
        handle.sync_data().map_err(staging)?;
        feed.archive_saved(Some(saved.clone()));
    }
    if !feed
        .open(ARCHIVE, work.files, path, total)
        .map_err(post_open)?
    {
        return Ok(None);
    }
    let parts = parts_of(plan, total)?;

    // The stored members, each source read once, its parts shipped as they
    // are written when the buffer has room.
    *teed.borrow_mut() = vec![false; parts.count() as usize];
    #[cfg(test)]
    let no_room = tests::no_room(&work.files.path(path));
    #[cfg(not(test))]
    let no_room = false;
    let (teed_ref, failed_ref, stopped_ref) = (&teed, &failed, &stopped);
    let ship = move |part: u32, raw: &[u8]| -> bool {
        match feed.claim(ARCHIVE, part, false) {
            None => {
                stopped_ref.set(true);
                false
            }
            Some(Claim::Ship(post_of)) if !no_room => {
                match feed.ship_part(post_of, parts, raw, None, false) {
                    Ok(true) => {
                        teed_ref.borrow_mut()[part as usize] = true;
                        true
                    }
                    Ok(false) => true,
                    Err(None) => {
                        stopped_ref.set(true);
                        false
                    }
                    Err(Some(error)) => {
                        failed_ref.borrow_mut().get_or_insert(error);
                        false
                    }
                }
            }
            Some(_) => true,
        }
    };
    if !listed {
        *shipping.borrow_mut() = Some(TeeParts {
            parts,
            end: archive.coded_at,
            buf: Vec::with_capacity(usize::try_from(parts.article_bytes()).unwrap_or(0)),
            part: None,
            ship: Box::new(ship),
        });
    }
    let mut chunk = vec![0u8; STORED_CHUNK];
    let mut last_save = feed.now();
    // The writer's records go into the next checkpoint at most once an
    // interval, the bytes they cover on disk first.
    let mut save_writer =
        |writer: &ArchiveWriter<Tee<'_>>, saved: &mut ArchiveCheckpoint| -> Result<(), JobError> {
            if work.saves && feed.now() >= last_save.saturating_add(work.interval) {
                last_save = feed.now();
                handle.sync_data().map_err(staging)?;
                saved.writer = Some(SavedWriter::of(&writer.checkpoint().map_err(seven)?));
                feed.archive_saved(Some(saved.clone()));
            }
            Ok(())
        };
    let (done, open) = open;
    for (offset, &index) in members.stored.iter().enumerate().skip(done) {
        let member = &plan.files[index];
        let from = if offset == done { open.unwrap_or(0) } else { 0 };
        if offset != done || open.is_none() {
            writer.start_stored_entry(entry_of(member)).map_err(seven)?;
        }
        let source = open_input(work.source, member).map_err(archive_error)?;
        #[cfg(test)]
        crate::driver::read_log::read(&work.source.base().join(&member.path), from);
        let mut left = member.size - from;
        while left > 0 {
            if cancel.is_cancelled() {
                return Err(JobError::Cancelled);
            }
            if let Some(error) = failed.borrow_mut().take() {
                return Err(JobError::Post(error));
            }
            if stopped.get() {
                return Ok(None);
            }
            let take = usize::try_from(left)
                .unwrap_or(usize::MAX)
                .min(STORED_CHUNK);
            source
                .read_exact_at(member.size - left, &mut chunk[..take])
                .map_err(|source| read_error(member, source))?;
            writer.write_stored(&chunk[..take]).map_err(seven)?;
            left -= take as u64;
            save_writer(&writer, &mut saved)?;
            #[cfg(test)]
            tests::after_chunk(&work.files.path(path));
        }
        input_ends(member, &*source).map_err(archive_error)?;
        writer.finish_stored_entry().map_err(seven)?;
        save_writer(&writer, &mut saved)?;
        if let Some(progress) = &work.progress {
            progress(index);
        }
    }
    if let Some(error) = failed.borrow_mut().take() {
        return Err(JobError::Post(error));
    }
    if stopped.get() || feed.halted() {
        return Ok(None);
    }
    *shipping.borrow_mut() = None;
    for block in blocks {
        writer.push_streamed_block(block).map_err(seven)?;
    }
    for entry in empties {
        writer
            .push_archive_entry::<&[u8]>(entry, None)
            .map_err(seven)?;
    }
    writer.finish().map_err(staging)?;
    handle.sync_data().map_err(staging)?;
    let found = handle.entry().map_err(staging)?.len;
    if found != total {
        return Err(seven(sevenz_turbo::Error::Other(
            format!("the archive is {found} bytes, not the {total} predicted").into(),
        )));
    }
    let teed = teed.take();
    #[cfg(test)]
    tests::teed(
        &work.files.path(path),
        teed.iter().filter(|teed| **teed).count(),
    );
    Ok(Some(Built { parts, teed }))
}

fn read_error(member: &WalkedFile, source: std::io::Error) -> JobError {
    if source.kind() == std::io::ErrorKind::UnexpectedEof {
        JobError::InputChanged {
            name: member.name.clone(),
        }
    } else {
        archive_error(ArchiveError::Read {
            name: member.name.clone(),
            source,
        })
    }
}

// Read the archive once, in order, for its hashes, and ship every part not
// shipped yet; the first and last articles go after the others. An archive
// the checkpoint lists whole must hash as it lists it before any of it is
// shipped. None when the job stopped first.
fn walk<C: Clock>(
    feed: &Feed<'_, '_, C>,
    files: &dyn StagingFiles,
    path: &Path,
    built: &Built,
    listed: Option<&RecoveryFile>,
    verified: &dyn Fn(),
) -> Result<Option<WholeFileHashes>, JobError> {
    let parts = built.parts;
    let count = parts.count();
    let file = files.open(path).map_err(staging)?;
    let mut raw = Vec::with_capacity(usize::try_from(parts.article_bytes()).unwrap_or(0));
    let read = |raw: &mut Vec<u8>, part: u32| -> Result<(), JobError> {
        let range = parts.range(part);
        #[cfg(test)]
        crate::driver::read_log::read(&files.path(path), range.start);
        raw.clear();
        raw.resize((range.end - range.start) as usize, 0);
        file.read_exact_at(range.start, raw).map_err(staging)
    };
    let mut crc: Option<u32> = None;
    let mut blake3 = blake3::Hasher::new();
    let mut hash = |raw: &[u8]| {
        let mut part = Crc32::new();
        part.update(raw);
        let next = part.finalize();
        crc = Some(match crc {
            Some(before) => crc32_combine(before, next, raw.len() as u64),
            None => next,
        });
        blake3.update(raw);
    };
    // Ship (or measure) one part, waiting for the ledger and the buffer.
    let send = |raw: &[u8], part: u32, file_crc32: Option<u32>| -> Result<bool, JobError> {
        match feed.claim(ARCHIVE, part, true) {
            None => Ok(false),
            Some(Claim::Ship(post_of)) => {
                match feed.ship_part(post_of, parts, raw, file_crc32, true) {
                    Ok(_) => Ok(true),
                    Err(error) => post(error).map(|()| false),
                }
            }
            Some(Claim::Skip(post_of)) => match feed.measure_part(post_of, parts, raw) {
                Ok(()) => Ok(true),
                Err(error) => post(error).map(|()| false),
            },
            Some(Claim::NotYet) => Ok(false),
        }
    };
    let middle = 1..count.saturating_sub(1);
    let ship_middle = listed.is_none();
    for part in 0..count {
        read(&mut raw, part)?;
        hash(&raw);
        if ship_middle
            && middle.contains(&part)
            && !built.teed[part as usize]
            && !send(&raw, part, None)?
        {
            return Ok(None);
        }
    }
    let hashes = WholeFileHashes {
        crc32: crc.unwrap_or(0),
        blake3: *blake3.finalize().as_bytes(),
    };
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_owned();
    if let Some(listed) = listed {
        if listed.blake3 != hashes.blake3 || listed.size != parts.file_size() {
            return Err(JobError::ArchiveChanged { name });
        }
        verified();
        for part in middle.clone() {
            read(&mut raw, part)?;
            if !send(&raw, part, None)? {
                return Ok(None);
            }
        }
    }
    feed.staged(vec![RecoveryFile {
        name,
        size: parts.file_size(),
        blake3: hashes.blake3,
        par2_blake3_pin: None,
    }]);
    // The last article carries the archive's CRC32; a one-part archive's
    // first article is its last.
    let only = (count == 1).then_some(hashes.crc32);
    read(&mut raw, 0)?;
    if !send(&raw, 0, only)? {
        return Ok(None);
    }
    if count > 1 {
        read(&mut raw, count - 1)?;
        if !send(&raw, count - 1, Some(hashes.crc32))? {
            return Ok(None);
        }
    }
    Ok(Some(hashes))
}

// The archive file as the writer sees it. While stored members are written,
// each whole part that falls before the first LZMA2 folder, but the first
// and the last, is handed to `ship` as soon as its last byte is written.
struct Tee<'t> {
    file: Cursor,
    pos: u64,
    parts: Rc<RefCell<Option<TeeParts<'t>>>>,
}

// Ships one whole part; false once nothing more is to be shipped.
type ShipPart<'t> = Box<dyn FnMut(u32, &[u8]) -> bool + 't>;

struct TeeParts<'t> {
    parts: FileParts,
    // No part ending past it is shipped here.
    end: u64,
    buf: Vec<u8>,
    // The part being gathered, from its first byte.
    part: Option<u32>,
    ship: ShipPart<'t>,
}

impl TeeParts<'_> {
    fn take(&mut self, mut pos: u64, mut bytes: &[u8]) -> bool {
        let count = self.parts.count();
        while !bytes.is_empty() && pos < self.end {
            let part = match self.part {
                Some(part) => part,
                None => {
                    let part = u32::try_from(pos / self.parts.article_bytes()).unwrap_or(u32::MAX);
                    if part >= count {
                        return true;
                    }
                    let range = self.parts.range(part);
                    if pos == range.start && part != 0 && part + 1 < count && range.end <= self.end
                    {
                        self.buf.clear();
                        self.part = Some(part);
                        part
                    } else {
                        let skip = usize::try_from(range.end - pos)
                            .unwrap_or(usize::MAX)
                            .min(bytes.len());
                        pos += skip as u64;
                        bytes = &bytes[skip..];
                        continue;
                    }
                }
            };
            let range = self.parts.range(part);
            let take = usize::try_from(range.end - pos)
                .unwrap_or(usize::MAX)
                .min(bytes.len());
            self.buf.extend_from_slice(&bytes[..take]);
            pos += take as u64;
            bytes = &bytes[take..];
            if pos == range.end {
                self.part = None;
                if !(self.ship)(part, &self.buf) {
                    return false;
                }
            }
        }
        true
    }
}

impl Write for Tee<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let written = self.file.write(buf)?;
        let mut shipping = self.parts.borrow_mut();
        if let Some(parts) = shipping.as_mut()
            && !parts.take(self.pos, &buf[..written])
        {
            *shipping = None;
        }
        drop(shipping);
        self.pos += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

impl Seek for Tee<'_> {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        let pos = self.file.seek(to)?;
        if pos != self.pos {
            // A part is gathered only from bytes written in a row.
            if let Some(parts) = self.parts.borrow_mut().as_mut() {
                parts.part = None;
            }
            self.pos = pos;
        }
        Ok(pos)
    }
}

#[cfg(test)]
pub(crate) mod tests;
