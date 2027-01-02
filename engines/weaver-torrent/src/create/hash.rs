// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The hashes of a new torrent. On a volume known to be solid-state, every
//! thread claims the next span of pieces from one cursor, reads it front to
//! back into a buffer of its own and hashes it there. On any other (one
//! that spins, a network share, one whose kind is not known), the check
//! that verifies a torrent's files reads the pieces in order, the torrent's
//! layout loaded with stand-in hashes, and records what each piece hashes
//! to. Both write each piece's hashes straight into the torrent's
//! [`Hashes`].

use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use bytes::Bytes;
use futures::future::{Either, select};
use parking_lot::Mutex;

use super::listing::{Listing, modified_ms};
use super::plan::Plan;
use super::write::{self, Hashes, TorrentMeta};
use super::{CreateError, HashingFault, UnloadableFault};
use crate::clone_to_owned::CloneToOwned;
use crate::core::Id32;
use crate::core::merkle::{self, BLOCK_SIZE};
use crate::core::torrent_metainfo::torrent_from_bytes;
use crate::file_ops::{CHECK_MEMORY, CheckOutcome, FileOps, PieceDigest};
use crate::storage::filesystem::OurFileExt;
use crate::storage::{ReadTurns, TorrentStorage};
use crate::torrent_state::{ManagedTorrentShared, TorrentMetadata};

/// The least a thread claims at once: a contiguous span of whole pieces,
/// read front to back through one handle, so the system reads it ahead.
pub(super) const SPAN: u64 = 8 << 20;

/// How a torrent's files are hashed: on `threads` threads, in turns of the
/// volume the files lie on. `progress` counts the bytes hashed, padding
/// included; `stop` ends the hashing at the next read slice. `hints` is
/// told of the reads to come.
pub struct HashRun<'a> {
    pub threads: usize,
    pub reads: SourceReads,
    pub read_turns: ReadTurns,
    pub progress: &'a AtomicU64,
    pub stop: &'a Stop,
    pub hints: &'a dyn ReadHints,
}

/// How a run reads its files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceReads {
    /// Every thread reads its own span of pieces at once: for a volume
    /// known to be solid-state.
    AtOnce,
    /// One reader, front to back, the hashers beside it: for a volume that
    /// spins, or whose kind is not known.
    InOrder,
}

/// A run's stop. Once set it ends the hashing at its next read slice, and
/// wakes a run that waits for its read turn. Clones are the one stop.
#[derive(Clone, Debug, Default)]
pub struct Stop(Arc<StopState>);

#[derive(Debug, Default)]
struct StopState {
    set: AtomicBool,
    woken: tokio::sync::Notify,
}

impl Stop {
    pub fn new() -> Self {
        Self::default()
    }

    /// Stop the run, and wake it if it waits for its turn.
    pub fn stop(&self) {
        self.0.set.store(true, Ordering::Release);
        self.0.woken.notify_waiters();
    }

    pub fn is_set(&self) -> bool {
        self.0.set.load(Ordering::Acquire)
    }

    /// A turn of `turns`, waited for on this thread; `None` once this is
    /// set, which wakes the wait.
    pub(crate) fn turn_unless<'t>(
        &self,
        turns: &'t tokio::sync::Semaphore,
    ) -> Option<tokio::sync::SemaphorePermit<'t>> {
        let mut stopped = std::pin::pin!(self.0.woken.notified());
        // Waiting from here on: a stop set after the look below wakes it.
        stopped.as_mut().enable();
        if self.is_set() {
            return None;
        }
        if let Ok(turn) = turns.try_acquire() {
            return Some(turn);
        }
        crate::spawn_utils::no_block_on_utp_thread();
        let acquire = std::pin::pin!(turns.acquire());
        match futures::executor::block_on(select(stopped, acquire)) {
            Either::Left(_) => None,
            Either::Right((turn, _)) => turn.ok(),
        }
    }
}

/// How a run reaches the files it reads: how each is opened, and what it
/// tells the system of the reads it is about to make. A hint the system
/// refuses changes nothing; one that is not given changes nothing either.
pub trait ReadHints: Sync {
    /// The listed file at `path`, open to read.
    fn open(&self, path: &Path) -> std::io::Result<File> {
        File::open(path)
    }

    /// `file` is read front to back.
    fn sequential(&self, _file: &File) {}

    /// The `len` bytes of `file` from `offset` are read next.
    fn will_read(&self, _file: &File, _offset: u64, _len: u64) {}
}

/// No hints.
pub struct NoHints;

impl ReadHints for NoHints {}

/// The hashes of `plan` over the files of `listing`. Blocks: call it off
/// the async runtime. A file whose length or modified time is no longer
/// the listing's once all are read is a source that changed.
///
/// On a volume that reads whole pieces the pieces are read in order, as a
/// check reads them, each read in a turn of its own. On any other the run
/// holds one turn of the volume throughout, as a check's caller does: its
/// threads read and hash spans of pieces in any order when it reads
/// [`SourceReads::AtOnce`], and one reader reads them in order otherwise. A stop
/// ends the wait for a turn on either.
pub fn hash(listing: &Listing, plan: &Plan, run: &HashRun<'_>) -> Result<Hashes, CreateError> {
    let hashes = match run.read_turns.whole_pieces() {
        true => in_order(listing, plan, run)?,
        false => {
            let Some(_turn) = run.stop.turn_unless(run.read_turns.semaphore()) else {
                return Err(CreateError::Stopped);
            };
            match run.reads {
                SourceReads::AtOnce => by_workers(listing, plan, run, &|| {})?,
                SourceReads::InOrder => in_order(listing, plan, run)?,
            }
        }
    };
    for file in &listing.files {
        let now = std::fs::metadata(&file.disk).map_err(|e| CreateError::io(&file.disk, e))?;
        let rewritten =
            file.modified_ms.is_some() && modified_ms(now.modified()) != file.modified_ms;
        if now.len() != file.length || rewritten {
            return Err(CreateError::SourceChanged);
        }
    }
    Ok(hashes)
}

/// The hashes a run makes, written into the torrent's [`Hashes`] as each
/// piece is hashed: each piece's SHA-1 at its index, each v2 file's piece
/// roots into its piece layer, or as its root for a file of one piece.
pub(crate) struct MadeHashes {
    made: Mutex<Made>,
    /// The v2 files, by their first piece.
    files: Vec<V2File>,
    piece_length: u64,
    v1: bool,
    v2: bool,
    pieces: u32,
}

struct Made {
    hashes: Hashes,
    /// The pieces whose every hash was written.
    pieces: u32,
}

/// One file of a v2 layout: its pieces, from a piece's start.
#[derive(Clone, Copy)]
struct V2File {
    first: u32,
    pieces: u32,
    entry: usize,
    length: u64,
}

/// A piece hashed: its index, its SHA-1, and the root of its blocks.
pub(crate) type MadePiece = (u32, Option<[u8; 20]>, Option<Id32>);

impl MadeHashes {
    pub(crate) fn new(plan: &Plan) -> Self {
        let (v1, v2) = (plan.format.has_v1(), plan.format.has_v2());
        let piece = u64::from(plan.piece_length);
        let mut hashes = Hashes::default();
        let mut files = Vec::new();
        if v1 {
            hashes.v1 = vec![[0; 20]; plan.pieces as usize];
        }
        if v2 {
            hashes.roots = vec![None; plan.entries.len()];
            hashes.layers = vec![None; plan.entries.len()];
            let mut offset = 0u64;
            for (entry, e) in plan.entries.iter().enumerate() {
                if !e.pad && e.length > 0 {
                    debug_assert!(offset.is_multiple_of(piece), "a v2 file starts a piece");
                    let file = V2File {
                        first: u32::try_from(offset / piece).unwrap_or(u32::MAX),
                        pieces: u32::try_from(e.length.div_ceil(piece)).unwrap_or(u32::MAX),
                        entry,
                        length: e.length,
                    };
                    if file.pieces > 1 {
                        hashes.layers[entry] = Some(vec![Id32::default(); file.pieces as usize]);
                    }
                    files.push(file);
                }
                offset += e.length;
            }
        }
        Self {
            made: Mutex::new(Made { hashes, pieces: 0 }),
            files,
            piece_length: piece,
            v1,
            v2,
            pieces: plan.pieces,
        }
    }

    /// The v2 file `piece` lies in.
    fn file_of(&self, piece: u32) -> Option<&V2File> {
        let at = self.files.partition_point(|f| f.first <= piece);
        let file = self.files.get(at.checked_sub(1)?)?;
        (piece - file.first < file.pieces).then_some(file)
    }

    /// The bytes of `piece` its file's v2 hash covers, and that file's
    /// length; `None` for a torrent without v2 hashes.
    fn share(&self, piece: u32) -> Option<(u64, u64)> {
        let file = self.file_of(piece)?;
        let start = u64::from(piece - file.first) * self.piece_length;
        Some(((file.length - start).min(self.piece_length), file.length))
    }

    /// The hashes of the pieces of `made` written where they belong, under
    /// one lock. A piece counts as made once every hash the torrent carries
    /// was written for it.
    pub(crate) fn record(&self, made: &[MadePiece]) {
        let mut guard = self.made.lock();
        let Made { hashes, pieces } = &mut *guard;
        for &(piece, v1, v2) in made {
            if self.v1 {
                let (Some(v1), Some(slot)) = (v1, hashes.v1.get_mut(piece as usize)) else {
                    continue;
                };
                *slot = v1;
            }
            if self.v2 {
                let (Some(root), Some(file)) = (v2, self.file_of(piece)) else {
                    continue;
                };
                match &mut hashes.layers[file.entry] {
                    Some(layer) => layer[(piece - file.first) as usize] = root,
                    None => hashes.roots[file.entry] = Some(root),
                }
            }
            *pieces += 1;
        }
    }

    /// The torrent's hashes, each file's root taken over its piece layer;
    /// a source that changed when a piece was not made.
    fn into_hashes(self) -> Result<Hashes, CreateError> {
        let Made { mut hashes, pieces } = self.made.into_inner();
        if pieces != self.pieces {
            return Err(CreateError::SourceChanged);
        }
        let blocks_per_piece = self.piece_length / BLOCK_SIZE;
        for file in self.files.iter().filter(|f| f.pieces > 1) {
            if let Some(layer) = &hashes.layers[file.entry] {
                hashes.roots[file.entry] = Some(merkle::layer_root(layer, blocks_per_piece));
            }
        }
        Ok(hashes)
    }
}

/// The hashes of `plan` made by `run.threads` threads, each claiming the
/// next span of pieces, reading it and hashing it itself. `after_step` is
/// called after each read slice is hashed and counted.
pub(super) fn by_workers(
    listing: &Listing,
    plan: &Plan,
    run: &HashRun<'_>,
    after_step: &(dyn Fn() + Sync),
) -> Result<Hashes, CreateError> {
    let made = MadeHashes::new(plan);
    let shape = Shape::new(listing, plan);
    let spans = shape.plan.total.div_ceil(SPAN).max(1);
    let threads = run
        .threads
        .clamp(1, usize::try_from(spans).unwrap_or(usize::MAX));
    let work = Work::new(&shape, &made, run, after_step);
    std::thread::scope(|s| {
        for _ in 1..threads {
            s.spawn(|| work.work());
        }
        work.work();
    });
    let (stopped, failed) = (work.stopped.into_inner(), work.failed.into_inner());
    match made.into_hashes() {
        Ok(hashes) => Ok(hashes),
        Err(_) if stopped => Err(CreateError::Stopped),
        Err(changed) => Err(failed.unwrap_or(changed)),
    }
}

/// Where each entry of a plan lies in the torrent, and how many pieces a
/// thread records at once.
struct Shape<'a> {
    listing: &'a Listing,
    plan: &'a Plan,
    /// Where each entry ends in the torrent.
    ends: Vec<u64>,
    piece: u64,
    pieces: u64,
    /// The pieces a thread records at once: as many as fill a read slice,
    /// at least one.
    run_pieces: u64,
}

impl<'a> Shape<'a> {
    fn new(listing: &'a Listing, plan: &'a Plan) -> Self {
        let piece = u64::from(plan.piece_length);
        let ends = plan
            .entries
            .iter()
            .scan(0u64, |end, e| {
                *end += e.length;
                Some(*end)
            })
            .collect();
        Self {
            listing,
            plan,
            ends,
            piece,
            pieces: u64::from(plan.pieces),
            run_pieces: (CHECK_MEMORY.slice as u64).div_ceil(piece).max(1),
        }
    }

    /// The entry the byte at `at` lies in.
    fn entry_at(&self, at: u64) -> usize {
        self.ends.partition_point(|&e| e <= at)
    }

    /// The end of the span that starts at piece `first`: whole pieces, at
    /// least [`SPAN`] bytes, and never ending inside a file smaller than
    /// that, which goes to its end and its padding's. Where files share
    /// pieces (a v1 torrent) the span stops growing at twice [`SPAN`].
    fn span_end(&self, first: u64) -> u64 {
        let start = first * self.piece;
        let mut last = (start + SPAN)
            .div_ceil(self.piece)
            .max(first + 1)
            .min(self.pieces);
        while last < self.pieces && last * self.piece - start < 2 * SPAN {
            let at = last * self.piece;
            let entry = self.entry_at(at);
            let Some(e) = self.plan.entries.get(entry) else {
                break;
            };
            if e.pad || self.ends[entry] - e.length == at || e.length >= SPAN {
                break;
            }
            let mut end = self.ends[entry];
            if self
                .plan
                .entries
                .get(entry + 1)
                .is_some_and(|next| next.pad)
            {
                end = self.ends[entry + 1];
            }
            last = end.div_ceil(self.piece).min(self.pieces);
        }
        last
    }
}

/// What the threads of one run share.
struct Work<'a, 'r> {
    shape: &'a Shape<'a>,
    made: &'a MadeHashes,
    run: &'a HashRun<'r>,
    /// The first piece no thread claimed yet.
    cursor: AtomicU64,
    /// A thread stopped on the stop flag.
    stopped: AtomicBool,
    /// The first error a thread met; the others claim nothing more.
    failed: Mutex<Option<CreateError>>,
    failing: AtomicBool,
    after_step: &'a (dyn Fn() + Sync),
}

/// Why a thread ended its span early.
enum Halt {
    Stopped,
    /// Another thread failed.
    Failing,
    Failed(CreateError),
}

impl<'a, 'r> Work<'a, 'r> {
    fn new(
        shape: &'a Shape<'a>,
        made: &'a MadeHashes,
        run: &'a HashRun<'r>,
        after_step: &'a (dyn Fn() + Sync),
    ) -> Self {
        Self {
            shape,
            made,
            run,
            cursor: AtomicU64::new(0),
            stopped: AtomicBool::new(false),
            failed: Mutex::new(None),
            failing: AtomicBool::new(false),
            after_step,
        }
    }

    /// The next span no thread claimed.
    fn claim(&self) -> Option<Range<u64>> {
        let mut first = self.cursor.load(Ordering::Relaxed);
        loop {
            if first >= self.shape.pieces {
                return None;
            }
            let last = self.shape.span_end(first);
            match self.cursor.compare_exchange_weak(
                first,
                last,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(first..last),
                Err(now) => first = now,
            }
        }
    }

    /// Whether to end before the next slice: a stop, or another thread's
    /// failure.
    fn halt(&self) -> Option<Halt> {
        if self.failing.load(Ordering::Relaxed) {
            return Some(Halt::Failing);
        }
        self.run.stop.is_set().then_some(Halt::Stopped)
    }

    fn work(&self) {
        let mut worker = Worker::new(self.shape, self.made);
        loop {
            let halted = match self.halt() {
                Some(halt) => Err(halt),
                None => match self.claim() {
                    Some(span) => worker.hash_span(span, self),
                    None => return,
                },
            };
            match halted {
                Ok(()) => {}
                Err(Halt::Stopped) => {
                    self.stopped.store(true, Ordering::Relaxed);
                    return;
                }
                Err(Halt::Failing) => return,
                Err(Halt::Failed(err)) => {
                    self.failed.lock().get_or_insert(err);
                    self.failing.store(true, Ordering::Relaxed);
                    return;
                }
            }
        }
    }
}

/// Padding fed to a piece's SHA-1: never written, so never filled.
static ZEROS: [u8; 64 << 10] = [0; 64 << 10];

/// One thread of a run: its read buffer, the block hashes of the piece it
/// hashes, and the pieces it hashed and has yet to record.
struct Worker<'a> {
    shape: &'a Shape<'a>,
    made: &'a MadeHashes,
    buf: Vec<u8>,
    blocks: Vec<Id32>,
    done: Vec<MadePiece>,
    /// The entry whose file is open, and the file.
    open: Option<(usize, File)>,
}

/// The piece a thread is hashing, and where it ends in the torrent.
struct Piece {
    index: u32,
    end: u64,
    digest: Option<PieceDigest>,
    /// Its v2 file's length.
    file_length: Option<u64>,
}

impl<'a> Worker<'a> {
    fn new(shape: &'a Shape<'a>, made: &'a MadeHashes) -> Self {
        let blocks = match made.v2 {
            true => usize::try_from(shape.piece / BLOCK_SIZE).unwrap_or(0),
            false => 0,
        };
        Self {
            shape,
            made,
            buf: vec![0; CHECK_MEMORY.slice],
            blocks: Vec::with_capacity(blocks),
            done: Vec::with_capacity(usize::try_from(shape.run_pieces).unwrap_or(0)),
            open: None,
        }
    }

    fn start(&mut self, index: u32) -> Piece {
        let shape = self.shape;
        let start = u64::from(index) * shape.piece;
        let share = self.made.share(index);
        let blocks = match share {
            Some(_) => std::mem::take(&mut self.blocks),
            None => Vec::new(),
        };
        Piece {
            index,
            end: (start + shape.piece).min(shape.plan.total),
            digest: Some(PieceDigest::new(
                self.made.v1,
                share.map(|(share, _)| share),
                blocks,
            )),
            file_length: share.map(|(_, length)| length),
        }
    }

    // The piece hashed: its hashes kept, recorded once a slice's worth is
    // kept, and the next piece of the span begun, if any.
    fn finish(&mut self, piece: &mut Piece, last: u32) {
        let Some(digest) = piece.digest.take() else {
            return;
        };
        let (v1, blocks) = digest.finish();
        let v2 = blocks.map(|blocks| {
            let root = piece
                .file_length
                .map(|length| merkle::piece_root(&blocks, length, self.shape.piece));
            self.blocks = blocks;
            root
        });
        self.done.push((piece.index, v1, v2.flatten()));
        if self.done.len() == self.done.capacity() {
            self.record();
        }
        if piece.index + 1 < last {
            *piece = self.start(piece.index + 1);
        }
    }

    fn record(&mut self) {
        self.made.record(&self.done);
        self.done.clear();
    }

    // `data`, the bytes at `*pos`, hashed into the pieces they belong to.
    fn feed(
        &mut self,
        piece: &mut Piece,
        pos: &mut u64,
        mut data: Option<&[u8]>,
        len: u64,
        last: u32,
    ) {
        let mut left = len;
        while left > 0 {
            let take = left.min(piece.end - *pos);
            if let (Some(bytes), Some(digest)) = (data, piece.digest.as_mut()) {
                let (now, rest) = bytes.split_at(usize::try_from(take).unwrap_or(bytes.len()));
                digest.update(now);
                data = Some(rest);
            }
            *pos += take;
            left -= take;
            if *pos == piece.end {
                self.finish(piece, last);
            }
        }
    }

    // The source file of entry `entry`, open.
    fn file(&mut self, entry: usize, work: &Work<'_, '_>) -> Result<&File, CreateError> {
        if self.open.as_ref().is_none_or(|(open, _)| *open != entry) {
            let source = self.shape.plan.entries[entry]
                .source
                .ok_or(CreateError::SourceChanged)?;
            let path = &self.shape.listing.files[source].disk;
            let file = work
                .run
                .hints
                .open(path)
                .map_err(|_| CreateError::SourceChanged)?;
            self.open = Some((entry, file));
        }
        match &self.open {
            Some((_, file)) => Ok(file),
            None => Err(CreateError::SourceChanged),
        }
    }

    /// The pieces of `span` read front to back and hashed, their hashes
    /// recorded, and the bytes counted slice by slice, padding included.
    /// A read that fails means the source changed.
    fn hash_span(&mut self, span: Range<u64>, work: &Work<'_, '_>) -> Result<(), Halt> {
        let shape = self.shape;
        let too_many = || Halt::Failed(CreateError::TooManyPieces { fits: None });
        let (first, last) = (
            u32::try_from(span.start).map_err(|_| too_many())?,
            u32::try_from(span.end).map_err(|_| too_many())?,
        );
        let start = span.start * shape.piece;
        let end = (span.end * shape.piece).min(shape.plan.total);
        self.done.clear();
        let mut piece = self.start(first);
        let mut pos = start;
        let mut entry = shape.entry_at(start);
        while pos < end {
            let entry_end = shape.ends[entry].min(end);
            let length = shape.plan.entries[entry].length;
            if shape.plan.entries[entry].pad {
                // Padding is zeros for SHA-1, and nothing at all for v2.
                while pos < entry_end {
                    let left = entry_end - pos;
                    let zeros = self.made.v1.then(|| {
                        let take =
                            usize::try_from(left).map_or(ZEROS.len(), |left| left.min(ZEROS.len()));
                        &ZEROS[..take]
                    });
                    let len = zeros.map_or(left, |zeros| zeros.len() as u64);
                    self.feed(&mut piece, &mut pos, zeros, len, last);
                    work.run.progress.fetch_add(len, Ordering::Relaxed);
                }
            } else if pos < entry_end {
                let file_start = shape.ends[entry] - length;
                let (from, to) = (pos - file_start, entry_end - file_start);
                let opened = self.open.as_ref().is_none_or(|(open, _)| *open != entry);
                let file = self.file(entry, work).map_err(Halt::Failed)?;
                if opened && length > CHECK_MEMORY.slice as u64 {
                    work.run.hints.sequential(file);
                }
                if to - from > CHECK_MEMORY.slice as u64 {
                    work.run.hints.will_read(file, from, to - from);
                }
                while pos < entry_end {
                    if let Some(halt) = work.halt() {
                        return Err(halt);
                    }
                    let len = usize::try_from(entry_end - pos)
                        .map_or(self.buf.len(), |l| l.min(self.buf.len()));
                    let mut buf = std::mem::take(&mut self.buf);
                    let read = self.file(entry, work).and_then(|file| {
                        file.pread_exact(pos - file_start, &mut buf[..len])
                            .map_err(|_| CreateError::SourceChanged)
                    });
                    if let Err(err) = read {
                        self.buf = buf;
                        return Err(Halt::Failed(err));
                    }
                    self.feed(&mut piece, &mut pos, Some(&buf[..len]), len as u64, last);
                    self.buf = buf;
                    work.run.progress.fetch_add(len as u64, Ordering::Relaxed);
                    (work.after_step)();
                }
            }
            entry += 1;
        }
        self.record();
        Ok(())
    }
}

/// The hashes of `plan` made by the check that verifies a torrent's files,
/// reading the pieces in order.
pub(super) fn in_order(
    listing: &Listing,
    plan: &Plan,
    run: &HashRun<'_>,
) -> Result<Hashes, CreateError> {
    let metadata = stand_in(plan)?;
    let storage = SourceFiles::new(listing, plan, &metadata, run)?;
    let made = MadeHashes::new(plan);
    let outcome = FileOps::making(&metadata, &storage, &made)
        .initial_check_from(run.threads, run.progress, &run.stop.0.set, None)
        .map_err(|e| match run.stop.is_set() {
            // The wait for a turn the stop ended.
            true => CreateError::Stopped,
            false => CreateError::Hashing(HashingFault::Check(e)),
        })?;
    if let CheckOutcome::Paused(_) = outcome {
        return Err(CreateError::Stopped);
    }
    made.into_hashes()
}

/// `plan` loaded as a torrent whose hashes stand in for the ones to make:
/// its pieces, files and padding as a client lays them out.
fn stand_in(plan: &Plan) -> Result<TorrentMetadata, CreateError> {
    let hashes = Hashes {
        v1: match plan.format.has_v1() {
            true => vec![[0; 20]; plan.pieces as usize],
            false => Vec::new(),
        },
        roots: plan
            .entries
            .iter()
            .map(|e| {
                (plan.format.has_v2() && !e.pad && e.length > 0).then_some(Id32::new([0xff; 32]))
            })
            .collect(),
        layers: Vec::new(),
    };
    let meta = TorrentMeta::default();
    let bytes = Bytes::from(write::torrent(plan, &meta, &hashes).0);
    load(&bytes)
}

/// The metadata a session holds for the torrent file `bytes`.
pub(super) fn load(bytes: &Bytes) -> Result<TorrentMetadata, CreateError> {
    let meta = torrent_from_bytes(bytes)
        .map_err(|e| CreateError::Unloadable(UnloadableFault::Metainfo(e)))?
        .clone_to_owned(Some(bytes));
    TorrentMetadata::from_torrent(meta, bytes.clone())
        .map_err(|e| CreateError::Unloadable(UnloadableFault::Metadata(e)))
}

/// The source's files, read in place and never written. One file is open
/// at a time: the check reads them in order on one thread.
struct SourceFiles<'a> {
    /// By the torrent's file index; `None` for padding.
    paths: Vec<Option<PathBuf>>,
    open: Mutex<Option<(usize, Arc<File>)>>,
    turns: ReadTurns,
    hints: &'a dyn ReadHints,
}

impl<'a> SourceFiles<'a> {
    fn new(
        listing: &Listing,
        plan: &Plan,
        metadata: &TorrentMetadata,
        run: &HashRun<'a>,
    ) -> Result<Self, CreateError> {
        let mut files = plan.files();
        let mut paths = Vec::with_capacity(metadata.file_infos.len());
        for info in metadata.file_infos.iter() {
            if info.attrs.padding {
                paths.push(None);
                continue;
            }
            let entry = files
                .next()
                .filter(|e| e.length == info.len)
                .ok_or_else(|| CreateError::Unloadable(UnloadableFault::Layout))?;
            let source = entry
                .source
                .ok_or_else(|| CreateError::Unloadable(UnloadableFault::NoSource))?;
            paths.push(Some(listing.files[source].disk.clone()));
        }
        if files.next().is_some() {
            return Err(CreateError::Unloadable(UnloadableFault::Layout));
        }
        Ok(Self {
            paths,
            open: Mutex::new(None),
            turns: run.read_turns.until(run.stop),
            hints: run.hints,
        })
    }

    fn file(&self, file_id: usize) -> anyhow::Result<Arc<File>> {
        let mut open = self.open.lock();
        if let Some((id, file)) = open.as_ref()
            && *id == file_id
        {
            return Ok(file.clone());
        }
        let path = self
            .paths
            .get(file_id)
            .and_then(Option::as_ref)
            .ok_or_else(|| anyhow::anyhow!(SourceFault::NoFile { file_id }))?;
        let file = Arc::new(self.hints.open(path)?);
        *open = Some((file_id, file.clone()));
        Ok(file)
    }
}

impl TorrentStorage for SourceFiles<'_> {
    fn init(&mut self, _: &ManagedTorrentShared, _: &TorrentMetadata) -> anyhow::Result<()> {
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.file(file_id)?.pread_exact(offset, buf)
    }

    fn pwrite_all(&self, _: usize, _: u64, _: &[u8]) -> anyhow::Result<()> {
        anyhow::bail!(SourceFault::NotWritten)
    }

    fn remove_file(&self, _: usize, _: &Path) -> anyhow::Result<()> {
        anyhow::bail!(SourceFault::NotWritten)
    }

    fn remove_directory_if_empty(&self, _: &Path) -> anyhow::Result<()> {
        anyhow::bail!(SourceFault::NotWritten)
    }

    fn ensure_file_length(&self, _: usize, _: u64) -> anyhow::Result<()> {
        anyhow::bail!(SourceFault::NotWritten)
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        anyhow::bail!(SourceFault::NotHandedOn)
    }

    fn read_turns(&self) -> ReadTurns {
        self.turns.clone()
    }
}

/// What the files a new torrent is made from do not do.
#[derive(Debug, thiserror::Error)]
enum SourceFault {
    #[error("the source of a new torrent is not written")]
    NotWritten,
    #[error("the source of a new torrent is not handed on")]
    NotHandedOn,
    #[error("no file {file_id}")]
    NoFile { file_id: usize },
}

#[cfg(test)]
pub(super) mod probe {
    //! The worker of a run and its spans, for a test to measure them.
    use super::*;

    /// The capacities of a worker's read buffer, block hashes and pieces
    /// to record before and after it hashed every span of `plan`, and the
    /// pieces it records at once.
    pub(in crate::create) fn worker_memory(
        listing: &Listing,
        plan: &Plan,
    ) -> ([usize; 3], [usize; 3], u64) {
        let made = MadeHashes::new(plan);
        let shape = Shape::new(listing, plan);
        let (progress, stop) = (AtomicU64::new(0), Stop::new());
        let run = HashRun {
            threads: 1,
            reads: SourceReads::AtOnce,
            read_turns: ReadTurns::private(),
            progress: &progress,
            stop: &stop,
            hints: &NoHints,
        };
        let work = Work::new(&shape, &made, &run, &|| {});
        let mut worker = Worker::new(&shape, &made);
        let held = |w: &Worker<'_>| [w.buf.capacity(), w.blocks.capacity(), w.done.capacity()];
        let before = held(&worker);
        while let Some(span) = work.claim() {
            assert!(worker.hash_span(span, &work).is_ok());
        }
        (before, held(&worker), shape.run_pieces)
    }

    /// The spans the threads of a run of `plan` claim, as piece ranges.
    pub(in crate::create) fn spans(listing: &Listing, plan: &Plan) -> Vec<Range<u64>> {
        let shape = Shape::new(listing, plan);
        let mut spans = Vec::new();
        let mut first = 0;
        while first < shape.pieces {
            let last = shape.span_end(first);
            spans.push(first..last);
            first = last;
        }
        spans
    }
}
