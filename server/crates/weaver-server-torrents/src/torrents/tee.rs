// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The other sink of a torrent's verified pieces: a graph job over the
// torrent's archive files, which unpacks them as it unpacks a post. Only a
// torrent with a container volume among its files has one; a torrent of
// plain files never reaches the graph.
//
// The job's root members are the torrent's files but padding, in torrent
// order, as a post's are its files; a member's articles
// are its shares of the pieces it lies in, numbered from its first piece.
// A share goes to the job as a decoded article does, from the buffer its
// piece was hashed from: the piece check vouched for it, so it arrives
// intact and placed, and no byte of it is copied or hashed again. A piece
// the job lacks that the torrent already has, after a restart or once a
// seed-mode piece's check passes, is read from the torrent's files and
// handed to it the same way; no byte goes to it that no check passed.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use weaver_graph::holds::Reserve;
use weaver_graph::slots::AskerId;
use weaver_graph::{Listed, VolumeIndex};
use weaver_torrent::storage::HeldRoom;

use super::layout::{PieceLayout, Span};
use super::relocate::MoveError;
use super::service::Signal;
use super::service::fault::Shared;
use crate::jobs::graph_checkpoint::GraphCheckpoint;
use crate::persistence::checkpoint_write::CheckpointControl;
use crate::pipeline::extraction::ExtractionFailure;
use crate::pipeline::graph::checkpoint::{self, checkpoint_job};
use crate::pipeline::graph::engine::{CheckpointFault, Heard, Hears, Outside, Said};
use crate::pipeline::graph::job::restore::RestoreFailure;
use crate::pipeline::graph::job::{GraphError, GraphJob, RootFile, Storage, StorageInUse};
use crate::pipeline::graph::namespace::WriteError;
use crate::pipeline::graph::root::intake::Decoded;
use crate::pipeline::graph::root::phase::RootPhase;
use crate::pipeline::graph::status::{
    Delivery, Failure, Posted, RepairSlots, configured_par2_ignore_extensions, delivery_of,
};
use tokio::sync::mpsc::UnboundedSender;
use weaver_server_base::jobs::ids::JobId;
use weaver_server_base::runtime::panic_trap::JobScope;
use weaver_server_disk::operations::disk::beneath::{self, Holding, Under};
use weaver_server_disk::store::{
    Cause, Disk, DiskError, EntryKind, Location, Result as DiskResult, Stat,
};

#[cfg(test)]
mod outputs_tests;
#[cfg(test)]
mod tests;

// Why unpacking is over for a torrent, which keeps its files.
#[derive(Debug, Clone, thiserror::Error)]
pub(crate) enum UnpackRefusal {
    // A step's write failed.
    #[error("the namespace write path failed")]
    Write,
    // A checkpoint could not read or move what the job holds.
    #[error("{0}")]
    Namespace(Shared<WriteError>),
    // The job's record contradicts itself.
    #[error("the graph job's record is inconsistent")]
    Inconsistent,
    // The database did not take a checkpoint, as its writer said it.
    #[error(
        "Checkpoint could not be persisted: {0}. Unpacking stopped; the torrent's files are kept."
    )]
    Checkpoint(CheckpointFault),
    #[error("could not claim the torrent's unpacking directory: {0}")]
    WorkDir(Shared<std::io::Error>),
    // The job's writer refused what it unpacked.
    #[error("{}", .0.job_failure_reason())]
    Output(ExtractionFailure),
}

impl From<&GraphError> for UnpackRefusal {
    fn from(error: &GraphError) -> Self {
        match error {
            GraphError::Write(_) => Self::Write,
            GraphError::Inconsistent(_) => Self::Inconsistent,
        }
    }
}

// The torrent's files that go to the graph: every one but padding, as a
// post's files all go, once a name says a file is a container volume; none
// otherwise, as for most torrents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    volumes: Vec<Option<VolumeIndex>>,
    // The longest article a share is cut into: no cut, one article per
    // share, unless the torrent writes its pieces block by block, when a
    // share is read back from disk in articles of `READ_BACK_BYTES`. Chosen
    // with the write path at add, and the same at every restart.
    article: u64,
}

// The longest article of a torrent whose pieces are written block by block:
// the most one read-back holds at once when scratch cannot be had.
pub(crate) const READ_BACK_BYTES: u64 = 1 << 20;

impl Plan {
    // The plan of a torrent whose pieces are written block by block when
    // `blocks`: its shares are read back from disk in articles of
    // `READ_BACK_BYTES`.
    pub(crate) fn reading_back(mut self, blocks: bool) -> Self {
        if blocks {
            self.article = READ_BACK_BYTES;
        }
        self
    }

    // Whether its pieces are written block by block, and read back.
    pub(crate) fn reads_back(&self) -> bool {
        self.article != u64::MAX
    }

    // The articles a share of `len` bytes is cut into.
    fn articles(&self, len: u64) -> u32 {
        if self.reads_back() {
            len.div_ceil(self.article) as u32
        } else {
            1
        }
    }

    // The ordinal of the first article of the file's share of `piece`: its
    // piece's place in the file when shares are not cut, else the articles
    // of the file's first share and of each whole piece before this one.
    fn first_ordinal(&self, layout: &PieceLayout, file: usize, piece: u32) -> u32 {
        let first = layout.file_pieces(file).start;
        if !self.reads_back() || piece == first {
            return piece - first;
        }
        let head = layout.share(file, first).map_or(0, |share| share.len());
        self.articles(head) + (piece - first - 1) * self.articles(layout.piece_length())
    }

    // Every article the file is cut into.
    fn ordinals(&self, layout: &PieceLayout, file: usize) -> u32 {
        let pieces = layout.file_pieces(file);
        if !self.reads_back() {
            return pieces.end - pieces.start;
        }
        pieces
            .filter_map(|piece| layout.share(file, piece))
            .map(|share| self.articles(share.len()))
            .sum()
    }

    // The span cut into its articles, each with its ordinal.
    fn cut(&self, layout: &PieceLayout, piece: u32, span: Span) -> Vec<(u32, Span)> {
        let first = self.first_ordinal(layout, span.file, piece);
        if !self.reads_back() {
            return vec![(first, span)];
        }
        let mut cut = Vec::new();
        let mut start = span.range.start;
        let mut ordinal = first;
        while start < span.range.end {
            let end = span.range.end.min(start + self.article);
            cut.push((
                ordinal,
                Span {
                    file: span.file,
                    at: span.at + (start - span.range.start),
                    range: weaver_graph::ByteRange::new(start, end),
                },
            ));
            start = end;
            ordinal += 1;
        }
        cut
    }

    pub fn of(layout: &PieceLayout) -> Option<Self> {
        let names: Vec<&str> = layout.files().map(|file| file.name.as_str()).collect();
        let listed: Vec<Option<Listed>> = layout
            .files()
            .zip(weaver_graph::listed(&names))
            .map(|(file, listed)| (!file.padding).then_some(listed))
            .collect();
        if !listed.contains(&Some(Listed::Container)) {
            return None;
        }
        let mut next = 0;
        let volumes = listed
            .into_iter()
            .map(|listed| {
                listed.is_some().then(|| {
                    next += 1;
                    VolumeIndex(next - 1)
                })
            })
            .collect();
        Some(Self {
            volumes,
            article: u64::MAX,
        })
    }

    // The volume the file is, if it goes to the graph.
    pub fn volume(&self, file: usize) -> Option<VolumeIndex> {
        self.volumes.get(file).copied().flatten()
    }

    // The files that go to the graph, as the job's root lists its members.
    pub(crate) fn root_files(&self, layout: &PieceLayout) -> Vec<RootFile> {
        layout
            .files()
            .enumerate()
            .filter(|(index, _)| self.volume(*index).is_some())
            .map(|(index, file)| {
                let first = layout.file_pieces(index).start;
                RootFile {
                    name: file.name.clone(),
                    articles: layout
                        .file_pieces(index)
                        .filter_map(|piece| {
                            let share = layout.share(index, piece)?;
                            Some((piece, share))
                        })
                        .flat_map(|(piece, share)| {
                            if !self.reads_back() {
                                return vec![(piece - first, share.len() as u32)];
                            }
                            let span = Span {
                                file: index,
                                at: 0,
                                range: share,
                            };
                            self.cut(layout, piece, span)
                                .into_iter()
                                .map(|(ordinal, span)| (ordinal, span.range.len() as u32))
                                .collect()
                        })
                        .collect(),
                }
            })
            .collect()
    }

    // The file's lengths, as the job's extraction budget declares them.
    pub(crate) fn declared(&self, layout: &PieceLayout) -> Vec<u64> {
        layout
            .files()
            .enumerate()
            .filter(|(index, _)| self.volume(*index).is_some())
            .map(|(_, file)| file.length)
            .collect()
    }
}

pub struct Tee {
    job: Mutex<GraphJob>,
    layout: Arc<PieceLayout>,
    plan: Plan,
    // Where the job writes: its own directory, apart from the torrent's.
    work: Location,
    job_id: JobId,
    repairs: Arc<Mutex<RepairSlots>>,
    signal: Arc<Signal>,
    outside: Arc<Outside>,
    limit: usize,
    // What a torrent whose pieces are written block by block reads its
    // shares back with; none for one whose pieces are held whole.
    reading: Option<Reading>,
    // Where the job's checkpoints go, and where the database's word on
    // them, and the wake for one come due, come back.
    db: crate::Database,
    mail: UnboundedSender<Said>,
    // The first step of the job that failed, and why: unpacking is over for
    // the torrent, which keeps its files and seeds on.
    broken: Mutex<Option<UnpackRefusal>>,
    // Why the job's writer refused its output, kept each time the job's
    // lock is let go: what the torrent shows reads it without waiting on
    // the job, which an intake writing to disk may hold.
    refused: Mutex<Option<UnpackRefusal>>,
    // Where the words for the job go, in the order its task takes them.
    words: tokio::sync::mpsc::UnboundedSender<Word>,
    // Counts the words for the job, taken.
    heard: tokio::sync::watch::Sender<u64>,
    // A lend an intake found the repair slots busy for, left to the
    // service's next settle.
    owes_lend: std::sync::atomic::AtomicBool,
    // The torrent is paused on its own: the job takes no slot.
    paused: std::sync::atomic::AtomicBool,
    // The job's runs were stopped for the torrent going away: it takes no
    // share in after, so nothing of it writes in its directory again. Set
    // and read under the job's lock.
    stopped: std::sync::atomic::AtomicBool,
    // The ticket the job took from the disk ledger as it began to wait for
    // room, `NO_TICKET` while it does not wait: the pipeline orders it by
    // this among the jobs it wakes, without the job's lock.
    disk_ticket: std::sync::atomic::AtomicU64,
    // What the job waits for room for, and the folder it waits on, kept as
    // its wait begins: the pipeline says it then, without the job's lock.
    disk_wait: Mutex<Option<DiskWaitOf>>,
    // Counts the checkpoints asked of the job, each before it waits on the
    // job's lock.
    #[cfg(any(test, feature = "test-support"))]
    pub asked: tokio::sync::watch::Sender<u64>,
    // Counts the words on the job's clock, taken.
    #[cfg(any(test, feature = "test-support"))]
    clocked: tokio::sync::watch::Sender<u64>,
}

// A word for a tee's job: what its runs said, with the repair slots it may
// step with, every download paused or resumed, or the torrent paused or
// resumed on its own.
enum Word {
    Said(Said, usize),
    Clock(bool),
    Own(bool),
    // A disk the job waits on had a reading while the job was busy: it is
    // asked for room again on its own task.
    WakeDisk,
    // The job has room again: its runs and repairs go on.
    DiskWoke,
    // Resident room returned: the read-backs waiting for it go again.
    Room,
}

// The job waits for no room.
const NO_TICKET: u64 = u64::MAX;

// What a job waits for room for, and the folder it waits on.
type DiskWaitOf = (crate::pipeline::graph::limits::DiskWait, Location);

// One share of a piece that the job has yet to take.
struct Share {
    span: Span,
    volume: VolumeIndex,
    ordinal: u32,
}

// What a torrent whose pieces are written block by block reads its shares
// back from disk into: first a lease of scratch memory (`weaver_server_disk::scratch`)
// for the piece's shares at once, charged to the disk ledgers every job
// shares, as a decode window is; where scratch refuses, one share at a time
// in resident memory, each charged to the holds' resident budget before it
// is read. Either is held until the job lets the last of its bytes go.
//
// A share the budget has no room for waits, never over it: the piece is
// kept on the bell, and read back again once room returns.
pub(crate) struct Reading {
    pub(crate) scratch: Arc<weaver_server_disk::scratch::Scratch>,
    pub(crate) holds: super::intake::Holds,
    bell: Arc<RoomBell>,
    // The most resident and scratch memory read-backs held at once.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) peaks: Arc<Peaks>,
}

impl Reading {
    pub(crate) fn new(
        scratch: Arc<weaver_server_disk::scratch::Scratch>,
        holds: super::intake::Holds,
    ) -> Self {
        Self {
            scratch,
            holds,
            bell: Arc::default(),
            #[cfg(any(test, feature = "test-support"))]
            peaks: Arc::default(),
        }
    }
}

// Who reads a waiting piece's shares back from its files: the torrent's
// store.
pub(crate) trait ReadsBack: Send + Sync {
    // The piece's shares the tee still waits on, read back again.
    fn read_back_again(&self, piece: u32);
}

// The pieces whose read-back waits for room, and the word that wakes them.
// Room coming back rings it: the tee's own read-back room let go, a scratch
// lease let go, or the torrent's storage giving back a piece's room. A ring
// with nothing waiting costs one atomic load.
#[derive(Default)]
struct RoomBell {
    // Some piece waits.
    owed: std::sync::atomic::AtomicBool,
    waiting: Mutex<std::collections::BTreeSet<u32>>,
    // The job's words, where the wake goes: taken on the job's own task,
    // off whatever let the room go.
    words: std::sync::OnceLock<tokio::sync::mpsc::UnboundedSender<Word>>,
    store: Mutex<Option<std::sync::Weak<dyn ReadsBack>>>,
}

impl RoomBell {
    // The piece waits for room. Room let go before this rang no one, so the
    // caller asks for room once more after it.
    fn wait(&self, piece: u32) {
        self.waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(piece);
        self.owed.store(true, std::sync::atomic::Ordering::Release);
    }

    // `piece` waits no more: room was had on the second ask.
    fn unwait(&self, piece: u32) {
        self.waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&piece);
    }

    fn ring(&self) {
        if self.owed.swap(false, std::sync::atomic::Ordering::AcqRel)
            && let Some(words) = self.words.get()
        {
            let _ = words.send(Word::Room);
        }
    }

    // The pieces waiting, each taken off the bell.
    fn take(&self) -> Vec<u32> {
        std::mem::take(&mut *self.waiting.lock().unwrap_or_else(PoisonError::into_inner))
            .into_iter()
            .collect()
    }

    fn store(&self) -> Option<Arc<dyn ReadsBack>> {
        self.store
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
    }
}

// The part of a job a read-back's scratch file is named for: no graph node
// has this id.
const READ_BACK_OWNER: u32 = u32::MAX;

#[cfg(any(test, feature = "test-support"))]
#[derive(Default, Debug)]
pub(crate) struct Peaks {
    pub(crate) resident: std::sync::atomic::AtomicU64,
    pub(crate) resident_peak: std::sync::atomic::AtomicU64,
    pub(crate) scratch: std::sync::atomic::AtomicU64,
    pub(crate) scratch_peak: std::sync::atomic::AtomicU64,
    // Read-backs that took the smaller reads.
    pub(crate) fallbacks: std::sync::atomic::AtomicU64,
}

#[cfg(any(test, feature = "test-support"))]
impl Peaks {
    fn add(now: &std::sync::atomic::AtomicU64, peak: &std::sync::atomic::AtomicU64, bytes: u64) {
        use std::sync::atomic::Ordering;
        let at = now.fetch_add(bytes, Ordering::AcqRel) + bytes;
        peak.fetch_max(at, Ordering::AcqRel);
    }
}

// Resident room the tee reserved for one read-back, given back to the holds
// when the last holder of it lets go.
struct Resident {
    holds: super::intake::Holds,
    bell: Arc<RoomBell>,
    #[cfg(any(test, feature = "test-support"))]
    peaks: Arc<Peaks>,
}

impl weaver_torrent::storage::GivesRoomBack for Resident {
    fn give_back(&self, bytes: u64) {
        #[cfg(any(test, feature = "test-support"))]
        self.peaks
            .resident
            .fetch_sub(bytes, std::sync::atomic::Ordering::AcqRel);
        self.holds
            .accountant
            .release_resident(self.holds.namespace, bytes);
        self.bell.ring();
    }
}

// A share read into resident memory, with the room charged for it: the room
// goes back when the job lets the bytes go.
struct Charged {
    bytes: Vec<u8>,
    _room: Arc<HeldRoom>,
}

impl AsRef<[u8]> for Charged {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

// A scratch lease with the bytes of a piece's shares, counted while the job
// holds any of them. Let go, it rings the bell once the lease is gone.
struct Leased {
    // Always there until dropped.
    lease: Option<weaver_server_disk::scratch::Lease>,
    bell: Arc<RoomBell>,
    #[cfg(any(test, feature = "test-support"))]
    peaks: Arc<Peaks>,
}

impl AsRef<[u8]> for Leased {
    fn as_ref(&self) -> &[u8] {
        self.lease.as_ref().map_or(&[], AsRef::as_ref)
    }
}

impl Drop for Leased {
    fn drop(&mut self) {
        let lease = self.lease.take();
        #[cfg(any(test, feature = "test-support"))]
        self.peaks.scratch.fetch_sub(
            lease.as_ref().map_or(0, |lease| lease.len() as u64),
            std::sync::atomic::Ordering::AcqRel,
        );
        drop(lease);
        self.bell.ring();
    }
}

// Why a tee's job could not be built again from its checkpoint.
#[derive(Debug, thiserror::Error)]
pub enum Unrestored {
    #[error(transparent)]
    Rows(#[from] crate::pipeline::graph::checkpoint::CheckpointError),
    #[error(transparent)]
    Job(#[from] RestoreFailure),
    #[error(transparent)]
    Storage(#[from] crate::pipeline::graph::leaf::LeafError),
}

impl Unrestored {
    // The rows are not a checkpoint this build makes a job of, found before
    // the rebuild touches a file, or records the rebuild found contradicting
    // themselves, which would fault again on every start
    // (`GraphRestoreError::not_this_builds`).
    pub(crate) fn not_this_builds(&self) -> bool {
        matches!(
            self,
            Self::Rows(_)
                | Self::Job(
                    RestoreFailure::Tree(_)
                        | RestoreFailure::Root(_)
                        | RestoreFailure::Post(_)
                        | RestoreFailure::Step(GraphError::Inconsistent(_))
                )
        )
    }
}

// What a tee is made of: the torrent's job and files, the archive plan,
// the directory its job writes in, and what it is fed from and speaks to.
pub(super) struct Parts {
    pub(super) job_id: JobId,
    pub(super) layout: Arc<PieceLayout>,
    pub(super) plan: Plan,
    pub(super) work: Location,
    pub(super) repairs: Arc<Mutex<RepairSlots>>,
    pub(super) signal: Arc<Signal>,
    pub(super) outside: Arc<Outside>,
    pub(super) limit: usize,
    pub(super) db: crate::Database,
    pub(super) mail: UnboundedSender<Said>,
    pub(super) reading: Option<Reading>,
}

impl Tee {
    // The job `rows` restores over the plan's files, in `work`, joined to
    // the runs' mail before anything it does can start a run. A restore
    // starts none: the runs start at the first step.
    pub(super) fn restore(
        parts: Parts,
        storage: Storage,
        rows: GraphCheckpoint,
    ) -> Result<Arc<Self>, Unrestored> {
        let _job = JobScope::enter(parts.job_id);
        let files = parts.plan.root_files(&parts.layout);
        let mut snapshot = checkpoint::snapshot(&rows)?;
        retry_from_top(&mut snapshot.passwords);
        crate::pipeline::graph::restore::sweep_unnamed(&parts.work, &snapshot, &[])?;
        let job = GraphJob::restore(&snapshot, &files, parts.job_id.0, storage, 0)?.job;
        // The next checkpoint writes only what it changes of these.
        job.pending().written(rows);
        Ok(Self::joined(parts, job))
    }

    // A new job over the plan's files.
    pub(super) fn fresh(parts: Parts, storage: Storage) -> Arc<Self> {
        let _job = JobScope::enter(parts.job_id);
        let files = parts.plan.root_files(&parts.layout);
        let job = GraphJob::admit(parts.job_id.0, &files, storage);
        Self::joined(parts, job)
    }

    fn joined(parts: Parts, job: GraphJob) -> Arc<Self> {
        let (words, heard_words) = tokio::sync::mpsc::unbounded_channel();
        if let Some(reading) = &parts.reading {
            let _ = reading.bell.words.set(words.clone());
        }
        let tee = Arc::new(Self {
            job: Mutex::new(job),
            layout: parts.layout,
            plan: parts.plan,
            work: parts.work,
            job_id: parts.job_id,
            repairs: parts.repairs,
            signal: parts.signal,
            outside: parts.outside,
            limit: parts.limit,
            reading: parts.reading,
            db: parts.db,
            mail: parts.mail,
            broken: Mutex::new(None),
            refused: Mutex::new(None),
            words: words.clone(),
            heard: tokio::sync::watch::Sender::new(0),
            owes_lend: std::sync::atomic::AtomicBool::new(false),
            paused: std::sync::atomic::AtomicBool::new(false),
            stopped: std::sync::atomic::AtomicBool::new(false),
            disk_ticket: std::sync::atomic::AtomicU64::new(NO_TICKET),
            disk_wait: Mutex::new(None),
            #[cfg(any(test, feature = "test-support"))]
            asked: tokio::sync::watch::Sender::new(0),
            #[cfg(any(test, feature = "test-support"))]
            clocked: tokio::sync::watch::Sender::new(0),
        });
        tokio::spawn(hear(Arc::downgrade(&tee), heard_words));
        tee.outside.join(
            parts.job_id.0,
            Arc::new(Hearer {
                mail: words,
                tee: Arc::downgrade(&tee),
            }),
        );
        tee
    }

    // The torrent paused or resumed on its own. Paused, the job takes no
    // slot, as a paused job of the pipeline's takes none, and its
    // extraction deadline does not run while it, or every download, is
    // paused; resumed, its runs start again.
    pub(crate) fn hold_own_clock(&self, paused: bool) {
        self.paused
            .store(paused, std::sync::atomic::Ordering::Release);
        let _ = self.words.send(Word::Own(paused));
    }

    // The slots the job may take of `offered`: none while the torrent is
    // paused on its own, and none once its runs were stopped for the
    // torrent going away, so no run or repair goes out and no work is done
    // in its directory after, whatever word steps it. Read under the job's
    // lock, where a stop sets it.
    fn slots(&self, offered: usize) -> usize {
        if self.paused.load(std::sync::atomic::Ordering::Acquire)
            || self.stopped.load(std::sync::atomic::Ordering::Acquire)
        {
            0
        } else {
            offered
        }
    }

    // One word for the job, taken working for it, with the holds on its
    // clock as they stood: those after it.
    fn take(&self, word: Word, (all, own): (bool, bool)) -> (bool, bool) {
        let _job = JobScope::enter(self.job_id);
        match word {
            Word::Said(said, slots) => {
                self.heard(said, slots);
                (all, own)
            }
            Word::Clock(all) => {
                self.held_clock((all, own));
                (all, own)
            }
            Word::Own(paused) => {
                if own && !paused {
                    let _ = self.resume();
                }
                self.held_clock((all, paused));
                (all, paused)
            }
            Word::WakeDisk => {
                let mut job = self.locked();
                if self.wake_disk_locked(&mut job) {
                    drop(job);
                    self.disk_woke();
                }
                self.heard.send_modify(|heard| *heard += 1);
                (all, own)
            }
            Word::DiskWoke => {
                self.disk_woke();
                self.heard.send_modify(|heard| *heard += 1);
                (all, own)
            }
            Word::Room => {
                self.read_back_waiting();
                (all, own)
            }
        }
    }

    // A disk the job waits on had a reading, asked from the pipeline's
    // loop, which never waits on the job's lock: an intake writing to disk
    // may hold it. Held, the job is asked on its own task instead, and
    // keeps its place among the waiters until then. Woken, its runs go on
    // on its own task.
    fn wake_disk_now(&self) -> bool {
        let job = match self.job.try_lock() {
            Ok(job) => job,
            Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => {
                let _ = self.words.send(Word::WakeDisk);
                return false;
            }
        };
        let mut job = Held { tee: self, job };
        if !self.wake_disk_locked(&mut job) {
            return false;
        }
        drop(job);
        let _ = self.words.send(Word::DiskWoke);
        true
    }

    // Whether the job has room again, as a job of the pipeline's is asked
    // (`GraphJob::wake_disk`): woken, it no longer waits.
    fn wake_disk_locked(&self, job: &mut GraphJob) -> bool {
        if job.disk_held() && !job.wake_disk() {
            return false;
        }
        self.disk_unheld();
        true
    }

    // The job woke from its wait for room: its runs start again and its
    // repairs are lent, as `disk_woke` does for a job of the pipeline's.
    fn disk_woke(&self) {
        if let Err(error) = self.resume() {
            tracing::warn!(job_id = self.job_id.0, error = %error, "a torrent's unpacking step failed");
        }
        self.signal.mark(self.job_id);
    }

    // The job waits for room on a disk after a step, or no longer does. It
    // begins to wait as a job of the pipeline's does, by a ticket from the
    // ledger of the disk, and the pipeline wakes it with its own, in ticket
    // order. One that waits owing nothing, its last write landed, wakes at
    // once, as the pipeline wakes its own.
    fn note_disk(&self, job: &mut GraphJob) {
        if !job.disk_held() {
            self.disk_unheld();
            return;
        }
        if job.disk_idle() && job.wake_disk() {
            self.disk_unheld();
            let _ = self.words.send(Word::DiskWoke);
            return;
        }
        let ticket = job.disk_ticket().unwrap_or(0);
        let was = self
            .disk_ticket
            .swap(ticket, std::sync::atomic::Ordering::AcqRel);
        if was == NO_TICKET {
            // Kept before the pipeline hears the wait begin, which reads it.
            *self.disk_wait_slot() = job.disk_wait();
            self.outside.disk_held(self.job_id.0);
            self.signal.mark(self.job_id);
        }
    }

    fn disk_unheld(&self) {
        let was = self
            .disk_ticket
            .swap(NO_TICKET, std::sync::atomic::Ordering::AcqRel);
        if was != NO_TICKET {
            self.outside.disk_unheld(self.job_id.0);
            *self.disk_wait_slot() = None;
        }
    }

    fn disk_wait_slot(&self) -> std::sync::MutexGuard<'_, Option<DiskWaitOf>> {
        self.disk_wait
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    // The count of the words for the job taken so far, which moves with
    // each one.
    #[cfg(any(test, feature = "test-support"))]
    pub fn taken(&self) -> tokio::sync::watch::Receiver<u64> {
        self.heard.subscribe()
    }

    // The count of the words on the job's clock taken so far.
    #[cfg(any(test, feature = "test-support"))]
    pub fn clocked(&self) -> tokio::sync::watch::Receiver<u64> {
        self.clocked.subscribe()
    }

    // What the job's runs said, or the database said of its checkpoint,
    // taken by the job.
    fn heard(&self, said: Said, slots: usize) {
        if let Heard::CheckpointBlocked {
            control,
            revision,
            fault,
        } = &said.heard
        {
            self.blocked(control, *revision, fault);
        } else if let Heard::CheckpointDue { control } = &said.heard {
            self.due(control);
        } else if let Err(error) = self.step(slots, |job, repairs, limit| {
            job.run_said(said, repairs, limit)
        }) {
            tracing::warn!(job_id = self.job_id.0, error = %error, "a torrent's unpacking step failed");
        }
        self.heard.send_modify(|heard| *heard += 1);
        self.signal.mark(self.job_id);
    }

    // The job's clock held while every download or the torrent itself is
    // paused, and running again once neither is.
    fn held_clock(&self, (all, own): (bool, bool)) {
        self.locked().hold_clock(all || own);
        #[cfg(any(test, feature = "test-support"))]
        self.clocked.send_modify(|clocked| *clocked += 1);
        self.heard.send_modify(|heard| *heard += 1);
    }

    // Unpacking is over for the torrent, for `why`: the job takes nothing
    // more, and the torrent keeps its files.
    pub(crate) fn refuse(&self, why: UnpackRefusal) {
        self.broken
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert(why);
    }

    fn is_broken(&self) -> bool {
        self.broken
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    // Whether the torrent's pieces are written block by block, as chosen
    // with its plan.
    pub(crate) fn writes_blocks(&self) -> bool {
        self.plan.reads_back()
    }

    pub(crate) fn work(&self) -> &Location {
        &self.work
    }

    fn locked(&self) -> Held<'_> {
        Held {
            tee: self,
            job: self.job.lock().unwrap_or_else(PoisonError::into_inner),
        }
    }

    pub fn with<T>(&self, look: impl FnOnce(&mut GraphJob) -> T) -> T {
        look(&mut self.locked())
    }

    // One step of the job under the repair slots every torrent's job
    // shares. The job's own lock is taken first, so a step waiting on its
    // job, which an intake writing to disk may hold, holds no slot every
    // other torrent's step waits on. A slot the step gave back may go to a
    // job that waited for it: that job is marked, and the service lends for
    // it. A step that fails is kept as the job's failure.
    pub fn step<T>(
        &self,
        limit: usize,
        step: impl FnOnce(&mut GraphJob, &mut RepairSlots, usize) -> Result<T, GraphError>,
    ) -> Result<T, GraphError> {
        let _job = JobScope::enter(self.job_id);
        let mut job = self.locked();
        // Under the job's lock: a stop that took it first is seen.
        let limit = self.slots(limit);
        let mut repairs = self.repairs.lock().unwrap_or_else(PoisonError::into_inner);
        let result = step(&mut job, &mut repairs, limit);
        drop(job);
        for woken in repairs.take_woken() {
            self.signal.mark(JobId(woken.0));
        }
        drop(repairs);
        if result.is_ok() {
            self.stepped(&mut self.locked());
        }
        self.kept(result)
    }

    // A step reached the job. Its checkpoint is taken once the write it
    // joins is due, by the bytes taken since the last or their age, or at
    // once while a move waits on a commit, as a job of the pipeline's is,
    // or while one that found an object out for its work is owed: the step
    // that takes the object back takes it, and work goes out again. Until
    // then nothing is read of the job.
    fn stepped(&self, job: &mut GraphJob) {
        if job.pending().control().cancelled() {
            return;
        }
        self.note_disk(job);
        // Its unpacking is over and nothing more comes for it: the job is
        // ready to deliver, and its files move to their names now, each
        // once, as a job of the pipeline's does (`status::drive`).
        if job.phase() == RootPhase::Done && job.moves_waiting() {
            job.deliver_names();
        }
        if job.awaits_commit()
            || job.owes_checkpoint()
            || job.pending().stepped(self.job_id, &self.mail)
        {
            self.checkpointed(job, false);
        }
        // A give-up with volumes left goes on at the job's next turn, as a
        // job of the pipeline's does (`after_graph_result`): the wake is a
        // word on the job's own task, which reads the next volume back.
        if job.ring_give_up() {
            let _ = self.words.send(Word::Said(
                Said {
                    scope: self.job_id.0,
                    node: weaver_graph::NodeId::ROOT,
                    generation: 0,
                    heard: Heard::GivingUp,
                },
                self.limit,
            ));
        }
    }

    // The wake a step armed: the job's checkpoint is due. One of a writer
    // let go since, or of another, takes nothing.
    fn due(&self, control: &CheckpointControl) {
        let mut job = self.locked();
        let own = job.pending().control();
        if own.same(control) && !own.cancelled() {
            self.checkpointed(&mut job, false);
        }
    }

    // Checkpoint the job as it stands, again for as long as a file of its
    // moved: the move is recorded by the next one. The change is queued for
    // the database once its write is due, or at once when `force`.
    fn checkpointed(&self, job: &mut GraphJob, force: bool) {
        let _ = self.checkpoint_locked(job, force);
    }

    // A checkpoint that fails, as a file that could not move, fails the
    // job, as it fails a job of the pipeline's: it is kept as the job's
    // failure.
    fn checkpoint_locked(&self, job: &mut GraphJob, force: bool) -> Result<(), Shared<WriteError>> {
        loop {
            if job.pending().control().cancelled() {
                return Ok(());
            }
            match checkpoint_job(
                job,
                self.job_id,
                &self.db,
                &self.mail,
                Vec::new(),
                None,
                &std::collections::BTreeSet::new(),
                force,
            ) {
                Ok(true) => {}
                Ok(false) => return Ok(()),
                Err(error) => {
                    let error = Shared::from(error);
                    self.refuse(UnpackRefusal::Namespace(error.clone()));
                    self.signal.mark(self.job_id);
                    return Err(error);
                }
            }
        }
    }

    // A failed step's error, kept as the job's failure.
    fn kept<T>(&self, result: Result<T, GraphError>) -> Result<T, GraphError> {
        if let Err(error) = &result {
            self.refuse(error.into());
        }
        result
    }

    // The shares of the piece that go to the job and that it has neither
    // taken nor ruled lost.
    fn unsettled(&self, job: &GraphJob, piece: u32) -> Vec<Share> {
        self.layout
            .spans(piece)
            .into_iter()
            .filter_map(|span| Some((self.plan.volume(span.file)?, span)))
            .flat_map(|(volume, span)| {
                self.plan
                    .cut(&self.layout, piece, span)
                    .into_iter()
                    .filter(move |(ordinal, _)| !job.article_settled(volume, *ordinal))
                    .map(move |(ordinal, span)| Share {
                        span,
                        volume,
                        ordinal,
                    })
            })
            .collect()
    }

    // Whether the job waits on any share of the piece.
    pub(crate) fn wants(&self, piece: u32) -> bool {
        let _job = JobScope::enter(self.job_id);
        !self.is_broken() && !self.unsettled(&self.locked(), piece).is_empty()
    }

    // The piece's shares the job waits on, each a slice of `held`, the
    // whole piece as it was hashed. A share the job already took, before a
    // restart or from a copy of the piece fetched again, is not taken
    // twice. True when it took any. The piece is the torrent's whatever
    // the job makes of it: a job that fails keeps why, for the service.
    //
    // The shares are written and the runs stepped under this job's lock
    // alone, and the lend after takes the repair slots every torrent's job
    // shares only when they are free: held by another torrent's step, the
    // lend is left to the service's next settle, which this marks. One
    // torrent's commit never waits on another's.
    pub fn deliver(&self, piece: u32, held: &Bytes) -> bool {
        self.take_shares(|job| {
            self.unsettled(job, piece)
                .into_iter()
                .map(|share| {
                    let at = share.span.at as usize;
                    let bytes = held.slice(at..at + share.span.range.len() as usize);
                    (share, bytes)
                })
                .collect()
        })
    }

    // The shares `select` picks under the job's lock, each with its bytes,
    // taken by the job; one it settled meanwhile is not taken twice. True
    // when it took any.
    fn take_shares(&self, select: impl FnOnce(&GraphJob) -> Vec<(Share, Bytes)>) -> bool {
        let _job = JobScope::enter(self.job_id);
        if self.is_broken() {
            return false;
        }
        let took = self.kept(self.with(|job| {
            // A share that landed before its torrent went away, taken after
            // the job's runs stopped, would write in a directory being
            // deleted.
            if self.stopped.load(std::sync::atomic::Ordering::Acquire) {
                return Ok(false);
            }
            let mut took = false;
            for (share, bytes) in select(job) {
                if job.article_settled(share.volume, share.ordinal) {
                    continue;
                }
                let len = share.span.range.end - share.span.range.start;
                if job.take_in(self.decoded(&share, bytes), self.slots(self.limit))? {
                    job.pending().delivered(len);
                    took = true;
                }
            }
            if took {
                self.stepped(job);
            }
            Ok(took)
        }));
        match took {
            Ok(true) => self.lend_free().is_ok(),
            Ok(false) | Err(_) => false,
        }
    }

    // The piece's shares the job waits on, of a torrent whose pieces are
    // written block by block, read back from its files by `read` once the
    // piece's hash from disk passed, or at a restart. They are read into
    // one lease of scratch memory for them all when scratch can be had;
    // otherwise one share at a time, each at most `READ_BACK_BYTES`, into
    // resident memory: `room`, the piece's own room, while the job has let
    // the last share in it go, else room reserved from the holds' resident
    // budget first. When the budget has no room, the rest of the piece waits
    // on the bell and is read back again once room returns. Each lease and
    // room is held until the job lets the last byte in it go. True when the
    // job took any share.
    pub(crate) fn read_back(
        &self,
        piece: u32,
        room: Option<HeldRoom>,
        read: impl Fn(usize, u64, &mut [u8]) -> std::io::Result<()>,
    ) -> std::io::Result<bool> {
        let _job = JobScope::enter(self.job_id);
        let Some(reading) = &self.reading else {
            drop(room);
            return self.replay_whole(piece, read);
        };
        if self.is_broken() {
            return Ok(false);
        }
        let shares = self.unsettled(&self.locked(), piece);
        if shares.is_empty() {
            return Ok(false);
        }
        let total: u64 = shares.iter().map(|share| share.span.range.len()).sum();
        if let Ok(mut lease) = reading.scratch.allocate(READ_BACK_OWNER, total as usize) {
            // The lease holds the bytes: the piece's room is not needed.
            drop(room);
            #[cfg(any(test, feature = "test-support"))]
            Peaks::add(
                &reading.peaks.scratch,
                &reading.peaks.scratch_peak,
                lease.len() as u64,
            );
            let mut placed = Vec::with_capacity(shares.len());
            let out = lease.as_mut_slice();
            let mut next = 0;
            for share in &shares {
                let len = share.span.range.len() as usize;
                read(
                    share.span.file,
                    share.span.range.start,
                    &mut out[next..next + len],
                )?;
                placed.push(next..next + len);
                next += len;
            }
            let bytes = Bytes::from_owner(Leased {
                lease: Some(lease),
                bell: Arc::clone(&reading.bell),
                #[cfg(any(test, feature = "test-support"))]
                peaks: Arc::clone(&reading.peaks),
            });
            return Ok(self.take_shares(|_| {
                shares
                    .into_iter()
                    .zip(placed)
                    .map(|(share, at)| (share, bytes.slice(at)))
                    .collect()
            }));
        }
        #[cfg(any(test, feature = "test-support"))]
        reading
            .peaks
            .fallbacks
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let mut room = room.map(Arc::new);
        let mut took = false;
        for share in shares {
            let len = share.span.range.len();
            let charge = match room.take() {
                Some(held) if Arc::strong_count(&held) == 1 && held.bytes() >= len => held,
                held => {
                    // Room the job still reads from is not this share's to
                    // take; what the share asks for is had or waited on.
                    drop(held);
                    match self.reserve_or_wait(reading, piece, len) {
                        Some(granted) => Arc::new(granted),
                        // The rest of the piece's shares wait with it: the
                        // job takes them once room returns.
                        None => return Ok(took),
                    }
                }
            };
            let mut bytes = vec![0; len as usize];
            read(share.span.file, share.span.range.start, &mut bytes)?;
            room = Some(Arc::clone(&charge));
            let bytes = Bytes::from_owner(Charged {
                bytes,
                _room: charge,
            });
            took |= self.take_shares(|_| vec![(share, bytes)]);
        }
        Ok(took)
    }

    // `bytes` of the holds' resident budget, for one share of `piece` read
    // back; when the budget has no room for them, the piece waits on the
    // bell and none is returned. Asked again once it waits, and that last
    // ask, refused, leaves the bell's wake with the budget: room any holder
    // gives back after it rings the bell, another torrent's or a job of any
    // other kind, though this torrent has nothing left in flight to.
    fn reserve_or_wait(&self, reading: &Reading, piece: u32, bytes: u64) -> Option<HeldRoom> {
        if let Some(room) = self.reserve(reading, bytes, false) {
            return Some(room);
        }
        reading.bell.wait(piece);
        let room = self.reserve(reading, bytes, true)?;
        reading.bell.unwait(piece);
        Some(room)
    }

    // `bytes` of the holds' resident budget, or none when it has no room
    // for them: never over it. Refused with `wake`, the budget rings the
    // bell the next time room comes back.
    fn reserve(&self, reading: &Reading, bytes: u64, wake: bool) -> Option<HeldRoom> {
        let holds = &reading.holds;
        let reserve = if wake {
            let key = Arc::as_ptr(&reading.bell) as usize;
            let bell = Arc::downgrade(&reading.bell);
            holds.accountant.reserve_resident_or_wake(
                holds.namespace,
                bytes,
                key,
                Arc::new(move || {
                    if let Some(bell) = bell.upgrade() {
                        bell.ring();
                    }
                }),
            )
        } else {
            holds.accountant.reserve_resident(holds.namespace, bytes)
        };
        match reserve {
            Reserve::Granted => {}
            Reserve::Breached(_) => return None,
        }
        #[cfg(any(test, feature = "test-support"))]
        Peaks::add(&reading.peaks.resident, &reading.peaks.resident_peak, bytes);
        Some(HeldRoom::new(
            bytes,
            Arc::new(Resident {
                holds: holds.clone(),
                bell: Arc::clone(&reading.bell),
                #[cfg(any(test, feature = "test-support"))]
                peaks: Arc::clone(&reading.peaks),
            }),
        ))
    }

    // Room returned to the torrent's budget: a read-back waiting for it
    // goes again, on the job's own task.
    pub(crate) fn room_returned(&self) {
        if let Some(reading) = &self.reading {
            reading.bell.ring();
        }
    }

    // The store that reads the torrent's waiting pieces back again. A piece
    // that began to wait before it was named, as a restart's replay may,
    // goes again now.
    pub(crate) fn reads_back_through(&self, store: std::sync::Weak<dyn ReadsBack>) {
        if let Some(reading) = &self.reading {
            *reading
                .bell
                .store
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(store);
            if self.waits_for_room() {
                reading
                    .bell
                    .owed
                    .store(true, std::sync::atomic::Ordering::Release);
                reading.bell.ring();
            }
        }
    }

    // Each piece waiting for room, read back again: what still finds no
    // room waits again.
    fn read_back_waiting(&self) {
        let Some(reading) = &self.reading else {
            return;
        };
        let Some(store) = reading.bell.store() else {
            return;
        };
        for piece in reading.bell.take() {
            store.read_back_again(piece);
        }
    }

    // Whether any piece's read-back waits for room.
    pub(crate) fn waits_for_room(&self) -> bool {
        self.reading.as_ref().is_some_and(|reading| {
            !reading
                .bell
                .waiting
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        })
    }

    // The piece's shares the job waits on, read from the torrent's files by
    // `read` into one buffer of the piece's length, then taken as a
    // verified piece's are: the one read a restart makes to bring the job
    // back level with the pieces the torrent has. True when it took any. A
    // torrent whose pieces are written block by block reads them back as
    // `read_back` does.
    pub(crate) fn replay(
        &self,
        piece: u32,
        read: impl Fn(usize, u64, &mut [u8]) -> std::io::Result<()>,
    ) -> std::io::Result<bool> {
        if self.reading.is_some() {
            return self.read_back(piece, None, read);
        }
        self.replay_whole(piece, read)
    }

    fn replay_whole(
        &self,
        piece: u32,
        read: impl Fn(usize, u64, &mut [u8]) -> std::io::Result<()>,
    ) -> std::io::Result<bool> {
        let _job = JobScope::enter(self.job_id);
        if self.is_broken() {
            return Ok(false);
        }
        let shares = self.unsettled(&self.locked(), piece);
        if shares.is_empty() {
            return Ok(false);
        }
        let mut bytes = vec![0; self.layout.piece_range(piece).len() as usize];
        for share in &shares {
            let at = share.span.at as usize;
            read(
                share.span.file,
                share.span.range.start,
                &mut bytes[at..at + share.span.range.len() as usize],
            )?;
        }
        Ok(self.deliver(piece, &Bytes::from(bytes)))
    }

    // The share as the job takes an article: `bytes`, its own bytes.
    fn decoded(&self, share: &Share, bytes: Bytes) -> Decoded {
        let length = self
            .layout
            .file(share.span.file)
            .map_or(share.span.range.end, |file| file.length);
        Decoded {
            volume: share.volume,
            ordinal: share.ordinal,
            offset: share.span.range.start,
            bytes,
            intact: true,
            positioned: true,
            length: Some(length),
            declared_end: Some(share.span.range.end),
            segments: Vec::new(),
        }
    }

    // The shares of files the torrent does not want will never come: the
    // job rules them lost, as it does an article no server has, and goes
    // on with what it has.
    pub(crate) fn lose_unwanted(&self, wanted: impl Fn(usize) -> bool) -> Result<(), GraphError> {
        self.step(self.limit, |job, repairs, limit| {
            for file in 0..self.layout.file_count() {
                let Some(volume) = self.plan.volume(file) else {
                    continue;
                };
                if wanted(file) {
                    continue;
                }
                for ordinal in 0..self.plan.ordinals(&self.layout, file) {
                    if !job.article_settled(volume, ordinal) {
                        job.lost(volume, ordinal, repairs, limit)?;
                    }
                }
            }
            Ok(())
        })
    }

    // Start the runs and lend the repairs the job may hold now.
    pub(crate) fn resume(&self) -> Result<(), GraphError> {
        self.step(self.limit, |job, repairs, limit| {
            job.resume_runs(repairs, limit)
        })
    }

    // Lend what the job made due, now if the repair slots are free, or at
    // the next settle.
    fn lend_free(&self) -> Result<(), GraphError> {
        let mut job = self.locked();
        let Ok(mut repairs) = self.repairs.try_lock() else {
            self.owes_lend
                .store(true, std::sync::atomic::Ordering::Release);
            self.signal.mark(self.job_id);
            return Ok(());
        };
        let result = job.lend(&mut repairs, self.slots(self.limit));
        drop(job);
        for woken in repairs.take_woken() {
            self.signal.mark(JobId(woken.0));
        }
        drop(repairs);
        self.kept(result)
    }

    // The lend an intake left to the settle, and a slot handed to the job
    // while it waited, which goes to the repair it could not lend for want
    // of one.
    pub(crate) fn lend_handed(&self) -> Result<(), GraphError> {
        let owed = self
            .owes_lend
            .swap(false, std::sync::atomic::Ordering::AcqRel);
        let handed = self
            .repairs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .handed(AskerId(self.job_id.0));
        if !owed && !handed {
            return Ok(());
        }
        self.step(self.limit, |job, repairs, limit| job.lend(repairs, limit))
    }

    // Why unpacking refused the torrent's output, or failed, if it did.
    pub(crate) fn refusal(&self) -> Option<UnpackRefusal> {
        let refused = self
            .refused
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        refused.or_else(|| {
            self.broken
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        })
    }

    // Done: every share in or ruled lost, everything unpacked, and every
    // file at its name.
    pub fn done(&self) -> bool {
        let job = self.locked();
        job.phase() == RootPhase::Done && !job.moves_waiting()
    }

    // What the job hands over, read as a post's job's delivery is: its
    // root members are the torrent's files that went to it, in torrent
    // order; one counts toward health by the role its name gives it, as a
    // posted file's does, and is lost whole when the torrent does not want
    // it, as no share of it ever comes. No post was given up, as a feed
    // gives one up.
    pub(crate) fn delivery(&self, wanted: impl Fn(usize) -> bool) -> (Delivery, Option<Failure>) {
        let files: Vec<(usize, &str)> = self
            .layout
            .files()
            .enumerate()
            .filter(|(index, _)| self.plan.volume(*index).is_some())
            .map(|(index, file)| (index, file.name.as_str()))
            .collect();
        let ignore = configured_par2_ignore_extensions();
        let job = self.locked();
        delivery_of(
            &job,
            Posted {
                files: files.len() as u32,
                payload: &|member| {
                    files.get(member.0 as usize).is_none_or(|(_, name)| {
                        weaver_model::files::FileRole::from_filename(name).counts_toward_health()
                    })
                },
                lost: &|member| {
                    let (file, name) = files.get(member.0 as usize)?;
                    (!wanted(*file)).then_some(*name)
                },
                ignore: &ignore,
                given_up: None,
            },
        )
    }

    // Checkpoint the job as it stands, its change queued for the database
    // at once when `force`, and otherwise once its write is due.
    pub fn checkpoint(&self, force: bool) -> Result<(), Shared<WriteError>> {
        let _job = JobScope::enter(self.job_id);
        #[cfg(any(test, feature = "test-support"))]
        self.asked.send_modify(|asked| *asked += 1);
        self.checkpoint_locked(&mut self.locked(), force)
    }

    // A stop's checkpoint, its change queued at once, on a thread that may
    // block. Every object of the job out for its work is waited on until
    // it is back first, as the pipeline's stop hears each back before its
    // last checkpoint, so the checkpoint holds what the work came to. The
    // checkpoint is owed meanwhile, so nothing more goes out.
    pub(crate) fn checkpoint_stopped(&self) -> Result<(), Shared<WriteError>> {
        let _job = JobScope::enter(self.job_id);
        #[cfg(any(test, feature = "test-support"))]
        self.asked.send_modify(|asked| *asked += 1);
        let mut heard = self.heard.subscribe();
        loop {
            let mut job = self.locked();
            if !job.working() {
                return self.checkpoint_locked(&mut job, true);
            }
            job.owe_checkpoint();
            drop(job);
            // The word that takes the object back moves the count; the tee
            // holds its sender, so the wait never ends on a closed one.
            let _ = tokio::runtime::Handle::current().block_on(heard.changed());
        }
    }

    // A checkpoint write of the job's that cannot succeed. As a job of the
    // pipeline pauses for one, unpacking ends for it: its checkpoint is let
    // go, so the writes queued behind it, the torrent's own among them, go
    // on, and the torrent keeps its files. A word for an earlier write, or
    // for one already let go, is not this one's.
    fn blocked(&self, control: &CheckpointControl, revision: u64, fault: &CheckpointFault) {
        let own = self.locked().pending().control();
        if !own.same(control) || own.cancelled() || own.revision() != revision {
            return;
        }
        own.cancel();
        self.refuse(UnpackRefusal::Checkpoint(fault.clone()));
    }

    // No checkpoint of the job is written from here on: its rows go.
    pub(crate) fn stop_checkpoints(&self) {
        self.locked().pending().control().cancel();
    }

    // The files the job spends rather than hands over: the archive volumes
    // it consumed and its recovery data. Every handle the job holds is
    // closed first, so what unpacking made can move and its directory go.
    pub(crate) fn spent(&self) -> Result<Vec<Location>, StorageInUse> {
        let _job = JobScope::enter(self.job_id);
        self.locked().release_delivery_files()
    }

    // The job's runs and repairs stopped, and waited on until each has said
    // it ended; after, no share is taken in, no run or repair goes out (no
    // slot, `slots`), and no checkpoint is taken, so no move it would commit
    // runs: nothing of the job's writes in its directory after.
    pub(crate) async fn stop(&self) {
        let mut heard = self.heard.subscribe();
        {
            let mut job = self.locked();
            self.stopped
                .store(true, std::sync::atomic::Ordering::Release);
            job.pending().control().cancel();
            job.stop_runs(self.limit);
        }
        loop {
            let out = self.locked().workers_out();
            if !out || heard.changed().await.is_err() {
                return;
            }
        }
    }

    // The job going away: it hears nothing more, and gives back its repair
    // slot or its place in the queue.
    pub(crate) fn forget(&self) {
        self.outside.leave(self.job_id.0);
        let asker = AskerId(self.job_id.0);
        let ticket = self.locked().forget_slot();
        let mut repairs = self.repairs.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(ticket) = ticket {
            repairs.release(ticket);
        }
        repairs.forget(asker);
        for woken in repairs.take_woken() {
            self.signal.mark(JobId(woken.0));
        }
    }
}

// The tee's job, held: letting it go keeps why its writer refused its
// output, if it did, where the tee reads it without the job.
struct Held<'a> {
    tee: &'a Tee,
    job: MutexGuard<'a, GraphJob>,
}

impl std::ops::Deref for Held<'_> {
    type Target = GraphJob;

    fn deref(&self) -> &GraphJob {
        &self.job
    }
}

impl std::ops::DerefMut for Held<'_> {
    fn deref_mut(&mut self) -> &mut GraphJob {
        &mut self.job
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        if let Some(refusal) = self.job.writer().refusal() {
            self.tee
                .refused
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get_or_insert_with(|| UnpackRefusal::Output(refusal.clone()));
        }
    }
}

// The checkpoint names the candidate each node was offered last by its
// place in the list, and the list may have changed since: each node is
// offered the first candidate again, so it retries the list from the top.
fn retry_from_top(offered: &mut std::collections::BTreeMap<weaver_graph::NodeId, usize>) {
    for index in offered.values_mut() {
        *index = 0;
    }
}

// A tee's job hearing its runs, and the database's word on its checkpoints,
// through the mail the pipeline's jobs speak on. The pipeline hands each
// word over and goes on: the tee's own task takes it, under the job's lock,
// which an intake writing to disk may hold.
struct Hearer {
    mail: tokio::sync::mpsc::UnboundedSender<Word>,
    tee: std::sync::Weak<Tee>,
}

impl Hears for Hearer {
    fn said(&self, said: Said, slots: usize) {
        let _ = self.mail.send(Word::Said(said, slots));
    }

    fn hold_clock(&self, paused: bool) {
        let _ = self.mail.send(Word::Clock(paused));
    }

    fn disk_ticket(&self) -> Option<u64> {
        let tee = self.tee.upgrade()?;
        let ticket = tee.disk_ticket.load(std::sync::atomic::Ordering::Acquire);
        (ticket != NO_TICKET).then_some(ticket)
    }

    // A tee gone waits for nothing.
    fn wake_disk(&self) -> bool {
        self.tee.upgrade().is_none_or(|tee| tee.wake_disk_now())
    }

    fn disk_wait(&self) -> Option<DiskWaitOf> {
        let tee = self.tee.upgrade()?;
        tee.disk_wait_slot().clone()
    }
}

// The tee's task: the words it is handed, in the order they came, each
// taken on a thread that may block, working for the tee's job. The job's
// clock is held while every download is paused or the torrent is paused
// on its own. It ends when the tee leaves the mail.
async fn hear(tee: std::sync::Weak<Tee>, mut words: tokio::sync::mpsc::UnboundedReceiver<Word>) {
    let mut paused = (false, false);
    while let Some(word) = words.recv().await {
        let mut batch = vec![word];
        while let Ok(word) = words.try_recv() {
            batch.push(word);
        }
        let tee = tee.clone();
        let taken = tokio::task::spawn_blocking(move || {
            for word in batch {
                let Some(tee) = tee.upgrade() else {
                    break;
                };
                paused = tee.take(word, paused);
            }
            paused
        })
        .await;
        match taken {
            Ok(held) => paused = held,
            Err(_) => return,
        }
    }
}

// What unpacking made, moved from `work` to the same place under `dir`,
// beside the torrent's files and never over one. The job's own records,
// the files it spent, and its copies of the torrent's `listed` files stay
// behind.
//
// Operator ruling, 2026-11-16 (PR 129 question 10): an unpacked file whose
// name is taken is placed under a numbered name; it is never dropped and
// never replaces the file there. Do not ask again.
//
// So each output goes to the first form of its name
// (`weaver_graph::names::numbered_part`: "movie.mkv", "movie (1).mkv", ...)
// that no other output keeps as its own, that the torrent lists for no file
// of its own, that nothing holds, and that the move itself finds free.
// Only the file's own name is numbered, and a name too long for the
// filesystem gives up the end of its stem. A folder of its path whose name
// something that is not a folder holds is numbered the same way
// ("Extras (1)/a.mkv"), once for every output under it.
//
// A name that is not text is placed under the text it reads as, so the
// row, what the torrent holds and the disk have one and the same name for
// the file, and a removal with its files finds exactly it.
//
// Nothing holds a name for an output ahead of it. The move is the claim:
// `moved` moves a whole file to a name and never replaces what is there
// (`runtime::fs::JobMoves`), so a name another writer took, a
// moment before or long ago, is answered `AlreadyExists`, their file stays
// as it was, and the output goes for the next form at once. An output that
// meets `GOES` names taken between the look and the move stays where
// unpacking made it, and the placing ends short of it.
//
// The torrent's row is written after the moves and only from `names`. A
// stop between the two (a crash, a panic) leaves whole output files beside
// the torrent's on no row: nothing removes them for the torrent, and a
// placing run again after a restart puts its outputs under the next
// numbers beside them. That errs toward never deleting a file the row
// cannot show this torrent placed.
//
// Of `kept`, the names an earlier placing put on the row, one with a file
// at it stays as it is, on disk and on the row; one with no file there is
// in `gone`, for the row to let go of.
pub(crate) struct Placed {
    // The folder each moved from a place under, and the one it moved to a
    // place under.
    from: Location,
    to: Location,
    // Each output this placing moved: where it was under the job's folder,
    // and where it is. In the order of `names`.
    moved: Vec<(Location, Location)>,
    // The place of each, relative to the torrent's folder, as the row keeps
    // it and as the disk holds it.
    pub(crate) names: Vec<String>,
    // The names the row kept that hold no file.
    pub(crate) gone: Vec<String>,
    // The folders an output went in that this placing found there and did
    // not make, relative to the torrent's folder: not the torrent's to
    // remove.
    pub(crate) there: Vec<PathBuf>,
    // Why an output was not placed, when one was not: the first reason.
    pub(crate) failed: Option<MoveError>,
}

// How many names one output may find taken between the look that found
// each free and its move.
pub(crate) const GOES: usize = 8;

// The files unpacking made under the job's folder `work`, relative to it:
// none of the job's own, of the torrent's files (`listed`), or of the
// inputs unpacking spent.
fn unpacked(work: &Location, listed: &HashSet<PathBuf>, spent: &HashSet<Location>) -> Vec<PathBuf> {
    let mut found = Vec::new();
    walk(work, Path::new(""), &mut found);
    found
        .into_iter()
        .filter(|relative| {
            let own = relative.components().next().is_some_and(|first| {
                crate::pipeline::graph::restore::the_jobs(Path::new(first.as_os_str()))
            });
            !own && !listed.contains(relative) && !spent.contains(&work.join(relative))
        })
        .collect()
}

// A file with an unwanted extension that could not be removed.
#[derive(Debug, thiserror::Error)]
#[error("could not remove {name}, which has an unwanted extension: {source}")]
pub struct NotRemoved {
    pub name: String,
    pub source: std::io::Error,
}

// Deletes each file unpacking made that `policy` leaves out of the delivery
// for its unwanted extension, before the rest are placed: the names of the
// ones it deleted, `/`-separated, or why one could not be.
pub(crate) fn remove_unwanted_outputs(
    work: &Location,
    listed: &HashSet<PathBuf>,
    spent: &HashSet<Location>,
    policy: &crate::post_processing::model::PostProcessingSettings,
) -> Result<Vec<String>, NotRemoved> {
    let mut removed = Vec::new();
    let mut holding = Holding::default();
    for relative in unpacked(work, listed, spent) {
        let name = relative.to_string_lossy().replace('\\', "/");
        if !policy.removes(&name) {
            continue;
        }
        if let Err(error) = holding.remove_file(work, &work.join(&relative)) {
            return Err(NotRemoved {
                name,
                source: error.into(),
            });
        }
        removed.push(name);
    }
    Ok(removed)
}

pub(crate) fn place_outputs(
    work: &Location,
    dir: &Location,
    listed: &HashSet<PathBuf>,
    spent: &HashSet<Location>,
    kept: &[String],
    moved: impl Fn(Under<'_>, Under<'_>) -> std::io::Result<()>,
) -> Placed {
    let found = unpacked(work, listed, spent);
    let mut placed = Placed {
        from: work.clone(),
        to: dir.clone(),
        moved: Vec::with_capacity(found.len()),
        names: Vec::with_capacity(found.len()),
        gone: kept
            .iter()
            .filter(|name| entry(&dir.join(name)).is_err())
            .cloned()
            .collect(),
        there: Vec::new(),
        failed: None,
    };
    let mut names = Names::of(dir, listed, &found);
    for relative in found {
        let from = work.join(&relative);
        match names.place((work, &from), &relative, &moved) {
            // The one place an output's name is put on the list the row is
            // written from: a name goes on the row only for a file this
            // placing itself moved there with a never-replacing move. No
            // name is on it for a file looked at, planned, or found there.
            Ok(Some((to, name))) => {
                placed.moved.push((from, to));
                placed.names.push(name);
            }
            // Its file was gone from the job's folder before it could move.
            Ok(None) => {}
            Err(error) => {
                // One that found no free name stays behind alone; any other
                // failure ends the placing where it is.
                let stops = error.source.kind() != std::io::ErrorKind::AlreadyExists;
                placed.failed.get_or_insert(error);
                if stops {
                    break;
                }
            }
        }
    }
    placed.there = names.there;
    placed
}

// A torrent's move of its placed files takes what unpacking placed beside
// them along: each of `outputs`, the names its row keeps under `from`,
// moved under `to` by the rules of `place_outputs`. The name owner is the
// same one (`Names`), and `moved` the same never-replacing move, so an
// output whose name something holds at `to` lands under the next number
// and nothing there is replaced, whatever the move does with the torrent's
// own files. `names` are the names to keep on the row from now on.
//
// A name of the row that holds no regular file under `from` is in `gone`:
// what is there, if anything, is not what the job placed, and it stays
// where it is and leaves the row. A failure ends the move at that output
// (`failed`), for the caller to put back the ones before it.
//
// Only the outputs `only` picks, by where each is, move: the move of a
// torrent's files takes the ones in the way of its own files first and the
// rest after them. Every output's own name is kept for it in either part.
pub(crate) fn move_outputs(
    from: &Location,
    to: &Location,
    listed: &HashSet<PathBuf>,
    outputs: &[String],
    only: impl Fn(&Location) -> bool,
    moved: impl Fn(Under<'_>, Under<'_>) -> std::io::Result<()>,
) -> Placed {
    let found: Vec<PathBuf> = outputs.iter().map(PathBuf::from).collect();
    let mut placed = Placed {
        from: from.clone(),
        to: to.clone(),
        moved: Vec::with_capacity(found.len()),
        names: Vec::with_capacity(found.len()),
        gone: Vec::new(),
        there: Vec::new(),
        failed: None,
    };
    let mut names = Names::of(to, listed, &found);
    for (relative, output) in found.iter().zip(outputs) {
        let source = from.join(relative);
        if !only(&source) {
            continue;
        }
        let file = entry(&source).is_ok_and(|found| found.is_plain_file());
        let at = match file {
            true => names.place((from, &source), relative, &moved),
            false => Ok(None),
        };
        match at {
            Ok(Some((to, name))) => {
                placed.moved.push((source, to));
                placed.names.push(name);
            }
            Ok(None) => placed.gone.push(output.clone()),
            Err(error) => {
                placed.failed = Some(error);
                break;
            }
        }
    }
    placed.there = names.there;
    placed
}

impl Placed {
    // Where each output moved from.
    pub(crate) fn sources(&self) -> impl Iterator<Item = &Location> {
        self.moved.iter().map(|(from, _)| from)
    }

    // Where each output moved to.
    pub(crate) fn targets(&self) -> impl Iterator<Item = &Location> {
        self.moved.iter().map(|(_, to)| to)
    }

    // Every output goes back where it was, each by `moved`, the same
    // never-replacing move, the last placed first. One that will not
    // go back stays where it is, on no row, and is said by its path; of
    // each of those, where it was and its name where it stays are returned.
    // What is where it was is not this placing's.
    pub(crate) fn put_back(
        self,
        moved: impl Fn(Under<'_>, Under<'_>) -> std::io::Result<()>,
    ) -> Vec<(Location, String)> {
        let mut there = Vec::new();
        for ((from, to), name) in self.moved.into_iter().zip(self.names).rev() {
            if let Err(error) = moved((&self.to, &to), (&self.from, &from)) {
                tracing::warn!(path = %to, error = %error, "an unpacked file placed beside its torrent could not be put back; it stays there, on no row");
                there.push((from, name));
            }
        }
        there
    }
}

// The names one torrent's outputs go to under `dir`, as they are placed.
struct Names {
    dir: Location,
    // `dir` with every link in it followed, once it is there.
    root: Option<Location>,
    // The files the torrent lists as its own, there yet or not, by the key
    // of each one's path under `dir`.
    listed: HashSet<String>,
    // By the key of its path under the job's folder: every output's own
    // name and folders, as each takes its own when it is free, and each
    // numbered form tried, so none is tried over a name another output
    // keeps.
    planned: HashSet<String>,
    // Every name an output was placed at in this run, as the row keeps it.
    taken: HashSet<String>,
    // Each folder of an output, by its path under the job's folder: the
    // folder under `dir` its files go in, made by then.
    folders: HashMap<PathBuf, PathBuf>,
    // The folders under `dir` this placing made, and those its outputs go
    // in that it found there, each relative to `dir`.
    made: HashSet<PathBuf>,
    there: Vec<PathBuf>,
}

use super::relocate::key_of;

// What holds a folder's name.
enum Holder {
    Nothing,
    // A folder, or a link to one inside the torrent's folder.
    Folder,
    // Anything else.
    Other,
}

impl Names {
    fn of(dir: &Location, listed: &HashSet<PathBuf>, found: &[PathBuf]) -> Self {
        let mut planned = HashSet::with_capacity(found.len());
        for relative in found {
            // A folder that is in has every folder above it in.
            for path in relative.ancestors() {
                if path.is_empty() || !planned.insert(key_of(path)) {
                    break;
                }
            }
        }
        Self {
            dir: dir.clone(),
            root: None,
            listed: listed.iter().map(|path| key_of(path)).collect(),
            planned,
            taken: HashSet::with_capacity(found.len()),
            folders: HashMap::new(),
            made: HashSet::new(),
            there: Vec::new(),
        }
    }

    // Whether the `n`th form of a name may be tried: `placed`, its path
    // under `dir`, is no file the torrent lists, and `wanted`, its path
    // under the job's folder, is the output's own or a form no other output
    // keeps or tried.
    fn free(&mut self, wanted: &Path, placed: &Path, n: usize) -> bool {
        let key = key_of(wanted);
        let listed = if wanted == placed {
            self.listed.contains(&key)
        } else {
            self.listed.contains(&key_of(placed))
        };
        !listed && (n == 0 || self.planned.insert(key))
    }

    // The output at `from`, `relative` under the job's folder, moved to the
    // first form of its name that is free and that `moved` finds free: its
    // path and its name as the row keeps it. None when its file is gone
    // from the job's folder, which places nothing.
    fn place(
        &mut self,
        (root, from): Under<'_>,
        relative: &Path,
        moved: &impl Fn(Under<'_>, Under<'_>) -> std::io::Result<()>,
    ) -> Result<Option<(Location, String)>, MoveError> {
        if entry(from).is_err() {
            return Ok(None);
        }
        let above = relative.parent().unwrap_or(Path::new(""));
        let folder = self.folder(above)?;
        let leaf = relative
            .file_name()
            .unwrap_or(relative.as_os_str())
            .to_string_lossy();
        let (mut n, mut met) = (0, 0);
        loop {
            let part = weaver_graph::names::numbered_part(&leaf, n, false);
            let placed = folder.join(&part);
            // Every part of it is text, so this is the name on disk.
            let name = placed.to_string_lossy().into_owned();
            let to = self.dir.join(&placed);
            if !self.taken.contains(&name)
                && self.free(&above.join(&part), &placed, n)
                && entry(&to).is_err()
            {
                match moved((root, from), (&self.dir, &to)) {
                    Ok(()) => {
                        self.taken.insert(name.clone());
                        return Ok(Some((to, name)));
                    }
                    // Taken since the look: theirs, and the next form.
                    Err(source) if source.kind() == std::io::ErrorKind::AlreadyExists => {
                        met += 1;
                        if met == GOES {
                            return Err(MoveError {
                                path: from.clone(),
                                source,
                            });
                        }
                    }
                    Err(_) if entry(from).is_err() => return Ok(None),
                    Err(source) => {
                        return Err(MoveError {
                            path: from.clone(),
                            source,
                        });
                    }
                }
            }
            n += 1;
        }
    }

    // The folder under `dir`, relative to it, that the outputs in the
    // folder `wanted` under the job's go in, there by now. Each part of its
    // path is settled once, for every output under it.
    fn folder(&mut self, wanted: &Path) -> Result<PathBuf, MoveError> {
        // The parts of `wanted` not settled yet, the deepest first.
        let mut parts = Vec::new();
        let mut known = wanted;
        let mut placed = loop {
            if let Some(placed) = self.folders.get(known) {
                break placed.clone();
            }
            let (Some(above), Some(part)) = (known.parent(), known.file_name()) else {
                // The torrent's own folder.
                let disk = Disk::local();
                let made = disk
                    .create_dir_all_blocking(&self.dir)
                    .and_then(|()| disk.canonicalize_blocking(&self.dir));
                self.root = Some(made.map_err(|error| MoveError {
                    path: self.dir.clone(),
                    source: error.into(),
                })?);
                self.folders.insert(known.to_path_buf(), PathBuf::new());
                break PathBuf::new();
            };
            parts.push(part);
            known = above;
        };
        let mut wanted = known.to_path_buf();
        for part in parts.into_iter().rev() {
            placed = self.folder_part(&wanted, &placed, &part.to_string_lossy())?;
            wanted.push(part);
            self.folders.insert(wanted.clone(), placed.clone());
        }
        Ok(placed)
    }

    // The first form of the folder `part`, wanted under `wanted` and going
    // under `placed`, that is a folder or can be made one: a name that
    // something not a folder holds is passed over, as a file's is.
    fn folder_part(
        &mut self,
        wanted: &Path,
        placed: &Path,
        part: &str,
    ) -> Result<PathBuf, MoveError> {
        let mut n = 0;
        loop {
            let name = weaver_graph::names::numbered_part(part, n, true);
            let placed = placed.join(&name);
            if self.free(&wanted.join(&name), &placed, n) {
                let path = self.dir.join(&placed);
                match self.held(&path) {
                    Holder::Folder => return Ok(self.found_there(placed)),
                    Holder::Other => {}
                    Holder::Nothing => {
                        match beneath::create_dir(&self.dir, &path).map_err(DiskError::from) {
                            Ok(()) => {
                                self.made.insert(placed.clone());
                                return Ok(placed);
                            }
                            Err(error) if error.cause() == Cause::Exists => {
                                if matches!(self.held(&path), Holder::Folder) {
                                    return Ok(self.found_there(placed));
                                }
                            }
                            Err(error) => {
                                return Err(MoveError {
                                    path,
                                    source: error.into(),
                                });
                            }
                        }
                    }
                }
            }
            n += 1;
        }
    }

    // A folder an output goes in that holds its name already: one this
    // placing did not make was there before it.
    fn found_there(&mut self, placed: PathBuf) -> PathBuf {
        if !self.made.contains(&placed) {
            self.there.push(placed.clone());
        }
        placed
    }

    // What holds the folder name `path`, under the torrent's folder.
    //
    // Operator ruling, 2026-11-16 (PR 129 question 1): nothing is written
    // through a link that points outside the save folder; a link that stays
    // inside it is fine.
    //
    // So a link is a folder only when what it leads to is one inside the
    // torrent's folder. Any other link holds the name as a file does, and
    // the outputs go under the next form of it.
    fn held(&self, path: &Location) -> Holder {
        let Ok(found) = entry(path) else {
            return Holder::Nothing;
        };
        if found.is_folder() {
            return Holder::Folder;
        }
        let disk = Disk::local();
        let inside = found.is_link()
            && disk.canonicalize_blocking(path).is_ok_and(|target| {
                disk.stat_blocking(&target)
                    .is_ok_and(|target| target.is_folder())
                    && self.root.as_ref().is_some_and(|root| target.lies_in(root))
            });
        if inside {
            Holder::Folder
        } else {
            Holder::Other
        }
    }
}

// What is at `path` itself, a link not followed.
fn entry(path: &Location) -> DiskResult<Stat> {
    Disk::local().stat_entry_blocking(path)
}

// Every file under `root`, relative to it.
fn walk(root: &Location, under: &Path, found: &mut Vec<PathBuf>) {
    let Ok(entries) = Disk::local().list_blocking(&root.join(under)) else {
        return;
    };
    for entry in entries.flatten() {
        let relative = under.join(entry.name());
        match entry.kind_blocking() {
            Ok(EntryKind::Folder) => walk(root, &relative, found),
            Ok(EntryKind::File) => found.push(relative),
            Ok(EntryKind::Link | EntryKind::Other) | Err(_) => {}
        }
    }
}
