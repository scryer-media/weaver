// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Envelopes: the bytes of a bound member that belong to no member of the
// object that owns it, such as headers and the padding between members.
// They are the inverse map's small remainder. The archive itself is never
// written, so these are kept, per node and envelope, as the bytes pass, in
// a file of their own under the directory finalize never delivers, and a
// read of the posted volume puts them back between the members' bytes.
//
// An engine places every byte of its volumes in the envelope numbered as the
// volume, so for an engine the envelopes are its volumes, whole or still
// growing. That is why a node's envelopes sit on a shelf behind one lock and
// one condition: the pipeline writes, closes and cancels, and the engine's
// run, on a thread of its own, waits on the same shelf for what it reads.

pub mod durable;

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use weaver_server_disk::operations::disk::volume::LoopSite;
use weaver_server_disk::store::{Disk, DiskFile, Location};

use weaver_graph::{ByteRange, Coverage, Marks, NodeId, Placement, Provenance, VolumeIndex};

use super::leaf::{FileId, Leaf, LeafError};

#[derive(Debug)]
pub struct Envelopes {
    working_dir: Location,
    // The writer of the working directory's volume, when the job's files
    // are written through one.
    to: Option<Arc<weaver_server_disk::operations::disk::writer::Submitter>>,
    given: Given,
    shelves: BTreeMap<NodeId, Arc<Shelf>>,
    // The nodes whose kept envelopes changed, under the generation of the
    // latest change: every way to change what a checkpoint says of them
    // marks the node.
    marks: Marks<NodeId>,
    // The nodes whose shelf was made since the writer last forgot what the
    // tree dropped: one made for a node already buried is forgotten then.
    made: BTreeSet<NodeId>,
    // Shared with every shelf: whether the job asks to hear of the next
    // run to begin waiting on one.
    watch: Arc<Watch>,
    // Rung as a run begins to wait on any of the job's shelves.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    blocked: Arc<tokio::sync::Notify>,
}

// One node's envelopes, shared with the run that reads them.
#[derive(Debug)]
pub struct Shelf {
    dir: Location,
    to: Option<Arc<weaver_server_disk::operations::disk::writer::Submitter>>,
    given: Given,
    node: NodeId,
    state: Mutex<Shelved>,
    changed: Condvar,
    readers: Mutex<Vec<Weak<ReadFiles>>>,
    watch: Arc<Watch>,
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    blocked: Arc<tokio::sync::Notify>,
}

// A job that waits on nothing but runs still reading asks to hear of the
// next one to begin waiting on its shelf: that run says so once, on the
// mail the job's root notices go by, and the flag is down again. A run
// records its wait under the shelf's lock before it reads the flag, and the
// job raises the flag before it reads the shelves under the same lock, so
// one of the two always sees the other.
#[derive(Debug, Default)]
pub struct Watch {
    raised: std::sync::atomic::AtomicBool,
    tell: std::sync::OnceLock<(tokio::sync::mpsc::UnboundedSender<super::engine::Said>, u64)>,
    // The gate turns that asked and the notices sent, for a test to count.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    asks: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    told: std::sync::atomic::AtomicU64,
}

impl Watch {
    // Ask to hear of the next run to begin waiting, through `tell`, for
    // the job `scope`, or ask no longer.
    pub fn ask(
        &self,
        asked: bool,
        tell: impl FnOnce() -> (tokio::sync::mpsc::UnboundedSender<super::engine::Said>, u64),
    ) {
        if asked {
            self.tell.get_or_init(tell);
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            self.asks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        self.raised
            .store(asked, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn asks(&self) -> u64 {
        self.asks.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn told(&self) -> u64 {
        self.told.load(std::sync::atomic::Ordering::SeqCst)
    }

    // A run began to wait on the shelf of `node`: one load while nobody
    // asks, and the one notice when the job did.
    fn began_to_wait(&self, node: NodeId, generation: u64) {
        use std::sync::atomic::Ordering::SeqCst;
        if !self.raised.load(SeqCst) || !self.raised.swap(false, SeqCst) {
            return;
        }
        let Some((tell, scope)) = self.tell.get() else {
            return;
        };
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        self.told.fetch_add(1, SeqCst);
        let _ = tell.send(super::engine::Said {
            scope: *scope,
            node,
            generation,
            heard: super::engine::Heard::Blocked,
        });
    }
}

// What a run reads its envelopes with, which a drain reaches.
//
// Lock order: `disk`, then `files`, then the shelf's state lock. `files` is
// never held across a disk call, so a drain, which takes `files` alone, is
// never held behind a read that hangs; `disk` keeps the run's reads one at a
// time, as they were when they were made under `files`, and nothing that
// drains takes it.
#[derive(Debug, Default)]
pub(crate) struct ReadFiles {
    files: Mutex<RunFiles>,
    pub(crate) disk: Mutex<()>,
    // Raised when the run is stopped or drained: a wait for a read turn
    // hears it and ends.
    pub(crate) stop: weaver_server_disk::operations::disk::reader::TurnStop,
    // A test's hold on the next read inside its disk call: the read says it
    // entered, and returns once the test lets it.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub hang: Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
}

impl ReadFiles {
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn hang_next_read(&self) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered_tx, entered) = std::sync::mpsc::channel();
        let (go, go_rx) = std::sync::mpsc::channel();
        *self.hang.lock().unwrap_or_else(PoisonError::into_inner) = Some((entered_tx, go_rx));
        (entered, go)
    }

    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(crate) fn in_read(&self) {
        let hang = self
            .hang
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some((entered, go)) = hang {
            entered.send(()).unwrap();
            go.recv().unwrap();
        }
    }

    pub(crate) fn lock(&self) -> std::sync::LockResult<MutexGuard<'_, RunFiles>> {
        self.files.lock()
    }

    pub(crate) fn try_lock(&self) -> std::sync::TryLockResult<MutexGuard<'_, RunFiles>> {
        self.files.try_lock()
    }
}

// A run's open envelope files, and the read turn it holds on their volume
// (`Reading`): under one lock, which a read takes already, so a read in a
// turn held costs nothing more. A drain lets both go. A read in flight holds
// its own handle to the file and its turn, so the drain does not wait for it
// and the turn is not handed on before the read ends.
#[derive(Debug, Default)]
pub(crate) struct RunFiles {
    pub(crate) open: BTreeMap<u32, Arc<DiskFile>>,
    pub(crate) reading: weaver_server_disk::operations::disk::reader::Reading,
}

#[derive(Debug, Default)]
pub struct Shelved {
    pub kept: BTreeMap<u32, Kept>,
    // The volumes bound to the object, by index, and whether any more can
    // join. An index orders them; a gap is not a volume.
    pub volumes: BTreeSet<u32>,
    pub complete: bool,
    // A member beside the volumes has yet to decide its owner, so a volume
    // may still join past the last one bound.
    pub deciding: bool,
    // Which run may read. Moving it on stops the one reading: a repair
    // behind what it read, or the node going away.
    pub(crate) generation: u64,
    // How many times repaired bytes, or a clean copy mending damage, landed
    // behind what a run read: what a candidate key failed on before is
    // gone, so the job tries its candidates again (`Passwords::rewind`).
    // A password offer's restart does not move it.
    pub(crate) repaired: u64,
    // How many times the shelf woke its waiters, and the count a run last
    // began to wait at: a run waits for good while the two agree.
    pub(crate) woken: u64,
    pub(crate) waits_since: Option<u64>,
}

#[derive(Debug)]
pub struct Kept {
    leaf: Leaf,
    pub coverage: Coverage,
    // The length, once its member closed, and whether nothing more will
    // come at all, not even a repair: what is missing then is lost.
    pub closed: Option<u64>,
    // The length its member declared, known before it closes: where a run
    // that reads a set from its tail finds the tail while the volume grows.
    pub sized: Option<u64>,
    // The length the volume last closed at, kept across a reopen: a run
    // that read past the volume built on it until it closes at another.
    pub(crate) closed_at: Option<u64>,
    pub settled: bool,
    // Its object holds it at a place a byte still owed may move it from
    // (`Engine::placed`): the run reads none of it until the place settles.
    pub(crate) open: bool,
    // How far the run has read, which a repair behind it invalidates.
    pub reached: u64,
    // The first byte a read of the run found lost, nothing more coming for
    // it: the run ends on it, and a repair that brings it starts it over.
    pub lost_at: Option<u64>,
    // The closed length the run read, a dependency even before any payload
    // byte of this volume was read. Only another closed length breaks it.
    pub length_read: Option<u64>,
}

// Bytes read out of the file `file`, the first of them at `offset` of the
// volume, going down again: where they land at that same offset of an
// envelope whose file is that very file, they are already there.
#[derive(Clone, Copy, Debug)]
pub struct InPlace {
    pub file: FileId,
    pub offset: u64,
}

// The file an envelope is kept in: its name, how many bytes it holds, and
// whether it is on disk.
#[derive(Debug)]
pub(crate) struct KeptFile {
    pub(crate) name: String,
    pub(crate) covered: u64,
    pub(crate) on_disk: bool,
}

impl Kept {
    // An envelope with nothing kept yet, in `leaf`'s file.
    fn in_file(leaf: Leaf) -> Self {
        Self {
            leaf,
            coverage: Coverage::new(),
            closed: None,
            sized: None,
            closed_at: None,
            settled: false,
            open: false,
            reached: 0,
            lost_at: None,
            length_read: None,
        }
    }

    pub(crate) fn location(&self) -> &Location {
        self.leaf.location()
    }

    // Everything submitted for the envelope's file so far, when it is
    // written through a volume's writer.
    pub(crate) fn settled(&self) -> Option<weaver_server_disk::operations::disk::writer::Barrier> {
        self.leaf.settled()
    }

    pub(crate) fn into_leaf(self) -> Leaf {
        self.leaf
    }
}

impl Envelopes {
    pub fn new(working_dir: Location) -> Self {
        Self {
            working_dir,
            to: None,
            given: Given::default(),
            shelves: BTreeMap::new(),
            marks: Marks::default(),
            made: BTreeSet::new(),
            watch: Arc::default(),
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            blocked: Arc::default(),
        }
    }

    // What the job asks through to hear of a run beginning to wait.
    pub fn watch(&self) -> &Watch {
        &self.watch
    }

    // What rings as a run begins to wait on one of the shelves.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn blocked(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.blocked)
    }

    // Envelopes made from here on are written through `to`. Set before
    // anything is kept.
    pub fn write_through(
        &mut self,
        to: Option<Arc<weaver_server_disk::operations::disk::writer::Submitter>>,
    ) {
        debug_assert!(self.shelves.is_empty());
        self.to = to;
    }

    // The names the job's new files were given while their making may
    // still be queued.
    pub(crate) fn given(&self) -> &Given {
        &self.given
    }

    // The run reading the node's shelf starts over over the same bytes, and
    // the node is marked as changed. A node with no shelf has no run.
    pub fn restart(&mut self, node: NodeId) {
        if let Some(shelf) = self.shelves.get(&node) {
            shelf.restart();
            self.marks.mark(node);
        }
    }

    // The node's shelf, made empty the first time it is asked for.
    pub fn shelf(&mut self, node: NodeId) -> Arc<Shelf> {
        let dir = &self.working_dir;
        let to = &self.to;
        let given = &self.given;
        let watch = &self.watch;
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        let blocked = &self.blocked;
        let made = &mut self.made;
        Arc::clone(self.shelves.entry(node).or_insert_with(|| {
            made.insert(node);
            Arc::new(Shelf {
                dir: dir.clone(),
                to: to.clone(),
                given: given.clone(),
                node,
                state: Mutex::default(),
                changed: Condvar::new(),
                readers: Mutex::default(),
                watch: Arc::clone(watch),
                #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                blocked: Arc::clone(blocked),
            })
        }))
    }

    // Keep the envelope pieces among `placements`, which the object at
    // `node` gave for the volume range that `bytes` is: pieces in volume
    // order, so each one's bytes are the next run of `bytes`. Bytes
    // `in_place` says were read from a file, kept at their own volume
    // offset in an envelope whose file is that file, are already there.
    pub fn capture(
        &mut self,
        node: NodeId,
        placements: &[Placement],
        bytes: &[u8],
        provenance: Provenance,
        in_place: Option<InPlace>,
    ) -> Result<(), LeafError> {
        let mut cursor = 0usize;
        for placement in placements {
            let len = usize::try_from(placement.len()).expect("a piece fits the address space");
            let Some(end) = cursor.checked_add(len).filter(|&end| end <= bytes.len()) else {
                return Ok(());
            };
            if let Placement::Envelope { envelope, range } = placement {
                let file = in_place
                    .filter(|read| read.offset.checked_add(cursor as u64) == Some(range.start))
                    .map(|read| read.file);
                self.keep_from(
                    node,
                    *envelope,
                    range.start,
                    &bytes[cursor..end],
                    provenance,
                    file,
                )?;
            }
            cursor = end;
        }
        Ok(())
    }

    // Keep `bytes` at `offset` of an envelope, replacing what they overlap:
    // a repaired header replaces the damaged one. A repair, or a clean copy
    // mending damage, behind what a run already read stops that run, since
    // its output used superseded input. A further clean copy of clean bytes
    // never reaches here: the first copy stands.
    pub fn keep(
        &mut self,
        node: NodeId,
        envelope: u32,
        offset: u64,
        bytes: &[u8],
        provenance: Provenance,
    ) -> Result<(), LeafError> {
        self.keep_from(node, envelope, offset, bytes, provenance, None)
    }

    // As `keep`, for bytes read at `offset` of the file `from`, when they
    // were: in an envelope whose file is that very file now, asked at this
    // write, they are already there, so they are kept as if written and
    // nothing is written. A second name never made, an empty file made in
    // its place, or a file replaced since is another file, and is written.
    fn keep_from(
        &mut self,
        node: NodeId,
        envelope: u32,
        offset: u64,
        bytes: &[u8],
        provenance: Provenance,
        from: Option<FileId>,
    ) -> Result<(), LeafError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let shelf = self.shelf(node);
        let range = ByteRange::at(offset, bytes.len() as u64);
        self.marks.mark(node);
        shelf.update(|state| {
            let kept = shelf.kept(state, envelope)?;
            let mends = provenance.is_verified() && kept.coverage.damaged(range);
            if from.is_some()
                && !writes_over()
                && same_file(kept.leaf.file_id(LoopSite::Capture), from)
            {
                kept.leaf.wrote_in_place(offset, range.len(), false);
            } else {
                kept.leaf
                    .write(LoopSite::Capture, offset, bytes, None, false)?;
            }
            kept.coverage.write(range, provenance);
            // A run that found these bytes lost ended on them: they let it
            // read on only by starting over, as a repair behind it does.
            let ended_on = kept.lost_at.is_some_and(|at| range.contains(at));
            if (provenance == Provenance::Repaired || mends)
                && (range.start < kept.reached || ended_on)
            {
                state.generation += 1;
                state.repaired += 1;
            }
            Ok(())
        })
    }

    // Append the bytes of `range` of an envelope to `into`, or nothing and
    // `false` when any of them were never kept.
    // `site` is where the read is made from.
    pub fn read(
        &self,
        site: LoopSite,
        node: NodeId,
        envelope: u32,
        range: ByteRange,
        into: &mut Vec<u8>,
    ) -> bool {
        match self.shelves.get(&node) {
            Some(shelf) => shelf.read(site, envelope, range, into),
            None => range.is_empty(),
        }
    }

    // Whether every byte of `range` of an envelope was kept, from the
    // record alone.
    pub fn keeps(&self, node: NodeId, envelope: u32, range: ByteRange) -> bool {
        match self.shelves.get(&node) {
            Some(shelf) => shelf.keeps(envelope, range),
            None => range.is_empty(),
        }
    }

    // Every node with a shelf, in node order.
    pub(crate) fn nodes(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.shelves.keys().copied()
    }

    pub(crate) fn has_shelf(&self, node: NodeId) -> bool {
        self.shelves.contains_key(&node)
    }

    // The nodes whose shelf was made since the list was last cleared.
    pub(crate) fn made(&self) -> &BTreeSet<NodeId> {
        &self.made
    }

    pub(crate) fn clear_made(&mut self) {
        self.made.clear();
    }

    // The node's shelf, if anything was ever kept on it.
    pub fn shelf_of(&self, node: NodeId) -> Option<Arc<Shelf>> {
        self.shelves.get(&node).map(Arc::clone)
    }

    // The file an envelope sits in, relative to the working directory, and
    // how many bytes it keeps there.
    pub(crate) fn kept_file(&self, node: NodeId, envelope: u32) -> Option<KeptFile> {
        let shelf = self.shelves.get(&node)?;
        let state = shelf.lock();
        state.kept.get(&envelope).map(|kept| KeptFile {
            name: kept.leaf.name().to_owned(),
            covered: kept.coverage.bytes_covered(),
            on_disk: kept.leaf.on_disk(),
        })
    }

    // The envelope's file is about to be written by another leaf: its handle
    // is given back first, as a share lets one handle at a time write a file.
    pub(crate) fn hand_over(&self, node: NodeId, envelope: u32) {
        if let Some(shelf) = self.shelves.get(&node)
            && let Some(kept) = shelf.lock().kept.get_mut(&envelope)
        {
            kept.leaf.release_handle();
        }
    }

    // The envelope starts in `name`, a file that already holds its bytes at
    // their own offsets, or none when `on_disk` says it was never made:
    // nothing is cleared, and what is kept in it is written over the same
    // bytes. False when the envelope started already.
    pub fn start_in(&mut self, node: NodeId, envelope: u32, name: &str, on_disk: bool) -> bool {
        self.start_after(node, envelope, name, on_disk, 0)
    }

    // As `start_in`, for a file that the operation numbered `made`, already
    // submitted to the working directory's writer, puts at `name`: whoever
    // reads the envelope's file waits through that one.
    pub(crate) fn start_after(
        &mut self,
        node: NodeId,
        envelope: u32,
        name: &str,
        on_disk: bool,
        made: u64,
    ) -> bool {
        let shelf = self.shelf(node);
        let started = shelf.update(|state| match state.kept.entry(envelope) {
            Entry::Occupied(_) => false,
            Entry::Vacant(free) => {
                free.insert(Kept::in_file(Leaf::handed(
                    &shelf.dir,
                    name,
                    on_disk,
                    shelf.to.as_ref(),
                    made,
                )));
                true
            }
        });
        if started {
            self.marks.mark(node);
        }
        started
    }

    // An envelope the object at `node` gave back with its volume leaves the
    // shelf, file and all: the file, at the volume's own offsets, is what
    // the object kept of the volume. Nothing is read or copied.
    pub fn take(&mut self, node: NodeId, envelope: u32) -> Option<Kept> {
        let shelf = self.shelves.get(&node)?;
        let kept = shelf.update(|state| {
            // Removing a volume changes the order already-read input used.
            // The run barrier also retracts its acknowledged derived output.
            let read_after = state.kept.range(envelope..).any(|(index, kept)| {
                kept.reached > 0 || (*index == envelope && kept.length_read.is_some())
            });
            let kept = state.kept.remove(&envelope)?;
            if read_after {
                state.generation += 1;
            }
            Some(kept)
        })?;
        self.marks.mark(node);
        Some(kept)
    }

    // Change the node's shelf as `change` says it did, which marks the node
    // when it did and wakes whoever waits on it.
    pub(crate) fn update_if<E>(
        &mut self,
        node: NodeId,
        change: impl FnOnce(&Shelf, &mut Shelved) -> Result<bool, E>,
    ) -> Result<(), E> {
        let shelf = self.shelf(node);
        let mut changed = false;
        let result = shelf.update_if(|state| {
            let result = change(&shelf, state);
            changed = !matches!(result, Ok(false));
            result
        });
        if changed {
            self.marks.mark(node);
        }
        result
    }

    // End storage access before completion unlinks consumed volumes or
    // moves outputs. Keep the facts for reporting, but invalidate readers
    // and drain their handles before returning storage to completion.
    pub fn release_handles(&mut self) {
        for shelf in self.shelves.values() {
            shelf.update(|state| {
                state.generation += 1;
                for kept in state.kept.values_mut() {
                    kept.leaf.release_handle();
                }
            });
            shelf.release_readers();
        }
    }

    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn open_files(&self) -> Vec<Location> {
        self.shelves
            .values()
            .flat_map(|shelf| {
                shelf
                    .lock()
                    .kept
                    .values()
                    .filter(|kept| kept.leaf.is_open())
                    .map(|kept| kept.leaf.location().clone())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    // The node is gone, and its envelopes with it. A run still reading them
    // is stopped first. Their files are returned, not removed: the last
    // checkpoint the database holds may still name them.
    pub fn forget(&mut self, node: NodeId) -> Vec<Leaf> {
        let Some(shelf) = self.shelves.remove(&node) else {
            return Vec::new();
        };
        self.marks.mark(node);
        let kept = shelf.update(|state| {
            state.generation += 1;
            std::mem::take(&mut state.kept)
        });
        shelf.release_readers();
        kept.into_values().map(|kept| kept.leaf).collect()
    }
}

// A job that goes away stops every run reading its envelopes, so no thread
// waits on a shelf nothing will write again.
impl Drop for Envelopes {
    fn drop(&mut self) {
        self.release_handles();
    }
}

// Whether two looks found one file. Storage that cannot tell its files apart
// says nothing, and what is not known to be the same file is another.
pub fn same_file(one: Option<FileId>, other: Option<FileId>) -> bool {
    one.zip(other).is_some_and(|(one, other)| one == other)
}

// Whether this thread writes bytes over themselves, as it did before an
// envelope knew they were there, for a test to compare the two.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub mod in_place {
    thread_local! {
        pub static WRITES_OVER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
fn writes_over() -> bool {
    in_place::WRITES_OVER.get()
}

#[cfg(not(any(test, feature = "pipeline-test-fixtures")))]
fn writes_over() -> bool {
    false
}

// The shelves this thread locked, by node, for a test to read back.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
thread_local! {
    pub static LOCKED: std::cell::RefCell<Vec<NodeId>> =
        const { std::cell::RefCell::new(Vec::new()) };
    // The most bytes one read of a kept envelope asked for on this thread.
    pub static READ_MOST: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

impl Shelf {
    // The volume the shelf's envelopes are written to, whose read turns a
    // run reading them takes. `None` when the job writes through no writer.
    pub(crate) fn volume(
        &self,
    ) -> Option<&Arc<weaver_server_disk::operations::disk::volume::Volume>> {
        self.to.as_ref().map(|to| to.volume())
    }

    pub(crate) fn reader_files(&self) -> Arc<ReadFiles> {
        let files = Arc::new(ReadFiles::default());
        let mut readers = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
        readers.retain(|reader| reader.strong_count() != 0);
        readers.push(Arc::downgrade(&files));
        files
    }

    // Invalidate the generation first, then drain every run, including
    // superseded ones still held by a worker. Never hold the state lock
    // here: readers check their generation under their file-cache lock.
    // A run waiting for a read turn is woken and fails; one inside a read
    // is not waited for, since no read holds the file-cache lock.
    fn release_readers(&self) {
        let mut readers = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
        readers.retain(|reader| {
            let Some(files) = reader.upgrade() else {
                return false;
            };
            files.stop.raise();
            let mut files = files.lock().unwrap_or_else(PoisonError::into_inner);
            files.open.clear();
            files.reading.let_go();
            true
        });
    }

    pub fn lock(&self) -> MutexGuard<'_, Shelved> {
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        LOCKED.with_borrow_mut(|locked| locked.push(self.node));
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Change the shelf and wake whoever waits on it.
    pub fn update<R>(&self, change: impl FnOnce(&mut Shelved) -> R) -> R {
        let mut state = self.lock();
        let result = change(&mut state);
        state.woken += 1;
        drop(state);
        self.changed.notify_all();
        result
    }

    // Change the shelf as `change` says it did, and wake whoever waits on
    // it only when it did: a waiter woken to an unchanged shelf only waits
    // again. One that failed part way may have changed it, and wakes them.
    pub(crate) fn update_if<E>(
        &self,
        change: impl FnOnce(&mut Shelved) -> Result<bool, E>,
    ) -> Result<(), E> {
        let mut state = self.lock();
        let result = change(&mut state);
        let wakes = !matches!(result, Ok(false));
        if wakes {
            state.woken += 1;
        }
        drop(state);
        if wakes {
            self.changed.notify_all();
        }
        result.map(|_| ())
    }

    // Wait for the shelf to change; the guard is given back once it did.
    // The wait is recorded before the job's watch is read, both under the
    // lock: a job that asked to hear of it is told once.
    pub(crate) fn wait<'a>(&self, mut state: MutexGuard<'a, Shelved>) -> MutexGuard<'a, Shelved> {
        state.waits_since = Some(state.woken);
        self.watch.began_to_wait(self.node, state.generation);
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        self.blocked.notify_one();
        let mut state = self
            .changed
            .wait(state)
            .unwrap_or_else(PoisonError::into_inner);
        state.waits_since = None;
        state
    }

    // Whether a run waits on the shelf for a change that has not come.
    pub fn blocked(&self) -> bool {
        let state = self.lock();
        state.waits_since == Some(state.woken)
    }

    // A volume's entry, made the first time anything is said of it.
    pub fn kept<'a>(
        &self,
        state: &'a mut Shelved,
        envelope: u32,
    ) -> Result<&'a mut Kept, LeafError> {
        match state.kept.entry(envelope) {
            Entry::Occupied(kept) => Ok(kept.into_mut()),
            Entry::Vacant(free) => {
                let name = self.given.free(
                    self.to.as_ref(),
                    &self.dir,
                    &envelope_name(self.node, envelope),
                );
                let mut leaf = Leaf::at(&self.dir, &name).through(self.to.as_ref());
                leaf.truncate(false)?;
                Ok(free.insert(Kept::in_file(leaf)))
            }
        }
    }

    // Append the bytes of `range` of an envelope to `into`, or nothing and
    // `false` when any of them were never kept.
    pub(crate) fn read(
        &self,
        site: LoopSite,
        envelope: u32,
        range: ByteRange,
        into: &mut Vec<u8>,
    ) -> bool {
        self.read_on(envelope, range, into, Some(site))
    }

    // The same read for a thread the loop does not wait for.
    pub(crate) fn read_aside(&self, envelope: u32, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.read_on(envelope, range, into, None)
    }

    // The loop's read from `site`, or with none a thread's read aside.
    fn read_on(
        &self,
        envelope: u32,
        range: ByteRange,
        into: &mut Vec<u8>,
        on: Option<LoopSite>,
    ) -> bool {
        let state = self.lock();
        let Some(kept) = state.kept.get(&envelope) else {
            return range.is_empty();
        };
        let len = usize::try_from(range.len()).expect("an envelope range fits the address space");
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        READ_MOST.set(READ_MOST.get().max(range.len()));
        kept.coverage.covered(range)
            && match on {
                None => kept.leaf.read_aside(range.start, len, into),
                Some(site) => kept.leaf.read(site, range.start, len, into),
            }
            .is_ok()
    }

    // Whether every byte of `range` of an envelope was kept, read from the
    // record alone: a restore cut the record to its file's length.
    pub(crate) fn keeps(&self, envelope: u32, range: ByteRange) -> bool {
        self.lock()
            .kept
            .get(&envelope)
            .map_or(range.is_empty(), |kept| kept.coverage.covered(range))
    }

    // Whether any byte of any volume is in.
    pub fn has_bytes(&self) -> bool {
        self.lock()
            .kept
            .values()
            .any(|kept| kept.coverage.bytes_covered() > 0)
    }

    // The furthest volume a run reached, and how far into it.
    pub fn reached(&self) -> Option<(VolumeIndex, u64)> {
        self.lock()
            .kept
            .iter()
            .rev()
            .find(|(_, kept)| kept.reached > 0)
            .map(|(volume, kept)| (VolumeIndex(*volume), kept.reached))
    }

    pub fn generation(&self) -> u64 {
        self.lock().generation
    }

    // How many times a repair landed behind what a run read (`repaired`).
    pub fn repaired(&self) -> u64 {
        self.lock().repaired
    }

    // The bytes the run read are good, but the object now knows something
    // the run was started without, a password: the run stops, and its owner
    // starts one over the same bytes.
    pub fn restart(&self) {
        self.update(|state| state.generation += 1);
    }

    // A fresh run reads from the start: what an earlier one read is
    // forgotten, and the generation it reads under is the shelf's.
    pub fn begin(&self) -> u64 {
        self.update(|state| {
            for kept in state.kept.values_mut() {
                kept.reached = 0;
                kept.lost_at = None;
                kept.length_read = None;
            }
            state.generation
        })
    }
}

// The file an envelope of `node` numbered `envelope` sits in, unless a
// checkpoint says another.
pub fn envelope_name(node: NodeId, envelope: u32) -> String {
    format!(
        "{}/graph-envelope-{}-{envelope}",
        weaver_graph::names::INTERNAL_DIR,
        node.0
    )
}

// The names given to new files of a job that writes through a volume's
// writer, by the directory each lies under. A file made through a writer is
// not on disk until the writer has run, so the disk alone does not say
// which names are taken: a name given here stays taken until everything
// submitted for the directory's volume has returned, when the disk says it
// all again. A file removed through the writer may still sit on disk: its
// name is passed over until it is gone, which costs only a longer name.
// Nothing waits here, and a name is asked for once for each new file kept
// aside, never for each article.
#[derive(Clone, Debug, Default)]
pub struct Given(Arc<Mutex<HashMap<Location, HashSet<String>>>>);

impl Given {
    // `name` under `dir`, or the first free one after it: one no file sits
    // at and none was given since the directory's writer was last idle.
    // With no writer the disk says it all, and nothing is kept.
    pub fn free(
        &self,
        to: Option<&Arc<weaver_server_disk::operations::disk::writer::Submitter>>,
        dir: &Location,
        name: &str,
    ) -> String {
        let Some(to) = to else {
            return free_name(dir, name);
        };
        let mut given = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if to.barrier().returned() {
            given.remove(dir);
        }
        let taken = given.entry(dir.clone()).or_default();
        let free = |name: &str| !taken.contains(name) && !sits(&dir.join(name));
        let found = if free(name) {
            name.to_owned()
        } else {
            (1u32..)
                .map(|again| format!("{name}-{again}"))
                .find(|again| free(again))
                .expect("an unbounded counter finds a free name")
        };
        taken.insert(found.clone());
        found
    }
}

// `name`, or, while a file still sits there, the first free one after it:
// one a member given back sits at waiting to move, or one that goes once a
// checkpoint commits. Nothing is written over a file that sits anywhere.
pub fn free_name(dir: &Location, name: &str) -> String {
    if !sits(&dir.join(name)) {
        return name.to_owned();
    }
    (1u32..)
        .map(|again| format!("{name}-{again}"))
        .find(|again| !sits(&dir.join(again)))
        .expect("an unbounded counter finds a free name")
}

// Whether a file is found at `at`; one that cannot be looked at is not.
fn sits(at: &Location) -> bool {
    Disk::local().exists_blocking(at).unwrap_or(false)
}
