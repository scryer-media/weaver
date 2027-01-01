// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a torrent has, and where: its listed files under its directory, as
// libtorrent keeps them, and the pieces it holds verified in them. A
// verified piece is written to its files once, from the buffer it was
// hashed in, by the writer of the volume they are on, and the same buffer
// goes on to the tee when the torrent has one: no byte is copied or hashed
// again for it. The files are what the torrent seeds from; nothing else
// writes them.
//
// A piece too large to hold in memory is written block by block as its
// blocks arrive instead, the same way, and the tee is given it read back
// from its files once it verified.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use bitvec::boxed::BitBox;
use bitvec::order::Msb0;
use bytes::Bytes;

use super::files::{Files, Placed, Stamping};
use super::intake::{Booked, Room};
use super::layout::PieceLayout;
use super::neighbours::{Neighbours, Partner};
use super::protected::Protected;
use super::shared::{Doubt, Shared};
use super::side::Side;
use super::storage::Pieces;
use super::tee::{ReadsBack, Tee};
use super::writes::{Done, GivenUp, Names, Paid, Paying, Place, VolumeRoom, Writes};
use tokio::sync::Notify;
use weaver_server_base::jobs::ids::JobId;
use weaver_server_disk::store::Location;
use weaver_server_torrent_store::torrents::listed::{Listed, ListersUnknown};
use weaver_torrent::Checkpoint;
use weaver_torrent::core::lengths::Lengths;
use weaver_torrent::storage::HeldRoom;
use weaver_torrent::{Rewriting, Rewritten};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

// The tee a store holds now, if it holds one.
fn held_tee(tee: &RwLock<Option<Arc<Tee>>>) -> Option<Arc<Tee>> {
    tee.read().unwrap_or_else(PoisonError::into_inner).clone()
}

pub use weaver_server_torrent_store::torrents::model::LinkedFault;
use weaver_server_torrent_store::torrents::model::WritePolicy;
use weaver_server_torrent_store::torrents::pieces::Have;
pub use weaver_server_torrent_store::torrents::pieces::{Kept, has_files};

// A move of a torrent's placed files is under way until this is dropped
// (`TorrentStore::mid_move`).
pub(crate) struct MidMove<'a>(&'a TorrentStore);

impl Drop for MidMove<'_> {
    fn drop(&mut self) {
        self.0.have().mid_move = false;
    }
}

// What a replay of the pieces had gave the tee: the pieces it took, and
// the pieces whose files did not read, had no longer, with the first error.
#[derive(Debug, Default)]
pub(crate) struct Replayed {
    pub(crate) taken: u32,
    pub(crate) dropped: u32,
    pub(crate) unread: Option<io::Error>,
}

/// Which of a torrent's files, each with its path under the folder given,
/// other torrents list. It may block.
pub type AskListers =
    Box<dyn Fn(&Location, &[(usize, Location)]) -> Result<Listed, ListersUnknown> + Send + Sync>;

// What is known of who else lists the store's files, for the writes of this
// run: asked once before the first, and again after the files moved or were
// renamed, or a check of every piece began.
#[derive(Default)]
struct Listers {
    // Raised as what is known is let go, so an answer asked for before that
    // is not taken after.
    turn: u64,
    // An answer that could not be had stands too, until it is asked again
    // (`look_again`): the writes meanwhile ask nothing.
    known: Option<Result<Arc<Listed>, ListersUnknown>>,
}

pub struct TorrentStore {
    layout: Arc<PieceLayout>,
    // Shared with a proof that reads them for another torrent.
    files: Arc<Files>,
    // Whether it may write to them: a move that copies linked files gives
    // the torrent files of its own.
    policy: RwLock<WritePolicy>,
    // What stopped it of files it may not write, until a check of every
    // piece begins.
    fault: Mutex<Option<LinkedFault>>,
    // Shared with what follows a piece's writes on its writer.
    have: Arc<Mutex<Have>>,
    // The pieces as the database last took them, or as they were read from
    // it: a checkpoint writes them again only once they differ.
    saved: Mutex<Option<Kept>>,
    // The job its archive files go to, while its unpacking runs: once that
    // is over the store lets go of it (`let_go_of_tee`), and a piece had
    // after, as a reopen fetches, goes to none.
    tee: Arc<RwLock<Option<Arc<Tee>>>>,
    // Which files are set aside: a piece never writes them, its share of
    // them goes to the side store, and a share kept there is read from
    // there. Taken to read for a piece's write or a read, and to write only
    // by a change of which files are, so a change waits on every write and
    // read under way and none starts until it is done.
    aside: RwLock<Arc<Vec<bool>>>,
    side: Arc<Mutex<Side>>,
    // Its writes, through the writer of the volume its files are on.
    writes: Writes,
    // Who else lists its files, and how that is asked: none for a store no
    // torrent stands beside.
    ask_listers: Option<AskListers>,
    listers: Mutex<Listers>,
    // Held while they are asked, so the writes that meet no answer ask once.
    asking: Mutex<()>,
    // The torrents made in place of others' files, told what is written to
    // a file one shares with this one; and what this one is told, when it
    // was made so.
    neighbours: Arc<Neighbours>,
    partner: Option<Arc<Partner>>,
    // Whether its files are held, by a move or while one with another name
    // is copied, and the pieces handed over meanwhile: the thread that hands
    // a piece over never waits for either.
    moves: Mutex<Moves>,
    // The files known to be the torrent's own to write in this run, each
    // looked at once before its first write (`own_file`): none after the
    // files moved, or a check of every piece began.
    own: Vec<AtomicBool>,
    // The disk budget its pieces are written under, which the copy of a
    // file with another name is booked on too: the intake's over it.
    room: std::sync::OnceLock<std::sync::Weak<Room>>,
    // Each file's time as the database last took it, read as the store is
    // made and given up once the files have been looked at
    // (`drop_unbacked`): a file whose time is not that one is checked again.
    stamps: Mutex<HashMap<u32, i64>>,
    // Test seam: the next change of the files set aside fails before it
    // changes anything, as one that meets a piece on its way to the side
    // store does.
    #[cfg(any(test, feature = "test-support"))]
    relevel_fails: std::sync::atomic::AtomicBool,
}

// A piece handed over while its files moved, queued for the files where
// they are once the move ends.
struct Parked {
    piece: u32,
    held: Bytes,
    paid: Option<Paid>,
    done: Done,
    // A block of a piece written as it arrives: `held` is that block alone,
    // not the piece.
    block: Option<BlockAt>,
}

// Where a block of a piece written as it arrives goes: `offset` of `file`,
// `at` bytes into its piece.
#[derive(Clone, Copy)]
struct BlockAt {
    file: usize,
    offset: u64,
    at: u64,
}

// A block of a piece written as it arrives, as it goes to the writer:
// its bytes, where they go, and who hears when they are written.
struct Arrived {
    piece: u32,
    held: Bytes,
    block: BlockAt,
    done: Done,
}

#[derive(Default)]
struct Moves {
    // How many hold the files: pieces are kept while any does, and each
    // lets the kept through as it ends (`end_move`).
    holds: usize,
    parked: VecDeque<Parked>,
    // How often the pieces kept were given up: one taken from them before
    // is not written after.
    given_up: u64,
}

// What became of a piece handed over.
enum Handed {
    // Queued, kept for whoever holds the files, or refused.
    Taken,
    // Kept, with the files held for it: they are the caller's to let go,
    // with `end_move`, on a thread that may wait on a disk.
    Held,
    // Paid for on a volume its files are no longer on.
    Elsewhere(Parked),
}

impl TorrentStore {
    // The store of a torrent whose files are under `files`, with the pieces
    // `kept` says it had, and the tee its archive files go to, if any. Its
    // pieces are written by `writes`.
    pub fn new(
        layout: Arc<PieceLayout>,
        files: Files,
        kept: Option<&Kept>,
        tee: Option<Arc<Tee>>,
        writes: Writes,
    ) -> Self {
        let have = Have::kept(&layout, kept);
        let own = (0..layout.file_count())
            .map(|_| AtomicBool::new(false))
            .collect();
        let store = Self {
            own,
            room: std::sync::OnceLock::new(),
            layout,
            files: Arc::new(files),
            policy: RwLock::default(),
            fault: Mutex::default(),
            have: Arc::new(Mutex::new(have)),
            saved: Mutex::new(None),
            tee: Arc::new(RwLock::new(tee)),
            aside: RwLock::new(Arc::new(Vec::new())),
            side: Arc::new(Mutex::new(Side::none())),
            writes,
            ask_listers: None,
            listers: Mutex::default(),
            asking: Mutex::default(),
            neighbours: Arc::default(),
            partner: None,
            moves: Mutex::default(),
            stamps: Mutex::default(),
            #[cfg(any(test, feature = "test-support"))]
            relevel_fails: std::sync::atomic::AtomicBool::new(false),
        };
        *store.saved() = Some(store.kept());
        store
    }

    // The store under `policy`.
    pub fn under(self, policy: WritePolicy) -> Self {
        self.set_policy(policy);
        self
    }

    // The store of torrent `job_id` among `neighbours`, which asks `ask` who
    // else lists its files before it writes any. One made in place of
    // another's files is told what that one writes.
    pub(crate) fn among(
        mut self,
        job_id: JobId,
        neighbours: &Arc<Neighbours>,
        in_place: bool,
        ask: AskListers,
    ) -> Self {
        self.ask_listers = Some(ask);
        self.neighbours = Arc::clone(neighbours);
        self.partner = in_place
            .then(|| neighbours.enter(job_id, Arc::clone(&self.layout), Arc::clone(&self.files)));
        self
    }

    // The pieces another torrent wrote over in its files, for its session.
    pub(crate) fn rewritten(&self) -> Option<Arc<Rewritten>> {
        self.partner
            .as_ref()
            .map(|partner| Arc::clone(&partner.rewritten))
    }

    // Who else lists its files, once that was asked.
    fn listers(&self) -> Option<Result<Arc<Listed>, ListersUnknown>> {
        if self.ask_listers.is_none() {
            return Some(Ok(Arc::default()));
        }
        lock(&self.listers).known.clone()
    }

    // The same, asked now when it was not. For a thread that may block, and
    // holds none of the store's locks.
    fn look(&self) -> Result<Arc<Listed>, ListersUnknown> {
        let Some(ask) = &self.ask_listers else {
            return Ok(Arc::default());
        };
        let _asking = lock(&self.asking);
        loop {
            let turn = {
                let listers = lock(&self.listers);
                if let Some(known) = &listers.known {
                    return known.clone();
                }
                listers.turn
            };
            let dir = self.files.dir();
            // Padding is on no disk.
            let files: Vec<(usize, Location)> = self
                .files
                .names()
                .iter()
                .enumerate()
                .filter_map(|(file, name)| Some((file, dir.join(name.as_ref()?))))
                .collect();
            let found = ask(&dir, &files).map(Arc::new);
            let mut listers = lock(&self.listers);
            if listers.turn == turn {
                listers.known = Some(found.clone());
                return found;
            }
        }
    }

    // Asks again who else lists its files where that could not be known.
    // True once it is.
    pub(crate) fn look_again(&self) -> bool {
        {
            let mut listers = lock(&self.listers);
            if matches!(listers.known, Some(Err(_))) {
                listers.known = None;
            }
        }
        self.look().is_ok()
    }

    // Whether its writes wait for it to be known who else lists its files.
    pub(crate) fn listers_unknown(&self) -> bool {
        matches!(self.listers(), Some(Err(_)))
    }

    // Who else lists its files is asked again before the next write.
    pub(crate) fn listers_anew(&self) {
        let mut listers = lock(&self.listers);
        listers.turn += 1;
        listers.known = None;
    }

    // Another torrent that lists a file the piece would be written to, with
    // the files of `aside` set aside, which none is.
    fn piece_listed(&self, listed: &Listed, piece: u32, aside: &[bool]) -> Option<JobId> {
        if listed.by.is_empty() {
            return None;
        }
        // One it may not write whoever lists it has its own refusal.
        let policy = self.policy();
        self.layout
            .spans(piece)
            .iter()
            .filter(|span| {
                !aside.get(span.file).copied().unwrap_or(false) && !policy.links(span.file)
            })
            .find_map(|span| listed.by.get(&span.file).copied())
    }

    // `bytes` of the file about to be written, told to the torrents made in
    // place of it: held until they are written or given up.
    fn writing_over(&self, file: usize, bytes: std::ops::Range<u64>) -> Vec<Rewriting> {
        match self.listers() {
            Some(Ok(listed)) => match listed.partners.get(&file) {
                Some(partners) => self.neighbours.writing(partners, &bytes),
                None => Vec::new(),
            },
            Some(Err(_)) | None => Vec::new(),
        }
    }

    pub(crate) fn set_policy(&self, policy: WritePolicy) {
        *self.policy.write().unwrap_or_else(PoisonError::into_inner) = policy;
    }

    pub fn policy(&self) -> WritePolicy {
        self.policy
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    // Why it stopped, when that was for files it may not write.
    pub fn linked_fault(&self) -> Option<LinkedFault> {
        *lock(&self.fault)
    }

    fn faulted(&self, fault: LinkedFault) -> LinkedFault {
        lock(&self.fault).get_or_insert(fault);
        fault
    }

    // Nothing, or the refusal of a write to a file it may not write.
    fn may_write(&self, file: usize) -> Result<(), LinkedFault> {
        if self.policy().links(file) {
            return Err(self.faulted(LinkedFault::Write));
        }
        Ok(())
    }

    // Whether the piece has a byte of a file it may not write: such a piece
    // is never fetched, and nothing of it is written. Padding is no file on
    // disk, but where every file is linked no piece is written at all.
    fn piece_linked(&self, piece: u32) -> bool {
        match self.policy() {
            WritePolicy::Writable => false,
            WritePolicy::Linked => true,
            WritePolicy::PartlyLinked(files) => self.layout.spans(piece).iter().any(|span| {
                files.links(span.file)
                    && self
                        .layout
                        .file(span.file)
                        .is_some_and(|file| !file.padding)
            }),
        }
    }

    // The bytes of the pieces it does not have.
    pub fn left(&self) -> u64 {
        let have = self.have();
        let had: u64 = have
            .pieces
            .iter_ones()
            .map(|piece| self.layout.piece_range(piece as u32).len())
            .sum();
        self.layout.total() - had
    }

    // The store, shared, and named to its tee as what reads its pieces back
    // again when a read-back waited for room.
    pub(crate) fn shared(self) -> Arc<Self> {
        let store = Arc::new(self);
        if let Some(tee) = store.tee() {
            let reads: Arc<dyn ReadsBack> = Arc::clone(&store) as Arc<dyn ReadsBack>;
            tee.reads_back_through(Arc::downgrade(&reads));
        }
        store
    }

    fn saved(&self) -> MutexGuard<'_, Option<Kept>> {
        self.saved.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // The pieces to write when they changed since last written, taken as
    // written; none when the database has them already.
    pub(crate) fn unsaved(&self) -> Option<Kept> {
        let kept = self.kept();
        let mut saved = self.saved();
        if saved.as_ref() == Some(&kept) {
            return None;
        }
        *saved = Some(kept.clone());
        Some(kept)
    }

    // A write of the pieces failed: what the database holds is unknown, so
    // the next checkpoint writes them.
    pub fn lost_saved(&self) {
        *self.saved() = None;
        // And the times went with them: they are taken again.
        self.have().all_written();
    }

    // Each file's time as the database last took it, for the look at the
    // files that follows (`drop_unbacked`).
    pub(crate) fn set_stamps(&self, stamps: HashMap<u32, i64>) {
        *lock(&self.stamps) = stamps;
    }

    // The files whose times the next checkpoint takes, in the same step as
    // its pieces: each written since its time was last taken, and none
    // with a piece still waiting on its check, whose old time stays until
    // the check says. None when there is none. Their times are taken as
    // taken: a write that lands after marks its file again. None while a
    // move holds the files: a checkpoint never waits out a move, and the
    // times stay due for the one after it.
    pub(crate) fn stamping(&self) -> Option<Stamping> {
        // Where its folder leads by now are files that are not its own: none
        // of their times is taken.
        if !self.have().stale.any() || self.folder_changed() {
            return None;
        }
        let dir = self.files.dir_unless_moving()?;
        let files: Vec<u32> = {
            let mut have = self.have();
            let taken: Vec<usize> = have
                .stale
                .iter_ones()
                .filter(|file| have.rechecking[*file] == 0)
                .collect();
            for file in &taken {
                have.stale.set(*file, false);
            }
            // Padding is on no disk: it has no time to take.
            taken
                .into_iter()
                .filter(|file| self.layout.file(*file).is_some_and(|found| !found.padding))
                .map(|file| file as u32)
                .collect()
        };
        let stamping = self.files.stamping(dir, files);
        (!stamping.is_empty()).then_some(stamping)
    }

    // The store with its side store at `side`, and the files `ignored`
    // names set aside. A slot of a piece not had, unless a check of every
    // piece is under way, or one no file set aside has a share in, is
    // dropped: what it holds is no piece's the torrent reads from there.
    // The only files written here are those the side store's head names
    // and `ignored` does not: their shares of the pieces kept are copied
    // out to them. Nothing reads or writes the store before it is made, so
    // that copy comes before all else, as a change of levels's does. While
    // the folder leads elsewhere nothing is copied: the files the head names
    // stay set aside, for a change of levels to copy out once a recheck has
    // followed the folder.
    pub(crate) fn with_side(mut self, side: Location, ignored: &[bool]) -> io::Result<Self> {
        let mut aside: Vec<bool> = self
            .layout
            .files()
            .enumerate()
            .map(|(index, file)| !file.padding && ignored.get(index).copied().unwrap_or(false))
            .collect();
        let mut opened = Side::open(side, self.layout.piece_length(), self.layout.file_count())?;
        if opened.reset().is_some() && self.count() > 0 {
            // What the side store held is gone, and with its head which
            // files' shares were there alone: the store vouches for no
            // piece it had, and every piece is checked again.
            self.check_every_piece();
        }
        if self.folder_changed() {
            for (file, aside) in aside.iter_mut().enumerate() {
                *aside |= opened.recorded(file);
            }
        }
        let checking = self.have().unchecked.any();
        // The files the copies out are written to are its own first.
        let copied_to = |opened: &Side| -> Vec<usize> {
            opened
                .pieces()
                .into_iter()
                .filter(|piece| checking || self.has(*piece))
                .flat_map(|piece| self.layout.spans(piece))
                .map(|span| span.file)
                .filter(|file| opened.recorded(*file) && !aside[*file])
                .collect()
        };
        let mut written = copied_to(&opened);
        if !written.is_empty() {
            // A share of a file another torrent lists is not copied to it:
            // its piece is had no longer, and the torrent stops as it is
            // fetched or checked again.
            let listed = self.look()?;
            let refused: Vec<u32> = opened
                .pieces()
                .into_iter()
                .filter(|piece| {
                    self.layout.spans(*piece).iter().any(|span| {
                        opened.recorded(span.file)
                            && !aside[span.file]
                            && listed.by.contains_key(&span.file)
                    })
                })
                .collect();
            for piece in &refused {
                self.have().set(&self.layout, *piece, false);
                opened.drop_piece(*piece)?;
            }
            if !refused.is_empty() {
                written = copied_to(&opened);
            }
        }
        self.own_files(written)?;
        // Told of what is written over until all of it is.
        let mut over = Vec::new();
        // Dropped once the copies out of them are written.
        let mut copied = Vec::new();
        // The files written: their times are taken again.
        let mut wrote = Vec::new();
        {
            let placed = self.files.placed();
            let barrier = self.writes.queue(|batch| {
                for piece in opened.pieces() {
                    if !(checking || self.has(piece)) {
                        opened.drop_piece(piece)?;
                        continue;
                    }
                    // A file set aside when the piece was kept and wanted
                    // now, its levels changed while the torrent had no
                    // store, takes its share out first, as a change of
                    // levels would.
                    for span in self.layout.spans(piece) {
                        if opened.recorded(span.file) && !aside[span.file] {
                            self.may_write(span.file).map_err(io::Error::other)?;
                            let mut buffer = vec![0; span.range.len() as usize];
                            opened.read(piece, span.at, &mut buffer)?;
                            over.extend(
                                self.writing_over(span.file, span.range.start..span.range.end),
                            );
                            let place = placed.place(span.file)?;
                            batch.write(span.file, span.range.start, Bytes::from(buffer), || place);
                            wrote.push(span.file);
                        }
                    }
                    if !self.layout.spans(piece).iter().any(|span| aside[span.file]) {
                        copied.push(piece);
                    }
                }
                io::Result::Ok(batch.barrier())
            })?;
            let Some(barrier) = barrier else {
                return Err(GivenUp::Side.into());
            };
            barrier.wait_aside();
            if barrier.unwritten() {
                return Err(GivenUp::Side.into());
            }
        }
        drop(over);
        self.have().wrote(wrote);
        for piece in copied {
            opened.drop_piece(piece)?;
        }
        opened.record(&aside)?;
        *self.aside.get_mut().unwrap_or_else(PoisonError::into_inner) = Arc::new(aside);
        *lock(&self.side) = opened;
        Ok(self)
    }

    fn aside(&self) -> RwLockReadGuard<'_, Arc<Vec<bool>>> {
        self.aside.read().unwrap_or_else(PoisonError::into_inner)
    }

    // Holds off a change of which files are set aside while held, as a
    // piece's write or a read under way does.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold_reads(&self) -> RwLockReadGuard<'_, Arc<Vec<bool>>> {
        self.aside()
    }

    fn aside_mut(&self) -> RwLockWriteGuard<'_, Arc<Vec<bool>>> {
        self.aside.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn side(&self) -> MutexGuard<'_, Side> {
        lock(&self.side)
    }

    // Where its side store is, when it has one.
    pub fn side_path(&self) -> Option<Location> {
        self.side().path().cloned()
    }

    // The pieces its side store keeps.
    #[cfg(any(test, feature = "test-support"))]
    pub fn side_pieces(&self) -> Vec<u32> {
        self.side().pieces()
    }

    // Whether setting aside the files `ignored` names, and no other, has a
    // file's bytes to copy out of the side store into the file first, or
    // pieces still to be written to wait for first: one of them may be on
    // its way to the side store for a file no longer set aside. Either
    // waits on a disk.
    pub(crate) fn needs_copy(&self, ignored: &[bool]) -> bool {
        let aside = self.aside();
        let turned_on = |file: usize| {
            aside.get(file).copied().unwrap_or(false)
                && !ignored.get(file).copied().unwrap_or(false)
        };
        if (0..aside.len()).any(turned_on) && self.writes.out() {
            return true;
        }
        let side = self.side();
        side.pieces().into_iter().any(|piece| {
            self.layout
                .spans(piece)
                .iter()
                .any(|span| turned_on(span.file))
        })
    }

    // The next `relevel` of this store fails before it changes anything.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fail_next_relevel(&self) {
        self.relevel_fails
            .store(true, std::sync::atomic::Ordering::Release);
    }

    // The files `ignored` names set aside from now on, and no other. A file
    // no longer set aside first takes its shares out of the side store,
    // written to it where they lie, and a slot no file set aside still has
    // a share in is dropped. Every write and read of the torrent's pieces
    // waits until it is done (libtorrent runs it as a fence job,
    // `mmap_storage::set_file_priority`, mmap_storage.cpp:176-234 at
    // v2.0.15). A copy that fails changes nothing: the bytes stay in the
    // side store, and the files set aside are as they were.
    pub(crate) fn relevel(&self, ignored: &[bool]) -> io::Result<()> {
        // Begun again when what was known of who else lists the files was
        // let go between the look at it and the copy.
        while !self.releveled(ignored)? {}
        Ok(())
    }

    // `relevel`, or false with nothing changed.
    fn releveled(&self, ignored: &[bool]) -> io::Result<bool> {
        #[cfg(any(test, feature = "test-support"))]
        if self
            .relevel_fails
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            return Err(io::Error::other(
                "a test failed the change of files set aside",
            ));
        }
        let wanted: Vec<bool> = self
            .layout
            .files()
            .enumerate()
            .map(|(index, file)| !file.padding && ignored.get(index).copied().unwrap_or(false))
            .collect();
        // The files written to are its own before they are, so no other
        // piece waits here for a copy of one.
        let written = {
            let aside = self.aside();
            self.side_shares(|file| aside[file] && !wanted[file])
        };
        self.own_files(written)?;
        let given_up = lock(&self.moves).given_up;
        let mut aside = self.aside_mut();
        let turned_on = |file: usize| aside[file] && !wanted[file];
        if (0..aside.len()).any(turned_on) {
            // A piece handed to its writer before, set aside as the files
            // were then, is kept in the side store first, so a share of a
            // file turned on is copied out with the rest. None is handed
            // over while this holds the files set aside.
            self.writes.settle();
        }
        let placed = self.files.placed();
        // Looked at again where they are now, no move or piece between this
        // look and the write: one may have moved, been renamed or been made
        // since.
        let policy = self.policy();
        let shares = self.side_shares(turned_on);
        if !shares.is_empty() {
            let Some(listed) = self.listers().transpose()? else {
                return Ok(false);
            };
            self.none_listed(&listed, &shares)?;
        }
        for file in shares {
            if !policy.links(file) {
                self.own_file(&placed, file, given_up)?;
            }
        }
        let mut side = self.side();
        let touched: Vec<u32> = side
            .pieces()
            .into_iter()
            .filter(|piece| {
                self.layout
                    .spans(*piece)
                    .iter()
                    .any(|span| turned_on(span.file))
            })
            .collect();
        if !touched.is_empty() {
            let mut over = Vec::new();
            let barrier = self.writes.queue(|batch| {
                for piece in &touched {
                    for span in self.layout.spans(*piece) {
                        if !turned_on(span.file) {
                            continue;
                        }
                        self.may_write(span.file).map_err(io::Error::other)?;
                        let mut buffer = vec![0; span.range.len() as usize];
                        side.read(*piece, span.at, &mut buffer)?;
                        over.extend(self.writing_over(span.file, span.range.start..span.range.end));
                        let place = placed.place(span.file)?;
                        batch.write(span.file, span.range.start, Bytes::from(buffer), || place);
                    }
                }
                io::Result::Ok(batch.barrier())
            })?;
            let Some(barrier) = barrier else {
                return Err(GivenUp::Side.into());
            };
            barrier.wait_aside();
            if barrier.unwritten() {
                return Err(GivenUp::Side.into());
            }
            drop(over);
            // The files written: their times are taken again.
            self.have().wrote(
                touched
                    .iter()
                    .flat_map(|piece| self.layout.spans(*piece))
                    .map(|span| span.file)
                    .filter(|file| turned_on(*file)),
            );
        }
        drop(placed);
        if !touched.is_empty() {
            // The files copied out are no longer named in the head; one
            // turned on with nothing to copy stays named, harmless, until
            // the next copy or open.
            side.record(&wanted)?;
        }
        *aside = Arc::new(wanted);
        for piece in touched {
            let shares = self.layout.spans(piece).iter().any(|span| aside[span.file]);
            if !shares {
                // A tag left behind names a slot no file set aside has a
                // share in: the next open drops it.
                let _ = side.drop_piece(piece);
            }
        }
        Ok(true)
    }

    // The files for which `of` holds that the side store has a share of,
    // each once.
    fn side_shares(&self, of: impl Fn(usize) -> bool) -> Vec<usize> {
        let pieces = self.side().pieces();
        pieces
            .into_iter()
            .flat_map(|piece| self.layout.spans(piece))
            .map(|span| span.file)
            .filter(|file| of(*file))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    // The file's bytes from `offset` into `out`, with which files are set
    // aside: a share of a file set aside that the side store keeps comes
    // from there, any other from the file.
    fn read_in(&self, aside: &[bool], file: usize, offset: u64, out: &mut [u8]) -> io::Result<()> {
        if !aside.get(file).copied().unwrap_or(false) {
            return self.files.read(file, offset, out);
        }
        let side = self.side();
        if side.is_empty() {
            drop(side);
            return self.files.read(file, offset, out);
        }
        let start = self.layout.torrent_offset(file, offset).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("no file {file} in the torrent"),
            )
        })?;
        let piece_length = self.layout.piece_length();
        let mut done = 0;
        while done < out.len() {
            let at = start + done as u64;
            let piece = (at / piece_length) as u32;
            let within = at % piece_length;
            let len = ((piece_length - within) as usize).min(out.len() - done);
            let chunk = &mut out[done..done + len];
            if side.holds(piece) {
                side.read(piece, within, chunk)?;
            } else {
                self.files.read(file, offset + done as u64, chunk)?;
            }
            done += len;
        }
        Ok(())
    }

    fn have(&self) -> MutexGuard<'_, Have> {
        lock(&self.have)
    }

    pub(crate) fn layout(&self) -> &Arc<PieceLayout> {
        &self.layout
    }

    pub fn files(&self) -> &Files {
        &self.files
    }

    // Whether its folder was found to lead elsewhere than when its files were
    // written there: nothing is read or written there until a recheck.
    pub fn folder_changed(&self) -> bool {
        self.files.folder_changed()
    }

    // The same files, to read while the store may go.
    pub(crate) fn shared_files(&self) -> Arc<Files> {
        Arc::clone(&self.files)
    }

    pub fn tee(&self) -> Option<Arc<Tee>> {
        held_tee(&self.tee)
    }

    // Its unpacking is over: the store holds its tee no more, so nothing it
    // has after goes to it, in this run as after a restart, which makes a
    // store of a torrent whose unpacking is over with no tee. The tee, if
    // it held one, is returned for its owner to stop.
    pub(crate) fn let_go_of_tee(&self) -> Option<Arc<Tee>> {
        self.tee
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    pub fn has(&self, piece: u32) -> bool {
        self.have()
            .pieces
            .get(piece as usize)
            .is_some_and(|bit| *bit)
    }

    pub fn count(&self) -> u32 {
        self.have().count
    }

    // A check of every piece begun: none is had until it finds it. True
    // when any was had.
    //
    // Files a move shut to reads (`Files::relocate`) are read again from
    // here, once no piece is had: this is the one place every piece is
    // forgotten, so whatever begins the check (the move itself, a recheck
    // the operator asks for, the start after an error, a session joined)
    // reads them, and none is left with files it can never check.
    fn check_every_piece(&self) -> bool {
        *lock(&self.fault) = None;
        self.own_none();
        let had = {
            let mut have = self.have();
            let had = have.pieces.clone();
            have.unchecked.fill(true);
            for piece in had.iter_ones() {
                have.set(&self.layout, piece as u32, false);
            }
            let rechecking = have.recheck.any();
            have.recheck_none();
            had.any() || rechecking
        };
        self.files.let_read();
        had
    }

    // Why the side store found at open was not trusted and was removed,
    // when it was not.
    pub(crate) fn side_reset(&self) -> Option<&'static str> {
        self.side().reset()
    }

    pub(crate) fn file_have(&self) -> Vec<u64> {
        self.have().file_have.clone()
    }

    // The bytes in the pieces it has of each file in `files`, past its
    // files read as none: `file_have` for those files alone.
    pub(crate) fn file_have_of(&self, files: std::ops::Range<usize>) -> Vec<u64> {
        let have = self.have();
        files
            .map(|file| have.file_have.get(file).copied().unwrap_or(0))
            .collect()
    }

    // Each file's bytes in the pieces it has, into `into`, reusing its room.
    pub(crate) fn file_have_into(&self, into: &mut Vec<u64>) {
        into.clone_from(&self.have().file_have);
    }

    // The pieces to keep for the next run.
    pub fn kept(&self) -> Kept {
        let have = self.have();
        let mut bits = have.pieces.as_raw_slice().to_vec();
        // A piece waiting on its check is kept as it was: had, unless the
        // check says it is not.
        if have.recheck.any() {
            for (byte, recheck) in bits.iter_mut().zip(have.recheck.as_raw_slice()) {
                *byte |= *recheck;
            }
        }
        Kept {
            bits,
            checking: have.unchecked.any() || have.mid_move,
        }
    }

    // A move of the torrent's placed files begins: until what is returned
    // is dropped, after the write that ends the move, the pieces kept for
    // the next run are to be checked (`kept`), as the row the move set
    // aside says. A run that ends while files are copied then trusts none
    // of them, whatever checkpoint was written meanwhile. It forgets no
    // piece and marks none unchecked: a move that keeps nothing leaves the
    // pieces vouched for as they were.
    pub(crate) fn mid_move(&self) -> MidMove<'_> {
        self.have().mid_move = true;
        MidMove(self)
    }

    // The pieces the session starts from, so it does not check the files:
    // one bit per piece, the spare bits of the last byte clear, as BEP 3
    // sends them. None while a check of every piece has not found every
    // piece had: the store vouches for nothing then, and the session checks
    // every piece again (libtorrent `torrent::write_resume_data` saves no
    // piece past those checked). None too while it has no piece of files
    // that were `placed` where its client asked: they may be there already,
    // and the check finds them (libtorrent checks the files of a torrent
    // added with no resume data).
    //
    // Files still shut to reads have their pieces forgotten here first: a
    // session joined with them holds none as had and checks them all.
    pub(crate) fn initial_have(&self, placed: bool) -> Option<BitBox<u8, Msb0>> {
        if self.files.is_shut() {
            self.check_every_piece();
        }
        let have = self.have();
        if have.unchecked.any() || (placed && have.count == 0 && !have.recheck.any()) {
            return None;
        }
        let mut pieces = have.pieces.clone();
        pieces.set_uninitialized(false);
        Some(pieces.into_boxed_bitslice())
    }

    // `initial_have` as the session's checkpoint, with every block of each
    // piece waiting on its check marked written: the session checks those
    // pieces alone before it starts, and the store has each again that the
    // check finds (libtorrent `torrent::on_resume_data_checked`, which
    // verifies each unfinished piece whose blocks are all there).
    pub(crate) fn initial_checkpoint(&self, placed: bool) -> Option<Checkpoint> {
        let have = self.initial_have(placed)?;
        let mut checkpoint = Checkpoint::pieces(have);
        let recheck = self.have().recheck.clone();
        if !recheck.any() {
            return Some(checkpoint);
        }
        // A layout the engine cannot take is one it refuses whole: the
        // pieces had go on as they were, and those waiting are fetched.
        let piece_length = u32::try_from(self.layout.piece_length()).ok();
        let Some(lengths) = piece_length
            .and_then(|piece_length| Lengths::new(self.layout.total(), piece_length).ok())
        else {
            return Some(checkpoint);
        };
        let chunks = lengths.chunk_bitfield_bytes();
        let mut blocks: BitBox<u8, Msb0> = BitBox::from_boxed_slice(vec![0u8; chunks].into());
        for piece in recheck.iter_ones() {
            if let Some(piece) = lengths.validate_piece_index(piece as u32) {
                blocks[lengths.chunk_range(piece)].fill(true);
            }
        }
        checkpoint.blocks = Some(blocks);
        Some(checkpoint)
    }

    // Whether every file `wanted` names is had whole.
    pub fn has_files(&self, wanted: impl Fn(usize) -> bool) -> bool {
        has_files(&self.layout, &self.have().file_have, wanted)
    }

    // The piece's shares the tee waits on go to it from the files: the
    // read a restart, or a seed added over files already there, makes to
    // bring it level with the pieces the torrent has. True when it took any.
    pub(crate) fn replay(&self, piece: u32) -> io::Result<bool> {
        let Some(tee) = self.tee() else {
            return Ok(false);
        };
        tee.replay(piece, |file, offset, out| {
            self.read_in(&self.aside(), file, offset, out)
        })
    }

    // Each piece had that the tee waits on, replayed to it once. A piece a
    // check of every piece has yet to find is not: the check replays it
    // when it does. A piece whose files do not read, a file gone or a drive
    // not there yet, is had no longer, so the session checks or fetches it
    // again, as libtorrent does a piece its files lost.
    pub(crate) fn replay_had(&self) -> Replayed {
        let had: Vec<u32> = {
            let have = self.have();
            let mut vouched = have.pieces.clone();
            vouched &= !have.unchecked.clone();
            vouched.iter_ones().map(|piece| piece as u32).collect()
        };
        let mut replayed = Replayed::default();
        for piece in had {
            match self.replay(piece) {
                Ok(true) => replayed.taken += 1,
                Ok(false) => {}
                Err(error) => {
                    self.have().set(&self.layout, piece, false);
                    replayed.dropped += 1;
                    replayed.unread.get_or_insert(error);
                }
            }
        }
        if replayed.dropped > 0 {
            self.lost();
        }
        replayed
    }

    // libtorrent `storage_utils::verify_resume_data`: the pieces kept are
    // had only while the files hold them. Each file with bytes in a piece
    // had is looked at once, by its size alone, never read: a piece whose
    // share of a file lies past that file's end, or in a file not there, is
    // had no longer, so the session checks or fetches it again. How many
    // pieces that took. A file whose pieces are all still in it costs one
    // look and changes nothing.
    //
    // When not one of those files can be found, nothing is had no longer
    // and none is returned: that is a drive or share not there yet as much
    // as files deleted, and the pieces stay for when it is (qBittorrent
    // keeps a torrent's progress whose resume data was rejected,
    // `TorrentImpl::prepareResumeData`, torrentimpl.cpp:2305-2318). A file
    // gone while another is there is a file lost, as libtorrent finds it.
    //
    // A share of a file set aside that the side store keeps is backed by
    // it, whatever the file holds: a file whose bytes had are all kept
    // there is not looked at, and counts neither as there nor as gone.
    pub(crate) fn drop_unbacked(&self) -> Option<u32> {
        let aside = self.aside();
        let kept = self.side().pieces();
        let mut in_side = vec![0u64; self.layout.file_count()];
        {
            let have = self.have();
            for piece in &kept {
                if !have.pieces.get(*piece as usize).is_some_and(|bit| *bit) {
                    continue;
                }
                for span in self.layout.spans(*piece) {
                    if aside.get(span.file).copied().unwrap_or(false) {
                        in_side[span.file] += span.range.len();
                    }
                }
            }
        }
        let backed = |file: usize, piece: u32| {
            aside.get(file).copied().unwrap_or(false) && kept.binary_search(&piece).is_ok()
        };
        let touched: Vec<(usize, u64)> = self
            .have()
            .file_have
            .iter()
            .enumerate()
            .filter(|(file, had)| **had > in_side[*file])
            // Padding is on no disk, and holds nothing to lose.
            .filter_map(|(file, _)| {
                let found = self.layout.file(file).filter(|found| !found.padding)?;
                Some((file, found.length))
            })
            .collect();
        let held: Vec<_> = touched
            .into_iter()
            .map(|(file, length)| (file, length, self.files.held_since(file)))
            .collect();
        if !held.is_empty() && held.iter().all(|(_, _, held)| held.is_none()) {
            return None;
        }
        // Looked at: the times read with the pieces are not needed again.
        let stamps = std::mem::take(&mut *lock(&self.stamps));
        let mut dropped = 0;
        let (mut changed, mut rechecked) = (0u32, 0u32);
        for (file, length, held) in held {
            let (held, time) = held.unwrap_or((0, None));
            let mut have = self.have();
            if held < length {
                for piece in self.layout.file_pieces(file) {
                    let past = !backed(file, piece)
                        && self
                            .layout
                            .share(file, piece)
                            .is_some_and(|share| share.end > held);
                    if past && have.set(&self.layout, piece, false) {
                        dropped += 1;
                    }
                }
            }
            // A file whose time is not the one taken with its pieces was
            // changed since: what it still holds of them is checked again.
            // One written in this run already, or with no usable time now
            // or then, is judged by its size alone.
            let then = stamps.get(&(file as u32)).copied();
            let differs = matches!((then, time), (Some(then), Some(now)) if then != now);
            if !differs || have.stale.get(file).is_some_and(|bit| *bit) {
                continue;
            }
            changed += 1;
            for piece in self.layout.file_pieces(file) {
                if !backed(file, piece) && have.hold_for_check(&self.layout, piece) {
                    rechecked += 1;
                }
            }
        }
        if changed > 0 {
            tracing::info!(
                files = changed,
                pieces = rechecked,
                "a torrent's files changed since it last ran; their pieces are checked again"
            );
        }
        if dropped > 0 {
            self.lost();
        }
        Some(dropped)
    }

    // Pieces its files no longer hold were let go of. Files it may write
    // have them fetched again. With any it may not, all are checked whole,
    // and the first piece missing of one stops the torrent before it asks a
    // peer for any.
    fn lost(&self) {
        if self.policy().links_any() {
            self.unvouch();
        }
    }

    // A piece found where the files were placed, had from there, under
    // `keep` (a seed-mode session's `while_seeding`), which reads nothing.
    // The tee is not given it: nothing has checked it yet, and the graph
    // takes only bytes a piece check passed. It takes the piece once its
    // seed-mode check passes, or from the check of every piece that
    // follows one failing. None when `keep` did not take it.
    pub(crate) fn adopt(
        &self,
        piece: u32,
        keep: impl FnOnce(&mut dyn FnMut() -> anyhow::Result<()>) -> Option<anyhow::Result<()>>,
    ) -> Option<anyhow::Result<()>> {
        if self.has(piece) {
            return Some(Ok(()));
        }
        keep(&mut || {
            self.have().set(&self.layout, piece, true);
            Ok(())
        })
    }

    // Whether the tee waits on any share of the piece.
    pub(crate) fn tee_wants(&self, piece: u32) -> bool {
        self.tee().is_some_and(|tee| tee.wants(piece))
    }

    // The torrent going away: what it has still queued to be written is
    // given up and out of the way before this returns, its files' handles
    // are let go, and its tee hears nothing more and gives back what it
    // holds of the repair slots.
    pub(crate) async fn forget(&self) {
        // A copy of a file under way ends, and what waits on it goes.
        drop(self.unpark());
        self.writes.forget().await;
        // Kept for a move before the writes were given up; none is kept
        // after.
        drop(self.unpark());
        let held = lock(&self.moves).holds > 0;
        if held {
            // Waits for that copy to end, so off the runtime.
            let files = Arc::clone(&self.files);
            let (told, released) = tokio::sync::oneshot::channel();
            self.writes.aside(move || {
                files.release();
                let _ = told.send(());
            });
            let _ = released.await;
        } else {
            self.files.release();
        }
        if let Some(tee) = self.tee() {
            tee.forget();
        }
    }

    // `forget` for a test off the async runtime.
    #[cfg(test)]
    pub(crate) fn forget_now(&self) {
        drop(self.unpark());
        if let Some(barrier) = self.writes.retire() {
            barrier.wait_aside();
        }
        self.files.release();
        if let Some(tee) = self.tee() {
            tee.forget();
        }
    }

    #[cfg(test)]
    pub(crate) fn writes(&self) -> &Writes {
        &self.writes
    }

    // Move the files, as `Files::relocate` does, once every write queued
    // for them where they are has been written: those after go where they
    // went. For a thread that may wait on a disk.
    // Pieces handed over while it lasts are kept, and queued as it ends.
    // `shut` says whether the files come out of it shut to reads
    // (`Files::relocate`).
    pub(crate) fn relocate<T, E>(
        &self,
        relocate: impl FnOnce(&Location) -> Result<(Location, T), E>,
        shut: impl FnOnce(Result<&T, &E>) -> bool,
    ) -> Result<T, E> {
        self.begin_move();
        let moved = self.files.relocate(
            |dir| {
                if !self.writes.drain() {
                    tracing::warn!(dir = %dir, "a torrent's files moved with pieces queued for them unwritten");
                }
                self.own_none();
                let (to, outcome) = relocate(dir)?;
                self.writes.moved(&to);
                Ok((to, outcome))
            },
            // Files that come out shut are vouched for by nothing saved:
            // the pieces kept for the next run say so (`kept`), and that
            // run checks them all, until a check of every piece has found
            // them. Said while the move still holds the files, so no
            // checkpoint finds them moved and the pieces vouched for.
            |ended| {
                let shut = shut(ended);
                if shut {
                    self.unvouch();
                }
                shut
            },
        );
        // And files shut by a move before this one stay unvouched for.
        if self.files.is_shut() {
            self.unvouch();
        }
        // A move may copy the files, and a copy keeps no time: every file
        // it has bytes of has its time taken again where it is now.
        if moved.is_ok() {
            self.have().all_written();
        }
        self.end_move();
        moved
    }

    // Rename the files `changes` names, as `Files::rename` does, once every
    // write queued for them under their old names has been written: those
    // after go to the new names. For a thread that may wait on a disk.
    // Pieces handed over while it lasts are kept, and queued as it ends,
    // as a move's are. `record` keeps the new names before any read or
    // write is let through under them.
    pub(crate) fn rename(
        &self,
        changes: &[(usize, String)],
        outputs: &[String],
        shared: impl Fn(&Location, &[Location]) -> Result<Shared, Doubt>,
        folders: &Protected,
        record: impl FnOnce(
            &crate::torrents::rename::Done<'_>,
        ) -> Result<(), crate::torrents::rename::RenameRefusal>,
    ) -> Result<(), crate::torrents::rename::RenameRefusal> {
        self.begin_move();
        let renamed = self.files.rename(
            changes,
            outputs,
            shared,
            folders,
            || {
                if !self.writes.drain() {
                    tracing::warn!(
                        "a torrent's files were renamed with pieces queued for them unwritten"
                    );
                }
                // What is at the new names is looked at before it is written.
                for (file, _) in changes {
                    if let Some(own) = self.own.get(*file) {
                        own.store(false, Ordering::Release);
                    }
                }
                self.listers_anew();
            },
            record,
        );
        self.end_move();
        renamed
    }

    // Whether the store vouches for none of its pieces: a check of every
    // piece has yet to find them.
    pub(crate) fn unvouched(&self) -> bool {
        self.have().unchecked.any()
    }

    // The store vouches for none of its pieces from here, until a check of
    // every piece has found them: the pieces kept for the next run say so
    // (`kept`). It forgets none; that is `check_every_piece`.
    pub(crate) fn unvouch(&self) {
        self.have().unchecked.fill(true);
    }

    // The files are under `to` from now on, moved by no one: a torrent held
    // for its files, which writes nothing. Its writes go there when it
    // does.
    pub(crate) fn place(&self, to: Location) {
        self.begin_move();
        self.files
            .relocate(
                |_| {
                    self.writes.placed(&to);
                    self.own_none();
                    Ok::<_, !>((to.clone(), ()))
                },
                |_| false,
            )
            .unwrap_or_else(|never| match never {});
        self.have().all_written();
        self.end_move();
    }

    // Every piece is forgotten, every handle let go, and the folder followed
    // from where it leads now, once `keep` kept that. Until then a folder that
    // led elsewhere still does, so nothing of it is read or written with a
    // piece had from before. For a torrent in no session, on a thread that may
    // wait on a disk.
    pub(crate) fn follow_anew<E>(
        &self,
        keep: impl FnOnce(Option<&Location>) -> Result<(), E>,
    ) -> Result<(), E> {
        self.begin_move();
        if !self.writes.drain() {
            tracing::warn!("a torrent is checked again with pieces queued for its files unwritten");
        }
        self.check_every_piece();
        self.files.release();
        let kept = self.files.folder().record_anew_once(keep);
        self.have().all_written();
        self.end_move();
        kept
    }

    // A move begins: from here no piece handed over waits for the files,
    // it is kept until the move ends. Said before the files are taken, so a
    // piece handed over before it is queued under them first. One torrent's
    // moves never overlap: the service refuses a move while one is under
    // way. The copy of a file with another name on the disk holds them as a
    // move does, and may overlap one.
    fn begin_move(&self) {
        lock(&self.moves).holds += 1;
    }

    // The move ended, the files where they now are: the pieces kept while
    // it lasted are queued for them, in the order they were handed over,
    // and those handed over meanwhile behind them, each once every file it
    // is written to is the torrent's own. On the thread that moved, which
    // may wait on a disk.
    fn end_move(&self) {
        loop {
            let (parked, given_up) = {
                let mut moves = lock(&self.moves);
                if moves.parked.is_empty() {
                    moves.holds -= 1;
                    return;
                }
                (std::mem::take(&mut moves.parked), moves.given_up)
            };
            for mut parked in parked {
                let ready = self.ready(&parked, given_up);
                // Given up meanwhile: not written, and dropped untold.
                if self.gave_up(given_up) {
                    continue;
                }
                let (aside, placed) = match ready {
                    Ok(ready) => ready,
                    Err(error) => {
                        (parked.done)(Err(error.into()));
                        continue;
                    }
                };
                // Counted on the volume the files left: given back there,
                // and counted where they are as its writes fit.
                let paying = match self.writes.pay(parked.paid.take()) {
                    Ok(paying) => paying,
                    Err(elsewhere) => {
                        drop(elsewhere);
                        self.paying_unpaid()
                    }
                };
                self.queue_piece(&placed, paying, parked, &aside);
            }
        }
    }

    // The files set aside, and the files where they are, once each the piece
    // or block is written to is the torrent's own, and no other torrent's
    // too.
    fn ready(
        &self,
        parked: &Parked,
        given_up: u64,
    ) -> io::Result<(RwLockReadGuard<'_, Arc<Vec<bool>>>, Placed<'_>)> {
        // Those not there, each where it was looked for: the write makes it,
        // and the next one looks at what is there then.
        let mut absent: Vec<(usize, Location)> = Vec::new();
        loop {
            // Asked with nothing held: the answer may take the database.
            let listed = self.look()?;
            let aside = self.aside();
            if let Some(other) = self.piece_listed(&listed, parked.piece, &aside) {
                return Err(io::Error::other(
                    self.faulted(LinkedFault::ListedByAnother { other }),
                ));
            }
            let placed = self.files.placed();
            // Let go meanwhile: asked again, of where the files are now.
            if self.listers().is_none() {
                continue;
            }
            absent.retain(|(file, at)| placed.path(*file).is_ok_and(|now| now == *at));
            let made = |file: usize| absent.iter().any(|(absent, _)| *absent == file);
            let Some(file) = self.not_own(parked, &aside, made) else {
                return Ok((aside, placed));
            };
            // Not held while a file is copied: a read waits for neither.
            drop(aside);
            if self.own_file(&placed, file, given_up)? == Names::NotThere {
                absent.push((file, placed.path(file)?));
            }
        }
    }

    // A file the piece or block is written to that is not known to be the
    // torrent's own yet, with the files of `aside` set aside, but for one
    // the write is to make (`made`).
    fn not_own(
        &self,
        parked: &Parked,
        aside: &[bool],
        made: impl Fn(usize) -> bool,
    ) -> Option<usize> {
        let written = |file: usize| {
            self.layout.file(file).is_some_and(|file| !file.padding)
                && !aside.get(file).copied().unwrap_or(false)
                && !self.own[file].load(Ordering::Acquire)
                && !made(file)
        };
        match parked.block {
            Some(block) => Some(block.file).filter(|file| written(*file)),
            None => self
                .layout
                .spans(parked.piece)
                .iter()
                .map(|span| span.file)
                .find(|file| written(*file)),
        }
    }

    // The file is the torrent's own from here: one with another name on the
    // disk, a hard link of it, is copied first and the copy takes its place,
    // so no byte of the torrent's reaches the other. One look when it has
    // none, once a run. An error leaves it as it was, to be looked at again,
    // and so is one that is not there: whatever is at its path at a later
    // write is not known to be its own. For a thread that may wait on a
    // disk.
    fn own_file(&self, placed: &Placed<'_>, file: usize, given_up: u64) -> io::Result<Names> {
        if self.own[file].load(Ordering::Acquire) {
            return Ok(Names::One);
        }
        let go_on = || match self.gave_up(given_up) || self.writes.retired() {
            true => Err(GivenUp::Copy.into()),
            false => Ok(()),
        };
        let names = self.writes.own(
            file,
            &placed.place(file)?,
            go_on,
            |bytes| self.book_copy(bytes),
            || placed.let_go(file),
        )?;
        match names {
            Names::NotThere => return Ok(names),
            Names::One => {}
            Names::Copied => {
                placed.renew(file);
                if let Some(Ok(listed)) = self.listers()
                    && let Some(partners) = listed.partners.get(&file)
                {
                    self.neighbours.renew(partners);
                }
                // Another file, with a time of its own.
                self.have().wrote([file]);
            }
        }
        self.own[file].store(true, Ordering::Release);
        Ok(names)
    }

    // A torrent whose pieces are booked nowhere books no copy either.
    fn book_copy(&self, bytes: u64) -> io::Result<Booked> {
        match self.room.get().and_then(std::sync::Weak::upgrade) {
            Some(room) => room.book_copy(bytes),
            None => Ok(Booked::none()),
        }
    }

    // The copies of its files with another name are booked on `room` from
    // now, for good.
    pub(crate) fn books_on(&self, room: &Arc<Room>) {
        let _ = self.room.set(Arc::downgrade(room));
    }

    // `own_file` for each of `files` it may write, none of which another
    // torrent lists, the pieces handed over meanwhile kept and queued after.
    fn own_files(&self, files: Vec<usize>) -> io::Result<()> {
        if files.is_empty() {
            return Ok(());
        }
        loop {
            let listed = self.look()?;
            self.none_listed(&listed, &files)?;
            if files
                .iter()
                .all(|file| self.own[*file].load(Ordering::Acquire))
            {
                return Ok(());
            }
            self.begin_move();
            let given_up = lock(&self.moves).given_up;
            let policy = self.policy();
            let owned = {
                let placed = self.files.placed();
                // Let go meanwhile: asked again, of where they are now.
                self.listers().is_some().then(|| {
                    files
                        .iter()
                        .filter(|file| !policy.links(**file))
                        .try_for_each(|file| self.own_file(&placed, *file, given_up).map(drop))
                })
            };
            self.end_move();
            if let Some(owned) = owned {
                return owned;
            }
        }
    }

    // The refusal of a write to `files`, when another torrent lists one the
    // torrent may write otherwise.
    fn none_listed(&self, listed: &Listed, files: &[usize]) -> io::Result<()> {
        let policy = self.policy();
        let other = files
            .iter()
            .filter(|file| !policy.links(**file))
            .find_map(|file| listed.by.get(file).copied());
        match other {
            Some(other) => Err(io::Error::other(
                self.faulted(LinkedFault::ListedByAnother { other }),
            )),
            None => Ok(()),
        }
    }

    // Every file is looked at again before it is next written, and who else
    // lists it asked again.
    fn own_none(&self) {
        self.listers_anew();
        for own in &self.own {
            own.store(false, Ordering::Release);
        }
    }

    // Whether the pieces kept were given up since `given_up` was read.
    fn gave_up(&self, given_up: u64) -> bool {
        lock(&self.moves).given_up != given_up
    }

    // The pieces kept for a move that will not be written: given up with
    // the torrent's writes.
    fn unpark(&self) -> VecDeque<Parked> {
        let mut moves = lock(&self.moves);
        moves.given_up += 1;
        std::mem::take(&mut moves.parked)
    }

    // The piece handed to the writer of its files' volume, paid out of
    // `paid`: its shares of files set aside are kept in the side store
    // instead, once the rest is written, in the same turn on the writer.
    // Then it is had, and then it goes on to the tee, off the writer. `done`
    // hears after all of it, or hears the error of a write that failed, or
    // is dropped when the writes were given up.
    //
    // While the files move, the piece is kept instead, and queued when the
    // move ends. So is one with bytes of a file not yet known to be the
    // torrent's own, until it is. A piece whose room was counted on a volume its files are no
    // longer on is handed back: queued here, it would stand still until the
    // volume they are on has room for it.
    //
    // Every write of a piece or a block comes through here: one of a piece
    // with bytes of a file it may not write goes no further, and `done`
    // hears why.
    fn hand_over(&self, parked: Parked) -> Handed {
        if self.piece_linked(parked.piece) {
            let refused = self.faulted(LinkedFault::Write);
            (parked.done)(Err(refused.into()));
            return Handed::Taken;
        }
        // Taken before the files, as a change of them takes the two.
        let aside = self.aside();
        let listed = self.listers();
        let refused = match &listed {
            Some(Ok(listed)) => self
                .piece_listed(listed, parked.piece, &aside)
                .map(|other| {
                    io::Error::other(self.faulted(LinkedFault::ListedByAnother { other }))
                }),
            Some(Err(unknown)) => Some((*unknown).into()),
            None => None,
        };
        if let Some(refused) = refused {
            drop(aside);
            (parked.done)(Err(refused.into()));
            return Handed::Taken;
        }
        let mut moves = lock(&self.moves);
        // A torrent gone writes nothing, and keeps nothing to queue.
        if self.writes.retired() {
            return Handed::Taken;
        }
        if moves.holds > 0 {
            moves.parked.push_back(parked);
            return Handed::Taken;
        }
        // Read again: a move may have ended since, its files elsewhere.
        if self.listers().is_none() || self.not_own(&parked, &aside, |_| false).is_some() {
            moves.holds += 1;
            moves.parked.push_back(parked);
            return Handed::Held;
        }
        // Not waited for: a move says it begins before it takes the files.
        let placed = self.files.placed();
        drop(moves);
        let mut parked = parked;
        let paying = match self.writes.pay(parked.paid.take()) {
            Ok(paying) => paying,
            Err(elsewhere) => {
                parked.paid = Some(elsewhere);
                return Handed::Elsewhere(parked);
            }
        };
        self.queue_piece(&placed, paying, parked, &aside);
        Handed::Taken
    }

    // `hand_over` of a piece with nothing paid, on a thread that may wait on
    // a disk: files held for it are let go here.
    fn hand_over_here(&self, parked: Parked) {
        match self.hand_over(parked) {
            Handed::Held => self.end_move(),
            // Nothing paid: it never waits for room it holds elsewhere.
            Handed::Taken | Handed::Elsewhere(_) => {}
        }
    }

    // Nothing paid: each write is counted as it fits.
    fn paying_unpaid(&self) -> Paying {
        match self.writes.pay(None) {
            Ok(paying) => paying,
            Err(_) => unreachable!("nothing paid is counted nowhere"),
        }
    }

    // The piece's writes queued for the files where `placed` has them,
    // paid out of `paying`.
    fn queue_piece(
        &self,
        placed: &Placed<'_>,
        paying: Paying,
        parked: Parked,
        aside: &Arc<Vec<bool>>,
    ) {
        let Parked {
            piece,
            held,
            done,
            block,
            ..
        } = parked;
        if let Some(block) = block {
            let arrived = Arrived {
                piece,
                held,
                block,
                done,
            };
            return self.queue_block(placed, paying, arrived, aside);
        }
        // The torrents made in place of these files hear of each write.
        let mut over = Vec::new();
        self.writes.queue_paying(paying, move |batch| {
            let mut kept: Option<Arc<Vec<bool>>> = None;
            for span in self.layout.spans(piece) {
                if self.layout.file(span.file).is_none_or(|file| file.padding) {
                    continue;
                }
                if aside.get(span.file).copied().unwrap_or(false) {
                    if kept.is_none() {
                        kept = Some(Arc::clone(aside));
                    }
                    continue;
                }
                let at = span.at as usize;
                let len = span.range.len() as usize;
                placed.count_write(span.file, span.range.start, len);
                over.extend(self.writing_over(span.file, span.range.start..span.range.end));
                batch.write(
                    span.file,
                    span.range.start,
                    held.slice(at..at + len),
                    || {
                        placed.place(span.file).unwrap_or_else(|_| Place {
                            path: Location::local(""),
                            within: Arc::new(Location::local("").into()),
                        })
                    },
                );
            }
            let have = Arc::clone(&self.have);
            let side = Arc::clone(&self.side);
            let layout = Arc::clone(&self.layout);
            let tee = Arc::clone(&self.tee);
            let writes = self.writes.clone();
            batch.then(done, move |done| {
                drop(over);
                if let Some(aside) = kept
                    && let Err(error) = lock(&side).keep(piece, &held, &aside)
                {
                    return done(Err(error.into()));
                }
                let whole = {
                    let mut have = lock(&have);
                    have.set(&layout, piece, true);
                    have.count == layout.piece_count()
                };
                // What may stand still runs off the writer. The tee is the
                // one the store holds as the piece is had, none once its
                // unpacking is over.
                match held_tee(&tee) {
                    Some(tee) => writes.clone().aside(move || {
                        tee.deliver(piece, &held);
                        if whole {
                            writes.let_go();
                        }
                        done(Ok(()));
                    }),
                    None if whole => writes.clone().aside(move || {
                        writes.let_go();
                        done(Ok(()));
                    }),
                    None => done(Ok(())),
                }
            });
        });
    }

    // A block of a piece written as it arrives, queued for its file where
    // `placed` has it, or, when its file is set aside, for the piece's slot
    // in the side store, on the writer in the same turn. Nothing is had
    // yet: the piece is, once it verified (`sealed`).
    fn queue_block(
        &self,
        placed: &Placed<'_>,
        paying: Paying,
        arrived: Arrived,
        aside: &Arc<Vec<bool>>,
    ) {
        let Arrived {
            piece,
            held,
            block,
            done,
        } = arrived;
        let set_aside = aside.get(block.file).copied().unwrap_or(false);
        let aside = Arc::clone(aside);
        let mut over = Vec::new();
        self.writes.queue_paying(paying, move |batch| {
            if !set_aside {
                over =
                    self.writing_over(block.file, block.offset..block.offset + held.len() as u64);
                placed.count_write(block.file, block.offset, held.len());
                batch.write(block.file, block.offset, held.clone(), || {
                    placed.place(block.file).unwrap_or_else(|_| Place {
                        path: Location::local(""),
                        within: Arc::new(Location::local("").into()),
                    })
                });
            }
            let side = Arc::clone(&self.side);
            batch.then(done, move |done| {
                drop(over);
                if set_aside {
                    let kept = lock(&side).keep_block(piece, block.at, &held, &aside);
                    return done(kept.map_err(anyhow::Error::from));
                }
                done(Ok(()))
            });
        });
    }

    // The piece's archive shares read back from disk for the tee, holding
    // `room` until it took them.
    fn read_back(&self, piece: u32, room: HeldRoom) {
        if let Some(tee) = self.tee() {
            let read = |file: usize, offset: u64, out: &mut [u8]| {
                self.read_in(&self.aside(), file, offset, out)
            };
            if let Err(error) = tee.read_back(piece, Some(room), read) {
                tracing::warn!(piece, error = %error, "a verified piece could not be read back for unpacking");
            }
        }
    }
}

impl ReadsBack for TorrentStore {
    // The piece's waiting shares read again from the files, on the tee's own
    // task; still no room, and it waits again.
    fn read_back_again(&self, piece: u32) {
        if let Err(error) = self.replay(piece) {
            tracing::warn!(piece, error = %error, "a verified piece could not be read back for unpacking");
        }
    }
}

impl Pieces for TorrentStore {
    // Written to the files, then had, then on to the tee: a piece had is
    // on disk, and a share the tee took is had.
    //
    // A file set aside is never written: when the piece has a share of one,
    // the piece is kept whole in the side store, in the same pass, before
    // it is had (libtorrent `mmap_storage::writev`, mmap_storage.cpp:655-670
    // at v2.0.15).
    //
    // The writes are the writer's, on its own thread: this waits for them,
    // on a thread that may wait on a disk.
    fn verified(&self, piece: u32, held: &Bytes) -> anyhow::Result<()> {
        let (told, stored) = std::sync::mpsc::sync_channel(1);
        let parked = Parked {
            piece,
            held: held.clone(),
            paid: None,
            done: Box::new(move |written| {
                let _ = told.send(written);
            }),
            block: None,
        };
        self.hand_over_here(parked);
        stored.recv().unwrap_or_else(|_| {
            Err(anyhow::anyhow!(
                "the writes of piece {piece} were given up before it was written"
            ))
        })
    }

    // The same, the piece handed over without waiting: one that would
    // wait for its volume's room is handed over off this thread.
    fn store(self: Arc<Self>, piece: u32, held: Bytes, paid: Option<Paid>, done: Done) {
        let parked = Parked {
            piece,
            held,
            paid,
            done,
            block: None,
        };
        match self.hand_over(parked) {
            Handed::Taken => {}
            Handed::Held => {
                let store = Arc::clone(&self);
                self.writes.aside(move || store.end_move());
            }
            Handed::Elsewhere(mut parked) => {
                // Counted where its files were: given back there, and counted
                // where they are as its writes fit, off this thread.
                parked.paid = None;
                let store = Arc::clone(&self);
                self.writes.aside(move || store.hand_over_here(parked));
            }
        }
    }

    fn reserve(&self, bytes: u64, room: &Arc<Notify>) -> VolumeRoom {
        self.writes.reserve(bytes, room)
    }

    // On a blocking thread of the disk's runtime.
    fn aside(&self, run: Box<dyn FnOnce() + Send>) {
        self.writes.aside(run);
    }

    // A block goes the way a piece does, through the writer of its files'
    // volume, kept while the files move, and is counted on the volume as it
    // fits; this waits for it, on a thread that may wait on a disk. A file
    // set aside has the block kept in the piece's slot in the side store.
    fn write_block(
        &self,
        piece: u32,
        file: usize,
        offset: u64,
        at: u64,
        bytes: &[u8],
    ) -> anyhow::Result<()> {
        let (told, written) = std::sync::mpsc::sync_channel(1);
        let parked = Parked {
            piece,
            held: Bytes::copy_from_slice(bytes),
            paid: None,
            done: Box::new(move |result| {
                let _ = told.send(result);
            }),
            block: Some(BlockAt { file, offset, at }),
        };
        self.hand_over_here(parked);
        written.recv().unwrap_or_else(|_| {
            Err(anyhow::anyhow!(
                "the writes of piece {piece} were given up before a block of it was written"
            ))
        })
    }

    // A piece written block by block verified, every block on disk: its
    // slot in the side store is tagged, it is had, and it goes on to the
    // tee read back from disk, off this thread, with `room` held until the
    // tee took it.
    fn sealed(self: Arc<Self>, piece: u32, room: HeldRoom) -> anyhow::Result<()> {
        self.side().seal(piece)?;
        let whole = {
            let mut have = self.have();
            have.set(&self.layout, piece, true);
            have.count == self.layout.piece_count()
        };
        if self.tee().is_none() && !whole {
            return Ok(());
        }
        let store = Arc::clone(&self);
        self.writes.aside(move || {
            store.read_back(piece, room);
            if whole {
                store.writes.let_go();
            }
        });
        Ok(())
    }

    fn stop_writes(&self) {
        drop(self.unpark());
        drop(self.writes.abandon());
    }

    fn retired(&self) -> bool {
        self.writes.retired()
    }

    // A piece the side store keeps is dropped from it with the piece. One
    // with bytes of a file it may not write cannot be fetched again: the
    // error stops the torrent, and the next start checks every piece again.
    fn failed(&self, piece: u32) -> anyhow::Result<bool> {
        if self.piece_linked(piece) {
            self.unvouch();
            return Err(self.faulted(LinkedFault::Changed { piece }).into());
        }
        // It would be fetched and written: with bytes of a file another
        // torrent lists it stops the torrent here, the same way. Pieces are
        // hashed where the question may wait.
        if let Ok(listed) = self.look()
            && let Some(other) = self.piece_listed(&listed, piece, &self.aside())
        {
            self.unvouch();
            return Err(self.faulted(LinkedFault::ListedByAnother { other }).into());
        }
        self.side().drop_piece(piece)?;
        let mut have = self.have();
        if let Some(mut bit) = have.unchecked.get_mut(piece as usize) {
            bit.set(false);
        }
        have.rechecked(&self.layout, piece);
        Ok(have.set(&self.layout, piece, false))
    }

    fn checking(&self) -> anyhow::Result<bool> {
        Ok(self.check_every_piece())
    }

    // A check of the files reads a piece the tee waits on whole, and hands
    // it here as it hashed it: the tee takes it from that buffer, so the
    // files are not read for it again. The piece is had when the check
    // says `found`, after; a tee that took a piece the torrent then does
    // not have takes no second copy of it. A torrent whose pieces are
    // written block by block is checked a slice at a time, never a whole
    // piece held: the tee reads such a piece back once it is found.
    fn wants_hashed(&self, piece: u32) -> bool {
        self.tee()
            .is_some_and(|tee| !tee.writes_blocks() && tee.wants(piece))
    }

    fn hashed(&self, piece: u32, held: &Bytes) {
        if let Some(tee) = self.tee() {
            tee.deliver(piece, held);
        }
    }

    // Had again, and on to the tee from the files if it still waits on any
    // of it: a check that found files placed before the torrent was added
    // brings it what they hold.
    fn found(&self, piece: u32) -> anyhow::Result<bool> {
        let found = {
            let mut have = self.have();
            if let Some(mut bit) = have.unchecked.get_mut(piece as usize) {
                bit.set(false);
            }
            have.rechecked(&self.layout, piece);
            have.set(&self.layout, piece, true)
        };
        self.replay(piece)?;
        Ok(found)
    }

    // Room returned to the torrent's budget: the tee's read-backs waiting
    // for it go again.
    fn room_returned(&self) {
        if let Some(tee) = self.tee() {
            tee.room_returned();
        }
    }

    // The tee's plan chose with the torrent's write path, so its choice
    // holds; a torrent with no tee is judged by its piece length alone.
    fn writes_blocks(&self) -> Option<bool> {
        self.tee().map(|tee| tee.writes_blocks())
    }

    fn read(&self, file: usize, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.read_in(&self.aside(), file, offset, out)
    }

    fn will_read(&self, file: usize, offset: u64, len: u64) {
        self.files.will_read(file, offset, len);
    }

    fn read_turns(&self) -> weaver_torrent::storage::ReadTurns {
        self.writes.read_turns()
    }

    fn readv(&self, file: usize, mut offset: u64, outs: &mut [&mut [u8]]) -> io::Result<()> {
        let aside = self.aside();
        if !aside.get(file).copied().unwrap_or(false) {
            return self.files.readv(file, offset, outs);
        }
        for out in outs.iter_mut() {
            self.read_in(&aside, file, offset, out)?;
            offset += out.len() as u64;
        }
        Ok(())
    }

    // Only a file it has whole is made its full length, an empty one among
    // them: the others grow as their pieces are written, sparse, as
    // libtorrent leaves them, and a file already there that the torrent has
    // none of yet is left as it is.
    // A file set aside is never made.
    fn grow(&self, file: usize, length: u64) -> io::Result<()> {
        if self.layout.file(file).is_none_or(|file| file.padding)
            || self.aside().get(file).copied().unwrap_or(false)
        {
            return Ok(());
        }
        let whole = self
            .have()
            .file_have
            .get(file)
            .is_some_and(|have| *have >= length);
        if !whole {
            return Ok(());
        }
        if self.policy().links(file) {
            // At its length already, or never: it is not made so.
            let there = self.files.held_since(file).map(|(held, _)| held);
            return if there == Some(length) {
                Ok(())
            } else {
                self.may_write(file).map_err(io::Error::other)
            };
        }
        // One at its length already is not written to.
        if self
            .files
            .held_since(file)
            .is_none_or(|(held, _)| held < length)
        {
            self.own_files(vec![file])?;
        }
        let place = self.files.placed().place(file)?;
        let over = self.writing_over(file, 0..length);
        let grown = self.writes.grow(place, length);
        drop(over);
        if grown.is_ok() {
            // Made its length: its time is taken again.
            self.have().wrote([file]);
        }
        // A torrent with every piece holds its volume's writer no longer.
        if self.have().count == self.layout.piece_count() {
            self.writes.let_go();
        }
        grown
    }
}
