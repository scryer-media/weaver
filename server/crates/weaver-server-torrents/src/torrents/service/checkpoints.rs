// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::live::Live;
use super::{StateFault, TorrentService, state_error};
use crate::StateError;
use crate::jobs::JobId;
use crate::persistence::Database;
use crate::torrents::TorrentCounters;
use crate::torrents::files::Stamping;
use crate::torrents::persistence::TorrentsPersistenceInsertPlacedTorrentInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::saved_peers::{PeersDelta, PeersSaved};
use crate::torrents::store::{Kept, TorrentStore};
use crate::torrents::tee::Tee;
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;
use weaver_server_torrent_store::torrents::persistence::TorrentCheckpoint;
use weaver_torrent::ResumePeers;

// What the database holds of a torrent's ledger and peers, and when its
// peers were last taken.
pub(super) struct Ledger {
    // `None` while what it holds is not known: the next write is all of it.
    pub(super) written: Option<(TorrentCounters, ResumePeers)>,
    // When the peers were last taken from the session to be written.
    pub(super) peers_at_ms: i64,
    // When the ledger was last written: its times alone go unwritten until
    // TIMES_EVERY_MS has passed since.
    pub(super) times_at_ms: i64,
    // Set by a write that failed, so the next one writes all of it.
    pub(super) lost: Arc<AtomicBool>,
    // Moved by a write of how many times its download ended, or that its
    // unpacking is over, that failed: memory holds both ahead of the row,
    // and each checkpoint writes them again until one lands with no
    // failure since it was taken.
    pub(super) row_owed: Arc<AtomicU64>,
    // What the database holds of its saved peers and bans, as the last
    // write of them that landed left it: each save writes the difference
    // from it (`save_peers`).
    pub(super) saved: Arc<Mutex<PeersSaved>>,
}

// Writes `peers` by `write` as the difference from what the database holds
// of the torrent's (`saved`), and nothing of them when none: a save of one
// torrent, as [`save_peers_of`] writes many.
pub(super) fn save_peers<T>(
    saved: &Mutex<PeersSaved>,
    job_id: JobId,
    peers: Option<&ResumePeers>,
    write: impl FnOnce(Option<&PeersDelta>) -> Result<T, StateError>,
    landed: impl FnOnce(&T) -> bool,
) -> Result<T, StateError> {
    save_peers_of(
        &[(Some(saved), job_id, peers)],
        |mut reckoned| write(reckoned.pop().unwrap_or(Ok(None))?.as_ref()),
        landed,
    )
}

// What a save of a torrent's peers writes: the difference from what the
// database holds, none when it saves no peers, or why it could not be
// reckoned.
pub(super) type Reckoned = Result<Option<PeersDelta>, StateError>;

// One torrent's save of its peers: what the database holds of them, its
// job, and the peers to save.
pub(super) type PeersSave<'a> = (
    Option<&'a Mutex<PeersSaved>>,
    JobId,
    Option<&'a ResumePeers>,
);

// Writes by `write`, in one transaction, the saves of `saves`, each a
// torrent's: what the database holds of its peers and bans, its id and
// the peers to save. Each torrent with both is given to `write` as the
// difference from what it holds, in the order of `saves`; the others as
// none, and one whose difference could not be reckoned as why, for
// `write` to leave out alone. Every write of a torrent's peers comes here,
// and the writer runs a torrent's one after another, so each reckons, when
// it runs, from what the one before it left. Each lock is held only to
// read what it holds and to store what it holds next, never across
// `write`. Each one reckoned is not known from before `write` runs, and
// moves to what it wrote only once `write` has committed and `landed` says
// it wrote: one that failed, wrote nothing or never returned leaves each
// not known, and the next save of each writes all of it. One that could
// not be reckoned moves nothing.
pub(super) fn save_peers_of<T>(
    saves: &[PeersSave<'_>],
    write: impl FnOnce(Vec<Reckoned>) -> Result<T, StateError>,
    landed: impl FnOnce(&T) -> bool,
) -> Result<T, StateError> {
    let mut reckoned = Vec::with_capacity(saves.len());
    let mut moved = Vec::new();
    for &(saved, job_id, peers) in saves {
        let (Some(saved), Some(peers)) = (saved, peers) else {
            reckoned.push(Ok(None));
            continue;
        };
        let delta = {
            let mut held = super::locked(saved);
            let delta = weaver_server_torrent_store::torrents::persistence::stored(job_id.0)
                .and_then(|id| held.delta(id, peers));
            if delta.is_ok() {
                *held = PeersSaved::unknown();
            }
            delta
        };
        match delta {
            Ok((delta, after)) => {
                reckoned.push(Ok(Some(delta)));
                moved.push((saved, after));
            }
            Err(error) => reckoned.push(Err(error)),
        }
    }
    let result = write(reckoned);
    if matches!(&result, Ok(result) if landed(result)) {
        for (saved, after) in moved {
            *super::locked(saved) = after;
        }
    }
    result
}

// Writes by `write` the torrent's peers and bans whole with what else it
// writes (`set_torrent_metainfo`), on the torrent's lane as every write of
// them is, and moves what the database holds of them (`saved`) to `peers`
// once it has committed and says it wrote. One that failed or wrote
// nothing left the database as it was, and what it holds stays.
pub(super) fn save_peers_whole(
    saved: &Mutex<PeersSaved>,
    peers: Option<&ResumePeers>,
    write: impl FnOnce() -> Result<bool, StateError>,
) -> Result<bool, StateError> {
    let wrote = write()?;
    if let (true, Some(peers)) = (wrote, peers) {
        *super::locked(saved) = PeersSaved::written(peers);
    }
    Ok(wrote)
}

// The write of a ledger and peers taken from the torrent of `job_id`, as
// its lane runs it: true when the torrent was there to take it.
fn resume_write(
    job_id: JobId,
    resume: Resume,
) -> impl FnOnce(&Database) -> Result<bool, StateError> + Send + 'static {
    let Resume {
        counters,
        peers,
        saved,
        ..
    } = resume;
    move |db| {
        save_peers(
            &saved,
            job_id,
            peers.as_ref(),
            |peers| db.save_torrent_resume(job_id, counters.as_ref(), peers),
            |there| *there,
        )
    }
}

// The most torrents one checkpoint transaction writes. It bounds how long a
// batch holds the database's one writer, and what a batch holds in memory
// until it lands (each torrent's piece bitmap and peers), at a size where
// each statement still carries many torrents: a tick of 10,000 torrents is
// 157 transactions of about ten statements each, not 10,000.
const CHECKPOINT_BATCH: usize = 64;

// A write of a batch of checkpoints, given the torrents the writer left
// out.
trait CheckpointsWrite:
    FnOnce(&Database, &BTreeSet<JobId>) -> Result<(), StateError> + Send + 'static
{
}

impl<F> CheckpointsWrite for F where
    F: FnOnce(&Database, &BTreeSet<JobId>) -> Result<(), StateError> + Send + 'static
{
}

// The write of the checkpoints `taken` in one transaction, none when none
// changed, and a save of each to wait on, in the order taken. A failure
// writes none of them, and each torrent's saved peers and bans go unknown,
// so its next save writes all of them. The write is given the torrents the
// writer left out, whose earlier writes wait behind a checkpoint that is
// held or waiting to retry: it drops them before it reckons any peers, and
// tells each it was left out; the others are written and told on their
// own. A torrent whose peers could not be reckoned is told it failed, and
// the others are written without it.
fn checkpoints_write(
    taken: Vec<CheckpointTaken>,
) -> (Option<impl CheckpointsWrite>, Vec<CheckpointSave>) {
    let mut saves = Vec::with_capacity(taken.len());
    // Each torrent's checkpoint but its peers, its save of them, and the
    // save to tell, in the same order.
    let mut parts = Vec::new();
    let mut peers_of = Vec::new();
    let mut answers = Vec::new();
    for taken in taken {
        let CheckpointTaken {
            job_id,
            store,
            pieces,
            stamping,
            resume,
            row,
        } = taken;
        // Nothing changed since the last write: none is queued.
        if pieces.is_none() && stamping.is_none() && resume.is_none() && row.is_none() {
            saves.push(CheckpointSave {
                job_id,
                landed: None,
                lost: None,
                ledger: store.is_none(),
                pieces: None,
                row: None,
            });
            continue;
        }
        let (counters, peers, lost, saved) = resume.map_or((None, None, None, None), |resume| {
            (
                resume.counters,
                resume.peers,
                Some(resume.lost),
                Some(resume.saved),
            )
        });
        let owed = row
            .as_ref()
            .map(|row| (row.download_ends, row.unpack_over, row.unpack_end.clone()));
        let (landed, receiver) = oneshot::channel();
        saves.push(CheckpointSave {
            job_id,
            landed: Some(receiver),
            lost,
            ledger: store.is_none(),
            pieces: store.filter(|_| pieces.is_some() || stamping.is_some()),
            row,
        });
        parts.push((job_id, pieces, stamping, counters, owed));
        peers_of.push((saved, job_id, peers));
        answers.push(landed);
    }
    let write = (!parts.is_empty()).then_some(move |db: &Database, left_out: &BTreeSet<JobId>| {
        let mut kept = Vec::with_capacity(parts.len());
        for ((part, peers), landed) in parts.into_iter().zip(peers_of).zip(answers) {
            if left_out.contains(&part.0) {
                let _ = landed.send(Err(Unwritten::LeftOut));
            } else {
                kept.push((part, peers, landed));
            }
        }
        if kept.is_empty() {
            return Ok(());
        }
        let mut parts = Vec::with_capacity(kept.len());
        let mut peers_of = Vec::with_capacity(kept.len());
        let mut answers = Vec::with_capacity(kept.len());
        for (part, peers, landed) in kept {
            parts.push(part);
            peers_of.push(peers);
            answers.push(landed);
        }
        let saves: Vec<_> = peers_of
            .iter()
            .map(|(saved, job_id, peers)| (saved.as_deref(), *job_id, peers.as_ref()))
            .collect();
        // The answers of the torrents the transaction carries.
        let mut carried = Vec::with_capacity(answers.len());
        let result = save_peers_of(
            &saves,
            |reckoned| {
                let mut checkpoints = Vec::with_capacity(parts.len());
                for (((job_id, pieces, stamping, counters, row), peers), landed) in
                    parts.into_iter().zip(reckoned).zip(answers)
                {
                    // One whose peers could not be reckoned is refused
                    // alone; the others are written.
                    let peers = match peers {
                        Ok(peers) => peers,
                        Err(error) => {
                            let _ = landed.send(Err(Unwritten::Failed(error.into())));
                            continue;
                        }
                    };
                    checkpoints.push(TorrentCheckpoint {
                        job_id,
                        pieces,
                        // The files are looked at here, on the writer's
                        // own thread, not the runtime's: one look each,
                        // just before the write.
                        stamps: stamping.map_or_default(|stamping| stamping.look()),
                        counters,
                        peers,
                        row,
                    });
                    carried.push(landed);
                }
                if checkpoints.is_empty() {
                    return Ok(());
                }
                db.save_torrent_checkpoints(checkpoints).map(|_| ())
            },
            |_| true,
        );
        let answer = result.map_err(|error| Unwritten::Failed(error.into()));
        for landed in carried {
            let _ = landed.send(answer.clone());
        }
        // Each save is told; the failure is reported where it is waited
        // on, as a lane save's is.
        Ok(())
    });
    (write, saves)
}

// What the torrent's row lacks of memory, as a write that failed left it:
// how many times its download ended and whether its unpacking is over,
// both of which only go up, so a write of them never takes the row back.
pub(super) struct OwedRow {
    download_ends: u64,
    unpack_over: bool,
    // How its unpacking came out, written with the mark.
    unpack_end: Option<crate::torrents::UnpackEnd>,
    // The failures it covers: it settles them only if no other came since.
    seen: u64,
    owed: Arc<AtomicU64>,
}

impl OwedRow {
    pub(super) fn taken(
        download_ends: u64,
        unpack_over: bool,
        unpack_end: Option<&crate::torrents::UnpackEnd>,
        owed: &Arc<AtomicU64>,
    ) -> Option<Self> {
        let seen = owed.load(Ordering::Acquire);
        (seen > 0).then(|| Self {
            download_ends,
            unpack_over,
            unpack_end: unpack_end.cloned(),
            seen,
            owed: Arc::clone(owed),
        })
    }

    fn landed(&self) {
        let _ = self
            .owed
            .compare_exchange(self.seen, 0, Ordering::AcqRel, Ordering::Acquire);
    }
}

// A write of what changed in a torrent's ledger and peers.
pub struct Resume {
    pub counters: Option<TorrentCounters>,
    pub(super) peers: Option<ResumePeers>,
    pub(super) lost: Arc<AtomicBool>,
    // What the database holds of its peers and bans (`Ledger::saved`).
    pub(super) saved: Arc<Mutex<PeersSaved>>,
}

// Why a torrent's checkpoint was not written.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Unwritten {
    // The writer left it out: its earlier writes wait behind its job's
    // graph checkpoint. Not a failure; it is written at a later tick.
    LeftOut,
    // Its write failed, or could not be made.
    Failed(StateFault),
}

// What a write on a torrent's lane of the database's ordered writer saves,
// as the writer names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LaneSave {
    // Its ledger and peers.
    Resume,
    Checkpoint,
    // Many torrents' checkpoints, in one transaction.
    Checkpoints,
    // The failure of a checkpoint is forgotten.
    CheckpointLetGo,
    Metainfo,
    // What its unpacking placed, and how it came out.
    FinishUnpack,
    // The mark that its unpacking is over.
    UnpackOver,
}

impl LaneSave {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Resume => "torrent_resume",
            Self::Checkpoint => "torrent_checkpoint",
            Self::Checkpoints => "torrent_checkpoints",
            Self::CheckpointLetGo => "torrent_checkpoint_let_go",
            Self::Metainfo => "torrent_metainfo",
            Self::FinishUnpack => "finish_torrent_unpack",
            Self::UnpackOver => "torrent_unpack_over",
        }
    }
}

// A write of a torrent's checkpoint, with its ledger and peers when they
// changed, queued; `landed` is none when nothing changed.
pub(super) struct CheckpointSave {
    job_id: JobId,
    landed: Option<oneshot::Receiver<Result<(), Unwritten>>>,
    lost: Option<Arc<AtomicBool>>,
    // A save of the torrent's ledger and peers alone, taken with no store:
    // counted as a ledger written, not a checkpoint.
    ledger: bool,
    // The store whose pieces went with it, told when the write failed.
    pieces: Option<Arc<TorrentStore>>,
    // What it wrote again of the torrent's row, settled when it landed.
    row: Option<OwedRow>,
}

// A torrent's checkpoint as taken, to be queued before `live` is let go:
// the pieces it has unsaved, and its ledger and peers when they changed.
pub(super) struct CheckpointTaken {
    job_id: JobId,
    // The store whose pieces or file times go with it, if any do.
    store: Option<Arc<TorrentStore>>,
    pieces: Option<Kept>,
    // The files whose times go with them, taken on the database's lane.
    stamping: Option<Stamping>,
    resume: Option<Resume>,
    row: Option<OwedRow>,
}

impl CheckpointTaken {
    // A save of the ledger and peers `resume` took alone, to go in a batch
    // of checkpoints: no store, pieces, file times or row go with it.
    pub(super) fn ledger(job_id: JobId, resume: Resume) -> Self {
        Self {
            job_id,
            store: None,
            pieces: None,
            stamping: None,
            resume: Some(resume),
            row: None,
        }
    }

    // `later`, a take of the same torrent after this one, folded in: each
    // part `later` took replaces this one's. A batch writes one row a
    // torrent, so two takes of it go as one, as the later would have left
    // the database after both.
    fn fold(&mut self, later: CheckpointTaken) {
        debug_assert_eq!(self.job_id, later.job_id);
        let CheckpointTaken {
            job_id: _,
            store,
            pieces,
            stamping,
            resume,
            row,
        } = later;
        self.store = store.or(self.store.take());
        self.pieces = pieces.or(self.pieces.take());
        self.stamping = stamping.or(self.stamping.take());
        self.row = row.or(self.row.take());
        self.resume = match (self.resume.take(), resume) {
            (Some(earlier), Some(later)) => Some(Resume {
                counters: later.counters.or(earlier.counters),
                peers: later.peers.or(earlier.peers),
                lost: later.lost,
                saved: later.saved,
            }),
            (earlier, later) => later.or(earlier),
        };
    }
}

// The takes of `taken`, each torrent's folded into its first, in order.
fn folded(taken: Vec<CheckpointTaken>) -> Vec<CheckpointTaken> {
    let mut at: HashMap<JobId, usize> = HashMap::with_capacity(taken.len());
    let mut folded: Vec<CheckpointTaken> = Vec::with_capacity(taken.len());
    for taken in taken {
        match at.get(&taken.job_id) {
            Some(&index) => folded[index].fold(taken),
            None => {
                at.insert(taken.job_id, folded.len());
                folded.push(taken);
            }
        }
    }
    folded
}

// The torrent's checkpoint, taken: none when it has no store.
pub(super) fn take_checkpoint(torrent: &mut Live, now: i64) -> Option<CheckpointTaken> {
    let job_id = torrent.record.job_id;
    let store = Arc::clone(torrent.store.as_ref()?);
    let pieces = store.unsaved();
    let stamping = store.stamping();
    torrent.settle(now);
    let resume = torrent.take_resume(now, false);
    let row = torrent.owed_row();
    Some(CheckpointTaken {
        job_id,
        store: Some(store),
        pieces,
        stamping,
        resume,
        row,
    })
}

// A write of a torrent's ledger and peers, queued.
pub struct Landing {
    job_id: JobId,
    landed: oneshot::Receiver<Result<bool, Unwritten>>,
    lost: Arc<AtomicBool>,
}

impl TorrentService {
    // Write the checkpoints of `jobs`: each torrent's pieces with its
    // ledger. A tee checkpoints its job on its own, as a job of the
    // pipeline's does, once the bytes it took or their age make a write due.
    // The torrents are written together, a transaction a batch
    // ([`Self::queue_taken_checkpoints`]), queued before `live` is let go.
    pub async fn save_checkpoints(&self, jobs: BTreeSet<JobId>) {
        let now = self.inner.clock.unix_ms();
        let saves: Vec<CheckpointSave> = {
            let mut live = self.inner.live.lock().await;
            let taken: Vec<CheckpointTaken> = jobs
                .into_iter()
                .filter_map(|job_id| take_checkpoint(live.get_mut(&job_id)?, now))
                .collect();
            self.queue_taken_checkpoints(taken)
        };
        for save in saves {
            self.checkpoint_landed(save).await;
        }
    }

    // Queue a write of what changed in the torrent's ledger and peers
    // (libtorrent `torrent::write_resume_data`), in the step that takes it.
    // The one writer of both: every ban, every peer list and every ledger
    // goes through here under the torrent's lock.
    pub(super) fn queue_resume(
        &self,
        torrent: &mut Live,
        now: i64,
        at_once: bool,
    ) -> Option<Landing> {
        let resume = torrent.take_resume(now, at_once)?;
        Some(self.queue_taken_resume(torrent.record.job_id, resume))
    }

    // Queue the write of a ledger and peers taken from the torrent of
    // `job_id`. The caller took it under `live` and queues it before it lets
    // `live` go, so no later taking of the torrent's is queued first. It
    // goes as a write of the torrent's lane that the writer may leave out:
    // while the job's graph checkpoint is held or waits to retry, it is
    // told so at once instead of waiting behind it.
    pub(super) fn queue_taken_resume(&self, job_id: JobId, resume: Resume) -> Landing {
        let lost = Arc::clone(&resume.lost);
        let save = resume_write(job_id, resume);
        let (sent, landed) = oneshot::channel();
        if let Err(error) = self.inner.db.try_queue_jobs_write(
            &[job_id],
            LaneSave::Resume.as_str(),
            move |db, left_out| {
                let _ = sent.send(if left_out.contains(&job_id) {
                    Err(Unwritten::LeftOut)
                } else {
                    save(db).map_err(|error| Unwritten::Failed(state_error(error)))
                });
                Ok(())
            },
        ) {
            weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, error = %error, "could not queue a torrent's save");
        }
        Landing {
            job_id,
            landed,
            lost,
        }
    }

    // A torrent leaving for good: its checkpoint and its ledger and peers
    // queued on its lane behind every write of its job, a held graph
    // checkpoint among them, never left out, so they land before its
    // removal reads or deletes its rows.
    pub(super) fn queue_checkpoint_behind(
        &self,
        torrent: &mut Live,
        now: i64,
    ) -> Option<CheckpointSave> {
        let taken = take_checkpoint(torrent, now)?;
        let job_id = taken.job_id;
        let (write, mut saves) = checkpoints_write(vec![taken]);
        if let Some(write) = write
            && let Err(error) = self.inner.db.try_queue_job_write(
                job_id,
                LaneSave::Checkpoint.as_str(),
                move |db| write(db, &BTreeSet::new()),
            )
        {
            weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, error = %error, "could not queue a torrent's checkpoint");
        }
        Some(saves.remove(0))
    }

    pub(super) fn queue_resume_behind(&self, torrent: &mut Live, now: i64) -> Option<Landing> {
        let job_id = torrent.record.job_id;
        let resume = torrent.take_resume(now, true)?;
        let lost = Arc::clone(&resume.lost);
        let save = resume_write(job_id, resume);
        let (sent, landed) = oneshot::channel();
        if let Err(error) =
            self.inner
                .db
                .try_queue_job_write(job_id, LaneSave::Resume.as_str(), move |db| {
                    let _ =
                        sent.send(save(db).map_err(|error| Unwritten::Failed(state_error(error))));
                    Ok(())
                })
        {
            weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, error = %error, "could not queue a torrent's save");
        }
        Some(Landing {
            job_id,
            landed,
            lost,
        })
    }

    // Wait for a write of a torrent's ledger and peers to land. One not
    // written leaves what the database holds unknown, so the next writes
    // all of it. One left out is no failure: nothing is logged for it, and
    // it is due at the next tick, which writes it whole.
    pub async fn landed(&self, landing: Option<Landing>) -> Result<(), StateFault> {
        let Some(Landing {
            job_id,
            landed,
            lost,
        }) = landing
        else {
            return Ok(());
        };
        let result = match landed.await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(Unwritten::LeftOut)) => {
                lost.store(true, Ordering::Release);
                self.inner.signal.checkpoint_at_tick(job_id);
                return Ok(());
            }
            Ok(Err(Unwritten::Failed(error))) => Err(error),
            Err(error) => Err(error.into()),
        };
        match &result {
            Ok(()) => self
                .inner
                .written
                .send_modify(|written| written.ledgers += 1),
            Err(error) => {
                lost.store(true, Ordering::Release);
                weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, %error, "could not keep a torrent's ledger and peers");
            }
        }
        result
    }

    // Queue a save of a torrent's state on its job's lane of the database's
    // ordered writer (libtorrent sends every resume-data write of a torrent
    // through its disk job queue). The caller takes the state it saves in
    // the same step, with no await between, so saves land in the order
    // their states were taken: one taken later lands later, and the save of
    // a task stopped while it waits still lands before the next one. The
    // receiver has what the save returned once it has landed.
    pub(super) fn queue_save<T: Send + 'static>(
        &self,
        job_id: JobId,
        label: LaneSave,
        save: impl FnOnce(&Database) -> Result<T, StateError> + Send + 'static,
    ) -> oneshot::Receiver<Result<T, StateError>> {
        let (landed, receiver) = oneshot::channel();
        let label = label.as_str();
        if let Err(error) = self.inner.db.try_queue_job_write(job_id, label, move |db| {
            let _ = landed.send(save(db));
            Ok(())
        }) {
            weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, label, error = %error, "could not queue a torrent's save");
        }
        receiver
    }

    // Queue a write of the pieces the torrent has, with what changed in its
    // ledger and peers as they stand now, in one transaction: what a crash
    // recovers is the pieces and the counters of one moment. The ledger is
    // taken in the step that queues it, as every write of it is. Its tee's
    // checkpoint is written apart from it, as the pipeline writes its
    // jobs': a share the tee's checkpoint lacks of a piece kept here goes to
    // it again from the files at the next start. None when the torrent has
    // no store.
    pub(super) fn queue_checkpoint(&self, torrent: &mut Live, now: i64) -> Option<CheckpointSave> {
        Some(self.queue_taken_checkpoint(take_checkpoint(torrent, now)?))
    }

    // Queue a checkpoint taken by [`take_checkpoint`], as a batch of one
    // ([`Self::queue_taken_checkpoints`]): on the torrent's lane, left out
    // while the job's graph checkpoint is held or waits to retry.
    pub(super) fn queue_taken_checkpoint(&self, taken: CheckpointTaken) -> CheckpointSave {
        let mut saves = self.queue_taken_checkpoints(vec![taken]);
        saves.remove(0)
    }

    // Queue the checkpoints `taken`, of many torrents, in batches of at
    // most CHECKPOINT_BATCH, each one transaction. A batch is a write of
    // the lanes of the torrents it writes: it lands after every write of
    // theirs queued before it and before every one queued after it, as each
    // torrent's own saves would, and other jobs' writes run alongside it.
    // A torrent whose earlier writes wait behind its held checkpoint is left
    // out, and due again at the next tick; the others land without it. One
    // held each time it is taken is left out each time and writes nothing.
    // A ledger taken alone ([`CheckpointTaken::ledger`]) goes in the same
    // batch, and takes of one torrent go folded into one, in the place of
    // its first.
    pub(super) fn queue_taken_checkpoints(
        &self,
        taken: Vec<CheckpointTaken>,
    ) -> Vec<CheckpointSave> {
        let taken = folded(taken);
        let mut saves = Vec::with_capacity(taken.len());
        let mut taken = taken.into_iter().peekable();
        while taken.peek().is_some() {
            let batch: Vec<CheckpointTaken> = taken.by_ref().take(CHECKPOINT_BATCH).collect();
            let (write, batch) = checkpoints_write(batch);
            let jobs: Vec<JobId> = batch
                .iter()
                .filter(|save| save.landed.is_some())
                .map(|save| save.job_id)
                .collect();
            if let Some(write) = write
                && let Err(error) =
                    self.inner
                        .db
                        .try_queue_jobs_write(&jobs, LaneSave::Checkpoints.as_str(), write)
            {
                weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), error = %error, "could not queue the torrents' checkpoints");
            }
            saves.extend(batch);
        }
        saves
    }

    // Queue a checkpoint of the torrent's unpacking on a blocking thread:
    // it waits on the job, which an intake writing to disk may hold. Its
    // write goes at once when `force`, a stop's, once every object out for
    // its work is back; otherwise once it is due.
    pub async fn checkpoint_tee(&self, job_id: JobId, tee: Arc<Tee>, force: bool) {
        let queued = tokio::task::spawn_blocking(move || {
            if force {
                tee.checkpoint_stopped()
            } else {
                tee.checkpoint(false)
            }
        })
        .await;
        if let Ok(Err(error)) = queued {
            weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, error = %error, "could not checkpoint a torrent's unpacking");
        }
    }

    // Wait for a checkpoint's write to land. One not written leaves what
    // the database holds of the ledger unknown, so the next writes all of
    // it, and its pieces unsaved; what its row lacks stays owed, due at the
    // next tick, never at once. One left out is no failure: nothing is
    // logged for it, and it is due at the next tick. Only one written
    // counts as written.
    pub(super) async fn checkpoint_landed(&self, save: CheckpointSave) {
        let CheckpointSave {
            job_id,
            landed,
            lost,
            ledger,
            pieces,
            row,
        } = save;
        let unwritten = match landed {
            // A ledger with nothing to write is no save at all.
            None if ledger => return,
            None => None,
            Some(landed) => match landed.await {
                Ok(Ok(())) => None,
                Ok(Err(unwritten)) => Some(unwritten),
                Err(error) => Some(Unwritten::Failed(error.into())),
            },
        };
        let Some(unwritten) = unwritten else {
            if let Some(row) = &row {
                row.landed();
            }
            self.inner.written.send_modify(|written| {
                if lost.is_some() {
                    written.ledgers += 1;
                }
                if !ledger {
                    written.checkpoints += 1;
                }
            });
            return;
        };
        if let Some(lost) = lost {
            lost.store(true, Ordering::Release);
        }
        if let Some(store) = pieces {
            store.lost_saved();
        }
        match unwritten {
            Unwritten::LeftOut => self.inner.signal.checkpoint_at_tick(job_id),
            Unwritten::Failed(error) if ledger => {
                weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, %error, "could not keep a torrent's ledger and peers");
            }
            Unwritten::Failed(error) => {
                if row.is_some() {
                    self.inner.signal.checkpoint_at_tick(job_id);
                }
                weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, %error, "could not checkpoint a torrent");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::locked;
    use super::*;
    use weaver_torrent::Ban;

    fn peers(ban: &str, peer: &str) -> ResumePeers {
        ResumePeers {
            peers: vec![peer.parse().unwrap()],
            banned: vec![Ban::Operator(ban.parse().unwrap())],
            found: Vec::new(),
        }
    }

    // What the database holds moves only once a save lands: a save that
    // failed, or found no torrent, leaves it not known, and the next save
    // writes all of it; the one that lands moves it to what it wrote.
    #[test]
    fn a_failed_save_is_retried_whole() {
        let first = peers("10.0.0.9", "10.0.0.1:6881");
        let saved = Mutex::new(PeersSaved::written(&first));
        let next = peers("10.0.0.8", "10.0.0.2:6881");
        let (difference, _) = PeersSaved::written(&first).delta(1, &next).unwrap();
        let (whole, after) = PeersSaved::unknown().delta(1, &next).unwrap();
        assert_ne!(difference, whole);

        let mut sent = Vec::new();
        let failed = save_peers(
            &saved,
            JobId(1),
            Some(&next),
            |delta| {
                sent.push(delta.cloned());
                Err::<(), _>(StateError::Database("failed".into()))
            },
            |_| true,
        );
        assert!(failed.is_err());
        assert_eq!(*locked(&saved), PeersSaved::unknown());

        save_peers(
            &saved,
            JobId(1),
            Some(&next),
            |delta| {
                sent.push(delta.cloned());
                Ok(())
            },
            |_| true,
        )
        .unwrap();
        assert_eq!(sent, [Some(difference), Some(whole.clone())]);
        assert_eq!(*locked(&saved), after);

        // A save that wrote nothing, its torrent gone, moves nothing on.
        let gone = save_peers(
            &saved,
            JobId(1),
            Some(&first),
            |_| Ok(false),
            |there| *there,
        );
        assert!(!gone.unwrap());
        assert_eq!(*locked(&saved), PeersSaved::unknown());

        // A save without peers neither reads nor moves it.
        *locked(&saved) = after.clone();
        save_peers(
            &saved,
            JobId(1),
            None,
            |delta| {
                assert!(delta.is_none());
                Ok(())
            },
            |_| true,
        )
        .unwrap();
        assert_eq!(*locked(&saved), after);
    }

    // A save whose write commits and then never returns leaves what the
    // database holds of its peers not known, so the next save writes all
    // of them: what it held before the save is not kept past it.
    #[test]
    fn a_save_that_commits_and_never_returns_leaves_its_peers_unknown() {
        use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;

        let db = Database::open_in_memory().unwrap();
        let job_id = JobId(1);
        db.insert_torrent(&record(job_id), &[]).unwrap();
        let first = peers("10.0.0.9", "10.0.0.1:6881");
        let (whole, _) = PeersSaved::unknown().delta(1, &first).unwrap();
        assert!(db.save_torrent_peers(job_id, &whole).unwrap());
        let saved = Mutex::new(PeersSaved::written(&first));

        let next = peers("10.0.0.8", "10.0.0.2:6881");
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            save_peers(
                &saved,
                job_id,
                Some(&next),
                |delta| {
                    assert!(db.save_torrent_peers(job_id, delta.unwrap()).unwrap());
                    panic!("the save's write committed and did not return");
                },
                |_: &()| true,
            )
        }));
        assert!(unwound.is_err());
        assert_eq!(*locked(&saved), PeersSaved::unknown());

        // The next save of the first peers is whole, and lands as a restore
        // reads it.
        save_peers(
            &saved,
            job_id,
            Some(&first),
            |delta| db.save_torrent_peers(job_id, delta.unwrap()),
            |there| *there,
        )
        .unwrap();
        let (read, restored) = db.torrent_saved_peers(job_id).unwrap();
        assert_eq!(read, first);
        assert_eq!(*locked(&saved), restored);
    }

    // A batch with a torrent whose peers cannot be reckoned, more than a
    // torrent saves, refuses that torrent alone, as failed, and writes the
    // rest.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_torrent_whose_peers_cannot_be_reckoned_is_refused_alone() {
        use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
        use crate::torrents::queries::TorrentsQueries;

        let db = Database::open_in_memory().unwrap();
        let (job_id, other) = (JobId(1), JobId(2));
        db.insert_torrent(&record(job_id), &[]).unwrap();
        let mut second = record(other);
        second.infohash_v1 = Some([2; 20]);
        db.insert_torrent(&second, &[]).unwrap();
        let crowded = ResumePeers {
            peers: (0..=ResumePeers::MAX_PEERS)
                .map(|n| std::net::SocketAddr::new(std::net::Ipv4Addr::from(n as u32).into(), 1))
                .collect(),
            ..ResumePeers::default()
        };
        let refused = Arc::new(Mutex::new(PeersSaved::unknown()));
        let kept = peers("10.0.0.7", "10.0.0.3:6881");
        let other_saved = Arc::new(Mutex::new(PeersSaved::unknown()));
        let (write, saves) = checkpoints_write(vec![
            taken(job_id, 9, crowded, Arc::clone(&refused)),
            taken(other, 7, kept.clone(), Arc::clone(&other_saved)),
        ]);
        db.try_queue_jobs_write(&[job_id, other], "torrent_checkpoints", write.unwrap())
            .unwrap();
        let mut saves = saves.into_iter();
        let refused_save = saves.next().unwrap().landed.unwrap();
        let other_save = saves.next().unwrap().landed.unwrap();
        assert!(matches!(
            refused_save.await.unwrap(),
            Err(Unwritten::Failed(_))
        ));
        assert_eq!(other_save.await.unwrap(), Ok(()));
        let uploaded = |job_id| {
            db.get_torrent_counters(job_id)
                .unwrap()
                .map(|counters| counters.uploaded_bytes)
        };
        assert_ne!(uploaded(job_id), Some(9));
        assert_eq!(uploaded(other), Some(7));
        assert_eq!(*locked(&refused), PeersSaved::unknown());
        let (read, restored) = db.torrent_saved_peers(other).unwrap();
        assert_eq!(read, kept);
        assert_eq!(*locked(&other_saved), restored);
    }

    fn record(job_id: JobId) -> crate::torrents::TorrentRecord {
        use crate::torrents::{KeptIntent, TorrentIntent, TorrentRecord, TorrentSource};
        TorrentRecord {
            cross_seed: None,
            unpack_in_force: None,
            unpack_over: false,
            unpack_end: None,
            download_ends: 0,
            job_id,
            infohash_v1: Some([1; 20]),
            infohash_v2: None,
            name: "magnet".to_owned(),
            custom_name: None,
            source: TorrentSource::Magnet,
            metainfo: None,
            category_id: None,
            added_at_ms: 1_700_000_000_000,
            kept: KeptIntent::Intent(TorrentIntent::Resumed),
            forced: false,
            completed_at_ms: None,
            storage_dir: None,
            policy_override: None,
            unpack: None,
            metadata: Default::default(),
            upload_limit: None,
            download_limit: None,
            sequential: false,
            first_last_piece_first: false,
            super_seeding: false,
            i2p: false,
            save_path: None,
            content_layout: None,
            files_dir: None,
            seed_mode: false,
            move_to: None,
            queue_position: 1,
            pool_member: None,
            private: false,
        }
    }

    // A save of a torrent's peers and the whole write of them with its
    // metainfo, queued together on its lane while a gate holds it, land one
    // after the other: what memory holds of them after both is what a
    // restore reads.
    #[test]
    fn a_lane_save_and_the_metainfo_write_leave_memory_as_a_restore_reads() {
        use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;

        let db = Database::open_in_memory().unwrap();
        let job_id = JobId(1);
        db.insert_torrent(&record(job_id), &[]).unwrap();
        let saved = Arc::new(Mutex::new(PeersSaved::default()));
        let (open, gate) = std::sync::mpsc::channel::<()>();
        db.try_queue_job_write(job_id, "gate", move |_| {
            let _ = gate.recv();
            Ok(())
        })
        .unwrap();
        let (landed, landings) = std::sync::mpsc::channel();

        let save = resume_write(
            job_id,
            Resume {
                counters: None,
                peers: Some(peers("10.0.0.9", "10.0.0.1:6881")),
                lost: Arc::default(),
                saved: Arc::clone(&saved),
            },
        );
        let sent = landed.clone();
        db.try_queue_job_write(job_id, "torrent_resume", move |db| {
            let _ = sent.send(save(db));
            Ok(())
        })
        .unwrap();
        let whole = peers("10.0.0.8", "10.0.0.2:6881");
        let (into, written) = (Arc::clone(&saved), whole.clone());
        db.try_queue_job_write(job_id, "torrent_metainfo", move |db| {
            let _ = landed.send(save_peers_whole(&into, Some(&written), || {
                db.set_torrent_metainfo(
                    job_id,
                    Some([1; 20]),
                    None,
                    "magnet",
                    b"d4:infod4:name6:magnetee",
                    false,
                    Some("/torrents/magnet"),
                    None,
                    &[],
                    &[],
                    Some(&written),
                    &[],
                    &Default::default(),
                )
                .map(|paths| paths == crate::torrents::file_paths::PathsWritten::Written)
            }));
            Ok(())
        })
        .unwrap();
        open.send(()).unwrap();
        assert!(landings.recv().unwrap().unwrap());
        assert!(landings.recv().unwrap().unwrap());

        let (read, restored) = db.torrent_saved_peers(job_id).unwrap();
        assert_eq!(read, whole);
        assert_eq!(*locked(&saved), restored);
    }

    // Each ban's `made` in torrent 1's rows, in the order made.
    fn made(db: &Database) -> Vec<i64> {
        use crate::persistence::sql_runtime::SqlRuntime;
        let datastore = db.datastore();
        db.run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT made FROM torrent_bans WHERE job_id = 1 ORDER BY made",
                &[],
            )
            .await?;
            rows.iter().map(|row| row.i64("made")).collect()
        })
        .unwrap()
    }

    // A lane save of torrent 1's peers and then a checkpoint batch of them,
    // each a different change, queued behind a gate before either lands;
    // with `refused`, the lane save's transaction fails. After both, the
    // rows are what the batch saved, what memory holds of them is what a
    // restore reads, and each ban was made once, in order.
    fn two_saves_queued_before_either_lands(refused: bool) {
        use crate::persistence::sql_runtime::SqlRuntime;
        use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;

        let db = Database::open_in_memory().unwrap();
        let job_id = JobId(1);
        db.insert_torrent(&record(job_id), &[]).unwrap();
        let first = peers("10.0.0.9", "10.0.0.1:6881");
        let (whole, _) = PeersSaved::unknown().delta(1, &first).unwrap();
        assert!(db.save_torrent_peers(job_id, &whole).unwrap());
        let saved = Arc::new(Mutex::new(PeersSaved::written(&first)));
        if refused {
            // The lane save's ledger is refused, and its peers with it.
            let datastore = db.datastore();
            db.run_sql_blocking(async move {
                SqlRuntime::execute(
                    datastore.write_exec(),
                    "CREATE TRIGGER refuse_ledger BEFORE UPDATE ON torrent_counters \
                     BEGIN SELECT RAISE(ABORT, 'refused'); END",
                    &[],
                )
                .await?;
                Ok(())
            })
            .unwrap();
        }
        let (open, gate) = std::sync::mpsc::channel::<()>();
        db.try_queue_job_write(job_id, "gate", move |_| {
            let _ = gate.recv();
            Ok(())
        })
        .unwrap();

        // A ban added and the peer changed.
        let mut second = peers("10.0.0.9", "10.0.0.2:6881");
        second
            .banned
            .push(Ban::Operator("10.0.0.8".parse().unwrap()));
        let lane = resume_write(
            job_id,
            Resume {
                counters: Some(TorrentCounters::default()),
                peers: Some(second),
                lost: Arc::default(),
                saved: Arc::clone(&saved),
            },
        );
        let (landed, lane_landed) = std::sync::mpsc::channel();
        db.try_queue_job_write(job_id, "torrent_resume", move |db| {
            let _ = landed.send(lane(db));
            Ok(())
        })
        .unwrap();
        // The first ban gone, another added, and the peer changed again.
        let mut third = peers("10.0.0.8", "10.0.0.3:6881");
        third
            .banned
            .push(Ban::Operator("10.0.0.7".parse().unwrap()));
        let (write, mut batch) = checkpoints_write(vec![CheckpointTaken {
            job_id,
            store: None,
            pieces: None,
            stamping: None,
            resume: Some(Resume {
                counters: None,
                peers: Some(third.clone()),
                lost: Arc::default(),
                saved: Arc::clone(&saved),
            }),
            row: None,
        }]);
        let write = write.unwrap();
        db.try_queue_write("torrent_checkpoints", move |db| write(db, &BTreeSet::new()))
            .unwrap();
        open.send(()).unwrap();

        assert_eq!(lane_landed.recv().unwrap().is_err(), refused);
        let landing = batch.remove(0).landed.unwrap();
        assert_eq!(landing.blocking_recv().unwrap(), Ok(()));
        let (read, restored) = db.torrent_saved_peers(job_id).unwrap();
        assert_eq!(read, third);
        assert_eq!(*locked(&saved), restored);
        let made = made(&db);
        assert_eq!(made.len(), third.banned.len());
        assert!(made.windows(2).all(|pair| pair[0] < pair[1]), "{made:?}");
    }

    #[test]
    fn two_saves_of_a_torrent_queued_together_each_reckon_from_the_last() {
        two_saves_queued_before_either_lands(false);
    }

    #[test]
    fn a_failed_save_sends_the_save_queued_behind_it_whole() {
        two_saves_queued_before_either_lands(true);
    }

    // A graph checkpoint of `job_id` that the database refuses, queued and
    // waited on until it is held: the control that lets it go, and its end.
    async fn held_graph_checkpoint(
        db: &Database,
        job_id: JobId,
    ) -> (
        crate::persistence::checkpoint_write::CheckpointControl,
        oneshot::Receiver<Result<(), StateError>>,
    ) {
        use crate::jobs::graph_checkpoint::{Delta, NodeRow};
        use crate::persistence::checkpoint_write::{CheckpointControl, CheckpointWrite};
        use crate::persistence::sql_runtime::SqlRuntime;

        let datastore = db.datastore();
        db.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "CREATE TRIGGER refuse_graph BEFORE INSERT ON graph_nodes \
                 BEGIN SELECT RAISE(FAIL, 'refused'); END",
                &[],
            )
            .await?;
            Ok(())
        })
        .unwrap();
        let control = CheckpointControl::default();
        let held = control.clone();
        let (blocked, refused) = std::sync::mpsc::channel();
        let (finished, ended) = tokio::sync::oneshot::channel();
        db.try_queue_graph_checkpoint(job_id, move || CheckpointWrite {
            delta: Some(Arc::new(Delta {
                whole: true,
                nodes: std::collections::BTreeMap::from([(
                    0,
                    Some(NodeRow {
                        node: 0,
                        parent: None,
                        parent_member: None,
                        volumes: None,
                        window: None,
                        kind: "root".into(),
                        state: "open".into(),
                        reason: None,
                        facts_version: 1,
                        facts: vec![0],
                        winning_password: None,
                    }),
                )]),
                ..Delta::default()
            })),
            control: held,
            blocked: Box::new(move |_, _| {
                let _ = blocked.send(());
            }),
            finished: Box::new(move |result| {
                let _ = finished.send(result);
            }),
        })
        .unwrap();
        tokio::task::spawn_blocking(move || refused.recv().unwrap())
            .await
            .unwrap();
        // The checkpoint reports its end before its write returns and gives
        // up the job's lane and its pause: the end is answered once a marker
        // queued on that lane after it has run.
        let (lane_free, after) = tokio::sync::oneshot::channel();
        let db = db.clone();
        tokio::spawn(async move {
            let result = ended.await.unwrap();
            db.queue_job_writes_marker(job_id).unwrap().await.unwrap();
            let _ = lane_free.send(result);
        });
        (control, after)
    }

    // A checkpoint of `job_id`'s ledger, `uploaded_bytes` uploaded, and
    // `peers`, taken against what `saved` says the database holds.
    fn taken(
        job_id: JobId,
        uploaded_bytes: u64,
        peers: ResumePeers,
        saved: Arc<Mutex<PeersSaved>>,
    ) -> CheckpointTaken {
        CheckpointTaken {
            job_id,
            store: None,
            pieces: None,
            stamping: None,
            resume: Some(Resume {
                counters: Some(TorrentCounters {
                    uploaded_bytes,
                    ..TorrentCounters::default()
                }),
                peers: Some(peers),
                lost: Arc::default(),
                saved,
            }),
            row: None,
        }
    }

    // A lane save of torrent 1 queued behind its held graph checkpoint, and
    // then a checkpoint batch of torrents 1 and 2: torrent 2's values land
    // while the hold lasts, and torrent 1 is left out and told so. Once the checkpoint is let go the older save lands, and the
    // next batch writes torrent 1 whole, its newer ledger and peers over the
    // older save's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_lands_without_a_torrent_held_behind_its_checkpoint() {
        use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
        use crate::torrents::queries::TorrentsQueries;

        let db = Database::open_in_memory().unwrap();
        let (job_id, other) = (JobId(1), JobId(2));
        db.insert_torrent(&record(job_id), &[]).unwrap();
        let mut second = record(other);
        second.infohash_v1 = Some([2; 20]);
        db.insert_torrent(&second, &[]).unwrap();
        let (control, ended) = held_graph_checkpoint(&db, job_id).await;

        let saved = Arc::new(Mutex::new(PeersSaved::unknown()));
        let older = resume_write(
            job_id,
            Resume {
                counters: Some(TorrentCounters {
                    uploaded_bytes: 5,
                    ..TorrentCounters::default()
                }),
                peers: Some(peers("10.0.0.9", "10.0.0.1:6881")),
                lost: Arc::default(),
                saved: Arc::clone(&saved),
            },
        );
        let (older_landed, older_landing) = tokio::sync::oneshot::channel();
        db.try_queue_job_write(job_id, "torrent_resume", move |db| {
            let _ = older_landed.send(older(db));
            Ok(())
        })
        .unwrap();
        let newer = peers("10.0.0.8", "10.0.0.2:6881");
        let uploaded = |job_id| {
            db.get_torrent_counters(job_id)
                .unwrap()
                .map(|counters| counters.uploaded_bytes)
        };
        let (write, saves) = checkpoints_write(vec![
            taken(job_id, 9, newer.clone(), Arc::clone(&saved)),
            taken(
                other,
                7,
                peers("10.0.0.7", "10.0.0.3:6881"),
                Arc::new(Mutex::new(PeersSaved::unknown())),
            ),
        ]);
        db.try_queue_jobs_write(&[job_id, other], "torrent_checkpoints", write.unwrap())
            .unwrap();
        let mut saves = saves.into_iter();
        let held_save = saves.next().unwrap().landed.unwrap();
        let other_save = saves.next().unwrap().landed.unwrap();
        // Torrent 2 lands while torrent 1's checkpoint is still held.
        assert_eq!(other_save.await.unwrap(), Ok(()));
        assert_eq!(uploaded(other), Some(7));
        // Torrent 1 is told it was left out, which sends it down the lost
        // path; what memory holds of its peers did not move.
        assert_eq!(held_save.await.unwrap(), Err(Unwritten::LeftOut));
        assert_ne!(uploaded(job_id), Some(9));
        assert_eq!(*locked(&saved), PeersSaved::unknown());

        control.cancel();
        assert!(ended.await.unwrap().is_err());
        // The older save lands once the hold has ended, after the writer
        // has recorded the let-go checkpoint's failure, which then no
        // longer stands in a flush's way.
        assert!(older_landing.await.unwrap().unwrap());
        assert_eq!(uploaded(job_id), Some(5));
        db.forget_checkpoint_failure(job_id);
        db.flush_write_queue().await.unwrap();

        // Lost, torrent 1's next take is whole: its newer ledger and peers.
        let (write, saves) =
            checkpoints_write(vec![taken(job_id, 9, newer.clone(), Arc::clone(&saved))]);
        db.try_queue_jobs_write(&[job_id], "torrent_checkpoints", write.unwrap())
            .unwrap();
        for save in saves {
            assert_eq!(save.landed.unwrap().await.unwrap(), Ok(()));
        }
        assert_eq!(uploaded(job_id), Some(9));
        assert_eq!(uploaded(other), Some(7));
        let (read, restored) = db.torrent_saved_peers(job_id).unwrap();
        assert_eq!(read, newer);
        assert_eq!(*locked(&saved), restored);
    }

    // Torrent 1, its graph checkpoint held, is due again and again, each
    // time a batch of it alone, as the service queues them: each batch
    // leaves it out, writes nothing of it, tells it was left out, and ends
    // with its write, so after each the writer holds no write in flight but
    // the held checkpoint, and a write of no lane lands.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_torrent_held_across_due_marks_writes_nothing_and_holds_no_write() {
        use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
        use crate::torrents::queries::TorrentsQueries;

        let db = Database::open_in_memory().unwrap();
        let job_id = JobId(1);
        db.insert_torrent(&record(job_id), &[]).unwrap();
        let (control, ended) = held_graph_checkpoint(&db, job_id).await;
        let in_flight = db.writes_unfinished();
        assert_eq!(in_flight, 1);
        let before = db.get_torrent_counters(job_id).unwrap();
        let saved = Arc::new(Mutex::new(PeersSaved::unknown()));
        for uploaded in 1..=8 {
            let (write, saves) = checkpoints_write(vec![taken(
                job_id,
                uploaded,
                peers("10.0.0.9", "10.0.0.1:6881"),
                Arc::clone(&saved),
            )]);
            db.try_queue_jobs_write(&[job_id], "torrent_checkpoints", write.unwrap())
                .unwrap();
            for save in saves {
                assert_eq!(save.landed.unwrap().await.unwrap(), Err(Unwritten::LeftOut));
            }
            let (landed, landing) = oneshot::channel();
            db.try_queue_write("after", move |_| {
                let _ = landed.send(());
                Ok(())
            })
            .unwrap();
            landing.await.unwrap();
            assert_eq!(db.writes_unfinished(), in_flight);
            assert_eq!(db.get_torrent_counters(job_id).unwrap(), before);
            assert_eq!(*locked(&saved), PeersSaved::unknown());
        }
        assert_eq!(db.deepest_lane_tail(), 2);

        // Let go of, its failure is let go of on its lane, behind it.
        control.cancel();
        assert!(ended.await.unwrap().is_err());
        let (forgot, forgotten) = oneshot::channel();
        db.try_queue_job_write(job_id, "forget", move |db| {
            db.forget_checkpoint_failure(job_id);
            let _ = forgot.send(());
            Ok(())
        })
        .unwrap();
        forgotten.await.unwrap();
        db.flush_write_queue().await.unwrap();
        assert_eq!(db.writes_unfinished(), 0);
    }

    // With nothing held, the ledgers and checkpoints a tick takes land the
    // same rows in one batch as they did each written on its own lane:
    // the counters and saved peers of each torrent, over two ticks, one of
    // which takes a ledger and a checkpoint of the same torrent. As in one
    // walk, that checkpoint takes no peers: the ledger before it just took
    // them, so it finds them unchanged.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_of_ledgers_and_checkpoints_lands_the_rows_lane_saves_did() {
        use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
        use crate::torrents::queries::TorrentsQueries;

        let (job_id, other) = (JobId(1), JobId(2));
        let ticks = [
            vec![
                (job_id, 5, Some(peers("10.0.0.9", "10.0.0.1:6881")), true),
                (other, 7, Some(peers("10.0.0.7", "10.0.0.3:6881")), false),
            ],
            vec![
                (job_id, 6, Some(peers("10.0.0.8", "10.0.0.2:6881")), true),
                (job_id, 9, None, false),
                (other, 8, Some(peers("10.0.0.5", "10.0.0.3:6881")), true),
            ],
        ];
        let taken = |job, uploaded, peers: Option<ResumePeers>, saved| {
            let mut taken = taken(job, uploaded, ResumePeers::default(), saved);
            taken.resume.as_mut().unwrap().peers = peers;
            taken
        };
        let open = || {
            let db = Database::open_in_memory().unwrap();
            db.insert_torrent(&record(job_id), &[]).unwrap();
            let mut second = record(other);
            second.infohash_v1 = Some([2; 20]);
            db.insert_torrent(&second, &[]).unwrap();
            db
        };
        let (lanes, batched) = (open(), open());
        let saved = |_: JobId| Arc::new(Mutex::new(PeersSaved::unknown()));
        let (lane_saved, batch_saved) =
            ([saved(job_id), saved(other)], [saved(job_id), saved(other)]);
        let of = |saved: &[Arc<Mutex<PeersSaved>>; 2], job: JobId| {
            Arc::clone(&saved[usize::from(job != job_id)])
        };
        for tick in &ticks {
            // Each on its own lane, as the tick queued them: a ledger by
            // `resume_write`, a checkpoint by a batch of one.
            let mut landings = Vec::new();
            for (job, uploaded, peers, ledger) in tick.iter().cloned() {
                let taken = taken(job, uploaded, peers, of(&lane_saved, job));
                let (sent, landing) = oneshot::channel();
                if ledger {
                    let save = resume_write(job, taken.resume.unwrap());
                    lanes
                        .try_queue_job_write(job, "torrent_resume", move |db| {
                            let _ = sent.send(save(db).is_ok());
                            Ok(())
                        })
                        .unwrap();
                } else {
                    let (write, _) = checkpoints_write(vec![taken]);
                    let write = write.unwrap();
                    lanes
                        .try_queue_job_write(job, "torrent_checkpoint", move |db| {
                            let _ = sent.send(write(db, &BTreeSet::new()).is_ok());
                            Ok(())
                        })
                        .unwrap();
                }
                landings.push(landing);
            }
            for landing in landings {
                assert!(landing.await.unwrap());
            }
            // One batch of all of them, ledgers taken alone among them.
            let taken: Vec<CheckpointTaken> = tick
                .iter()
                .cloned()
                .map(|(job, uploaded, peers, ledger)| {
                    let taken = taken(job, uploaded, peers, of(&batch_saved, job));
                    match ledger {
                        true => CheckpointTaken::ledger(job, taken.resume.unwrap()),
                        false => taken,
                    }
                })
                .collect();
            let (write, saves) = checkpoints_write(folded(taken));
            batched
                .try_queue_jobs_write(&[job_id, other], "torrent_checkpoints", write.unwrap())
                .unwrap();
            for save in saves {
                assert_eq!(save.landed.unwrap().await.unwrap(), Ok(()));
            }
            for job in [job_id, other] {
                assert_eq!(
                    lanes.get_torrent_counters(job).unwrap(),
                    batched.get_torrent_counters(job).unwrap()
                );
                assert_eq!(
                    lanes.torrent_saved_peers(job).unwrap(),
                    batched.torrent_saved_peers(job).unwrap()
                );
                assert_eq!(
                    *locked(&of(&lane_saved, job)),
                    *locked(&of(&batch_saved, job))
                );
            }
        }
        assert_eq!(
            batched
                .get_torrent_counters(job_id)
                .unwrap()
                .unwrap()
                .uploaded_bytes,
            9
        );
    }
}
