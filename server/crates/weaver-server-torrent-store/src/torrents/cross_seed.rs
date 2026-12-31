// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The stored torrents as `weaver_server_cross_seed` asks after them: found
// through the file index, matched against their stored metainfo, and read
// through their own `Files`, a read turn of their volume at a time.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::lookup::{
    Ask, FileKey, Found, Metainfos, Walk, Walked, examine, groups,
};
use weaver_server_cross_seed::matcher::{Mode, Pairing};
pub use weaver_server_cross_seed::prover::Refusal;
use weaver_server_cross_seed::prover::{
    Checked, Proof, ReadCause, SearcheeFiles, SearcheeState, prove,
};
use weaver_server_cross_seed::torrent::Torrent;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, SqlTx, max_rows_for_engine};
use weaver_server_db::persistence::{ReadLabel, StateError, TorrentColumn};
use weaver_server_disk::operations::disk::beneath::BeneathError;
use weaver_server_disk::operations::disk::reader::TurnStop;
use weaver_server_disk::store::Location;
use weaver_torrent::storage::FilesShut;

use super::cross_place::{self, Owners};
use super::file_index::{
    FilesOf, IndexedFile, torrent_files_of_length_tx, torrent_files_of_root_tx,
};
use super::files::Files;
use super::model::CrossSeedSourceKind;
use super::persistence::stored;
use super::queries::{
    TorrentDatabase, TorrentsInternalQueries, binds, count, metainfo_among, opt_u64,
};
use super::service::LiveHeld;
use super::shared::{Doubt, shared_paths};
use super::snapshot::{BetweenReads, one_snapshot_tx};
use super::writes::TorrentDisk;

// The most one read takes: a run of blocks on a solid-state volume, and a
// whole piece where every read is a seek, up to a bound on what is held.
const READ_BYTES: usize = 1 << 20;
const SPINNING_READ_BYTES: usize = 16 << 20;

/// The torrents made from `source`'s files, after `after`, in the order of
/// their job ids: the binds are both, then the most to read.
pub const MADE_FROM_SQL: &str = "SELECT placed.job_id FROM torrent_cross_seeds placed \
       JOIN torrents ON torrents.job_id = placed.job_id \
      WHERE placed.source_job_id = {} AND placed.job_id > {} AND torrents.retiring IS NULL \
      ORDER BY placed.job_id LIMIT {}";
pub const COUNT_MADE_FROM_SQL: &str = "SELECT COUNT(*) AS made FROM torrent_cross_seeds placed \
       JOIN torrents ON torrents.job_id = placed.job_id \
      WHERE placed.source_job_id = {} AND torrents.retiring IS NULL";

/// Which torrents were made from which. One being removed is neither.
pub trait CrossSeedQueries {
    /// What each of `job_ids` was made from, for those whose source is still
    /// here: a torrent, or a Usenet job in the history.
    fn cross_seed_sources(
        &self,
        job_ids: &[JobId],
    ) -> Result<HashMap<JobId, (CrossSeedSourceKind, JobId)>, StateError>;
    /// At most `limit` of the torrents made from `source`, by job id, those
    /// after `after`.
    fn cross_seeds_of(
        &self,
        source: JobId,
        after: Option<JobId>,
        limit: usize,
    ) -> Result<Vec<JobId>, StateError>;
    fn count_cross_seeds_of(&self, source: JobId) -> Result<u64, StateError>;
}

impl<T: TorrentDatabase> CrossSeedQueries for T {
    fn cross_seed_sources(
        &self,
        job_ids: &[JobId],
    ) -> Result<HashMap<JobId, (CrossSeedSourceKind, JobId)>, StateError> {
        let ids = job_ids
            .iter()
            .map(|job_id| stored(job_id.0).map(SqlArg::I64))
            .collect::<Result<Vec<_>, _>>()?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let mut sources = HashMap::new();
            for ids in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT placed.job_id, torrents.job_id AS source_job_id, \
                                placed.usenet_job_id \
                           FROM torrent_cross_seeds placed \
                           LEFT JOIN torrents ON torrents.job_id = placed.source_job_id \
                            AND torrents.retiring IS NULL \
                          WHERE placed.job_id IN ({})",
                        binds(ids.len())
                    ),
                    ids,
                )
                .await?;
                for row in &rows {
                    let torrent = opt_u64(row, TorrentColumn::SourceJobId)?
                        .map(|id| (CrossSeedSourceKind::Torrent, JobId(id)));
                    let usenet = opt_u64(row, TorrentColumn::UsenetJobId)?
                        .map(|id| (CrossSeedSourceKind::Usenet, JobId(id)));
                    if let Some(source) = torrent.or(usenet) {
                        sources.insert(JobId(count(row, TorrentColumn::JobId)?), source);
                    }
                }
            }
            Ok(sources)
        })
    }

    fn cross_seeds_of(
        &self,
        source: JobId,
        after: Option<JobId>,
        limit: usize,
    ) -> Result<Vec<JobId>, StateError> {
        let args = [
            SqlArg::I64(stored(source.0)?),
            SqlArg::I64(after.map_or(Ok(-1), |after| stored(after.0))?),
            SqlArg::I64(i64::try_from(limit).unwrap_or(i64::MAX)),
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), MADE_FROM_SQL, &args)
                .await?
                .iter()
                .map(|row| count(row, TorrentColumn::JobId).map(JobId))
                .collect()
        })
    }

    fn count_cross_seeds_of(&self, source: JobId) -> Result<u64, StateError> {
        let args = [SqlArg::I64(stored(source.0)?)];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(datastore.read_exec(), COUNT_MADE_FROM_SQL, &args)
                .await?
                .map_or(Ok(0), |row| count(&row, TorrentColumn::Made))
        })
    }
}

// The most a candidate is remembered to be refused of: as many torrents as
// one look at it examines.
const MOST_REACHED: usize = weaver_server_cross_seed::lookup::DEFAULT_EXAMINED;

/// Why a candidate is no cross-seed of one torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceRefusal {
    /// It is not proven to have the files.
    Unproven(Refusal),
    /// Its files could not be placed for the candidate.
    Unplaced(cross_place::Refusal),
}

impl SourceRefusal {
    pub fn is_final(self) -> bool {
        match self {
            Self::Unproven(refusal) => refusal.is_final(),
            Self::Unplaced(refusal) => refusal.is_final(),
        }
    }
}

/// The torrents a candidate was found to be no cross-seed of, for good
/// while each stays as it is: what was read to find out is not read again
/// when the candidate is looked at again.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reached {
    mode: Mode,
    refused: Vec<(JobId, SourceRefusal)>,
}

impl Reached {
    /// What was reached stands for the pairings of one mode.
    pub fn in_mode(&mut self, mode: Mode) {
        if self.mode != mode {
            *self = Self {
                mode,
                refused: Vec::new(),
            };
        }
    }

    pub fn of(&self, source: JobId) -> Option<SourceRefusal> {
        self.refused
            .iter()
            .find(|(job_id, _)| *job_id == source)
            .map(|(_, refusal)| *refusal)
    }

    /// Kept when it is final, and while there is room.
    pub fn keep(&mut self, source: JobId, refusal: SourceRefusal) {
        if refusal.is_final() && self.of(source).is_none() && self.refused.len() < MOST_REACHED {
            self.refused.push((source, refusal));
        }
    }

    /// The torrents it was refused of.
    pub fn sources(&self) -> impl Iterator<Item = JobId> + '_ {
        self.refused.iter().map(|(job_id, _)| *job_id)
    }

    /// `source` is no longer as it was.
    pub fn forget(&mut self, source: JobId) {
        self.refused.retain(|(job_id, _)| *job_id != source);
    }
}

// The torrents of a database, by job.
pub struct StoredTorrents<'a, T>(pub &'a T);

impl<T: TorrentDatabase> StoredTorrents<'_, T> {
    // The metainfo kept for each of `jobs`, sealed as it is: one statement
    // per chunk of the bind limit. The caller bounds how many, or what they
    // come to (`torrent_sizes_of`).
    pub fn sealed(&self, jobs: &[JobId]) -> Result<HashMap<JobId, Vec<u8>>, StateError> {
        let ids = jobs
            .iter()
            .map(|job_id| stored(job_id.0).map(SqlArg::I64))
            .collect::<Result<Vec<_>, _>>()?;
        let datastore = self.0.borrow().datastore();
        self.0.borrow().run_sql_blocking_read(async move {
            let mut sealed = HashMap::with_capacity(ids.len());
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                sealed.extend(metainfo_among(&datastore, &binds(chunk.len()), chunk).await?);
            }
            Ok(sealed)
        })
    }

    // What `sealed`, kept for `job_id`, says. None for one that does not
    // decrypt or read: that torrent matches nothing, and the others still
    // may.
    pub fn opened(&self, job_id: JobId, sealed: Vec<u8>) -> Option<Torrent> {
        let metainfo = match super::sealed::open_metainfo(self.0.borrow().encryption_key(), sealed)
        {
            Ok(metainfo) => metainfo,
            Err(error) => {
                tracing::warn!(job_id = job_id.0, %error, "a torrent's stored metainfo does not decrypt, so nothing is matched against it");
                return None;
            }
        };
        Torrent::parse(&metainfo)
            .inspect_err(|error| {
                tracing::warn!(job_id = job_id.0, %error, "nothing is matched against a torrent");
            })
            .ok()
    }
}

// Whether a torrent, a job in the queue or one in history is `owner`, and
// whether a torrent here has files under `dir`, one being removed too: by
// its key, and by the index of what each holds.
impl<T: TorrentDatabase> Owners for StoredTorrents<'_, T> {
    fn known(&self, owner: Option<JobId>, dir: &Location) -> Result<bool, StateError> {
        if let Some(owner) = owner {
            let id = SqlArg::I64(stored(owner.0)?);
            let datastore = self.0.borrow().datastore();
            let stored = self.0.borrow().run_sql_blocking_read(async move {
                SqlRuntime::fetch_optional(
                    datastore.read_exec(),
                    "SELECT 1 AS found WHERE EXISTS (SELECT 1 FROM torrents WHERE job_id = {}) \
                        OR EXISTS (SELECT 1 FROM active_jobs WHERE job_id = {}) \
                        OR EXISTS (SELECT 1 FROM job_history WHERE job_id = {})",
                    &[id.clone(), id.clone(), id],
                )
                .await
                .map(|row| row.is_some())
            })?;
            if stored {
                return Ok(true);
            }
        }
        LiveHeld::any_under(self.0, dir)
    }

    fn listed(&self, owner: JobId, dir: &Location, files: &[Location]) -> Result<bool, Doubt> {
        shared_paths(self.0, owner, dir, files).map(|shared| !shared.is_empty())
    }
}

// The torrents a candidate may be matched to, each with its decision.
pub struct Alike {
    // Those whose download ended.
    pub ended: Found<JobId>,
    // Those whose download did not.
    pub unfinished: Found<JobId>,
}

// The stored torrents that may hold `candidate`'s files. The index is walked
// for those that ended and for those that did not in one snapshot, so one
// that goes from the one to the other meanwhile is found, and once. Their
// metainfo is read once the snapshot is over. `between` is between the walks.
pub fn alike<T: TorrentDatabase>(
    db: &T,
    candidate: &Torrent,
    mode: Mode,
    between: BetweenReads,
) -> Result<Alike, StateError> {
    let walk = Walk::of(candidate, None);
    let datastore = db.borrow().datastore();
    let [ended, unfinished] = db.borrow().run_sql_blocking_read(async move {
        SqlRuntime::run_read_transaction(&datastore, ReadLabel::CrossSeedLookup, |tx| {
            let (walk, between) = (walk.clone(), between.clone());
            Box::pin(async move {
                one_snapshot_tx(tx).await?;
                let ended = walked_tx(tx, FilesOf::Ended, walk.clone()).await?;
                between.pass().await;
                Ok([ended, walked_tx(tx, FilesOf::Unfinished, walk).await?])
            })
        })
        .await
    })?;
    let stored = StoredTorrents(db);
    let examined = |walked| examine(&stored, candidate, mode, walked);
    Ok(Alike {
        ended: examined(ended)?,
        unfinished: examined(unfinished)?,
    })
}

// `walk` to its end through the files of the torrents of `of`, in `tx`.
async fn walked_tx(
    tx: &mut SqlTx<'_>,
    of: FilesOf,
    mut walk: Walk<JobId>,
) -> Result<Walked<JobId>, StateError> {
    while let Some(Ask { key, after, limit }) = walk.ask() {
        let after = after.map(|(job_id, file)| IndexedFile { job_id, file });
        let files = match key {
            FileKey::Root { root, length } => {
                torrent_files_of_root_tx(tx, of, root.0, length, after, Some(limit)).await
            }
            FileKey::Length(length) => {
                torrent_files_of_length_tx(tx, of, length, after, Some(limit)).await
            }
        }?;
        let files: Vec<_> = files
            .into_iter()
            .map(|file| (file.job_id, file.file))
            .collect();
        walk.took(&files);
    }
    Ok(walk.over())
}

impl<T: TorrentDatabase> Metainfos for StoredTorrents<'_, T> {
    type Id = JobId;
    type Error = StateError;

    // One read of what is kept of each comes to, then one for each group of
    // them, which goes before the next is read.
    fn torrents(
        &self,
        ids: &[JobId],
        each: &mut dyn FnMut(JobId, Option<Torrent>),
    ) -> Result<(), StateError> {
        let sizes: HashMap<_, _> = self.0.torrent_sizes_of(ids)?.into_iter().collect();
        // One of no known size, as one a removal is taking, is read alone.
        let size = |job_id| sizes.get(&job_id).copied().unwrap_or(u64::MAX);
        for group in groups(ids, size) {
            let mut sealed = self.sealed(group)?;
            for &job_id in group {
                let sealed = sealed.remove(&job_id);
                each(
                    job_id,
                    sealed.and_then(|sealed| self.opened(job_id, sealed)),
                );
            }
        }
        Ok(())
    }
}

// A searchee's files, read where the torrent has them now.
struct OnDisk {
    files: Arc<Files>,
    disk: Arc<TorrentDisk>,
    stop: Arc<TurnStop>,
}

fn cause_of(error: &io::Error) -> ReadCause {
    if error.get_ref().is_some_and(|inner| inner.is::<FilesShut>()) {
        return ReadCause::Shut;
    }
    match BeneathError::carried(error) {
        Some(BeneathError::Outside { .. }) => return ReadCause::Outside,
        Some(BeneathError::Io(_) | BeneathError::NotUnder { .. }) | None => {}
    }
    match error.kind() {
        io::ErrorKind::NotFound => ReadCause::Missing,
        io::ErrorKind::UnexpectedEof => ReadCause::Truncated,
        other => ReadCause::Io(other),
    }
}

impl SearcheeFiles for OnDisk {
    fn read(&self, file: u32, offset: u64, out: &mut [u8]) -> Result<(), ReadCause> {
        if self.stop.raised() {
            return Err(ReadCause::Stopped);
        }
        let volume = self.disk.read_volume(&self.files.dir());
        let _turn = self
            .disk
            .reads(&volume)
            .one_here_unless(&self.stop)
            .ok_or(ReadCause::Stopped)?;
        self.files
            .read(file as usize, offset, out)
            .map_err(|error| cause_of(&error))
    }

    fn read_bytes(&self) -> usize {
        let volume = self.disk.read_volume(&self.files.dir());
        if self.disk.reads(&volume).whole_pieces() {
            SPINNING_READ_BYTES
        } else {
            READ_BYTES
        }
    }
}

// A proof to make: `candidate`'s files against those `pairing` pairs them
// with of `searchee`, a torrent held whose files are `files`.
pub struct ToProve {
    pub candidate: Arc<Torrent>,
    pub searchee: Arc<Torrent>,
    pub pairing: Pairing,
    // What the searchee has now, as its live torrent says.
    pub state: SearcheeState,
    pub files: Arc<Files>,
    pub disk: Arc<TorrentDisk>,
}

impl ToProve {
    // Proven on this thread, which may wait on a disk, until `stop` is
    // raised: what proved it, and the pairing it did.
    pub fn run_here(self, stop: Arc<TurnStop>) -> Result<(Proof, Pairing), Refusal> {
        prove(
            &self.candidate,
            &self.searchee,
            &self.pairing,
            self.state,
            &Checked::by_engine(&self.searchee),
            &OnDisk {
                files: self.files,
                disk: self.disk,
                stop,
            },
        )
    }

    // The same on a blocking thread, stopped at its next read when what
    // waits for it is dropped.
    pub async fn run(self) -> Result<Result<(Proof, Pairing), Refusal>, tokio::task::JoinError> {
        struct StopOnDrop(Arc<TurnStop>);
        impl Drop for StopOnDrop {
            fn drop(&mut self) {
                self.0.raise();
            }
        }
        let stop = StopOnDrop(Arc::new(TurnStop::default()));
        let heard = Arc::clone(&stop.0);
        tokio::task::spawn_blocking(move || self.run_here(heard)).await
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use weaver_server_cross_seed::matcher::{Decision, Mode, decide};
    use weaver_torrent::create::{HashRun, NoHints, Stop, finish, hash, list_source, plan};
    use weaver_torrent::{SourceReads, TorrentFormat, TorrentMeta};

    use super::super::layout::{PieceFile, PieceLayout};
    use super::super::model::Renamed;
    use super::*;

    const PIECE: u32 = 16 << 10;

    fn made(root: &Path, piece: u32) -> Arc<Torrent> {
        let listing = list_source(root, false).unwrap();
        let plan = plan(&listing, TorrentFormat::V1, Some(piece)).unwrap();
        let hashes = hash(
            &listing,
            &plan,
            &HashRun {
                threads: 1,
                reads: SourceReads::InOrder,
                read_turns: weaver_torrent::storage::ReadTurns::private(),
                progress: &std::sync::atomic::AtomicU64::new(0),
                stop: &Stop::new(),
                hints: &NoHints,
            },
        )
        .unwrap();
        let made = finish(&listing, &plan, &TorrentMeta::default(), &hashes).unwrap();
        Arc::new(Torrent::parse(&made.torrent_bytes()).unwrap())
    }

    // A searchee of one file on disk under a name the operator gave it, and
    // a candidate of the same bytes cut at twice the piece length, so that
    // only reading proves it.
    struct Held {
        _temp: tempfile::TempDir,
        file: std::path::PathBuf,
        files: Arc<Files>,
        disk: Arc<TorrentDisk>,
        searchee: Arc<Torrent>,
        candidate: Arc<Torrent>,
    }

    impl Held {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let bytes: Vec<u8> = (0..20 * PIECE).map(|at| (at / 251) as u8).collect();
            let dir = temp.path().join("held");
            std::fs::create_dir(&dir).unwrap();
            std::fs::write(dir.join("a.bin"), &bytes).unwrap();
            let searchee = made(&dir, PIECE);
            let there = temp.path().join("other");
            std::fs::create_dir(&there).unwrap();
            std::fs::write(there.join("x.bin"), &bytes).unwrap();
            let candidate = made(&there, 2 * PIECE);
            let file = dir.join("renamed.bin");
            std::fs::rename(dir.join("a.bin"), &file).unwrap();
            let layout = PieceLayout::new(
                u64::from(PIECE),
                vec![PieceFile {
                    name: "a.bin".to_owned(),
                    length: bytes.len() as u64,
                    padding: false,
                }],
            )
            .unwrap();
            let renamed = Renamed::from([(0, "renamed.bin".to_owned())]);
            Self {
                files: Arc::new(Files::new(&layout, &renamed, Location::local(dir)).unwrap()),
                _temp: temp,
                file,
                disk: TorrentDisk::alone(),
                searchee,
                candidate,
            }
        }

        fn proof(&self) -> ToProve {
            let Decision::MatchedByLength(pairing) =
                decide(&self.candidate, &self.searchee, Mode::Flexible)
            else {
                panic!("the files are of one length");
            };
            ToProve {
                candidate: Arc::clone(&self.candidate),
                searchee: Arc::clone(&self.searchee),
                pairing,
                state: SearcheeState::Complete,
                files: Arc::clone(&self.files),
                disk: Arc::clone(&self.disk),
            }
        }
    }

    #[tokio::test]
    async fn a_searchee_is_read_where_its_files_are_now() {
        let held = Held::new();
        assert_eq!(
            held.proof().run().await.unwrap().map(|(proof, _)| proof),
            Ok(Proof::ByReading { pieces: 10 })
        );
    }

    #[tokio::test]
    async fn a_file_gone_from_disk_is_a_missing_file() {
        let held = Held::new();
        std::fs::remove_file(&held.file).unwrap();
        assert_eq!(
            held.proof().run().await.unwrap(),
            Err(Refusal::FileMissing { file: 0 })
        );
    }

    #[tokio::test]
    async fn a_file_cut_short_on_disk_is_a_read_refused() {
        let held = Held::new();
        std::fs::write(&held.file, b"short").unwrap();
        assert_eq!(
            held.proof().run().await.unwrap(),
            Err(Refusal::Read {
                file: 0,
                cause: ReadCause::Truncated
            })
        );
    }

    // With every turn of the volume held by other readers the proof waits
    // for one, and a stop ends the wait.
    #[test]
    fn a_proof_waits_for_a_read_turn_until_it_is_stopped() {
        let held = Held::new();
        let volume = held.disk.read_volume(&held.files.dir());
        let reads = held.disk.reads(&volume);
        let _held = Arc::clone(reads.turns())
            .try_acquire_many_owned(reads.turns().available_permits() as u32)
            .unwrap();
        let stop = Arc::new(TurnStop::default());
        let proof = held.proof();
        let heard = Arc::clone(&stop);
        let proving = std::thread::spawn(move || proof.run_here(heard));
        stop.await_waiters(1);
        stop.raise();
        assert_eq!(
            proving.join().unwrap(),
            Err(Refusal::Read {
                file: 0,
                cause: ReadCause::Stopped
            })
        );
    }
}
