// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The stored torrents as `weaver_server_cross_seed` asks after them: found
// through the file index, matched against their stored metainfo, and read
// through their own `Files`, a read turn of their volume at a time.

use std::io;
use std::sync::Arc;

use bitvec::prelude::{BitSlice, Msb0};
use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::lookup::Searchees;
use weaver_server_cross_seed::matcher::Pairing;
use weaver_server_cross_seed::prover::{
    Proof, ReadCause, Refusal, SearcheeFiles, SearcheeState, prove,
};
use weaver_server_cross_seed::torrent::Torrent;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime};
use weaver_server_disk::operations::disk::beneath::is_outside;
use weaver_server_disk::operations::disk::reader::TurnStop;
use weaver_torrent::core::Id32;
use weaver_torrent::storage::FilesShut;

use super::file_index::{IndexedFile, TorrentFileIndexQueries};
use super::files::Files;
use super::persistence::stored;
use super::queries::{TorrentDatabase, metainfo_among};
use super::writes::TorrentDisk;

// The most one read takes: a run of blocks on a solid-state volume, and a
// whole piece where every read is a seek, up to a bound on what is held.
const READ_BYTES: usize = 1 << 20;
const SPINNING_READ_BYTES: usize = 16 << 20;

// The torrents of a database, by job.
pub struct StoredTorrents<'a, T>(pub &'a T);

fn place(at: Option<(JobId, u32)>) -> Option<IndexedFile> {
    at.map(|(job_id, file)| IndexedFile { job_id, file })
}

fn pairs(files: Vec<IndexedFile>) -> Vec<(JobId, u32)> {
    files
        .into_iter()
        .map(|file| (file.job_id, file.file))
        .collect()
}

impl<T: TorrentDatabase> Searchees for StoredTorrents<'_, T> {
    type Id = JobId;
    type Error = StateError;

    fn of_length(
        &self,
        length: u64,
        after: Option<(JobId, u32)>,
        limit: usize,
    ) -> Result<Vec<(JobId, u32)>, StateError> {
        self.0
            .torrent_files_of_length(length, place(after), Some(limit))
            .map(pairs)
    }

    fn of_root(
        &self,
        root: Id32,
        length: u64,
        after: Option<(JobId, u32)>,
        limit: usize,
    ) -> Result<Vec<(JobId, u32)>, StateError> {
        self.0
            .torrent_files_of_root(root.0, length, place(after), Some(limit))
            .map(pairs)
    }

    // None too for a metainfo that does not decrypt or read: that torrent
    // matches nothing, and the others still may.
    fn torrent(&self, job_id: JobId) -> Result<Option<Torrent>, StateError> {
        let id = SqlArg::I64(stored(job_id.0)?);
        let datastore = self.0.borrow().datastore();
        let sealed = self
            .0
            .borrow()
            .run_sql_blocking_read(async move { metainfo_among(&datastore, "{}", &[id]).await })?;
        let Some((_, sealed)) = sealed.into_iter().next() else {
            return Ok(None);
        };
        let metainfo = match super::sealed::open_metainfo(self.0.borrow().encryption_key(), sealed)
        {
            Ok(metainfo) => metainfo,
            Err(error) => {
                tracing::warn!(job_id = job_id.0, %error, "a torrent's stored metainfo does not decrypt, so nothing is matched against it");
                return Ok(None);
            }
        };
        match Torrent::parse(&metainfo) {
            Ok(torrent) => Ok(Some(torrent)),
            Err(error) => {
                tracing::warn!(job_id = job_id.0, %error, "nothing is matched against a torrent");
                Ok(None)
            }
        }
    }
}

pub trait SearcheeQueries {
    /// How far stored torrent `job_id`, whose metainfo is `torrent`, may be
    /// trusted as a searchee, by what it last kept; none when there is no
    /// such torrent, or a removal has begun on it.
    fn searchee_state(
        &self,
        job_id: JobId,
        torrent: &Torrent,
    ) -> Result<Option<SearcheeState>, StateError>;
}

// Whether `bits` holds each of the first `count` pieces.
fn every_piece(bits: &[u8], count: u64) -> bool {
    usize::try_from(count).is_ok_and(|count| {
        BitSlice::<u8, Msb0>::from_slice(bits)
            .get(..count)
            .is_some_and(|pieces| pieces.all())
    })
}

impl<T: TorrentDatabase> SearcheeQueries for T {
    fn searchee_state(
        &self,
        job_id: JobId,
        torrent: &Torrent,
    ) -> Result<Option<SearcheeState>, StateError> {
        let id = stored(job_id.0)?;
        let count = torrent.piece_count();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT t.seed_mode, t.seed_verified, c.pieces, c.pieces_checking \
                   FROM torrents t LEFT JOIN torrent_counters c ON c.job_id = t.job_id \
                  WHERE t.job_id = {} AND t.retiring IS NULL",
                &[SqlArg::I64(id)],
            )
            .await?;
            let Some(row) = row else { return Ok(None) };
            if row.bool("seed_mode")? {
                let checked = row
                    .opt_bytes("seed_verified")?
                    .is_some_and(|bits| every_piece(&bits, count));
                return Ok(Some(if checked {
                    SearcheeState::Complete
                } else {
                    SearcheeState::SeedModeUnchecked
                }));
            }
            let complete = match row.opt_bytes("pieces")? {
                Some(bits) => every_piece(&bits, count) && !row.bool("pieces_checking")?,
                None => false,
            };
            Ok(Some(if complete {
                SearcheeState::Complete
            } else {
                SearcheeState::Incomplete
            }))
        })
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
    if is_outside(error) {
        return ReadCause::Outside;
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
    pub state: SearcheeState,
    pub files: Arc<Files>,
    pub disk: Arc<TorrentDisk>,
}

impl ToProve {
    // Proven on this thread, which may wait on a disk, until `stop` is
    // raised.
    pub fn run_here(self, stop: Arc<TurnStop>) -> Result<Proof, Refusal> {
        prove(
            &self.candidate,
            &self.searchee,
            &self.pairing,
            self.state,
            &OnDisk {
                files: self.files,
                disk: self.disk,
                stop,
            },
        )
    }

    // The same on a blocking thread, stopped at its next read when what
    // waits for it is dropped.
    pub async fn run(self) -> Result<Result<Proof, Refusal>, tokio::task::JoinError> {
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
                files: Arc::new(Files::new(&layout, &renamed, dir).unwrap()),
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
            held.proof().run().await.unwrap(),
            Ok(Proof::ByReading { pieces: 8 })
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
