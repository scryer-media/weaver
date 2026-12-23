// SPDX-License-Identifier: GPL-3.0-or-later

use super::*;

/// A memory storage that leaves the write of each checked piece it is handed
/// with the test, which says how it ended.
#[derive(Clone)]
struct HandedStorageFactory {
    inner: MemoryStorageFactory,
    handed: tokio::sync::mpsc::UnboundedSender<StoredPiece>,
    // The pieces it was told are lost, in order.
    lost: Arc<Mutex<Vec<u32>>>,
}

struct HandedStorage {
    inner: Box<dyn TorrentStorage>,
    handed: tokio::sync::mpsc::UnboundedSender<StoredPiece>,
    lost: Arc<Mutex<Vec<u32>>>,
}

impl StorageFactory for HandedStorageFactory {
    type Storage = HandedStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<HandedStorage> {
        Ok(HandedStorage {
            inner: Box::new(self.inner.create(shared, metadata)?),
            handed: self.handed.clone(),
            lost: self.lost.clone(),
        })
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

impl TorrentStorage for HandedStorage {
    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.inner.init(shared, metadata)
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.inner.pread_exact(file_id, offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        self.inner.pwrite_all(file_id, offset, buf)
    }

    fn writes_to_memory(&self) -> bool {
        true
    }

    fn remove_file(&self, file_id: usize, filename: &std::path::Path) -> anyhow::Result<()> {
        self.inner.remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &std::path::Path) -> anyhow::Result<()> {
        self.inner.remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.inner.ensure_file_length(file_id, length)
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(HandedStorage {
            inner: self.inner.take()?,
            handed: self.handed.clone(),
            lost: self.lost.clone(),
        }))
    }

    fn store_verified_piece(&self, _piece: ValidPieceIndex, stored: StoredPiece) {
        self.handed.send(stored).unwrap();
    }

    fn on_piece_hash_failed(&self, piece: ValidPieceIndex) -> anyhow::Result<()> {
        self.lost.lock().push(piece.get());
        Ok(())
    }

    fn on_file_completed(&self, file_id: usize) {
        self.inner.on_file_completed(file_id);
    }
}

/// How the test ends a write.
#[derive(Clone, Copy, Debug)]
enum Write {
    Landed,
    Refused,
    GivenUp,
}

impl Write {
    fn end(self, stored: StoredPiece) {
        match self {
            Self::Landed => stored.stored(Ok(())),
            Self::Refused => stored.stored(Err(anyhow::anyhow!("refused by its test"))),
            Self::GivenUp => drop(stored),
        }
    }
}

/// The last piece of a torrent, handed to its storage by a run that has
/// ended since.
struct Gap {
    h: Harness,
    handle: crate::torrent_state::ManagedTorrentHandle,
    storage: HandedStorageFactory,
    handed: tokio::sync::mpsc::UnboundedReceiver<StoredPiece>,
    stored: Option<StoredPiece>,
    ended: tokio_util::task::TaskTracker,
}

/// Every chunk of piece 0 sent by a new peer at `addr`, and the piece as its
/// storage is handed it.
async fn hand_piece_0(
    h: &Harness,
    addr: &str,
    handed: &mut tokio::sync::mpsc::UnboundedReceiver<StoredPiece>,
) -> StoredPiece {
    let (owner, _owner_rx) = h.peer(addr);
    h.take(&owner, 0);
    for chunk in 0..CHUNKS_PER_PIECE {
        h.send(&owner, (0, chunk), false).await.unwrap();
    }
    handed.recv().await.unwrap()
}

impl Gap {
    /// Piece 1 is had; piece 0 is with the storage, and the torrent paused.
    async fn paused(name: &str) -> Self {
        let (tx, mut handed) = tokio::sync::mpsc::unbounded_channel();
        let storage = HandedStorageFactory {
            inner: MemoryStorageFactory::default(),
            handed: tx,
            lost: Arc::default(),
        };
        let opts = isolated_session_opts(false);
        let h = Harness::build_on(name, 0x40, opts, storage.clone_box()).await;
        let stored = hand_piece_0(&h, "127.0.0.1:6881", &mut handed).await;
        let handle = h.handle();
        h._session.pause(&handle).await.unwrap();
        let ended = h.live.shared.ending_run.lock().clone().unwrap();
        let gap = Self {
            h,
            handle,
            storage,
            handed,
            stored: Some(stored),
            ended,
        };
        gap.assert_waiting();
        gap
    }

    fn piece_0<T>(&self, of: impl FnOnce(&ChunkTracker, ValidPieceIndex) -> T) -> T {
        self.handle
            .with_chunk_tracker(|chunks| of(chunks, self.h.piece(0)))
            .unwrap()
    }

    fn queued(&self) -> Vec<u32> {
        self.piece_0(|chunks, _| chunks.iter_queued_pieces().map(|p| p.get()).collect())
    }

    /// Piece 0 is out for its write: not had, whole, and not to be fetched.
    fn assert_waiting(&self) {
        assert!(!self.piece_0(|chunks, piece| chunks.is_piece_have(piece)));
        assert_eq!(
            self.piece_0(|chunks, piece| chunks.received_chunks(piece)),
            CHUNKS_PER_PIECE as usize
        );
        assert!(self.queued().is_empty());
        assert!(!self.handle.stats().finished);
        assert_eq!(self.handle.totals().downloaded_bytes, 0);
    }

    /// Piece 0 is had, counted once, and in its file.
    fn assert_had(&self) {
        let stats = self.handle.stats();
        let total = u64::from(PIECES * PIECE_LENGTH);
        assert!(stats.finished);
        assert_eq!((stats.progress_bytes, stats.total_bytes), (total, total));
        assert_eq!(stats.file_progress, [total]);
        assert!(self.queued().is_empty());
        let totals = self.handle.totals();
        assert_eq!(totals.downloaded_bytes, u64::from(PIECE_LENGTH));
        assert_eq!(self.storage.inner.log.completed_files(), [0]);
        assert!(self.storage.lost.lock().is_empty());
    }

    /// Piece 0 is to be fetched again, whole, and its storage knows.
    fn assert_lost(&self) {
        assert!(!self.handle.stats().finished);
        assert_eq!(
            self.piece_0(|chunks, piece| chunks.received_chunks(piece)),
            0
        );
        assert_eq!(self.queued(), [0]);
        assert_eq!(self.storage.lost.lock().first(), Some(&0));
        assert!(self.storage.inner.log.completed_files().is_empty());
    }

    /// The write ends as `write` says, and the run that handed the piece
    /// over has nothing left to do.
    async fn end(&mut self, write: Write) {
        write.end(self.stored.take().unwrap());
        self.ended.wait().await;
    }

    /// The next run of the torrent.
    async fn resumed(&mut self) {
        self.h._session.unpause(&self.handle).await.unwrap();
        self.h.live = self.handle.live().unwrap();
    }

    /// Piece 0 is fetched again in the run there is, and had.
    async fn fetched_again(&mut self) {
        let stored = hand_piece_0(&self.h, "127.0.0.1:6882", &mut self.handed).await;
        stored.stored(Ok(()));
        self.h.live.shared.spawner.hash().idle().await;
        assert!(self.handle.stats().finished);
    }
}

// The torrent is paused while its storage writes its last piece. The write
// lands, and the paused torrent has the piece, with every figure of it and
// its sender credited (libtorrent `torrent::on_piece_verified` counts a
// piece of a paused torrent). The next run begins a seed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_lands_after_the_pause_is_had_in_the_paused_torrent() {
    let mut gap = Gap::paused("landed_paused").await;
    gap.end(Write::Landed).await;
    assert!(gap.handle.live().is_none());
    gap.assert_had();

    gap.resumed().await;
    gap.assert_had();
    assert!(gap.h.live.seed_at_start());
    let sender = gap.h.peers.with_peer(
        "127.0.0.1:6881".parse::<SocketAddr>().unwrap().into(),
        |peer| peer.trust(),
    );
    assert_ne!(sender.unwrap(), peer::Trust::default(), "not credited");
}

// The write is refused, or given up, after the pause: the storage is told,
// the paused torrent queues the piece again, and the next run fetches it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_fails_after_the_pause_is_fetched_again() {
    for write in [Write::Refused, Write::GivenUp] {
        let mut gap = Gap::paused(&format!("failed_paused_{write:?}")).await;
        gap.end(write).await;
        gap.assert_lost();
        gap.resumed().await;
        gap.assert_lost();
        gap.fetched_again().await;
    }
}

// The torrent is resumed before the write ends. The new run asks no one for
// the piece meanwhile, and has it once the write lands: it completes there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_lands_after_the_resume_is_had_in_the_new_run() {
    let mut gap = Gap::paused("landed_resumed").await;
    gap.resumed().await;
    gap.assert_waiting();
    gap.end(Write::Landed).await;
    gap.assert_had();
    assert!(gap.h.live.is_seed());
    assert!(!gap.h.live.seed_at_start());
}

// The same, the write refused or given up: the new run fetches the piece.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_fails_after_the_resume_is_fetched_again() {
    for write in [Write::Refused, Write::GivenUp] {
        let mut gap = Gap::paused(&format!("failed_resumed_{write:?}")).await;
        gap.resumed().await;
        gap.end(write).await;
        gap.assert_lost();
        gap.fetched_again().await;
    }
}

// The torrent is paused, resumed and paused again before the write ends: the
// second pause keeps the piece out for it as the first did.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_piece_being_written_outlasts_every_pause() {
    let mut gap = Gap::paused("two_pauses").await;
    gap.resumed().await;
    gap.h._session.pause(&gap.handle).await.unwrap();
    gap.assert_waiting();
    gap.end(Write::Landed).await;
    gap.assert_had();
}

// The files are checked anew, or the torrent is removed, before the write
// ends: its result is another picker's, or no one's, and changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_lands_after_a_check_or_a_removal_changes_nothing() {
    let mut gap = Gap::paused("landed_rechecked").await;
    gap.h._session.force_recheck(&gap.handle).await.unwrap();
    gap.handle.wait_until_initialized().await.unwrap();
    let checked = gap.handle.stats().progress_bytes;
    gap.end(Write::Landed).await;
    assert_eq!(gap.handle.stats().progress_bytes, checked);
    assert_eq!(gap.handle.totals().downloaded_bytes, 0);
    assert!(gap.storage.inner.log.completed_files().is_empty());

    let mut gap = Gap::paused("landed_removed").await;
    let id = crate::api::TorrentIdOrHash::Id(gap.handle.id());
    gap.h._session.delete(id, false).await.unwrap();
    gap.end(Write::Landed).await;
    assert_eq!(gap.handle.totals().downloaded_bytes, 0);
    assert!(gap.storage.inner.log.completed_files().is_empty());
}
