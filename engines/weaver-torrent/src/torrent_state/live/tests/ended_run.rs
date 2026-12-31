// SPDX-License-Identifier: GPL-3.0-or-later

use super::*;
use crate::tests::e2e_tracker_announces::param;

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
        let ended = h.live.shared.ending_run.lock().clone().unwrap().tasks;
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

const ANSWER: &str = "d8:intervali1800e5:peers0:e";

/// A torrent that announces to a tracker of the test's, piece 1 had and
/// piece 0 to be fetched into a storage whose writes the test ends.
struct Announcing {
    h: Harness,
    handle: crate::torrent_state::ManagedTorrentHandle,
    tracker: tokio::net::TcpListener,
    handed: tokio::sync::mpsc::UnboundedReceiver<StoredPiece>,
}

impl Announcing {
    /// Live, its `started` answered.
    async fn started(name: &str) -> Self {
        let tracker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", tracker.local_addr().unwrap());
        let (tx, handed) = tokio::sync::mpsc::unbounded_channel();
        let storage = HandedStorageFactory {
            inner: MemoryStorageFactory::default(),
            handed: tx,
            lost: Arc::default(),
        };
        let add = AddTorrentOptions {
            storage_factory: Some(storage.clone_box()),
            trackers: Some(vec![url]),
            ..Default::default()
        };
        let opts = crate::tests::e2e_tracker_announces::tracker_session_opts().unwrap();
        let h = Harness::build_added(name, PIECES, 0x40, opts, add).await;
        let handle = h.handle();
        let run = Self {
            h,
            handle,
            tracker,
            handed,
        };
        run.hears("started", PIECE_LENGTH).await;
        run
    }

    /// The tracker hears `event` with `left` next, and its answer is taken.
    async fn hears(&self, event: &str, left: u32) {
        let query = self.hears_next().await;
        assert_eq!(param(&query, "event"), Some(event));
        let left = left.to_string();
        assert_eq!(param(&query, "left"), Some(left.as_str()), "{event}");
    }

    /// The query of the announce the tracker hears next, its answer taken.
    async fn hears_next(&self) -> String {
        use crate::tests::e2e_tracker_announces::{read_announce_query, respond};
        let (conn, query) = read_announce_query(&self.tracker).await.unwrap();
        respond(conn, ANSWER).await.unwrap();
        self.handle
            .tracker_status()
            .unwrap()
            .subscribe()
            .wait_for(|rows| !rows[0].in_flight && rows[0].last.is_some())
            .await
            .unwrap();
        query
    }

    /// Paused, its announcing stopped by the drop of its peer stream before
    /// the pause has counted what the torrent lacks: the pause waits for a
    /// storage turn between the two. `writes` of its pieces are with their
    /// storage meanwhile.
    #[expect(
        clippy::await_holding_lock,
        reason = "the held storage turn is what keeps the pause waiting"
    )]
    async fn paused_behind_its_peer_stream(&self, writes: usize) {
        let live = &self.h.live;
        // The pause holds the torrent's lock while it waits for the turn held
        // below, and a turn of the announce loop reads the torrent: one
        // begun then would never end, nor would the run's tasks. The loop
        // is let come to its wait first.
        self.handle.tracker_status().unwrap().loop_waits().await;
        let turn = live.storage_turn().unwrap();
        let paused = tokio::task::spawn_blocking({
            let (session, handle) = (self.h._session.clone(), self.handle.clone());
            move || tokio::runtime::Handle::current().block_on(session.pause(&handle))
        });
        // A task leaves the tracker once its future is dropped, the peer
        // stream with it: then only the writes are left.
        while !(live.ended() && live.tasks.len() == writes) {
            tokio::task::yield_now().await;
        }
        let ending = live.shared.ending_run.lock().clone().unwrap();
        assert_eq!(ending.counted.borrow().map(|ended| ended.left_bytes), None);
        drop(turn);
        paused.await.unwrap().unwrap();
    }
}

// The drop of the run's peer stream stops its announcing before the pause
// has counted what the torrent lacks, and its last piece's write lands
// before `stopped` goes out: `stopped` says what it lacked as it was paused
// (libtorrent `torrent::do_pause` builds it, in `stop_announcing`, there and
// then).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_begun_by_the_dropped_peer_stream_says_what_it_lacked_at_the_pause() {
    let mut run = Announcing::started("stopped_by_drop").await;
    let stored = hand_piece_0(&run.h, "127.0.0.1:6881", &mut run.handed).await;
    run.paused_behind_its_peer_stream(1).await;
    stored.stored(Ok(()));
    run.hears("stopped", PIECE_LENGTH).await;
    assert!(run.handle.stats().finished);
}

// A torrent paused short of a piece, resumed, completed and paused again in
// the same order: the second `stopped` says what the second run lacked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_of_a_later_run_says_what_that_run_lacked() {
    let mut run = Announcing::started("stopped_later_run").await;
    run.h._session.pause(&run.handle).await.unwrap();
    run.hears("stopped", PIECE_LENGTH).await;

    run.h._session.unpause(&run.handle).await.unwrap();
    run.h.live = run.handle.live().unwrap();
    run.hears("started", PIECE_LENGTH).await;
    let stored = hand_piece_0(&run.h, "127.0.0.1:6881", &mut run.handed).await;
    stored.stored(Ok(()));
    run.hears("completed", 0).await;
    run.paused_behind_its_peer_stream(0).await;
    run.hears("stopped", 0).await;
}

// A torrent resumed before the run it was paused in has ended: the `stopped`
// of that run says what that run moved, what its connections counted after
// the resume among it, and what it lacked, and nothing of the run begun
// since. That one's `started` says only its own. libtorrent
// `torrent::do_pause` builds `stopped`, in `stop_announcing`, before
// `start_announcing` clears the counters for the next run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_sent_after_the_resume_says_what_the_ended_run_moved() {
    use crate::peer_connection::PeerConnectionHandler;
    const BLOCK: u64 = CHUNK_SIZE as u64;
    let mut run = Announcing::started("stopped_after_resume").await;
    let (old, _old_rx) = run.h.peer("127.0.0.1:6881");
    run.h.take(&old, 0);
    run.h.send(&old, (0, 0), false).await.unwrap();
    (&old).on_payload_written(BLOCK);
    let lacked = run
        .handle
        .with_chunk_tracker(|chunks| chunks.bytes_left())
        .unwrap();

    // One task of the run ends only once the next run has moved bytes.
    let ending = run.h.live.tasks.token();
    run.h._session.pause(&run.handle).await.unwrap();
    run.h._session.unpause(&run.handle).await.unwrap();
    run.h.live = run.handle.live().unwrap();
    let (new, _new_rx) = run.h.peer("127.0.0.1:6882");
    (&new).on_payload_written(3 * BLOCK);
    (&old).on_payload_written(BLOCK);
    for chunk in 1..CHUNKS_PER_PIECE - 1 {
        run.h.send(&new, (0, chunk), false).await.unwrap();
    }
    drop(ending);

    let said = |query: &str| {
        ["uploaded", "downloaded", "left"]
            .map(|name| param(query, name).unwrap().parse::<u64>().unwrap())
    };
    let stopped = run.hears_next().await;
    assert_eq!(param(&stopped, "event"), Some("stopped"));
    assert_eq!(said(&stopped), [2 * BLOCK, BLOCK, lacked]);
    let started = run.hears_next().await;
    assert_eq!(param(&started, "event"), Some("started"));
    let taken = u64::from(CHUNKS_PER_PIECE - 2) * BLOCK;
    assert_eq!(said(&started)[..2], [3 * BLOCK, taken]);
}

// The same of a run whose tasks outlast the bound on their end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_that_outlasts_its_bound_says_nothing_of_the_run_after_it() {
    use crate::peer_connection::PeerConnectionHandler;
    let mut gap = Gap::paused("outlasts_resume").await;
    let stats = crate::session::announce_stats(&gap.h._session, &gap.handle);
    let _outlasts = gap.ended.token();
    let ended = crate::tracker::run_ended_by(&stats, tokio::time::Instant::now());
    gap.resumed().await;
    let (new, _rx) = gap.h.peer("127.0.0.1:6883");
    (&new).on_payload_written(u64::from(CHUNK_SIZE));
    let ended = ended.await;
    assert_eq!(ended.uploaded_bytes, 0);
    assert_eq!(ended.downloaded_bytes, u64::from(PIECE_LENGTH));
    assert_eq!(ended.left_bytes, Some(u64::from(PIECE_LENGTH)));
}

// A run whose tasks outlast the bound on their end reports the counters as
// they are then, and what it lacked as it was paused, though the piece is
// had since.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_that_outlasts_its_bound_says_what_it_lacked_at_the_pause() {
    let mut gap = Gap::paused("outlasts_bound").await;
    let stats = crate::session::announce_stats(&gap.h._session, &gap.handle);
    // One task of the run never ends, and the bound is past already.
    let _outlasts = gap.ended.token();
    let ended = crate::tracker::run_ended_by(&stats, tokio::time::Instant::now());
    gap.stored.take().unwrap().stored(Ok(()));
    gap.h.live.shared.spawner.hash().idle().await;
    assert_eq!(stats.get().left_bytes, Some(0));
    assert_eq!(ended.await.left_bytes, Some(u64::from(PIECE_LENGTH)));
}
