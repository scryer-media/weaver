// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::cause::{EngineFault, RestoreHeld, Sealed};
use super::checkpoints::{Ledger, OwedRow, Resume};
use super::completion::HeldLanding;
use super::disk_room::{DiskHeld, OwedLanding};
use super::fault::Shared;
use super::intake::{About, Resolving};
use super::moves::Moving;
use super::restore::Attached;
use super::tick::Leveling;
use super::views::TorrentPieces;
use super::{PEERS_EVERY_MS, Reading, TIMES_EVERY_MS, files_of, on_disk, times_offset_ms};
use crate::jobs::handle::HoldOrigin;
use crate::settings::TorrentConfig;
use crate::settings::model::TrackerRule;
use crate::torrents::identity::TorrentIdentity;
use crate::torrents::intake::Intake;
use crate::torrents::layout::PieceLayout;
use crate::torrents::metrics::LedgerTotals;
use crate::torrents::saved_peers::PeersSaved;
use crate::torrents::sessions::RouteKey;
use crate::torrents::status::{CheckCause, Engine, FilesHeld, Held, Observed};
use crate::torrents::store::{Kept, TorrentStore};
use crate::torrents::{
    FilePriority, KeptIntent, TorrentCounters, TorrentFile, TorrentIntent, TorrentRecord,
    TorrentState, TrackerEntry, status,
};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use weaver_server_torrent_store::torrents::model::PendingWebSeed;
use weaver_torrent::{ManagedTorrent, ResumePeers, Session, TorrentTotals, TrackerAnnounce};

// Where a torrent ran in a session it left.
#[derive(Clone)]
pub(super) struct LeftRun {
    pub(super) session: Arc<Session>,
    pub(super) handle: Arc<ManagedTorrent>,
    // Closed once its session let the torrent go ([`LettingGo`]).
    let_go: tokio::sync::watch::Receiver<()>,
}

// A recheck of a torrent's run, whose check of every piece is yet to be
// judged. Another recheck of the run takes its place: the pieces this one
// found are forgotten by then, so only the last is judged.
pub(super) struct Rechecked {
    pub(super) run: Arc<ManagedTorrent>,
    pub(super) owed: OwedLanding,
}

// Held by who takes a torrent out of its session, from its last kept reading
// (`Live::leaves`) until the session has let it go: until then its run goes
// on, and whoever counts what it moved waits. Dropped with a step that is
// cut short, so no wait outlasts it.
#[must_use]
pub(super) struct LettingGo {
    _held: tokio::sync::watch::Sender<()>,
}

// Until each in `left` is out of its session and its last run there has
// closed its connections and counted what they moved. They share one bound,
// however many they are: it runs from when the last is out, so a wait past
// it is over at once.
pub(super) async fn runs_closed(left: &[LeftRun]) {
    for run in left {
        let mut let_go = run.let_go.clone();
        // Nothing is sent: it ends as the other side goes.
        while let_go.changed().await.is_ok() {}
    }
    let now = tokio::time::Instant::now();
    for run in left {
        run.session.run_closed(&run.handle, now).await;
    }
}

// A session a torrent left, until its last reading is kept.
pub(super) struct Left {
    run: LeftRun,
    // The egress its leg ran on, whose traffic its bytes count in.
    egress: Option<(Arc<crate::proxies::NetworkRuntime>, u32)>,
    // What the ledger had of the session as the torrent left it.
    seen: TorrentTotals,
}

/// The tracker rules in force, in their order, with each one's place by
/// its id and each pattern by the hosts it names: a torrent's settings read
/// its rule for each field, and a publish reads every torrent's.
pub use crate::settings::model::TrackerRules as Rules;

/// How many torrents read as each route, shared by every torrent's
/// `RouteSlot` and kept by it as its route changes and as it goes: placing
/// a torrent on a pool member reads a count, not every torrent. A route
/// with no torrent left has no entry.
#[derive(Clone, Debug, Default)]
pub struct RouteLoads(Arc<std::sync::Mutex<std::collections::HashMap<RouteKey, usize>>>);

impl RouteLoads {
    /// The torrents that read as route `key` now.
    pub fn of(&self, key: &RouteKey) -> usize {
        super::locked(&self.0).get(key).copied().unwrap_or(0)
    }

    fn add(&self, key: &RouteKey) {
        *super::locked(&self.0).entry(key.clone()).or_default() += 1;
    }

    fn sub(&self, key: &RouteKey) {
        let mut loads = super::locked(&self.0);
        if let Some(count) = loads.get_mut(key) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                loads.remove(key);
            }
        }
    }
}

/// The route a torrent reads as, counted in the `RouteLoads` it was set
/// with until it changes, is cleared or the torrent goes.
#[derive(Debug, Default)]
pub struct RouteSlot {
    key: Option<RouteKey>,
    loads: Option<RouteLoads>,
}

impl RouteSlot {
    pub fn key(&self) -> Option<&RouteKey> {
        self.key.as_ref()
    }

    pub fn is_some(&self) -> bool {
        self.key.is_some()
    }

    /// It reads as `key` from here, counted in `loads`.
    pub fn set(&mut self, key: Option<RouteKey>, loads: &RouteLoads) {
        if self.key == key {
            return;
        }
        self.clear();
        if let Some(key) = &key {
            loads.add(key);
            self.loads = Some(loads.clone());
        }
        self.key = key;
    }

    /// It reads as no route from here.
    pub fn clear(&mut self) {
        if let Some(key) = self.key.take()
            && let Some(loads) = self.loads.take()
        {
            loads.sub(&key);
        }
    }
}

impl Drop for RouteSlot {
    fn drop(&mut self) {
        self.clear();
    }
}

impl PartialEq<Option<RouteKey>> for RouteSlot {
    fn eq(&self, other: &Option<RouteKey>) -> bool {
        self.key == *other
    }
}

// What the service keeps of each torrent while it lives.
pub struct Live {
    pub record: TorrentRecord,
    // Who it is to its peers and trackers from its add to its remove, in
    // every session it runs in.
    pub(super) identity: TorrentIdentity,
    // The tracker rule its trackers match, picked again whenever they or
    // the rules change: the trackers are what is kept, not the rule.
    pub rule_id: Option<u32>,
    // The trackers it lists, as its rows in the database hold them, in
    // `in_table_order`: each change is written to the table first, then
    // here as a new list, under the lock that holds this torrent, so a
    // reader takes the list without copying it.
    pub trackers: Arc<[TrackerEntry]>,
    // The peers and bans its next start begins with: the one place a ban
    // made here lives until it is written.
    pub(super) resume: ResumePeers,
    // What the database holds of its ledger and peers.
    ledger: Ledger,
    pub(super) names: Vec<String>,
    // The names its renamed files go by, by file: written to the database
    // first, then here, under the lock that holds this torrent, as a new
    // map, so a reader takes it without copying it.
    pub renamed: Arc<crate::torrents::model::Renamed>,
    pub(super) total: u64,
    pub layout: Option<Arc<PieceLayout>>,
    // What it has in its files, once it has metainfo.
    pub store: Option<Arc<TorrentStore>>,
    pub intake: Option<Arc<Intake>>,
    pub attached: Option<Attached>,
    // The sessions it left whose last reading is not kept yet
    // (`last_readings`).
    pub(super) uncounted: Vec<Left>,
    // What its pauses and its goal's stop raise, each until its paused run is
    // read for the last time (`TorrentService::end_events`).
    pub(super) ends_owed: Vec<super::scripts::EndsTold<'static>>,
    // A magnet's metadata fetch, while it runs: its announce table, whose
    // trackers are announced to before the torrent is in a session, and
    // where it asks for peers.
    pub fetching: Option<weaver_torrent::MetadataFetch>,
    // A magnet's metadata fetch, until it ends.
    pub resolving: Option<Resolving>,
    // During the metadata hook the fetch can no longer be aborted. Edits
    // that would change its network wait for its own task to finish.
    pub(super) adding_done: Option<tokio::sync::watch::Receiver<()>>,
    // The web seeds a magnet holds until its metainfo is in, in the order
    // they were named, as `torrent_pending_web_seeds` holds them: each
    // change is written there first, then here, under the lock that holds
    // this torrent. The metainfo's `url-list` takes them, and from then
    // this is empty.
    pub(super) pending_web_seeds: Vec<PendingWebSeed>,
    // The web seeds of its metainfo's `url-list` the operator named, as
    // written there, as `torrent_operator_web_seeds` keys them: each change
    // is written there with the metainfo first, then here, under the lock
    // that holds this torrent. Its session asks them as the operator's.
    pub(super) operator_web_seeds: Arc<[String]>,
    // Its wait for its route's session to open, off the add or action that
    // asked for it, until the wait ends.
    pub(super) attaching: Option<tokio::task::AbortHandle>,
    pub route: RouteSlot,
    pub held: Option<Held>,
    pub(super) about: About,
    pub counters: TorrentCounters,
    // What its ledger held when this run of weaver took it: more downloaded
    // since means it downloaded in this run.
    pub(super) start: LedgerTotals,
    // What the session reported at the last kept reading, for the ledger's
    // deltas; the next session it runs in counts on from here.
    pub seen: TorrentTotals,
    // The instant its durations were last advanced to, with what each ran
    // past its whole seconds.
    timed: Timed,
    pub(super) engine: Engine,
    // Why the session last refused to pause or resume the torrent, until it
    // takes the next change.
    pub(super) run_error: Option<Shared<weaver_torrent::RunFault>>,
    // Why its restore is held, while it is: a checkpoint the database did
    // not give, tried again at each restore until it does.
    pub restore_held: Option<RestoreHeld>,
    // Why its stored metainfo or tracker list cannot be trusted until a
    // reload (failed decryption or an unconfirmed I2P tracker change).
    // Neither a fetch nor a session may use it while that stands.
    pub(super) sealed: Option<Sealed>,
    // Not one of the files its pieces are in was there when its store was
    // made: it is in no session, its pieces kept, until a start, a recheck
    // or a move looks again. Found again at each load, never kept.
    pub(super) files_missing: bool,
    // It was said in the log that its folder leads elsewhere, until a recheck
    // or a store made over a folder that does not.
    pub(super) folder_said: bool,
    // A recheck let go of every piece while it was in no session: the end
    // of the check the session it joins makes is judged as a recheck's is
    // (`rejudge_after_check`). Taken by that join.
    pub(super) check_owed: bool,
    // The latest recheck, from the start of its check until the check's end
    // is judged (`rejudge_after_check`): its run goes on, and a refused
    // start holds only its download, as that judgement holds it.
    pub(super) rechecked: Option<Arc<Rechecked>>,
    // Why its pieces are read back: asked for by a recheck, until that
    // check ends (`rejudge_after_check`) or the torrent is stopped or
    // paused (`keep_intent`).
    pub(super) check: CheckCause,
    // Waits for room on its disk, and how: the service's wait for it is in
    // `Inner::disk_waits`.
    pub disk_held: Option<DiskHeld>,
    // Why its start was refused, while it is held from starting: the
    // figures it shows, as a usenet job kept for the disk shows them.
    pub start_refused: Option<weaver_server_disk::operations::start_rule::StartRefused>,
    pub queued: bool,
    // Its place among the torrents still downloading, from 1, as the queue
    // was last applied; None while it seeds (qBittorrent
    // `TorrentImpl::queuePosition`).
    pub queue_rank: Option<u32>,
    // Who holds it stopped, while a hold does.
    pub paused_by: Option<HoldOrigin>,
    // The operator's level for each file, as stored.
    pub levels: Vec<FilePriority>,
    pub(super) speeds: (u64, u64),
    // Since when its download rate has stayed under the slow threshold
    // while it could be slow, and whether that has lasted the whole timer:
    // in memory only, never stored (libtorrent `torrent::m_inactive`).
    slow_since: Option<i64>,
    slow: bool,
    // Its established peers, the seeders among them, and the peers still
    // in their handshake.
    pub(super) peers: (u32, u32, u32),
    // Where a move goes, while it is under way.
    pub moving: Option<Moving>,
    // A start of its run was left for the end of that move
    // (`start_waits_on_move`): the move's end makes one pass over the
    // queue for it, and none otherwise.
    pub(super) start_held: bool,
    // Its landing (`land_complete`) found that move under way: the move's
    // end begins it.
    pub(super) landing_held: Option<HeldLanding>,
    // Read from the database at start, and its start not judged yet in
    // this run: one that downloaded before is promised what it has left,
    // unjudged, whether its join or a pass judges it first. False for one
    // added in this run, and once its start is judged.
    pub restored_unjudged: bool,
    // A removal has begun writing its mark: no move starts, and a failure
    // leaves the torrent to the removal (`remove_as`).
    pub(super) removing: bool,
    // A failure that came while `removing` was set, for the removal to
    // act on if it does not go ahead (`fail`).
    pub failed_removing: Option<super::FailCause>,
    // A change of its files' levels that copies bytes out of its side
    // store, while it is under way.
    pub leveling: Option<Leveling>,
    // Why its files' bytes did not copy out of its side store, until it is
    // started again: the words beside its stop, which its kept intent holds.
    pub(super) copy_error: Option<super::fault::Shared<std::io::Error>>,
    // Why the move to its save folder, owed since it completed, failed: it
    // seeds from where it is, and the next start moves it.
    pub move_failed: Option<super::ActionError>,
    // How many pieces had passed their check in seed mode when they were
    // last kept.
    pub seed_verified: usize,
    // Whether the database refused the row that says it left seed mode,
    // and has not kept one since: warned of once, not at every pass that
    // writes it again.
    pub seed_left_refused: bool,
    // The same for the row that keeps the pieces it checked in seed mode.
    pub seed_verified_refused: bool,
    // Each file's bytes in hand: the checkpoint's until the session has
    // checked the files, then the session's.
    file_have: Vec<u64>,
    // Their sum, padding left out: the bytes it holds, kept with them so a
    // goal check walks no file.
    pub(super) have_bytes: u64,
    // The pieces it kept, until its store is back.
    pub(super) kept_pieces: u32,
    // What the boot read of its rows for its first store and its first
    // attach, each taken by the one it is for; a later one reads its row.
    pub kept_at_boot: Option<Option<Kept>>,
    pub(super) stamps_at_boot: Option<Vec<(u32, i64)>>,
    pub(super) verified_at_boot: Option<Option<Vec<u8>>>,
    // Held while a session takes it and while it is removed, so the two
    // never cross: a torrent removed is never put in a session after, and
    // one put in a session is removed from it.
    pub gate: Arc<tokio::sync::Mutex<()>>,
    // An engine mark applies immediately and stays pending until durable.
    pub(super) i2p_pending: bool,
    // Held while a step writes for it with the list unlocked (its metadata
    // taken in `prepare`, an intent or a move), from the read of what
    // it writes to the setting of what was written: an edit of the torrent
    // waits for it, in the order the edits came.
    pub(super) unlocked: UnlockedClaim,
}

#[cfg(any(test, feature = "test-support"))]
impl Live {
    /// The peers it bans.
    pub fn banned(&self) -> &[weaver_torrent::Ban] {
        &self.resume.banned
    }

    /// Whether a step writes for it with the list unlocked.
    pub fn in_unlocked_step(&self) -> bool {
        self.unlocked.held()
    }
}

// `Live::complete` of a torrent with `record`.
pub(super) fn complete(record: &TorrentRecord) -> bool {
    record.completed_at_ms.is_some()
}

// `Live::unpacking` of a torrent with `record`.
pub(super) fn unpacking(record: &TorrentRecord) -> bool {
    record.unpack_in_force.unwrap_or_default() && !record.unpack_over
}

// A step under way that writes for the torrent with the list unlocked,
// and the turns of the edits that came while it ran.
#[derive(Default)]
pub(super) struct UnlockedClaim {
    // Alive while the step runs. The step holds the token, so one that
    // ends any way, failed, cancelled or panicked, lets go of it.
    token: std::sync::Weak<()>,
    // The edits that came while the step ran take their turns here, first
    // come first: the step holds it until it ends.
    turns: Option<Arc<tokio::sync::Mutex<()>>>,
}

impl UnlockedClaim {
    // Whether the step runs: a pass leaves what it would write of the
    // torrent for after it.
    pub(super) fn held(&self) -> bool {
        self.token.strong_count() > 0
    }

    // What an edit waits on before it changes the torrent: the step while
    // it runs, and the edits that came during it while they take their
    // turns. None when nothing is before it.
    pub(super) fn before_an_edit(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        let turns = self.turns.as_ref()?;
        (self.held() || turns.try_lock().is_err()).then(|| Arc::clone(turns))
    }

    // What the step runs under: an edit that comes from now waits for it.
    pub(super) fn begin(&mut self) -> UnlockedStep {
        let token = Arc::new(());
        let turns = Arc::new(tokio::sync::Mutex::new(()));
        let turn = Arc::clone(&turns)
            .try_lock_owned()
            .expect("a new lock is free");
        self.token = Arc::downgrade(&token);
        self.turns = Some(turns);
        UnlockedStep {
            _token: token,
            _turn: turn,
        }
    }
}

// A step that writes for a torrent with the list unlocked, from its claim
// to its end: dropped, the edits that waited for it go on.
pub(super) struct UnlockedStep {
    _token: Arc<()>,
    _turn: tokio::sync::OwnedMutexGuard<()>,
}

// How the restore of a torrent's job from its checkpoint stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RestoreState {
    // Its job is here, or there is none to restore.
    Done,
    // It is to come back, in its turn.
    Coming,
    // It waits for torrents to be on: until then none begins.
    Off,
}

impl Live {
    // The name its file goes by when it is one file with no folder of its
    // own, by its layout.
    pub(super) fn single_file(&self) -> Option<String> {
        let layout = self
            .layout
            .as_deref()
            .filter(|layout| layout.is_single_file())?;
        let file = layout.file(0)?;
        Some(crate::torrents::model::current_name(&self.renamed, 0, &file.name).to_owned())
    }

    // Its files: the names they go by and the metainfo's lengths, at the
    // levels it holds.
    pub(super) fn files(&self) -> Vec<TorrentFile> {
        files_of(self.layout.as_deref(), &self.renamed, &self.levels)
    }

    // The tracker rule it is under, while that rule stands.
    pub(super) fn rule<'r>(&self, rules: &'r Rules) -> Option<&'r TrackerRule> {
        rules.of(self.rule_id)
    }

    // A torrent whose ledger and peers the database holds as given, as of
    // `now`. Its seeding run starts again from zero: the time Weaver was
    // down is no seeding.
    pub fn new(
        record: TorrentRecord,
        mut counters: TorrentCounters,
        resume: ResumePeers,
        now: i64,
    ) -> Self {
        let written = counters;
        counters.consecutive_seeding_s = 0;
        // Spread by job, so torrents restored together do not all write
        // their times at one tick.
        let times_at_ms = now - times_offset_ms(record.job_id);
        Self {
            record,
            identity: TorrentIdentity::fresh(),
            rule_id: None,
            trackers: Arc::from(Vec::new()),
            ledger: Ledger {
                written: Some((written, resume.clone())),
                peers_at_ms: now,
                times_at_ms,
                lost: Arc::default(),
                row_owed: Arc::default(),
                saved: Arc::new(std::sync::Mutex::new(PeersSaved::written(&resume))),
            },
            resume,
            names: Vec::new(),
            renamed: Arc::default(),
            total: 0,
            layout: None,
            store: None,
            intake: None,
            attached: None,
            uncounted: Vec::new(),
            ends_owed: Vec::new(),
            fetching: None,
            resolving: None,
            adding_done: None,
            pending_web_seeds: Vec::new(),
            operator_web_seeds: Arc::from([]),
            attaching: None,
            route: RouteSlot::default(),
            held: None,
            about: About::default(),
            start: LedgerTotals::of(&counters),
            counters,
            seen: TorrentTotals::default(),
            timed: Timed::at(now),
            engine: Engine::Absent,
            run_error: None,
            restore_held: None,
            sealed: None,
            files_missing: false,
            folder_said: false,
            check_owed: false,
            rechecked: None,
            check: CheckCause::Joining,
            disk_held: None,
            start_refused: None,
            queued: false,
            queue_rank: None,
            paused_by: None,
            levels: Vec::new(),
            speeds: (0, 0),
            slow_since: None,
            slow: false,
            peers: (0, 0, 0),
            moving: None,
            start_held: false,
            landing_held: None,
            restored_unjudged: false,
            removing: false,
            failed_removing: None,
            leveling: None,
            copy_error: None,
            move_failed: None,
            seed_verified: 0,
            seed_left_refused: false,
            seed_verified_refused: false,
            file_have: Vec::new(),
            have_bytes: 0,
            kept_pieces: 0,
            kept_at_boot: None,
            stamps_at_boot: None,
            verified_at_boot: None,
            gate: Arc::default(),
            i2p_pending: false,
            unlocked: UnlockedClaim::default(),
        }
    }

    pub fn complete(&self) -> bool {
        complete(&self.record)
    }

    // Short of complete, with its store holding every file it wants whole:
    // the next settle completes it once its session counts them too
    // (`session_counted`). One that wants none has every file it wants, and
    // completes too (libtorrent `piece_picker::is_finished` with
    // every piece filtered, `update_peer_interest` -> `finished()`,
    // torrent.cpp:5880-5915 at v2.0.15; qBittorrent `handleTorrentFinished`
    // on the `torrent_finished_alert`).
    pub(super) fn completes(&self) -> bool {
        let levels = &self.levels;
        !self.complete()
            && self.store.as_ref().is_some_and(|store| {
                store.has_files(|file| levels.get(file).copied().unwrap_or_default().wanted())
            })
    }

    // Whether its session counts every file it wants whole, as its store
    // does: the store has a piece before the session counts it, and a torrent
    // complete in between would seed with its last piece still counted out.
    // The session tells the storage of each file it makes whole, which brings
    // the settle back. One in no session, or whose session gives no figures,
    // as while it checks the files, goes by its store alone, as its row does.
    fn session_counted(&self) -> bool {
        let (Some(attached), Some(layout)) = (&self.attached, &self.layout) else {
            return true;
        };
        attached
            .handle
            .file_progress_of(0..layout.file_count())
            .is_none_or(|counted| {
                crate::torrents::store::has_files(layout, &counted, |file| {
                    self.levels.get(file).copied().unwrap_or_default().wanted()
                })
            })
    }

    // Whether its download is over: its store has every file it wants and its
    // session counts what its store has. Until then its row would show it
    // short.
    pub fn download_over(&self) -> bool {
        self.completes() && self.session_counted()
    }

    // Whether it completes as it stands, which a settle and a stop both ask:
    // its download is over and no unpacking of it is under way. A store lets
    // go of its tee once its unpacking is over (`let_go_of_tee`), and one
    // that downloads again unpacks no more (`Live::unpacking`).
    pub(super) fn completion_due(&self) -> bool {
        self.download_over()
            && !(self.unpacking()
                && self
                    .store
                    .as_ref()
                    .is_some_and(|store| store.tee().is_some()))
    }

    // Whether a complete torrent with `held` as its levels is short of
    // complete: a file it wants is not whole, as when a file it ignored is
    // wanted again (qBittorrent `TorrentImpl::prioritizeFiles` clears
    // `m_hasFinishedStatus`, torrentimpl.cpp:3045-3057; libtorrent
    // `resume_download`, torrent.cpp:8653-8676 at v2.0.15), or when it was
    // stored complete with levels a write after it changed. What it has is
    // its store's, or, before its store is open, the pieces it kept; one
    // that kept none, or is in seed mode, which has every piece as added,
    // is taken as whole until its store says otherwise. One whose
    // unpacking is over reopens with no tee, and does not unpack again.
    pub(super) fn reopens(&self, held: &[FilePriority]) -> bool {
        let wanted = |file: usize| held.get(file).copied().unwrap_or_default().wanted();
        let whole = match (&self.store, &self.layout) {
            (Some(store), _) => store.has_files(wanted),
            (None, Some(layout))
                if !self.record.seed_mode && matches!(self.kept_at_boot, Some(Some(_))) =>
            {
                crate::torrents::store::has_files(layout, &self.file_have, wanted)
            }
            (None, _) => true,
        };
        self.complete() && !whole
    }

    // Whether its job unpacks, as its metainfo fixed it, and its unpacking
    // is not over: the one owner of whether it makes a tee and takes the
    // tee's branch. One whose unpacking ended, whole or short, and that
    // downloads again, as when a file it ignored is wanted, makes none: its
    // unpacking does not run again, and its outputs and history stay.
    pub fn unpacking(&self) -> bool {
        unpacking(&self.record)
    }

    // Whether it super-seeds, in its record and in its session at once: a
    // session started later takes it from the record.
    pub(super) fn set_super_seeding(&mut self, on: bool) {
        self.record.super_seeding = on;
        if let Some(attached) = &self.attached {
            attached.handle.set_super_seeding(on);
        }
    }

    // Complete, or with every piece it wants had as the session last said.
    // A torrent in seed mode has every piece as added and seeds from the
    // start (libtorrent `torrent_flags::seed_mode`: the picker is created
    // having all; qBittorrent queues it as a seed), until its session says
    // a piece failed and it left seed mode.
    pub(super) fn seeding(&self) -> bool {
        status::seeding(self.complete(), &self.engine) || self.record.seed_mode
    }

    // Whether it is marked slow.
    pub fn slow(&self) -> bool {
        self.slow
    }

    pub(super) fn clear_slow(&mut self) {
        self.slow_since = None;
        self.slow = false;
    }

    // Whether it may become slow: it holds a turn and runs in its session
    // with its metadata, past any check, not paused, queued, held, seeding
    // or forced.
    fn may_be_slow(&self) -> bool {
        self.resumed()
            && !self.queued
            && self.paused_by.is_none()
            && !self.seeding()
            && !self.record.forced
            && self.fetching.is_none()
            && self.attached.is_some()
            && self.engine.running()
    }

    // Its slow mark after a reading at `now` under `torrent`, as libtorrent
    // `torrent::second_tick` and `on_inactivity_tick` keep it: slow once its
    // download rate has stayed under the threshold for the whole timer,
    // and not at the first reading at or over it, which starts the timer
    // again. Returns whether the mark changed.
    pub(super) fn mark_slow(&mut self, torrent: &TorrentConfig, now: i64) -> bool {
        let was = self.slow;
        if !torrent.dont_count_slow_torrents
            || !self.may_be_slow()
            || self.speeds.0 >= torrent.slow_download_rate()
        {
            self.clear_slow();
        } else {
            let since = *self.slow_since.get_or_insert(now);
            self.slow = now.saturating_sub(since) >= torrent.slow_inactive_ms();
        }
        self.slow != was
    }

    // Whether it has download work in hand: running, not queued, short of a
    // seed, and fetching its metadata or in its session.
    pub fn downloading(&self) -> bool {
        self.resumed()
            && !self.queued
            && !self.seeding()
            && (self.fetching.is_some() || self.attached.is_some())
    }

    // What it shows until its store is back, from what was stored: the
    // pieces it kept, as the store restored from them will have.
    pub(super) fn kept(&mut self, kept: Option<&Kept>) {
        if let (Some(kept), Some(layout)) = (kept, &self.layout) {
            let (count, file_have) = kept.had(layout);
            self.hold(file_have);
            self.kept_pieces = count;
        }
    }

    // Fold what the session moved since the last reading into the ledger,
    // and run its durations to `now`: taken before anything changes what
    // the torrent is doing, so what came before the change counts as what
    // the torrent was doing then.
    pub fn settle(&mut self, now: i64) {
        let reading = self.reading(now);
        self.keep(reading);
    }

    // The tick found the clock stepped back to `now`: its durations run
    // from there.
    pub(super) fn clock_stepped_back(&mut self, now: i64) {
        self.timed = self.timed.stepped_back(now);
    }

    // Keep each file's bytes in hand, and their sum.
    pub(super) fn hold(&mut self, file_have: Vec<u64>) {
        self.have_bytes = on_disk(self.layout.as_deref(), &file_have);
        self.file_have = file_have;
    }

    // Keep a reading as what the session last said; the bytes it moved
    // since the reading before are counted on the egress its leg runs on.
    pub(super) fn keep(&mut self, reading: Reading) {
        let (received, sent) = reading.moved;
        if let Some(leg) = self.attached.as_ref().and_then(|a| a.leg.as_ref()) {
            leg.network
                .record_torrent_bytes(leg.egress_id, received, sent);
        }
        self.hold(reading.file_have);
        self.counters = reading.counters;
        self.seen = reading.seen;
        self.timed = reading.timed;
    }

    // What of the ledger and peers the database does not hold yet, taken
    // as written, and none when nothing changed. The ledger goes whenever
    // it changed, so after a crash the torrent shows what its last tick
    // knew, as its pieces do. The peers go once a minute has passed since
    // they were last taken, or at once when `at_once`; they are the
    // session's while it runs the torrent, and one stopped by an error
    // keeps those last taken.
    // The peers and bans its next start begins with, as just written whole
    // to the database (`set_torrent_metainfo`): the next take writes them
    // only once they change. What the database holds of them moved with
    // that write, on the torrent's lane (`checkpoints::save_peers_whole`).
    pub(super) fn peers_written(&mut self, peers: ResumePeers) {
        if let Some((_, written)) = &mut self.ledger.written {
            written.clone_from(&peers);
        }
        self.resume = peers;
    }

    // What the database holds of its saved peers and bans, moved by each
    // write of them on the torrent's lane.
    pub(super) fn peers_saved(&self) -> Arc<Mutex<PeersSaved>> {
        Arc::clone(&self.ledger.saved)
    }

    // What the database holds of its saved peers and bans, as a restore
    // read it: its next save reckons from it.
    pub(super) fn peers_saved_as(&mut self, saved: PeersSaved) {
        *super::locked(&self.ledger.saved) = saved;
    }

    pub fn take_resume(&mut self, now: i64, at_once: bool) -> Option<Resume> {
        // While a step writes for it unlocked nothing is taken: a metadata
        // step writes its peers and bans with its metainfo, and a batch
        // pause or resume takes them as it applies its intents. The next
        // take after the step writes what changed.
        if self.unlocked.held() {
            return None;
        }
        if self.ledger.lost.swap(false, Ordering::AcqRel) {
            self.ledger.written = None;
        }
        if at_once || now - self.ledger.peers_at_ms >= PEERS_EVERY_MS {
            if let Some(peers) = self
                .attached
                .as_ref()
                .and_then(|attached| attached.handle.resume_peers())
            {
                self.resume = peers;
            }
            self.ledger.peers_at_ms = now;
        }
        let times_due = at_once || now - self.ledger.times_at_ms >= TIMES_EVERY_MS;
        let (counters, peers) = match &self.ledger.written {
            Some((counters, peers)) => (
                (if times_due {
                    *counters != self.counters
                } else {
                    !same_but_times(counters, &self.counters)
                })
                .then_some(self.counters),
                (!same_peers(peers, &self.resume)).then(|| self.resume.clone()),
            ),
            None => (Some(self.counters), Some(self.resume.clone())),
        };
        if counters.is_some() {
            self.ledger.times_at_ms = now;
        }
        let kept = match (&counters, &self.ledger.written) {
            (None, Some((written, _))) => *written,
            _ => self.counters,
        };
        self.ledger.written = Some((kept, self.resume.clone()));
        (counters.is_some() || peers.is_some()).then(|| Resume {
            counters,
            peers,
            lost: Arc::clone(&self.ledger.lost),
            saved: Arc::clone(&self.ledger.saved),
        })
    }

    pub(super) fn resumed(&self) -> bool {
        self.record.intent() == TorrentIntent::Resumed
    }

    // A write of how many times its download ended, or that its unpacking
    // is over, failed: its checkpoints write both again until one lands.
    pub(super) fn owe_row(&self) {
        self.ledger.row_owed.fetch_add(1, Ordering::AcqRel);
    }

    // What its row lacks of memory, while a failed write left it owed.
    pub(super) fn owed_row(&self) -> Option<OwedRow> {
        OwedRow::taken(
            self.record.download_ends,
            self.record.unpack_over,
            self.record.unpack_end.as_ref(),
            &self.ledger.row_owed,
        )
    }

    // Whether a start of the torrent's run now would wait on a move of its
    // files. The start after an error forgets every piece to check them
    // all (`ManagedTorrent::start`), which opens the files to reads
    // (`TorrentStore::check_every_piece`), and a move holds the files
    // until it ends, a copy to another disk included. The move owns the
    // check of them until then, as it does for a recheck asked for
    // meanwhile: the start is left, and marked held, for the pass the
    // move ends with (`end_moving`).
    pub(super) fn start_waits_on_move(&mut self) -> bool {
        let waits = matches!(self.moving, Some(Moving::Dir(_) | Moving::Files))
            && self.attached.as_ref().is_some_and(|attached| {
                attached.handle.with_state(|state| {
                    matches!(state, weaver_torrent::ManagedTorrentState::Error(_))
                })
            });
        self.start_held |= waits;
        waits
    }

    // The session took a change to the torrent's run, or refused it.
    pub fn ran(&mut self, result: Result<(), weaver_torrent::RunFault>) {
        if let Err(error) = &result {
            tracing::warn!(job_id = self.record.job_id.0, error = %error, "a torrent's run did not change");
        }
        self.run_error = result.err().map(Shared::from);
    }

    // A write found no room: the session fetches nothing for the torrent
    // and keeps seeding it, as it last reported.
    pub(super) fn upload_mode(&self) -> bool {
        matches!(
            self.engine,
            Engine::Live {
                upload_mode: true,
                ..
            }
        )
    }

    // The pieces, and how many of them it has verified; until its store
    // is back, how many it kept.
    pub(super) fn pieces(&self) -> Option<TorrentPieces> {
        let layout = self.layout.as_ref()?;
        let have = match &self.store {
            Some(store) => store.count(),
            None => self.kept_pieces,
        };
        Some(TorrentPieces {
            count: layout.piece_count(),
            size: layout.piece_length(),
            have,
        })
    }

    // How announcing to each tracker went: in the session's latest run, or
    // while a magnet's metadata is fetched, in the fetch.
    pub(super) fn announces(&self) -> Vec<TrackerAnnounce> {
        match &self.attached {
            Some(attached) => attached.handle.tracker_announces(),
            None => self
                .fetching
                .as_ref()
                .and_then(|fetch| fetch.trackers.as_ref())
                .map_or_default(|table| table.announces()),
        }
    }

    // What the session says of the torrent now, over what was kept of it:
    // the one reading the views show and the ledger keeps. Its durations
    // run to `now` as its bytes do: the time since the last kept reading
    // is active while the session runs the torrent, and finished while it
    // seeds.
    pub fn reading(&self, now: i64) -> Reading {
        let mut reading = self.sampled(now);
        let state = status::project(&self.observed(reading.engine.clone())).state;
        reading.timed = self.timed.advanced(
            now,
            matches!(reading.engine, Engine::Live { .. }),
            state == TorrentState::Seeding,
            &mut reading.counters,
        );
        reading
    }

    // Each file's bytes in hand now, as a reading gives them.
    pub(super) fn file_have_now(&self) -> Vec<u64> {
        let mut file_have = self.file_have.clone();
        if let Some(attached) = &self.attached {
            take_file_have(
                &mut file_have,
                &attached.handle.stats().file_progress,
                self.store.as_deref(),
            );
        }
        file_have
    }

    // `file_have_now` for the files in `files` alone, the same values,
    // reading only those files' figures.
    pub(super) fn file_have_page(&self, files: std::ops::Range<usize>) -> Vec<u64> {
        let kept = |files: std::ops::Range<usize>| -> Vec<u64> {
            files
                .map(|file| self.file_have.get(file).copied().unwrap_or(0))
                .collect()
        };
        let Some(attached) = &self.attached else {
            return kept(files);
        };
        if let Some(reported) = attached.handle.file_progress_of(files.clone()) {
            return reported;
        }
        match self.store.as_deref() {
            Some(store) => store.file_have_of(files),
            None => kept(files),
        }
    }

    // Of the files in `files`, by index, those it wants and holds whole:
    // padding is none of them. What it holds is its store's, as its
    // completion reads it (`completes`, `reopens`), else its session's, or,
    // before either, the pieces it kept; one that kept none, or is in seed
    // mode, holds every file as `reopens` takes it to. Reads only those
    // files' figures.
    pub(super) fn whole_wanted(&self, files: std::ops::Range<usize>) -> Vec<usize> {
        let Some(layout) = self.layout.as_deref() else {
            return Vec::new();
        };
        let files = files.start.min(layout.file_count())..files.end.min(layout.file_count());
        let have = match (self.store.as_deref(), &self.attached) {
            (Some(store), _) => Some(store.file_have_of(files.clone())),
            (None, Some(_)) => Some(self.file_have_page(files.clone())),
            (None, None)
                if !self.record.seed_mode && matches!(self.kept_at_boot, Some(Some(_))) =>
            {
                Some(self.file_have_page(files.clone()))
            }
            (None, None) => None,
        };
        files
            .enumerate()
            .filter_map(|(at, index)| {
                let file = layout.file(index)?;
                let wanted = self.levels.get(index).copied().unwrap_or_default().wanted();
                let whole = have
                    .as_ref()
                    .is_none_or(|have| have.get(at).copied().unwrap_or(0) >= file.length);
                (!file.padding && wanted && whole).then_some(index)
            })
            .collect()
    }

    // `whole_wanted` of a torrent complete or not: one short of a file does
    // not hold what it has no figure for.
    pub(super) fn whole_now(&self, files: std::ops::Range<usize>) -> Vec<usize> {
        let mut whole = self.whole_wanted(files.clone());
        if !self.complete()
            && let Some(layout) = self.layout.as_deref()
        {
            let files = files.start.min(layout.file_count())..files.end.min(layout.file_count());
            let have = self.file_have_page(files.clone());
            whole.retain(|&index| {
                let length = layout.file(index).map_or(0, |file| file.length);
                have.get(index - files.start).copied().unwrap_or(0) >= length
            });
        }
        whole
    }

    // The ledger with what the session, whose totals are `seen` now, moved
    // since the last kept reading, and those bytes on the wire, received
    // and sent: the blocks and every other message around them.
    fn counted(&self, seen: &TorrentTotals, now: i64) -> (TorrentCounters, (u64, u64)) {
        let (up, down) = (
            seen.uploaded_bytes.saturating_sub(self.seen.uploaded_bytes),
            seen.fetched_bytes.saturating_sub(self.seen.fetched_bytes),
        );
        let moved = (
            down + seen
                .fetched_protocol_bytes
                .saturating_sub(self.seen.fetched_protocol_bytes),
            up + seen
                .uploaded_protocol_bytes
                .saturating_sub(self.seen.uploaded_protocol_bytes),
        );
        let mut counters = self.counters;
        counters.uploaded_bytes += up;
        counters.downloaded_bytes += down;
        count_waste(&mut counters, &self.seen, seen);
        if up + down > 0 {
            counters.last_activity_ms = Some(now);
        }
        (counters, moved)
    }

    // The torrent leaves the session it had in `attached`, its last kept
    // reading taken: `last_readings` counts what the session moves after it,
    // once what this returns is dropped, the session having let it go.
    pub(super) fn leaves(&mut self, attached: &Attached) -> LettingGo {
        let (held, let_go) = tokio::sync::watch::channel(());
        self.uncounted.push(Left {
            run: LeftRun {
                session: Arc::clone(&attached.session),
                handle: Arc::clone(&attached.handle),
                let_go,
            },
            egress: attached
                .leg
                .as_ref()
                .map(|leg| (Arc::clone(&leg.network), leg.egress_id)),
            seen: self.seen,
        });
        LettingGo { _held: held }
    }

    // Where the torrent ran in the sessions it left whose last reading is
    // not kept yet.
    pub(super) fn left_runs(&self) -> impl Iterator<Item = LeftRun> + '_ {
        self.uncounted.iter().map(|left| left.run.clone())
    }

    // `left_runs`, and where it is in a session: a run of it that a pause
    // ended there closes its connections as one it left does. A reading
    // counts what that one moved, as the torrent is still in the session.
    pub(super) fn ended_runs(&self) -> impl Iterator<Item = LeftRun> + '_ {
        let paused = self.attached.as_ref().map(|attached| LeftRun {
            session: Arc::clone(&attached.session),
            handle: Arc::clone(&attached.handle),
            // Nobody takes it out: there is no letting go to wait for.
            let_go: tokio::sync::watch::channel(()).1,
        });
        self.left_runs().chain(paused)
    }

    // What each session left in `closed` moved after the last reading kept
    // in it joins the ledger, whether or not the torrent is in another
    // since: that one goes on from it too. Whether any was counted.
    pub(super) fn count_last(&mut self, closed: &[LeftRun], now: i64) -> bool {
        let (last, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.uncounted)
            .into_iter()
            .partition(|left| {
                closed
                    .iter()
                    .any(|run| Arc::ptr_eq(&run.handle, &left.run.handle))
            });
        self.uncounted = waiting;
        for left in &last {
            let late = left.run.handle.totals().since(&left.seen);
            let seen = self.seen + late;
            let (counters, (received, sent)) = self.counted(&seen, now);
            if let Some((network, egress_id)) = &left.egress {
                network.record_torrent_bytes(*egress_id, received, sent);
            }
            self.counters = counters;
            self.seen = seen;
            if let Some(attached) = &self.attached {
                attached.handle.count_from_last_session(late);
            }
        }
        !last.is_empty()
    }

    // Keep what is asked of the torrent. One asked to stop starts anew when
    // it runs again, also while its route is down and no session holds it,
    // and a recheck under way no longer shows (qBittorrent
    // `TorrentImpl::stop` ends the stop condition a recheck set).
    pub(super) fn keep_intent(&mut self, kept: KeptIntent) {
        if kept != KeptIntent::Intent(TorrentIntent::Resumed) {
            self.identity.starts_anew();
            self.check = CheckCause::Joining;
        }
        self.record.kept = kept;
    }

    // The session's figures for the torrent now, over what was kept of it,
    // with its durations as last kept.
    fn sampled(&self, now: i64) -> Reading {
        let Some(attached) = &self.attached else {
            return Reading {
                engine: Engine::Absent,
                file_have: self.file_have.clone(),
                checked: None,
                counters: self.counters,
                seen: self.seen,
                timed: self.timed,
                moved: (0, 0),
                run: (0, 0),
                speeds: (0, 0),
                peers: (0, 0, 0),
            };
        };
        let stats = attached.handle.stats();
        let engine = Engine::of(&stats);
        let mut file_have = self.file_have.clone();
        take_file_have(&mut file_have, &stats.file_progress, self.store.as_deref());
        // How far a check under way has read (libtorrent
        // `torrent_status::progress` while `checking_files`, torrent.cpp:2625
        // and :12278-12292, v2.0.15).
        let checked = matches!(engine, Engine::Starting | Engine::Checking).then(|| {
            if stats.total_bytes == 0 {
                0.0
            } else {
                (stats.progress_bytes as f64 / stats.total_bytes as f64).min(1.0)
            }
        });
        let live = stats.live.as_ref();
        // The session counts on from what the torrent had moved when it
        // took it, through every pause.
        let seen = attached.handle.totals();
        let (mut counters, moved) = self.counted(&seen, now);
        // The session's sighting of a complete copy, ours or a connected
        // peer's (libtorrent `torrent::status`'s `last_seen_complete`, the
        // `m_swarm_last_seen_complete` of `second_tick`); the latest kept
        // stands, as one from a run before or a peer since gone.
        let seen_complete = attached
            .handle
            .live()
            .and_then(|live| live.swarm_complete_ago())
            .map(|ago| now.saturating_sub(i64::try_from(ago.as_millis()).unwrap_or(i64::MAX)));
        counters.last_seen_complete_ms = counters.last_seen_complete_ms.max(seen_complete);
        Reading {
            engine,
            file_have,
            checked,
            counters,
            seen,
            timed: self.timed,
            moved,
            run: live.map_or((0, 0), |live| {
                (live.snapshot.fetched_bytes, live.snapshot.uploaded_bytes)
            }),
            speeds: live.map_or((0, 0), |live| {
                (live.download_speed.as_bytes(), live.upload_speed.as_bytes())
            }),
            peers: live.map_or((0, 0, 0), |live| {
                (
                    live.snapshot.peer_stats.live,
                    live.snapshot.peer_stats.live_seeders,
                    live.snapshot.peer_stats.connecting,
                )
            }),
        }
    }

    // Whether it was brought back with its record alone and its job is yet
    // to be restored from its checkpoint.
    pub(super) fn awaits_restore(&self) -> bool {
        self.store.is_none() && self.layout.is_some()
    }

    // How its restore stands: none runs while torrents are off.
    fn restore_state(&self) -> RestoreState {
        if !self.awaits_restore() {
            RestoreState::Done
        } else if self.held.as_ref().is_some_and(Held::off) {
            RestoreState::Off
        } else {
            RestoreState::Coming
        }
    }

    // Where it moves now that it is complete, while it owes that move.
    pub(super) fn landing_to(&self) -> Option<&String> {
        self.record.move_to.as_ref().filter(|_| self.complete())
    }

    // It downloads where it is not to stay: a location asked for is where
    // it moves once complete.
    pub(super) fn lands_later(&self) -> bool {
        self.record.move_to.is_some() && !self.complete()
    }

    // Why it is held out of every session for its files. Its store says so
    // for a folder that leads elsewhere, until a recheck.
    pub(super) fn files_held(&self) -> Option<FilesHeld> {
        if self
            .store
            .as_ref()
            .is_some_and(|store| store.folder_changed())
        {
            return Some(FilesHeld::FolderChanged);
        }
        self.files_missing.then_some(FilesHeld::Missing)
    }

    // It owes no move to its save folder from here.
    pub(super) fn landed(&mut self) {
        self.record.move_to = None;
        self.move_failed = None;
    }

    // Why its pieces are read back, with the session reporting `engine`. A
    // recheck asked for that ended is not over until it is judged; one that
    // ended in an error, or that was stopped before its end, is.
    fn checking(&self, engine: &Engine) -> CheckCause {
        match engine {
            Engine::Live { .. } | Engine::Paused { .. } | Engine::NeedsCertificate => {}
            Engine::Absent
            | Engine::Starting
            | Engine::Checking
            | Engine::Error(_)
            | Engine::Linked(_) => return self.check,
        }
        let checked = self.check == CheckCause::Asked
            && self.run_error.is_none()
            && self.restore_held.is_none()
            && self
                .rechecked
                .as_ref()
                .zip(self.attached.as_ref())
                .is_some_and(|(rechecked, attached)| {
                    Arc::ptr_eq(&rechecked.run, &attached.handle) && attached.handle.is_checked()
                });
        match checked {
            true => CheckCause::Unjudged,
            false => self.check,
        }
    }

    // Everything the state is read from, with the session reporting
    // `engine`.
    pub fn observed(&self, engine: Engine) -> Observed {
        // Shown once its session is in upload mode for it.
        let disk_space = match self.disk_held {
            Some(DiskHeld::Writing | DiskHeld::Fetching) => matches!(
                engine,
                Engine::Live {
                    upload_mode: true,
                    ..
                }
            ),
            Some(DiskHeld::Starting) => true,
            None => false,
        };
        // Stopped in its session for files it may not write: the store
        // knows which, where the session has words alone.
        let fault = matches!(engine, Engine::Error(_))
            .then(|| self.store.as_ref()?.linked_fault())
            .flatten();
        let check = self.checking(&engine);
        let engine = match fault {
            Some(fault) => Engine::Linked(fault),
            None => self
                .run_error
                .clone()
                .map(EngineFault::Run)
                .or_else(|| self.restore_held.clone().map(EngineFault::RestoreHeld))
                .map_or(engine, Engine::Error),
        };
        Observed {
            // In no session while its job is yet to come back, it shows that
            // it starts from what was saved, as qBittorrent shows a torrent
            // whose resume data it is still loading (CheckingResumeData).
            // With torrents off nothing brings the job back: it is in no
            // session, and its hold says why.
            engine: match self.restore_state() {
                RestoreState::Coming => match engine {
                    Engine::Absent => Engine::Starting,
                    engine => engine,
                },
                RestoreState::Done | RestoreState::Off => engine,
            },
            check,
            // One whose stored metainfo does not decrypt has its metadata;
            // it is held, not fetching, and says why.
            has_metadata: self.layout.is_some() || self.sealed.is_some(),
            fetch: self.fetching.as_ref().map(|fetch| *fetch.phase.borrow()),
            complete: self.complete(),
            kept: self.record.kept,
            queued: self.queued,
            paused_by: self.paused_by,
            held: self.held.clone(),
            moving: match &self.moving {
                Some(Moving::Dir(_) | Moving::Files | Moving::Outputs | Moving::Rename) => true,
                Some(Moving::Recheck) | None => false,
            },
            restore_held: self.restore_held.clone(),
            move_failed: self.move_failed.clone(),
            files_held: self.files_held(),
            disk_space,
            listers_unknown: self
                .store
                .as_ref()
                .is_some_and(|store| store.listers_unknown()),
            // Its start was refused by a disk that never holds it.
            disk_too_small: disk_space
                && self
                    .start_refused
                    .is_some_and(|refused| refused.too_small()),
            // Read by the view, which holds the torrent's terms.
            goal_met: false,
        }
    }
}

// Fold into the ledger the bytes the session threw away between its totals
// `then` and `now`, so its wasted bytes are the torrent's across restarts.
pub fn count_waste(counters: &mut TorrentCounters, then: &TorrentTotals, now: &TorrentTotals) {
    counters.failed_bytes = counters
        .failed_bytes
        .saturating_add(now.failed_bytes.saturating_sub(then.failed_bytes));
    counters.redundant_bytes = counters
        .redundant_bytes
        .saturating_add(now.redundant_bytes.saturating_sub(then.redundant_bytes));
}

// The longest time between two readings of a seeding torrent that its
// seeding run spans. The tick reads every torrent every ten seconds, so a
// longer gap is time the process did not run.
pub const SEEDING_RUN_GAP_MS: i64 = 5 * 60 * 1000;

// The instant a torrent's durations run to, and the milliseconds each ran
// past the whole seconds its counter holds: a reading carries them over,
// so no part of a second is lost between readings.
#[derive(Debug, Clone, Copy)]
pub struct Timed {
    at_ms: i64,
    pub(super) active_ms: u64,
    finished_ms: u64,
    consecutive_ms: u64,
}

impl Timed {
    pub fn at(now: i64) -> Self {
        Self {
            at_ms: now,
            active_ms: 0,
            finished_ms: 0,
            consecutive_ms: 0,
        }
    }

    // The clock was stepped back to `now`: the durations run from there,
    // and the time the clock lost is credited to nothing. Only the tick,
    // which reads the clock in turn, can tell a step back from a reading
    // that came late.
    pub fn stepped_back(self, now: i64) -> Self {
        Self {
            at_ms: now.min(self.at_ms),
            ..self
        }
    }

    // The milliseconds each duration ran past its whole seconds: the time
    // active, the time seeding and the current seeding run.
    pub(super) fn parts(&self) -> [u64; 3] {
        [self.active_ms, self.finished_ms, self.consecutive_ms]
    }

    // Run on to `now`: the time since runs into the active duration while
    // `active`, and into the finished one and the current seeding run while
    // `seeding`; a reading that is not `seeding` ends the run, and it starts
    // again from zero. A reading earlier than the last credits nothing and
    // leaves the instant where it was: a pass that read the clock before
    // it had the torrent may come after one that read it later, and the
    // time between the two is counted once. Readings further apart than
    // `SEEDING_RUN_GAP_MS` (the machine slept, or the process stood still)
    // end the run as a restart does: it starts again from zero at `now`,
    // while the active and finished durations take the whole time.
    pub fn advanced(
        self,
        now: i64,
        active: bool,
        seeding: bool,
        counters: &mut TorrentCounters,
    ) -> Self {
        let elapsed = u64::try_from(now - self.at_ms).unwrap_or(0);
        let gap = now - self.at_ms > SEEDING_RUN_GAP_MS;
        let run = |part: u64, running: bool, seconds: &mut u64| {
            if !running {
                return part;
            }
            let ms = part.saturating_add(elapsed);
            *seconds = seconds.saturating_add(ms / 1000);
            ms % 1000
        };
        Self {
            at_ms: now.max(self.at_ms),
            active_ms: run(self.active_ms, active, &mut counters.active_duration_s),
            finished_ms: run(self.finished_ms, seeding, &mut counters.finished_duration_s),
            consecutive_ms: if seeding && !gap {
                run(
                    self.consecutive_ms,
                    true,
                    &mut counters.consecutive_seeding_s,
                )
            } else {
                counters.consecutive_seeding_s = 0;
                0
            },
        }
    }
}

// Whether two ledgers differ at most in the times that run on by themselves
// while a torrent sits: its durations and when a complete copy was last
// seen. Bytes moved, bytes wasted and activity are written at the tick they
// change.
fn same_but_times(a: &TorrentCounters, b: &TorrentCounters) -> bool {
    a.uploaded_bytes == b.uploaded_bytes
        && a.downloaded_bytes == b.downloaded_bytes
        && a.failed_bytes == b.failed_bytes
        && a.redundant_bytes == b.redundant_bytes
        && a.last_activity_ms == b.last_activity_ms
}

// The same peers and bans, in whatever order: the session lists the peers
// it never reached in no fixed order.
fn same_peers(a: &ResumePeers, b: &ResumePeers) -> bool {
    fn sorted<T: Ord + Copy>(items: &[T]) -> Vec<T> {
        let mut items = items.to_vec();
        items.sort_unstable();
        items
    }
    sorted(&a.peers) == sorted(&b.peers)
        && sorted(&a.banned) == sorted(&b.banned)
        && sorted(&a.found) == sorted(&b.found)
}

// Every file's bytes in hand. The session's progress counts only the files
// above Ignored, so each file's own figure is what is kept. While the
// session reports none, as while it checks the files, the store's figure
// stands: the pieces the check has found so far, or those the checkpoint
// it starts from vouches for, which are the pieces the torrent counts.
pub fn take_file_have(kept: &mut Vec<u64>, reported: &[u64], store: Option<&TorrentStore>) {
    if !reported.is_empty() {
        kept.clear();
        kept.extend_from_slice(reported);
    } else if let Some(store) = store {
        store.file_have_into(kept);
    }
}
