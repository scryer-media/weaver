// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};

use weaver_rules::job::RateLimit;
use weaver_server_composition::persistence::{ConflictFault, NoRoom, StoreFault};
use weaver_server_composition::settings::service::SettingsServiceQueries;
use weaver_server_composition::{Database, StateError};
use weaver_server_jobs::jobs::error::{
    ConflictCause, FilesUnsettled, InputFault, InternalFault, SchedulerError,
};
use weaver_server_jobs::jobs::{JobId, assembly::AssemblyError};
use weaver_server_orchestration::rss::{RssService, SearchNow};
use weaver_server_pipeline::{SchedulerHandle, SharedPipelineState};
use weaver_server_posting::{
    PlanFault, PostingAction, PostingError, PostingSettingsFault, RandomnessError,
};
use weaver_server_posting_store::{MAX_JOB_TAGS, StoreError, TagsFault, UploadStatus};
use weaver_server_rules::{Action, JobActions, Planned};
use weaver_server_rules_store::{ActionResult, Candidate, JobId as RuleJobId, RuleId, ScriptRun};
use weaver_server_settings::settings::model::CrossSeeding;
use weaver_server_settings::tags::TagsQueries;
use weaver_server_torrent_create::{
    CopyFault, CopyNotAdded, JobAction, RequestFault, TorrentCreateError,
};
use weaver_server_torrents::torrents::TorrentState;
use weaver_server_torrents::torrents::model::CrossSeedSourceKind;
use weaver_server_torrents::torrents::rename::RenameCause;
use weaver_server_torrents::torrents::service::{ActionError, AddError, TorrentService};

use super::{Rig, known_to_tags, queue_of, rig, uploads};
use crate::actions::{of_action, of_creation, of_posting, of_scheduler, of_state};
use crate::{Actions, RuleScripts, RuleSearches, rule_id};

const RULE: RuleId = RuleId(9);

// Notes what it is asked to run, one entry for each call, and runs all but
// the scripts named "refused".
#[derive(Default, Clone)]
struct Notes(Arc<Mutex<Vec<Vec<ScriptRun>>>>);

impl RuleScripts for Notes {
    async fn run(&self, runs: Vec<ScriptRun>, _acted: Vec<Candidate>) -> Vec<ActionResult> {
        let answers = runs
            .iter()
            .map(|run| match &*run.instance_id {
                "refused" => NotApplicable,
                _ => Applied,
            })
            .collect();
        self.0.lock().unwrap().push(runs);
        answers
    }
}

impl<S: RuleScripts, X: RuleSearches> Actions<S, X> {
    // What comes of `planned`, whose matches are of no matter here.
    async fn applied(&self, planned: Vec<Planned>) -> Vec<ActionResult> {
        self.apply(planned, Vec::new()).await
    }
}

fn script(job: u64, instance_id: &str) -> ScriptRun {
    ScriptRun {
        job: RuleJobId(job),
        rule: RULE,
        instance_id: instance_id.into(),
    }
}

// Notes what it is asked to search for, one entry for each call.
#[derive(Default, Clone)]
struct Asks(Arc<Mutex<Vec<Asked>>>);

// The jobs of one ask.
type Asked = Vec<(CrossSeedSourceKind, JobId)>;

impl RuleSearches for Asks {
    async fn search(&self, jobs: Vec<(CrossSeedSourceKind, JobId)>) -> ActionResult {
        self.0.lock().unwrap().push(jobs);
        ActionResult::Applied
    }
}

fn scheduler(state: &SharedPipelineState) -> SchedulerHandle {
    let (events, _) = tokio::sync::broadcast::channel(16);
    SchedulerHandle::new(events, state.clone())
}

const JOB: u64 = 900_001;
const NOBODY: u64 = 900_009;

struct Whole {
    rig: Rig,
    state: SharedPipelineState,
    torrent: JobId,
    notes: Notes,
    asks: Asks,
    actions: Actions<Notes, Asks>,
}

// A queue with one job of its own and one torrent, each under its own
// service, the torrents seated as the queue's.
async fn whole() -> Whole {
    let rig = rig().await;
    let state = queue_of([JOB]);
    known_to_tags(&rig.db, JOB);
    let handle = scheduler(&state);
    rig.torrents.publish_to(handle.clone());
    let torrent = rig.add("a torrent").await;
    rig.torrents.publish().await;
    let notes = Notes::default();
    let asks = Asks::default();
    let actions = Actions::new(
        handle,
        Some(rig.torrents.clone()),
        None,
        rig.db.clone(),
        notes.clone(),
        Some(asks.clone()),
    );
    Whole {
        rig,
        state,
        torrent,
        notes,
        asks,
        actions,
    }
}

fn plan(job: u64, action: Action) -> Planned {
    Planned {
        rule: RULE,
        job: RuleJobId(job),
        action,
    }
}

fn rate(bytes: u64) -> RateLimit {
    RateLimit::BytesPerSecond(NonZeroU64::new(bytes).unwrap())
}

use ActionResult::{Applied, Failed, JobGone, NotApplicable};

fn limits(torrents: &TorrentService, id: JobId) -> (Option<u64>, Option<u64>) {
    let row = torrents.snapshot().row(id).unwrap();
    (row.view.upload_limit, row.view.download_limit)
}

#[tokio::test]
async fn each_action_is_answered_in_the_order_given() {
    let whole = whole().await;
    let torrent = whole.torrent.0;
    let results = whole
        .actions
        .applied(vec![
            plan(torrent, Action::RunScript("notify".into())),
            plan(NOBODY, Action::AddTag("seen".into())),
            plan(JOB, Action::SetUploadLimit(rate(5))),
            plan(torrent, Action::SetUploadLimit(rate(5))),
            plan(JOB, Action::AddTag("seen".into())),
            plan(NOBODY, Action::SetDownloadLimit(rate(6))),
            plan(torrent, Action::AddTag("seen".into())),
            plan(torrent, Action::SetDownloadLimit(rate(6))),
            plan(JOB, Action::StopSeeding),
            plan(NOBODY, Action::StopSeeding),
            // Still downloading.
            plan(torrent, Action::StopSeeding),
            plan(JOB, Action::SetDownloadLimit(RateLimit::None)),
            // Not a tag, as it holds a comma.
            plan(JOB, Action::AddTag("a,b".into())),
        ])
        .await;
    assert_eq!(
        results,
        [
            Applied,
            JobGone,
            NotApplicable,
            Applied,
            Applied,
            JobGone,
            Applied,
            Applied,
            NotApplicable,
            JobGone,
            NotApplicable,
            NotApplicable,
            NotApplicable,
        ]
    );
    let torrents = &whole.rig.torrents;
    assert_eq!(limits(torrents, whole.torrent), (Some(5), Some(6)));
    let tags = whole.rig.db.tag_snapshot().unwrap();
    assert_eq!(tags.of(whole.torrent), ["seen"]);
    assert_eq!(tags.of(JobId(JOB)), ["seen"]);
    let ran = whole.notes.0.lock().unwrap().clone();
    assert_eq!(ran, [vec![script(torrent, "notify")]]);

    // No limit is a limit taken off.
    let lifted = plan(torrent, Action::SetUploadLimit(RateLimit::None));
    assert_eq!(whole.actions.applied(vec![lifted]).await, [Applied]);
    assert_eq!(limits(torrents, whole.torrent), (None, Some(6)));
}

#[tokio::test]
async fn a_pause_and_a_resume_reach_both_kinds_of_job() {
    let whole = whole().await;
    let paused = |whole: &Whole| {
        let own = whole
            .state
            .read_queue(|queue| queue.row(JobId(JOB)).unwrap().intents.paused);
        let row = whole.rig.torrents.snapshot().row(whole.torrent).unwrap();
        (own, row.view.state == TorrentState::Paused)
    };
    for (action, stops) in [(Action::Pause, true), (Action::Resume, false)] {
        let results = whole
            .actions
            .applied(vec![
                plan(NOBODY, action.clone()),
                plan(whole.torrent.0, action.clone()),
                plan(JOB, action),
            ])
            .await;
        assert_eq!(results, [JobGone, Applied, Applied]);
        assert_eq!(paused(&whole), (Some(stops), stops));
    }
}

#[tokio::test]
async fn taking_a_tag_off_leaves_the_others() {
    let whole = whole().await;
    let jobs = [whole.torrent, JobId(JOB)];
    whole.rig.db.add_job_tags(&jobs, ["kept", "old"]).unwrap();
    let results = whole
        .actions
        .applied(vec![
            plan(JOB, Action::RemoveTag("old".into())),
            // Nothing is left of these once they are cleaned.
            plan(JOB, Action::RemoveTag(" ".into())),
            plan(JOB, Action::RemoveTag("a,b".into())),
            plan(whole.torrent.0, Action::RemoveTag("old".into())),
        ])
        .await;
    assert_eq!(results, [Applied, NotApplicable, NotApplicable, Applied]);
    let tags = whole.rig.db.tag_snapshot().unwrap();
    for job in jobs {
        assert_eq!(tags.of(job), ["kept"]);
    }
}

// A change refused ends the torrents' batch; the ones after it are still made.
#[tokio::test]
async fn a_limit_refused_keeps_no_other_from_being_set() {
    let whole = whole().await;
    let second = whole.rig.add("another torrent").await;
    let limit = |id, bytes| plan(id, Action::SetDownloadLimit(rate(bytes)));
    let results = whole
        .actions
        .applied(vec![
            limit(1, 1),
            limit(whole.torrent.0, 2),
            limit(NOBODY, 3),
            limit(second.0, 4),
        ])
        .await;
    assert_eq!(results, [JobGone, Applied, JobGone, Applied]);
    let torrents = &whole.rig.torrents;
    assert_eq!(limits(torrents, whole.torrent).1, Some(2));
    assert_eq!(limits(torrents, second).1, Some(4));
}

#[tokio::test]
async fn a_search_is_asked_for_the_torrents_and_queue_jobs_of_a_call_at_once() {
    let whole = whole().await;
    let torrent = whole.torrent;
    let results = whole
        .actions
        .applied(vec![
            plan(torrent.0, Action::SearchCrossSeeds),
            plan(NOBODY, Action::SearchCrossSeeds),
            plan(JOB, Action::SearchCrossSeeds),
        ])
        .await;
    assert_eq!(results, [Applied, JobGone, Applied]);
    assert_eq!(
        *whole.asks.0.lock().unwrap(),
        [vec![
            (CrossSeedSourceKind::Torrent, torrent),
            (CrossSeedSourceKind::Usenet, JobId(JOB)),
        ]]
    );
}

// The scripts of a call are asked for at once, in the order given, and each is
// answered at its place.
#[tokio::test]
async fn the_scripts_of_a_call_are_asked_for_at_once() {
    let whole = whole().await;
    let torrent = whole.torrent.0;
    let run = |job, name: &str| plan(job, Action::RunScript(name.into()));
    let results = whole
        .actions
        .applied(vec![
            run(torrent, "notify"),
            run(JOB, "refused"),
            plan(JOB, Action::AddTag("seen".into())),
            run(JOB, "notify"),
        ])
        .await;
    assert_eq!(results, [Applied, NotApplicable, Applied, Applied]);
    assert_eq!(
        *whole.notes.0.lock().unwrap(),
        [vec![
            script(torrent, "notify"),
            script(JOB, "refused"),
            script(JOB, "notify"),
        ]]
    );
}

#[tokio::test]
async fn a_search_applies_to_no_upload_and_nowhere_without_searches() {
    let db = Database::open_in_memory().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let uploads = uploads(&db, dir.path(), true).await;
    let post = uploads.post("a post");
    let state = queue_of([JOB]);
    let asks = Asks::default();
    let plans = || {
        vec![
            plan(post.0, Action::SearchCrossSeeds),
            plan(JOB, Action::SearchCrossSeeds),
        ]
    };
    let actions = Actions::new(
        scheduler(&state),
        None,
        Some(uploads.clone()),
        db.clone(),
        Notes::default(),
        Some(asks.clone()),
    );
    assert_eq!(actions.applied(plans()).await, [NotApplicable, Applied]);
    assert_eq!(
        *asks.0.lock().unwrap(),
        [vec![(CrossSeedSourceKind::Usenet, JobId(JOB))]]
    );
    let actions = Actions::new(
        scheduler(&state),
        None,
        Some(uploads),
        db,
        Notes::default(),
        None::<Asks>,
    );
    assert_eq!(
        actions.applied(plans()).await,
        [NotApplicable, NotApplicable]
    );
}

// A rule's search with cross-seeding off, or in a build without it, is told
// that it does not apply, as one asked for while searching is off is.
#[tokio::test]
async fn a_search_does_not_apply_unless_cross_seeding_is_on() {
    does_not_apply(CrossSeeding::Built, SearchNow::CrossSeedingOff).await;
    does_not_apply(CrossSeeding::LeftOut, SearchNow::NotInBuild).await;
}

async fn does_not_apply(cross_seeding: CrossSeeding, said: SearchNow) {
    let mut db = Database::open_in_memory().unwrap();
    db.set_cross_seeding(cross_seeding);
    let config = Arc::new(tokio::sync::RwLock::new(db.load_config().unwrap()));
    let state = queue_of([JOB]);
    let searches = RssService::new(scheduler(&state), config, db.clone());
    let asked = searches
        .search_cross_seeds_for(&[(CrossSeedSourceKind::Usenet, JobId(JOB))])
        .await;
    assert_eq!(asked.unwrap(), said);
    let actions = Actions::new(
        scheduler(&state),
        None,
        None,
        db,
        Notes::default(),
        Some(searches),
    );
    assert_eq!(
        actions
            .applied(vec![plan(JOB, Action::SearchCrossSeeds)])
            .await,
        [NotApplicable]
    );
}

#[tokio::test]
async fn with_torrents_off_a_torrents_action_finds_no_job() {
    let db = Database::open_in_memory().unwrap();
    let state = queue_of([JOB]);
    let actions = Actions::new(
        scheduler(&state),
        None,
        None,
        db,
        Notes::default(),
        None::<Asks>,
    );
    let results = actions
        .applied(vec![
            plan(NOBODY, Action::StopSeeding),
            plan(NOBODY, Action::SetUploadLimit(RateLimit::None)),
            plan(JOB, Action::StopSeeding),
            plan(NOBODY, Action::Pause),
            plan(JOB, Action::Pause),
        ])
        .await;
    assert_eq!(results, [JobGone, JobGone, NotApplicable, JobGone, Applied]);
    assert!(actions.applied(Vec::new()).await.is_empty());
}

#[tokio::test]
async fn an_upload_takes_what_an_upload_can() {
    let db = Database::open_in_memory().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let uploads = uploads(&db, dir.path(), true).await;
    let (post, make) = (uploads.post("a post"), uploads.make("a torrent"));
    let store = uploads.posting.store().clone();
    let status = |id: JobId| store.job(id.0).unwrap().unwrap().status;
    let state = queue_of([JOB]);
    known_to_tags(&db, JOB);
    let notes = Notes::default();
    let actions = Actions::new(
        scheduler(&state),
        None,
        Some(uploads.clone()),
        db.clone(),
        notes.clone(),
        None::<Asks>,
    );

    let results = actions
        .applied(vec![
            plan(post.0, Action::AddTag("seen".into())),
            plan(make.0, Action::AddTag("seen".into())),
            plan(JOB, Action::AddTag("seen".into())),
            plan(NOBODY, Action::AddTag("seen".into())),
            plan(post.0, Action::SetUploadLimit(rate(5))),
            plan(make.0, Action::SetDownloadLimit(rate(5))),
            plan(post.0, Action::StopSeeding),
            plan(make.0, Action::StopSeeding),
            plan(post.0, Action::Pause),
            plan(make.0, Action::Pause),
            plan(JOB, Action::Pause),
            plan(NOBODY, Action::Pause),
            plan(make.0, Action::RunScript("notify".into())),
        ])
        .await;
    assert_eq!(
        results,
        [
            Applied,
            Applied,
            Applied,
            JobGone,
            NotApplicable,
            NotApplicable,
            NotApplicable,
            NotApplicable,
            Applied,
            Applied,
            Applied,
            JobGone,
            Applied,
        ]
    );
    let tags = db.tag_snapshot().unwrap();
    for job in [post, make, JobId(JOB)] {
        assert_eq!(tags.of(job), ["seen"]);
    }
    assert_eq!(status(post), UploadStatus::Paused);
    assert_eq!(status(make), UploadStatus::Paused);
    let ran = notes.0.lock().unwrap().clone();
    assert_eq!(ran, [vec![script(make.0, "notify")]]);

    // Paused twice is refused by its status; with no torrent client nothing
    // is made, so a torrent job is not resumed.
    let results = actions
        .applied(vec![
            plan(post.0, Action::Pause),
            plan(make.0, Action::Pause),
        ])
        .await;
    assert_eq!(results, [NotApplicable, NotApplicable]);
    let results = actions
        .applied(vec![
            plan(post.0, Action::Resume),
            plan(make.0, Action::Resume),
            plan(post.0, Action::RemoveTag("seen".into())),
        ])
        .await;
    assert_eq!(results, [Applied, NotApplicable, Applied]);
    assert_ne!(status(post), UploadStatus::Paused);
    assert_eq!(status(make), UploadStatus::Paused);
    let tags = db.tag_snapshot().unwrap();
    assert!(tags.of(post).is_empty());
    assert_eq!(tags.of(make), ["seen"]);

    // One removed is gone for every action.
    uploads
        .posting
        .store()
        .set_status(
            make.0,
            &[UploadStatus::Paused],
            UploadStatus::Cancelled,
            None,
        )
        .unwrap();
    assert!(store.remove(make.0).unwrap().is_some());
    let results = actions
        .applied(vec![
            plan(make.0, Action::AddTag("seen".into())),
            plan(make.0, Action::Resume),
            plan(make.0, Action::StopSeeding),
        ])
        .await;
    assert_eq!(results, [JobGone, JobGone, JobGone]);
}

// The uploads of one decision are paused by one call to each service: one
// write and one change told, however many there are, each answered at its
// place.
#[tokio::test]
async fn the_uploads_of_one_decision_are_paused_together() {
    let db = Database::open_in_memory().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let uploads = uploads(&db, dir.path(), true).await;
    let posts = ["one", "two", "three"].map(|name| uploads.post(name));
    let made = ["four", "five", "six"].map(|name| uploads.make(name));
    let store = uploads.posting.store().clone();
    for id in [posts[2], made[2]] {
        assert!(
            store
                .set_status(id.0, &[UploadStatus::Queued], UploadStatus::Paused, None)
                .unwrap()
        );
    }
    let creator = uploads.creator.clone().unwrap();
    let actions = Actions::new(
        scheduler(&queue_of([JOB])),
        None,
        Some(uploads.clone()),
        db.clone(),
        Notes::default(),
        None::<Asks>,
    );
    let told = || {
        (
            *uploads.posting.subscribe().borrow(),
            *creator.subscribe().borrow(),
        )
    };
    let (writes, made_writes) = (store.writes(), creator.store().writes());
    let (posting, creating) = told();

    let pause = |id: JobId| plan(id.0, Action::Pause);
    let results = actions
        .applied(vec![
            pause(posts[0]),
            pause(made[0]),
            pause(JobId(JOB)),
            pause(made[2]),
            pause(posts[2]),
            pause(JobId(NOBODY)),
            pause(posts[1]),
            pause(made[1]),
            pause(posts[0]),
        ])
        .await;
    assert_eq!(
        results,
        [
            Applied,
            Applied,
            Applied,
            NotApplicable,
            NotApplicable,
            JobGone,
            Applied,
            Applied,
            NotApplicable,
        ]
    );
    for id in posts.into_iter().chain(made) {
        let status = store.job(id.0).unwrap().unwrap().status;
        assert_eq!(status, UploadStatus::Paused);
    }
    assert_eq!(told(), (posting + 1, creating + 1));
    assert_eq!(store.writes(), writes + 1);
    assert_eq!(creator.store().writes(), made_writes + 1);
}

#[tokio::test]
async fn an_upload_takes_no_more_tags_than_it_may_carry() {
    let db = Database::open_in_memory().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let uploads = uploads(&db, dir.path(), true).await;
    let post = uploads.post("a post");
    let carried: Vec<String> = (1..MAX_JOB_TAGS).map(|n| format!("tag {n}")).collect();
    let named = carried.iter().map(String::as_str);
    db.add_job_tags(&[post], named).unwrap();
    let actions = Actions::new(
        scheduler(&queue_of([])),
        None,
        Some(uploads),
        db.clone(),
        Notes::default(),
        None::<Asks>,
    );
    let tag = |tag: &str| plan(post.0, Action::AddTag(tag.into()));
    // Room for one, whichever is written first; one it has takes none.
    let results = actions
        .applied(vec![tag("a"), tag("b"), tag("tag 1")])
        .await;
    assert_eq!(results, [Applied, NotApplicable, Applied]);
    assert_eq!(db.tag_snapshot().unwrap().of(post).len(), MAX_JOB_TAGS);
}

// An upload that carries all the tags it may changes one for another in one
// decision, whichever of the two is decided first.
#[tokio::test]
async fn a_full_upload_changes_one_tag_for_another() {
    let db = Database::open_in_memory().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let uploads = uploads(&db, dir.path(), true).await;
    let post = uploads.post("a post");
    let carried: Vec<String> = (0..MAX_JOB_TAGS).map(|n| format!("tag {n}")).collect();
    db.add_job_tags(&[post], carried.iter().map(String::as_str))
        .unwrap();
    let actions = Actions::new(
        scheduler(&queue_of([])),
        None,
        Some(uploads),
        db.clone(),
        Notes::default(),
        None::<Asks>,
    );
    let results = actions
        .applied(vec![
            plan(post.0, Action::AddTag("new".into())),
            plan(post.0, Action::RemoveTag("tag 0".into())),
        ])
        .await;
    assert_eq!(results, [Applied, Applied]);
    let tags = db.tag_snapshot().unwrap();
    let held = tags.of(post);
    assert_eq!(held.len(), MAX_JOB_TAGS);
    assert!(held.iter().any(|tag| tag == "new"));
    assert!(!held.iter().any(|tag| tag == "tag 0"));
}

// The tags one decision changes are one change to the tags, however many
// there are, each action answered at its place: an upload over its tag limit
// is refused alone.
#[tokio::test]
async fn the_tags_of_one_decision_are_written_together() {
    let db = Database::open_in_memory().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let uploads = uploads(&db, dir.path(), true).await;
    let full = uploads.post("full");
    let carried: Vec<String> = (0..MAX_JOB_TAGS).map(|n| format!("tag {n}")).collect();
    db.add_job_tags(&[full], carried.iter().map(String::as_str))
        .unwrap();
    let jobs = [
        uploads.post("one"),
        uploads.make("two"),
        uploads.post("three"),
        JobId(JOB),
    ];
    known_to_tags(&db, JOB);
    let actions = Actions::new(
        scheduler(&queue_of([JOB])),
        None,
        Some(uploads),
        db.clone(),
        Notes::default(),
        None::<Asks>,
    );
    db.tag_snapshot().unwrap();
    let own = |job: JobId| format!("own {}", job.0);
    let planned = |action: fn(Arc<str>) -> Action| {
        let mut planned: Vec<Planned> = jobs
            .iter()
            .map(|job| plan(job.0, action(own(*job).into())))
            .collect();
        planned.insert(1, plan(full.0, action("over".into())));
        planned.push(plan(NOBODY, action("over".into())));
        planned
    };

    let before = db.tag_revision();
    let results = actions.applied(planned(Action::AddTag)).await;
    let expected = [Applied, NotApplicable, Applied, Applied, Applied, JobGone];
    assert_eq!(results, expected);
    assert_eq!(db.tag_revision(), before + 1);
    let tags = db.cached_tag_snapshot().unwrap();
    for job in jobs {
        assert_eq!(tags.of(job), [own(job)]);
        assert_eq!(db.tags_of_jobs(&[job]).unwrap()[&job.0], [own(job)]);
    }
    assert_eq!(tags.of(full).len(), MAX_JOB_TAGS);

    let results = actions.applied(planned(Action::RemoveTag)).await;
    let expected = [Applied, Applied, Applied, Applied, Applied, JobGone];
    assert_eq!(results, expected);
    assert_eq!(db.tag_revision(), before + 2);
    let tags = db.cached_tag_snapshot().unwrap();
    for job in jobs {
        assert!(tags.of(job).is_empty());
    }
    assert_eq!(tags.of(full).len(), MAX_JOB_TAGS);
}

#[tokio::test]
async fn with_posting_off_a_post_is_paused_and_not_resumed() {
    let db = Database::open_in_memory().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let uploads = uploads(&db, dir.path(), false).await;
    let post = uploads.post("a post");
    let actions = Actions::new(
        scheduler(&queue_of([])),
        None,
        Some(uploads),
        db,
        Notes::default(),
        None::<Asks>,
    );
    for (action, result) in [(Action::Pause, Applied), (Action::Resume, NotApplicable)] {
        assert_eq!(actions.applied(vec![plan(post.0, action)]).await, [result]);
    }
}

#[tokio::test]
async fn every_refusal_has_a_result() {
    let id = JobId(1);
    assert_eq!(rule_id(id), RuleJobId(1));
    let said = || "said".to_owned();
    let io = || std::io::Error::other("said");
    for (error, result) in [
        (SchedulerError::JobNotFound(id), JobGone),
        (
            SchedulerError::Conflict(ConflictCause::Archiving),
            NotApplicable,
        ),
        (
            SchedulerError::InvalidInput(InputFault::NzbMissing),
            NotApplicable,
        ),
        (SchedulerError::JobExists(id), Failed),
        (SchedulerError::SemanticSuperseded, Failed),
        (
            SchedulerError::FilesUnsettled(FilesUnsettled::Unread),
            Failed,
        ),
        (
            SchedulerError::Assembly(AssemblyError::SegmentOutOfRange {
                segment_number: 2,
                total_segments: 1,
            }),
            Failed,
        ),
        (SchedulerError::State(StateError::Io(io())), Failed),
        (SchedulerError::Io(io()), Failed),
        (SchedulerError::ChannelClosed, Failed),
        (
            SchedulerError::Internal(InternalFault::ProxyRuntimeMissing),
            Failed,
        ),
    ] {
        assert_eq!(of_scheduler(&error), result, "{error:?}");
    }
    for (error, result) in [
        (ActionError::NotFound(id), JobGone),
        (ActionError::UnmetGoal("said".into()), NotApplicable),
        (ActionError::Invalid("said".into()), NotApplicable),
        (ActionError::Conflict("said".into()), NotApplicable),
        (ActionError::Moving, NotApplicable),
        (
            ActionError::State(StateError::Database(StoreFault::injected("said")).into()),
            Failed,
        ),
        (ActionError::Forbidden("said".into()), Failed),
        (ActionError::Stopping, Failed),
        (ActionError::Rename(RenameCause::OnDiskSince.into()), Failed),
    ] {
        assert_eq!(of_action(&error), result, "{error:?}");
    }
    let task = tokio::spawn(std::future::pending::<()>());
    task.abort();
    let ended_early = task.await.unwrap_err();
    let no_randomness = RandomnessError::UNEXPECTED;
    let store = || StoreError::Tags(TagsFault::TooMany(MAX_JOB_TAGS + 1));
    let state = || StateError::Io(io());
    for (error, result) in [
        (PostingError::JobNotFound(1), JobGone),
        (
            PostingError::JobState {
                id: 1,
                status: UploadStatus::Posted,
                action: PostingAction::Pause,
            },
            NotApplicable,
        ),
        (PostingError::Disabled, NotApplicable),
        (PostingError::Unavailable, NotApplicable),
        (
            PostingError::SettingsInvalid(PostingSettingsFault::Par3Alone),
            Failed,
        ),
        (
            PostingError::PlanInvalid(Box::new(PlanFault::Par3Memory { need: 2, limit: 1 })),
            Failed,
        ),
        (PostingError::ProfileNotFound(said()), Failed),
        (PostingError::from(store()), Failed),
        (PostingError::from(state()), Failed),
        (PostingError::Task(ended_early), Failed),
        (PostingError::Seed(no_randomness), Failed),
        (PostingError::PasswordRandomness(no_randomness), Failed),
    ] {
        assert_eq!(of_posting(&error), result, "{error:?}");
    }
    let task = tokio::spawn(std::future::pending::<()>());
    task.abort();
    let ended = task.await.unwrap_err();
    for (error, result) in [
        (TorrentCreateError::JobNotFound(1), JobGone),
        (TorrentCreateError::NotTorrent(1), NotApplicable),
        (
            TorrentCreateError::JobState {
                id: 1,
                status: UploadStatus::Created,
                action: JobAction::Pause,
            },
            NotApplicable,
        ),
        (TorrentCreateError::Disabled, NotApplicable),
        (TorrentCreateError::Unavailable, NotApplicable),
        (
            TorrentCreateError::Invalid(RequestFault::RelativeSource),
            Failed,
        ),
        (TorrentCreateError::CopyInvalid(CopyFault::TooLarge), Failed),
        (
            TorrentCreateError::CopyNotAdded(CopyNotAdded::Add(AddError::Forbidden("said".into()))),
            Failed,
        ),
        (TorrentCreateError::CopyDifferent(1), Failed),
        (TorrentCreateError::Store(store()), Failed),
        (TorrentCreateError::State(state()), Failed),
        (TorrentCreateError::Task(ended), Failed),
    ] {
        assert_eq!(of_creation(&error), result, "{error:?}");
    }
    assert_eq!(of_state(&state()), Failed);
    for error in [
        StateError::Database(StoreFault::injected("said")),
        StateError::OutOfSpace(NoRoom::Full),
        StateError::Conflict(ConflictFault::JobId),
    ] {
        assert_eq!(of_state(&error), Failed);
    }
}
