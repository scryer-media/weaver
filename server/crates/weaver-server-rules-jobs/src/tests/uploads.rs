// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::num::NonZeroU32;
use std::sync::Arc;

use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use weaver_rules::job::{JobFact, JobField};
use weaver_rules::{Observation, Reads, Scalar};
use weaver_server_composition::Database;
use weaver_server_jobs::jobs::JobId;
use weaver_server_posting::{MAX_CHANGES_KEPT, UploadChange};
use weaver_server_posting_store::{UploadKind, UploadStatus};
use weaver_server_rules::{
    Action, FactMask, JobActions, JobFacts, JobSource, NewSource, Planned, RuleLimits, RulesService,
};
use weaver_server_rules_store::{ActionResult, Candidate, RulesStore};
use weaver_server_settings::tags::{TagStore, TagsQueries};

use super::news::{ARTICLES, Posting};
use super::{assert_fact, gone, ids, new_upload, only, only_field, uploads};
use crate::queue::LAP_EVERY;
use crate::uploads::PAGE;
use crate::{SystemClock, UploadSource, Uploads, rule_id};

struct Bench {
    db: Database,
    uploads: Uploads,
    _dir: tempfile::TempDir,
}

async fn bench(on: bool) -> Bench {
    let db = Database::open_in_memory().unwrap();
    let dir = tempfile::tempdir().unwrap();
    Bench {
        uploads: uploads(&db, dir.path(), on).await,
        db,
        _dir: dir,
    }
}

impl Bench {
    // A source over the jobs, once its first lap is read.
    async fn source(&self) -> (UploadSource, watch::Receiver<u64>) {
        let source = UploadSource::new(self.uploads.clone(), self.db.clone());
        let mut bell = source.subscribe();
        // The follower has not run yet, so nothing is said to be all.
        assert!(!source.ready());
        let early = source.changed_since(0, FactMask::ALL, 9);
        assert!(early.jobs.is_empty() && early.more);
        bell.changed().await.unwrap();
        assert!(source.ready());
        (source, bell)
    }

    // A post that is paused, so that no runner takes it.
    fn paused(&self, name: &str) -> u64 {
        let id = self.uploads.post(name).0;
        self.set(id, UploadStatus::Queued, UploadStatus::Paused);
        id
    }

    fn set(&self, id: u64, from: UploadStatus, to: UploadStatus) {
        let store = self.uploads.posting.store();
        assert!(store.set_status(id, &[from], to, None).unwrap());
    }
}

#[tokio::test(start_paused = true)]
async fn a_lap_gives_every_upload_a_few_at_a_time() {
    let bench = bench(true).await;
    let jobs = [
        bench.paused("one"),
        bench.uploads.make("two").0,
        bench.paused("three"),
    ];
    let (source, _bell) = bench.source().await;
    assert_eq!(source.len(), 3);
    let first = source.changed_since(0, FactMask::ALL, 2);
    assert_eq!(ids(&first.jobs), jobs[..2]);
    assert!(first.more);
    let rest = source.changed_since(first.revision, FactMask::ALL, 2);
    assert_eq!(ids(&rest.jobs), jobs[2..]);
    assert!(!rest.more && rest.removed.is_empty());

    // Nothing moved, so no lap begins.
    let none = source.changed_since(rest.revision, FactMask::ALL, 2);
    assert_eq!(none.revision, rest.revision);
    assert!(none.jobs.is_empty() && !none.more);

    // One begun again from the start gives them all.
    let again = source.changed_since(0, FactMask::EMPTY, 9);
    assert_eq!(ids(&again.jobs), jobs);
    assert_ne!(again.revision, 0);
}

#[tokio::test(start_paused = true)]
async fn a_lap_reads_past_one_page() {
    let bench = bench(true).await;
    let store = bench.uploads.posting.store();
    let jobs: Vec<u64> = (0..=PAGE)
        .map(|_| {
            store
                .create(new_upload(UploadKind::Usenet, "a post"))
                .unwrap()
        })
        .collect();
    let last = JobId(jobs[PAGE]);
    bench.db.add_job_tags(&[last], ["last"]).unwrap();
    let (source, _bell) = bench.source().await;
    let lap = source.changed_since(0, FactMask::EMPTY, usize::MAX);
    assert_eq!(ids(&lap.jobs), jobs);
    let tagged = source
        .facts_of(&[rule_id(last)], only_field(JobField::Tags))
        .remove(0);
    let tags = Scalar::TextList(["last".into()].into());
    assert!(format!("{tagged:?}").contains(&format!("{tags:?}")));
}

#[tokio::test(start_paused = true)]
async fn an_uploads_facts_are_answered_by_its_id() {
    let bench = bench(true).await;
    let (post, make) = (bench.paused("one"), bench.uploads.make("two").0);
    let (source, _bell) = bench.source().await;
    let asked = [post, make, make + 1].map(|id| rule_id(JobId(id)));
    let read = |name| source.facts_of(&asked, only(name));
    let known = |value| Observation::Known(Scalar::Uint(value));
    let articles = read(JobFact::TotalArticles);
    assert_eq!(ids(&articles), [post, make]);
    assert_fact(&articles[0], JobFact::TotalArticles, known(8));
    assert_fact(&articles[1], JobFact::TotalArticles, Observation::Absent);
    // Read of the torrent's own row.
    let private = source
        .facts_of(&asked, only_field(JobField::Private))
        .iter()
        .map(|job| format!("{job:?}"))
        .collect::<Vec<_>>();
    assert!(private[0].contains("Bool(false)"), "{private:?}");
    assert!(private[1].contains("Bool(true)"), "{private:?}");
    let folder = || Observation::Known(Scalar::Text("/data/files".into()));
    for job in read(JobFact::StorageDir) {
        assert_fact(&job, JobFact::StorageDir, folder());
    }
}

// Time stands still but where the source waits, so a lap that comes later
// waited for its turn.
#[tokio::test(start_paused = true)]
async fn a_change_begins_a_lap_no_sooner_than_its_turn() {
    let bench = bench(true).await;
    let (one, two) = (bench.paused("one"), bench.paused("two"));
    let began = Instant::now();
    let (source, mut bell) = bench.source().await;
    let lap = source.changed_since(0, FactMask::EMPTY, 9);
    assert_eq!(ids(&lap.jobs), [one, two]);

    // Its tags moved.
    bench.db.add_job_tags(&[JobId(one)], ["seen"]).unwrap();
    bell.changed().await.unwrap();
    let tagged = Instant::now();
    assert!(tagged - began >= LAP_EVERY);
    let lap = source.changed_since(lap.revision, FactMask::EMPTY, 9);
    assert_eq!(ids(&lap.jobs), [one, two]);

    // A job was removed.
    bench.set(two, UploadStatus::Paused, UploadStatus::Cancelled);
    bench.uploads.posting.remove(two).await.unwrap();
    bell.changed().await.unwrap();
    assert!(Instant::now() - tagged >= LAP_EVERY);
    let lap = source.changed_since(lap.revision, FactMask::EMPTY, 9);
    assert_eq!(gone(&lap), [two]);
    assert_eq!(ids(&lap.jobs), [one]);
}

// The state and the tags of each job, as the source gives them of a lap.
fn read_of() -> FactMask {
    FactMask::of(&Reads {
        fields: [JobField::State, JobField::Tags].into(),
        facts: [].into(),
    })
}

fn facts(id: u64, state: &str, tags: &[&str]) -> String {
    let mut facts = JobFacts::new(rule_id(JobId(id)));
    let tags = tags.iter().map(|tag| Arc::from(*tag)).collect();
    facts.field(JobField::Tags, Scalar::TextList(tags));
    facts.field(JobField::State, Scalar::Text(state.into()));
    format!("{facts:?}")
}

fn told(jobs: &[JobFacts]) -> Vec<String> {
    jobs.iter().map(|job| format!("{job:?}")).collect()
}

// A job written to the store alone tells no one, so what a lap gives of it
// shows whether the lap read it.
#[tokio::test(start_paused = true)]
async fn a_lap_reads_only_the_jobs_that_changed() {
    let bench = bench(true).await;
    let creator = bench.uploads.creator.clone().unwrap();
    let (post, untold) = (bench.paused("one"), bench.paused("two"));
    let make = bench.uploads.make("three").0;
    let (source, mut bell) = bench.source().await;
    let lap = source.changed_since(0, read_of(), 9);
    let queued = facts(make, "queued", &[]);
    let paused = |id| facts(id, "paused", &[]);
    assert_eq!(told(&lap.jobs), [paused(post), paused(untold), queued]);

    bench.set(untold, UploadStatus::Paused, UploadStatus::Cancelled);
    bench.uploads.posting.cancel(post).await.unwrap();
    creator.cancel(make).await.unwrap();
    bell.changed().await.unwrap();
    let lap = source.changed_since(lap.revision, read_of(), 9);
    let cancelled = |id| facts(id, "cancelled", &[]);
    let expected = [cancelled(post), paused(untold), cancelled(make)];
    assert_eq!(told(&lap.jobs), expected);
    assert!(lap.removed.is_empty() && !lap.more);

    // One removed is told of as gone, and still nothing of the other read.
    creator.remove(make).await.unwrap();
    bell.changed().await.unwrap();
    let lap = source.changed_since(lap.revision, read_of(), 9);
    assert_eq!(gone(&lap), [make]);
    assert_eq!(told(&lap.jobs), [cancelled(post), paused(untold)]);
    assert_eq!(source.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_tag_change_begins_a_lap_that_reads_no_job() {
    let bench = bench(true).await;
    let (one, two) = (bench.paused("one"), bench.paused("two"));
    let (source, mut bell) = bench.source().await;
    let lap = source.changed_since(0, read_of(), 9);
    let store = bench.uploads.posting.store();
    let reads = store.reads();

    bench.db.add_job_tags(&[JobId(two)], ["seen"]).unwrap();
    bell.changed().await.unwrap();
    let next = source.changed_since(lap.revision, read_of(), 9);
    assert_ne!(next.revision, lap.revision);
    let expected = [facts(one, "paused", &[]), facts(two, "paused", &["seen"])];
    assert_eq!(told(&next.jobs), expected);
    assert_eq!(store.reads(), reads);
}

// Tags that left memory are read back by the source's own task, which rings
// for the reader that found them away.
#[tokio::test(start_paused = true)]
async fn a_reader_that_waits_for_the_tags_is_rung_when_they_are_back() {
    let bench = bench(true).await;
    let one = bench.paused("one");
    bench.db.add_job_tags(&[JobId(one)], ["seen"]).unwrap();
    let (source, mut bell) = bench.source().await;
    let lap = source.changed_since(0, read_of(), 9);
    assert_eq!(told(&lap.jobs), [facts(one, "paused", &["seen"])]);

    // As a tag change that failed leaves them.
    bench.db.tag_cache().changed();
    let away = source.changed_since(lap.revision, read_of(), 9);
    assert!(away.jobs.is_empty() && away.more);
    assert_eq!(away.revision, lap.revision);
    let asked = [rule_id(JobId(one))];
    assert!(source.facts_of(&asked, read_of()).is_empty());
    // What asks for no tag does not wait for them.
    assert_eq!(source.facts_of(&asked, FactMask::EMPTY).len(), 1);
    assert!(!source.ready());
    bell.changed().await.unwrap();
    assert!(source.ready());
    let back = source.facts_of(&asked, read_of());
    assert_eq!(told(&back), [facts(one, "paused", &["seen"])]);
}

// More changes than are kept: every job is read, and what the lap gives is
// what laps of the changes alone give.
#[tokio::test(start_paused = true)]
async fn a_lap_past_the_changes_kept_reads_every_job() {
    let bench = bench(true).await;
    let (one, untold) = (bench.paused("one"), bench.paused("two"));
    let (source, mut bell) = bench.source().await;
    let lap = source.changed_since(0, read_of(), 9);

    bench.set(untold, UploadStatus::Paused, UploadStatus::Cancelled);
    let activity = bench.uploads.posting.activity();
    for _ in 0..=MAX_CHANGES_KEPT {
        activity.job_changed(UploadChange::Job(one));
    }
    bench.uploads.posting.cancel(one).await.unwrap();
    bell.changed().await.unwrap();
    let whole = source.changed_since(lap.revision, read_of(), 9);
    let cancelled = |id| facts(id, "cancelled", &[]);
    assert_eq!(told(&whole.jobs), [cancelled(one), cancelled(untold)]);

    // Told of by name, the same jobs give the same.
    activity.job_changed(UploadChange::Job(untold));
    bench.db.add_job_tags(&[JobId(one)], ["seen"]).unwrap();
    bench.db.remove_job_tags(&[JobId(one)], ["seen"]).unwrap();
    bell.changed().await.unwrap();
    let named = source.changed_since(whole.revision, read_of(), 9);
    assert_eq!(told(&named.jobs), told(&whole.jobs));
}

#[tokio::test(start_paused = true)]
async fn there_is_no_upload_while_posting_is_off() {
    let bench = bench(false).await;
    let post = bench.paused("one");
    let (source, mut bell) = bench.source().await;
    let lap = source.changed_since(0, FactMask::EMPTY, 9);
    assert!(lap.jobs.is_empty() && !lap.more);
    assert_eq!(source.len(), 0);

    // Told at once when it is switched on, and when it is switched off.
    let began = Instant::now();
    bench.uploads.posting.set_enabled(true).await.unwrap();
    bell.changed().await.unwrap();
    let lap = source.changed_since(lap.revision, FactMask::EMPTY, 9);
    assert_eq!(ids(&lap.jobs), [post]);
    bench.uploads.posting.set_enabled(false).await.unwrap();
    while source.len() > 0 {
        bell.changed().await.unwrap();
    }
    assert!(Instant::now() - began < LAP_EVERY);
    let lap = source.changed_since(lap.revision, FactMask::EMPTY, 9);
    assert_eq!(gone(&lap), [post]);
    assert!(lap.jobs.is_empty());
}

// Takes every action, and tells the test of it.
struct Told(mpsc::UnboundedSender<Planned>);

impl JobActions for Told {
    async fn apply(&self, planned: Vec<Planned>, _acted: Vec<Candidate>) -> Vec<ActionResult> {
        planned
            .into_iter()
            .map(|planned| {
                self.0.send(planned).unwrap();
                ActionResult::Applied
            })
            .collect()
    }
}

// The post stays in its posting phase throughout: no job, tag or switch
// moves, so nothing but its progress makes the rule match.
#[tokio::test(start_paused = true)]
async fn a_rule_acts_on_progress_during_one_posting_phase() {
    let db = Database::open_in_memory().unwrap();
    let post = Posting::start(&db, 2).await;
    let posting = post.uploads.posting.clone();
    let source = Arc::new(UploadSource::new(post.uploads.clone(), db.clone()));
    let (told, mut actions) = mpsc::unbounded_channel();
    let rules = RulesService::start(
        vec![source],
        Told(told),
        SystemClock::new(),
        RulesStore::new(db.clone()),
    )
    .unwrap();
    let rule = rules
        .create(
            "half".to_owned(),
            NewSource::Rego(
                "add_tags := [\"half\"] if input.job.progress_percent >= 50".to_owned(),
            ),
            RuleLimits {
                max_actions_per_run: NonZeroU32::new(10).unwrap(),
                grace_seconds: 0,
            },
        )
        .await
        .unwrap();
    let counts = rules.enable_counts(rule.id).await.unwrap();
    assert_eq!(counts.matches, 0);
    rules
        .confirm_enable(rule.id, counts.revision, counts.matches)
        .await
        .unwrap();
    // One article in ten is posted, which is judged as often as it is told.
    let early = tokio::time::timeout(3 * LAP_EVERY, actions.recv()).await;
    assert!(early.is_err(), "{early:?}");
    let moved = (posting.activity().revision(), db.tag_revision());

    post.hold(Some(ARTICLES - 1));
    let acted = actions.recv().await.unwrap();
    assert_eq!(acted.job, rule_id(JobId(post.job)));
    assert_eq!(acted.action, Action::AddTag("half".into()));
    assert_eq!((posting.activity().revision(), db.tag_revision()), moved);
    rules.shutdown().await.unwrap();
}

// A tick reads nothing from the database, and gives the job under way alone.
#[tokio::test(start_paused = true)]
async fn a_tick_gives_only_the_jobs_under_way() {
    let db = Database::open_in_memory().unwrap();
    let post = Posting::start(&db, 2).await;
    let store = post.uploads.posting.store();
    let idle: Vec<u64> = ["one", "two"]
        .iter()
        .map(|name| {
            let id = post.uploads.post(name).0;
            let paused = UploadStatus::Paused;
            assert!(
                store
                    .set_status(id, &[UploadStatus::Queued], paused, None)
                    .unwrap()
            );
            id
        })
        .collect();
    let source = UploadSource::new(post.uploads.clone(), db.clone());
    let mut bell = source.subscribe();
    bell.changed().await.unwrap();
    let lap = source.changed_since(0, FactMask::ALL, 9);
    assert_eq!(ids(&lap.jobs), [post.job, idle[0], idle[1]]);
    assert!(!lap.more);
    let reads = store.reads();

    for _ in 0..2 {
        let since = Instant::now();
        bell.changed().await.unwrap();
        assert!(Instant::now() - since >= LAP_EVERY);
        let tick = source.changed_since(lap.revision, FactMask::ALL, 9);
        assert_eq!(ids(&tick.jobs), [post.job]);
        assert!(tick.removed.is_empty() && !tick.more);
        assert_eq!(tick.revision, lap.revision);
        // It is given once.
        let none = source.changed_since(tick.revision, FactMask::ALL, 9);
        assert!(none.jobs.is_empty() && !none.more);
    }
    assert_eq!(store.reads(), reads);

    // The jobs of a lap the reader has not had come before those of a tick,
    // which come after it.
    let first = source.changed_since(0, FactMask::EMPTY, 2);
    assert_eq!(ids(&first.jobs), [post.job, idle[0]]);
    bell.changed().await.unwrap();
    let rest = source.changed_since(first.revision, FactMask::EMPTY, 2);
    assert_eq!(ids(&rest.jobs), idle[1..]);
    assert!(rest.more);
    let tick = source.changed_since(rest.revision, FactMask::EMPTY, 2);
    assert_eq!(ids(&tick.jobs), [post.job]);
    assert!(!tick.more);
}

#[tokio::test(start_paused = true)]
async fn nothing_rings_while_no_run_is_under_way() {
    let bench = bench(true).await;
    bench.paused("one");
    let (source, mut bell) = bench.source().await;
    let lap = source.changed_since(0, FactMask::EMPTY, 9);
    let rung = tokio::time::timeout(5 * LAP_EVERY, bell.changed()).await;
    assert!(rung.is_err());
    let none = source.changed_since(lap.revision, FactMask::EMPTY, 9);
    assert!(none.jobs.is_empty() && !none.more);
}
