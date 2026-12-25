// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use tokio::sync::watch;
use tokio::time::Instant;
use weaver_rules::job::{JobFact, JobField};
use weaver_rules::{Observation, Scalar};
use weaver_server_composition::Database;
use weaver_server_jobs::jobs::JobId;
use weaver_server_posting_store::{UploadKind, UploadStatus};
use weaver_server_rules::{FactMask, JobSource};
use weaver_server_settings::tags::TagsQueries;

use super::{assert_fact, gone, ids, new_upload, only, only_field, uploads};
use crate::queue::LAP_EVERY;
use crate::uploads::PAGE;
use crate::{UploadSource, Uploads, rule_id};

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
