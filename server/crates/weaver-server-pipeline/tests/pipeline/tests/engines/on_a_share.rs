// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A plain job from its admission to its delivery, its roots on a share and on
// this machine.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use weaver_server_disk::store::Location;
use weaver_server_disk::store::test_shares::TestShare;
use weaver_server_pipeline::jobs::model::JobStatus;
use weaver_server_pipeline::pipeline::tests::engines::harness::*;

const ROOM: u64 = 256 * 1024 * 1024;

fn posts() -> Vec<Post> {
    vec![
        Post::plain("lantern.bin", payload(9 * ARTICLE + 77, 1)),
        Post::plain("copper.dat", payload(3 * ARTICLE, 2)),
    ]
}

// Every path under `dir`, a file's bytes or nothing for a folder.
fn everything(dir: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    let mut found = BTreeMap::new();
    let mut folders = vec![dir.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.strip_prefix(dir).unwrap().to_str().unwrap();
            let bytes = path.is_file().then(|| std::fs::read(&path).unwrap());
            found.insert(name.replace('\\', "/"), bytes);
            if path.is_dir() {
                folders.push(path);
            }
        }
    }
    found
}

// Where a job's things are, and what is there.
struct Place<'a> {
    folder: Location,
    look: Box<dyn Fn() -> BTreeMap<String, Option<Vec<u8>>> + 'a>,
}

impl<'a> Place<'a> {
    fn on_the_share(share: &'a TestShare) -> Self {
        Self {
            folder: share.root().clone(),
            look: Box::new(|| share.everything()),
        }
    }

    fn here(folder: &'a Path) -> Self {
        Self {
            folder: Location::local(folder),
            look: Box::new(|| everything(folder)),
        }
    }

    fn root(&self, name: &str) -> PathBuf {
        PathBuf::from(self.folder.join(name).to_string())
    }
}

fn scenario() -> Scenario {
    Scenario::new(posts()).named("lantern")
}

fn roots<'a>(beside: &'a Path, work: &Place<'_>, complete: &Place<'_>) -> Roots<'a> {
    Roots {
        beside,
        intermediate: work.root("intermediate"),
        complete: complete.root("complete"),
    }
}

// The job ended with every file delivered whole, and nothing of it left
// where it was assembled.
fn landed_whole(outcome: &Outcome, work: &Place<'_>, complete: &Place<'_>) {
    assert_eq!(outcome.status, Some(JobStatus::Complete), "{outcome:?}");
    let delivered = complete.folder.join("complete").join("lantern");
    assert_eq!(
        outcome.history.as_ref().unwrap().output_dir,
        Some(delivered.to_string())
    );
    let found = (complete.look)();
    for post in posts() {
        let at = format!("complete/lantern/{}", post.name);
        assert!(
            found.get(&at).is_some_and(|held| *held == Some(post.bytes)),
            "{at} is not whole among {:?}",
            found.keys()
        );
    }
    let left: Vec<_> = (work.look)()
        .into_keys()
        .filter(|at| at.starts_with("intermediate/"))
        .collect();
    assert!(left.is_empty(), "left where it was assembled: {left:?}");
}

async fn a_plain_job(work: Place<'_>, complete: Place<'_>, beside: &Path) {
    let outcome = run_at(&scenario(), roots(beside, &work, &complete)).await;
    assert_fetched_once(&outcome);
    landed_whole(&outcome, &work, &complete);
}

// What arrived before the server went down is on the storage, and is not
// asked for again.
async fn a_restarted_job(work: Place<'_>, complete: Place<'_>, beside: &Path) {
    let (outcome, before) = run_restarted_at(&scenario(), roots(beside, &work, &complete), 7).await;
    for article in before {
        assert!(!outcome.requests.contains_key(&article), "{article:?}");
    }
    landed_whole(&outcome, &work, &complete);
}

// One file is short an article and nothing mends it: the other is delivered.
async fn a_job_short_an_article(work: Place<'_>, complete: Place<'_>, beside: &Path) {
    let outcome = run_at(&scenario().lost(0, 4), roots(beside, &work, &complete)).await;
    assert_eq!(outcome.status, Some(JobStatus::Partial), "{outcome:?}");
    let whole = &posts()[1];
    let at = format!("complete/lantern/{}", whole.name);
    assert_eq!(
        (complete.look)().get(&at),
        Some(&Some(whole.bytes.clone())),
        "{at}"
    );
}

// This machine holds the database and nothing of the job.
fn nothing_was_written_here(beside: &Path) {
    for (at, bytes) in everything(beside) {
        assert!(
            at.starts_with("weaver.db") || bytes.is_none(),
            "{at} was written on this machine"
        );
    }
    assert!(!Path::new("/smb").exists());
}

#[tokio::test]
async fn a_plain_job_lands_whole_on_a_share() {
    let share = TestShare::installed(ROOM);
    let beside = tempfile::tempdir().unwrap();
    a_plain_job(
        Place::on_the_share(&share),
        Place::on_the_share(&share),
        beside.path(),
    )
    .await;
    nothing_was_written_here(beside.path());
}

#[tokio::test]
async fn a_plain_job_lands_whole_on_this_machine() {
    let (folder, beside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    a_plain_job(
        Place::here(folder.path()),
        Place::here(folder.path()),
        beside.path(),
    )
    .await;
}

#[tokio::test]
async fn a_restarted_job_goes_on_on_a_share() {
    let share = TestShare::installed(ROOM);
    let beside = tempfile::tempdir().unwrap();
    a_restarted_job(
        Place::on_the_share(&share),
        Place::on_the_share(&share),
        beside.path(),
    )
    .await;
    nothing_was_written_here(beside.path());
}

#[tokio::test]
async fn a_restarted_job_goes_on_on_this_machine() {
    let (folder, beside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    a_restarted_job(
        Place::here(folder.path()),
        Place::here(folder.path()),
        beside.path(),
    )
    .await;
}

#[tokio::test]
async fn a_job_short_an_article_is_partial_on_a_share() {
    let share = TestShare::installed(ROOM);
    let beside = tempfile::tempdir().unwrap();
    a_job_short_an_article(
        Place::on_the_share(&share),
        Place::on_the_share(&share),
        beside.path(),
    )
    .await;
    nothing_was_written_here(beside.path());
}

#[tokio::test]
async fn a_job_short_an_article_is_partial_on_this_machine() {
    let (folder, beside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    a_job_short_an_article(
        Place::here(folder.path()),
        Place::here(folder.path()),
        beside.path(),
    )
    .await;
}

#[tokio::test]
async fn a_job_assembled_here_is_delivered_to_a_share() {
    let share = TestShare::installed(ROOM);
    let (folder, beside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    a_plain_job(
        Place::here(folder.path()),
        Place::on_the_share(&share),
        beside.path(),
    )
    .await;
}

#[tokio::test]
async fn a_job_assembled_on_a_share_is_delivered_here() {
    let share = TestShare::installed(ROOM);
    let (folder, beside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    a_plain_job(
        Place::on_the_share(&share),
        Place::here(folder.path()),
        beside.path(),
    )
    .await;
}
