// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The delivery rename pass beside the recovery sets that came with the
// post: a file a PAR2 or PAR3 set names among readable names keeps the
// name the set gives it, and a file a set of strictly obfuscated names
// describes is renamed after the job as before.

use super::harness::{Outcome, Post, Scenario, par2_volumes_sliced, par3_set_sized, payload, run};
use weaver_server_composition::ingest::{FullFileName, full_file_names};
use weaver_server_pipeline::jobs::model::JobStatus;

// A job name a path cannot hold whole: a rename writes it cleaned and the
// job reports the full name beside it, so the report says whether one ran.
const JOB: &str = "Silver Horizon: 2024";
// The job's name as a folder or a file stem holds it.
const WRITTEN: &str = "Silver Horizon_ 2024";
const MIB: usize = 1024 * 1024;
// Large enough to be named after, and outweighing the rest three times
// over.
const PAYLOAD: usize = 12 * MIB;

fn delivered(name: &str) -> String {
    format!("{WRITTEN}/{name}")
}

// The payload and a small side file, posted plain, with `set` over both.
fn posted(
    payload_name: &str,
    side_name: &str,
    set: impl FnOnce(&[(&str, &[u8])]) -> Vec<Post>,
) -> (Vec<Post>, Vec<u8>) {
    let data = payload(PAYLOAD, 41);
    let side = payload(4096, 42);
    let mut posts = vec![
        Post::plain(payload_name, data.clone()),
        Post::plain(side_name, side.clone()),
    ];
    posts.extend(set(&[(payload_name, &data), (side_name, &side)]));
    (posts, data)
}

fn renaming(posts: Vec<Post>) -> Scenario {
    Scenario::new(posts)
        .named(JOB)
        .framed(MIB)
        .renaming_deliveries()
}

// The renames the finished job reports, by the names it wrote.
fn reported_renames(outcome: &Outcome) -> Vec<FullFileName> {
    full_file_names(&outcome.report.as_ref().expect("the job's report").metadata)
}

fn par2(files: &[(&str, &[u8])]) -> Vec<Post> {
    par2_volumes_sliced("Qw8rTyUiOp45AsDfG", files, MIB as u64, 1, 1)
}

fn par3(files: &[(&str, &[u8])]) -> Vec<Post> {
    par3_set_sized("Qw8rTyUiOp45AsDfG", files, MIB as u64, 1)
}

#[tokio::test]
async fn a_file_a_par2_set_names_plainly_keeps_its_name() {
    let (posts, data) = posted("large.log", "notes.txt", par2);
    let outcome = run(&renaming(posts)).await;
    assert_eq!(
        outcome.status,
        Some(JobStatus::Complete),
        "{:?}",
        outcome.failure
    );
    assert_eq!(outcome.files.get(&delivered("large.log")), Some(&data));
    assert!(
        !outcome
            .files
            .contains_key(&delivered(&format!("{WRITTEN}.log")))
    );
    assert!(reported_renames(&outcome).is_empty());
}

#[tokio::test]
async fn a_file_a_par3_set_names_plainly_keeps_its_name() {
    let (posts, data) = posted("large.log", "notes.txt", par3);
    let outcome = run(&renaming(posts)).await;
    assert_eq!(
        outcome.status,
        Some(JobStatus::Complete),
        "{:?}",
        outcome.failure
    );
    assert_eq!(outcome.files.get(&delivered("large.log")), Some(&data));
    assert!(
        !outcome
            .files
            .contains_key(&delivered(&format!("{WRITTEN}.log")))
    );
    assert!(reported_renames(&outcome).is_empty());
}

#[tokio::test]
async fn a_file_a_set_of_obfuscated_names_describes_is_named_after_the_job() {
    let (posts, data) = posted("Yb5drZSkNi20UCMkb.mkv", "Kf2ptQWmXe81ZBnrd.nfo", par2);
    let outcome = run(&renaming(posts)).await;
    assert_eq!(
        outcome.status,
        Some(JobStatus::Complete),
        "{:?}",
        outcome.failure
    );
    assert_eq!(
        outcome.files.get(&delivered(&format!("{WRITTEN}.mkv"))),
        Some(&data)
    );
    assert!(
        !outcome
            .files
            .contains_key(&delivered("Yb5drZSkNi20UCMkb.mkv"))
    );
    assert_eq!(
        reported_renames(&outcome),
        vec![FullFileName {
            name: format!("{WRITTEN}.mkv"),
            full_name: format!("{JOB}.mkv"),
        }]
    );
}

// A set inside an archive describes what the archive holds beside it: the
// file keeps the name the set gives it there too.
#[tokio::test]
async fn a_file_a_nested_par2_set_names_plainly_keeps_its_name() {
    let data = payload(PAYLOAD, 43);
    let side = payload(4096, 44);
    let files: [(&str, &[u8]); 2] = [("large.log", &data), ("notes.txt", &side)];
    let mut members: Vec<(&str, Vec<u8>)> = files
        .iter()
        .map(|(name, bytes)| (*name, bytes.to_vec()))
        .collect();
    let set = par2(&files);
    members.extend(
        set.iter()
            .map(|post| (post.name.as_str(), post.bytes.clone())),
    );
    let (name, volume) =
        crate::pipeline::tests::direct_store::multi_member_store_set(&members, 1).remove(0);
    let outcome = run(&renaming(vec![Post::plain(&name, volume)])).await;
    assert_eq!(
        outcome.status,
        Some(JobStatus::Complete),
        "{:?}",
        outcome.failure
    );
    assert_eq!(outcome.files.get(&delivered("large.log")), Some(&data));
    assert!(reported_renames(&outcome).is_empty());
}

// The moving row, durable before the first file moves, names the file the
// readable set keeps, so a move resumed after a restart keeps it too.
#[tokio::test]
async fn the_moving_row_names_the_file_a_readable_set_keeps() {
    use weaver_server_composition::post_processing::settings::PostProcessingSettingsQueries;

    let (posts, _) = posted("large.log", "notes.txt", par2);
    let (seen_tx, seen_rx) = std::sync::mpsc::channel();
    let seen_tx = std::sync::Mutex::new(seen_tx);
    let scenario = renaming(posts).setup(move |pipeline| {
        let db = pipeline.db.clone();
        let seen = seen_tx.lock().unwrap().clone();
        weaver_server_pipeline::pipeline::tests::delivery_fixture::before_first_move(
            pipeline,
            move |job_id| {
                let facts = db.job_post_processing_facts(job_id.0).unwrap();
                let _ = seen.send(facts.and_then(|facts| facts.recovery_named));
            },
        );
    });
    let outcome = run(&scenario).await;
    assert_eq!(
        outcome.status,
        Some(JobStatus::Complete),
        "{:?}",
        outcome.failure
    );
    assert_eq!(
        seen_rx.try_recv().expect("the move began"),
        Some("large.log".to_string())
    );
}

// A set of strictly obfuscated names keeps nothing by name: the row names
// no file.
#[tokio::test]
async fn the_moving_row_names_no_file_when_the_set_is_obfuscated() {
    use weaver_server_composition::post_processing::settings::PostProcessingSettingsQueries;

    let (posts, _) = posted("Yb5drZSkNi20UCMkb.mkv", "Kf2ptQWmXe81ZBnrd.nfo", par2);
    let (seen_tx, seen_rx) = std::sync::mpsc::channel();
    let seen_tx = std::sync::Mutex::new(seen_tx);
    let scenario = renaming(posts).setup(move |pipeline| {
        let db = pipeline.db.clone();
        let seen = seen_tx.lock().unwrap().clone();
        weaver_server_pipeline::pipeline::tests::delivery_fixture::before_first_move(
            pipeline,
            move |job_id| {
                let facts = db.job_post_processing_facts(job_id.0).unwrap();
                let _ = seen.send(facts.and_then(|facts| facts.recovery_named));
            },
        );
    });
    let outcome = run(&scenario).await;
    assert_eq!(
        outcome.status,
        Some(JobStatus::Complete),
        "{:?}",
        outcome.failure
    );
    assert_eq!(seen_rx.try_recv().expect("the move began"), None);
}
