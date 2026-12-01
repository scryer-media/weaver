// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use weaver_server_pipeline::jobs::model::JobStatus;
use weaver_server_pipeline::pipeline::adoption::AdoptionTestHook;
use weaver_server_pipeline::pipeline::tests::adoption_fixture::{
    run_adopted_job, run_adopted_job_pause_during_streaming,
};
use weaver_server_pipeline::pipeline::tests::engines::harness::{ARTICLE, Post, par2_set, payload};
use weaver_server_pipeline::pipeline::tests::engines::sfv::{crc, listing};

fn file_nntp_ordinals(
    requests: &std::collections::BTreeMap<(u32, u32), usize>,
    file_index: u32,
) -> Vec<u32> {
    requests
        .keys()
        .filter(|&&(fi, _)| fi == file_index)
        .map(|&(_, ord)| ord)
        .collect()
}

// 1. Adopted files plus one missing volume ending Complete (also verifies
//    adopted bytes are counted in downloaded_bytes but NOT in category_bytes).
#[tokio::test]
async fn adopted_files_plus_one_missing_volume_ends_complete() {
    let vol1 = payload(4 * ARTICLE, 11);
    let vol2 = payload(4 * ARTICLE, 12);
    let vol3 = payload(4 * ARTICLE, 13);

    let mut posts = vec![
        Post::plain("alpha.bin", vol1.clone()),
        Post::plain("beta.bin", vol2.clone()),
        Post::plain("gamma.bin", vol3.clone()),
    ];
    posts.extend(par2_set(
        "release",
        &[
            ("alpha.bin", &vol1),
            ("beta.bin", &vol2),
            ("gamma.bin", &vol3),
        ],
        2,
    ));

    let existing = tempfile::tempdir().unwrap();
    // Place alpha.bin and beta.bin on disk; gamma.bin is missing.
    std::fs::write(existing.path().join("alpha.bin"), &vol1).unwrap();
    std::fs::write(existing.path().join("beta.bin"), &vol2).unwrap();

    let outcome = run_adopted_job(&posts, existing.path(), None).await;
    assert_eq!(outcome.status, JobStatus::Complete);
    assert_eq!(outcome.delivered.get("alpha.bin"), Some(&vol1));
    assert_eq!(outcome.delivered.get("beta.bin"), Some(&vol2));
    assert_eq!(outcome.delivered.get("gamma.bin"), Some(&vol3));

    // Adopted files were NOT fetched over NNTP; missing gamma.bin was fetched whole.
    assert!(file_nntp_ordinals(&outcome.nntp_requests, 0).is_empty());
    assert!(file_nntp_ordinals(&outcome.nntp_requests, 1).is_empty());
    assert_eq!(
        file_nntp_ordinals(&outcome.nntp_requests, 2),
        vec![0, 1, 2, 3]
    );

    // Adopted bytes count toward downloaded_bytes, NOT category_bytes:
    // category_bytes must equal only the bytes actually fetched over NNTP.
    let nntp_bytes: u64 = outcome
        .nntp_requests
        .iter()
        .map(|(&(fi, ord), &count)| {
            let post = &posts[fi as usize];
            let chunk = post.article(ARTICLE);
            let start = ord as usize * chunk;
            let len = (start + chunk).min(post.bytes.len()).saturating_sub(start);
            (len * count) as u64
        })
        .sum();
    assert_eq!(outcome.category_bytes, nntp_bytes);
    assert_eq!(
        outcome.downloaded_bytes,
        nntp_bytes + (vol1.len() + vol2.len()) as u64
    );
}

// 2a. Same-name file with different contents is fetched instead of adopted
//     when the NZB has a PAR2 index (and a stale PAR2 on disk is ignored).
#[tokio::test]
async fn same_name_different_contents_fetched_with_par2() {
    let good = payload(4 * ARTICLE, 21);
    let real_other = payload(4 * ARTICLE, 22);
    let wrong_on_disk = payload(4 * ARTICLE, 99);

    let mut posts = vec![
        Post::plain("good.bin", good.clone()),
        Post::plain("other.bin", real_other.clone()),
    ];
    posts.extend(par2_set(
        "set",
        &[("good.bin", &good), ("other.bin", &real_other)],
        2,
    ));

    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join("good.bin"), &good).unwrap();
    std::fs::write(existing.path().join("other.bin"), &wrong_on_disk).unwrap();
    // Even if a misleading PAR2 exists in `existing_dir` matching `wrong_on_disk`,
    // check files on disk must NOT be trusted as a reference for this job.
    let fake_par2 = par2_set(
        "set",
        &[("good.bin", &good), ("other.bin", &wrong_on_disk)],
        1,
    );
    std::fs::write(
        existing.path().join(&fake_par2[0].name),
        &fake_par2[0].bytes,
    )
    .unwrap();

    let outcome = run_adopted_job(&posts, existing.path(), None).await;
    assert_eq!(outcome.status, JobStatus::Complete);
    assert_eq!(outcome.delivered.get("good.bin"), Some(&good));
    assert_eq!(outcome.delivered.get("other.bin"), Some(&real_other));

    assert!(file_nntp_ordinals(&outcome.nntp_requests, 0).is_empty());
    assert_eq!(
        file_nntp_ordinals(&outcome.nntp_requests, 1),
        vec![0, 1, 2, 3]
    );
}

// 2b. Same-name file with different contents is fetched instead of adopted
//     when the NZB has a PAR3 index.
#[tokio::test]
async fn same_name_different_contents_fetched_with_par3() {
    let good = payload(4 * ARTICLE, 25);
    let real_other = payload(4 * ARTICLE, 26);
    let wrong_on_disk = payload(4 * ARTICLE, 88);

    let src = tempfile::tempdir().unwrap();
    std::fs::write(src.path().join("good.bin"), &good).unwrap();
    std::fs::write(src.path().join("other.bin"), &real_other).unwrap();
    let out = tempfile::tempdir().unwrap();
    let par3_path = out.path().join("set.par3");
    let names = vec![PathBuf::from("good.bin"), PathBuf::from("other.bin")];
    let _report = par3_rs::create(
        &par3_rs::InputSpec::new(src.path(), &names),
        &par3_path,
        &par3_rs::CreateOptions::default().with_recovery(par3_rs::RecoveryAmount::Blocks(0)),
    )
    .unwrap();
    let par3_bytes = std::fs::read(&par3_path).unwrap();

    let posts = vec![
        Post::plain("good.bin", good.clone()),
        Post::plain("other.bin", real_other.clone()),
        Post::plain("set.par3", par3_bytes),
    ];

    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join("good.bin"), &good).unwrap();
    std::fs::write(existing.path().join("other.bin"), &wrong_on_disk).unwrap();

    let outcome = run_adopted_job(&posts, existing.path(), None).await;
    assert_eq!(outcome.status, JobStatus::Complete);
    assert_eq!(outcome.delivered.get("good.bin"), Some(&good));
    assert_eq!(outcome.delivered.get("other.bin"), Some(&real_other));

    assert!(file_nntp_ordinals(&outcome.nntp_requests, 0).is_empty());
    assert_eq!(
        file_nntp_ordinals(&outcome.nntp_requests, 1),
        vec![0, 1, 2, 3]
    );
}

// 2c. Same-name file with different contents is fetched instead of adopted
//     when the NZB has only an `.sfv`.
#[tokio::test]
async fn same_name_different_contents_fetched_with_sfv_only() {
    let good = payload(4 * ARTICLE, 31);
    let real_other = payload(4 * ARTICLE, 32);
    let wrong_on_disk = payload(4 * ARTICLE, 77);

    let posts = vec![
        Post::plain("good.bin", good.clone()),
        Post::plain("other.bin", real_other.clone()),
        listing(
            "check.sfv",
            &[("good.bin", crc(&good)), ("other.bin", crc(&real_other))],
        ),
    ];

    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join("good.bin"), &good).unwrap();
    std::fs::write(existing.path().join("other.bin"), &wrong_on_disk).unwrap();

    let outcome = run_adopted_job(&posts, existing.path(), None).await;
    assert_eq!(outcome.status, JobStatus::Complete);
    assert_eq!(outcome.delivered.get("good.bin"), Some(&good));
    assert_eq!(outcome.delivered.get("other.bin"), Some(&real_other));

    assert!(file_nntp_ordinals(&outcome.nntp_requests, 0).is_empty());
    assert_eq!(
        file_nntp_ordinals(&outcome.nntp_requests, 1),
        vec![0, 1, 2, 3]
    );
}

// 2d. Same-name file with different contents is fetched instead of adopted
//     when the NZB has neither PAR nor SFV (sampled-article verification).
#[tokio::test]
async fn same_name_different_contents_fetched_with_neither_par_nor_sfv() {
    let good = payload(4 * ARTICLE, 41);
    let real_other = payload(4 * ARTICLE, 42);
    let wrong_on_disk = payload(4 * ARTICLE, 66);

    let posts = vec![
        Post::plain("good.bin", good.clone()),
        Post::plain("other.bin", real_other.clone()),
    ];

    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join("good.bin"), &good).unwrap();
    std::fs::write(existing.path().join("other.bin"), &wrong_on_disk).unwrap();

    let outcome = run_adopted_job(&posts, existing.path(), None).await;
    assert_eq!(outcome.status, JobStatus::Complete);
    assert_eq!(outcome.delivered.get("good.bin"), Some(&good));
    assert_eq!(outcome.delivered.get("other.bin"), Some(&real_other));

    // `good.bin` only had 2 sampled articles fetched (last + 1 random), not all 4.
    let good_nntp = file_nntp_ordinals(&outcome.nntp_requests, 0);
    assert_eq!(
        good_nntp.len(),
        2,
        "good.bin should only fetch 2 samples: {good_nntp:?}"
    );
    assert!(good_nntp.contains(&3), "last article must be sampled");

    // `other.bin` failed sampling and had ALL 4 ordinals fetched whole over NNTP.
    assert_eq!(
        file_nntp_ordinals(&outcome.nntp_requests, 1),
        vec![0, 1, 2, 3]
    );
    // Its sampled articles were used ONLY for comparison, so the sampled
    // ordinals were fetched again when the whole file was queued for NNTP.
    assert_eq!(outcome.nntp_requests.get(&(1, 3)), Some(&2));
}

// 3. A read failure partway through an adopted file sends back every adopted
//    article of that file and fetches the entire file whole over NNTP.
#[tokio::test]
async fn read_failure_partway_through_file_fetches_whole_file() {
    let vol1 = payload(4 * ARTICLE, 51);
    let vol2 = payload(4 * ARTICLE, 52);

    let mut posts = vec![
        Post::plain("alpha.bin", vol1.clone()),
        Post::plain("beta.bin", vol2.clone()),
    ];
    posts.extend(par2_set(
        "release",
        &[("alpha.bin", &vol1), ("beta.bin", &vol2)],
        2,
    ));

    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join("alpha.bin"), &vol1).unwrap();
    std::fs::write(existing.path().join("beta.bin"), &vol2).unwrap();

    // Inject a read failure at chunk 2 (third ordinal) of file 0 (`alpha.bin`).
    let hook = AdoptionTestHook {
        chunks_read: Arc::new(AtomicUsize::new(0)),
        pause_after_chunk: None,
        fail_after_chunk: Some((0, 2)),
    };

    let outcome = run_adopted_job(&posts, existing.path(), Some(hook)).await;
    assert_eq!(outcome.status, JobStatus::Complete);
    assert_eq!(outcome.delivered.get("alpha.bin"), Some(&vol1));
    assert_eq!(outcome.delivered.get("beta.bin"), Some(&vol2));

    // File 0 failed at chunk 2 -> chunks 0 and 1 were sent back, and ALL 4
    // ordinals (0, 1, 2, 3) were fetched whole over NNTP.
    assert_eq!(
        file_nntp_ordinals(&outcome.nntp_requests, 0),
        vec![0, 1, 2, 3]
    );
    // File 1 was unaffected and stayed adopted from disk.
    assert!(file_nntp_ordinals(&outcome.nntp_requests, 1).is_empty());
}

// 4. Pausing during adopted streaming cancels the reader (zero reads after
//    pause) and resuming completes cleanly without mixing disk/NNTP slices.
#[tokio::test]
async fn pause_during_streaming_stops_reads_and_resumes_cleanly() {
    let vol1 = payload(4 * ARTICLE, 61);
    let vol2 = payload(4 * ARTICLE, 62);

    let mut posts = vec![
        Post::plain("alpha.bin", vol1.clone()),
        Post::plain("beta.bin", vol2.clone()),
    ];
    posts.extend(par2_set(
        "release",
        &[("alpha.bin", &vol1), ("beta.bin", &vol2)],
        2,
    ));

    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join("alpha.bin"), &vol1).unwrap();
    std::fs::write(existing.path().join("beta.bin"), &vol2).unwrap();

    let (outcome, reads_at_pause, reads_after_resume) =
        run_adopted_job_pause_during_streaming(&posts, existing.path()).await;

    assert_eq!(reads_at_pause, 1);
    assert_eq!(
        reads_after_resume, reads_at_pause,
        "reader must not read any chunks after pause"
    );
    assert_eq!(outcome.status, JobStatus::Complete);
    assert_eq!(outcome.delivered.get("alpha.bin"), Some(&vol1));
    assert_eq!(outcome.delivered.get("beta.bin"), Some(&vol2));
    // File 0 had only chunk 0 delivered at pause -> sent back before checkpoint
    // -> fetched whole over NNTP on resume (no mixed disk/NNTP slices).
    assert_eq!(
        file_nntp_ordinals(&outcome.nntp_requests, 0),
        vec![0, 1, 2, 3]
    );
}
