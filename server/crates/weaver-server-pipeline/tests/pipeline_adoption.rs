// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use weaver_server_pipeline::jobs::model::JobStatus;
use weaver_server_pipeline::pipeline::adoption::AdoptionTestHook;
use weaver_server_pipeline::pipeline::tests::adoption_fixture::{
    AdoptedOutcome, AfterRestore, run_adopted_job, run_adopted_job_pause_during_streaming,
    run_adopted_job_restarted_after,
};
use weaver_server_pipeline::pipeline::tests::engines::harness::{
    ARTICLE, Post, par2_set, par2_volumes, payload,
};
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
        fail_after_chunk: Some((0, 2)),
        ..AdoptionTestHook::default()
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

// Every ordinal of the file was fetched from NNTP exactly once.
fn fetched_whole_once(outcome: &AdoptedOutcome, file_index: u32, articles: u32) {
    for ordinal in 0..articles {
        assert_eq!(
            outcome.nntp_requests.get(&(file_index, ordinal)),
            Some(&1),
            "file {file_index} article {ordinal}: {:?}",
            outcome.nntp_requests
        );
    }
}

fn two_files_with_par2(seed: u8) -> (Vec<u8>, Vec<u8>, Vec<Post>) {
    let vol1 = payload(4 * ARTICLE, seed);
    let vol2 = payload(4 * ARTICLE, seed.wrapping_add(1));
    let mut posts = vec![
        Post::plain("alpha.bin", vol1.clone()),
        Post::plain("beta.bin", vol2.clone()),
    ];
    posts.extend(par2_set(
        "release",
        &[("alpha.bin", &vol1), ("beta.bin", &vol2)],
        2,
    ));
    (vol1, vol2, posts)
}

// 5. A checkpoint taken while a file streams from disk, the pipeline dropped
//    without a pause and the job restored: the file is fetched whole from
//    NNTP, nothing of it stays in hand from disk, and it is delivered intact.
#[tokio::test]
async fn crash_mid_file_fetches_the_adopted_file_whole() {
    let (vol1, vol2, posts) = two_files_with_par2(71);
    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join("alpha.bin"), &vol1).unwrap();
    std::fs::write(existing.path().join("beta.bin"), &vol2).unwrap();

    let outcome =
        run_adopted_job_restarted_after(&posts, existing.path(), 2, AfterRestore::Nothing).await;
    let restored = outcome.restored.as_ref().unwrap();
    assert_eq!(restored.checkpointed, [0].into());
    assert!(restored.adopted.is_empty());
    assert_eq!(
        restored.in_hand[0], 0,
        "no slice of alpha.bin stays in hand"
    );

    assert_eq!(outcome.status, JobStatus::Complete);
    assert_eq!(outcome.delivered.get("alpha.bin"), Some(&vol1));
    assert_eq!(outcome.delivered.get("beta.bin"), Some(&vol2));
    fetched_whole_once(&outcome, 0, 4);
}

// 6. The same through a pause mid-file: the paused job's checkpoint records
//    the file, and the resumed job fetches it whole.
#[tokio::test]
async fn pause_mid_file_fetches_the_adopted_file_whole() {
    let (vol1, vol2, posts) = two_files_with_par2(73);
    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join("alpha.bin"), &vol1).unwrap();
    std::fs::write(existing.path().join("beta.bin"), &vol2).unwrap();

    let (outcome, _, _) = run_adopted_job_pause_during_streaming(&posts, existing.path()).await;
    let restored = outcome.restored.as_ref().unwrap();
    assert_eq!(restored.checkpointed, [0].into());
    assert!(restored.adopted.is_empty());
    assert_eq!(
        restored.in_hand[0], 0,
        "no slice of alpha.bin stays in hand"
    );

    assert_eq!(outcome.status, JobStatus::Complete);
    assert_eq!(outcome.delivered.get("alpha.bin"), Some(&vol1));
    assert_eq!(outcome.delivered.get("beta.bin"), Some(&vol2));
    fetched_whole_once(&outcome, 0, 4);
}

// 7. A file streamed whole from disk, the job restored, then one of its
//    articles sent back: every article of the file is fetched from NNTP and
//    the file is delivered intact.
#[tokio::test]
async fn article_sent_back_after_restore_fetches_the_adopted_file_whole() {
    let (vol1, vol2, posts) = two_files_with_par2(75);
    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join("alpha.bin"), &vol1).unwrap();
    std::fs::write(existing.path().join("beta.bin"), &vol2).unwrap();

    let outcome = run_adopted_job_restarted_after(
        &posts,
        existing.path(),
        4,
        AfterRestore::SendBack {
            file: 0,
            ordinal: 1,
        },
    )
    .await;
    let restored = outcome.restored.as_ref().unwrap();
    assert_eq!(restored.checkpointed, [0].into());
    assert_eq!(restored.adopted, [0].into(), "a whole file stays adopted");
    assert_eq!(restored.in_hand[0], 4);

    assert_eq!(outcome.status, JobStatus::Complete);
    assert_eq!(outcome.delivered.get("alpha.bin"), Some(&vol1));
    assert_eq!(outcome.delivered.get("beta.bin"), Some(&vol2));
    fetched_whole_once(&outcome, 0, 4);
}

// 8. A file changed on disk after it was verified and before its last slice
//    is sent: the file is fetched whole from NNTP and delivered as posted.
#[tokio::test]
async fn file_changed_before_its_last_slice_is_fetched_whole() {
    let (vol1, vol2, posts) = two_files_with_par2(77);
    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join("alpha.bin"), &vol1).unwrap();
    std::fs::write(existing.path().join("beta.bin"), &vol2).unwrap();

    let hook = AdoptionTestHook {
        before_last_slice: Some(Arc::new(|file_index, path| {
            if file_index != 0 {
                return;
            }
            let len = std::fs::metadata(path).unwrap().len() as usize;
            let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
            std::io::Write::write_all(&mut &file, &payload(len, 200)).unwrap();
            file.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000))
                .unwrap();
        })),
        ..AdoptionTestHook::default()
    };

    let outcome = run_adopted_job(&posts, existing.path(), Some(hook)).await;
    assert_eq!(outcome.status, JobStatus::Complete);
    assert_eq!(outcome.delivered.get("alpha.bin"), Some(&vol1));
    assert_eq!(outcome.delivered.get("beta.bin"), Some(&vol2));
    fetched_whole_once(&outcome, 0, 4);
    assert!(file_nntp_ordinals(&outcome.nntp_requests, 1).is_empty());
}

// 9. A file whose slices would pass the slice bound is not adopted: it is
//    fetched from NNTP while a file within the bound is streamed from disk.
#[tokio::test]
async fn file_over_the_slice_bound_is_not_adopted() {
    let len = 8 * 1024 * 1024 + 1;
    let big = payload(len, 91);
    let small = payload(4 * ARTICLE, 92);
    let mut big_post = Post::plain("big.bin", big.clone());
    big_post.least_article = len;
    let posts = vec![
        big_post,
        Post::plain("small.bin", small.clone()),
        listing(
            "check.sfv",
            &[("big.bin", crc(&big)), ("small.bin", crc(&small))],
        ),
    ];

    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join("big.bin"), &big).unwrap();
    std::fs::write(existing.path().join("small.bin"), &small).unwrap();

    let outcome = run_adopted_job(&posts, existing.path(), None).await;
    assert_eq!(outcome.status, JobStatus::Complete);
    assert!(outcome.delivered.get("big.bin") == Some(&big));
    assert_eq!(outcome.delivered.get("small.bin"), Some(&small));
    assert_eq!(file_nntp_ordinals(&outcome.nntp_requests, 0), vec![0]);
    assert!(file_nntp_ordinals(&outcome.nntp_requests, 1).is_empty());
}

// A job whose files are all intact on disk, posted with PAR2 recovery
// volumes. With the payload held for the check, nothing is queued ahead of
// the volumes: each is read as far as its recovery object asks to say what
// it carries, and the recovery blocks after that are never fetched.
#[tokio::test]
async fn intact_adopted_files_fetch_no_recovery_volume_body() {
    let alpha = payload(4 * ARTICLE, 81);
    let beta = payload(4 * ARTICLE, 82);
    let mut posts = vec![
        Post::plain("alpha.bin", alpha.clone()),
        Post::plain("beta.bin", beta.clone()),
    ];
    posts.extend(par2_volumes(
        "release",
        &[("alpha.bin", &alpha), ("beta.bin", &beta)],
        16,
        2,
    ));
    let volumes: Vec<(u32, usize)> = posts
        .iter()
        .zip(0u32..)
        .filter(|(post, _)| post.name.contains(".vol"))
        .map(|(post, index)| (index, post.bytes.len().div_ceil(ARTICLE)))
        .collect();
    assert_eq!(volumes.len(), 2);

    let existing = tempfile::tempdir().unwrap();
    std::fs::write(existing.path().join("alpha.bin"), &alpha).unwrap();
    std::fs::write(existing.path().join("beta.bin"), &beta).unwrap();

    let outcome = run_adopted_job(&posts, existing.path(), None).await;
    assert_eq!(outcome.status, JobStatus::Complete);
    assert_eq!(outcome.delivered.get("alpha.bin"), Some(&alpha));
    assert_eq!(outcome.delivered.get("beta.bin"), Some(&beta));
    assert!(file_nntp_ordinals(&outcome.nntp_requests, 0).is_empty());
    assert!(file_nntp_ordinals(&outcome.nntp_requests, 1).is_empty());
    for (volume, articles) in volumes {
        let fetched = file_nntp_ordinals(&outcome.nntp_requests, volume);
        assert!(
            fetched.len() * 4 < articles,
            "recovery volume {volume} of {articles} articles was fetched past its head: {fetched:?}"
        );
    }
}
