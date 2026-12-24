// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Sending finished jobs to the SMB share their category names.

use std::path::Path;
use std::sync::Arc;

use weaver_server_composition::jobs::JobsShareSendPersistenceQueries;
use weaver_server_composition::jobs::share_send::{
    OutputShare, SendWait, SentFile, ShareSendFailure, ShareSendFailureCode, ShareSendRow,
};
use weaver_server_composition::shares::{ShareError, VerifyFailure};
use weaver_server_composition::{JobId, JobInfo, JobStatus};
use weaver_server_pipeline::Pipeline;
use weaver_server_pipeline::history::HistoryFailureKind;
use weaver_server_pipeline::history::nzbget_state::HistoryNzbgetStateQueries;
use weaver_server_pipeline::history::queries::{HistoryQueries, SentFiles};
use weaver_server_pipeline::jobs::handle::CancellationOrigin;
use weaver_server_pipeline::pipeline::tests::{
    cancel_one_job,
    delivery_fixture::{finish_delivery, install_delivery_job},
    history_fixture::{
        archive_entries, archived_rows, complete_after_post_processing, database, finished_jobs,
        published_job,
    },
    insert_active_job, new_direct_pipeline,
    queue_fixture::{apply_intents, handle, installed_status, report_all},
    retire_pipeline_database, segmented_job_spec, settle_failed_releases,
    share_send_fixture::*,
    wait_until,
};

const ROOMY: u64 = 64 * 1024 * 1024;

fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|at| (at * 31 % 251) as u8).collect()
}

async fn finished(pipeline: &mut Pipeline, id: JobId) -> Option<JobInfo> {
    finished_jobs(pipeline)
        .await
        .into_iter()
        .find(|job| job.job_id == id)
}

fn names(shares: &MemoryShares, share: u32, dir: &str) -> Vec<String> {
    let mut names: Vec<String> = shares
        .get(share)
        .names(&share_path(dir))
        .unwrap_or_default()
        .iter()
        .map(|name| name.as_str().to_string())
        .collect();
    names.sort();
    names
}

fn on_share(shares: &MemoryShares, share: u32, path: &str) -> Option<Vec<u8>> {
    shares.get(share).file_bytes(&share_path(path))
}

// The files on record as sent, by path and size.
fn sent_files(pipeline: &Pipeline, id: JobId) -> Vec<(String, u64)> {
    database(pipeline)
        .list_sent_files(id.0, SentFiles::All, 0, 100)
        .unwrap()
        .into_iter()
        .map(|sent| (sent.file.rel_path, sent.file.size_bytes))
        .collect()
}

fn waits_for(pipeline: &Pipeline, id: JobId) -> Option<SendWait> {
    published_job(pipeline, id).and_then(|job| job.send_wait)
}

#[tokio::test]
async fn a_finished_job_ends_on_its_share_and_leaves_no_local_copy() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let id = JobId(18001);
    let bytes = payload(200_000);
    let local = deliver_with(&mut pipeline, id, "Slate Harbour", "tv", &bytes, |dir| {
        std::fs::create_dir(dir.join("extras")).unwrap();
        std::fs::write(dir.join("extras").join("notes.txt"), b"notes").unwrap();
    })
    .await;
    assert_eq!(installed_status(&pipeline, id), Some(&JobStatus::Sending));
    assert!(finished(&mut pipeline, id).await.is_none());

    hear_send_end(&mut pipeline, id).await;

    let done = finished(&mut pipeline, id).await.expect("the job finishes");
    assert_eq!(done.status, JobStatus::Complete);
    let place = OutputShare {
        share_id: nas,
        host: "nas.example".to_string(),
        port: Some(1445),
        share: "media".to_string(),
        path: "done/Slate Harbour".to_string(),
    };
    assert_eq!(done.output_share, Some(place.clone()));
    assert_eq!(names(&shares, nas, "done"), ["Slate Harbour"]);
    // Only the job's own files: no marker, and nothing an upload left.
    assert_eq!(
        names(&shares, nas, "done/Slate Harbour"),
        ["extras", "payload.bin", "sidecar.nfo"]
    );
    for (path, want) in [
        ("done/Slate Harbour/payload.bin", bytes.as_slice()),
        ("done/Slate Harbour/sidecar.nfo", b"sidecar"),
        ("done/Slate Harbour/extras/notes.txt", b"notes"),
    ] {
        assert_eq!(
            on_share(&shares, nas, path).as_deref(),
            Some(want),
            "{path}"
        );
    }
    assert!(!local.exists());
    assert_eq!(send_row(&pipeline, id).await, None);
    let row = database(&pipeline).get_job_history(id.0).unwrap().unwrap();
    assert_eq!(row.output_share, Some(place));
    assert_eq!(row.output_dir.as_deref(), local.to_str());

    // What was put there is on record, and an archive keeps that record: its
    // folder here is gone, and the share keeps the files.
    let sent = [
        ("extras/notes.txt".to_string(), 5),
        ("payload.bin".to_string(), 200_000),
        ("sidecar.nfo".to_string(), 7),
    ];
    assert_eq!(sent_files(&pipeline, id), sent);
    archive_entries(&mut pipeline, &[id], 1_800_000_000).await;
    assert_eq!(archived_rows(&pipeline, id), sent);
    assert_eq!(
        names(&shares, nas, "done/Slate Harbour"),
        ["extras", "payload.bin", "sidecar.nfo"]
    );
}

#[tokio::test]
async fn a_category_without_a_share_completes_as_before() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    reach_shares(&mut pipeline, &shares, &[("films", None)]).await;
    let id = JobId(18002);
    let local = deliver(&mut pipeline, id, "Slate Harbour", "films", b"payload").await;

    let done = finished(&mut pipeline, id).await.expect("the job finishes");
    assert_eq!(done.status, JobStatus::Complete);
    assert_eq!(done.output_share, None);
    assert!(local.join("payload.bin").exists());
    assert!(shares.connects().is_empty());
}

#[tokio::test]
async fn a_taken_folder_name_gets_the_next_free_one() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let other = shares.get(nas).share();
    other
        .create_dir_all(&share_path("done/Slate Harbour"))
        .await
        .unwrap();
    let id = JobId(18003);
    deliver(&mut pipeline, id, "Slate Harbour", "tv", b"payload").await;
    hear_send_end(&mut pipeline, id).await;

    let done = finished(&mut pipeline, id).await.expect("the job finishes");
    assert_eq!(
        done.output_share.expect("it was sent").path,
        "done/Slate Harbour.#18003"
    );
    assert!(names(&shares, nas, "done/Slate Harbour").is_empty());
    assert_eq!(
        names(&shares, nas, "done/Slate Harbour.#18003"),
        ["payload.bin", "sidecar.nfo"]
    );
}

#[tokio::test]
async fn a_failed_job_is_not_sent() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let id = JobId(18004);
    insert_active_job(
        &mut pipeline,
        id,
        segmented_job_spec("Slate Harbour", "payload.bin", &[100]),
    )
    .await;
    file_under(&mut pipeline, id, "tv").await;
    // Its one file never arrived.
    complete_after_post_processing(&mut pipeline, id);
    settle_failed_releases(&mut pipeline).await;

    let done = finished(&mut pipeline, id).await.expect("the job ends");
    assert!(matches!(done.status, JobStatus::Failed { .. }));
    assert_eq!(done.output_share, None);
    assert!(shares.connects().is_empty());
}

#[tokio::test]
async fn a_partial_job_is_sent_and_stays_partial() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, intermediate, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let id = JobId(18005);
    let working = intermediate.join("Slate Harbour");
    std::fs::create_dir_all(&working).unwrap();
    std::fs::write(working.join("usable.mkv"), b"usable").unwrap();
    install_delivery_job(&mut pipeline, id, "Slate Harbour", working);
    file_under(&mut pipeline, id, "tv").await;
    set_partial(&mut pipeline, id);
    let (_, moved) = finish_delivery(&mut pipeline, id).await;
    assert!(moved);
    assert_eq!(installed_status(&pipeline, id), Some(&JobStatus::Sending));
    hear_send_end(&mut pipeline, id).await;

    let done = finished(&mut pipeline, id).await.expect("the job finishes");
    assert_eq!(done.status, JobStatus::Partial);
    assert_eq!(names(&shares, nas, "done/Slate Harbour"), ["usable.mkv"]);
}

// The connection drops part way through a file: the job waits, says why, and
// goes on from its last checkpoint once the network is back.
#[tokio::test]
async fn a_dropped_connection_waits_and_resumes_from_its_checkpoint() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let id = JobId(18006);
    let bytes = payload(600_000);
    shares.get(nas).drop_after(400_000, 7);
    let local = deliver(&mut pipeline, id, "Slate Harbour", "tv", &bytes).await;
    hear_send_end(&mut pipeline, id).await;

    assert_eq!(installed_status(&pipeline, id), Some(&JobStatus::Sending));
    assert_eq!(waits_for(&pipeline, id), Some(SendWait::ShareUnreachable));
    assert!(retry_planned(&pipeline));
    assert!(local.join("payload.bin").exists());
    let row = send_row(&pipeline, id).await.expect("the send is recorded");
    assert_eq!(row.dest_dir, "done/Slate Harbour");
    assert!(row.file.expect("a file is in flight").checkpoint.is_some());

    // Sending the whole file again would drop this connection too.
    shares.get(nas).drop_after(bytes.len() as u64, 0);
    network_reloaded(&mut pipeline);
    assert_eq!(hear_send(&mut pipeline).await, Heard::Underway(id));
    assert_eq!(waits_for(&pipeline, id), None);
    hear_send_end(&mut pipeline, id).await;

    let done = finished(&mut pipeline, id).await.expect("the job finishes");
    assert_eq!(done.status, JobStatus::Complete);
    assert_eq!(
        on_share(&shares, nas, "done/Slate Harbour/payload.bin"),
        Some(bytes)
    );
    assert_eq!(
        names(&shares, nas, "done/Slate Harbour"),
        ["payload.bin", "sidecar.nfo"]
    );
    assert!(!local.exists());
}

#[tokio::test]
async fn a_share_that_does_not_answer_is_tried_again_when_its_retry_is_due() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let id = JobId(18007);
    shares.refuse_next();
    deliver(&mut pipeline, id, "Slate Harbour", "tv", b"payload").await;
    hear_send_end(&mut pipeline, id).await;
    assert_eq!(waits_for(&pipeline, id), Some(SendWait::ShareUnreachable));
    assert!(names(&shares, nas, "done").is_empty());

    retries_come_due(&mut pipeline);
    hear_send_end(&mut pipeline, id).await;
    assert_eq!(
        finished(&mut pipeline, id)
            .await
            .expect("it finishes")
            .status,
        JobStatus::Complete
    );
    assert!(!retry_planned(&pipeline));
}

// The restart comes with the first file on the share and the second part way:
// the first is not sent again and the second goes on from its checkpoint.
#[tokio::test]
async fn a_restart_while_sending_goes_on_where_it_stood() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, intermediate, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let id = JobId(18008);
    let first = payload(300_000);
    let second = payload(500_000);
    shares.get(nas).drop_after(600_000, 7);
    let local = deliver_with(&mut pipeline, id, "Slate Harbour", "tv", &second, |dir| {
        std::fs::write(dir.join("first.bin"), &first).unwrap();
    })
    .await;
    hear_send_end(&mut pipeline, id).await;
    assert_eq!(waits_for(&pipeline, id), Some(SendWait::ShareUnreachable));
    assert_eq!(
        on_share(&shares, nas, "done/Slate Harbour/first.bin").as_ref(),
        Some(&first)
    );
    retire_pipeline_database(pipeline).await;

    // What is left is less than either file and half of the other.
    shares.get(nas).drop_after(second.len() as u64, 0);
    let categories = [("tv", Some(nas))];
    let mut restored = restart_mid_send(
        &temp,
        &intermediate,
        id,
        JobStatus::Sending,
        &shares,
        &categories,
    )
    .await;
    hear_send_end(&mut restored, id).await;

    let done = finished(&mut restored, id).await.expect("the job finishes");
    assert_eq!(done.status, JobStatus::Complete);
    assert_eq!(names(&shares, nas, "done"), ["Slate Harbour"]);
    assert_eq!(
        names(&shares, nas, "done/Slate Harbour"),
        ["first.bin", "payload.bin", "sidecar.nfo"]
    );
    assert_eq!(
        on_share(&shares, nas, "done/Slate Harbour/payload.bin"),
        Some(second)
    );
    assert!(!local.exists());
    assert_eq!(send_row(&restored, id).await, None);
}

// The restart comes after the job was marked sent and before its copy here
// went: it is finished without a connection, and its list stays.
#[tokio::test]
async fn a_restart_after_the_last_file_keeps_what_was_listed() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, intermediate, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let id = JobId(18009);
    shares.refuse_next();
    let local = deliver(&mut pipeline, id, "Slate Harbour", "tv", b"payload").await;
    hear_send_end(&mut pipeline, id).await;
    let sent = SentFile {
        rel_path: "payload.bin".to_string(),
        size_bytes: 7,
    };
    let send = ShareSendRow {
        share_id: nas,
        dest_dir: "done/Slate Harbour".to_string(),
        file: None,
        sent: true,
    };
    database(&pipeline)
        .save_share_sent(id, &send, Arc::from([sent]))
        .unwrap();
    retire_pipeline_database(pipeline).await;

    shares.refuse_next();
    let mut restored = restart_mid_send(
        &temp,
        &intermediate,
        id,
        JobStatus::Sending,
        &shares,
        &[("tv", Some(nas))],
    )
    .await;
    hear_send_end(&mut restored, id).await;

    let done = finished(&mut restored, id).await.expect("the job finishes");
    assert_eq!(done.status, JobStatus::Complete);
    assert_eq!(done.output_share.unwrap().path, "done/Slate Harbour");
    assert!(!local.exists());
    assert_eq!(sent_files(&restored, id), [("payload.bin".to_string(), 7)]);
}

#[tokio::test]
async fn a_full_share_is_written_nothing_until_it_has_room() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", 300_000).await;
    let filler = temp.path().join("filler");
    std::fs::write(&filler, payload(200_000)).unwrap();
    fill(&shares, nas, &filler).await;
    let id = JobId(18009);
    let bytes = payload(250_000);
    let local = deliver(&mut pipeline, id, "Slate Harbour", "tv", &bytes).await;
    hear_send_end(&mut pipeline, id).await;
    assert_eq!(waits_for(&pipeline, id), Some(SendWait::ShareFull));
    assert_eq!(names(&shares, nas, ""), ["filler"]);
    assert!(local.join("payload.bin").exists());

    shares
        .get(nas)
        .share()
        .remove_file(&share_path("filler"))
        .await
        .unwrap();
    retries_come_due(&mut pipeline);
    hear_send_end(&mut pipeline, id).await;
    assert_eq!(
        finished(&mut pipeline, id)
            .await
            .expect("it finishes")
            .status,
        JobStatus::Complete
    );
    assert_eq!(
        on_share(&shares, nas, "done/Slate Harbour/payload.bin"),
        Some(bytes)
    );
}

async fn fill(shares: &MemoryShares, share: u32, from: &Path) {
    use weaver_server_composition::shares::{UploadOptions, Verify};
    let connection = shares.get(share).share();
    let options = UploadOptions {
        verify: Verify::SizeOnly,
        modified: None,
        replace: false,
    };
    let mut upload = connection
        .upload(&share_path("filler"), options)
        .await
        .unwrap();
    for chunk in std::fs::read(from).unwrap().chunks(64 * 1024) {
        upload.write(chunk).await.unwrap();
    }
    upload.finish().await.unwrap();
}

#[tokio::test]
async fn a_file_that_differs_once_is_sent_again() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let id = JobId(18010);
    let bytes = payload(100_000);
    shares.get(nas).flip_on_read(5);
    deliver(&mut pipeline, id, "Slate Harbour", "tv", &bytes).await;
    hear_send_end(&mut pipeline, id).await;
    assert_eq!(
        finished(&mut pipeline, id)
            .await
            .expect("it finishes")
            .status,
        JobStatus::Complete
    );
    assert_eq!(
        on_share(&shares, nas, "done/Slate Harbour/payload.bin"),
        Some(bytes)
    );
}

// The refusal's text names a password, and the job's archive had none: it is
// kept as the failed move it is.
#[tokio::test]
async fn a_refused_sign_in_fails_the_job_as_a_failed_move() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    shares.answer_next(ShareError::SignInRefused);
    let id = JobId(18030);
    let local = deliver(&mut pipeline, id, "Slate Harbour", "tv", b"payload").await;
    hear_send_end(&mut pipeline, id).await;

    let done = finished(&mut pipeline, id).await.expect("the job ends");
    let JobStatus::Failed { error } = &done.status else {
        panic!("{:?}", done.status);
    };
    assert_eq!(
        error,
        "could not send the files to the share: the server refused the user name or password"
    );
    let failure = Some(ShareSendFailure {
        code: ShareSendFailureCode::SignInRefused,
        file: None,
    });
    assert_eq!(done.failure, failure);
    let db = database(&pipeline);
    let row = db.get_job_history(id.0).unwrap().unwrap();
    assert_eq!(row.failure, failure);
    assert_eq!(row.error_message.as_ref(), Some(error));
    let kept = db.nzbget_history_states(&[id.0]).unwrap();
    assert_eq!(kept[&id.0].failure_kind, Some(HistoryFailureKind::Move));
    assert!(local.join("payload.bin").exists());
}

// The category's folder is "done", so a path on the share starts there.
#[tokio::test]
async fn a_refused_write_names_the_file_it_was_for() {
    for (id, error, code) in [
        (
            JobId(18031),
            ShareError::AccessDenied,
            ShareSendFailureCode::AccessDenied,
        ),
        (
            JobId(18032),
            ShareError::Malformed,
            ShareSendFailureCode::MalformedReply,
        ),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
        let shares = Arc::new(MemoryShares::default());
        let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
        shares.get(nas).fail_next_write(error);
        let local = deliver(&mut pipeline, id, "Slate Harbour", "tv", b"payload").await;
        hear_send_end(&mut pipeline, id).await;

        let done = finished(&mut pipeline, id).await.expect("the job ends");
        assert_eq!(
            done.failure,
            Some(ShareSendFailure {
                code,
                file: Some("done/Slate Harbour/payload.bin".to_string()),
            })
        );
        assert!(local.join("payload.bin").exists());
        assert_eq!(sent_files(&pipeline, id), []);
    }
}

// A file is where the category's folder goes.
#[tokio::test]
async fn a_refused_folder_is_named() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let taken = shares.get(nas).share();
    taken
        .write_small(&share_path("done"), b"a file")
        .await
        .unwrap();
    let id = JobId(18033);
    deliver(&mut pipeline, id, "Slate Harbour", "tv", b"payload").await;
    hear_send_end(&mut pipeline, id).await;

    let done = finished(&mut pipeline, id).await.expect("the job ends");
    assert_eq!(
        done.failure,
        Some(ShareSendFailure {
            code: ShareSendFailureCode::NotADirectory,
            file: Some("done".to_string()),
        })
    );
}

#[tokio::test]
async fn a_file_that_differs_twice_fails_the_job_and_keeps_the_local_copy() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let id = JobId(18011);
    let bytes = payload(100_000);
    shares
        .get(nas)
        .fail_next_write(ShareError::VerifyFailed(VerifyFailure::ContentDiffers));
    shares.get(nas).flip_on_read(5);
    let local = deliver(&mut pipeline, id, "Slate Harbour", "tv", &bytes).await;
    hear_send_end(&mut pipeline, id).await;

    let done = finished(&mut pipeline, id).await.expect("the job ends");
    let JobStatus::Failed { error } = &done.status else {
        panic!("{:?}", done.status);
    };
    assert!(error.contains("payload.bin"), "{error}");
    assert_eq!(
        done.failure,
        Some(ShareSendFailure {
            code: ShareSendFailureCode::VerifyFailed,
            file: Some("payload.bin".to_string()),
        })
    );
    assert_eq!(done.output_share, None);
    assert_eq!(std::fs::read(local.join("payload.bin")).unwrap(), bytes);
    assert!(local.join("sidecar.nfo").exists());
    assert_eq!(send_row(&pipeline, id).await, None);
}

#[cfg(unix)]
#[tokio::test]
async fn a_name_the_share_cannot_hold_fails_the_job_and_keeps_the_local_copy() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let id = JobId(18012);
    let local = deliver_with(
        &mut pipeline,
        id,
        "Slate Harbour",
        "tv",
        b"payload",
        |dir| std::fs::write(dir.join("what?.txt"), b"asked").unwrap(),
    )
    .await;
    hear_send_end(&mut pipeline, id).await;

    let done = finished(&mut pipeline, id).await.expect("the job ends");
    let JobStatus::Failed { error } = &done.status else {
        panic!("{:?}", done.status);
    };
    assert!(error.contains("what?.txt"), "{error}");
    assert_eq!(
        done.failure,
        Some(ShareSendFailure {
            code: ShareSendFailureCode::NameInvalid,
            file: Some("what?.txt".to_string()),
        })
    );
    assert!(local.join("payload.bin").exists());
    assert!(local.join("what?.txt").exists());
    // It is refused before anything goes to the share.
    assert!(shares.connects().is_empty());
}

// One share takes its jobs one at a time; another share is not held up.
#[tokio::test]
async fn a_share_takes_one_job_at_a_time_and_two_shares_go_together() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let tv = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let films = save_share(&mut pipeline, &shares, "films", ROOMY).await;
    let (tv_gate, films_gate) = (shares.gate(tv), shares.gate(films));
    let (first, second, third) = (JobId(18013), JobId(18014), JobId(18015));
    deliver(&mut pipeline, first, "Slate Harbour", "tv", b"first").await;
    deliver(&mut pipeline, second, "Amber Quay", "tv", b"second").await;
    deliver(&mut pipeline, third, "Copper Mole", "films", b"third").await;
    wait_until(|| shares.connects().len() == 2).await;
    let mut connects = shares.connects();
    connects.sort_unstable();
    assert_eq!(connects, [tv, films]);

    films_gate.add_permits(1);
    hear_send_end(&mut pipeline, third).await;
    assert!(finished(&mut pipeline, third).await.is_some());
    assert!(finished(&mut pipeline, first).await.is_none());
    assert_eq!(shares.connects().iter().filter(|id| **id == tv).count(), 1);

    tv_gate.add_permits(1);
    hear_send_end(&mut pipeline, first).await;
    assert!(finished(&mut pipeline, first).await.is_some());
    assert_eq!(
        installed_status(&pipeline, second),
        Some(&JobStatus::Sending)
    );
    tv_gate.add_permits(1);
    hear_send_end(&mut pipeline, second).await;
    assert!(finished(&mut pipeline, second).await.is_some());
    assert_eq!(names(&shares, tv, "done"), ["Amber Quay", "Slate Harbour"]);
}

// Removing a job part way through its send takes back what the send put on
// the share and nothing else.
#[tokio::test]
async fn removing_a_sending_job_deletes_only_what_it_sent() {
    for someone_elses in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
        let shares = Arc::new(MemoryShares::default());
        let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
        let id = JobId(18016);
        shares.get(nas).drop_after(600_000, 7);
        let local = deliver_with(
            &mut pipeline,
            id,
            "Slate Harbour",
            "tv",
            &payload(500_000),
            |dir| std::fs::write(dir.join("first.bin"), payload(300_000)).unwrap(),
        )
        .await;
        hear_send_end(&mut pipeline, id).await;
        assert!(names(&shares, nas, "done/Slate Harbour").contains(&"first.bin".to_string()));
        if someone_elses {
            shares
                .get(nas)
                .share()
                .create_dir_all(&share_path("done/Slate Harbour/kept"))
                .await
                .unwrap();
        }

        cancel_one_job(&mut pipeline, id, CancellationOrigin::User)
            .await
            .unwrap();
        let left: &[&str] = if someone_elses { &["kept"] } else { &[] };
        wait_until(|| {
            names(&shares, nas, "done/Slate Harbour") == left
                && names(&shares, nas, "done").is_empty() != someone_elses
        })
        .await;
        assert!(!local.exists());
        assert_eq!(send_row(&pipeline, id).await, None);
        assert!(!retry_planned(&pipeline));
    }
}

// An attempt still out when its job is removed keeps the share until it has
// ended, and its end is not taken for the job's.
#[tokio::test]
async fn removing_a_job_mid_attempt_hands_the_share_on() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, _, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let gate = shares.gate(nas);
    let (first, second) = (JobId(18017), JobId(18018));
    deliver(&mut pipeline, first, "Slate Harbour", "tv", b"first").await;
    deliver(&mut pipeline, second, "Amber Quay", "tv", b"second").await;
    wait_until(|| shares.connects().len() == 1).await;
    cancel_one_job(&mut pipeline, first, CancellationOrigin::User)
        .await
        .unwrap();
    hear_a_stale_end(&mut pipeline, second, nas);
    assert_eq!(
        installed_status(&pipeline, second),
        Some(&JobStatus::Sending)
    );

    gate.add_permits(4);
    hear_send_end(&mut pipeline, first).await;
    hear_send_end(&mut pipeline, second).await;
    assert_eq!(
        finished(&mut pipeline, second)
            .await
            .expect("it finishes")
            .status,
        JobStatus::Complete
    );
    assert_eq!(names(&shares, nas, "done"), ["Amber Quay"]);
}

// Paused part way, a send keeps its place, survives a restart as paused, and
// goes on when resumed.
#[tokio::test]
async fn a_paused_send_keeps_its_place_and_resumes() {
    let temp = tempfile::tempdir().unwrap();
    let (mut pipeline, intermediate, _) = new_direct_pipeline(&temp).await;
    let shares = Arc::new(MemoryShares::default());
    let nas = save_share(&mut pipeline, &shares, "tv", ROOMY).await;
    let id = JobId(18019);
    let bytes = payload(600_000);
    shares.get(nas).drop_after(400_000, 7);
    deliver(&mut pipeline, id, "Slate Harbour", "tv", &bytes).await;
    hear_send_end(&mut pipeline, id).await;
    report_all(&pipeline);
    handle(&pipeline).pause_job(id).await.unwrap();
    apply_intents(&mut pipeline).await;
    assert_eq!(installed_status(&pipeline, id), Some(&JobStatus::Paused));
    assert_eq!(waits_for(&pipeline, id), None);
    assert!(!retry_planned(&pipeline));
    assert!(send_row(&pipeline, id).await.is_some());
    retire_pipeline_database(pipeline).await;

    let connects = shares.connects().len();
    let categories = [("tv", Some(nas))];
    let mut restored = restart_mid_send(
        &temp,
        &intermediate,
        id,
        JobStatus::Paused,
        &shares,
        &categories,
    )
    .await;
    assert_eq!(installed_status(&restored, id), Some(&JobStatus::Paused));
    assert_eq!(shares.connects().len(), connects);

    shares.get(nas).drop_after(bytes.len() as u64, 0);
    report_all(&restored);
    handle(&restored).resume_job(id).await.unwrap();
    apply_intents(&mut restored).await;
    hear_send_end(&mut restored, id).await;
    assert_eq!(
        finished(&mut restored, id)
            .await
            .expect("it finishes")
            .status,
        JobStatus::Complete
    );
    assert_eq!(
        on_share(&shares, nas, "done/Slate Harbour/payload.bin"),
        Some(bytes)
    );
}
