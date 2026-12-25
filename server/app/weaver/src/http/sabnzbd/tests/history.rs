// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

use weaver_server_core::history::queries::HistoryQueries;
use weaver_server_core::jobs::job_failure::JobFailureCode;

// Every key of a slot (`add_active_history`, api.py:2211-2241, the same as
// `fetch_history`, database.py:445, gives).
const SLOT: &[&str] = &[
    "completed",
    "name",
    "nzb_name",
    "category",
    "pp",
    "script",
    "report",
    "url",
    "status",
    "nzo_id",
    "storage",
    "path",
    "script_line",
    "download_time",
    "postproc_time",
    "stage_log",
    "downloaded",
    "fail_message",
    "url_info",
    "bytes",
    "size",
    "duplicate_key",
    "md5sum",
    "password",
    "action_line",
    "loaded",
    "retry",
    "archive",
    "time_added",
];

// Sonarr SabnzbdProxy.cs GetHistory, L130-142; `_api_history_default`,
// api.py:615-663.
#[tokio::test]
async fn an_empty_history_is_a_whole_reply() {
    let rig = empty_rig().await;
    let history = rig
        .history(&[("start", "0"), ("limit", "60"), ("category", "tv")])
        .await;
    assert_has_keys(
        &history,
        &[
            "total_size",
            "month_size",
            "week_size",
            "day_size",
            "ppslots",
            "last_history_update",
            "version",
        ],
    );
    assert_eq!(history["slots"], json!([]));
    assert_eq!(history["noofslots"], 0);
}

// What Sonarr SabnzbdHistoryItem.cs reads of an import, and Scryer
// completed_downloads_from_sab_slots.
#[tokio::test]
async fn a_complete_job_is_one_an_arr_app_imports() {
    let rig = rig(Seed {
        history: vec![finished(51, HistoryStatus::Complete)],
        ..Seed::default()
    })
    .await;
    let history = rig.history(&[("start", "0"), ("limit", "60")]).await;
    let slot = &slots(&history)[0];
    assert_has_keys(slot, SLOT);
    assert_eq!(slot["nzo_id"], "SABnzbd_nzo_51");
    assert_eq!(slot["name"], "History.Release.51");
    assert_eq!(slot["category"], "tv");
    assert_eq!(status_of(slot), SabStatus::Completed);
    assert_eq!(arr_history_status(slot), ArrStatus::Completed);
    // GetHistory, L160-176: the folder it imports from.
    assert_eq!(slot["storage"], "/downloads/tv/History.Release.51");
    assert_eq!(slot["bytes"], 456);
    assert_eq!(slot["fail_message"], "");
    assert_eq!(slot["completed"], 1_700_001_051);
    assert_eq!(slot["time_added"], 1_700_000_000);
    assert!(slot["stage_log"].is_array());
    assert_eq!(slot["archive"], false);
}

// Sonarr Sabnzbd.cs GetHistory, L136-149: a failed job, with its reason.
#[tokio::test]
async fn a_failed_job_is_one_an_arr_app_replaces() {
    let rig = rig(Seed {
        history: vec![finished(52, HistoryStatus::Failed)],
        ..Seed::default()
    })
    .await;
    let history = rig.history(&[("start", "0"), ("limit", "60")]).await;
    let slot = &slots(&history)[0];
    assert_eq!(status_of(slot), SabStatus::Failed);
    assert_eq!(arr_history_status(slot), ArrStatus::Failed);
    let message = slot["fail_message"].as_str().unwrap();
    assert!(message.contains("article failures"), "{message}");
}

// Sonarr Sabnzbd.cs GetHistory, L136-150: SABnzbd has no word for a job
// delivered in part, and "Completed" would have it imported as whole.
#[tokio::test]
async fn a_partial_job_is_failed_whether_live_or_kept() {
    let mut kept = finished(54, HistoryStatus::Partial);
    kept.failure_cause = Some(JobFailureCode::ArchiveUnreadable.into());
    let rig = rig(Seed {
        jobs: vec![job(53, JobStatus::Partial)],
        history: vec![kept],
        ..Seed::default()
    })
    .await;
    let history = rig.history(&[("start", "0"), ("limit", "60")]).await;
    assert_eq!(sorted_slot_ids(&history), [53, 54]);
    for slot in slots(&history) {
        assert_eq!(status_of(slot), SabStatus::Failed);
        assert_eq!(arr_history_status(slot), ArrStatus::Failed);
        assert_ne!(slot["fail_message"], "", "a reason is given");
    }
}

// What a client is told for each cause Weaver can end a job with, when the
// job kept no words of its own. Sonarr Sabnzbd.cs GetHistory, L141-145, takes
// the disk's exact words for a warning and any other for a failure.
#[tokio::test]
async fn each_failure_cause_has_the_words_a_sabnzbd_client_expects() {
    let words = |cause| match cause {
        JobFailureCode::RepairFailed => "Repair failed, not enough repair blocks",
        JobFailureCode::PasswordRequired => "Unpacking failed, archive requires a password",
        JobFailureCode::DiskFull => "Unpacking failed, write error or disk is full?",
        JobFailureCode::RemovedAsDuplicate => "Duplicate NZB",
        JobFailureCode::ArchiveUnreadable
        | JobFailureCode::FilesDamaged
        | JobFailureCode::ExtractionLimit
        | JobFailureCode::ExtractionDeadline
        | JobFailureCode::MemoryLimit
        | JobFailureCode::UnwantedContent
        | JobFailureCode::DiskError
        | JobFailureCode::Internal => "Unpacking failed",
        JobFailureCode::MoveFailed
        | JobFailureCode::NameRefused
        | JobFailureCode::UnsafeDelivery
        | JobFailureCode::ShareSendFailed => "Moving failed",
        JobFailureCode::MissingArticles
        | JobFailureCode::CorruptArticles
        | JobFailureCode::ServersUnavailable
        | JobFailureCode::OutOfMemory
        | JobFailureCode::Shutdown
        | JobFailureCode::NzbUnreadable
        | JobFailureCode::ScriptsFailed
        | JobFailureCode::ScriptMarkedBad
        | JobFailureCode::StoreUnavailable
        | JobFailureCode::TorrentFailed
        | JobFailureCode::TorrentMetadataMissing
        | JobFailureCode::TorrentInvalid
        | JobFailureCode::TorrentConflict
        | JobFailureCode::TorrentFolderUnusable
        | JobFailureCode::TorrentTrackerFailed
        | JobFailureCode::TorrentNoRoute
        | JobFailureCode::TorrentSessionFailed
        | JobFailureCode::SecretUnreadable
        | JobFailureCode::OperatorCancelled
        | JobFailureCode::Cancelled
        | JobFailureCode::Unrecorded
        | JobFailureCode::Unclassified => "Aborted, cannot be completed",
    };
    let rig = rig(Seed {
        history: (101..)
            .zip(JobFailureCode::ALL)
            .map(|(id, cause)| {
                let mut row = finished(id, HistoryStatus::Failed);
                row.failure_cause = Some((*cause).into());
                row.error_message = None;
                row
            })
            .collect(),
        ..Seed::default()
    })
    .await;
    let history = rig.history(&[("start", "0"), ("limit", "60")]).await;
    assert_eq!(slots(&history).len(), JobFailureCode::ALL.len());
    for (id, cause) in (101_u64..).zip(JobFailureCode::ALL) {
        let slot = slots(&history)
            .iter()
            .find(|slot| job_of(&slot["nzo_id"]) == id)
            .unwrap_or_else(|| panic!("{cause:?} is in the history"));
        assert_eq!(status_of(slot), SabStatus::Failed, "{cause:?}");
        assert_eq!(slot["fail_message"], words(*cause), "{cause:?}");
        let arr = if *cause == JobFailureCode::DiskFull {
            ArrStatus::Warning
        } else {
            ArrStatus::Failed
        };
        assert_eq!(arr_history_status(slot), arr, "{cause:?}");
    }
}

// SABnzbd forgets a job deleted from its queue, so none is listed: an Arr app
// would take "Deleted" as no job (Sabnzbd.cs GetHistory, L118-121).
#[tokio::test]
async fn a_cancelled_job_is_not_listed() {
    let rig = rig(Seed {
        history: vec![
            finished(55, HistoryStatus::Cancelled),
            finished(56, HistoryStatus::Complete),
        ],
        ..Seed::default()
    })
    .await;
    let history = rig.history(&[("start", "0"), ("limit", "60")]).await;
    assert_eq!(slot_ids(&history), [56]);
    assert_eq!(history["noofslots"], 1);
}

// Sonarr Sabnzbd.cs GetHistory, L154-158: work after the download is still
// downloading to an Arr app. SABnzbd moves the job to its history when that
// work starts (`build_history` and `add_active_history`, api.py:2128-2245),
// with its stage as its status, ahead of every ended job.
#[tokio::test]
async fn work_after_the_download_is_shown_in_the_history() {
    let stages = [
        (61, JobStatus::Verifying, SabStatus::Verifying),
        (62, JobStatus::Repairing, SabStatus::Repairing),
        (63, JobStatus::Extracting, SabStatus::Extracting),
        (64, JobStatus::Moving, SabStatus::Moving),
        (65, JobStatus::PostProcessing, SabStatus::Running),
        (66, JobStatus::QueuedRepair, SabStatus::Queued),
        (67, JobStatus::QueuedExtract, SabStatus::Queued),
        (68, JobStatus::QueuedPostProcessing, SabStatus::Queued),
    ];
    let rig = rig(Seed {
        jobs: stages
            .iter()
            .map(|(id, status, _)| job(*id, status.clone()))
            .collect(),
        history: vec![finished(51, HistoryStatus::Complete)],
        ..Seed::default()
    })
    .await;
    let history = rig.history(&[("start", "0"), ("limit", "60")]).await;
    for (id, weaver, shown) in &stages {
        let slot = slots(&history)
            .iter()
            .find(|slot| job_of(&slot["nzo_id"]) == *id)
            .unwrap_or_else(|| panic!("{weaver:?} is in the history"));
        assert_has_keys(slot, SLOT);
        assert_eq!(status_of(slot), *shown, "{weaver:?}");
        assert_eq!(arr_history_status(slot), ArrStatus::Downloading);
        assert_eq!(slot["storage"], "", "nothing to import yet");
    }
    assert_eq!(slot_ids(&history).last(), Some(&51));
    assert_eq!(history["ppslots"], stages.len());
    assert_eq!(history["noofslots"], stages.len() + 1);
    let queue = rig.queue(&[("start", "0"), ("limit", "0")]).await;
    assert_eq!(queue["slots"], json!([]), "a job is in one list only");
}

// Scryer sabnzbd.rs completed_download_for_source, L672: one job by its id.
// `_api_history_default`, api.py:615: the other filters.
#[tokio::test]
async fn the_list_is_narrowed_by_each_filter() {
    let mut movie = finished(52, HistoryStatus::Complete);
    movie.category = Some("movies".into());
    let rig = rig(Seed {
        history: vec![
            finished(51, HistoryStatus::Complete),
            movie,
            finished(53, HistoryStatus::Failed),
        ],
        ..Seed::default()
    })
    .await;
    for (filter, expected) in [
        (("nzo_ids", "SABnzbd_nzo_51"), vec![51]),
        (("nzo_ids", "SABnzbd_nzo_999"), vec![]),
        (("category", "movies"), vec![52]),
        (("cat", "tv"), vec![51, 53]),
        (("failed_only", "1"), vec![53]),
        (("search", "release.52"), vec![52]),
    ] {
        let history = rig
            .history(&[filter, ("start", "0"), ("limit", "60")])
            .await;
        assert_eq!(sorted_slot_ids(&history), expected, "{filter:?}");
        assert_eq!(history["noofslots"], expected.len(), "{filter:?}");
    }
}

// Sonarr SabnzbdProxy.cs RemoveFromHistory, L74-83, after an import;
// `_api_history_delete`, api.py:550-593: an archived job leaves the list and
// is kept.
#[tokio::test]
async fn an_archived_job_leaves_the_list_and_is_kept() {
    let rig = rig(Seed {
        history: vec![
            finished(51, HistoryStatus::Complete),
            finished(52, HistoryStatus::Complete),
        ],
        ..Seed::default()
    })
    .await;
    let reply = rig
        .call(
            "history",
            &[
                ("name", "delete"),
                ("del_files", "1"),
                ("value", &nzo(51)),
                ("archive", "1"),
            ],
        )
        .await;
    assert_eq!(reply, json!({ "status": true }));
    let history = rig.history(&[("start", "0"), ("limit", "60")]).await;
    assert_eq!(slot_ids(&history), [52]);
    assert_eq!(history["noofslots"], 1);
    assert!(rig.db.get_job_history(51).unwrap().is_some());
}

// The same call for a failed download, which the Arr apps and Scryer
// (send_delete, L1574) erase with `archive=0`.
#[tokio::test]
async fn an_erased_job_is_gone() {
    let rig = rig(Seed {
        history: vec![
            finished(51, HistoryStatus::Failed),
            finished(52, HistoryStatus::Failed),
            finished(53, HistoryStatus::Complete),
        ],
        ..Seed::default()
    })
    .await;
    let list = format!("{},{}", nzo(51), nzo(52));
    let reply = rig
        .call(
            "history",
            &[
                ("name", "delete"),
                ("del_files", "0"),
                ("value", &list),
                ("archive", "0"),
            ],
        )
        .await;
    assert_eq!(reply, json!({ "status": true }));
    let history = rig.history(&[("start", "0"), ("limit", "60")]).await;
    assert_eq!(slot_ids(&history), [53]);
    for id in [51, 52] {
        assert!(rig.db.get_job_history(id).unwrap().is_none(), "{id}");
    }
}

// `_api_history_delete`, api.py:562-577: `failed` and `all` name jobs by how
// they ended.
#[tokio::test]
async fn delete_takes_every_failed_job_or_every_job() {
    let rig = rig(Seed {
        history: vec![
            finished(51, HistoryStatus::Failed),
            finished(52, HistoryStatus::Complete),
        ],
        ..Seed::default()
    })
    .await;
    for (value, left) in [("failed", vec![52]), ("all", vec![])] {
        let reply = rig
            .call("history", &[("name", "delete"), ("value", value)])
            .await;
        assert_eq!(reply, json!({ "status": true }), "{value}");
        let history = rig.history(&[("limit", "60")]).await;
        assert_eq!(slot_ids(&history), left, "{value}");
    }
}
