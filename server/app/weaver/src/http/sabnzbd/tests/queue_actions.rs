// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

// Sonarr SabnzbdProxy.cs RemoveFromQueue, L64-72; `_api_queue_delete`,
// api.py:248-258. Scryer sabnzbd.rs sab_delete_removed_hinted_id decides on
// `nzo_ids`.
#[tokio::test]
async fn delete_names_the_jobs_it_removed() {
    let rig = rig(Seed {
        jobs: vec![
            job(41, JobStatus::Queued),
            job(42, JobStatus::Queued),
            job(43, JobStatus::Queued),
        ],
        ..Seed::default()
    })
    .await;
    let reply = rig
        .call(
            "queue",
            &[("name", "delete"), ("del_files", "1"), ("value", &nzo(41))],
        )
        .await;
    assert_eq!(reply, json!({ "status": true, "nzo_ids": [nzo(41)] }));
    rig.job_gone(41).await;

    // A list keeps what it can remove and leaves the rest unnamed.
    let list = format!("{},{}", nzo(42), nzo(999));
    let reply = rig
        .call(
            "queue",
            &[("name", "delete"), ("del_files", "0"), ("value", &list)],
        )
        .await;
    assert_eq!(reply, json!({ "status": true, "nzo_ids": [nzo(42)] }));
    rig.job_gone(42).await;

    let queue = rig.queue(&[("limit", "0")]).await;
    assert_eq!(slot_ids(&queue), [43]);
    // A removed job is no history either: SABnzbd forgets it.
    let history = rig.history(&[("limit", "60")]).await;
    assert_eq!(history["slots"], json!([]));
}

// `_api_queue_delete`, api.py:249-252.
#[tokio::test]
async fn delete_all_empties_the_queue() {
    let rig = rig(Seed {
        jobs: vec![job(41, JobStatus::Queued), job(42, JobStatus::Paused)],
        ..Seed::default()
    })
    .await;
    let reply = rig
        .call("queue", &[("name", "delete"), ("value", "all")])
        .await;
    assert_eq!(reply["status"], true);
    let mut removed: Vec<_> = reply["nzo_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(job_of)
        .collect();
    removed.sort_unstable();
    assert_eq!(removed, [41, 42]);
    for id in removed {
        rig.job_gone(id).await;
    }
    let queue = rig.queue(&[("limit", "0")]).await;
    assert_eq!(queue["slots"], json!([]));
}

// Scryer sabnzbd.rs, L1376 and L1386; `_api_queue_pause`, api.py:293-308.
#[tokio::test]
async fn pause_and_resume_act_on_the_jobs_named() {
    let rig = rig(Seed {
        jobs: vec![job(41, JobStatus::Queued), job(42, JobStatus::Queued)],
        ..Seed::default()
    })
    .await;
    let reply = rig
        .call("queue", &[("name", "pause"), ("value", &nzo(41))])
        .await;
    assert_eq!(reply, json!({ "status": true, "nzo_ids": [nzo(41)] }));
    rig.job_when(41, |job| job.status == JobStatus::Paused)
        .await;
    let queue = rig.queue(&[("limit", "0"), ("nzo_ids", &nzo(41))]).await;
    assert_eq!(status_of(&slots(&queue)[0]), SabStatus::Paused);
    assert_ne!(
        rig.handle.get_job(JobId(42)).unwrap().status,
        JobStatus::Paused
    );

    let reply = rig
        .call("queue", &[("name", "resume"), ("value", &nzo(41))])
        .await;
    assert_eq!(reply, json!({ "status": true, "nzo_ids": [nzo(41)] }));
    rig.job_when(41, |job| job.status != JobStatus::Paused)
        .await;
}

// `_api_pause` and `_api_resume`, api.py:719-728. Sonarr Sabnzbd.cs GetQueue,
// L78: a paused queue holds every job but a forced one.
#[tokio::test]
async fn the_whole_queue_pauses_and_resumes() {
    let rig = rig(Seed {
        jobs: vec![job(41, JobStatus::Queued)],
        ..Seed::default()
    })
    .await;
    assert_eq!(rig.call("pause", &[]).await, json!({ "status": true }));
    assert!(rig.handle.is_globally_paused());
    let queue = rig.queue(&[("limit", "0")]).await;
    assert_eq!(queue["paused"], true);
    assert_eq!(queue["status"], "Paused");
    assert_eq!(
        arr_queue_status(&queue, &slots(&queue)[0]),
        ArrStatus::Paused
    );

    assert_eq!(rig.call("resume", &[]).await, json!({ "status": true }));
    assert!(!rig.handle.is_globally_paused());
    let queue = rig.queue(&[("limit", "0")]).await;
    assert_eq!(queue["paused"], false);
}

// `_api_queue_priority`, api.py:311-327: the job's place in the queue comes
// back.
#[tokio::test]
async fn priority_is_changed_by_number() {
    let rig = rig(Seed {
        jobs: vec![job(41, JobStatus::Queued)],
        ..Seed::default()
    })
    .await;
    for (number, name) in [
        ("1", "High"),
        ("-1", "Low"),
        ("0", "Normal"),
        // Force is kept as the highest priority and shown as High.
        ("2", "High"),
    ] {
        let before = rig.handle.get_job(JobId(41)).unwrap().metadata;
        let reply = rig
            .call(
                "queue",
                &[
                    ("name", "priority"),
                    ("value", &nzo(41)),
                    ("value2", number),
                ],
            )
            .await;
        assert_eq!(reply, json!({ "position": 0 }));
        rig.job_when(41, |job| job.metadata != before).await;
        let queue = rig.queue(&[("limit", "0")]).await;
        assert_eq!(slots(&queue)[0]["priority"], name);
    }
}

// `_api_change_cat`, api.py:457-467.
#[tokio::test]
async fn a_category_is_changed_by_name() {
    let rig = rig(Seed {
        jobs: vec![job(41, JobStatus::Queued)],
        categories: vec![category("tv"), category("movies")],
        ..Seed::default()
    })
    .await;
    let reply = rig
        .call("change_cat", &[("value", &nzo(41)), ("value2", "movies")])
        .await;
    assert_eq!(reply, json!({ "status": true }));
    rig.job_when(41, |job| job.category.as_deref() == Some("movies"))
        .await;
    let queue = rig.queue(&[("limit", "0"), ("category", "movies")]).await;
    assert_eq!(slots(&queue)[0]["cat"], "movies");
}
