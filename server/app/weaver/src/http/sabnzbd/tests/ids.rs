// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

// Ids that name no job: one never given out, and three that are no id of
// ours. A bare number is not one either: SABnzbd's ids carry their prefix.
const UNKNOWN: [&str; 4] = ["SABnzbd_nzo_999", "SABnzbd_nzo_", "SABnzbd_nzo_abc", "41"];

async fn seeded() -> Rig {
    rig(Seed {
        jobs: vec![job(41, JobStatus::Queued)],
        history: vec![finished(51, HistoryStatus::Failed)],
        ..Seed::default()
    })
    .await
}

async fn assert_untouched(rig: &Rig) {
    let queue = rig.queue(&[("limit", "0")]).await;
    assert_eq!(slot_ids(&queue), [41]);
    let history = rig.history(&[("limit", "60")]).await;
    assert_eq!(slot_ids(&history), [51]);
}

// One job, one id, whichever list or reply names it: the Arr apps keep what
// `addfile` gave and look for it in both lists (Sabnzbd.cs GetItems).
#[tokio::test]
async fn a_job_keeps_the_id_it_was_added_under() {
    let rig = empty_rig().await;
    let reply = rig
        .upload(
            &[("mode", "addfile"), ("apikey", CONTROL), ("output", "json")],
            &[],
            Some(("name", "Upload.nzb", &minimal_nzb("Upload"))),
        )
        .await
        .json();
    let given = &reply["nzo_ids"][0];
    let weaver_id = rig.handle.list_jobs()[0].job_id.0;
    assert_eq!(*given, nzo(weaver_id));
    let queue = rig.queue(&[("limit", "0")]).await;
    assert_eq!(slots(&queue)[0]["nzo_id"], *given);
}

// Scryer sabnzbd.rs delete_queue_item: `status:false` with an empty list and
// no error sends it to the history. `_api_queue_delete`, api.py:253-256.
#[tokio::test]
async fn a_queue_delete_of_an_unknown_job_removes_nothing() {
    let rig = seeded().await;
    for id in UNKNOWN.into_iter().chain(["SABnzbd_nzo_51"]) {
        let reply = rig
            .call("queue", &[("name", "delete"), ("value", id)])
            .await;
        assert_eq!(reply, json!({ "status": false, "nzo_ids": [] }), "{id}");
    }
    assert_untouched(&rig).await;
}

// `_api_history_delete`, api.py:578-592: an id it does not hold is no error.
#[tokio::test]
async fn a_history_delete_of_an_unknown_job_succeeds() {
    let rig = seeded().await;
    for id in UNKNOWN {
        for archive in ["0", "1"] {
            let reply = rig
                .call(
                    "history",
                    &[("name", "delete"), ("value", id), ("archive", archive)],
                )
                .await;
            assert_eq!(reply, json!({ "status": true }), "{id}");
        }
    }
    assert_untouched(&rig).await;
}

// Sonarr SabnzbdProxy.cs RetryDownload, L144-156; `_api_retry`,
// api.py:396-407. A job still in the queue is not one to retry.
#[tokio::test]
async fn a_retry_of_an_unknown_job_is_an_error() {
    let rig = seeded().await;
    for id in UNKNOWN.into_iter().chain(["SABnzbd_nzo_41"]) {
        let reply = rig.call("retry", &[("value", id)]).await;
        assert_error(&reply, "item does not exist");
    }
    assert_untouched(&rig).await;
}

// Scryer sabnzbd.rs, L1407-1425: a retry with a new password is a posted
// form, so the password is in no address. Its `status:false` is a refusal.
#[tokio::test]
async fn a_posted_retry_is_answered_as_one_in_the_address() {
    let rig = seeded().await;
    let reply = rig
        .post_form(
            "/api",
            &[
                ("output", "json"),
                ("mode", "retry"),
                ("value", "SABnzbd_nzo_999"),
                ("password", "synthetic-unpack-word"),
                ("apikey", CONTROL),
            ],
        )
        .await
        .json();
    assert_error(&reply, "item does not exist");
}

// `_api_change_cat`, api.py:457-467: no job changed is `status:false`.
#[tokio::test]
async fn a_category_change_of_an_unknown_job_changes_nothing() {
    let rig = seeded().await;
    for id in UNKNOWN {
        let reply = rig
            .call("change_cat", &[("value", id), ("value2", "movies")])
            .await;
        assert_eq!(reply["status"], false, "{id}");
    }
    assert_untouched(&rig).await;
}
