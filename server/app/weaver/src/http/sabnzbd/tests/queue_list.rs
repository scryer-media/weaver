// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

use weaver_server_core::DownloadState;

// Every key of a slot (`build_queue`, api.py:1816-1868).
const SLOT: &[&str] = &[
    "index",
    "nzo_id",
    "unpackopts",
    "priority",
    "script",
    "filename",
    "labels",
    "password",
    "cat",
    "mbleft",
    "mb",
    "size",
    "sizeleft",
    "percentage",
    "mbmissing",
    "direct_unpack",
    "status",
    "timeleft",
    "avg_age",
    "time_added",
];

fn with_priority(mut job: JobInfo, priority: &str) -> JobInfo {
    job.metadata = vec![(
        weaver_server_api::PRIORITY_ATTRIBUTE_KEY.to_owned(),
        priority.to_owned(),
    )]
    .into();
    job
}

// Sonarr SabnzbdProxy.cs GetQueue, L116-128; `build_queue`, api.py:1761-1875.
#[tokio::test]
async fn an_empty_queue_is_a_whole_reply() {
    let rig = empty_rig().await;
    let queue = rig
        .queue(&[("start", "0"), ("limit", "0"), ("category", "tv")])
        .await;
    assert_has_keys(&queue, HEADER);
    assert_eq!(queue["paused"], false);
    assert_eq!(queue["status"], "Idle");
    assert_eq!(queue["slots"], json!([]));
    assert_eq!(queue["noofslots"], 0);
    assert_eq!(queue["noofslots_total"], 0);
    assert_eq!(queue["kbpersec"], "0.00");
    assert_eq!(queue["mb"], "0.00");
    assert_eq!(queue["mbleft"], "0.00");
    assert_eq!(queue["timeleft"], "0:00:00");
}

// What Sonarr SabnzbdQueueItem.cs reads, in the shape api.py:1816-1868 gives.
#[tokio::test]
async fn a_slot_carries_every_field_as_sabnzbd_writes_it() {
    let rig = rig(Seed {
        jobs: vec![job(41, JobStatus::Downloading)],
        ..Seed::default()
    })
    .await;
    let queue = rig
        .queue(&[("start", "0"), ("limit", "0"), ("category", "tv")])
        .await;
    assert_eq!(queue["mb"], "100.00");
    assert_eq!(queue["mbleft"], "75.00");
    assert_eq!(slots(&queue).len(), 1);
    let slot = &slots(&queue)[0];
    assert_has_keys(slot, SLOT);
    assert_eq!(slot["index"], 0);
    assert_eq!(slot["nzo_id"], "SABnzbd_nzo_41");
    assert_eq!(slot["filename"], "Queue.Release.41");
    assert_eq!(slot["cat"], "tv");
    assert_eq!(slot["priority"], "Normal");
    assert_eq!(slot["script"], "None");
    assert_eq!(slot["password"], "");
    assert_eq!(slot["labels"], json!([]));
    assert_eq!(slot["mb"], "100.00");
    assert_eq!(slot["mbleft"], "75.00");
    assert_eq!(slot["mbmissing"], "0.00");
    assert_eq!(slot["size"], "100.0 MB");
    assert_eq!(slot["sizeleft"], "75.0 MB");
    assert_eq!(slot["percentage"], "25");
    // No rate, so no estimate (`calc_timeleft`).
    assert_eq!(slot["timeleft"], "0:00:00");
    assert_eq!(slot["time_added"], 1_700_000_041);
}

// A job in no category is in the default one, `*`, which the Arr apps take
// for their own when they set none (Sabnzbd.cs GetItems, L186-195).
#[tokio::test]
async fn a_job_in_no_category_is_in_the_default_one() {
    let mut uncategorised = job(41, JobStatus::Queued);
    uncategorised.category = None;
    let rig = rig(Seed {
        jobs: vec![uncategorised],
        ..Seed::default()
    })
    .await;
    let queue = rig.queue(&[("start", "0"), ("limit", "0")]).await;
    assert_eq!(slots(&queue)[0]["cat"], "*");
}

// SabnzbdPriorityTypeConverter reads the name (INTERFACE_PRIORITIES,
// constants.py).
#[tokio::test]
async fn a_priority_is_shown_by_its_name() {
    let rig = rig(Seed {
        jobs: vec![
            with_priority(job(41, JobStatus::Queued), "HIGH"),
            job(42, JobStatus::Queued),
            with_priority(job(43, JobStatus::Queued), "LOW"),
        ],
        ..Seed::default()
    })
    .await;
    let queue = rig.queue(&[("start", "0"), ("limit", "0")]).await;
    for (id, name) in [(41, "High"), (42, "Normal"), (43, "Low")] {
        let slot = slots(&queue)
            .iter()
            .find(|slot| job_of(&slot["nzo_id"]) == id)
            .unwrap();
        assert_eq!(slot["priority"], name, "{id}");
    }
}

// `_api_queue_default`, api.py:341-367: `cat` and `category` are one
// parameter, `nzo_ids` a comma list, `search` part of a name.
#[tokio::test]
async fn the_list_is_narrowed_by_each_filter() {
    let mut movie = job(42, JobStatus::Queued);
    movie.category = Some("movies".into());
    let mut named = job(43, JobStatus::Queued);
    named.name = "Silver.Horizon.S05E01".into();
    let rig = rig(Seed {
        jobs: vec![job(41, JobStatus::Queued), movie, named],
        ..Seed::default()
    })
    .await;
    for (filter, expected) in [
        (("category", "tv"), vec![41, 43]),
        (("cat", "movies"), vec![42]),
        (("category", "music"), vec![]),
        (("search", "horizon"), vec![43]),
        (("nzo_ids", "SABnzbd_nzo_41,SABnzbd_nzo_42"), vec![41, 42]),
        (("nzo_ids", "SABnzbd_nzo_999"), vec![]),
    ] {
        let queue = rig.queue(&[filter, ("limit", "0")]).await;
        assert_eq!(sorted_slot_ids(&queue), expected, "{filter:?}");
        assert_eq!(queue["noofslots"], expected.len(), "{filter:?}");
    }
}

// Sonarr Sabnzbd.cs GetQueue, L78-94: what each job still downloading is to
// an Arr app. SABnzbd shows a waiting job as "Downloading" while the queue
// runs (api.py:1834-1840), so either word is taken.
#[tokio::test]
async fn a_job_still_downloading_is_never_shown_as_ended_or_paused() {
    let mut checking = job(43, JobStatus::Checking);
    checking.download_state = DownloadState::Checking;
    let rig = rig(Seed {
        jobs: vec![
            job(41, JobStatus::Queued),
            job(42, JobStatus::Downloading),
            checking,
        ],
        ..Seed::default()
    })
    .await;
    let queue = rig.queue(&[("start", "0"), ("limit", "0")]).await;
    for (id, expected) in [
        (41, &[ArrStatus::Queued, ArrStatus::Downloading][..]),
        (42, &[ArrStatus::Downloading][..]),
        (43, &[ArrStatus::Downloading][..]),
    ] {
        let slot = slots(&queue)
            .iter()
            .find(|slot| job_of(&slot["nzo_id"]) == id)
            .unwrap();
        let shown = arr_queue_status(&queue, slot);
        assert!(expected.contains(&shown), "{id}: {shown:?}");
    }
}

// Sonarr Sabnzbd.cs GetQueue, L78-84: a paused job is "Paused" with the
// queue running.
#[tokio::test]
async fn a_paused_job_is_shown_paused() {
    let rig = rig(Seed {
        jobs: vec![job(41, JobStatus::Paused), job(42, JobStatus::Downloading)],
        ..Seed::default()
    })
    .await;
    let queue = rig.queue(&[("start", "0"), ("limit", "0")]).await;
    assert_eq!(queue["paused"], false);
    let slot = slots(&queue)
        .iter()
        .find(|slot| job_of(&slot["nzo_id"]) == 41)
        .unwrap();
    assert_eq!(status_of(slot), SabStatus::Paused);
    assert_eq!(arr_queue_status(&queue, slot), ArrStatus::Paused);
    assert_eq!(slot["timeleft"], "0:00:00");
}

// A `name` SABnzbd does not know is passed over (api.py:148-158).
#[tokio::test]
async fn an_unknown_queue_action_lists_the_queue() {
    let rig = rig(Seed {
        jobs: vec![job(41, JobStatus::Queued)],
        ..Seed::default()
    })
    .await;
    let queue = rig.queue(&[("name", "no-such-action")]).await;
    assert_eq!(slot_ids(&queue), [41]);
}
