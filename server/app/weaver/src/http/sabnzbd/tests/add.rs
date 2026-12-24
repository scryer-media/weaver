// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

// The one job an add names.
fn added(reply: &Value) -> u64 {
    assert_eq!(reply["status"], true, "{reply}");
    let ids = reply["nzo_ids"].as_array().unwrap();
    assert_eq!(ids.len(), 1);
    job_of(&ids[0])
}

// Sonarr SabnzbdProxy.cs DownloadNzb, L46-62: everything but the file is in
// the address. `_api_addfile`, api.py:375-393.
#[tokio::test]
async fn an_arr_app_adds_a_file() {
    let rig = rig(Seed {
        categories: vec![category("tv")],
        ..Seed::default()
    })
    .await;
    let reply = rig
        .upload(
            &[
                ("mode", "addfile"),
                ("cat", "tv"),
                ("priority", "1"),
                ("apikey", CONTROL),
                ("output", "json"),
            ],
            &[],
            Some((
                "name",
                "Silver.Horizon.S05E01.nzb",
                &minimal_nzb("Silver.Horizon.S05E01"),
            )),
        )
        .await
        .json();
    let id = added(&reply);
    let queue = rig.queue(&[("start", "0"), ("limit", "0")]).await;
    assert_eq!(slot_ids(&queue), [id]);
    let slot = &slots(&queue)[0];
    assert_eq!(slot["filename"], "Silver.Horizon.S05E01");
    assert_eq!(slot["cat"], "tv");
    assert_eq!(slot["priority"], "High");
}

// Scryer sabnzbd.rs sab_addfile_query_params, L1869: every parameter is a
// part of the body beside the file.
#[tokio::test]
async fn the_parameters_may_be_parts_of_the_upload() {
    let rig = empty_rig().await;
    let reply = rig
        .upload(
            &[],
            &[
                ("mode", "addfile"),
                ("output", "json"),
                ("nzbname", "Renamed.Release"),
                ("priority", "-1"),
                ("apikey", CONTROL),
                ("cat", "movies"),
                ("password", "synthetic-unpack-word"),
            ],
            Some(("name", "upload.nzb", &minimal_nzb("Upload"))),
        )
        .await
        .json();
    let id = added(&reply);
    let kept = rig.handle.get_job(JobId(id)).unwrap();
    assert_eq!(kept.password.as_deref(), Some("synthetic-unpack-word"));
    let queue = rig.queue(&[("limit", "0")]).await;
    let slot = &slots(&queue)[0];
    assert_eq!(slot["filename"], "Renamed.Release");
    assert_eq!(slot["cat"], "movies");
    assert_eq!(slot["priority"], "Low");
}

// `_api_addfile`, api.py:378: the file may be named `nzbfile`.
#[tokio::test]
async fn the_file_may_be_named_nzbfile() {
    let rig = empty_rig().await;
    let reply = rig
        .upload(
            &[("mode", "addfile"), ("apikey", CONTROL), ("output", "json")],
            &[],
            Some(("nzbfile", "Upload.nzb", &minimal_nzb("Upload"))),
        )
        .await
        .json();
    let id = added(&reply);
    assert!(rig.handle.get_job(JobId(id)).is_ok());
}

// Sonarr SabnzbdPriority.cs: every number it can be set to send. -2 adds the
// job paused, -100 leaves the priority to the category. Force is kept as the
// highest priority and shown as High.
#[tokio::test]
async fn an_added_job_takes_each_priority() {
    for (number, name) in [
        ("2", "High"),
        ("1", "High"),
        ("0", "Normal"),
        ("-1", "Low"),
        ("-100", "Normal"),
    ] {
        let rig = empty_rig().await;
        let reply = add_with_priority(&rig, number).await;
        let id = added(&reply);
        let queue = rig.queue(&[("limit", "0")]).await;
        assert_eq!(slot_ids(&queue), [id]);
        assert_eq!(slots(&queue)[0]["priority"], name, "{number}");
    }

    let rig = empty_rig().await;
    let id = added(&add_with_priority(&rig, "-2").await);
    rig.job_when(id, |job| job.status == JobStatus::Paused)
        .await;
    let queue = rig.queue(&[("limit", "0")]).await;
    assert_eq!(status_of(&slots(&queue)[0]), SabStatus::Paused);
}

async fn add_with_priority(rig: &Rig, number: &str) -> Value {
    rig.upload(
        &[
            ("mode", "addfile"),
            ("priority", number),
            ("apikey", CONTROL),
            ("output", "json"),
        ],
        &[],
        Some(("name", "Upload.nzb", &minimal_nzb("Upload"))),
    )
    .await
    .json()
}

// Sonarr Sabnzbd.cs AddFromNzbFile takes an add with no id as refused;
// `add_nzbfile` gives none for a file that holds no NZB.
#[tokio::test]
async fn a_file_that_is_no_nzb_adds_nothing() {
    let rig = empty_rig().await;
    let reply = rig
        .upload(
            &[("mode", "addfile"), ("apikey", CONTROL), ("output", "json")],
            &[],
            Some(("name", "broken.nzb", "this is not an NZB")),
        )
        .await
        .json();
    assert_eq!(reply["status"], false);
    assert!(reply.get("nzo_ids").is_none_or(|ids| *ids == json!([])));
    assert!(rig.handle.list_jobs().is_empty());
}

// `_api_addfile`, api.py:392 and `_api_addurl`, api.py:716.
#[tokio::test]
async fn an_add_with_nothing_to_add_is_an_error() {
    let rig = empty_rig().await;
    let reply = rig
        .upload(
            &[("mode", "addfile"), ("apikey", CONTROL), ("output", "json")],
            &[],
            None,
        )
        .await
        .json();
    assert_error(&reply, "expects one parameter");
    assert_error(&rig.call("addurl", &[]).await, "expects one parameter");
    assert!(rig.handle.list_jobs().is_empty());
}

// Prowlarr SabnzbdProxy.cs DownloadNzbByUrl, L64-79, and autobrr sabnzbd.go
// AddFromUrl. The fetch leaves on the saved route, which here reaches no
// private address, so nothing is fetched and nothing is added.
#[tokio::test]
async fn a_url_the_route_refuses_adds_nothing() {
    let rig = empty_rig().await;
    let runtime = weaver_server_core::proxies::ProxyRuntime::new(
        rig.db.clone(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    runtime.set_allow_private_network(false);
    rig.handle.set_proxy_runtime(runtime);

    let reply = rig
        .call(
            "addurl",
            &[
                ("name", "http://127.0.0.1:9/download.nzb"),
                ("cat", "tv"),
                ("priority", "0"),
            ],
        )
        .await;
    assert_eq!(reply["status"], false);
    assert!(reply.get("nzo_ids").is_none_or(|ids| *ids == json!([])));
    assert!(rig.handle.list_jobs().is_empty());
}
