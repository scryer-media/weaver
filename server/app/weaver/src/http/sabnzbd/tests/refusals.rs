// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

// Calls that change something, each as a caller sends it. The jobs they name
// are seeded.
const CHANGES: &[&[(&str, &str)]] = &[
    // Sonarr SabnzbdProxy.cs RemoveFromQueue, L64.
    &[
        ("mode", "queue"),
        ("name", "delete"),
        ("value", "SABnzbd_nzo_41"),
    ],
    &[("mode", "queue"), ("name", "delete"), ("value", "all")],
    // Scryer sabnzbd.rs, L1376 and L1386.
    &[
        ("mode", "queue"),
        ("name", "pause"),
        ("value", "SABnzbd_nzo_41"),
    ],
    &[
        ("mode", "queue"),
        ("name", "resume"),
        ("value", "SABnzbd_nzo_41"),
    ],
    &[
        ("mode", "queue"),
        ("name", "priority"),
        ("value", "SABnzbd_nzo_41"),
        ("value2", "1"),
    ],
    // Sonarr SabnzbdProxy.cs RemoveFromHistory, L74.
    &[
        ("mode", "history"),
        ("name", "delete"),
        ("value", "SABnzbd_nzo_51"),
        ("archive", "0"),
    ],
    // Prowlarr SabnzbdProxy.cs DownloadNzbByUrl, L64.
    &[
        ("mode", "addurl"),
        ("name", "http://127.0.0.1:9/download.nzb"),
    ],
    // Sonarr SabnzbdProxy.cs RetryDownload, L144.
    &[("mode", "retry"), ("value", "SABnzbd_nzo_51")],
    &[
        ("mode", "change_cat"),
        ("value", "SABnzbd_nzo_41"),
        ("value2", "movies"),
    ],
    &[("mode", "pause")],
    &[("mode", "resume")],
];

async fn seeded() -> Rig {
    rig(Seed {
        jobs: vec![job(41, JobStatus::Queued)],
        history: vec![finished(51, HistoryStatus::Failed)],
        ..Seed::default()
    })
    .await
}

async fn assert_untouched(rig: &Rig) {
    assert!(!rig.handle.is_globally_paused());
    let queue = rig.queue(&[("limit", "0")]).await;
    assert_eq!(slot_ids(&queue), [41]);
    let slot = &slots(&queue)[0];
    assert_eq!(slot["priority"], "Normal");
    assert_eq!(slot["cat"], "tv");
    assert_ne!(status_of(slot), SabStatus::Paused);
    let history = rig.history(&[("limit", "60")]).await;
    assert_eq!(slot_ids(&history), [51]);
}

// Sonarr Sabnzbd.cs TestAuthentication, L416-438, looks for these words;
// interface.py check_apikey sends them as plain text under 403.
#[tokio::test]
async fn a_wrong_or_missing_key_is_refused_in_sabnzbds_words() {
    let rig = seeded().await;
    for (credentials, message) in [
        (&[("apikey", "no-such-key")][..], "API Key Incorrect"),
        (
            &[("ma_username", "anyone"), ("ma_password", "no-such-key")][..],
            "API Key Incorrect",
        ),
        (&[][..], "API Key Required"),
    ] {
        for path in ["/api", "/sabnzbd/api"] {
            for mode in ["queue", "history", "get_config", "fullstatus", "pause"] {
                let mut params = vec![("mode", mode), ("output", "json")];
                params.extend_from_slice(credentials);
                let reply = rig.get(path, &params).await;
                assert_eq!(reply.status, StatusCode::FORBIDDEN, "{mode}");
                assert!(reply.content_type.starts_with("text/plain"), "{mode}");
                assert_eq!(reply.body.trim(), message, "{mode}");
            }
        }
    }
    assert_untouched(&rig).await;
}

#[tokio::test]
async fn a_read_key_reads() {
    let rig = seeded().await;
    for mode in [
        "version",
        "get_config",
        "get_cats",
        "get_scripts",
        "fullstatus",
        "queue",
        "history",
    ] {
        rig.call_as(READER, mode, &[]).await.json();
    }
}

#[tokio::test]
async fn a_read_key_changes_nothing() {
    let rig = seeded().await;
    for change in CHANGES {
        let mut params = change.to_vec();
        params.extend([("apikey", READER), ("output", "json")]);
        let reply = rig.get("/api", &params).await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN, "{change:?}");
    }
    let reply = rig
        .upload(
            &[("mode", "addfile"), ("apikey", READER), ("output", "json")],
            &[],
            Some(("name", "Upload.nzb", &minimal_nzb("Upload"))),
        )
        .await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
    assert_untouched(&rig).await;
}

// `_api_undefined`, api.py:1094.
#[tokio::test]
async fn an_unknown_mode_is_not_implemented() {
    let rig = empty_rig().await;
    assert_error(&rig.call("no-such-mode", &[]).await, "not implemented");
    let reply = rig
        .get("/api", &[("apikey", CONTROL), ("output", "json")])
        .await
        .json();
    assert_error(&reply, "not implemented");
}

// A key that controls the queue changes no setting and stops no server.
#[tokio::test]
async fn calls_that_change_the_server_are_refused() {
    let rig = seeded().await;
    let config = rig.call("get_config", &[]).await;
    for (mode, params) in [
        (
            "set_config",
            &[
                ("section", "misc"),
                ("keyword", "complete_dir"),
                ("value", "/elsewhere"),
            ][..],
        ),
        ("set_config_default", &[("keyword", "complete_dir")][..]),
        (
            "del_config",
            &[("section", "categories"), ("keyword", "tv")][..],
        ),
        ("restart", &[][..]),
        ("shutdown", &[][..]),
    ] {
        let reply = rig.call(mode, params).await;
        assert_eq!(reply["status"], false, "{mode}");
        assert_ne!(reply["error"].as_str().unwrap(), "", "{mode}");
    }
    assert_eq!(rig.call("get_config", &[]).await, config);
    assert_untouched(&rig).await;
}

// The answers to a call that leaves out what it needs: api.py:258, 303, 327,
// 593 and 467.
#[tokio::test]
async fn a_call_without_its_parameters_is_an_error() {
    let rig = seeded().await;
    for (mode, params, message) in [
        ("queue", &[("name", "delete")][..], "expects one parameter"),
        (
            "history",
            &[("name", "delete")][..],
            "expects one parameter",
        ),
        (
            "queue",
            &[("name", "priority"), ("value", "SABnzbd_nzo_41")][..],
            "expects two parameters",
        ),
        (
            "queue",
            &[
                ("name", "priority"),
                ("value", "SABnzbd_nzo_41"),
                ("value2", "highest"),
            ][..],
            "expects integer value",
        ),
        (
            "change_cat",
            &[("value", "SABnzbd_nzo_41")][..],
            "expects one parameter",
        ),
    ] {
        assert_error(&rig.call(mode, params).await, message);
    }
    for name in ["pause", "resume"] {
        let reply = rig.call("queue", &[("name", name)]).await;
        assert_eq!(reply, json!({ "status": false, "nzo_ids": false }));
    }
    assert_untouched(&rig).await;
}
