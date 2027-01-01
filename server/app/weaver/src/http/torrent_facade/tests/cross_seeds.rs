// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The category a client is told a cross-seed is in.

use std::collections::BTreeMap;

use weaver_server_core::categories::CategoryConfig;
use weaver_server_core::torrents::TorrentRecord;
use weaver_server_core::torrents::model::{
    CrossSeed, CrossSeedOrigin, CrossSeedSourceKind, LinkKind,
};

use super::*;

// The torrent client of `rig` given the categories `tv` and `tv/hd`, and two
// as other tools make them.
async fn categorised(rig: &Rig) {
    let category = |id: u32, name: &str| CategoryConfig {
        incomplete: Default::default(),
        content_layout: None,
        upload_cap: Default::default(),
        id,
        name: name.into(),
        dest_dir: None,
        aliases: String::new(),
        seeding: None,
        torrent_route: true,
        unpack: None,
        share_dest: None,
    };
    let settings = TorrentSettings {
        upload_cap: None,
        complete_dir: rig._dir.path().join("complete"),
        categories: vec![
            category(7, "tv"),
            category(8, "tv/hd"),
            category(9, "tv.cross-seed"),
            category(10, "cross-seed"),
        ]
        .into(),
        seeding: None,
        torrent: TorrentConfig {
            enabled: true,
            ..TorrentConfig::default()
        },
    };
    let torrents = rig.context.inner.torrents.as_ref().unwrap();
    torrents.set_settings(settings).await;
}

// `before`'s server started again over the torrents it kept.
async fn restarted(before: Rig) -> Rig {
    let (rig, torrents) = rig_loading(before).await;
    torrents.hold_load(false);
    torrents.loaded().await;
    categorised(&rig).await;
    rig
}

// Three torrents, in `tv`, in `tv/hd` and in none.
async fn seeded() -> Rig {
    let rig = rig().await;
    categorised(&rig).await;
    for (name, category) in [("one.mkv", "tv"), ("two.mkv", ""), ("three.mkv", "")] {
        let added = rig
            .add_file(&metainfo(name, 3000, false), &[("category", category)])
            .await;
        assert_eq!(added.status, StatusCode::OK, "{}", added.body);
    }
    // An add here takes no name with a slash; a category with a folder of
    // its own may have one.
    let torrents = rig.context.inner.torrents.as_ref().unwrap();
    let two = (torrents.torrents(None).await.into_iter())
        .find(|view| view.name == "two.mkv")
        .unwrap();
    torrents
        .set_category(two.job_id, Some("tv/hd".to_owned()))
        .await
        .unwrap();
    rig
}

// A cross-seed of each of them asked for by `origin`, stored as the add
// stores one.
fn place(rig: &Rig, origin: CrossSeedOrigin, prefix: &str) {
    for (at, job_id) in rig.db.torrent_job_ids().unwrap().into_iter().enumerate() {
        let of = rig.db.get_torrent(job_id).unwrap().unwrap();
        if of.cross_seed.is_some() {
            continue;
        }
        let job_id = JobId(job_id.0 + 1_000 + 1_000 * origin as u64);
        let placed = TorrentRecord {
            job_id,
            infohash_v1: Some([(at + 1 + 16 * origin as usize) as u8; 20]),
            name: format!("{prefix} {}", of.name),
            queue_position: job_id.0 as i64,
            cross_seed: Some(CrossSeed {
                source_kind: Some(CrossSeedSourceKind::Torrent),
                source: Some(of.job_id),
                usenet_source: None,
                link: Some(LinkKind::Cloned),
                origin: Some(origin),
                origin_id: None,
                linked_files: None,
            }),
            ..of
        };
        rig.db.insert_torrent(&placed, &[]).unwrap();
    }
}

// Each torrent `path` lists, by name, with its category.
async fn categories(rig: &Rig, path: &str) -> BTreeMap<String, String> {
    rig.get(path)
        .await
        .json()
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["name"].as_str().unwrap().to_owned(),
                row["category"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn named(rows: &[(&str, &str)]) -> BTreeMap<String, String> {
    rows.iter()
        .map(|(name, category)| ((*name).to_owned(), (*category).to_owned()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feeds_cross_seed_is_listed_apart_from_its_category() {
    let rig = seeded().await;
    place(&rig, CrossSeedOrigin::Feed, "fed");
    place(&rig, CrossSeedOrigin::Operator, "own");
    let rig = restarted(rig).await;

    let every = named(&[
        ("one.mkv", "tv"),
        ("two.mkv", "tv/hd"),
        ("three.mkv", ""),
        ("own one.mkv", "tv"),
        ("own two.mkv", "tv/hd"),
        ("own three.mkv", ""),
        ("fed one.mkv", "tv.cross-seed"),
        ("fed two.mkv", "tv/hd.cross-seed"),
        ("fed three.mkv", "cross-seed"),
    ]);
    assert_eq!(categories(&rig, "/api/v2/torrents/info").await, every);
    let maindata = rig.get("/api/v2/sync/maindata").await.json();
    let synced: BTreeMap<String, String> = maindata["torrents"]
        .as_object()
        .unwrap()
        .values()
        .map(|row| {
            (
                row["name"].as_str().unwrap().to_owned(),
                row["category"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(synced, every);

    assert_eq!(
        categories(&rig, "/api/v2/torrents/info?category=tv").await,
        named(&[
            ("one.mkv", "tv"),
            ("two.mkv", "tv/hd"),
            ("own one.mkv", "tv"),
            ("own two.mkv", "tv/hd"),
        ])
    );
    assert_eq!(
        categories(&rig, "/api/v2/torrents/info?category=tv.cross-seed").await,
        named(&[("fed one.mkv", "tv.cross-seed")])
    );
    assert_eq!(
        categories(&rig, "/api/v2/torrents/info?category=").await,
        named(&[("three.mkv", ""), ("own three.mkv", "")])
    );
    assert_eq!(
        categories(&rig, "/api/v2/torrents/info?category=cross-seed").await,
        named(&[("fed three.mkv", "cross-seed")])
    );
    // Only the name differs: what is stored is the category itself.
    let placed = rig
        .context
        .inner
        .torrents
        .as_ref()
        .unwrap()
        .torrents(None)
        .await;
    let fed = placed.iter().find(|view| view.name == "fed one.mkv");
    assert_eq!(fed.unwrap().category.as_deref(), Some("tv"));
}

// One stored in a category that is apart by its own name is listed in it, with
// no second ending, and kept by its filter.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_seed_in_a_category_for_them_is_listed_in_it() {
    let rig = seeded().await;
    let torrents = rig.context.inner.torrents.as_ref().unwrap();
    for view in torrents.torrents(None).await {
        let apart = match view.name.as_str() {
            "one.mkv" => "tv.cross-seed",
            "two.mkv" => "cross-seed",
            _ => continue,
        };
        let moved = torrents.set_category(view.job_id, Some(apart.to_owned()));
        moved.await.unwrap();
    }
    place(&rig, CrossSeedOrigin::Feed, "fed");
    let rig = restarted(rig).await;
    assert_eq!(
        categories(&rig, "/api/v2/torrents/info?category=tv.cross-seed").await,
        named(&[
            ("one.mkv", "tv.cross-seed"),
            ("fed one.mkv", "tv.cross-seed")
        ])
    );
    assert_eq!(
        categories(&rig, "/api/v2/torrents/info?category=cross-seed").await,
        named(&[
            ("two.mkv", "cross-seed"),
            ("fed two.mkv", "cross-seed"),
            ("fed three.mkv", "cross-seed")
        ])
    );
}

// What the clock moves, and the state, which goes on after a load as the
// network comes up.
const MOVING: [&str; 6] = [
    "state",
    "last_activity",
    "reannounce",
    "seeding_time",
    "time_active",
    "eta",
];

async fn rows_named(rig: &Rig, names: &[&str]) -> Vec<Value> {
    rig.torrents()
        .await
        .into_iter()
        .filter(|row| names.contains(&row["name"].as_str().unwrap()))
        .map(|mut row| {
            for key in MOVING {
                row.as_object_mut().unwrap().remove(key);
            }
            row
        })
        .collect()
}

// An ordinary torrent, and one the operator cross-seeded, are listed with
// cross-seeds of a feed beside them as they are without.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feeds_cross_seeds_change_no_other_row() {
    const NAMES: [&str; 6] = [
        "one.mkv",
        "two.mkv",
        "three.mkv",
        "own one.mkv",
        "own two.mkv",
        "own three.mkv",
    ];
    let rig = seeded().await;
    place(&rig, CrossSeedOrigin::Operator, "own");
    let rig = restarted(rig).await;
    let before = rows_named(&rig, &NAMES).await;
    assert_eq!(before.len(), NAMES.len());
    let of_tv = categories(&rig, "/api/v2/torrents/info?category=tv").await;

    place(&rig, CrossSeedOrigin::Feed, "fed");
    let rig = restarted(rig).await;
    assert_eq!(rig.torrents().await.len(), 9);
    assert_eq!(rows_named(&rig, &NAMES).await, before);
    assert_eq!(
        categories(&rig, "/api/v2/torrents/info?category=tv").await,
        of_tv
    );
}
