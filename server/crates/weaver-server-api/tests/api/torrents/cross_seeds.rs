// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Cross-seeds as the API shows and adds them.

use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::settings::model::CrossSeedMatch;
use weaver_server_core::torrents::TorrentRecord;
use weaver_server_core::torrents::model::{
    CrossSeed, CrossSeedOrigin, CrossSeedSourceKind, LinkKind,
};
use weaver_server_core::torrents::persistence::{
    BeginsWith, TorrentsPersistenceInsertPlacedTorrentInternalQueries,
};
use weaver_server_core::torrents::snatches::{
    CrossSeedSnatches, Skip, SnatchDecision, SnatchKey, SnatchMade,
};

use super::*;
use weaver_server_core::settings::model::CrossSeedingState;

const LENGTH: usize = 3000;

fn torrents_on() -> TorrentConfig {
    TorrentConfig {
        enabled: true,
        cross_seed_enabled: true,
        cross_seeding: CrossSeedingState::On,
        ..TorrentConfig::default()
    }
}

// `rig`'s server started again on `torrent` over what it kept.
async fn restarted(rig: Rig, torrent: TorrentConfig) -> Rig {
    rig.torrents.stop().await;
    let Rig { harness, _dir, .. } = rig;
    let rig = rig_over(harness, _dir, torrent, |_| Arc::new(Offline)).await;
    rig.torrents.loaded().await;
    rig
}

fn data(response: Response) -> Value {
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    serde_json::to_value(&response.data).unwrap()
}

async fn add(rig: &Rig, metainfo: &str) -> u64 {
    data(rig.execute(&submit(metainfo, "")).await)["submitTorrent"]["torrent"]["id"]
        .as_u64()
        .unwrap()
}

// A rig with a torrent, its files' folder made, and `made` cross-seeds of it
// by the feed 5 but for the first, the operator's; their ids in order.
async fn rig_with_cross_seeds(made: u64) -> (Rig, u64, Vec<u64>) {
    let rig = rig().await;
    let source = add(&rig, &metainfo("held.mkv", LENGTH, false)).await;
    let record = rig.harness.db.get_torrent(JobId(source)).unwrap().unwrap();
    let ids: Vec<u64> = (1..=made).map(|at| source + at).collect();
    for id in &ids {
        let operators = *id == source + 1;
        let placed = TorrentRecord {
            job_id: JobId(*id),
            infohash_v1: Some([*id as u8; 20]),
            name: format!("made {id}"),
            queue_position: *id as i64,
            cross_seed: Some(CrossSeed {
                source_kind: Some(CrossSeedSourceKind::Torrent),
                source: Some(JobId(source)),
                usenet_source: None,
                link: Some(LinkKind::HardLinked),
                origin: Some(if operators {
                    CrossSeedOrigin::Operator
                } else {
                    CrossSeedOrigin::Feed
                }),
                origin_id: (!operators).then_some(5),
                linked_files: None,
            }),
            ..record.clone()
        };
        rig.harness.db.insert_torrent(&placed, &[]).unwrap();
    }
    let rig = restarted(rig, torrents_on()).await;
    (rig, source, ids)
}

// A torrent says what it was made from and how, and its source lists what
// was made from it: read from the tables only when that is selected, and
// once for a list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_seed_and_its_source_name_each_other() {
    let (rig, source, ids) = rig_with_cross_seeds(3).await;
    let reads = || rig.torrents.cross_seed_reads();

    let before = reads();
    let plain = data(
        rig.execute("{ torrents { items { id crossSeedOrigin crossSeedLink } } }")
            .await,
    );
    assert_eq!(reads(), before, "both are the torrent's own row");
    let shown: Vec<_> = plain["torrents"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            (
                item["id"].as_u64().unwrap(),
                item["crossSeedOrigin"].as_str(),
                item["crossSeedLink"].as_str(),
            )
        })
        .collect();
    assert_eq!(
        shown,
        [
            (source, None, None),
            (ids[0], Some("OPERATOR"), Some("HARD_LINKED")),
            (ids[1], Some("FEED"), Some("HARD_LINKED")),
            (ids[2], Some("FEED"), Some("HARD_LINKED")),
        ]
    );

    let before = reads();
    let listed = data(
        rig.execute("{ torrents { items { id crossSeedOf } } }")
            .await,
    );
    assert_eq!(reads(), before + 1, "one read for the page");
    for item in listed["torrents"]["items"].as_array().unwrap() {
        let of = (item["id"] != source).then_some(source);
        assert_eq!(item["crossSeedOf"].as_u64(), of, "{item}");
    }

    let before = reads();
    let detail = data(
        rig.execute(&format!(
            "{{ torrent(id: {source}) {{ crossSeedOf crossSeeds(first: 2) {{ __typename }} }} }}"
        ))
        .await,
    );
    assert_eq!(detail["torrent"]["crossSeedOf"], Value::Null);
    assert_eq!(reads(), before, "a torrent made from none has none to read");

    let before = reads();
    let counted = data(
        rig.execute(&format!(
            "{{ torrent(id: {source}) {{ crossSeeds(first: 1) {{ totalCount }} }} }}"
        ))
        .await,
    );
    assert_eq!(counted["torrent"]["crossSeeds"]["totalCount"], 3);
    assert_eq!(reads(), before + 1, "the count alone");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_cross_seeds_of_a_torrent_are_paged_by_job() {
    let (rig, source, ids) = rig_with_cross_seeds(5).await;
    let mut after = "null".to_owned();
    let mut paged = Vec::new();
    loop {
        let before = rig.torrents.cross_seed_reads();
        let page = data(
            rig.execute(&format!(
                "{{ torrent(id: {source}) {{ crossSeeds(first: 2, after: {after}) {{ \
                 items {{ id name }} nextCursor }} }} }}"
            ))
            .await,
        );
        assert_eq!(
            rig.torrents.cross_seed_reads(),
            before + 1,
            "the items and the cursor share one read"
        );
        let page = &page["torrent"]["crossSeeds"];
        let items = page["items"].as_array().unwrap();
        assert!(items.len() <= 2);
        paged.extend(items.iter().map(|item| item["id"].as_u64().unwrap()));
        let Some(next) = page["nextCursor"].as_str() else {
            break;
        };
        after = format!("\"{next}\"");
    }
    assert_eq!(paged, ids);

    let none = data(
        rig.execute(&format!(
            "{{ torrent(id: {source}) {{ crossSeeds(first: 0) {{ items {{ id }} nextCursor }} }} }}"
        ))
        .await,
    );
    assert_eq!(
        none["torrent"]["crossSeeds"],
        serde_json::json!({"items": [], "nextCursor": null})
    );
    let bad = rig
        .execute(&format!(
            "{{ torrent(id: {source}) {{ crossSeeds(after: \"bm8\") {{ nextCursor }} }} }}"
        ))
        .await;
    assert_eq!(code(&bad).as_deref(), Some("CURSOR_INVALID"));
}

// What reads the tables for each torrent of a list is refused under one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_cross_seeds_of_every_torrent_of_a_list_are_refused() {
    let (rig, source, _) = rig_with_cross_seeds(1).await;
    for query in [
        "{ torrents { items { crossSeeds { totalCount } } } }".to_owned(),
        format!(
            "{{ torrent(id: {source}) {{ crossSeeds {{ items {{ crossSeeds {{ totalCount }} }} }} }} }}"
        ),
    ] {
        let refused = rig.execute(&query).await;
        assert_eq!(code(&refused).as_deref(), Some("INVALID_INPUT"), "{query}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_removed_is_no_longer_named() {
    let (rig, source, ids) = rig_with_cross_seeds(1).await;
    data(
        rig.execute(&format!("mutation {{ removeTorrent(id: {source}) }}"))
            .await,
    );
    let left = data(
        rig.execute(&format!(
            "{{ torrent(id: {}) {{ crossSeedOf crossSeedOrigin }} }}",
            ids[0]
        ))
        .await,
    );
    assert_eq!(
        left["torrent"],
        serde_json::json!({"crossSeedOf": null, "crossSeedOrigin": "OPERATOR"})
    );
}

// The items asked for are listed the newest first, by whole pages, and say
// nothing of which item a row is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_items_asked_for_are_paged_newest_first() {
    let rig = rig().await;
    for item in 0..7_u8 {
        rig.harness
            .db
            .skip_snatch(
                SnatchKey {
                    origin: CrossSeedOrigin::Feed,
                    origin_id: 5,
                    guid_hash: [item; 32],
                },
                Skip {
                    decision: SnatchDecision::NoSizeAlike,
                    at: 1_000 + i64::from(item / 3),
                    next: (item == 6).then_some(1_900),
                },
                1_002,
            )
            .unwrap();
    }
    let read = |arguments: String| {
        let rig = &rig;
        async move {
            data(
                rig.execute(&format!(
                    "{{ crossSeedSnatches{arguments} {{ nextCursor \
                     items {{ state decision at origin feedId attempts nextAttemptAt madeJobId }} }} }}"
                ))
                .await,
            )["crossSeedSnatches"]
                .clone()
        }
    };
    let every = read(String::new()).await;
    assert_eq!(every["nextCursor"], Value::Null);
    let every = every["items"].as_array().unwrap().clone();
    assert_eq!(every.len(), 7);
    assert_eq!(
        every[0],
        serde_json::json!({
            "state": "SKIPPED",
            "decision": "NO_SIZE_ALIKE",
            "at": "1970-01-01T00:16:42Z",
            "origin": "FEED",
            "feedId": 5,
            "attempts": 0,
            "nextAttemptAt": "1970-01-01T00:31:40Z",
            "madeJobId": null,
        })
    );
    assert_eq!(every[1]["nextAttemptAt"], Value::Null);

    let mut paged = Vec::new();
    let mut arguments = "(first: 2)".to_owned();
    loop {
        let page = read(arguments).await;
        paged.extend(page["items"].as_array().unwrap().clone());
        let Some(next) = page["nextCursor"].as_str() else {
            break;
        };
        arguments = format!("(first: 2, after: \"{next}\")");
    }
    assert_eq!(paged, every);
}

// The torrent made for an item is named while it is here, and not after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_item_names_the_torrent_made_for_it() {
    let (rig, source, _) = rig_with_cross_seeds(0).await;
    let db = &rig.harness.db;
    let key = SnatchKey {
        origin: CrossSeedOrigin::Feed,
        origin_id: 5,
        guid_hash: [1; 32],
    };
    assert_eq!(db.begin_snatch(key, 1).unwrap(), None);
    db.keep_snatch(key, b"d4:infodee", 1).unwrap();
    let record = db.get_torrent(JobId(source)).unwrap().unwrap();
    let made = TorrentRecord {
        job_id: JobId(source + 1),
        infohash_v1: Some([9; 20]),
        ..record
    };
    let snatch = Some(SnatchMade {
        key,
        decision: SnatchDecision::Added,
    });
    db.insert_placed_torrent(
        &made,
        &[],
        None,
        BeginsWith {
            snatch,
            ..BeginsWith::default()
        },
    )
    .unwrap();
    let read = async || {
        let page = data(
            rig.execute("{ crossSeedSnatches { items { decision madeJobId } } }")
                .await,
        );
        page["crossSeedSnatches"]["items"][0].clone()
    };
    let added = |made: Value| serde_json::json!({"decision": "ADDED", "madeJobId": made});
    assert_eq!(read().await, added(made.job_id.0.into()));
    db.delete_torrent(made.job_id).unwrap();
    assert_eq!(read().await, added(Value::Null));
}

// What the items came to is read with any key, and not by a running script,
// whose token reads its own job alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_script_does_not_read_the_items_asked_for() {
    let rig = rig().await;
    let query = "{ crossSeedSnatches { items { at } } }";
    let refused = rig.execute_as_key(query, CallerScope::ScriptRun).await;
    assert_eq!(
        code(&refused).as_deref(),
        Some("NOT_ALLOWED_FOR_SCRIPT_RUN")
    );
    data(rig.execute_as_key(query, CallerScope::Read).await);
}

// However many are asked for, a page is at most 500.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_page_of_items_asked_for_is_bounded() {
    let rig = rig().await;
    for item in 0..501_u32 {
        let mut guid_hash = [0; 32];
        guid_hash[..4].copy_from_slice(&item.to_be_bytes());
        rig.harness
            .db
            .skip_snatch(
                SnatchKey {
                    origin: CrossSeedOrigin::Feed,
                    origin_id: 5,
                    guid_hash,
                },
                Skip {
                    decision: SnatchDecision::NoSize,
                    at: 1_000,
                    next: None,
                },
                1_000,
            )
            .unwrap();
    }
    for (first, held) in [("", 100), ("(first: 9999)", 500)] {
        let page = data(
            rig.execute(&format!(
                "{{ crossSeedSnatches{first} {{ nextCursor items {{ at }} }} }}"
            ))
            .await,
        );
        let page = &page["crossSeedSnatches"];
        assert_eq!(page["items"].as_array().unwrap().len(), held);
        assert!(page["nextCursor"].is_string());
    }
}

fn cross_seed(metainfo: &str, extra: &str) -> String {
    format!(
        r#"mutation {{ submitCrossSeed(input: {{ source: {{ metainfoBase64: "{metainfo}" }} {extra} }}) {{
            added {{ id sourceId sourceKind proof link start bytesLeft }}
            wouldAdd {{ sourceId sourceKind proof start bytesLeft }}
            trackersAdded {{ id count leftOut }}
            trackersLeftOut {{ id leftOut }}
            refusal {{ code reason torrentId file }}
        }} }}"#
    )
}

// A rig on `torrent` whose one torrent, `held.mkv`, is whole: its file is
// there and each of its pieces was checked.
async fn rig_with_a_seed(torrent: TorrentConfig) -> (Rig, u64, std::path::PathBuf) {
    let rig = rig().await;
    let source = add(&rig, &metainfo("held.mkv", LENGTH, false)).await;
    let db = rig.harness.db.clone();
    let record = db.get_torrent(JobId(source)).unwrap().unwrap();
    let dir = std::path::PathBuf::from(record.storage_dir.clone().unwrap());
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("held.mkv"), vec![0; LENGTH]).unwrap();
    rig.torrents.stop().await;
    db.delete_torrent(JobId(source)).unwrap();
    db.insert_torrent(
        &TorrentRecord {
            seed_mode: true,
            completed_at_ms: Some(record.added_at_ms),
            ..record
        },
        &[],
    )
    .unwrap();
    db.set_torrent_seed_verified(JobId(source), &[0b1110_0000])
        .unwrap();
    (restarted(rig, torrent).await, source, dir)
}

// The same file under another name, in a torrent of its own.
fn renamed() -> String {
    metainfo("other.mkv", LENGTH, true)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_seed_is_added_from_its_metainfo() {
    let (rig, source, _dir) = rig_with_a_seed(torrents_on()).await;
    let added = data(rig.execute(&cross_seed(&renamed(), "")).await);
    let result = &added["submitCrossSeed"];
    assert_eq!(result["refusal"], Value::Null);
    let added = &result["added"];
    assert_eq!(added["sourceId"], source);
    assert_eq!(added["sourceKind"], "TORRENT");
    assert_eq!(added["proof"], "BY_PIECE_HASHES");
    assert_eq!(
        (&added["start"], &added["bytesLeft"]),
        (&"SEEDS".into(), &0.into())
    );
    let id = added["id"].as_u64().unwrap();
    let shown = data(
        rig.execute(&format!(
            "{{ torrent(id: {id}) {{ name crossSeedOf crossSeedOrigin crossSeedLink }} }}"
        ))
        .await,
    );
    assert_eq!(
        shown["torrent"],
        serde_json::json!({
            "name": "other.mkv",
            "crossSeedOf": source,
            "crossSeedOrigin": "OPERATOR",
            "crossSeedLink": added["link"],
        })
    );

    // The same one again is here already.
    let again = data(rig.execute(&cross_seed(&renamed(), "")).await);
    assert_eq!(
        again["submitCrossSeed"],
        serde_json::json!({
            "added": null,
            "wouldAdd": null,
            "trackersAdded": null,
            "trackersLeftOut": null,
            "refusal": {
                "code": "ALREADY_HELD", "reason": "ALREADY_HELD",
                "torrentId": id, "file": null,
            },
        })
    );
}

// In a dry run what would be added is told, and nothing is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dry_run_tells_what_would_be_added() {
    let (rig, source, _dir) = rig_with_a_seed(TorrentConfig {
        cross_seed_dry_run: true,
        ..torrents_on()
    })
    .await;
    let told = data(rig.execute(&cross_seed(&renamed(), "")).await);
    assert_eq!(
        told["submitCrossSeed"],
        serde_json::json!({
            "added": null,
            "wouldAdd": {
                "sourceId": source, "sourceKind": "TORRENT",
                "proof": "BY_PIECE_HASHES", "start": "SEEDS", "bytesLeft": 0,
            },
            "trackersAdded": null,
            "trackersLeftOut": null,
            "refusal": null,
        })
    );
    let listed = data(rig.execute("{ torrents { items { id } } }").await);
    assert_eq!(
        listed["torrents"]["items"],
        serde_json::json!([{ "id": source }])
    );
}

// One made from a finished Usenet job says so and names the job, on the add,
// on the torrent and beside the items asked for, until the job is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_seed_of_a_usenet_job_names_the_job() {
    use weaver_server_core::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
    use weaver_server_core::persistence::sql_runtime::{SqlArg, SqlRuntime};
    const JOB: u64 = 900;
    let rig = rig().await;
    let settings = TorrentConfig {
        cross_seed_usenet_jobs: true,
        ..torrents_on()
    };
    let rig = restarted(rig, settings).await;
    let files = tempfile::TempDir::new().unwrap();
    std::fs::write(files.path().join("tool.iso"), vec![0; LENGTH]).unwrap();
    rig.harness
        .insert_history_row(&weaver_server_core::JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: weaver_server_core::Protocol::Nzb,
            job_id: JOB,
            job_hash: None,
            name: "tool".to_owned(),
            status: weaver_server_core::jobs::model::HistoryStatus::Complete,
            failure_cause: None,
            error_message: None,
            total_bytes: LENGTH as u64,
            downloaded_bytes: LENGTH as u64,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: None,
            output_dir: Some(files.path().display().to_string()),
            nzb_path: None,
            created_at: 1,
            completed_at: 2,
            metadata: Default::default(),
            server_attribution: None,
            archived_at: None,
        });
    let db = rig.harness.db.clone();
    for sql in [
        "INSERT INTO cross_seed_usenet_jobs (job_id, total_length) VALUES ({}, {})",
        "INSERT INTO cross_seed_usenet_files (job_id, length, file_index, rel_path) \
         VALUES ({}, {}, 0, 'tool.iso')",
    ] {
        let args = [SqlArg::I64(JOB as i64), SqlArg::I64(LENGTH as i64)];
        SqlRuntime::execute(db.datastore().write_exec(), sql, &args)
            .await
            .unwrap();
    }

    let result = data(rig.execute(&cross_seed(&renamed(), "")).await);
    let added = &result["submitCrossSeed"]["added"];
    assert_eq!(
        ["sourceId", "sourceKind", "proof", "start"].map(|field| &added[field]),
        [
            &Value::from(JOB),
            &"USENET".into(),
            &"BY_FULL_CHECK".into(),
            &"CHECKS".into()
        ],
        "{result}"
    );
    let id = added["id"].as_u64().unwrap();
    let key = SnatchKey {
        origin: CrossSeedOrigin::Feed,
        origin_id: 5,
        guid_hash: [1; 32],
    };
    db.begin_snatch(key, 1).unwrap();
    db.keep_snatch(key, b"d4:infodee", 1).unwrap();
    SqlRuntime::execute(
        db.datastore().write_exec(),
        "UPDATE cross_seed_snatches SET made_job_id = {}",
        &[SqlArg::I64(id as i64)],
    )
    .await
    .unwrap();
    let read = async || {
        let read = data(
            rig.execute(&format!(
                "{{ torrent(id: {id}) {{ crossSeedOf crossSeedUsenetJobId crossSeedSourceKind }} \
                 crossSeedSnatches {{ items {{ madeJobId sourceKind sourceJobId }} }} }}"
            ))
            .await,
        );
        (
            read["torrent"].clone(),
            read["crossSeedSnatches"]["items"][0].clone(),
        )
    };
    let said = |job: Value| {
        (
            serde_json::json!({
                "crossSeedOf": null,
                "crossSeedUsenetJobId": job,
                "crossSeedSourceKind": "USENET",
            }),
            serde_json::json!({
                "madeJobId": id,
                "sourceKind": "USENET",
                "sourceJobId": job,
            }),
        )
    };
    assert_eq!(read().await, said(JOB.into()));
    db.delete_job_history(JOB).unwrap();
    assert_eq!(read().await, said(Value::Null));
}

// The torrent of `metainfo`, naming a tracker.
fn tracked_metainfo(metainfo: &str, tracker: &str) -> String {
    let base64 = base64::engine::general_purpose::STANDARD;
    let bare = base64.decode(metainfo).unwrap();
    let mut out = b"d".to_vec();
    bstr(&mut out, b"announce");
    bstr(&mut out, tracker.as_bytes());
    out.extend_from_slice(&bare[1..]);
    base64.encode(out)
}

// The torrent is here with no tracker, and the one submitted names one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_here_gains_the_trackers_of_one_submitted() {
    let rig = restarted(rig().await, torrents_on()).await;
    let bare = metainfo("held.mkv", LENGTH, false);
    let held = add(&rig, &bare).await;
    let tracked = tracked_metainfo(&bare, "http://127.0.0.1:9/announce");
    let answer = data(rig.execute(&cross_seed(&tracked, "")).await);
    assert_eq!(
        answer["submitCrossSeed"],
        serde_json::json!({
            "added": null,
            "wouldAdd": null,
            "trackersAdded": { "id": held, "count": 1, "leftOut": 0 },
            "trackersLeftOut": null,
            "refusal": null,
        })
    );
    // One of a network it is not on is left out, and said to be.
    let hidden = tracked_metainfo(&bare, "http://tracker.i2p/announce");
    let answer = data(rig.execute(&cross_seed(&hidden, "")).await);
    assert_eq!(
        answer["submitCrossSeed"],
        serde_json::json!({
            "added": null,
            "wouldAdd": null,
            "trackersAdded": null,
            "trackersLeftOut": { "id": held, "leftOut": 1 },
            "refusal": null,
        })
    );
    // It has them all now.
    let again = data(rig.execute(&cross_seed(&tracked, "")).await);
    assert_eq!(again["submitCrossSeed"]["trackersAdded"], Value::Null);
    assert_eq!(again["submitCrossSeed"]["refusal"]["code"], "ALREADY_HELD");
}

// The same key scope as `submitTorrent`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_key_adds_no_cross_seed() {
    let rig = restarted(rig().await, torrents_on()).await;
    for query in [
        cross_seed(&renamed(), ""),
        submit(&metainfo("one.mkv", LENGTH, false), ""),
    ] {
        let refused = rig.execute_as_key(&query, CallerScope::Read).await;
        assert_eq!(code(&refused).as_deref(), Some("FORBIDDEN"));
    }
    let allowed = rig
        .execute_as_key(&cross_seed(&renamed(), ""), CallerScope::Control)
        .await;
    assert_eq!(
        data(allowed)["submitCrossSeed"]["refusal"]["code"],
        "NOTHING_ALIKE"
    );
}

// The match asked for goes before the one the settings hold, and a torrent
// matched only by its files' lengths is no match under a strict one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_seed_is_matched_as_asked_or_else_as_the_settings_say() {
    let (rig, source, _dir) = rig_with_a_seed(TorrentConfig {
        cross_seed_match: CrossSeedMatch::Strict,
        ..torrents_on()
    })
    .await;
    let strict = data(rig.execute(&cross_seed(&renamed(), "")).await);
    assert_eq!(
        strict["submitCrossSeed"]["refusal"],
        serde_json::json!({
            "code": "NO_MATCH", "reason": "FILE_UNMATCHED",
            "torrentId": source, "file": 0,
        })
    );
    let flexible = data(
        rig.execute(&cross_seed(&renamed(), "matchMode: FLEXIBLE"))
            .await,
    );
    assert_eq!(flexible["submitCrossSeed"]["added"]["sourceId"], source);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_seed_refused_answers_with_its_code() {
    let (rig, source, dir) = rig_with_a_seed(torrents_on()).await;
    let refused = |rig: &Rig, metainfo: String| {
        let schema = rig.harness.schema.clone();
        let request = Request::new(cross_seed(&metainfo, ""))
            .data(CallerScope::Local)
            .data(CallerIdentity::Local([7; 32]))
            .data(rig.torrents.clone());
        async move {
            let refusal = data(schema.execute(request).await)["submitCrossSeed"]["refusal"].clone();
            (
                refusal["code"].as_str().unwrap().to_owned(),
                refusal["reason"].as_str().unwrap().to_owned(),
                refusal["torrentId"].as_u64(),
            )
        }
    };
    let said = |code: &str, reason: &str, torrent| (code.to_owned(), reason.to_owned(), torrent);
    let not_one = base64::engine::general_purpose::STANDARD.encode("not a torrent");
    assert_eq!(
        refused(&rig, not_one).await,
        said("INVALID", "NOT_A_TORRENT", None)
    );
    assert_eq!(
        refused(&rig, metainfo("other.mkv", LENGTH + 1, false)).await,
        said("NOTHING_ALIKE", "NO_FILE_ALIKE", None)
    );
    // A file where the folder of cross-seeds goes.
    let folder = dir.parent().unwrap().join("cross-seed");
    std::fs::write(&folder, b"in the way").unwrap();
    assert_eq!(
        refused(&rig, renamed()).await,
        said("NOT_PLACED", "FOLDER_NOT_MADE", Some(source))
    );
    std::fs::remove_file(&folder).unwrap();

    // Not one piece checked since.
    rig.torrents.stop().await;
    rig.harness
        .db
        .set_torrent_seed_verified(JobId(source), &[0])
        .unwrap();
    let rig = restarted(rig, torrents_on()).await;
    assert_eq!(
        refused(&rig, renamed()).await,
        said("NOT_PROVEN", "SOURCE_UNCHECKED", Some(source))
    );

    let torrents_off = TorrentConfig {
        enabled: false,
        ..torrents_on()
    };
    let rig = restarted(rig, torrents_off).await;
    assert_eq!(
        refused(&rig, renamed()).await,
        said("TORRENTS_OFF", "TORRENTS_OFF", None)
    );
}

// With cross-seeding off, or in a build without it, one is refused whatever it
// is of, before it is read, and nothing is added.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_cross_seed_is_added_unless_cross_seeding_is_on() {
    adds_no_cross_seed(CrossSeedingState::Off, "CROSS_SEEDING_OFF").await;
    adds_no_cross_seed(CrossSeedingState::LeftOut, "NOT_IN_BUILD").await;
}

async fn adds_no_cross_seed(cross_seeding: CrossSeedingState, why: &str) {
    let without = TorrentConfig {
        cross_seeding,
        ..torrents_on()
    };
    let (rig, source, _dir) = rig_with_a_seed(without).await;
    for metainfo in [renamed(), "no base64!".to_owned()] {
        let answer = data(rig.execute(&cross_seed(&metainfo, "")).await);
        assert_eq!(
            answer["submitCrossSeed"],
            serde_json::json!({
                "added": null, "wouldAdd": null, "trackersAdded": null, "trackersLeftOut": null,
                "refusal": {
                    "code": why, "reason": why,
                    "torrentId": null, "file": null,
                },
            })
        );
    }
    let held = data(rig.execute("{ torrents { items { id } } }").await);
    assert_eq!(
        held["torrents"]["items"],
        serde_json::json!([{ "id": source }])
    );
}
