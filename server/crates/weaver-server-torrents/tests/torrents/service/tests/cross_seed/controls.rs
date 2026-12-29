// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What the operator holds a cross-seed to: a dry run, which decides all and
// changes nothing, and what is told of one that was made and one that failed.

use weaver_server_torrents::torrents::service::cross_seed::CrossSeedStart;

use super::*;
use crate::post_processing::events::{
    EventContext, PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries,
};
use crate::post_processing::model::QueueEvent;
use crate::torrents::exclusions::{CrossSeedExclusions, Exclusions};
use weaver_server_composition::tags::TagsQueries;

async fn dry() -> Held {
    let held = Held::with(|settings| settings.torrent.cross_seed_dry_run = true).await;
    held.rig
        .db
        .enable_queue_scripts_for_test(held.rig.dir.path());
    held
}

async fn raised(held: &Held, event: QueueEvent) -> Vec<EventContext> {
    held.rig.db.admitted_so_far().await;
    held.rig.db.queued_script_events(event)
}

// Every file and folder under `dir`, in order, with what it holds.
fn tree(dir: &Path) -> Vec<(PathBuf, Option<Vec<u8>>)> {
    let mut found = Vec::new();
    let mut left = vec![dir.to_path_buf()];
    while let Some(at) = left.pop() {
        for entry in std::fs::read_dir(&at).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                left.push(path.clone());
                found.push((path, None));
            } else {
                let content = std::fs::read(&path).unwrap();
                found.push((path, Some(content)));
            }
        }
    }
    found.sort();
    found
}

// In a dry run a torrent proven to be the files held is said to be one that
// would be added, and what it would do; no file, folder or row is made, its
// tracker hears nothing, and nothing is told of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dry_run_decides_and_makes_nothing() {
    let held = dry().await;
    let service = &held.rig.service;
    let downloads = held.dir.parent().unwrap().to_path_buf();
    let before = tree(&downloads);
    let (url, heard) = hearing_tracker().await;
    let [a, b] = content();
    let candidate = renamed(&a, &b, false, Some(&url));
    for asker in [CrossSeedAsker::OPERATOR, CrossSeedAsker::feed(1)] {
        let came = asked_for(service, candidate.clone(), asker).await;
        let Ok(CrossSeedOutcome::WouldAdd(would)) = came else {
            panic!("it would be added: {came:?}");
        };
        assert_eq!(
            (would.source_kind, would.source, would.start),
            (
                CrossSeedSourceKind::Torrent,
                held.source,
                CrossSeedStart::Seeds
            )
        );
    }
    // What is refused is refused as it would be.
    let mut other = a.clone();
    other.fill(1);
    let refused = asked_for(
        service,
        renamed(&other, &b, false, None),
        CrossSeedAsker::OPERATOR,
    );
    assert!(matches!(
        refused.await,
        Err(CrossSeedRefusal::NotProven { .. })
    ),);
    assert_eq!(tree(&downloads), before);
    held.assert_nothing_added().await;
    assert_eq!(raised(&held, QueueEvent::CrossSeedAdded).await.len(), 0);
    service.stop().await;
    assert!(heard.borrow().is_empty());
}

// A torrent held gains no tracker in a dry run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dry_run_gives_a_torrent_held_no_tracker() {
    let held = dry().await;
    let service = &held.rig.service;
    let asked = announcing(&held_metainfo(), "http://new.invalid/announce");
    assert_eq!(
        asked_for(service, asked, CrossSeedAsker::OPERATOR).await,
        Err(CrossSeedRefusal::AlreadyHeld(held.source))
    );
    assert_eq!(listed(service, held.source).await, []);
    held.assert_nothing_added().await;
    service.stop().await;
}

// One made is told of once, by the torrent it is, beside what is told of any
// torrent added. One that fails is told of by what it was to be, with no job.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_made_or_failed_is_told_of_once() {
    let held = Held::new().await;
    held.rig
        .db
        .enable_queue_scripts_for_test(held.rig.dir.path());
    let service = &held.rig.service;
    let [a, b] = content();
    let secret = "http://files.invalid/5ecre7/announce";
    let mut other = a.clone();
    other.fill(1);
    let not_it = renamed(&other, &b, false, Some(secret));
    let refused = asked_for(service, not_it.clone(), CrossSeedAsker::OPERATOR).await;
    assert!(matches!(refused, Err(CrossSeedRefusal::NotProven { .. })));
    // What a feed asks for is told of where its row is written.
    let again = asked_for(service, not_it.clone(), CrossSeedAsker::feed(1)).await;
    assert_eq!(again, refused);
    // What matches nothing here is no cross-seed that failed.
    let alike = metainfo("New", &[("new.bin", &bytes(9_000, 3))], PIECE, false);
    assert!(
        asked_for(service, alike, CrossSeedAsker::OPERATOR)
            .await
            .is_err()
    );
    let failed = raised(&held, QueueEvent::CrossSeedFailed).await;
    let [failed] = &failed[..] else {
        panic!("one failed: {failed:?}");
    };
    assert_eq!(failed.job_id, None);
    let said = |context: &EventContext, name: &str| context.env.get(name).cloned();
    let source = held.source.0.to_string();
    let expected = |origin: &str, outcome: &str| {
        [&*source, "torrent", origin, outcome].map(|value| Some(value.to_owned()))
    };
    let vars = [
        "WEAVER_CROSS_SEED_SOURCE_ID",
        "WEAVER_CROSS_SEED_SOURCE_KIND",
        "WEAVER_CROSS_SEED_ORIGIN",
        "WEAVER_CROSS_SEED_OUTCOME",
    ];
    assert_eq!(
        vars.map(|name| said(failed, name)),
        expected("operator", "not_proven")
    );

    let added = asked_for(
        service,
        renamed(&a, &b, false, Some(secret)),
        CrossSeedAsker::feed(1),
    );
    let Ok(CrossSeedOutcome::Added(added)) = added.await else {
        panic!("it is added");
    };
    let told = raised(&held, QueueEvent::CrossSeedAdded).await;
    let [told] = &told[..] else {
        panic!("one was added: {told:?}");
    };
    assert_eq!(told.job_id, Some(added.job_id.0));
    assert_eq!(vars.map(|name| said(told, name)), expected("feed", "added"));
    assert_eq!(raised(&held, QueueEvent::CrossSeedFailed).await.len(), 1);
    for context in [failed, told] {
        let whole = format!("{context:?}");
        assert!(
            !whole.contains("5ecre7") && !whole.contains("announce\""),
            "{whole}"
        );
    }
    service.stop().await;
}

// A torrent with a tag left out is no source, whatever is asked of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_left_out_is_no_source() {
    let held = Held::new().await;
    let db = &held.rig.db;
    db.tag_new_job(held.source, ["keep"]).unwrap();
    let out = Exclusions {
        tags: ["keep".to_owned()].into(),
        ..Exclusions::default()
    };
    assert_eq!(db.set_cross_seed_exclusions(out).unwrap(), Ok(()));
    let [a, b] = content();
    let refused = held.refused(renamed(&a, &b, false, None), HARD_LINKS).await;
    assert!(
        matches!(refused, CrossSeedRefusal::NothingAlike { .. }),
        "{refused:?}"
    );
    held.assert_nothing_added().await;
    held.rig.service.stop().await;
}

// With cross-seeding off, or in a build without it, none is made for any asker
// and no failure is told of: nothing of the torrent was looked at.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn none_is_made_for_any_asker_unless_cross_seeding_is_on() {
    use crate::settings::model::{CrossSeedingRefusal, CrossSeedingState};

    makes_none(CrossSeedingState::Off, CrossSeedingRefusal::Off).await;
    makes_none(CrossSeedingState::LeftOut, CrossSeedingRefusal::LeftOut).await;
}

async fn makes_none(
    state: crate::settings::model::CrossSeedingState,
    why: crate::settings::model::CrossSeedingRefusal,
) {
    let held = Held::with(|settings| settings.torrent.cross_seeding = state).await;
    held.rig
        .db
        .enable_queue_scripts_for_test(held.rig.dir.path());
    let downloads = held.dir.parent().unwrap().to_path_buf();
    let before = tree(&downloads);
    let [a, b] = content();
    let candidate = renamed(&a, &b, false, None);
    for asker in [
        CrossSeedAsker::OPERATOR,
        CrossSeedAsker::feed(1),
        CrossSeedAsker::ANNOUNCE,
    ] {
        let came = asked_for(&held.rig.service, candidate.clone(), asker).await;
        match came {
            Err(CrossSeedRefusal::NoCrossSeeding(refused)) => assert_eq!(refused, why),
            other => panic!("{asker:?}: {other:?}"),
        }
    }
    held.assert_nothing_added().await;
    assert_eq!(tree(&downloads), before);
    assert!(raised(&held, QueueEvent::CrossSeedFailed).await.is_empty());
    held.rig.service.stop().await;
}
