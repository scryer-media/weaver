// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Cross-seeds that lack nothing, with every piece asked to be checked first:
// each seeds what the check found, and nothing on the proof alone.

use std::sync::atomic::AtomicUsize;

use weaver_server_torrents::torrents::service::cross_seed::CrossSeedStart;

use super::partial::{Spoiled, stamped, store_of};
use super::*;
use crate::torrents::model::KeptIntent;

async fn checking() -> Held {
    Held::with(|settings| settings.torrent.cross_seed_full_check = true).await
}

// It is no seed until its check ends. Then its tracker hears it start, whole,
// with nothing moved, and never that it completed. No byte is written, with
// links and with none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_match_is_checked_whole_and_then_seeds() {
    for (links, link) in [
        (HARD_LINKS, LinkKind::HardLinked),
        (NO_LINKS, LinkKind::InPlace),
    ] {
        let held = checking().await;
        let service = &held.rig.service;
        let before = held.stamps();
        let (url, mut heard) = hearing_tracker().await;
        service.publish_to(queue());
        let [a, b] = content();
        let candidate = renamed(&a, &b, false, None);
        let added = service
            .cross_seed_by(candidate, Mode::default(), Arc::new(links))
            .await
            .unwrap();
        let job_id = added.job_id;
        assert_eq!((added.start, added.link), (CrossSeedStart::Checks, link));
        let stored = held.rig.db.get_torrent(job_id).unwrap().unwrap();
        assert!(!stored.seed_mode);
        assert_eq!(stored.cross_seed.unwrap().linked_files, None);
        assert!(store_of(service, job_id).await.policy() == WritePolicy::Linked);

        let view = view_once(service, job_id, |view| {
            view.state == TorrentState::Seeding && view.have_bytes == 100_000
        })
        .await;
        assert_eq!((view.downloaded_bytes, view.uploaded_bytes), (0, 0));
        assert_eq!(
            held.rig.db.get_torrent(job_id).unwrap().unwrap().kept,
            KeptIntent::Intent(TorrentIntent::Resumed)
        );
        tracked(service, job_id, &url).await;
        let started = heard_past(&mut heard, 0).await;
        assert_eq!(
            (
                event(&started),
                ["uploaded", "downloaded", "left"].map(|name| said(&started, name))
            ),
            (Told::Started, [Some("0"); 3]),
            "{started}"
        );
        announces_answered(service, job_id).await;
        service.stop().await;
        assert_eq!(events(&heard), [Told::Started, Told::Stopped]);
        assert_eq!(held.stamps(), before);
    }
}

// A file changed after it was proven never seeds: the check finds the piece,
// and the torrent stops for it, with nothing written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_match_the_check_finds_changed_never_seeds() {
    let held = checking().await;
    let service = &held.rig.service;
    let (url, heard) = hearing_tracker().await;
    let spoiled = Spoiled {
        left: AtomicUsize::new(2),
    };
    let [a, b] = content();
    let added = service
        .cross_seed_by(
            renamed(&a, &b, false, None),
            Mode::default(),
            Arc::new(spoiled),
        )
        .await
        .unwrap();
    assert_eq!(added.start, CrossSeedStart::Checks);
    tracked(service, added.job_id, &url).await;
    let view = view_once(service, added.job_id, |view| {
        view.stated == Some(Stated::Linked(LinkedFault::Changed { piece: 2 }))
    })
    .await;
    assert_eq!(view.state, TorrentState::Stopped);
    let changed = stamped(&held.dir.join("a.bin"));
    assert_eq!(changed.0[0], 0xff);
    service.stop().await;
    assert_eq!(stamped(&held.dir.join("a.bin")), changed);
    assert!(heard.borrow().is_empty());
}
