// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::torrents::metrics::LedgerTotals;

const MOVED: LedgerTotals = LedgerTotals {
    downloaded_bytes: 300_000_000,
    uploaded_bytes: 6_000,
    seeding_seconds: 120,
};

// A service whose route is down, so only the test moves a ledger.
async fn still() -> Rig {
    let rig = rig(set_clock());
    rig.routes.set_down(Some("down"));
    rig.service.open().await.unwrap();
    rig
}

async fn added(rig: &Rig, name: &str, seed: u8) -> JobId {
    rig.service
        .add_opened(request(AddSource::Metainfo(plain(name, seed))))
        .await
        .unwrap()
}

async fn moves(rig: &Rig, job_id: JobId) {
    let mut live = rig.service.inner.live.lock().await;
    let counters = &mut live.get_mut(&job_id).unwrap().counters;
    counters.downloaded_bytes = MOVED.downloaded_bytes;
    counters.uploaded_bytes = MOVED.uploaded_bytes;
    counters.finished_duration_s = MOVED.seeding_seconds;
}

// A publish that has read the torrents as they are now and waits to put
// them until `open` is told.
async fn held_publish(rig: &Rig) -> (tokio::task::JoinHandle<()>, std::sync::mpsc::Sender<()>) {
    let (reached, has_read) = tokio::sync::oneshot::channel();
    let (open, gate) = std::sync::mpsc::channel::<()>();
    *locked(&rig.service.inner.holds.seams.publish_read_meets) = Some(Box::new(move || {
        let _ = reached.send(());
        let _ = gate.recv();
    }));
    let service = rig.service.clone();
    let publish = tokio::spawn(async move { service.publish().await });
    has_read.await.unwrap();
    (publish, open)
}

fn published(rig: &Rig) -> Vec<JobId> {
    let metrics = rig.service.metrics();
    let torrents = &metrics.published.torrents;
    torrents.iter().map(|torrent| torrent.job_id).collect()
}

// A torrent that moved and left since the last reading is read once more,
// with the ledger it ended with, and never again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_gone_between_readings_is_read_once_more() {
    let rig = still().await;
    let job_id = added(&rig, "gone", 1).await;
    rig.service.publish().await;
    let read = rig.service.take_usage();
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].now, LedgerTotals::default());

    moves(&rig, job_id).await;
    rig.service.remove(job_id, true).await.unwrap();
    let read = rig.service.take_usage();
    assert_eq!(read.len(), 1, "{read:?}");
    assert_eq!(read[0].job_id, job_id);
    assert_eq!(read[0].start, LedgerTotals::default());
    assert_eq!(read[0].now, MOVED);

    assert!(rig.service.take_usage().is_empty());
    rig.service.publish().await;
    assert!(rig.service.take_usage().is_empty());
    rig.service.stop().await;
}

// A publish that read the torrents before one left, landing after it went,
// does not bring it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_publish_does_not_bring_back_a_torrent_that_left() {
    let rig = still().await;
    let job_id = added(&rig, "gone", 1).await;
    moves(&rig, job_id).await;
    let (older, open) = held_publish(&rig).await;
    rig.service.remove(job_id, true).await.unwrap();
    rig.service.publish().await;
    let read = rig.service.take_usage();
    assert_eq!(read.len(), 1, "{read:?}");
    assert_eq!(read[0].now, MOVED);

    open.send(()).unwrap();
    older.await.unwrap();
    assert!(published(&rig).is_empty());
    assert!(rig.service.take_usage().is_empty());
    rig.service.stop().await;
}

// A publish that read the torrents before one was added, landing after the
// one that holds it, does not take it away.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_publish_does_not_take_away_a_torrent_added_since() {
    let rig = still().await;
    let (older, open) = held_publish(&rig).await;
    let job_id = added(&rig, "new", 1).await;
    moves(&rig, job_id).await;
    rig.service.publish().await;
    open.send(()).unwrap();
    older.await.unwrap();
    assert_eq!(published(&rig), [job_id]);
    let read = rig.service.take_usage();
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].now, MOVED);
    rig.service.stop().await;
}
