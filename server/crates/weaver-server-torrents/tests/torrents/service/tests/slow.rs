// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Slow torrents (libtorrent `dont_count_slow_torrents`): a running torrent
// whose download rate stays under the threshold for the whole timer takes
// no download slot, so the next queued one starts; as trackers hear it.
// No peer is named, so every torrent here downloads at zero.

use super::trackers::{Heard, heard_tracker, next_event, started_accepted};
use super::*;
use crate::settings::TorrentLimit;

const TIMER_MS: i64 = 60_000;

struct Slow {
    rig: Rig,
    clock: Arc<ManualClock>,
    queue: SchedulerHandle,
}

impl Slow {
    // A service on loopback where slow torrents take no slot, with
    // `max_active_downloads` slots.
    async fn new(max_active_downloads: TorrentLimit) -> Self {
        let clock = set_clock();
        let rig = rig(clock.clone());
        on_loopback(&rig.routes);
        let queue = queue();
        rig.service.publish_to(queue.clone());
        rig.service.open().await.unwrap();
        let mut settings = rig.service.settings();
        settings.torrent.max_active_downloads = max_active_downloads;
        settings.torrent.dont_count_slow_torrents = true;
        settings.torrent.slow_download_rate_kib = 2;
        settings.torrent.slow_inactive_secs = 60;
        rig.service.set_settings(settings).await;
        Self { rig, clock, queue }
    }

    fn service(&self) -> &TorrentService {
        &self.rig.service
    }

    // A torrent added paused, its tracker `url` when one is given, then
    // resumed unless `paused`.
    async fn add(&self, seed: u8, url: Option<&str>, forced: bool, paused: bool) -> JobId {
        let job_id = self
            .service()
            .add_opened(AddRequest {
                paused: true,
                forced,
                ..request(AddSource::Metainfo(plain(&format!("slow{seed}"), seed)))
            })
            .await
            .unwrap();
        if let Some(url) = url {
            tracked(self.service(), job_id, url).await;
        }
        if !paused {
            self.service().resume(job_id).await.unwrap();
        }
        job_id
    }

    // Once its session runs it, with no peer.
    async fn running(&self, job_id: JobId) {
        view_once(self.service(), job_id, |view| {
            view.state == TorrentState::Stalled
        })
        .await;
    }

    // A tick after the clock moved on `ms`.
    async fn tick_after(&self, ms: i64) {
        self.clock.shift_unix_ms(ms);
        self.service().tick().await;
    }

    async fn slow(&self, job_id: JobId) -> bool {
        self.service().inner.live.lock().await[&job_id].slow()
    }

    async fn queued(&self, job_id: JobId) -> bool {
        self.service().inner.live.lock().await[&job_id].queued
    }

    async fn rate_kib(&self, kib: u32) {
        let mut settings = self.service().settings();
        settings.torrent.slow_download_rate_kib = kib;
        self.service().set_settings(settings).await;
    }
}

// Every event a tracker has heard so far.
fn events_heard(announces: &mut tokio::sync::mpsc::UnboundedReceiver<Heard>) -> Vec<String> {
    let mut events = Vec::new();
    while let Ok(heard) = announces.try_recv() {
        events.extend(heard.event);
    }
    events
}

// A tracker on loopback that reads each announce and never answers it.
async fn silent_tracker() -> (String, tokio::sync::mpsc::UnboundedReceiver<Heard>) {
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let (heard, announces) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let heard = heard.clone();
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut buf = [0u8; 1024];
                while !request.array_windows::<4>().any(|end| end == b"\r\n\r\n") {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => request.extend_from_slice(&buf[..read]),
                    }
                }
                let request = String::from_utf8_lossy(&request);
                let path = request.split(' ').nth(1).unwrap();
                let (_, query) = path.split_once('?').unwrap();
                let _ = heard.send(Heard::of(query));
                // Held open, unanswered, until the client gives up.
                while !matches!(stream.read(&mut buf).await, Ok(0) | Err(_)) {}
            });
        }
    });
    (url, announces)
}

// One slot, the first torrent slow past the timer: the second torrent's
// `started` goes out and the first runs on, sending no `stopped`. Once
// the first reads at the threshold it counts again and the walk in queue
// order takes the second's turn: its tracker, which answered `started`,
// hears `stopped`. Slow again, the second starts again, its `started`
// reporting counters from zero under the same key and peer id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_torrent_takes_no_slot_as_its_trackers_hear_it() {
    let one = Slow::new(TorrentLimit::Count(std::num::NonZeroU32::MIN)).await;
    let (first_url, mut first) = heard_tracker(&[]).await;
    let (second_url, mut second) = heard_tracker(&[]).await;
    let a = one.add(1, Some(&first_url), false, false).await;
    let b = one.add(2, Some(&second_url), false, false).await;
    assert_eq!(
        next_event(&mut first).await.event.as_deref(),
        Some("started")
    );
    started_accepted(one.service(), a).await;
    one.running(a).await;
    assert!(one.queued(b).await);

    one.tick_after(0).await;
    one.tick_after(TIMER_MS - 1).await;
    assert!(!one.slow(a).await, "short of the whole timer");
    assert!(one.queued(b).await);
    assert!(!one.slow(b).await, "a queued torrent is never slow");
    one.tick_after(1).await;
    assert!(one.slow(a).await);
    assert!(!one.queued(a).await, "it runs on");
    assert!(!one.queued(b).await);
    let started = next_event(&mut second).await;
    assert_eq!(started.event.as_deref(), Some("started"));
    started_accepted(one.service(), b).await;
    assert!(
        events_heard(&mut first).is_empty(),
        "the slow torrent sends no stopped"
    );
    // Its time queued does not count toward its own timer.
    one.tick_after(0).await;
    assert!(!one.slow(b).await);

    // A reading at the threshold: the first counts again and, first in
    // the queue, keeps its turn; the second loses its own.
    one.rate_kib(0).await;
    one.tick_after(0).await;
    assert!(!one.slow(a).await);
    assert!(one.queued(b).await);
    assert!(!one.queued(a).await);
    let stopped = next_event(&mut second).await;
    assert_eq!(stopped.event.as_deref(), Some("stopped"));
    assert_eq!(stopped.identity(), started.identity());
    assert!(events_heard(&mut first).is_empty());

    // Slow again, the second's next run starts its counters from zero.
    one.rate_kib(2).await;
    one.tick_after(0).await;
    one.tick_after(TIMER_MS).await;
    assert!(one.slow(a).await);
    let again = next_event(&mut second).await;
    assert_eq!(again.event.as_deref(), Some("started"));
    assert_eq!((again.downloaded, again.uploaded), (0, 0));
    assert_eq!(again.left, started.left);
    assert_eq!(again.identity(), started.identity());
    assert!(events_heard(&mut first).is_empty());
    one.service().stop().await;
}

// The torrent that loses its turn to one that recovered sends no
// `stopped` to a tracker that never answered its `started`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_turn_lost_to_a_recovered_torrent_owes_no_stopped_unanswered() {
    let one = Slow::new(TorrentLimit::Count(std::num::NonZeroU32::MIN)).await;
    let (second_url, mut second) = silent_tracker().await;
    let a = one.add(1, None, false, false).await;
    let b = one.add(2, Some(&second_url), false, false).await;
    one.running(a).await;
    one.tick_after(0).await;
    one.tick_after(TIMER_MS).await;
    assert!(one.slow(a).await);
    assert_eq!(
        next_event(&mut second).await.event.as_deref(),
        Some("started")
    );

    one.rate_kib(0).await;
    one.tick_after(0).await;
    assert!(one.queued(b).await);
    view_once(one.service(), b, |view| view.state == TorrentState::Queued).await;
    assert!(events_heard(&mut second).is_empty(), "no stopped owed");
    one.service().stop().await;
}

// Its timer starts again at a reading at the threshold: slow only once a
// whole timer has passed under it since.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reading_at_the_threshold_starts_the_timer_again() {
    let one = Slow::new(TorrentLimit::Unlimited).await;
    let a = one.add(1, None, false, false).await;
    one.running(a).await;
    one.tick_after(0).await;
    one.tick_after(TIMER_MS / 2).await;
    one.rate_kib(0).await;
    one.tick_after(0).await;
    one.rate_kib(2).await;
    one.tick_after(0).await;
    one.tick_after(TIMER_MS - 1).await;
    assert!(!one.slow(a).await, "the timer started again at the touch");
    one.tick_after(1).await;
    assert!(one.slow(a).await);
    one.service().stop().await;
}

// Only a running torrent is marked: not a paused, forced, seeding or
// held one, nor a magnet fetching its metadata; and a hold clears a mark.
// With slow torrents counted, no torrent is marked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_running_torrent_is_marked_slow() {
    let one = Slow::new(TorrentLimit::Unlimited).await;
    let running = one.add(1, None, false, false).await;
    let paused = one.add(2, None, false, true).await;
    let forced = one.add(3, None, true, false).await;
    let seeding = one.add(4, None, false, false).await;
    one.service()
        .inner
        .live
        .lock()
        .await
        .get_mut(&seeding)
        .unwrap()
        .record
        .completed_at_ms = Some(EPOCH_MS);
    // Nothing listens there: the magnet fetches on and on.
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let magnet = fetching_from(one.service(), &"ab".repeat(20), port).await;
    one.running(running).await;
    one.running(forced).await;
    view_once(one.service(), magnet, |view| {
        view.state == TorrentState::FetchingMetadata
    })
    .await;

    one.tick_after(0).await;
    one.tick_after(TIMER_MS).await;
    assert!(one.slow(running).await);
    for job_id in [paused, forced, seeding, magnet] {
        assert!(!one.slow(job_id).await, "{job_id:?}");
    }

    let held = || {
        let mut holds = HoldSet::default();
        holds.hold(Hold::manual(HoldOwner::Class(crate::torrents::CLASS)));
        holds
    };
    one.queue.state().restore_holds(held());
    one.tick_after(0).await;
    assert!(!one.slow(running).await, "a hold clears the mark");
    one.tick_after(TIMER_MS).await;
    assert!(!one.slow(running).await);

    one.queue.state().restore_holds(HoldSet::default());
    let mut settings = one.service().settings();
    settings.torrent.dont_count_slow_torrents = false;
    one.service().set_settings(settings).await;
    one.tick_after(0).await;
    one.tick_after(TIMER_MS).await;
    assert!(!one.slow(running).await, "counted, none is marked");
    one.service().stop().await;
}
