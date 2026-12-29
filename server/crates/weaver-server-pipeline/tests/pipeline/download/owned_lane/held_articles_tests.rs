// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The count of articles a job's download lanes hold. Each test leaves the
// lane's events where the lane put them while it reads the count: the count
// is the lanes' own, and must move with nothing draining the pipeline's side.

use super::*;
use crate::jobs::handle::SharedPipelineState;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use weaver_server_pipeline::settings::PerJobSeries;

const JOB: JobId = JobId(42);

// "hello", yEnc encoded, as one whole article.
const DECODED_BODY: &[u8] = b"222 0 body\r\n=ybegin line=128 size=5 name=a.bin\r\n\
\x92\x8f\x96\x96\x99\r\n=yend size=5 crc32=3610a686\r\n.\r\n";
const ABSENT: &[u8] = b"430 absent\r\n";

fn held(state: &SharedPipelineState) -> Vec<(JobId, u64)> {
    state.lane_held_articles(PerJobSeries::Active)
}

async fn until(mut reached: impl FnMut() -> bool) {
    while !reached() {
        tokio::task::yield_now().await;
    }
}

// A lease of the job's articles as dispatch cuts it, carrying the counters of
// the job's queue row.
fn counted_lease(
    state: &SharedPipelineState,
    segments: std::ops::Range<u32>,
) -> DownloadBatchLease {
    let counters = state
        .queue
        .read(|inner| Arc::clone(&inner.jobs[0].counters));
    let works = segments
        .map(|segment| DownloadWork {
            counters: Some(Arc::clone(&counters)),
            ..tail_work(segment, 0)
        })
        .collect();
    test_lease(JOB, 0, weaver_nntp::ServerSet::EMPTY, works)
}

fn pause(state: &SharedPipelineState) {
    state.queue.write(|inner| {
        inner.jobs[0].intents.paused = Some(true);
        crate::pipeline::queue::Change::changed(())
    });
}

fn client(port: u16) -> Arc<weaver_nntp::NntpClient> {
    Arc::new(weaver_nntp::NntpClient::new(
        weaver_nntp::client::NntpClientConfig::single(
            weaver_nntp::ServerConfig {
                host: "127.0.0.1".into(),
                port,
                tls: false,
                ..Default::default()
            },
            1,
        ),
    ))
}

// A server without pipelining that reports each BODY on `asked` and answers
// it with the next reply sent on `replies`.
struct GatedServer {
    port: u16,
    asked: mpsc::Receiver<()>,
    replies: mpsc::Sender<&'static [u8]>,
}

async fn gated_server() -> GatedServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (asked_tx, asked) = mpsc::channel(16);
    let (replies, mut reply_rx) = mpsc::channel::<&'static [u8]>(16);
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (read, mut write) = socket.into_split();
        write.write_all(b"200 ready\r\n").await.unwrap();
        let mut lines = BufReader::new(read).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let reply: &[u8] = if line == "CAPABILITIES" {
                b"101 capabilities\r\nVERSION 2\r\nREADER\r\n.\r\n"
            } else if line.starts_with("GROUP ") {
                b"211 1 1 1 alt.binaries.test\r\n"
            } else if line.starts_with("BODY ") {
                if asked_tx.send(()).await.is_err() {
                    break;
                }
                let Some(reply) = reply_rx.recv().await else {
                    break;
                };
                reply
            } else {
                b"500 unsupported\r\n"
            };
            if write.write_all(reply).await.is_err() {
                break;
            }
        }
    });
    GatedServer {
        port,
        asked,
        replies,
    }
}

// The pipeline's ends of the channels a lane reports on.
struct PipelineSide {
    events: mpsc::Receiver<OwnedDownloadLaneEvent>,
    refills: mpsc::Receiver<DownloadLaneRefillRequest>,
    // Kept open, so the lane's park has somewhere to go.
    _parks: mpsc::Receiver<DownloadLaneParked>,
}

fn lane_run(
    state: &SharedPipelineState,
    port: u16,
    articles: u32,
    event_room: usize,
) -> (
    OwnedLaneRun,
    mpsc::Sender<OwnedDownloadLaneEvent>,
    PipelineSide,
) {
    let (event_tx, events) = mpsc::channel(event_room);
    let (refill_tx, refills) = mpsc::channel(16);
    let (parked_tx, parks) = mpsc::channel(16);
    let run = OwnedLaneRun {
        nntp: client(port),
        state: state.clone(),
        event_tx: event_tx.clone(),
        refill_tx,
        parked_tx,
        initial_lease: counted_lease(state, 0..articles),
    };
    let side = PipelineSide {
        events,
        refills,
        _parks: parks,
    };
    (run, event_tx, side)
}

fn on_a_lane_thread(run: OwnedLaneRun) -> tokio::task::JoinHandle<()> {
    tokio::task::spawn_blocking(move || {
        run_owned_blocking_download_lane(&mut None, run);
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_articles_reach_zero_once_every_result_is_sent_and_none_is_taken() {
    let state = test_admitted_state(JOB);
    let mut server = gated_server().await;
    let (run, event_tx, mut side) = lane_run(&state, server.port, 2, 16);
    drop(event_tx);
    assert_eq!(held(&state), []);
    let lane = on_a_lane_thread(run);

    server.asked.recv().await.expect("the first BODY");
    assert_eq!(held(&state), [(JOB, 2)], "one on the wire, one in hand");
    server.replies.send(DECODED_BODY).await.unwrap();
    server.asked.recv().await.expect("the second BODY");
    assert_eq!(held(&state), [(JOB, 1)], "the first result was sent");
    server.replies.send(ABSENT).await.unwrap();
    until(|| held(&state).is_empty()).await;

    assert_eq!(side.events.len(), 2, "both results still wait to be taken");
    let mut results = Vec::new();
    while let Ok(event) = side.events.try_recv() {
        let OwnedDownloadLaneEvent::BatchComplete { results: sent, .. } = event else {
            panic!("the lane was dialled and its lease is current");
        };
        results.extend(sent);
    }
    assert!(matches!(results[0].data, Ok(DownloadPayload::Decoded(_))));
    assert!(matches!(results[1].data, Err(DownloadError::Fetch(_))));
    // Closing the pipeline's side parks the lane.
    drop(side);
    lane.await.unwrap();
    assert_eq!(held(&state), []);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_articles_reach_zero_once_unfetched_ones_are_handed_back() {
    let state = test_admitted_state(JOB);
    let mut server = gated_server().await;
    let (run, event_tx, mut side) = lane_run(&state, server.port, 3, 16);
    drop(event_tx);
    let lane = on_a_lane_thread(run);

    server.asked.recv().await.expect("the first BODY");
    assert_eq!(held(&state), [(JOB, 3)]);
    let refill = side.refills.recv().await.expect("the lane asks ahead");
    pause(&state);
    server.replies.send(ABSENT).await.unwrap();
    until(|| held(&state).is_empty()).await;
    assert_eq!(side.events.len(), 2, "one result, then the unasked tail");

    // The refill granted before the pause goes straight back. The lane then
    // waits for the pipeline to acknowledge it, holding nothing.
    assert!(
        refill
            .response_tx
            .send(DownloadLaneRefillResponse {
                lease: Some(counted_lease(&state, 3..4)),
                park_reason: LaneParkReason::NoWork,
                idle_since: None,
            })
            .is_ok()
    );
    until(|| side.events.len() == 3 && held(&state).is_empty()).await;
    assert!(!lane.is_finished(), "the acknowledgement is still owed");

    let mut returned = Vec::new();
    while let Ok(event) = side.events.try_recv() {
        let OwnedDownloadLaneEvent::BatchComplete {
            unrequested_works, ..
        } = event
        else {
            panic!("the lane was dialled on a current lease");
        };
        returned.extend(
            unrequested_works
                .into_iter()
                .map(|work| work.segment_id.segment_number),
        );
    }
    assert_eq!(returned, [1, 2, 3]);
    drop(side);
    lane.await.unwrap();
    assert_eq!(held(&state), []);
}

// A lease sent back whole is held until it is on the channel: with no room
// there the articles stay counted, and making room is what lets them go.
async fn held_until_the_lease_is_sent_back(
    state: SharedPipelineState,
    port: u16,
) -> OwnedDownloadLaneEvent {
    let (run, event_tx, mut side) = lane_run(&state, port, 2, 1);
    event_tx
        .send(OwnedDownloadLaneEvent::BatchComplete {
            lane_id: 7,
            results: Vec::new(),
            unrequested_works: Vec::new(),
            stats: weaver_nntp::blocking::BlockingLaneStats::default(),
            ack: None,
        })
        .await
        .unwrap();
    let lane = on_a_lane_thread(run);
    until(|| held(&state) == [(JOB, 2)]).await;
    side.events
        .recv()
        .await
        .expect("the event filling the channel");
    lane.await.unwrap();
    assert_eq!(held(&state), []);
    side.events.recv().await.expect("the lease")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_obsolete_lease_is_held_until_it_is_sent_back() {
    let state = test_admitted_state(JOB);
    pause(&state);
    let event = held_until_the_lease_is_sent_back(state, 1).await;
    assert!(matches!(
        event,
        OwnedDownloadLaneEvent::LeaseObsolete { lease } if lease.works.len() == 2
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lease_whose_dial_failed_is_held_until_it_is_sent_back() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let event = held_until_the_lease_is_sent_back(test_admitted_state(JOB), port).await;
    assert!(matches!(
        event,
        OwnedDownloadLaneEvent::AcquireFailed { lease, .. } if lease.works.len() == 2
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lane_that_exits_holding_articles_leaves_none_counted() {
    let state = test_admitted_state(JOB);
    let mut server = gated_server().await;
    let (run, event_tx, side) = lane_run(&state, server.port, 3, 16);
    drop(event_tx);
    let lane = on_a_lane_thread(run);

    server.asked.recv().await.expect("the first BODY");
    assert_eq!(held(&state), [(JOB, 3)]);
    // The pipeline is gone: nothing the lane sends can be delivered.
    drop(side);
    server.replies.send(ABSENT).await.unwrap();
    lane.await.unwrap();
    assert_eq!(held(&state), []);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lane_that_panics_holding_articles_leaves_none_counted() {
    let state = test_admitted_state(JOB);
    pause(&state);
    let (run, _event_tx, _side) = lane_run(&state, 1, 2, 16);
    // A lane's blocking send panics on a runtime thread, and the lease the
    // lane is sending back is still counted there.
    let lane = tokio::spawn(async move {
        run_owned_blocking_download_lane(&mut None, run);
    });
    assert!(lane.await.unwrap_err().is_panic());
    assert_eq!(held(&state), []);
}
