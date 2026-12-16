// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Lanes must not idle while a job still has work they could serve.
//
// An established connection asking for its next articles is the cheapest
// fetch a link has. Nothing about the articles a lane was carrying before may
// refuse it work the scheduler still holds for its server: not a priority
// boundary, not another server's failures, not the class the lane happens to
// be booked under.

use std::sync::{Arc, atomic::Ordering};
use std::time::{Duration, Instant};
use weaver_nntp::client::{NntpClient, NntpClientConfig};
use weaver_server_composition::{JobId, SchedulerBlockClause};
use weaver_server_disk::operations::disk::volume::Volume;
use weaver_server_pipeline::pipeline::tests::{
    dispatch_fixture::{
        DispatchFixture,
        sequential_refill::{SequentialRefill, volume_lease_room},
        volume_budget::volume_lease_limit,
    },
    segmented_job_spec,
};

fn queued(pipeline: &DispatchFixture, id: JobId) -> usize {
    pipeline
        .job(id)
        .articles
        .active()
        .unwrap()
        .download_queue
        .len()
}

// The park this whole change exists to remove: the queue head is one volume
// on from the lane's batch, so the old equality rule refused the refill and
// the connection went idle with the rest of the job still queued.
#[tokio::test]
async fn lane_refill_crosses_a_priority_boundary_instead_of_parking() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let job_id = JobId(41001);
    pipeline
        .add_files(job_id, "Volume Boundary Refill", "volume-boundary", 8)
        .await;

    pipeline.split_queue_priorities(job_id, 10, 11);
    let queued_before = queued(&pipeline, job_id);
    let parked_before = pipeline
        .metrics()
        .download_lane_refill_parked_total
        .load(Ordering::Relaxed);

    let response_rx = pipeline.ask_sequential_refill(0);

    let response = response_rx.answer().await;
    let lease = response
        .lease
        .expect("a refill must take the queue head across a priority boundary");
    assert!(!lease.works().is_empty());
    assert!(
        lease.works().iter().all(|work| work.priority == 11),
        "the lease is filled from the head, not from the lane's old priority"
    );
    assert_eq!(
        pipeline
            .metrics()
            .download_lane_refill_parked_total
            .load(Ordering::Relaxed),
        parked_before,
        "a lane must never park while the job has work it can serve"
    );
    assert!(queued(&pipeline, job_id) < queued_before);
}

// Work another server failed is still this lane's to fetch, and the lease it
// comes back in says so in two separate places: the failure ledger sees only
// the job's retention exclusions, while the lane's dial is pinned to the one
// server the handout was cut for.
#[tokio::test]
async fn lane_refill_takes_head_work_its_own_server_can_serve() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    pipeline.set_client(NntpClient::new(NntpClientConfig {
        servers: (0..3)
            .map(|idx| weaver_nntp::pool::ServerPoolConfig {
                server: weaver_nntp::ServerConfig {
                    host: format!("server{idx}.example.invalid"),
                    port: 119,
                    tls: false,
                    ..Default::default()
                },
                max_connections: 2,
                ..Default::default()
            })
            .collect(),
        max_idle_age: Duration::from_secs(300),
        max_retries_per_server: 1,
        soft_timeout: Duration::from_secs(1),
    }));
    let job_id = JobId(41002);
    pipeline
        .add_files(job_id, "Foreign Exclude Refill", "foreign-exclude", 6)
        .await;

    {
        let state = pipeline.job_mut(job_id);
        let mut works = state
            .articles
            .active_mut()
            .unwrap()
            .download_queue
            .drain_all();
        works.pop().unwrap();
        for work in &mut works {
            // Another server failed these; server 0 — this lane — still may.
            work.exclude_servers = weaver_nntp::ServerSet::from([1]);
        }
        for work in works {
            state
                .articles
                .active_mut()
                .unwrap()
                .download_queue
                .push(work);
        }
    }

    let response_rx = pipeline.ask_sequential_refill(0);

    let response = response_rx.answer().await;
    let lease = response
        .lease
        .expect("work this lane's server can fetch must not park it");
    assert!(!lease.works().is_empty());
    assert!(
        !lease
            .works()
            .iter()
            .any(|work| work.exclude_servers.contains(0))
    );
    assert!(
        lease.effective_excludes().is_empty(),
        "the ledger's exclusions are the job's retention rules, and this job \
         has none; one server's failures belong to the works that carry them"
    );
    assert_eq!(
        lease.dial_excludes(),
        vec![1, 2],
        "the handout was cut for server 0, so the lane may dial nowhere else"
    );
    assert_eq!(lease.server_depths(), vec![(0, None)]);
}

// A park frees a connection immediately. Dispatch has to see that in the same
// turn, not whenever the run loop next comes round: the measured restart gap
// was 340 ms at the median and 2.3 s at the tail.
#[tokio::test]
async fn a_parked_lane_wakes_dispatch_without_a_loop_turn() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let job_id = JobId(41003);
    pipeline
        .add_files(job_id, "Park Wakes Dispatch", "park-wake", 4)
        .await;

    assert!(!pipeline.take_dispatch_wake(), "nothing has parked yet");
    pipeline.set_active_connections(1);
    pipeline.set_job_active_connections(job_id, 1);

    pipeline.park_no_work(job_id, true);

    assert!(
        pipeline.take_dispatch_wake(),
        "releasing the connection must ask for a dispatch pass"
    );
    assert!(!pipeline.take_dispatch_wake(), "the wake is consumed once");

    // A park that keeps the connection has nothing to redispatch onto.
    pipeline.park_no_work(job_id, false);
    assert!(!pipeline.take_dispatch_wake());
}

// The dispatch pass answers the wake it was asked for, so it must clear it.
#[tokio::test]
async fn dispatch_clears_the_park_wake_it_serves() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let job_id = JobId(41004);
    pipeline
        .add_files(job_id, "Wake Cleared", "wake-cleared", 2)
        .await;

    pipeline.set_dispatch_wake(true);
    pipeline.dispatch();

    assert!(!pipeline.take_dispatch_wake());
}

// The gauge is a diagnostic, and a lane that reports a mode it was never
// booked under must not be able to turn it into `usize::MAX`.
#[tokio::test]
async fn lane_depth_gauges_never_wrap_below_zero() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;

    // Nothing was ever booked as sequential, so this transition is exactly the
    // lost-booking case.
    pipeline.change_sequential_lane_mode(2);
    assert_eq!(
        pipeline
            .metrics()
            .download_lanes_sequential_active
            .load(Ordering::Relaxed),
        0,
        "a decrement below zero must clamp, not wrap"
    );

    pipeline.start_sequential_lane();
    pipeline.release_sequential_lane();
    pipeline.release_sequential_lane();
    assert_eq!(
        pipeline
            .metrics()
            .download_lanes_sequential_active
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        pipeline
            .metrics()
            .download_lanes_active
            .load(Ordering::Relaxed),
        0
    );
}

// An established connection changes class rather than parking.
//
// Completion-critical work leads its job's queue because something downstream
// is waiting on it, and a lane that already holds an authenticated connection
// is the cheapest way to fetch it — cheaper than the park, the dropped socket
// and the fresh handshake the class split used to force.
#[tokio::test]
async fn lane_refill_changes_class_to_take_completion_critical_work() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let job_id = JobId(41010);
    pipeline
        .add_files(job_id, "Class Changing Refill", "class-change", 6)
        .await;

    pipeline.split_queue_classes(job_id, 2);
    // The lane is booked as a payload connection, exactly as dispatch left it.
    let lane_id = pipeline.book_connected_lane(job_id, false);

    let response_rx = pipeline.ask_sequential_refill(lane_id);

    let response = response_rx.answer().await;
    let lease = response
        .lease
        .expect("critical work this lane can serve must not park it");
    assert!(
        lease.critical(),
        "the critical heap leads, so the refill re-opens the lease around it"
    );
    assert_eq!(
        lease
            .works()
            .iter()
            .filter(|work| work.completion_critical)
            .count(),
        2,
        "the job's whole critical heap comes out in this handout"
    );
    assert!(
        lease.works()[..2]
            .iter()
            .all(|work| work.completion_critical),
        "and it leads: no ordinary article is handed out ahead of it"
    );
    assert_eq!(
        pipeline.active_critical_connections(),
        1,
        "the connection is now counted under the class it is running"
    );
    assert_eq!(
        pipeline.active_job_critical_connections(job_id),
        Some(1),
        "and the per-job spread sees it, so critical demand is not sent twice"
    );
    assert_eq!(
        pipeline.active_connections(),
        1,
        "changing class does not add a connection; it re-books the one in hand"
    );
}

// A lane that changes back releases the class it was counted under, so the
// two ends of the booking agree and the park cannot underflow it.
#[tokio::test]
async fn a_lane_that_changes_class_back_releases_the_critical_booking() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let job_id = JobId(41011);
    pipeline
        .add_files(job_id, "Class Returning Refill", "class-return", 4)
        .await;

    pipeline.split_queue_classes(job_id, 0);
    let lane_id = pipeline.book_connected_lane(job_id, true);

    let response_rx = pipeline.ask_sequential_refill(lane_id);

    let response = response_rx.answer().await;
    let lease = response
        .lease
        .expect("the job still has ordinary payload for this lane");
    assert!(!lease.critical());
    assert_eq!(pipeline.active_critical_connections(), 0);
    assert!(pipeline.active_job_critical_connections(job_id).is_none());
}

// A lane belongs to a server, not to the job it last carried. When the job it
// was leased for is behind another in dispatch order, its next articles come
// from the hot job: the alternative is an authenticated connection sitting
// idle beside a queue it is allowed to fetch from.
#[tokio::test]
async fn a_refill_on_a_lane_of_a_job_that_is_not_hot_is_answered_from_the_hot_job() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let hot_job_id = JobId(41014);
    let other_job_id = JobId(41015);
    pipeline
        .add_files(hot_job_id, "Hot Job Payload", "hot-payload", 4)
        .await;
    pipeline
        .add_files(other_job_id, "Other Job Critical Lane", "other-critical", 4)
        .await;
    assert_eq!(pipeline.hot_job(), Some(hot_job_id));

    let lane_id = pipeline.book_connected_lane(other_job_id, true);
    let queued_before = queued(&pipeline, other_job_id);

    let response_rx = pipeline.ask_sequential_refill(lane_id);

    let response = response_rx.answer().await;
    let lease = response
        .lease
        .expect("an established connection is never sent away while work is queued");
    assert_eq!(
        lease.job_id(),
        hot_job_id,
        "the hot job takes every handout on a server it can serve"
    );
    assert_eq!(
        queued(&pipeline, other_job_id),
        queued_before,
        "and the job the lane came from keeps its queue whole"
    );
    assert_eq!(
        pipeline.lane_owner_job(lane_id),
        hot_job_id,
        "the lane is re-booked against the job it is now carrying"
    );
    assert_eq!(pipeline.held_connections(hot_job_id), Some(1));
    assert!(pipeline.held_connections(other_job_id).is_none());
}

#[tokio::test]
async fn a_lane_between_leases_outlives_the_job_it_last_served() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let job_id = JobId(41016);
    let lane_id = pipeline.book_connected_lane(job_id, false);

    assert_eq!(pipeline.retire_stalled_lanes(job_id), 0);

    assert!(
        pipeline.lane_owned(lane_id),
        "an idle lane is pool property, not the finished job's"
    );
    assert_eq!(pipeline.active_connections(), 1);
}

// A lane at its share of the hot job is neither refused nor sent on to the
// next job: its ask waits, and is answered as soon as its holdings fall
// below the share. Rule 7 of the scheduler, seen from the lane's side.
#[tokio::test]
async fn a_saturated_refill_waits_for_the_lane_to_drain_below_its_share() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    pipeline.set_connection_limit(100);
    let hot = JobId(41301);
    let next = JobId(41302);
    pipeline
        .add_job(
            hot,
            segmented_job_spec("Shared Reel", "payload.bin", &vec![512u32; 600]),
        )
        .await;
    pipeline
        .add_job(
            next,
            segmented_job_spec("Shared Reel Two", "payload.bin", &vec![512u32; 600]),
        )
        .await;
    let lane_id = pipeline.book_connected_lane(hot, false);
    let share = pipeline.lane_share_of_job(hot, 1);

    // Fill the lane to its share, one refill at a time; each is answered
    // from the hot job, and none is sent on to the next.
    let mut first_segment = None;
    for _ in 0..share {
        if pipeline.lane_holdings(lane_id) >= share {
            break;
        }
        let response_rx = pipeline.ask_sequential_refill(lane_id);
        let lease = response_rx
            .answer()
            .await
            .lease
            .expect("a lane below its share is served");
        assert_eq!(lease.job_id(), hot);
        first_segment.get_or_insert(lease.works()[0].segment_id);
    }
    assert_eq!(pipeline.lane_holdings(lane_id), share);
    let drained = first_segment.unwrap();

    // At its share, the next ask is held: no lease, no park, and the next
    // job is not opened for it.
    let parked_before = pipeline
        .metrics()
        .download_lane_refill_parked_total
        .load(Ordering::Relaxed);
    let mut response_rx = pipeline.ask_sequential_refill(lane_id);
    assert!(
        response_rx.try_recv().is_err(),
        "a saturated lane's ask is held, not answered"
    );
    assert_eq!(pipeline.held_refills(), 1);
    assert_eq!(
        pipeline
            .metrics()
            .download_lane_refill_parked_total
            .load(Ordering::Relaxed),
        parked_before
    );
    assert_eq!(queued(&pipeline, next), 600);

    // Servicing the hold while the lane still holds its share changes
    // nothing; the ask stays held past any idle deadline because the lane is
    // busy, not idle.
    pipeline.service_held_refills();
    assert!(response_rx.try_recv().is_err());
    assert_eq!(pipeline.held_refills(), 1);

    // One result lands: the lane is below its share and the ask is answered
    // with exactly the difference, from the hot job.
    pipeline.remove_lane_outstanding(lane_id, drained);
    pipeline.service_held_refills();
    let lease = response_rx
        .answer()
        .await
        .lease
        .expect("a lane below its share is served on the next service pass");
    assert_eq!(lease.job_id(), hot);
    assert_eq!(lease.works().len(), 1);
    assert!(pipeline.held_refills() == 0);
}

// A lane whose ask found every job stopped by a volume at its hard limit
// waits for the volume, not for the next pass: a pass with the volume still
// full puts its ask to no job again, and the pass after the volume has room
// answers it.
#[tokio::test]
async fn a_lane_held_for_a_full_volume_is_asked_again_only_once_it_has_room() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let job_id = JobId(41401);
    pipeline
        .add_job(
            job_id,
            segmented_job_spec("Full Volume", "payload.bin", &vec![512u32; 600]),
        )
        .await;
    let lane_id = pipeline.book_connected_lane(job_id, false);
    pipeline.set_volume_budget(1024);
    let volume = pipeline.volume(job_id);
    assert_eq!(volume.buffer_limits().1, 1024);
    let refused = |pipeline: &DispatchFixture| {
        pipeline.metrics().download_scheduler_hot_blocked_total
            [SchedulerBlockClause::WriteBuffer.index()]
        .load(Ordering::Relaxed)
    };

    // Two results wait for the loop: the volume holds its limit, and the
    // lane's ask is refused and held.
    for _ in 0..2 {
        pipeline.note_arrived_result(job_id, 512);
    }
    assert!(pipeline.volume_holds_budget(job_id));
    let mut response_rx = pipeline.ask_sequential_refill(lane_id);
    assert!(response_rx.try_recv().is_err(), "the ask is held");
    assert_eq!(pipeline.held_refills(), 1);
    let refused_once = refused(&pipeline);
    assert!(refused_once > 0, "the volume refused the job");

    // Passes while the volume is still full leave the hold as it is.
    for _ in 0..3 {
        pipeline.service_held_refills();
    }
    assert!(response_rx.try_recv().is_err());
    assert_eq!(pipeline.held_refills(), 1);
    assert_eq!(
        refused(&pipeline),
        refused_once,
        "the job was not asked again"
    );

    // The loop hands both results on: the volume has room, dispatch is
    // woken, and the next pass answers the lane.
    pipeline.set_dispatch_wake(false);
    pipeline.hand_on_result(job_id, 512);
    pipeline.hand_on_result(job_id, 512);
    assert!(pipeline.dispatch_wake());
    pipeline.service_held_refills();
    let lease = response_rx
        .answer()
        .await
        .lease
        .expect("a lane held for a volume is served once it has room");
    assert_eq!(lease.job_id(), job_id);
    assert!(pipeline.held_refills() == 0);
}

// A lane with no room for a whole pipe on a volume above its resume line
// is held for the volume, not for what it holds: passes while the volume
// is still above the line leave it held even once it holds nothing, and
// the pass after the volume has fallen to the line answers it. One wake
// for the crossing, counted held once and woken once.
#[tokio::test]
async fn a_lane_held_for_room_is_asked_again_once_its_volume_falls_to_its_resume_line() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let job_id = JobId(41402);
    pipeline
        .add_job(
            job_id,
            segmented_job_spec("Room Line", "payload.bin", &vec![512u32; 600]),
        )
        .await;
    let lane_id = pipeline.book_connected_lane(job_id, false);
    let hard = 64 * 512;
    pipeline.set_volume_budget(hard);
    let volume = pipeline.volume(job_id);
    assert_eq!(volume.buffer_limits().1, hard);
    let line = volume.resume_line();
    let counted = |pipeline: &DispatchFixture| {
        (
            pipeline
                .metrics()
                .download_lane_room_held_total
                .load(Ordering::Relaxed),
            pipeline
                .metrics()
                .download_lane_room_woken_total
                .load(Ordering::Relaxed),
        )
    };

    // With room, the lane is handed a lease.
    let response_rx = pipeline.ask_sequential_refill(lane_id);
    response_rx
        .answer()
        .await
        .lease
        .expect("a lane with room is served");
    assert!(pipeline.lane_holdings(lane_id) > 0);

    // Less than an article of room left, above the resume line: the next
    // ask is held for the volume.
    fill_to_room_short(&mut pipeline, job_id, &volume);
    assert!(volume.unwritten_bytes() > line && volume.unwritten_bytes() < hard);
    let mut response_rx = pipeline.ask_sequential_refill(lane_id);
    assert!(response_rx.try_recv().is_err(), "the ask is held");
    assert_eq!(pipeline.held_refills(), 1);
    assert_eq!(counted(&pipeline), (1, 0));

    // The lane fetches everything it holds down: still above the line,
    // passes leave the hold as it is.
    fetch_down(&mut pipeline, lane_id, job_id);
    pipeline.service_held_refills();
    assert!(response_rx.try_recv().is_err(), "held while above the line");

    // Results are handed on down to one above the line: no wake, and the
    // hold stands.
    pipeline.set_dispatch_wake(false);
    while volume.unwritten_bytes() - 512 > line {
        pipeline.hand_on_result(job_id, 512);
    }
    assert!(!pipeline.dispatch_wake(), "no wake above the line");
    pipeline.service_held_refills();
    assert!(response_rx.try_recv().is_err());
    assert_eq!(counted(&pipeline), (1, 0));

    // The next one takes the volume to its line: dispatch is woken once,
    // and the pass answers the lane.
    pipeline.hand_on_result(job_id, 512);
    assert!(volume.unwritten_bytes() <= line);
    assert!(pipeline.dispatch_wake(), "the crossing wakes dispatch");
    pipeline.service_held_refills();
    let lease = response_rx
        .answer()
        .await
        .lease
        .expect("a lane held for room is served once its volume is at its line");
    assert_eq!(lease.job_id(), job_id);
    assert!(pipeline.held_refills() == 0);
    assert_eq!(counted(&pipeline), (1, 1));
}

// A volume whose whole count is held run output its queuing thread
// carries, above its lease limit, with nothing for its writer: carried
// bytes use no lease budget, so each of eighteen lanes is served a lease
// beside them at once, as on an empty volume, and none is held for room.
#[tokio::test]
async fn lanes_lease_beside_carried_bytes_above_the_lease_limit_as_on_an_empty_volume() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let job_id = JobId(41403);
    pipeline
        .add_job(
            job_id,
            segmented_job_spec("Carried", "payload.bin", &vec![512u32; 600]),
        )
        .await;
    let hard = 256 * 512;
    pipeline.set_volume_budget(hard);
    let volume = pipeline.volume(job_id);
    assert_eq!(volume.buffer_limits().1, hard);
    let limit = volume_lease_limit(&volume);
    let credit = pipeline.carry_on_working(job_id, limit + 8 * 512);
    assert!(volume.carried_bytes() > limit);
    assert_eq!(volume.buffered_bytes.load(Ordering::SeqCst), 0);
    let held = |pipeline: &DispatchFixture| {
        pipeline
            .metrics()
            .download_lane_room_held_total
            .load(Ordering::Relaxed)
    };
    let mut leased = 0;
    for _ in 0..18 {
        let lane_id = pipeline.book_connected_lane(job_id, false);
        // The ask is heard in the call: a lane served has its answer now,
        // and one held for room has none.
        let mut refill = pipeline.ask_sequential_refill(lane_id);
        assert_eq!(held(&pipeline), 0, "a lane was held for room");
        let lease = refill
            .try_recv()
            .ok()
            .and_then(|answer| answer.lease)
            .expect("a lane beside only carried bytes is served");
        assert_eq!(lease.job_id(), job_id);
        leased += lease.works().len();
    }
    assert!(leased >= 18, "{leased}");
    assert!(volume.uncarried_bytes() <= limit);
    assert!(!pipeline.volume_holds_budget(job_id));
    drop(credit);
}

// Results of 512 bytes arrive for the job until less than one more article
// fits below its volume's lease limit: one byte of room is left.
fn fill_to_room_short(pipeline: &mut DispatchFixture, job_id: JobId, volume: &Volume) {
    let limit = volume_lease_limit(volume);
    while volume.unwritten_bytes() + 512 < limit {
        pipeline.note_arrived_result(job_id, 512);
    }
    let rest = limit - 1 - volume.unwritten_bytes();
    if rest != 0 {
        pipeline.note_arrived_result(job_id, rest);
    }
    assert_eq!(volume_lease_room(volume), 1);
}

// Every article the lane holds arrives whole: its reservation is counted
// on as arrived, and the result waits for the loop.
fn fetch_down(pipeline: &mut DispatchFixture, lane_id: u64, job_id: JobId) {
    pipeline.note_all_lane_results_arrived(lane_id, job_id);
    assert_eq!(pipeline.lane_holdings(lane_id), 0);
}

// A lane held for a volume above its resume line that has since fetched
// everything it held down: the volume one byte below its lease limit,
// and the lane's ask still held for it, the lane's pipe empty. The lane,
// its answer and the volume are returned.
async fn room_held_idle_lane(
    pipeline: &mut DispatchFixture,
    job_id: JobId,
) -> (u64, SequentialRefill, Arc<Volume>) {
    pipeline
        .add_job(
            job_id,
            segmented_job_spec("Room One", "payload.bin", &vec![512u32; 600]),
        )
        .await;
    let lane_id = pipeline.book_connected_lane(job_id, false);
    let hard = 64 * 512;
    pipeline.set_volume_budget(hard);
    let volume = pipeline.volume(job_id);
    let response_rx = pipeline.ask_sequential_refill(lane_id);
    response_rx
        .answer()
        .await
        .lease
        .expect("a lane with room is served");
    fill_to_room_short(pipeline, job_id, &volume);
    assert!(volume.unwritten_bytes() > volume.resume_line());
    let mut response_rx = pipeline.ask_sequential_refill(lane_id);
    assert!(response_rx.try_recv().is_err(), "the ask is held");
    assert_eq!(pipeline.room_held_refills(), 1);
    // The lane fetches what it holds down; its pipe is empty. While every
    // job waits for the volume, a pass leaves the hold.
    fetch_down(pipeline, lane_id, job_id);
    pipeline.service_held_refills();
    assert!(response_rx.try_recv().is_err());
    assert_eq!(pipeline.room_held_refills(), 1);
    (lane_id, response_rx, volume)
}

// A lane held for one job's volume that holds nothing is an idle lane: once
// a second job on a volume with room has work, the first pass asks the
// scheduler for the lane again and it is served, with the first volume
// still above its line. Which job it is handed is the scheduler's choice;
// a lane that holds nothing is never short of room for a whole pipe.
#[tokio::test]
async fn a_lane_held_for_room_is_served_once_a_job_on_a_volume_with_room_has_work() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let first = JobId(41403);
    let (_lane_id, mut response_rx, volume) = room_held_idle_lane(&mut pipeline, first).await;

    let second = JobId(41404);
    // The second job's folder lies on a device of its own.
    let elsewhere = temp_dir.path().join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    weaver_server_disk::runtime::fs::test_devices::assign(&elsewhere, 41_404);
    pipeline
        .add_job_on_another_device(
            second,
            segmented_job_spec("Room Two", "payload.bin", &vec![512u32; 60]),
            elsewhere,
        )
        .await;
    let other = pipeline.volume(second);
    assert!(!Arc::ptr_eq(&volume, &other), "another volume");
    pipeline.service_held_refills();
    let lease = response_rx
        .try_recv()
        .expect("the held lane is answered on the pass")
        .lease
        .expect("the held lane is served");
    assert!(lease.job_id() == first || lease.job_id() == second);
    assert!(volume.unwritten_bytes() > volume.resume_line());
    assert_eq!(pipeline.room_held_refills(), 0);
}

// A lane held for room that holds nothing yields to a probe waiting for a
// seat on its server, as an idle lane does.
#[tokio::test]
async fn a_lane_held_for_room_yields_its_seat_to_a_probe() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let (_lane_id, mut response_rx, _volume) =
        room_held_idle_lane(&mut pipeline, JobId(41405)).await;
    pipeline.set_waiting_probe(0);
    pipeline.service_held_refills();
    let answer = response_rx.try_recv().expect("the lane is answered");
    assert!(answer.lease.is_none());
    assert!(answer.yielded_to_probe());
    assert!(pipeline.held_refills() == 0);
}

// A job removed while a lane holding nothing is held for its volume leaves
// no hold for the volume: the lane is held only as any idle lane is, and
// parks once the idle window is over.
#[tokio::test]
async fn a_job_removed_while_its_lane_is_held_for_room_leaves_no_standing_hold() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let job_id = JobId(41406);
    let (_lane_id, mut response_rx, _volume) = room_held_idle_lane(&mut pipeline, job_id).await;
    assert!(pipeline.request_job_cancel(job_id));
    pipeline.finish_requested_cancellations().await;
    pipeline.service_held_refills();
    assert_eq!(pipeline.room_held_refills(), 0);
    if pipeline.held_refills() == 0 {
        assert!(response_rx.try_recv().is_ok(), "the lane was answered");
        return;
    }
    pipeline.age_held_refills_past_idle_window();
    pipeline.service_held_refills();
    let answer = response_rx.try_recv().expect("the idle window is over");
    assert!(answer.lease.is_none());
    assert!(pipeline.held_refills() == 0);
}

// A lane booked on a job whose queue is empty, on a server no post waits
// for: its next ask finds no work.
async fn lane_out_of_work(pipeline: &mut DispatchFixture, job_id: JobId) -> u64 {
    pipeline
        .add_files(job_id, "Out Of Work", "out-of-work", 2)
        .await;
    while !pipeline.ask_with_spill(0, 64, None).is_empty() {}
    assert_eq!(queued(pipeline, job_id), 0);
    assert!(
        !pipeline
            .nntp_client()
            .pool()
            .post_waits_for_permit(weaver_nntp::pool::ServerId(0))
    );
    pipeline.book_connected_lane(job_id, false)
}

// A lane out of work is held for the idle window once in all. Its first
// ask is held for the window and parked for want of work, told when the
// hold began; the ask it makes once its pipe is dry carries that start
// back and is parked at once, with no second window.
#[tokio::test]
async fn a_lane_out_of_work_is_held_for_one_window_across_its_retry() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let lane_id = lane_out_of_work(&mut pipeline, JobId(41408)).await;
    let window = DispatchFixture::idle_hold_window();
    let start = Instant::now();

    let mut first = pipeline.ask_sequential_refill_at(lane_id, None, start);
    assert!(first.try_recv().is_err(), "the first ask is held");
    pipeline.service_held_refills_at(start + window / 2);
    assert!(first.try_recv().is_err(), "held within its window");
    pipeline.service_held_refills_at(start + window);
    let answer = first.try_recv().expect("the window is over");
    assert!(answer.lease.is_none());
    assert!(answer.parked_for_no_work());
    assert_eq!(answer.idle_since(), Some(start), "told when the hold began");

    let answer = pipeline
        .ask_sequential_refill_at(lane_id, answer.idle_since(), start + window)
        .try_recv()
        .expect("the retry is not held for a second window");
    assert!(answer.lease.is_none());
    assert!(answer.parked_for_no_work());
    assert_eq!(pipeline.held_refills(), 0);
}

// A retry after a denial that ended no idle hold (here a yield to a probe)
// carries no start, and is held for one full window, as before.
#[tokio::test]
async fn a_retry_after_a_denial_without_a_hold_is_held_for_a_full_window() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let lane_id = lane_out_of_work(&mut pipeline, JobId(41409)).await;
    let window = DispatchFixture::idle_hold_window();
    let start = Instant::now();

    pipeline.set_waiting_probe(0);
    let answer = pipeline
        .ask_sequential_refill_at(lane_id, None, start)
        .try_recv()
        .expect("a lane yields to a waiting probe at once");
    assert!(answer.yielded_to_probe());
    assert_eq!(answer.idle_since(), None, "no hold was ended");
    pipeline.clear_waiting_probe();

    let mut retry = pipeline.ask_sequential_refill_at(lane_id, answer.idle_since(), start);
    assert!(retry.try_recv().is_err(), "the retry is held");
    pipeline.service_held_refills_at(start + window - Duration::from_millis(1));
    assert!(retry.try_recv().is_err(), "held for the whole window");
    pipeline.service_held_refills_at(start + window);
    let answer = retry.try_recv().expect("the window is over");
    assert!(answer.parked_for_no_work());
    assert_eq!(answer.idle_since(), Some(start));
}

// A retry that arrives with part of its window left is held only for what
// is left of it.
#[tokio::test]
async fn a_retry_is_held_only_for_what_is_left_of_its_window() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let lane_id = lane_out_of_work(&mut pipeline, JobId(41410)).await;
    let window = DispatchFixture::idle_hold_window();
    let start = Instant::now();
    let asked = start + window / 2;

    let mut retry = pipeline.ask_sequential_refill_at(lane_id, Some(start), asked);
    assert!(retry.try_recv().is_err(), "part of the window is left");
    pipeline.service_held_refills_at(start + window - Duration::from_millis(1));
    assert!(retry.try_recv().is_err());
    pipeline.service_held_refills_at(start + window);
    let answer = retry
        .try_recv()
        .expect("parked where the first window ends, not a window after the retry");
    assert!(answer.lease.is_none());
    assert!(answer.parked_for_no_work());
    assert_eq!(answer.idle_since(), Some(start));
    assert_eq!(pipeline.held_refills(), 0);
}

// A retry that finds work is handed the work, whatever is left of its
// window.
#[tokio::test]
async fn a_retry_that_finds_work_is_handed_it() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let job_id = JobId(41411);
    pipeline
        .add_files(job_id, "Retry Finds Work", "retry-work", 2)
        .await;
    let lane_id = pipeline.book_connected_lane(job_id, false);
    let window = DispatchFixture::idle_hold_window();
    let start = Instant::now();

    let lease = pipeline
        .ask_sequential_refill_at(lane_id, Some(start), start + 2 * window)
        .try_recv()
        .expect("answered at once")
        .lease
        .expect("the retry is handed the work");
    assert_eq!(lease.job_id(), job_id);
    assert_eq!(pipeline.held_refills(), 0);
}

// A post waits for a permit of server 0, and download lanes hold every one.
// A lane on that server whose refill finds nothing is not held for the idle
// window: it parks at once for want of work, keeping its socket, so it goes
// idle and the waiting post's recall takes it. A lane already held when the
// post began to wait is let go on the next pass. With no post waiting, the
// same ask is held, as before.
#[tokio::test]
async fn a_lane_out_of_work_is_not_held_while_a_post_waits_for_its_server() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    let job_id = JobId(41407);
    pipeline
        .add_files(job_id, "Post Waits", "post-waits", 2)
        .await;
    while !pipeline.ask_with_spill(0, 64, None).is_empty() {}
    assert_eq!(queued(&pipeline, job_id), 0);

    // No post waits: the idle ask is held for the window.
    let earlier = pipeline.book_connected_lane(job_id, false);
    let mut held = pipeline.ask_sequential_refill(earlier);
    assert!(held.try_recv().is_err(), "held while no post waits");
    assert_eq!(pipeline.held_refills(), 1);

    // Every permit of server 0 is out, and a post waits for one.
    let nntp = pipeline.nntp_client();
    let server = weaver_nntp::pool::ServerId(0);
    let mut permits = Vec::new();
    while let Ok(permit) = nntp.pool().try_acquire_blocking_permit(server) {
        permits.push(permit);
    }
    assert_eq!(nntp.pool().server_load(0).0, 0, "every permit is held");
    let (waiting_tx, waiting_rx) = std::sync::mpsc::channel();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let post = std::thread::spawn({
        let nntp = Arc::clone(&nntp);
        move || {
            // Polled first once the wait is counted on the server.
            let mut told = Some(waiting_tx);
            let stop = std::future::poll_fn(move |context| {
                if let Some(told) = told.take() {
                    told.send(()).unwrap();
                }
                std::future::Future::poll(std::pin::Pin::new(&mut stop_rx), context).map(|_| ())
            });
            nntp.pool().wait_permit_returned(&[server], stop)
        }
    });
    waiting_rx.recv().unwrap();
    assert_eq!(nntp.pool().socket_budget_snapshot(0).post_waiters, 1);

    // A lane that runs out of work now parks at once, keeping its socket.
    let later = pipeline.book_connected_lane(job_id, false);
    let answer = pipeline
        .ask_sequential_refill(later)
        .try_recv()
        .expect("a lane out of work is not held while a post waits for its server");
    assert!(answer.lease.is_none());
    assert!(answer.parked_for_no_work(), "parked idle, socket kept");

    // The lane held before the post began to wait is let go on the pass.
    pipeline.service_held_refills();
    let answer = held
        .try_recv()
        .expect("a held lane is let go once a post waits for its server");
    assert!(answer.lease.is_none());
    assert!(answer.parked_for_no_work(), "parked idle, socket kept");
    assert_eq!(pipeline.held_refills(), 0);

    stop_tx.send(()).unwrap();
    assert!(!post.join().unwrap(), "the post's wait ended on its stop");
    drop(permits);
}

// A client with one server of `connections` permits, never dialled here.
fn client_with_connections(connections: usize) -> NntpClient {
    NntpClient::new(NntpClientConfig {
        servers: vec![weaver_nntp::pool::ServerPoolConfig {
            server: weaver_nntp::ServerConfig {
                host: "server0.example.invalid".into(),
                port: 119,
                tls: false,
                ..Default::default()
            },
            max_connections: connections,
            ..Default::default()
        }],
        max_idle_age: Duration::from_secs(300),
        max_retries_per_server: 1,
        soft_timeout: Duration::from_secs(1),
    })
}

// A post on its own thread, waiting for a permit of server 0 as a posting
// lane that found them all held does. Returns once the wait is counted on
// the server; the thread answers whether a permit came back, or false on
// the stop.
fn post_waiting_for_server_0(
    nntp: &Arc<NntpClient>,
) -> (
    std::thread::JoinHandle<bool>,
    tokio::sync::oneshot::Sender<()>,
) {
    let server = weaver_nntp::pool::ServerId(0);
    let (waiting_tx, waiting_rx) = std::sync::mpsc::channel();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let post = std::thread::spawn({
        let nntp = Arc::clone(nntp);
        move || {
            let mut told = Some(waiting_tx);
            let stop = std::future::poll_fn(move |context| {
                if let Some(told) = told.take() {
                    told.send(()).unwrap();
                }
                std::future::Future::poll(std::pin::Pin::new(&mut stop_rx), context).map(|_| ())
            });
            nntp.pool().wait_permit_returned(&[server], stop)
        }
    });
    waiting_rx.recv().unwrap();
    (post, stop_tx)
}

// A lane that refills without pause holds the only permit of server 0 when a
// post begins to wait for it. The lane is given no more work at its next
// refill: it finishes what it holds, parks out of work at the boundary
// keeping its socket, and the post's recall takes the socket as it goes
// idle. The post gets the permit. The work the lane was not given stays
// queued, nothing is booked missing, and once the post has its permit and
// lets it go a new lane is handed that work.
#[tokio::test]
async fn a_busy_lane_yields_its_connection_to_a_waiting_post_at_its_batch_boundary() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    pipeline.set_client(client_with_connections(1));
    let job_id = JobId(41412);
    pipeline
        .add_files(job_id, "Yield To Post", "yield-to-post", 6)
        .await;
    let nntp = pipeline.nntp_client();
    let server = weaver_nntp::pool::ServerId(0);

    // The lane is fetching, and its connection holds the only permit.
    let lane = pipeline.book_connected_lane(job_id, false);
    let first = pipeline
        .ask_sequential_refill(lane)
        .try_recv()
        .expect("answered at once")
        .lease
        .expect("the lane is handed work");
    assert!(!first.works().is_empty());
    let socket = nntp.pool().try_acquire_blocking_permit(server).unwrap();
    assert_eq!(
        nntp.pool().server_load(0).0,
        0,
        "the lane holds the only permit"
    );
    let queued_at_yield = queued(&pipeline, job_id);
    assert!(queued_at_yield > 0, "work is left behind the lane's batch");

    let (post, _stop) = post_waiting_for_server_0(&nntp);
    assert_eq!(nntp.pool().post_waiters(server), 1);
    assert_eq!(nntp.pool().unserved_post_waits(server), 1);

    // The refill the lane sends before its pipe runs dry is denied: it is
    // given nothing more, and nothing leaves the queue.
    let answer = pipeline
        .ask_sequential_refill(lane)
        .try_recv()
        .expect("a lane yielding to a post is answered at once");
    assert!(answer.lease.is_none());
    assert!(answer.parked_for_no_work(), "parks keeping its socket");
    assert_eq!(pipeline.lanes_yielding_to_posts(), 1);
    assert_eq!(queued(&pipeline, job_id), queued_at_yield);

    // It finishes what it holds; its drain-point retry is denied too.
    pipeline.note_all_lane_results_arrived(lane, job_id);
    let answer = pipeline
        .ask_sequential_refill(lane)
        .try_recv()
        .expect("the retry is answered at once");
    assert!(answer.lease.is_none());
    assert!(answer.parked_for_no_work());
    assert_eq!(queued(&pipeline, job_id), queued_at_yield);

    // The lane parks and its socket goes idle: the post's recall takes it,
    // and the socket's permit goes back to the post.
    pipeline.park_lane_no_work(lane);
    assert_eq!(pipeline.lanes_yielding_to_posts(), 0);
    let (recalled_tx, recalled_rx) = std::sync::mpsc::channel();
    socket.mark_idle_for_test(Arc::new(move |id| recalled_tx.send(id).unwrap()));
    recalled_rx
        .try_recv()
        .expect("the idle socket is recalled for the waiting post");
    assert_eq!(nntp.pool().unserved_post_waits(server), 0);
    drop(socket);
    assert!(post.join().unwrap(), "the post's wait ended on the permit");
    assert_eq!(nntp.pool().post_waiters(server), 0);

    // The post takes the permit, posts, and lets it go.
    let posting = nntp
        .pool()
        .hold_post_lane_for_test(server)
        .expect("the permit the lane gave up is free for the post");
    assert_eq!(nntp.pool().server_load(0).0, 0);
    drop(posting);

    // The work the lane was not given is fetched after the post.
    let next = pipeline.book_connected_lane(job_id, false);
    let lease = pipeline
        .ask_sequential_refill(next)
        .try_recv()
        .expect("answered at once")
        .lease
        .expect("the queued work is handed out once the post is done");
    assert_eq!(lease.job_id(), job_id);
    assert_eq!(
        queued(&pipeline, job_id),
        queued_at_yield - lease.works().len()
    );
    assert_eq!(pipeline.lost_articles(), 0, "nothing booked missing");
}

// With two permits of server 0 held by two busy lanes and one post waiting,
// exactly one lane yields: the first to refill. The other keeps being
// handed work.
#[tokio::test]
async fn one_waiting_post_takes_one_lane_out_of_two() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut pipeline = DispatchFixture::scheduler(&temp_dir).await;
    pipeline.set_client(client_with_connections(2));
    let job_id = JobId(41413);
    pipeline
        .add_files(job_id, "One Of Two", "one-of-two", 64)
        .await;
    let nntp = pipeline.nntp_client();
    let server = weaver_nntp::pool::ServerId(0);

    let lanes = [
        pipeline.book_connected_lane(job_id, false),
        pipeline.book_connected_lane(job_id, false),
    ];
    let mut sockets = Vec::new();
    for lane in lanes {
        pipeline
            .ask_sequential_refill(lane)
            .try_recv()
            .expect("answered at once")
            .lease
            .expect("each lane is handed work");
        sockets.push(nntp.pool().try_acquire_blocking_permit(server).unwrap());
    }
    assert_eq!(
        nntp.pool().server_load(0).0,
        0,
        "the lanes hold both permits"
    );

    let (post, stop) = post_waiting_for_server_0(&nntp);
    assert_eq!(nntp.pool().unserved_post_waits(server), 1);

    let yielded = pipeline
        .ask_sequential_refill(lanes[0])
        .try_recv()
        .expect("answered at once");
    assert!(yielded.lease.is_none());
    assert!(yielded.parked_for_no_work());

    // The other lane is not asked: one post, one lane. It is handed work at
    // each refill while the first lane winds down.
    for _ in 0..2 {
        pipeline.note_all_lane_results_arrived(lanes[1], job_id);
        let kept = pipeline
            .ask_sequential_refill(lanes[1])
            .try_recv()
            .expect("answered at once");
        let queued_now = queued(&pipeline, job_id);
        let kept = kept.lease.as_ref().unwrap_or_else(|| {
            panic!(
                "the second lane keeps fetching; parked for no work: {}, probe: {}, queued: {queued_now}",
                kept.parked_for_no_work(),
                kept.yielded_to_probe()
            )
        });
        assert!(!kept.works().is_empty());
    }
    assert_eq!(pipeline.lanes_yielding_to_posts(), 1);

    // The first lane stays asked while the post still needs it.
    pipeline.note_all_lane_results_arrived(lanes[0], job_id);
    let again = pipeline
        .ask_sequential_refill(lanes[0])
        .try_recv()
        .expect("answered at once");
    assert!(again.lease.is_none());
    assert!(again.parked_for_no_work());

    stop.send(()).unwrap();
    assert!(!post.join().unwrap(), "the post's wait ended on its stop");
    assert_eq!(nntp.pool().unserved_post_waits(server), 0);

    // With no post waiting, the lane asked to yield is handed work again.
    let resumed = pipeline
        .ask_sequential_refill(lanes[0])
        .try_recv()
        .expect("answered at once")
        .lease
        .expect("no post waits; the lane is handed work");
    assert!(!resumed.works().is_empty());
    assert_eq!(pipeline.lanes_yielding_to_posts(), 0);
    drop(sockets);
}
