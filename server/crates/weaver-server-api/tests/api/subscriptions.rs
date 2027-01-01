// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.

use weaver_server_core::history::queries::HistoryQueries;

use std::time::Duration;

use crate::common::TestHarness;
use graphql_turbo::Request;
use graphql_turbo::futures_util::FutureExt;
use tokio_stream::StreamExt;
use weaver_server_api_types::jobs::types::encode_event_cursor;
use weaver_server_core::auth::CallerScope;

async fn latest_queue_cursor(harness: &TestHarness) -> String {
    let response = harness
        .execute_as("query { latestQueueCursor }", CallerScope::Read)
        .await;
    assert!(response.errors.is_empty());
    serde_json::to_value(&response.data).unwrap()["latestQueueCursor"]
        .as_str()
        .unwrap()
        .to_string()
}

async fn wait_for_queue_cursor_change(harness: &TestHarness, previous: &str) -> String {
    // The replay producer appends asynchronously and exposes only the cursor,
    // so poll it until it moves. The runner bounds the wait if it never does.
    loop {
        let cursor = latest_queue_cursor(harness).await;
        if cursor != previous {
            return cursor;
        }
        tokio::task::yield_now().await;
    }
}

// Publish a download speed above zero on the paused clock. Nothing downloads
// in the harness, so the counters ticker stays parked; the rate window's two
// samples are taken here instead: a baseline, then one 250 ms later after
// wire bytes are booked.
async fn publish_live_speed(harness: &TestHarness) {
    let now = || tokio::time::Instant::now().into_std();
    harness.shared_state.refresh_metrics_snapshot(now());
    harness.shared_state.record_wire_bytes(256 * 1024);
    tokio::time::advance(Duration::from_millis(250)).await;
    assert!(harness.shared_state.refresh_metrics_snapshot(now()));
}

#[tokio::test]
async fn queue_snapshots_subscription_emits_snapshot() {
    let h = TestHarness::new().await;

    let request = Request::new(
        "subscription { queueSnapshots { items { id } summary { totalItems } globalState { isPaused } latestCursor } }",
    )
    .data(CallerScope::Read);

    let mut stream = h.schema.execute_stream(request);

    let response = stream.next().await.expect("stream should stay open");
    assert!(response.errors.is_empty());
}

#[tokio::test]
async fn queue_snapshots_include_new_job() {
    let h = TestHarness::new().await;
    h.submit_test_nzb("sub-test").await;

    let request = Request::new(
        "subscription { queueSnapshots { items { id name state } summary { totalItems } } }",
    )
    .data(CallerScope::Read);

    let mut stream = h.schema.execute_stream(request);

    let response = stream.next().await.expect("stream should stay open");
    assert!(response.errors.is_empty());
    let data = serde_json::to_value(&response.data).unwrap();
    let items = data["queueSnapshots"]["items"].as_array().unwrap();
    assert!(
        !items.is_empty(),
        "queueSnapshots should include the submitted job"
    );
}

#[tokio::test(start_paused = true)]
async fn idle_queue_snapshots_client_gets_nothing_until_a_job_is_added() {
    let h = TestHarness::new().await;

    let request =
        Request::new("subscription { queueSnapshots { items { id } } }").data(CallerScope::Read);
    let mut stream = h.schema.execute_stream(request);

    let initial = stream.next().await.expect("stream should stay open");
    assert!(initial.errors.is_empty());
    let data = serde_json::to_value(&initial.data).unwrap();
    assert!(
        data["queueSnapshots"]["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // Poll the stream to register its next heartbeat, drive that exact
    // deadline, and check that it leaves no snapshot queued.
    assert!(stream.next().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(stream.next().now_or_never().is_none());

    let job_id = h.submit_test_nzb("idle-then-added").await;
    let response = stream.next().await.expect("stream should stay open");
    assert!(response.errors.is_empty());
    let data = serde_json::to_value(&response.data).unwrap();
    let items = data["queueSnapshots"]["items"].as_array().unwrap();
    assert!(
        items.iter().any(|item| item["id"].as_u64() == Some(job_id)),
        "the snapshot after an add should carry the new job"
    );
}

#[tokio::test(start_paused = true)]
async fn queue_page_updates_push_only_the_asked_page_once_per_burst() {
    let h = TestHarness::new().await;
    let mut ids = Vec::new();
    for index in 0..6 {
        ids.push(h.submit_test_nzb(&format!("page-update-{index}")).await);
    }

    let request = Request::new(
        "subscription { queuePageUpdates(input: { pageIndex: 0, pageSize: 2 }) { items { id } totalCount stateCounts { state count } } }",
    )
    .data(CallerScope::Read);
    let mut stream = h.schema.execute_stream(request);

    let first = stream.next().await.expect("stream should stay open");
    assert!(first.errors.is_empty(), "{:?}", first.errors);
    let first = serde_json::to_value(&first.data).unwrap();
    assert_eq!(first["queuePageUpdates"]["totalCount"], 6);
    assert_eq!(
        first["queuePageUpdates"]["items"].as_array().unwrap().len(),
        2,
        "the page carries only the rows it asked for"
    );

    // Three changes land before the subscriber is polled again: the next
    // page reads all of them at once.
    for id in &ids[..3] {
        let pause = h
            .execute(&format!("mutation {{ pauseJob(id: {id}) }}"))
            .await;
        assert!(pause.errors.is_empty());
        h.wait_for_job_status(*id, weaver_server_core::JobStatus::Paused)
            .await;
    }

    let second = stream.next().await.expect("stream should stay open");
    assert!(second.errors.is_empty(), "{:?}", second.errors);
    let second = serde_json::to_value(&second.data).unwrap();
    assert_eq!(second["queuePageUpdates"]["totalCount"], 6);
    assert_eq!(
        second["queuePageUpdates"]["items"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let paused = second["queuePageUpdates"]["stateCounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["state"] == "PAUSED")
        .map(|entry| entry["count"].as_u64().unwrap());
    assert_eq!(paused, Some(3), "one page carries the whole burst");

    // The burst was answered once: with the hold long past and nothing
    // changed since, the stream has nothing more to send.
    tokio::time::advance(Duration::from_millis(1_500)).await;
    tokio::task::yield_now().await;
    assert!(
        stream.next().now_or_never().is_none(),
        "no second page follows a burst that one page already answered"
    );

    // The next change is answered by the next page.
    let pause = h
        .execute(&format!("mutation {{ pauseJob(id: {}) }}", ids[3]))
        .await;
    assert!(pause.errors.is_empty());
    h.wait_for_job_status(ids[3], weaver_server_core::JobStatus::Paused)
        .await;
    let third = stream.next().await.expect("stream should stay open");
    assert!(third.errors.is_empty(), "{:?}", third.errors);
    let third = serde_json::to_value(&third.data).unwrap();
    let paused = third["queuePageUpdates"]["stateCounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["state"] == "PAUSED")
        .map(|entry| entry["count"].as_u64().unwrap());
    assert_eq!(paused, Some(4));
}

#[tokio::test]
async fn queue_snapshots_reflect_pause_state() {
    let h = TestHarness::new().await;

    h.execute("mutation { pauseQueue { success } }").await;

    let request = Request::new("subscription { queueSnapshots { globalState { isPaused } } }")
        .data(CallerScope::Read);
    let mut stream = h.schema.execute_stream(request);

    let response = stream.next().await.expect("stream should stay open");
    assert!(response.errors.is_empty());
    let data = serde_json::to_value(&response.data).unwrap();
    assert!(
        data["queueSnapshots"]["globalState"]["isPaused"]
            .as_bool()
            .unwrap()
    );
}

#[tokio::test]
async fn queue_snapshots_reflect_paused_job_item_state() {
    let h = TestHarness::new().await;
    let job_id = h.submit_test_nzb("pause-job-snapshot").await;

    let pause = h
        .execute(&format!("mutation {{ pauseJob(id: {job_id}) }}"))
        .await;
    assert!(pause.errors.is_empty());

    h.wait_for_job_status(job_id, weaver_server_core::JobStatus::Paused)
        .await;

    let request = Request::new("subscription { queueSnapshots { items { id state } } }")
        .data(CallerScope::Read);
    let mut stream = h.schema.execute_stream(request);

    let response = stream.next().await.expect("stream should stay open");
    assert!(response.errors.is_empty());
    let data = serde_json::to_value(&response.data).unwrap();
    let items = data["queueSnapshots"]["items"].as_array().unwrap();
    let paused_item = items
        .iter()
        .find(|item| item["id"].as_u64() == Some(job_id))
        .expect("queueSnapshots should include the paused job");
    assert_eq!(paused_item["state"].as_str().unwrap(), "PAUSED");
}

#[tokio::test(start_paused = true)]
async fn queue_snapshots_use_published_speed_on_unrelated_events() {
    let h = TestHarness::new().await;
    let job_id = h.submit_test_nzb("speed-cache-snapshot").await;

    publish_live_speed(&h).await;
    assert!(h.handle.get_metrics().current_download_speed > 0);

    let request = Request::new(
        "subscription { queueSnapshots { items { id state } summary { currentDownloadSpeed } } }",
    )
    .data(CallerScope::Read);
    let mut stream = h.schema.execute_stream(request);

    let first = stream.next().await.expect("stream should stay open");
    assert!(first.errors.is_empty());
    let first_data = serde_json::to_value(&first.data).unwrap();
    assert_eq!(
        first_data["queueSnapshots"]["summary"]["currentDownloadSpeed"]
            .as_u64()
            .unwrap(),
        h.handle.get_metrics().current_download_speed
    );

    let pause = h
        .execute(&format!("mutation {{ pauseJob(id: {job_id}) }}"))
        .await;
    assert!(pause.errors.is_empty());
    h.wait_for_job_status(job_id, weaver_server_core::JobStatus::Paused)
        .await;

    let second = stream.next().await.expect("stream should stay open");
    assert!(second.errors.is_empty());
    let second_data = serde_json::to_value(&second.data).unwrap();
    assert_eq!(
        second_data["queueSnapshots"]["summary"]["currentDownloadSpeed"]
            .as_u64()
            .unwrap(),
        h.handle.get_metrics().current_download_speed
    );
    let items = second_data["queueSnapshots"]["items"].as_array().unwrap();
    let paused_item = items
        .iter()
        .find(|item| item["id"].as_u64() == Some(job_id))
        .expect("queueSnapshots should include the paused job");
    assert_eq!(paused_item["state"].as_str().unwrap(), "PAUSED");
}

#[tokio::test]
async fn queue_snapshots_drop_cancelled_job_while_globally_paused() {
    let h = TestHarness::new().await;
    let job_id = h.submit_test_nzb("cancel-paused-subscription").await;

    h.execute("mutation { pauseAll }").await;

    let request =
        Request::new("subscription { queueSnapshots { items { id } globalState { isPaused } } }")
            .data(CallerScope::Read);
    let mut stream = h.schema.execute_stream(request);

    let first = stream.next().await.expect("stream should stay open");
    assert!(first.errors.is_empty());
    let first_data = serde_json::to_value(&first.data).unwrap();
    assert!(
        first_data["queueSnapshots"]["globalState"]["isPaused"]
            .as_bool()
            .unwrap()
    );
    assert!(
        first_data["queueSnapshots"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"].as_u64() == Some(job_id))
    );

    let cancel = h
        .execute(&format!("mutation {{ cancelJob(id: {job_id}) }}"))
        .await;
    assert!(cancel.errors.is_empty());

    let second = stream.next().await.expect("stream should stay open");
    assert!(second.errors.is_empty());
    let second_data = serde_json::to_value(&second.data).unwrap();
    assert!(
        second_data["queueSnapshots"]["globalState"]["isPaused"]
            .as_bool()
            .unwrap()
    );
    assert!(
        second_data["queueSnapshots"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["id"].as_u64() != Some(job_id)),
        "cancelled job should be removed from the live queue snapshot",
    );
}

#[tokio::test]
async fn queue_snapshot_query_returns_items_and_cursor_together() {
    let h = TestHarness::new().await;
    let job_id = h.submit_test_nzb("queue-snapshot-query").await;

    let response = h
        .execute_as(
            "query { queueSnapshot { items { id state } latestCursor globalState { isPaused } } latestQueueCursor }",
            CallerScope::Read,
        )
        .await;
    assert!(response.errors.is_empty());
    let data = serde_json::to_value(&response.data).unwrap();
    let items = data["queueSnapshot"]["items"].as_array().unwrap();
    let item = items
        .iter()
        .find(|item| item["id"].as_u64() == Some(job_id))
        .expect("queueSnapshot query should include the submitted job");
    assert_eq!(item["state"].as_str().unwrap(), "QUEUED");
    assert!(
        data["queueSnapshot"]["latestCursor"].as_str().is_some(),
        "queueSnapshot should include the replay cursor"
    );
    assert_eq!(
        data["queueSnapshot"]["latestCursor"].as_str(),
        data["latestQueueCursor"].as_str()
    );
    assert!(
        !data["queueSnapshot"]["globalState"]["isPaused"]
            .as_bool()
            .unwrap()
    );
}

#[tokio::test]
async fn latest_queue_cursor_query_returns_encoded_cursor() {
    let h = TestHarness::new().await;

    let response = h
        .execute_as("query { latestQueueCursor }", CallerScope::Read)
        .await;
    assert!(response.errors.is_empty());
    let data = serde_json::to_value(&response.data).unwrap();
    assert!(
        data["latestQueueCursor"].as_str().is_some(),
        "latestQueueCursor should be encoded as a string"
    );
    assert_eq!(
        data["latestQueueCursor"].as_str(),
        Some(encode_event_cursor(0).as_str())
    );
}

#[tokio::test(start_paused = true)]
async fn system_metrics_updates_emit_metrics_and_global_state() {
    let h = TestHarness::new().await;

    let request = Request::new(
        "subscription { systemMetricsUpdates { metrics { currentDownloadSpeed } globalState { isPaused } jobDownloadRates { jobId rateBps } providerConnections { label active max } } }",
    )
    .data(CallerScope::Read);
    let mut stream = h.schema.execute_stream(request);

    let first = stream.next().await.expect("stream should stay open");
    assert!(first.errors.is_empty());
    let first_data = serde_json::to_value(&first.data).unwrap();
    assert!(
        !first_data["systemMetricsUpdates"]["globalState"]["isPaused"]
            .as_bool()
            .unwrap()
    );
    assert!(
        first_data["systemMetricsUpdates"]["jobDownloadRates"]
            .as_array()
            .expect("job download rates ride the metrics snapshot")
            .is_empty(),
        "an idle queue reports no per-job rate"
    );
    assert!(
        first_data["systemMetricsUpdates"]["providerConnections"]
            .as_array()
            .expect("provider connections ride the metrics snapshot")
            .is_empty(),
        "no pool means no servers to count"
    );

    publish_live_speed(&h).await;

    let second = stream.next().await.expect("stream should stay open");
    assert!(second.errors.is_empty());
    let second_data = serde_json::to_value(&second.data).unwrap();
    assert!(
        second_data["systemMetricsUpdates"]["metrics"]["currentDownloadSpeed"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert!(
        !second_data["systemMetricsUpdates"]["globalState"]["isPaused"]
            .as_bool()
            .unwrap()
    );

    let pause = h.execute("mutation { pauseQueue { success } }").await;
    assert!(pause.errors.is_empty());

    let third = stream.next().await.expect("stream should stay open");
    assert!(third.errors.is_empty());
    let third_data = serde_json::to_value(&third.data).unwrap();
    assert!(
        third_data["systemMetricsUpdates"]["globalState"]["isPaused"]
            .as_bool()
            .unwrap()
    );
}

// Upload presence rides the metrics snapshot: sent once for each change of
// the switch or of the upload jobs, and not while nothing changes.
#[tokio::test(start_paused = true)]
async fn upload_presence_is_sent_once_per_change() {
    let h = TestHarness::new().await;
    let activity = weaver_server_core::posting::UploadActivity::default();
    let mut stream = h.schema.execute_stream(
        Request::new(
            "subscription { systemMetricsUpdates { uploads { available enabled jobs running torrentJobs torrentRunning revision } } }",
        )
            .data(CallerScope::Read)
            .data(activity.clone()),
    );
    let presence = |response: graphql_turbo::Response| {
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        serde_json::to_value(&response.data).unwrap()["systemMetricsUpdates"]["uploads"].clone()
    };
    let at = |enabled: bool, jobs: bool, running: bool| serde_json::json!({ "available": true, "enabled": enabled, "jobs": jobs, "running": running, "torrentJobs": false, "torrentRunning": false, "revision": 0 });

    assert_eq!(
        presence(stream.next().await.unwrap()),
        at(false, false, false)
    );
    // Unchanged: many ticks pass and nothing is sent.
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(stream.next().now_or_never().is_none());

    h.config.write().await.posting.enabled = true;
    assert_eq!(
        presence(stream.next().await.unwrap()),
        at(true, false, false)
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(stream.next().now_or_never().is_none());

    activity.set(1, 1);
    assert_eq!(presence(stream.next().await.unwrap()), at(true, true, true));
    activity.set(1, 0);
    assert_eq!(
        presence(stream.next().await.unwrap()),
        at(true, true, false)
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(stream.next().now_or_never().is_none());

    // Torrent jobs are their own field: the usenet ones stay as they were.
    activity.set(0, 0);
    activity.refresh_torrent_jobs(|| Ok::<_, ()>(true)).unwrap();
    assert_eq!(
        presence(stream.next().await.unwrap()),
        serde_json::json!({ "available": true, "enabled": true, "jobs": false, "running": false, "torrentJobs": true, "torrentRunning": false, "revision": 0 })
    );
    activity.set_torrent_running(true);
    assert_eq!(
        presence(stream.next().await.unwrap()),
        serde_json::json!({ "available": true, "enabled": true, "jobs": false, "running": false, "torrentJobs": true, "torrentRunning": true, "revision": 0 })
    );

    // A job changed while the same kinds are left and run: only the
    // revision moves, and it is sent.
    activity.job_changed(weaver_server_core::posting::UploadChange::Job(1));
    assert_eq!(
        presence(stream.next().await.unwrap()),
        serde_json::json!({ "available": true, "enabled": true, "jobs": false, "running": false, "torrentJobs": true, "torrentRunning": true, "revision": 1 })
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(stream.next().now_or_never().is_none());
}

// A disk figure moving reaches the live metrics and pushes no queue page;
// which job waits on which disk moving pushes the page.
#[tokio::test(start_paused = true)]
async fn a_disk_figure_reaches_the_metrics_and_not_the_queue_page() {
    use weaver_server_core::JobId;
    let h = TestHarness::new().await;
    let held = h.submit_test_nzb("held-by-disk").await;
    let other = h.submit_test_nzb("writing-out").await;
    h.shared_state
        .mark_disk_for_test("/mnt/nas", 28 << 20, 240 << 20, true, &[JobId(held)], &[]);

    let mut metrics = h.schema.execute_stream(
        Request::new(
            "subscription { systemMetricsUpdates { globalState { downloadBlock { \
               diskVolumes { label slow writeRateBytesPerSec waitingBytes } } } } }",
        )
        .data(CallerScope::Read),
    );
    let mut pages = h.schema.execute_stream(
        Request::new(
            "subscription { queuePageUpdates(input: { pageIndex: 0, pageSize: 10 }) { \
               items { id diskWrite { volume slow draining } } } }",
        )
        .data(CallerScope::Read),
    );
    let volumes = |response: graphql_turbo::Response| {
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        serde_json::to_value(&response.data).unwrap()["systemMetricsUpdates"]["globalState"]
            ["downloadBlock"]["diskVolumes"]
            .clone()
    };
    let disk_writes = |response: graphql_turbo::Response| {
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        let mut items = serde_json::to_value(&response.data).unwrap()["queuePageUpdates"]["items"]
            .as_array()
            .unwrap()
            .clone();
        items.sort_by_key(|item| item["id"].as_u64());
        items
            .into_iter()
            .map(|item| item["diskWrite"].clone())
            .collect::<Vec<_>>()
    };
    let nas =
        |slow: bool| serde_json::json!({ "volume": "/mnt/nas", "slow": slow, "draining": !slow });

    assert_eq!(
        volumes(metrics.next().await.unwrap()),
        serde_json::json!([{ "label": "/mnt/nas", "slow": true,
            "writeRateBytesPerSec": 28 << 20, "waitingBytes": 240 << 20 }])
    );
    assert_eq!(
        disk_writes(pages.next().await.unwrap()),
        [nas(true), serde_json::Value::Null]
    );

    // Only the figures move.
    h.shared_state
        .mark_disk_for_test("/mnt/nas", 9 << 20, 300 << 20, true, &[JobId(held)], &[]);
    assert_eq!(
        volumes(metrics.next().await.unwrap()),
        serde_json::json!([{ "label": "/mnt/nas", "slow": true,
            "writeRateBytesPerSec": 9 << 20, "waitingBytes": 300 << 20 }])
    );
    // Which job waits on which disk moves: the page is sent, and it is the
    // first page since the last, so none was sent for the figures alone.
    h.shared_state
        .mark_disk_for_test("/mnt/nas", 9 << 20, 300 << 20, false, &[], &[JobId(other)]);
    assert_eq!(
        disk_writes(pages.next().await.unwrap()),
        [serde_json::Value::Null, nas(false)],
        "the first page after the figures moved is the one for the move"
    );
}

#[tokio::test(start_paused = true)]
async fn system_metrics_updates_share_metrics_snapshot_speed() {
    let h = TestHarness::new().await;
    let query = "subscription { systemMetricsUpdates { metrics { currentDownloadSpeed } } }";
    let mut stream_a = h
        .schema
        .execute_stream(Request::new(query).data(CallerScope::Read));
    let mut stream_b = h
        .schema
        .execute_stream(Request::new(query).data(CallerScope::Read));

    let first_a = stream_a
        .next()
        .await
        .expect("first stream should stay open");
    assert!(first_a.errors.is_empty());
    let first_b = stream_b
        .next()
        .await
        .expect("second stream should stay open");
    assert!(first_b.errors.is_empty());

    publish_live_speed(&h).await;

    async fn next_nonzero_speed<S>(stream: &mut S, label: &str) -> u64
    where
        S: tokio_stream::Stream<Item = graphql_turbo::Response> + Unpin,
    {
        loop {
            let response = stream
                .next()
                .await
                .unwrap_or_else(|| panic!("{label} stream should stay open"));
            assert!(response.errors.is_empty());
            let speed = serde_json::to_value(&response.data).unwrap()["systemMetricsUpdates"]["metrics"]
                ["currentDownloadSpeed"]
                .as_u64()
                .unwrap();
            if speed > 0 {
                return speed;
            }
        }
    }

    let (speed_a, speed_b) = tokio::join!(
        next_nonzero_speed(&mut stream_a, "first subscriber"),
        next_nonzero_speed(&mut stream_b, "second subscriber"),
    );
    assert!(speed_a > 0, "first subscriber should observe live speed");
    assert!(speed_b > 0, "second subscriber should observe live speed");
}

#[tokio::test]
async fn queue_events_replay_buffered_state_change_after_cursor() {
    let h = TestHarness::new().await;
    let item_id = h.submit_test_nzb("event-test").await;
    assert!(
        h.db.list_integration_events_after(None, None, None)
            .unwrap()
            .is_empty()
    );

    let cursor_before = latest_queue_cursor(&h).await;

    let pause = h
        .execute(&format!(
            "mutation {{ pauseQueueItem(id: {item_id}) {{ success }} }}"
        ))
        .await;
    assert!(pause.errors.is_empty());

    let expected_cursor = wait_for_queue_cursor_change(&h, &cursor_before).await;

    let request = Request::new(format!(
        r#"subscription {{
            queueEvents(after: "{}") {{
                cursor
                kind
                itemId
                state
                item {{
                    id
                    state
                    duplicateSummary {{ lifecycle action primaryReason }}
                }}
            }}
        }}"#,
        cursor_before
    ))
    .data(CallerScope::Read);

    let mut stream = h.schema.execute_stream(request);

    let response = stream.next().await.expect("stream should stay open");
    assert!(response.errors.is_empty());
    let data = serde_json::to_value(&response.data).unwrap();
    assert_eq!(
        data["queueEvents"]["kind"].as_str().unwrap(),
        "ITEM_STATE_CHANGED"
    );
    assert_eq!(data["queueEvents"]["itemId"].as_u64().unwrap(), item_id);
    assert_eq!(data["queueEvents"]["state"].as_str().unwrap(), "PAUSED");
    assert_eq!(
        data["queueEvents"]["item"]["duplicateSummary"]["action"].as_str(),
        Some("ACCEPT")
    );
    assert!(data["queueEvents"]["item"]["duplicateSummary"]["primaryReason"].is_null());
    assert_eq!(
        data["queueEvents"]["cursor"].as_str(),
        Some(expected_cursor.as_str())
    );
    assert!(
        h.db.list_integration_events_after(None, None, None)
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn queue_events_enrich_live_item_without_erasing_duplicate_summary() {
    let h = TestHarness::new().await;
    let item_id = h.submit_test_nzb("event-live-duplicate-summary").await;
    let cursor_before = latest_queue_cursor(&h).await;
    let request = Request::new(format!(
        r#"subscription {{
            queueEvents(after: "{cursor_before}") {{
                kind
                itemId
                state
                item {{
                    id
                    duplicateSummary {{ lifecycle action primaryReason }}
                }}
            }}
        }}"#,
    ))
    .data(CallerScope::Read);
    let schema = h.schema.clone();
    let mut stream = schema.execute_stream(request);

    let next_event = async {
        stream
            .next()
            .await
            .expect("queueEvents stream should stay open")
    };
    // queueEvents subscribes before it replays after `cursor_before`, so the
    // pause is delivered whether it lands before or after the stream starts.
    let pause = async {
        h.execute(&format!(
            "mutation {{ pauseQueueItem(id: {item_id}) {{ success }} }}"
        ))
        .await
    };
    let (response, pause) = tokio::join!(next_event, pause);

    assert!(pause.errors.is_empty());
    assert!(response.errors.is_empty());
    let data = serde_json::to_value(&response.data).unwrap();
    assert_eq!(data["queueEvents"]["itemId"].as_u64(), Some(item_id));
    assert_eq!(data["queueEvents"]["state"].as_str(), Some("PAUSED"));
    assert_eq!(
        data["queueEvents"]["item"]["duplicateSummary"]["action"].as_str(),
        Some("ACCEPT")
    );
    assert!(data["queueEvents"]["item"]["duplicateSummary"]["primaryReason"].is_null());
}

#[tokio::test]
async fn queue_events_reject_malformed_cursor() {
    let h = TestHarness::new().await;

    let request = Request::new(
        r#"subscription {
            queueEvents(after: "not-base64") {
                kind
            }
        }"#,
    )
    .data(CallerScope::Read);

    let mut stream = h.schema.execute_stream(request);
    let response = stream
        .next()
        .await
        .expect("stream should yield an error response");

    assert!(!response.errors.is_empty());
    let code = response.errors[0].extensions().get("code");
    assert!(matches!(
        code,
        Some(graphql_turbo::Value::String(value)) if value.as_str() == "CURSOR_INVALID"
    ));
}

#[tokio::test]
async fn job_detail_updates_emit_live_state_changes() {
    let h = TestHarness::new().await;
    let job_id = h.submit_test_nzb("job-detail-updates").await;

    let request = Request::new(format!(
        "subscription {{ jobDetailUpdates(jobId: {job_id}) {{ queueItem {{ id state }} jobTimeline {{ outcome }} jobEvents {{ kind }} }} }}"
    ))
    .data(CallerScope::Read);
    let mut stream = h.schema.execute_stream(request);

    let first = stream.next().await.expect("stream should stay open");
    assert!(first.errors.is_empty());
    let first_data = serde_json::to_value(&first.data).unwrap();
    assert_eq!(
        first_data["jobDetailUpdates"]["queueItem"]["id"].as_u64(),
        Some(job_id)
    );
    assert_eq!(
        first_data["jobDetailUpdates"]["queueItem"]["state"].as_str(),
        Some("QUEUED")
    );
    assert!(
        first_data["jobDetailUpdates"]["jobEvents"]
            .as_array()
            .is_some()
    );

    let pause = h
        .execute(&format!("mutation {{ pauseJob(id: {job_id}) }}"))
        .await;
    assert!(pause.errors.is_empty());

    let second = stream.next().await.expect("stream should stay open");
    assert!(second.errors.is_empty());
    let second_data = serde_json::to_value(&second.data).unwrap();
    assert_eq!(
        second_data["jobDetailUpdates"]["queueItem"]["state"].as_str(),
        Some("PAUSED")
    );
}
