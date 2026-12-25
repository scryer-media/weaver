// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_server_history::history::event_kind::{EventKind, StoredEventKind};

#[test]
fn insert_and_load_events() {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_event(1, 1000, EventKind::JobCreated, "test: 5 files", None)
        .unwrap();
    db.insert_job_event(
        1,
        1001,
        EventKind::FileComplete,
        "data.rar: 1000 bytes",
        Some("1:0"),
    )
    .unwrap();
    db.insert_job_event(2, 1002, EventKind::JobCreated, "other job", None)
        .unwrap();

    let events = db.get_job_events(1).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].kind, EventKind::JobCreated.into());
    assert_eq!(events[1].kind, EventKind::FileComplete.into());
    assert_eq!(events[1].file_id.as_deref(), Some("1:0"));

    // Job 2 has its own events.
    let events2 = db.get_job_events(2).unwrap();
    assert_eq!(events2.len(), 1);
}

#[test]
fn batch_insert_events() {
    let db = Database::open_in_memory().unwrap();
    let events = vec![
        JobEvent {
            job_id: 1,
            timestamp: 1000,
            kind: EventKind::JobCreated.into(),
            message: "created".to_string(),
            file_id: None,
        },
        JobEvent {
            job_id: 1,
            timestamp: 1001,
            kind: EventKind::FileComplete.into(),
            message: "done".to_string(),
            file_id: Some("1:0".to_string()),
        },
    ];
    db.insert_job_events(&events).unwrap();
    assert_eq!(db.get_job_events(1).unwrap().len(), 2);
}

#[test]
fn batch_insert_events_preserves_order_across_chunks() {
    let db = Database::open_in_memory().unwrap();
    let events = (0..250)
        .map(|index| JobEvent {
            job_id: 1,
            timestamp: 1000 + index,
            kind: StoredEventKind::of_stored(format!("EVENT_{index:03}")),
            message: format!("message {index}"),
            file_id: Some(format!("1:{index}")),
        })
        .collect::<Vec<_>>();

    db.insert_job_events(&events).unwrap();

    let loaded = db.get_job_events(1).unwrap();
    assert_eq!(loaded.len(), events.len());
    for (index, event) in loaded.iter().enumerate() {
        assert_eq!(event.kind.as_str(), format!("EVENT_{index:03}"));
        assert_eq!(
            event.file_id.as_deref(),
            Some(format!("1:{index}").as_str())
        );
    }
}

#[test]
#[ignore = "performance guard; run explicitly when comparing DB write throughput"]
fn perf_insert_10k_job_events() {
    let db = Database::open_in_memory().unwrap();
    let events = (0..10_000)
        .map(|index| JobEvent {
            job_id: 1,
            timestamp: 1000 + index,
            kind: StoredEventKind::of_stored("PROGRESS"),
            message: format!("message {index}"),
            file_id: Some(format!("1:{index}")),
        })
        .collect::<Vec<_>>();

    let started = std::time::Instant::now();
    db.insert_job_events(&events).unwrap();
    let elapsed = started.elapsed();

    eprintln!(
        "insert_job_events: {} rows in {:?} ({:.0} rows/sec)",
        events.len(),
        elapsed,
        events.len() as f64 / elapsed.as_secs_f64()
    );
}

#[test]
fn delete_events() {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_event(1, 1000, EventKind::JobCreated, "test", None)
        .unwrap();
    db.insert_job_event(1, 1001, EventKind::FileComplete, "done", None)
        .unwrap();
    db.delete_job_events(1).unwrap();
    assert!(db.get_job_events(1).unwrap().is_empty());
}

#[test]
fn get_job_events_latest_caps_and_keeps_ascending_order() {
    let db = Database::open_in_memory().unwrap();
    let events = (0..500)
        .map(|index| JobEvent {
            job_id: 1,
            timestamp: 1000 + index,
            kind: StoredEventKind::of_stored(format!("EVENT_{index:03}")),
            message: format!("message {index}"),
            file_id: Some(format!("1:{index}")),
        })
        .collect::<Vec<_>>();
    db.insert_job_events(&events).unwrap();
    // An unrelated job's events must not leak into the capped read.
    db.insert_job_event(
        2,
        9999,
        StoredEventKind::of_stored("OTHER"),
        "other job",
        None,
    )
    .unwrap();

    let latest = db.get_job_events_latest(1, 100).unwrap();
    // Only the newest `cap` rows are returned.
    assert_eq!(latest.len(), 100);
    // The returned slice is oldest-first (ascending id), so it must be the tail
    // of the full log: events 400..=499.
    for (offset, event) in latest.iter().enumerate() {
        let index = 400 + offset;
        assert_eq!(event.kind.as_str(), format!("EVENT_{index:03}"));
        assert_eq!(event.timestamp, 1000 + index as i64);
    }
    assert_eq!(latest.first().unwrap().kind.as_str(), "EVENT_400");
    assert_eq!(latest.last().unwrap().kind.as_str(), "EVENT_499");
}

#[test]
fn get_job_events_latest_returns_all_when_under_cap() {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_event(1, 1000, EventKind::JobCreated, "test", None)
        .unwrap();
    db.insert_job_event(1, 1001, EventKind::FileComplete, "done", Some("1:0"))
        .unwrap();

    let latest = db.get_job_events_latest(1, 2000).unwrap();
    let full = db.get_job_events(1).unwrap();
    assert_eq!(latest.len(), full.len());
    for (a, b) in latest.iter().zip(full.iter()) {
        assert_eq!(a.kind, b.kind);
        assert_eq!(a.timestamp, b.timestamp);
        assert_eq!(a.file_id, b.file_id);
    }
    // Empty job yields an empty tail.
    assert!(db.get_job_events_latest(99, 2000).unwrap().is_empty());
}

#[test]
fn events_of_kinds_are_every_matching_event_oldest_first() {
    let db = Database::open_in_memory().unwrap();
    let kinds = [
        EventKind::JobCreated,
        EventKind::ScriptOutput,
        EventKind::JobCompleted,
        EventKind::ScriptOutput,
    ];
    let mut events: Vec<JobEvent> = (0..3000)
        .map(|index| JobEvent {
            job_id: 7,
            timestamp: 1000 + index as i64,
            kind: kinds[index % kinds.len()].into(),
            message: format!("event {index}"),
            file_id: None,
        })
        .collect();
    events.push(JobEvent {
        job_id: 8,
        timestamp: 9000,
        kind: EventKind::JobCreated.into(),
        message: "other job".to_string(),
        file_id: None,
    });
    db.insert_job_events(&events).unwrap();

    let read = db
        .get_job_events_of_kinds(7, &[EventKind::JobCreated, EventKind::JobCompleted])
        .unwrap();
    let expected: Vec<String> = events
        .iter()
        .filter(|event| event.job_id == 7 && event.kind != EventKind::ScriptOutput.into())
        .map(|event| event.message.clone())
        .collect();
    assert_eq!(
        read.iter()
            .map(|event| event.message.clone())
            .collect::<Vec<_>>(),
        expected
    );
    assert!(db.get_job_events_of_kinds(7, &[]).unwrap().is_empty());
}
