// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::borrow::Cow;
use std::collections::BTreeSet;

use serde_json::{Value, json};
use weaver_server_history::history::cross_seed_sources::{CrossSeedOrigin, CrossSeedSourceKind};
use weaver_server_history::history::nzbget_state::NzbgetMarkStatus;
use weaver_server_jobs::jobs::model::{HistoryStatus, Protocol};
use weaver_server_net::bandwidth::QuotaState;
use weaver_server_net::proxies::route_health::RouteKind;
use weaver_server_settings::settings::model::SeedingAction;

use super::events::{About, EventContext};
use super::facts::*;
use super::handlers::RaisedEvent;
use super::model::{PipelineFailureStage, QueueEvent, ScriptEventLabel, vars};

fn job(protocol: Protocol) -> JobFacts {
    JobFacts {
        job_id: 7,
        name: "disk image".into(),
        category: Some("linux".into()),
        protocol,
        size: 2_048,
        downloaded: 1_024,
        tags: vec!["iso".into(), "weekly".into()],
    }
}

fn torrent() -> TorrentFacts {
    TorrentFacts {
        info_hash: "ab".repeat(20),
        tracker: Some("https://tracker.example:443".into()),
        ratio: 1.5,
    }
}

fn finish() -> JobFinishedFacts {
    JobFinishedFacts {
        status: HistoryStatus::Partial,
        stage: None,
        message: Some("one file is damaged".into()),
        duration: 90,
        output_folder: Some("/done/disk image".into()),
        file_count: None,
    }
}

// `event` with everything a site can say of it.
fn sample(event: QueueEvent) -> EventFacts {
    let nzb = || EventFacts::of_job(job(Protocol::Nzb), None);
    let of_torrent = || EventFacts::of_job(job(Protocol::Torrent), Some(torrent()));
    let deleted = JobDeletedFacts {
        reason: DeletionReason::Manual,
    };
    let marked = JobMarkedFacts {
        mark: NzbgetMarkStatus::Bad,
    };
    let route_name = String::from("Home VPN");
    match event {
        QueueEvent::NzbAdded | QueueEvent::NzbNamed | QueueEvent::NzbDownloaded => nzb(),
        QueueEvent::FileDownloaded
        | QueueEvent::TorrentAdded
        | QueueEvent::TorrentDownloaded
        | QueueEvent::JobAdded
        | QueueEvent::JobDownloaded => of_torrent(),
        QueueEvent::NzbDeleted => nzb().deleted(deleted),
        QueueEvent::TorrentDeleted | QueueEvent::JobDeleted => of_torrent().deleted(deleted),
        QueueEvent::NzbMarked | QueueEvent::TorrentMarked => nzb().marked(marked),
        QueueEvent::JobFinished => of_torrent().finished(
            finish(),
            Some(DeliveredFiles::of(["a.iso".into(), "b.iso".into()])),
        ),
        QueueEvent::UrlCompleted => EventFacts::jobless().url(UrlFacts {
            url: origin("https://user:word@files.example/get?apikey=hidden"),
            status: UrlStatus::ScanFailure,
            category: None,
        }),
        QueueEvent::SeedingFinished => of_torrent().seeding_finished(SeedingFinishedFacts {
            action: SeedingAction::Stop,
        }),
        QueueEvent::SeedingStopped => of_torrent().seeding_stopped(SeedingStoppedFacts {
            reason: StoppedSeeding::Paused,
        }),
        QueueEvent::QuotaNormal | QueueEvent::QuotaTrickle | QueueEvent::QuotaStopped => {
            EventFacts::jobless().quota(QuotaFacts {
                egress_id: 2,
                direction: QuotaDirection::Upload,
                state: QuotaState::Trickle,
            })
        }
        QueueEvent::RouteDown => EventFacts::jobless().route_down(RouteDownFacts {
            egress_id: 2,
            route_kind: RouteKind::WireGuard,
            route_name,
            reason: "the handshake timed out".into(),
        }),
        QueueEvent::RouteUp => EventFacts::jobless().route_up(RouteUpFacts {
            egress_id: 2,
            route_kind: RouteKind::WireGuard,
            route_name,
        }),
        QueueEvent::CrossSeedAdded => of_torrent().cross_seed_added(CrossSeedAddedFacts {
            source_job_id: 41,
            source_kind: CrossSeedSourceKind::Usenet,
            origin: CrossSeedOrigin::Search,
            outcome: CrossSeedStarted::AddedPartly,
        }),
        QueueEvent::CrossSeedFailed => {
            EventFacts::jobless().cross_seed_failed(CrossSeedFailedFacts {
                info_hash: Some("0123456789abcdef0123456789abcdef01234567".into()),
                source_job_id: Some(41),
                source_kind: Some(CrossSeedSourceKind::Torrent),
                origin: CrossSeedOrigin::Feed,
                outcome: CrossSeedFault::NotATorrent,
            })
        }
    }
}

fn message(event: QueueEvent, facts: &ToldFacts) -> EventMessage<'_> {
    EventMessage {
        event,
        raised_at_ms: 1_766_000_000_000,
        delivery_id: "script-event-1",
        facts,
    }
}

#[test]
fn an_event_time_is_written_to_the_second_in_utc() {
    let facts = sample(QueueEvent::JobFinished).told().unwrap();
    for (raised_at_ms, expected) in [
        (1_767_323_045_000, "2026-01-02T03:04:05Z"),
        (1_767_323_045_999, "2026-01-02T03:04:05Z"),
        (i64::MAX, "1970-01-01T00:00:00Z"),
    ] {
        let message = EventMessage {
            raised_at_ms,
            ..message(QueueEvent::JobFinished, &facts)
        };
        assert_eq!(message.fact("time"), Some(FactValue::Text(expected.into())));
    }
}

// The names an editor offers for an event are the facts the event says, and
// each reads as the kind it is listed with.
#[test]
fn the_facts_listed_for_an_event_are_the_ones_it_says() {
    for event in QueueEvent::ALL {
        let told = sample(event).told().unwrap();
        let listed = fact_names(event);
        let names: BTreeSet<_> = listed.iter().map(|(name, _)| name.to_string()).collect();
        assert_eq!(names.len(), listed.len(), "{event:?} lists a name twice");
        let Value::Object(said) = serde_json::to_value(&told).unwrap() else {
            panic!("facts are kept by name");
        };
        let said: BTreeSet<_> = said
            .keys()
            .cloned()
            .chain(["event", "time", "delivery_id"].map(String::from))
            .collect();
        assert_eq!(said, names, "{event:?}");
        let message = message(event, &told);
        for (name, kind) in listed {
            let value = message.fact(name).unwrap();
            match kind {
                FactKind::Text => assert!(matches!(value, FactValue::Text(_)), "{name}"),
                FactKind::List => assert!(matches!(value, FactValue::List(_)), "{name}"),
            }
        }
    }
}

#[test]
fn the_default_message_says_everything_but_the_names_of_the_files() {
    let told = sample(QueueEvent::JobFinished).told().unwrap();
    let body: Value = serde_json::from_str(
        &message(QueueEvent::JobFinished, &told)
            .default_body()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        body,
        json!({
            "version": 1,
            "event": "JOB_FINISHED",
            "time": "2025-12-17T19:33:20Z",
            "delivery_id": "script-event-1",
            "job_id": 7,
            "name": "disk image",
            "category": "linux",
            "protocol": "torrent",
            "size": 2048,
            "downloaded": 1024,
            "tags": ["iso", "weekly"],
            "info_hash": "ab".repeat(20),
            "tracker": "https://tracker.example:443",
            "ratio": 1.5,
            "status": "partial",
            "stage": null,
            "message": "one file is damaged",
            "duration": 90,
            "output_folder": "/done/disk image",
            "file_count": 2,
        })
    );
}

// The words a receiver compares, for each family that has some.
#[test]
fn typed_facts_are_told_in_their_own_words() {
    let said = |event, name| {
        let told = sample(event).told().unwrap();
        match message(event, &told).fact(name) {
            Some(FactValue::Text(text)) => text.into_owned(),
            other => panic!("{name} of {event:?}: {other:?}"),
        }
    };
    assert_eq!(said(QueueEvent::NzbAdded, "protocol"), "nzb");
    assert_eq!(said(QueueEvent::NzbDeleted, "reason"), "manual");
    assert_eq!(said(QueueEvent::NzbMarked, "mark"), "bad");
    assert_eq!(said(QueueEvent::UrlCompleted, "status"), "scan_failure");
    assert_eq!(said(QueueEvent::SeedingFinished, "action"), "stop");
    assert_eq!(said(QueueEvent::SeedingStopped, "reason"), "paused");
    assert_eq!(said(QueueEvent::QuotaTrickle, "direction"), "upload");
    assert_eq!(said(QueueEvent::QuotaTrickle, "state"), "trickle");
    assert_eq!(said(QueueEvent::RouteUp, "route_kind"), "wireguard");
    let added = QueueEvent::CrossSeedAdded;
    assert_eq!(said(added, "source_job_id"), "41");
    assert_eq!(said(added, "source_kind"), "usenet");
    assert_eq!(said(added, "origin"), "search");
    assert_eq!(said(added, "outcome"), "added_partly");
    let failed = QueueEvent::CrossSeedFailed;
    assert_eq!(said(failed, "source_kind"), "torrent");
    assert_eq!(said(failed, "origin"), "feed");
    assert_eq!(said(failed, "outcome"), "not_a_torrent");
}

// An address says where it is and nothing of who asked: no user, password,
// path or query.
#[test]
fn an_address_is_told_as_its_origin_alone() {
    let told = sample(QueueEvent::UrlCompleted).told().unwrap();
    assert_eq!(
        message(QueueEvent::UrlCompleted, &told).fact("url"),
        Some(FactValue::Text(Cow::Borrowed("https://files.example:443")))
    );
    let kept = serde_json::to_string(&told).unwrap();
    for secret in ["user", "word", "get", "apikey", "hidden"] {
        assert!(!kept.contains(secret), "{secret} in {kept}");
    }
    assert_eq!(
        origin("udp://tracker.example:6969/passkey/announce").as_deref(),
        Some("udp://tracker.example:6969")
    );
    assert_eq!(origin("not an address"), None);
    assert_eq!(origin("magnet:?xt=urn:btih:00"), None);
}

// A fact the event can have and this one does not is empty; one no such
// event has is none.
#[test]
fn a_fact_left_unsaid_is_empty_and_an_unknown_one_is_none() {
    let told = EventFacts::of_job(job(Protocol::Nzb), None)
        .finished(finish(), None)
        .told()
        .unwrap();
    let message = message(QueueEvent::JobFinished, &told);
    let empty = Some(FactValue::Text(Cow::Borrowed("")));
    assert_eq!(message.fact("ratio"), empty);
    assert_eq!(message.fact("stage"), empty);
    assert_eq!(message.fact("file_count"), empty);
    assert_eq!(message.fact("files"), Some(FactValue::List(Vec::new())));
    assert_eq!(message.fact("mark"), None);
    assert_eq!(message.fact("nonsense"), None);
}

fn files_told(names: Vec<String>) -> (Value, usize) {
    let told = EventFacts::of_job(job(Protocol::Nzb), None)
        .finished(finish(), Some(DeliveredFiles::of(names)))
        .told()
        .unwrap();
    let told = serde_json::to_value(told).unwrap();
    let named = told["files"].as_array().unwrap().len();
    (told["file_count"].clone(), named)
}

// Every file is counted; as many are named as fit both bounds, and none
// after the first left out.
#[test]
fn the_files_named_are_bounded_and_all_are_counted() {
    let many = (0..FILES_NAMED + 5).map(|at| format!("{at}")).collect();
    assert_eq!(files_told(many), (json!(FILES_NAMED + 5), FILES_NAMED));
    let long = vec!["a".repeat(FILE_NAMES_BYTES - 1), "bb".into(), "c".into()];
    assert_eq!(files_told(long), (json!(3), 1));
    let exact = vec!["a".repeat(FILE_NAMES_BYTES - 1), "b".into()];
    assert_eq!(files_told(exact), (json!(2), 2));
}

// A script is handed a finished job's end in its variables, as its folder
// and name already are.
#[test]
fn a_finished_jobs_end_is_in_its_scripts_variables() {
    let raised = RaisedEvent::of_job(
        EventContext {
            about: About::Other,
            job_id: Some(7),
            event: ScriptEventLabel::Queue(QueueEvent::JobFinished),
            category: None,
            cwd: Default::default(),
            env: Default::default(),
            facts: Default::default(),
            instances: None,
            scratch: None,
        },
        job(Protocol::Nzb),
        None,
    )
    .finished(
        JobFinishedFacts {
            status: HistoryStatus::Failed,
            stage: Some(PipelineFailureStage::Extract),
            ..finish()
        },
        None,
    );
    let env = &raised.context.env;
    assert_eq!(env[vars::JOB_STATUS], "failed");
    assert_eq!(env[vars::JOB_STAGE], PipelineFailureStage::Extract.as_str());
    assert_eq!(env[vars::JOB_MESSAGE], "one file is damaged");
    assert_eq!(env[vars::JOB_SIZE], "2048");
    assert_eq!(env[vars::JOB_DURATION], "90");
}

// What a waiting call keeps reads back as the facts it was written from.
#[test]
fn stored_facts_read_back_as_they_were() {
    for event in QueueEvent::ALL {
        let facts = sample(event);
        let stored = facts.stored().unwrap();
        assert_eq!(
            EventFacts::read_stored(&stored).unwrap(),
            facts,
            "{event:?}"
        );
    }
    for kind in RouteKind::ALL {
        assert_eq!(RouteKind::parse(kind.as_str()), Some(kind));
    }
}

// Damaged facts, or ones of another format, are an error and never a panic.
#[test]
fn stored_facts_that_cannot_be_read_are_refused() {
    let stored = sample(QueueEvent::JobFinished).stored().unwrap();
    assert!(matches!(
        EventFacts::read_stored(&[]),
        Err(StoredFactsError::Format(None))
    ));
    let mut other = stored.clone();
    other[0] = 9;
    assert!(matches!(
        EventFacts::read_stored(&other),
        Err(StoredFactsError::Format(Some(9)))
    ));
    for end in 1..stored.len() {
        assert!(matches!(
            EventFacts::read_stored(&stored[..end]),
            Err(StoredFactsError::Damaged)
        ));
    }
}

#[test]
fn facts_past_what_an_event_may_say_are_not_stored() {
    let mut job = job(Protocol::Nzb);
    job.name = "n".repeat(STORED_FACTS_BYTES);
    assert!(matches!(
        EventFacts::of_job(job, None).stored(),
        Err(StoredFactsError::TooLarge(_))
    ));
}

// The most of a failure's words are told that fit, never part of a character.
#[test]
fn a_failures_words_are_cut_between_characters() {
    let finish = JobFinishedFacts {
        message: Some(format!("{}\u{e9}more", "a".repeat(FAILURE_WORDS_BYTES - 1))),
        ..finish()
    }
    .bounded();
    assert_eq!(finish.message.unwrap(), "a".repeat(FAILURE_WORDS_BYTES - 1));
}
