// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::history::event_kind::StoredEventKind;
use crate::history::timeline::HistoryTimelineQueries;
use crate::jobs::JobsSupportFactsPersistenceQueries;
use crate::jobs::job_failure::JobFailureCode;
use crate::jobs::model::HistoryStatus;
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::jobs::repository::JobsRepositoryQueries;
use std::path::PathBuf;

use super::*;
use crate::jobs::model::{DownloadState, PostState, RunState, TerminalDiscard};
use crate::jobs::server_attribution::JobServerAttribution;
use crate::{ActiveJob, JobStatus};

const NOW: u64 = 1_767_225_600;
const SENTINEL: &str = "qvzsentinel";

const ENVIRONMENT: ReportEnvironment = ReportEnvironment {
    weaver_version: "9.9.9",
    datastore: SqlEngine::Sqlite,
    os: "testos",
    arch: "testarch",
    hardware_profile: Some("balanced"),
};

// An NZB whose every free-text field carries the sentinel.
fn sentinel_nzb() -> Vec<u8> {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <head>
    <meta type="title">{s} title</meta>
    <meta type="password">{s}</meta>
  </head>
  <file poster="{s}@{s}.invalid" date="1767000000" subject="[1/2] - &quot;{s}.part1.rar&quot; yEnc (1/2) 2000">
    <groups><group>alt.binaries.{s}</group></groups>
    <segments>
      <segment bytes="1000" number="1">{s}-1@{s}.invalid</segment>
      <segment bytes="1000" number="2">{s}-2@{s}.invalid</segment>
    </segments>
  </file>
  <file poster="{s}@{s}.invalid" date="1767000000" subject="[2/2] - &quot;{s}.par2&quot; yEnc (1/1)">
    <groups><group>alt.binaries.{s}</group></groups>
    <segments>
      <segment bytes="100" number="1">{s}-3@{s}.invalid</segment>
    </segments>
  </file>
</nzb>"#,
        s = SENTINEL
    )
    .into_bytes()
}

fn active_job(id: u64) -> ActiveJob {
    ActiveJob {
        job_id: JobId(id),
        nzb_hash: [0x11; 32],
        nzb_path: PathBuf::from(format!("/srv/{SENTINEL}/{id}.nzb")),
        nzb_zstd: crate::ingest::compress_nzb_bytes(&sentinel_nzb()).unwrap(),
        output_dir: Location::local(PathBuf::from(format!("/srv/{SENTINEL}/out"))),
        created_at: 1_767_000_000,
        category: Some(SENTINEL.to_string()),
        metadata: vec![(SENTINEL.to_string(), SENTINEL.to_string())],
        status: crate::jobs::model::ActiveStatus::Downloading,
        download_state: crate::jobs::model::DownloadState::Downloading,
        post_state: crate::jobs::model::PostState::Idle,
        run_state: crate::jobs::model::RunState::Active,
        paused_resume_status: None,
        paused_resume_download_state: None,
        paused_resume_post_state: None,
        password_override: Some(SENTINEL.to_string()),
        supplied_password_candidates: Vec::new(),
    }
}

fn record_events(db: &Database, job_id: u64, kinds: &[&str]) {
    for (index, kind) in kinds.iter().enumerate() {
        db.insert_job_event(
            job_id,
            1_767_000_000 + index as i64,
            StoredEventKind::of_stored(*kind),
            &format!("{SENTINEL} message for {kind}"),
            Some(SENTINEL),
        )
        .unwrap();
    }
}

fn assert_redacted(report: &SupportReport) {
    for (form, body) in [("text", &report.text), ("json", &report.json)] {
        let lower = body.to_ascii_lowercase();
        assert!(
            !lower.contains(SENTINEL),
            "{form} leaks the sentinel:\n{body}"
        );
        assert!(!lower.contains("/srv"), "{form} leaks a path:\n{body}");
        assert!(!lower.contains(".invalid"), "{form} leaks a host:\n{body}");
    }
    for line in report.text.lines() {
        assert!(line.len() <= MAX_COLUMNS, "too wide: {line:?}");
    }
}

#[test]
fn history_report_carries_the_outcome_and_no_names() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&active_job(7)).unwrap();
    record_events(
        &db,
        7,
        &[
            "JobCreated",
            "FileMissing",
            "JobVerificationComplete",
            "RepairStarted",
            "RepairFailed",
            "JobFailed",
        ],
    );
    let mut attribution = JobServerAttribution::default();
    attribution.note_article(2, 1_000);
    attribution.note_article(5, 2_000);
    attribution.note_article(5, 2_000);
    db.archive_job(
        JobId(7),
        &JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: crate::jobs::Protocol::Nzb,
            job_id: 7,
            job_hash: None,
            name: SENTINEL.to_string(),
            status: HistoryStatus::Failed,
            failure_cause: Some(JobFailureCode::RepairFailed.into()),
            error_message: Some(format!("PAR2 repair failed for {SENTINEL}.part1.rar")),
            total_bytes: 2_100,
            downloaded_bytes: 1_100,
            optional_recovery_bytes: 100,
            optional_recovery_downloaded_bytes: 100,
            failed_bytes: 1_000,
            health: 523,
            category: Some(SENTINEL.to_string()),
            output_dir: Some(format!("/srv/{SENTINEL}/out")),
            nzb_path: Some(format!("/srv/{SENTINEL}/7.nzb")),
            created_at: 1_767_000_000,
            completed_at: 1_767_000_090,
            metadata: [(SENTINEL.to_string(), SENTINEL.to_string())].into(),
            server_attribution: attribution.to_storage_json(),
            archived_at: None,
        },
    )
    .unwrap();

    let report = build_job_support_report(&db, None, None, 7, &ENVIRONMENT, NOW).unwrap();
    assert_redacted(&report);

    let json: weaver_json::Value = weaver_json::from_str(&report.json).unwrap();
    let job = &json["job"];
    assert_eq!(job["source"], "history");
    assert_eq!(job["status"], "failed");
    assert_eq!(job["failure"], "repair");
    assert_eq!(job["repair"], "failed");
    assert_eq!(job["extraction"], "not_run");
    assert_eq!(job["files_reported_missing"], 1);
    assert_eq!(job["verification_runs"], 1);
    assert_eq!(job["health"], 523);
    assert_eq!(job["run_secs"], 90);
    assert_eq!(job["output"]["kind"], "absolute");
    assert_eq!(job["output"]["components"], 3);
    assert_eq!(job["providers"][0]["server"], "s5");
    assert_eq!(job["providers"][0]["articles"], 2);
    assert_eq!(job["providers"][1]["server"], "s2");
    assert_eq!(json["environment"]["datastore"], "sqlite");
    assert_eq!(json["nzb"]["identity"]["weaver_version"], "9.9.9");
    assert!(report.text.contains("verdict repair"));
    assert!(report.text.contains("env weaver 9.9.9  db sqlite"));
}

fn live_info(id: u64) -> JobInfo {
    JobInfo {
        send_wait: None,
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: JobId(id),
        job_hash: None,
        name: SENTINEL.to_string(),
        status: JobStatus::Extracting,
        download_state: DownloadState::Complete,
        finalizing_download: false,
        fetching_repair_data: false,
        post_state: PostState::Extracting,
        run_state: RunState::Active,
        progress: 0.5,
        total_bytes: 2_100,
        downloaded_bytes: 2_100,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        phase_progress: Vec::new(),
        failed_bytes: 0,
        health: 1000,
        critical_health: None,
        feed_stop: None,
        terminal_discards: vec![TerminalDiscard {
            file_index: 1,
            filename: format!("{SENTINEL}.par2"),
            kind: TerminalDiscardKind::UnneededRecoveryVolume,
            bytes: 100,
        }],
        total_files: 2,
        completed_files: 2,
        remaining_par_files: 0,
        file_remaining_bytes: Vec::new(),
        file_parked_bytes: Vec::new(),
        remaining_bytes: 0,
        wanted_bytes: 0,
        password: Some(SENTINEL.to_string()),
        category: None,
        metadata: vec![(SENTINEL.to_string(), SENTINEL.to_string())].into(),
        output_dir: Some(format!("C:\\{SENTINEL}\\out")),
        failure_cause: None,
        error: None,
        download_wait_reason: Some(crate::jobs::wait_reason::WaitReason::TorrentDetail(
            crate::jobs::wait_reason::TorrentSays::new(
                crate::torrents::status::TorrentDetail::said(SENTINEL),
            ),
        )),
        download_retry_at_epoch_ms: None,
        server_attribution: Vec::new(),
        disk_need_bytes: None,
        disk_free_bytes: None,
        created_at_epoch_ms: 0.0,
    }
}

#[test]
fn live_report_reads_queue_state() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&active_job(3)).unwrap();
    record_events(
        &db,
        3,
        &[
            "ExtractionReady",
            "ExtractionMemberFailed",
            "ExtractionComplete",
        ],
    );
    let info = live_info(3);

    let report = build_job_support_report(&db, Some(info), None, 3, &ENVIRONMENT, NOW).unwrap();
    assert_redacted(&report);
    let json: weaver_json::Value = weaver_json::from_str(&report.json).unwrap();
    let job = &json["job"];
    assert_eq!(job["source"], "queue");
    assert_eq!(job["status"], "extracting");
    assert_eq!(job["download_state"], "complete");
    assert_eq!(job["extraction"], "complete");
    assert_eq!(job["extraction_member_failures"], 1);
    assert_eq!(job["password_supplied"], true);
    assert_eq!(job["output"]["kind"], "windows_drive");
    assert_eq!(job["discards"][0]["kind"], "unneeded_recovery_volume");
    assert!(report.text.contains("servers: none attributed"));
}

#[test]
fn missing_job_and_missing_nzb_are_distinct_errors() {
    let db = Database::open_in_memory().unwrap();
    assert!(matches!(
        build_job_support_report(&db, None, None, 99, &ENVIRONMENT, NOW),
        Err(SupportReportError::NotFound(99))
    ));
}

#[test]
fn standalone_analysis_has_no_job_section() {
    let report = analyze_nzb_bytes(&sentinel_nzb(), &ENVIRONMENT, NOW).unwrap();
    assert_redacted(&report);
    let json: weaver_json::Value = weaver_json::from_str(&report.json).unwrap();
    assert!(json["job"].is_null());
    assert!(!report.text.contains("job ("));
    assert!(matches!(
        analyze_nzb_bytes(b"not xml at all <", &ENVIRONMENT, NOW),
        Err(SupportReportError::Parse(_))
    ));
}

#[test]
fn each_failure_code_reduces_to_a_cause() {
    for (code, verdict) in [
        (JobFailureCode::OperatorCancelled, "cancelled"),
        (JobFailureCode::PasswordRequired, "password"),
        (JobFailureCode::RepairFailed, "repair"),
        (JobFailureCode::ExtractionLimit, "extraction"),
        (JobFailureCode::DiskFull, "disk"),
        (JobFailureCode::ScriptsFailed, "script"),
        (JobFailureCode::CorruptArticles, "checksum"),
        (JobFailureCode::MissingArticles, "missing_articles"),
        (JobFailureCode::RemovedAsDuplicate, "duplicate"),
        (JobFailureCode::TorrentFailed, "other"),
        (JobFailureCode::Unrecorded, "other"),
        (JobFailureCode::TorrentMetadataMissing, "metadata"),
        (JobFailureCode::TorrentInvalid, "metadata"),
        (JobFailureCode::TorrentConflict, "duplicate"),
        (JobFailureCode::TorrentFolderUnusable, "disk"),
        (JobFailureCode::TorrentTrackerFailed, "tracker"),
        (JobFailureCode::TorrentNoRoute, "route"),
        (JobFailureCode::TorrentSessionFailed, "session"),
        (JobFailureCode::SecretUnreadable, "secret"),
    ] {
        assert_eq!(FailureVerdict::of(code).as_str(), verdict, "{code:?}");
    }
}

// A row's cause is the code it keeps. What its message says does not count.
#[test]
fn a_history_row_is_judged_by_its_code_and_not_its_words() {
    let mut row = history_row(3, HistoryStatus::Failed);
    row.error_message = Some("wrong password for archive".to_owned());
    assert_eq!(
        FailureVerdict::of_history(&row),
        Some(FailureVerdict::Other)
    );
    row.failure_cause = Some(JobFailureCode::DiskFull.into());
    assert_eq!(FailureVerdict::of_history(&row), Some(FailureVerdict::Disk));
    row.status = HistoryStatus::Cancelled;
    assert_eq!(
        FailureVerdict::of_history(&row),
        Some(FailureVerdict::Cancelled)
    );
    let mut whole = history_row(4, HistoryStatus::Complete);
    whole.error_message = Some("cancelled".to_owned());
    assert_eq!(FailureVerdict::of_history(&whole), None);
}

fn history_row(id: u64, status: HistoryStatus) -> JobHistoryRow {
    JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: id,
        job_hash: None,
        name: SENTINEL.to_string(),
        status,
        failure_cause: None,
        error_message: None,
        total_bytes: 2_100,
        downloaded_bytes: 2_100,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: None,
        nzb_path: None,
        created_at: 1_767_000_000,
        completed_at: 1_767_000_090,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    }
}

#[test]
fn demotion_and_gaps_reach_the_report_and_survive_the_archive() {
    use crate::jobs::support_facts::{GapKind, GapPosition, JobSupportFacts};

    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&active_job(11)).unwrap();
    let mut facts = JobSupportFacts::default();
    facts.note_demotion(
        GiveUpReason::Unrepairable,
        ActiveStatus::Downloading,
        NOW - 7_200,
    );
    facts.note_demotion(GiveUpReason::Encrypted, ActiveStatus::Repairing, NOW - 60);
    facts.note_gap(GapKind::Failed, GapPosition(0, 0));
    facts.note_gap_servers([7]);
    for segment in 0..20 {
        facts.note_gap(GapKind::Missing, GapPosition(2, 40 - segment));
        facts.note_gap_servers([4, 7]);
    }
    db.save_active_support_facts(vec![(JobId(11), facts.to_storage_json())])
        .unwrap();

    // Live: read from the active row.
    let live =
        build_job_support_report(&db, Some(live_info(11)), None, 11, &ENVIRONMENT, NOW).unwrap();
    assert_redacted(&live);
    assert!(
        live.text
            .contains("demoted unrepairable  in downloading  sets 2  2h ago"),
        "{}",
        live.text
    );

    // Finished: the archive copies the column onto the history row.
    db.archive_job(JobId(11), &history_row(11, HistoryStatus::Failed))
        .unwrap();
    let report = build_job_support_report(&db, None, None, 11, &ENVIRONMENT, NOW).unwrap();
    assert_redacted(&report);
    let json: weaver_json::Value = weaver_json::from_str(&report.json).unwrap();
    let job = &json["job"];
    assert_eq!(job["source"], "history");
    assert_eq!(job["demotion"]["reason"], "unrepairable");
    assert_eq!(job["demotion"]["stage"], "downloading");
    assert_eq!(job["demotion"]["sets"], 2);
    assert_eq!(job["demotion"]["age_secs"], 7_200);
    assert_eq!(job["gaps"]["missing"], 20);
    assert_eq!(job["gaps"]["failed"], 1);
    assert_eq!(job["gaps"]["servers"][0]["server"], "s7");
    assert_eq!(job["gaps"]["servers"][0]["refused"], 21);
    assert_eq!(job["gaps"]["servers"][1]["server"], "s4");
    let sample = job["gaps"]["sample"].as_array().unwrap();
    assert_eq!(sample.len(), 16);
    assert_eq!(sample[0], "f01#1");
    assert_eq!(sample[1], "f03#27");
    assert!(
        report
            .text
            .contains("  gaps missing 20  failed 1  refused s7 21 s4 20"),
        "{}",
        report.text
    );
    assert!(
        report.text.contains("  gap at f01#1 f03#27"),
        "{}",
        report.text
    );
    assert!(report.text.contains("(first 16 of 21)"), "{}", report.text);
}

#[test]
fn a_job_without_facts_reports_no_demotion_or_gap_lines() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&active_job(12)).unwrap();
    db.archive_job(JobId(12), &history_row(12, HistoryStatus::Complete))
        .unwrap();
    let report = build_job_support_report(&db, None, None, 12, &ENVIRONMENT, NOW).unwrap();
    let json: weaver_json::Value = weaver_json::from_str(&report.json).unwrap();
    assert!(json["job"]["demotion"].is_null());
    assert!(json["job"]["gaps"].is_null());
    assert!(!report.text.contains("demoted"));
    assert!(!report.text.contains("gap"));
}

#[test]
fn a_hand_edited_row_cannot_carry_names_into_the_report() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&active_job(13)).unwrap();
    let raw = format!(r#"{{"d":{{"r":"{SENTINEL}.part01.rar","s":"{SENTINEL}","t":1}}}}"#);
    db.save_active_support_facts(vec![(JobId(13), Some(raw))])
        .unwrap();
    let report =
        build_job_support_report(&db, Some(live_info(13)), None, 13, &ENVIRONMENT, NOW).unwrap();
    assert_redacted(&report);
    assert!(
        report.text.contains("demoted unknown  in other"),
        "{}",
        report.text
    );
}

// The reason goes from the run that gave the archive back to the report.
#[tokio::test]
async fn a_job_whose_archive_is_given_back_reports_it() {
    use weaver_server_pipeline::pipeline::tests::engines::harness::{
        JOB, Post, Scenario, run_then,
    };
    use weaver_server_pipeline::pipeline::tests::engines::stream_fixtures::{prose, tar};

    // The tar's header checksum does not match, so its walk is refused.
    let mut bytes = tar(&[("lantern.mkv", prose())]);
    bytes[0] ^= 0x5a;
    let mut reported = None;
    run_then(
        &Scenario::new(vec![Post::plain("lantern.tar", bytes)]),
        async |pipeline, _| {
            reported = Some(
                build_job_support_report(&pipeline.db, None, None, JOB.0, &ENVIRONMENT, NOW)
                    .unwrap(),
            );
        },
    )
    .await;
    let report = reported.unwrap();
    let json: weaver_json::Value = weaver_json::from_str(&report.json).unwrap();
    assert_eq!(json["job"]["source"], "history");
    assert_eq!(
        json["job"]["demotion"]["reason"], "unrepairable",
        "{}",
        report.text
    );
    assert_eq!(json["job"]["demotion"]["sets"], 1);
    assert!(
        report.text.contains("  demoted unrepairable  in "),
        "{}",
        report.text
    );
}

// A row the engine before the graph wrote keeps its own reason.
#[test]
fn a_reason_of_the_removed_engine_is_reported_as_stored() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&active_job(15)).unwrap();
    let raw = r#"{"d":{"r":"par2_damaged","s":"repairing","t":1767225540,"n":1}}"#;
    db.save_active_support_facts(vec![(JobId(15), Some(raw.into()))])
        .unwrap();
    let report =
        build_job_support_report(&db, Some(live_info(15)), None, 15, &ENVIRONMENT, NOW).unwrap();
    assert!(
        report
            .text
            .contains("  demoted par2_damaged  in repairing  sets 1"),
        "{}",
        report.text
    );
}

// A finished job the scheduler still caches is reported from history, where
// its NZB now lives.
#[test]
fn a_cached_finished_job_reports_from_history() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&active_job(14)).unwrap();
    db.archive_job(JobId(14), &history_row(14, HistoryStatus::Failed))
        .unwrap();
    let report =
        build_job_support_report(&db, Some(live_info(14)), None, 14, &ENVIRONMENT, NOW).unwrap();
    assert_redacted(&report);
    let json: weaver_json::Value = weaver_json::from_str(&report.json).unwrap();
    assert_eq!(json["job"]["source"], "history");
    assert_eq!(json["job"]["status"], "failed");
}

// Torrents.

fn bstr(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(format!("{}:", bytes.len()).as_bytes());
    out.extend_from_slice(bytes);
}

const TRACKER: &str = "udp://tracker.example:6969/qvzsentinel/announce?passkey=qvzsentinel";

// The info dictionary of a private one-file torrent named after the
// sentinel, and the whole metainfo around it.
fn sentinel_torrent() -> (Vec<u8>, [u8; 20]) {
    let mut info = b"d".to_vec();
    bstr(&mut info, b"length");
    info.extend_from_slice(b"i3000e");
    bstr(&mut info, b"name");
    bstr(&mut info, format!("{SENTINEL}.part1.rar").as_bytes());
    bstr(&mut info, b"piece length");
    info.extend_from_slice(b"i1024e");
    bstr(&mut info, b"pieces");
    bstr(&mut info, &[7u8; 60]);
    bstr(&mut info, b"private");
    info.extend_from_slice(b"i1e");
    info.push(b'e');
    let hash: [u8; 20] = {
        use sha1::{Digest, Sha1};
        Sha1::digest(&info).into()
    };
    let mut out = b"d".to_vec();
    bstr(&mut out, b"announce");
    bstr(&mut out, TRACKER.as_bytes());
    bstr(&mut out, b"comment");
    bstr(&mut out, format!("{SENTINEL} comment").as_bytes());
    bstr(&mut out, b"created by");
    bstr(&mut out, SENTINEL.as_bytes());
    bstr(&mut out, b"creation date");
    out.extend_from_slice(format!("i{}e", NOW - 86_400).as_bytes());
    bstr(&mut out, b"info");
    out.extend_from_slice(&info);
    out.push(b'e');
    (out, hash)
}

fn sentinel_magnet(hash: [u8; 20]) -> String {
    format!(
        "magnet:?xt=urn:btih:{}&dn={SENTINEL}&tr=udp%3A%2F%2Ftracker.example%3A6969%2F{SENTINEL}%2Fannounce",
        hex::encode(hash)
    )
}

fn assert_torrent_redacted(report: &SupportReport, hash: [u8; 20]) {
    assert_redacted(report);
    for (form, body) in [("text", &report.text), ("json", &report.json)] {
        assert!(
            !body.to_ascii_lowercase().contains(&hex::encode(hash)),
            "{form} leaks the infohash:\n{body}"
        );
        assert!(!body.contains("passkey"), "{form} leaks a passkey:\n{body}");
    }
}

#[test]
fn webtorrent_support_reports_omit_signalling_credentials() {
    let hash = [0x39; 20];
    for scheme in ["ws", "wss"] {
        let magnet = format!(
            "magnet:?xt=urn:btih:{}&tr={scheme}%3A%2F%2Ftracker.example%2F{SENTINEL}%2Fannounce%3Fpasskey%3D{SENTINEL}",
            hex::encode(hash)
        );
        let report = analyze_magnet(&magnet, &ENVIRONMENT, NOW).unwrap();
        assert_torrent_redacted(&report, hash);
        let json: weaver_json::Value = weaver_json::from_str(&report.json).unwrap();
        let row = &json["torrent"]["trackers"]["trackers"][0];
        assert_eq!(row["scheme"], scheme);
        assert_eq!(row["host"], "tracker.example");
        assert!(report.text.contains("tracker.example"));
    }
}

#[test]
fn a_torrent_file_and_its_magnet_report_without_names() {
    let (metainfo, hash) = sentinel_torrent();
    let file = analyze_torrent_bytes(&metainfo, &ENVIRONMENT, NOW).unwrap();
    assert_torrent_redacted(&file, hash);
    let json: weaver_json::Value = weaver_json::from_str(&file.json).unwrap();
    assert!(json["job"].is_null());
    assert_eq!(json["torrent"]["identity"]["weaver_version"], "9.9.9");
    assert_eq!(json["torrent"]["trackers"]["private"], true);
    assert_eq!(
        json["torrent"]["trackers"]["trackers"][0]["host"],
        "tracker.example"
    );
    assert_eq!(json["environment"]["datastore"], "sqlite");
    assert!(file.text.contains("tracker.example"), "{}", file.text);
    assert!(!file.text.contains("job ("));

    let magnet = analyze_magnet(&sentinel_magnet(hash), &ENVIRONMENT, NOW).unwrap();
    assert_torrent_redacted(&magnet, hash);
    let magnet_json: weaver_json::Value = weaver_json::from_str(&magnet.json).unwrap();
    assert_eq!(
        magnet_json["torrent"]["identity"]["fingerprint"],
        json["torrent"]["identity"]["fingerprint"],
    );
    assert_eq!(magnet_json["torrent"]["identity"]["source"], "magnet");

    assert!(matches!(
        analyze_torrent_bytes(b"not bencode", &ENVIRONMENT, NOW),
        Err(SupportReportError::TorrentParse(_))
    ));
    assert!(matches!(
        analyze_magnet("magnet:?dn=nothing", &ENVIRONMENT, NOW),
        Err(SupportReportError::TorrentParse(_))
    ));
}

fn torrent_history_row(
    id: u64,
    hash: [u8; 20],
    status: HistoryStatus,
    error: Option<&str>,
) -> JobHistoryRow {
    JobHistoryRow {
        protocol: crate::jobs::Protocol::Torrent,
        job_hash: Some(hash.to_vec()),
        error_message: error.map(str::to_owned),
        output_dir: Some(format!("/srv/{SENTINEL}/out")),
        category: Some(SENTINEL.to_string()),
        status,
        ..history_row(id, status)
    }
}

#[test]
fn a_retired_torrent_reports_from_its_history_row() {
    let (metainfo, hash) = sentinel_torrent();
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&active_job(21)).unwrap();
    record_events(&db, 21, &["JobCreated", "JobFailed"]);
    db.archive_job(
        JobId(21),
        &torrent_history_row(
            21,
            hash,
            HistoryStatus::Failed,
            Some(&format!("tracker {SENTINEL} refused the announce")),
        ),
    )
    .unwrap();

    let report = build_job_support_report(&db, None, None, 21, &ENVIRONMENT, NOW).unwrap();
    assert_torrent_redacted(&report, hash);
    let json: weaver_json::Value = weaver_json::from_str(&report.json).unwrap();
    let job = &json["job"];
    assert_eq!(job["source"], "history");
    assert_eq!(job["status"], "failed");
    assert_eq!(job["failure"], "other");
    assert_eq!(job["output"]["kind"], "absolute");
    assert_eq!(job["category_set"], true);
    assert_eq!(job["checkpoint_in_hand"], false);
    assert_eq!(job["events"][1]["kind"], "JobFailed");
    assert_eq!(json["torrent"]["identity"]["source"], "magnet");
    // The hash it went by is what ties the report to the file's.
    let file = analyze_torrent_bytes(&metainfo, &ENVIRONMENT, NOW).unwrap();
    let file_json: weaver_json::Value = weaver_json::from_str(&file.json).unwrap();
    assert_eq!(
        json["torrent"]["identity"]["fingerprint"],
        file_json["torrent"]["identity"]["fingerprint"],
    );
    assert!(
        report.text.contains("job (history, torrent)"),
        "{}",
        report.text
    );
    assert!(report.text.contains("verdict other"), "{}", report.text);

    // A torrent row without its hash has nothing left to report.
    db.create_active_job(&active_job(22)).unwrap();
    db.archive_job(
        JobId(22),
        &JobHistoryRow {
            job_hash: None,
            ..torrent_history_row(22, hash, HistoryStatus::Complete, None)
        },
    )
    .unwrap();
    assert!(matches!(
        build_job_support_report(&db, None, None, 22, &ENVIRONMENT, NOW),
        Err(SupportReportError::TorrentUnavailable(22))
    ));
}

fn held_torrent(
    metainfo: Option<Vec<u8>>,
    hash: [u8; 20],
) -> crate::torrents::service::TorrentSupport {
    use crate::proxies::TorrentScope;
    use crate::settings::{Level, Seeding};
    use crate::torrents::service::{
        PeerKinds, SeedingLevels, TorrentLeg, TorrentPieces, TorrentSupport, TorrentView,
    };
    use crate::torrents::sessions::TorrentRouteReason;
    use crate::torrents::{
        NamedBy, TorrentCounters, TorrentSource, TorrentState, TorrentTracker, TrackerStatus,
    };

    let now_ms = NOW as i64 * 1000;
    let view = TorrentView {
        job_id: JobId(31),
        name: SENTINEL.into(),
        original_name: SENTINEL.into(),
        single_file: None,
        infohash: hex::encode(hash),
        infohash_v1: Some(hex::encode(hash)),
        infohash_v2: None,
        version: metainfo
            .as_ref()
            .map(|_| weaver_torrent::TorrentVersion::V1),
        magnet: sentinel_magnet(hash),
        source: TorrentSource::Metainfo,
        state: TorrentState::Downloading,
        detail: None,
        unpack_end: None,
        content_ready: false,
        stated: None,
        stop_cause: None,
        disk_need_bytes: None,
        disk_free_bytes: None,
        route_reason: Some(TorrentRouteReason::LegDown),
        paused_by: None,
        category: Some(SENTINEL.into()),
        cross_seed: None,
        scope: TorrentScope::Category(4),
        private: true,
        forced: false,
        progress: 0.25,
        check_progress: None,
        total_bytes: 3000,
        have_bytes: 1024,
        wanted_bytes: 3000,
        wanted_have_bytes: 1024,
        uploaded_bytes: 512,
        downloaded_bytes: 2048,
        run_uploaded_bytes: 512,
        run_downloaded_bytes: 2048,
        ratio: 0.5,
        download_bps: 500,
        upload_bps: 0,
        upload_limit: None,
        download_limit: None,
        eta_seconds: None,
        peers: 3,
        seeds: 1,
        leechers: 2,
        max_peers: 100,
        swarm_seeds: None,
        swarm_leechers: None,
        reannounce_seconds: None,
        active_seconds: 120,
        seeding_seconds: 0,
        consecutive_seeding_seconds: 0,
        download_avg_bps: 0,
        upload_avg_bps: 0,
        wasted_bytes: 2048,
        last_seen_complete_ms: None,
        last_activity_ms: None,
        pieces: Some(TorrentPieces {
            count: 3,
            size: 1024,
            have: 1,
        }),
        created_by: Some(SENTINEL.into()),
        created_at_ms: None,
        comment: Some(SENTINEL.into()),
        added_at_ms: now_ms - 600_000,
        completed_at_ms: None,
        storage_dir: Some(format!("/srv/{SENTINEL}")),
        files_dir: None,
        move_to: None,
        queue_position: None,
        seeding_left: None,
        seeding_goals: Vec::new(),
        seeding_goal_met: false,
        route: Some("0123456789abcdef".into()),
        files: Vec::new(),
        sequential: false,
        first_last_piece_first: false,
        super_seeding: false,
        trackers: vec![TorrentTracker {
            tier: 0,
            url: TRACKER.into(),
            named_by: NamedBy::Torrent,
            status: TrackerStatus::TrackerError,
            updating: false,
            last_announce_ms: Some(now_ms - 30_000),
            next_announce_ms: Some(now_ms + 60_000),
            min_announce_ms: None,
            message: Some(format!("passkey {SENTINEL} not authorized")),
            i2p_cause: None,
            seeders: Some(4),
            leechers: Some(2),
            downloaded: Some(9),
            peers: Some(6),
            fails: 2,
            resolved_by: None,
        }],
        file_have: Vec::new(),
        metadata: Default::default(),
        tags: Vec::new(),
        clock: Default::default(),
        seeding_override: None,
        seeding_policy: Seeding {
            ratio_goal: Some(2.0),
            ..Seeding::default()
        },
        seeding_levels: SeedingLevels {
            ratio_goal: Level::Category,
            ..SeedingLevels::default()
        },
        tracker_rule: None,
        tracker_rule_id: None,
        upload_cap: None,
        unpack: true,
        unpack_override: None,
    };
    TorrentSupport {
        view,
        webrtc: false,
        metainfo: metainfo.map(Into::into),
        counters: TorrentCounters {
            uploaded_bytes: 512,
            downloaded_bytes: 2048,
            active_duration_s: 120,
            failed_bytes: 1024,
            redundant_bytes: 1024,
            ..TorrentCounters::default()
        },
        peers: (3, 1, 2),
        peer_kinds: PeerKinds {
            tcp: 1,
            utp: 1,
            i2p: 1,
            rtc: 0,
            outgoing: 3,
            incoming: 0,
            encrypted: 1,
        },
        fetch: None,
        in_session: true,
        leg: Some(TorrentLeg {
            position: 1,
            egress_id: 3,
            own_sockets: false,
        }),
        has_job: true,
        kept_pieces: 0,
        wanted_bytes: 3000,
        wanted_have_bytes: 1024,
        metrics: published_metrics(),
    }
}

// The exporter's snapshot with job 31, its route's session and another
// torrent's figures beside it.
fn published_metrics() -> crate::torrents::metrics::TorrentMetrics {
    use crate::torrents::metrics::{
        FetchOutcome, Published, SeedingGoal, SeedingSeries, SessionSeries, TorrentEvent,
        TorrentMetrics, TorrentSeries, TrackerSeries,
    };
    use crate::torrents::service::TorrentPieces;
    use crate::torrents::{TorrentState, TrackerStatus};

    let now_ms = NOW as i64 * 1000;
    let series = |job: u64| TorrentSeries {
        job_id: JobId(job),
        category: SENTINEL.into(),
        route: "0123456789abcdef".into(),
        state: TorrentState::Downloading,
        have_bytes: 1024,
        total_bytes: 3000,
        wanted_bytes: 3000,
        pieces: Some(TorrentPieces {
            count: 3,
            size: 1024,
            have: 1,
        }),
        downloaded_bytes: 2048,
        uploaded_bytes: 512,
        start: Default::default(),
        hash_failed_bytes: 1024,
        redundant_bytes: 1024,
        active_seconds: 120,
        seeding_seconds: 0,
        consecutive_seeding_seconds: 0,
        download_bps: 500,
        upload_bps: 0,
        ratio: 0.5,
        peers_established: 3,
        peers_connecting: 2,
        peer_seeders: 1,
        leg: Some((
            crate::proxies::Consumer::Torrent(crate::proxies::TorrentScope::Category(4)),
            1,
        )),
        fetch: None,
        seeding: SeedingSeries {
            goals: vec![(SeedingGoal::Ratio, 2.0, 1.5)],
            met: false,
        },
        trackers: vec![TrackerSeries {
            host: "tracker.example".into(),
            status: TrackerStatus::TrackerError,
            last_announce_ms: Some(now_ms - 30_000),
            next_announce_ms: Some(now_ms + 60_000),
            interval_seconds: Some(1800),
            seeders: Some(4),
            leechers: Some(2),
            completed: Some(9),
            fails: 2,
        }],
        tracker_rule: None,
    };
    let mut other = series(32);
    other.state = TorrentState::Seeding;
    TorrentMetrics {
        published: std::sync::Arc::new(Published {
            torrents: vec![other, series(31)],
            sessions: vec![SessionSeries {
                route: "0123456789abcdef".into(),
                open: true,
                listen_port: Some(6881),
                external_addresses: 1,
                external_ips: vec!["203.0.113.7".parse().unwrap()],
                uptime_seconds: 600,
                received_payload_bytes: 2048,
                received_protocol_bytes: 100,
                sent_payload_bytes: 512,
                sent_protocol_bytes: 80,
                blocked_incoming: 1,
                blocked_outgoing: 0,
                utp: Default::default(),
                disk: Default::default(),
                peers: vec![("established", 3), ("connecting", 2)],
                connects: vec![("tcp", "v4", [7, 3, 1, 1, 2, 0])],
                dht: None,
                webrtc: vec![(
                    crate::torrents::metrics::WebRtcMetric::Event("offers_sent"),
                    3,
                )],
                ..SessionSeries::default()
            }],
        }),
        events: vec![(TorrentEvent::Added, 2), (TorrentEvent::Failed, 0)],
        fetches: vec![(FetchOutcome::Resolved, 0)],
        check: Default::default(),
    }
}

// A stop for a fault is the torrent's failure, by the cause it stopped
// with; a stop for anything else is none.
#[test]
fn only_a_stop_for_a_fault_is_a_failure() {
    use crate::torrents::TorrentState;
    use crate::torrents::status::StopCause;

    let words = "disk full";
    let (_, hash) = sentinel_torrent();
    for (stop_cause, detail, failure) in [
        (StopCause::Error, Some(words), true),
        (StopCause::RestoreHeld, Some(words), true),
        (StopCause::Linked, Some(words), true),
        (StopCause::FolderChanged, None, true),
        (StopCause::GoalMet, None, false),
        (StopCause::Asked, None, false),
        (StopCause::TorrentsOff, None, false),
        (StopCause::WoundDown, None, false),
    ] {
        let mut held = held_torrent(None, hash);
        held.view.state = TorrentState::Stopped;
        held.view.stop_cause = Some(stop_cause);
        held.view.detail = detail.map(crate::torrents::status::TorrentDetail::said);
        let section = super::torrent::TorrentJobSection::from_held(&held, NOW as i64 * 1000);
        assert_eq!(
            section.failure,
            failure.then_some(FailureVerdict::Disk),
            "{stop_cause:?}"
        );
    }
}

// A copy that failed is the disk's failure by its cause, whatever words it
// failed with, in the torrent's view and in the queue's row beside it.
#[test]
fn a_failed_copy_is_a_disk_failure_whatever_its_words() {
    use crate::torrents::TorrentState;
    use crate::torrents::status::{Stated, StopCause};

    let words = "a tracker's script was cancelled";
    let (_, hash) = sentinel_torrent();
    let db = Database::open_in_memory().unwrap();
    let mut held = held_torrent(None, hash);
    held.view.state = TorrentState::Stopped;
    held.view.stop_cause = Some(StopCause::CopyFailed);
    held.view.stated = Some(Stated::CopyFailed);
    held.view.detail = Some(crate::torrents::status::TorrentDetail::said(words));
    let status = crate::torrents::service::views::job_status(&held.view);
    assert_eq!(
        status,
        crate::jobs::JobStatus::Failed {
            error: crate::jobs::job_failure::JobFailure::move_failed(words)
        }
    );
    let live =
        crate::torrents::service::report(held.view.clone(), status, NOW as i64 * 1000).job_info();
    assert_eq!(live.error.as_deref(), Some(words));
    let report =
        build_job_support_report(&db, Some(live), Some(held), 31, &ENVIRONMENT, NOW).unwrap();
    let json: weaver_json::Value = weaver_json::from_str(&report.json).unwrap();
    assert_eq!(json["job"]["failure"], "disk");
    assert_eq!(json["job"]["why"], "copy_failed");
}

#[test]
fn a_held_torrent_reports_what_the_service_holds() {
    let (metainfo, hash) = sentinel_torrent();
    let db = Database::open_in_memory().unwrap();
    record_events(&db, 31, &["JobCreated"]);
    let held = held_torrent(Some(metainfo), hash);

    let report = build_job_support_report(&db, None, Some(held), 31, &ENVIRONMENT, NOW).unwrap();
    assert_torrent_redacted(&report, hash);
    let json: weaver_json::Value = weaver_json::from_str(&report.json).unwrap();
    let job = &json["job"];
    assert_eq!(json["torrent"]["identity"]["source"], "metainfo");
    assert_eq!(job["source"], "queue");
    assert_eq!(job["state"], "downloading");
    assert_eq!(job["route_reason"], "leg_down");
    assert_eq!(job["scope"], "category c4");
    assert_eq!(job["leg"]["egress"], "e3");
    assert_eq!(job["private"], true);
    assert_eq!(job["counts"]["ratio_milli"], 500);
    assert_eq!(job["counts"]["hash_failed_bytes"], 1024);
    assert_eq!(job["pieces"]["hash_failures"], 1);
    assert_eq!(job["pieces"]["have"], 1);
    assert_eq!(job["peers"]["utp"], 1);
    assert_eq!(job["peers"]["i2p"], 1);
    assert_eq!(job["trackers"][0]["status"], "tracker_error");
    assert_eq!(job["trackers"][0]["message"], "authorization");
    assert_eq!(job["trackers"][0]["last_answer_age_secs"], 30);
    assert_eq!(job["trackers"][0]["next_announce_in_secs"], 60);
    assert_eq!(job["seeding"]["levels"]["ratio_goal"], "category");
    assert_eq!(job["seeding"]["levels"]["mode"], "global");
    assert_eq!(job["seeding"]["ratio_left_milli"], 1500);
    assert_eq!(job["output"]["kind"], "absolute");
    assert!(
        report.text.contains("job (queue, torrent)"),
        "{}",
        report.text
    );
    assert!(
        report
            .text
            .contains("  tracker 0 udp tracker.example  tracker_error x2 (authorization)"),
        "{}",
        report.text
    );

    // The exporter's figures for this job, not its neighbour's.
    let metrics = &job["metrics"];
    assert_eq!(metrics["torrent"]["state"], "downloading");
    assert_eq!(metrics["torrent"]["category_set"], true);
    assert_eq!(metrics["torrent"]["leg"][0], "torrent:category:4");
    assert_eq!(metrics["torrent"]["seeding_goals"][0][0], "ratio");
    assert_eq!(metrics["torrent"]["trackers"][0]["interval_secs"], 1800);
    assert_eq!(metrics["session"]["listening"], true);
    assert_eq!(metrics["session"]["connects"][0][2][1], 3);
    assert_eq!(
        metrics["session"]["webrtc"][0],
        weaver_json::json!(["offers_sent", 3])
    );
    assert!(report.text.contains("webrtc offers_sent 3"));
    assert_eq!(metrics["events"][0][0], "added");
    assert_eq!(metrics["events"][0][1], 2);
    assert!(
        report.text.contains("metrics (as exported)"),
        "{}",
        report.text
    );
    assert!(
        report
            .text
            .contains("    connects tcp/v4 3/7 refused 1 timed out 1 unreachable 0 x2"),
        "{}",
        report.text
    );
    assert!(!report.json.contains("6881"), "{}", report.json);

    // Before its metadata arrives, the link it was added by stands in.
    let report = build_job_support_report(
        &db,
        None,
        Some(held_torrent(None, hash)),
        31,
        &ENVIRONMENT,
        NOW,
    )
    .unwrap();
    assert_torrent_redacted(&report, hash);
    let json: weaver_json::Value = weaver_json::from_str(&report.json).unwrap();
    assert_eq!(json["torrent"]["identity"]["source"], "magnet");
    assert!(json["job"]["private"].is_null());
}

#[test]
fn a_torrents_fault_reduces_to_a_cause_by_its_kind() {
    use crate::torrents::service::cause::{EngineFault, RestoreHeld, Sealed, Secret};
    use crate::torrents::status::{Fault, TorrentDetail};
    use weaver_server_composition::torrents::sealed::Unopened;
    use weaver_torrent::TorrentFault;

    let engine = |fault| TorrentDetail::Fault(Fault::Engine(fault));
    for (detail, verdict) in [
        (TorrentDetail::CopyFailed, FailureVerdict::Disk),
        (engine(EngineFault::Unsaid), FailureVerdict::Session),
        (
            engine(EngineFault::Session(TorrentFault::NoState)),
            FailureVerdict::Session,
        ),
        (
            TorrentDetail::Fault(Fault::RestoreHeld(RestoreHeld::Sealed(
                Sealed::UnknownTrackers,
            ))),
            FailureVerdict::Tracker,
        ),
        // Neither the operator's password nor an unnamed cause.
        (
            TorrentDetail::Fault(Fault::RestoreHeld(RestoreHeld::Sealed(Sealed::Unopened(
                Secret::TrackerUrl,
                Unopened::NoUrlKey,
            )))),
            FailureVerdict::Secret,
        ),
    ] {
        assert_eq!(super::torrent::verdict_of(&detail), verdict, "{detail:?}");
    }
}

// Counting each kind in SQL gives the report what replaying every event
// gives it, whatever order the stage outcomes came in.
#[test]
fn event_kind_counts_give_what_every_event_gives() {
    let db = Database::open_in_memory().unwrap();
    let sequences: [&[&str]; 4] = [
        &[
            "JobCreated",
            "JobVerificationComplete",
            "RepairStarted",
            "RepairFailed",
            "RepairStarted",
            "RepairComplete",
            "ExtractionReady",
            "ExtractionMemberStarted",
            "ExtractionMemberFailed",
            "ExtractionMemberStarted",
            "ExtractionMemberFailed",
            "ExtractionComplete",
            "Par3VerificationComplete",
            "FileMissing",
            "FileMissing",
        ],
        &[
            "RepairComplete",
            "RepairStarted",
            "ExtractionFailed",
            "ExtractionMemberStarted",
            "ExtractionReady",
        ],
        &[
            "RepairStarted",
            "RepairComplete",
            "RepairStarted",
            "RepairFailed",
        ],
        &[],
    ];
    for (index, kinds) in sequences.iter().enumerate() {
        let job_id = 900 + index as u64;
        let events: Vec<JobEvent> = kinds
            .iter()
            .enumerate()
            .map(|(at, kind)| JobEvent {
                job_id,
                timestamp: 1_000 + at as i64,
                kind: StoredEventKind::of_stored(*kind),
                message: String::new(),
                file_id: None,
            })
            .collect();
        db.insert_job_events(&events).unwrap();
        let row = history_row(job_id, HistoryStatus::Complete);
        let mut every = JobSection::from_history(&row);
        every.apply_events(&db.get_job_events(job_id).unwrap());
        let mut counted = JobSection::from_history(&row);
        counted.apply_event_kind_counts(&db.get_job_event_kind_counts(job_id).unwrap());
        assert_eq!(format!("{counted:?}"), format!("{every:?}"), "{kinds:?}");
    }
}

// Jobs Weaver has started work on qualify, post-processing first, then
// failed, then downloading, each in queue order; queued, paused, waiting on
// queue scripts and finished jobs do not.
#[test]
fn active_report_jobs_choose_started_work_in_report_order() {
    let at = |id: u64, status: JobStatus| JobInfo {
        status,
        ..live_info(id)
    };
    let state = crate::SharedPipelineState::new(crate::PipelineMetrics::new(), Vec::new());
    state.publish_jobs(vec![
        at(1, JobStatus::Downloading),
        at(2, JobStatus::Queued),
        at(
            3,
            JobStatus::Failed {
                error: crate::jobs::job_failure::JobFailure::repair_failed("repair failed"),
            },
        ),
        at(4, JobStatus::Paused),
        at(5, JobStatus::QueuedRepair),
        at(6, JobStatus::Complete),
        at(7, JobStatus::Checking),
        at(8, JobStatus::AwaitingQueueScripts),
        at(9, JobStatus::Extracting),
    ]);

    let chosen = state.active_report_jobs(25);
    let order: Vec<(u64, ActiveReportGroup)> = chosen
        .jobs
        .iter()
        .map(|(group, job)| (job.job_id.0, *group))
        .collect();
    assert_eq!(
        order,
        vec![
            (5, ActiveReportGroup::PostProcessing),
            (9, ActiveReportGroup::PostProcessing),
            (3, ActiveReportGroup::Failed),
            (1, ActiveReportGroup::Downloading),
            (7, ActiveReportGroup::Downloading),
        ]
    );
    assert_eq!(chosen.qualified, 5);

    let capped = state.active_report_jobs(2);
    assert_eq!(capped.qualified, 5);
    assert_eq!(capped.jobs.len(), 2);
}
