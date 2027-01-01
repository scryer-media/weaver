// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The rates the server's torrent client starts with.

use std::sync::Arc;

use crate::Database;
use crate::bandwidth::{
    BandwidthSplit, ClassRates, ScheduleAction, ScheduleEntry, SpeedLimitChange, SpeedTarget,
};
use crate::proxies::{Bandwidth, ProxyRuntime};
use crate::settings::Config;
use crate::torrents::service::TorrentService;
use weaver_server_orchestration::bandwidth::schedule::{
    ScheduleServices, spawn_evaluator_with_services,
};

const MB: u64 = 1_000_000;

// The rates of a client started as the server starts it, from saved limits
// and `schedule`: the pipeline has not run, so it has pushed no rate.
async fn start_rates(schedule: Vec<ScheduleAction>) -> ClassRates {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let config = Config {
        upload_cap: None,
        seeding: None,
        torrent: Default::default(),
        posting: Default::default(),
        data_dir: dir.path().display().to_string(),
        hardware_profile: None,
        intermediate_dir: None,
        complete_dir: None,
        delete_failed_job_files: None,
        history_retention_days: None,
        servers: vec![],
        categories: vec![],
        retry: None,
        bandwidth: Bandwidth {
            download_bps: Some(100 * MB),
            upload_bps: Some(5 * MB),
            split: Some(BandwidthSplit { usenet_pct: 80 }),
        },
        cleanup_after_extract: None,
        propagation_delay_secs: None,
        max_concurrent_nzbs: None,
        watch_folder: Default::default(),
        duplicate_policy: Default::default(),
        direct_store: None,
        delivery_naming: None,
        metrics: Default::default(),
        config_path: None,
    };
    let (mut pipeline, handle, _) = crate::pipeline::test_support::idle_pipeline(
        db.clone(),
        Arc::new(tokio::sync::RwLock::new(config.clone())),
    )
    .await;
    let proxies = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    // Rules at midnight every day: the one in force at any hour.
    let schedule = schedule
        .into_iter()
        .enumerate()
        .map(|(index, action)| ScheduleEntry {
            id: format!("rule-{index}"),
            enabled: true,
            label: String::new(),
            days: vec![],
            time: "00:00".into(),
            times: vec![],
            every_hour_at_minute: None,
            action,
        })
        .collect();
    let (mut evaluator, _replayed) = spawn_evaluator_with_services(
        handle.clone(),
        Arc::new(tokio::sync::RwLock::new(schedule)),
        ScheduleServices {
            db: Some(db.clone()),
            ..Default::default()
        },
    );
    evaluator.start_global_limits(&mut pipeline).await;

    let service = TorrentService::for_server(
        &config,
        db,
        &proxies,
        &pipeline,
        Arc::new(crate::operations::VolumeWriters::new()),
        Arc::new(crate::operations::VolumeBuffers::new()),
        handle,
        Default::default(),
    )
    .await
    .unwrap();

    let rates = service.inner.sessions.rates().in_force();
    service.stop().await;
    evaluator.shutdown().await;
    rates
}

// The torrents' side of the saved limits is in force before the client can
// open a session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_client_starts_on_the_torrents_side_of_the_saved_limits() {
    assert_eq!(
        start_rates(vec![]).await,
        ClassRates {
            download: Some(20 * MB),
            upload: Some(5 * MB),
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_client_starts_on_the_scheduled_limit_in_force() {
    let slow = ScheduleAction::SpeedLimit {
        limits: vec![SpeedLimitChange {
            target: SpeedTarget::Global,
            bytes_per_sec: Some(10 * MB),
            upload_bytes_per_sec: Some(MB),
        }],
    };
    assert_eq!(
        start_rates(vec![slow]).await,
        ClassRates {
            download: Some(2 * MB),
            upload: Some(MB),
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_client_starts_on_the_scheduled_split_in_force() {
    let split = ScheduleAction::BandwidthSplit {
        usenet_pct: Some(95),
    };
    assert_eq!(
        start_rates(vec![split]).await,
        ClassRates {
            download: Some(5 * MB),
            upload: Some(5 * MB),
        }
    );
}
