// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The rates the server's torrent client starts with.

use std::sync::Arc;

use crate::Database;
use crate::bandwidth::{BandwidthSplit, ClassRates};
use crate::proxies::{Bandwidth, ProxyRuntime};
use crate::settings::Config;
use crate::torrents::service::TorrentService;

const MB: u64 = 1_000_000;

// The torrents' side of the saved limits is in force before the client can
// open a session: the pipeline has not run, so it has pushed no rate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_client_starts_on_the_torrents_side_of_the_saved_limits() {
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
    let (pipeline, handle, _) = crate::pipeline::test_support::idle_pipeline(
        db.clone(),
        Arc::new(tokio::sync::RwLock::new(config.clone())),
    )
    .await;
    let proxies = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();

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

    assert_eq!(
        service.inner.sessions.rates().in_force(),
        ClassRates {
            download: Some(20 * MB),
            upload: Some(5 * MB),
        }
    );
    service.stop().await;
}
