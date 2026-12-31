// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::env;

use serde::{Deserialize, Serialize};

use crate::runtime::hardware_profile::{HardwareProfile, ProfileTuning, Reservations};
use crate::runtime::system_profile::{FilesystemType, StorageClass, SystemProfile};

// IOPS threshold for "fast" storage (SSD/NVMe). Above this, disk is not the
// bottleneck and we can use all configured connections. Below this, we
// throttle to avoid disk contention.
const FAST_STORAGE_IOPS: f64 = 1_000.0;
const MAX_CONCURRENT_EXTRACTIONS_ENV: &str = "WEAVER_MAX_CONCURRENT_EXTRACTIONS";

// Runtime limits derived from the system profile and the configured servers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TunedParameters {
    pub max_concurrent_downloads: usize,
    pub decode_thread_count: usize,
    pub extract_thread_count: usize,
}

// Holds the system profile and the limits derived from it. They move at
// runtime when the hardware profile in force changes, and the extraction
// concurrency also follows the measured disk once the startup benchmark
// lands.
pub struct RuntimeTuner {
    profile: SystemProfile,
    current: TunedParameters,
    max_concurrent_extractions_override: Option<usize>,
    // Total connections across all configured servers (hard ceiling).
    total_connections: usize,
    // The chosen hardware profile's limits.
    tuning: ProfileTuning,
}

impl RuntimeTuner {
    // Create with initial parameters derived from system profile.
    // `total_connections` is the sum of all configured server connections —
    // the tuner will never exceed this since the pool can't open more.
    pub fn new(profile: SystemProfile, webrtc: bool) -> Self {
        Self::with_connection_limit(profile, usize::MAX, webrtc)
    }

    // Create with an explicit connection limit (from config), under the
    // profile this machine is recommended, counting WebRTC's memory when
    // `webrtc` is on.
    pub fn with_connection_limit(
        profile: SystemProfile,
        total_connections: usize,
        webrtc: bool,
    ) -> Self {
        let tuning =
            HardwareProfile::recommended(&profile).tuning(&profile, Reservations::webrtc(webrtc));
        Self::with_profile_tuning(profile, total_connections, tuning)
    }

    // Create with an explicit connection limit and an explicitly chosen
    // hardware profile's limits.
    pub fn with_profile_tuning(
        profile: SystemProfile,
        total_connections: usize,
        tuning: ProfileTuning,
    ) -> Self {
        let max_concurrent_extractions_override = parse_max_concurrent_extractions_override(
            env::var(MAX_CONCURRENT_EXTRACTIONS_ENV).ok().as_deref(),
        );

        let current = TunedParameters {
            max_concurrent_downloads: profile_download_limit(total_connections, &tuning),
            decode_thread_count: tuning.decode_threads.max(1),
            extract_thread_count: tuning.extract_threads.max(1),
        };

        Self {
            profile,
            current,
            max_concurrent_extractions_override,
            total_connections,
            tuning,
        }
    }

    // Whether the detected storage is fast enough that disk I/O is not the
    // bottleneck (SSD/NVMe). Based on measured IOPS, not storage class enum,
    // so it works correctly in Docker and other environments where
    // `/sys/block` detection fails.
    fn is_fast_storage(&self) -> bool {
        self.profile.disk.random_read_iops >= FAST_STORAGE_IOPS
    }

    // Get current tuned parameters.
    pub fn params(&self) -> &TunedParameters {
        &self.current
    }

    // Upper limit for max_concurrent_downloads based on the configured
    // connection count and the chosen profile's cap.
    fn max_downloads_limit(&self) -> usize {
        profile_download_limit(self.total_connections, &self.tuning)
    }

    // The sum of all configured server connections.
    pub fn connection_limit(&self) -> usize {
        self.total_connections
    }

    // Update the connection limit (e.g. after adding/removing a server) and
    // recalculate `max_concurrent_downloads` so downloads can use the new capacity.
    pub fn set_connection_limit(&mut self, total_connections: usize) {
        self.total_connections = total_connections;
        let limit = self.max_downloads_limit();
        // Re-derive max_concurrent_downloads the same way as initial construction,
        // so adding a server immediately makes those connections available.
        self.current.max_concurrent_downloads = limit;
    }

    // Put another hardware profile's limits in force. Every limit here is read
    // where it is used, so work already running keeps what it started with
    // and the next download, decode or pool build sees the new values.
    pub fn set_profile_tuning(&mut self, tuning: ProfileTuning) {
        self.tuning = tuning;
        self.current = TunedParameters {
            max_concurrent_downloads: self.max_downloads_limit(),
            decode_thread_count: tuning.decode_threads.max(1),
            extract_thread_count: tuning.extract_threads.max(1),
        };
    }

    // The hardware profile limits in force.
    pub fn profile_tuning(&self) -> ProfileTuning {
        self.tuning
    }

    // The machine the limits are resolved against.
    pub fn system_profile(&self) -> &SystemProfile {
        &self.profile
    }

    // Apply the asynchronous startup disk measurement without disrupting
    // active work. Extraction admission reads this value on each promotion.
    pub fn set_random_read_iops(&mut self, random_read_iops: f64) {
        self.profile.disk.random_read_iops = random_read_iops;
    }

    // Apply the working directory's storage class and filesystem, learned
    // after start-up.
    pub fn set_storage(&mut self, storage_class: StorageClass, filesystem: FilesystemType) {
        self.profile.disk.storage_class = storage_class;
        self.profile.disk.filesystem = filesystem;
    }

    // Apply the live write rate of the volume extractions write to, in MB/s.
    // Zero means the volume has not been measured.
    pub fn set_sequential_write_mbps(&mut self, sequential_write_mbps: f64) {
        self.profile.disk.sequential_write_mbps = sequential_write_mbps;
    }

    // Maximum concurrent streaming member extractions, adaptive to disk type
    // and bounded by the hardware profile in force.
    //
    // SSD: no seek penalty, scale with CPU cores from 2 up to the profile's
    // cap (2, 4 or 6).
    // HDD: seeking between concurrent read positions kills throughput (1-2).
    // Network/Unknown: moderate (2).
    //
    // The environment override is the operator's explicit number and wins
    // over every profile.
    pub fn max_concurrent_extractions(&self) -> usize {
        if let Some(override_value) = self.max_concurrent_extractions_override {
            return override_value;
        }
        let cap = self.tuning.max_concurrent_extractions.max(1);
        if self.is_fast_storage() {
            // Fast storage: bottleneck is CPU decompression, not I/O.
            let cores = HardwareProfile::effective_cores(&self.profile);
            cores.max(2).min(cap)
        } else {
            // Slow storage: head seeks between concurrent streams hurt.
            // Allow 2 only if IOPS suggests a decent drive and its writes
            // keep up: two extractions both write what they unpack, and a
            // slow writer behind them stalls both. Zero write throughput is
            // "not measured" (nothing has been written to the working
            // directory's volume yet) and says nothing.
            let write_mbps = self.profile.disk.sequential_write_mbps;
            let slow_writes = write_mbps > 0.0 && write_mbps < 100.0;
            let by_disk = if self.profile.disk.random_read_iops > 500.0 && !slow_writes {
                2
            } else {
                1
            };
            by_disk.min(cap)
        }
    }
}

// Downloads that may be in flight at once.
//
// Every configured connection is a download connection. Memory pressure
// changes where decoded bytes go (the write backlog spills to disk), never
// how many articles are requested: a connection count that ratchets down on
// pressure turns a transient backlog into a lasting speed loss that only a
// restart undoes.
//
// A profile's cap is not that. It is a value the operator chose along with
// the profile — live per-job memory scales with the number of downloads in
// flight, so a machine that asked for the smallest footprint gets fewer of
// them — and it moves only when the profile in force does, never in response
// to pressure. Only the efficient profile sets one.
fn profile_download_limit(total_connections: usize, tuning: &ProfileTuning) -> usize {
    match tuning.max_concurrent_downloads_cap {
        Some(cap) => total_connections.min(cap),
        None => total_connections,
    }
}

fn parse_max_concurrent_extractions_override(raw: Option<&str>) -> Option<usize> {
    let value = raw?.trim();
    if value.is_empty() {
        return None;
    }
    match value.parse::<usize>() {
        Ok(parsed) if parsed >= 1 => Some(parsed),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
