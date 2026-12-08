// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Posting's uploads through an egress: the policy that admits and charges
// them, and the pacing that holds them to the rate it grants.
//
// The policy is the application's: it knows each egress's caps, quota and
// what seeding is given of them. The pacing is the one download reads use, a
// shared rate schedule per egress, run here in the upload direction with
// controls of its own, so posting's rate never touches the download
// controls' schedules or counters.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::transfer::{
    RateCharge, ServerTransferConfig, ServerTransferControl, ServerTransferRegistry,
    StableServerId, TransferScope,
};

// Why posting may start no article on an egress now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UploadHoldCode {
    // The egress's upload quota is past its soft or hard cap.
    Quota,
    // An upload limit of zero is in force on the egress.
    LimitZero,
}

// A hold on posting over one egress.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UploadHold {
    pub code: UploadHoldCode,
    // The egress's name, as the operator saved it.
    pub egress: String,
}

// The rates posting may upload at over one egress, both levels. `None` is no
// limit; neither is ever zero, which is a hold instead.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UploadGrant {
    // Posting's part of the egress's own cap.
    pub egress: Option<u64>,
    // Posting's part of the global upload limit, shared by every egress.
    pub global: Option<u64>,
}

pub type UploadChange = Pin<Box<dyn Future<Output = ()> + Send>>;

pub trait UploadPolicy: Send + Sync {
    // Whether a new article may start on `egress` now, and at what rates.
    fn admit(&self, egress: u32) -> Result<UploadGrant, UploadHold>;
    // `bytes` of article text went out over `egress`.
    fn charge(&self, egress: u32, bytes: u64);
    // A posting lane opened on `egress`, or closed.
    fn lane(&self, egress: u32, opened: bool);
    // Ready at the next change of what `admit` answers; armed when made, so
    // a change after it is made and before it is awaited is not missed.
    fn changes(&self) -> UploadChange;
}

// The policy and pacing of posting's uploads, shared by every posting lane
// of the egresses' registry.
pub struct UploadMeter {
    policy: Arc<dyn UploadPolicy>,
    // One pacing control per egress, and one for the global limit.
    egresses: ServerTransferRegistry,
    global: Arc<ServerTransferControl>,
}

impl UploadMeter {
    pub fn new(policy: Arc<dyn UploadPolicy>) -> Arc<Self> {
        let global = ServerTransferRegistry::with_scope(TransferScope::Egress)
            .control(StableServerId::default());
        Arc::new(Self {
            policy,
            egresses: ServerTransferRegistry::with_scope(TransferScope::Egress),
            global,
        })
    }

    // Whether an article may start on `egress`: when it may, the rates it
    // is granted are put in force for it and every lane on the egress. An
    // article already in flight goes on at the rate it had.
    pub fn admit(&self, egress: u32) -> Result<(), UploadHold> {
        let grant = self.policy.admit(egress)?;
        pace_at(&self.global, grant.global);
        pace_at(&self.egresses.control(StableServerId(egress)), grant.egress);
        Ok(())
    }

    // Charge `bytes` sent over `egress` and wait until the grant lets them
    // go: both levels are reserved before either is waited for, so the
    // write runs at the lower rate. Returns the time waited.
    pub fn pace(&self, egress: u32, bytes: usize) -> Duration {
        self.policy.charge(egress, bytes as u64);
        let control = self.egresses.control(StableServerId(egress));
        let charges: [Option<RateCharge>; 2] =
            [self.global.charge_read(bytes), control.charge_read(bytes)];
        charges
            .into_iter()
            .flatten()
            .map(RateCharge::wait_blocking)
            .fold(Duration::ZERO, Duration::saturating_add)
    }

    pub fn changes(&self) -> UploadChange {
        self.policy.changes()
    }

    pub(crate) fn lane(&self, egress: u32, opened: bool) {
        self.policy.lane(egress, opened);
    }

    // When the bytes charged by `writes` on `egress` may go, each write's
    // latest level, on the rate schedule's clock as `now` reads it.
    #[cfg(test)]
    fn scheduled(&self, egress: u32, writes: &[u64], now: impl Fn() -> u64 + Copy) -> Vec<u64> {
        let control = self.egresses.control(StableServerId(egress));
        writes
            .iter()
            .map(|&bytes| {
                self.policy.charge(egress, bytes);
                [&self.global, &control]
                    .into_iter()
                    .filter_map(|level| level.reserve_rate_at(bytes, now))
                    .max()
                    .unwrap_or_else(now)
            })
            .collect()
    }
}

// Put `rate` in force on `control`. No limit is the control's zero; a grant
// of zero is never one, so a held egress's control keeps the rate it had.
fn pace_at(control: &ServerTransferControl, rate: Option<u64>) {
    let rate = match rate {
        Some(0) => return,
        Some(rate) => rate,
        None => 0,
    };
    if control.rate_bytes_per_sec() != rate {
        control.update_config(ServerTransferConfig {
            rate_bytes_per_sec: rate,
            ..ServerTransferConfig::default()
        });
    }
}

// A posting lane's place on its egress: counted open while it lives.
pub(crate) struct UploadLane {
    pub(crate) meter: Arc<UploadMeter>,
    pub(crate) egress: u32,
    pub(crate) runtime: tokio::runtime::Handle,
}

impl UploadLane {
    pub(crate) fn open(
        meter: Arc<UploadMeter>,
        egress: u32,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        meter.lane(egress, true);
        Self {
            meter,
            egress,
            runtime,
        }
    }
}

impl Drop for UploadLane {
    fn drop(&mut self) {
        self.meter.lane(self.egress, false);
    }
}

#[cfg(test)]
mod tests;
