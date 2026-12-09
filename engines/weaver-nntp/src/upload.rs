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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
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
    // An article started sending on `egress`, after the server's offer, or
    // ended. What `admit` answers may change with it.
    fn article(&self, _egress: u32, _started: bool) {}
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
        self.charges(egress, bytes)
            .into_iter()
            .flatten()
            .map(RateCharge::wait_blocking)
            .fold(Duration::ZERO, Duration::saturating_add)
    }

    // As `pace`, except that the wait ends once `stop` is raised: `Err`
    // with the time waited. The bytes stay charged; they were sent.
    pub fn pace_until(
        &self,
        egress: u32,
        bytes: usize,
        stop: &UploadStop,
    ) -> Result<Duration, Duration> {
        let mut waited = Duration::ZERO;
        for charge in self.charges(egress, bytes).into_iter().flatten() {
            stop.watch(charge.control());
            let (level, stopped) = charge.wait_blocking_or_stop(&stop.stopped);
            waited = waited.saturating_add(level);
            if stopped {
                return Err(waited);
            }
        }
        Ok(waited)
    }

    // Charge `bytes` sent over `egress` with no wait: bytes of a command or
    // of a terminator, which are paid for by the article's own pacing.
    pub fn charge_unpaced(&self, egress: u32, bytes: usize) {
        drop(self.charges(egress, bytes));
    }

    // Charge `bytes` to the policy and reserve them at both levels, the
    // global first, before either is waited for.
    fn charges(&self, egress: u32, bytes: usize) -> [Option<RateCharge>; 2] {
        self.policy.charge(egress, bytes as u64);
        let control = self.egresses.control(StableServerId(egress));
        [self.global.charge_read(bytes), control.charge_read(bytes)]
    }

    pub fn changes(&self) -> UploadChange {
        self.policy.changes()
    }

    pub(crate) fn lane(&self, egress: u32, opened: bool) {
        self.policy.lane(egress, opened);
    }

    // An article started on `egress`, or ended. At its start the grant the
    // policy then answers is put in force, for it and every lane on the
    // egress; a hold answered after the offer is not one for an article
    // already offered.
    pub(crate) fn article(&self, egress: u32, started: bool) {
        self.policy.article(egress, started);
        if started && let Ok(grant) = self.policy.admit(egress) {
            pace_at(&self.global, grant.global);
            pace_at(&self.egresses.control(StableServerId(egress)), grant.egress);
        }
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

// A posting job's stop, as its lanes' paced writes see it: raised once, it
// ends every wait `UploadMeter::pace_until` is in for it.
#[derive(Default)]
pub struct UploadStop {
    stopped: AtomicBool,
    // The pacing controls waited on under this stop, each once.
    controls: Mutex<Vec<Weak<ServerTransferControl>>>,
}

impl UploadStop {
    pub fn new() -> Self {
        Self::default()
    }

    // Raise the stop and ring every control waited on under it. A wait
    // that has not yet listed its control sees the stop when it does.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        let controls: Vec<Arc<ServerTransferControl>> =
            self.controls().iter().filter_map(Weak::upgrade).collect();
        for control in controls {
            control.wake_rate_waiters();
        }
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    // List `control` before a wait on it, so a stop rings it.
    fn watch(&self, control: &Arc<ServerTransferControl>) {
        let mut controls = self.controls();
        controls.retain(|listed| listed.strong_count() > 0);
        if !controls
            .iter()
            .any(|listed| std::ptr::eq(listed.as_ptr(), Arc::as_ptr(control)))
        {
            controls.push(Arc::downgrade(control));
        }
    }

    fn controls(&self) -> MutexGuard<'_, Vec<Weak<ServerTransferControl>>> {
        self.controls.lock().unwrap_or_else(PoisonError::into_inner)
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

impl UploadLane {
    // A watch on the lane's egress that lives on after the lane.
    pub(crate) fn watch(&self) -> UploadWatch {
        UploadWatch {
            meter: Arc::clone(&self.meter),
            egress: self.egress,
            runtime: self.runtime.clone(),
        }
    }
}

impl Drop for UploadLane {
    fn drop(&mut self) {
        self.meter.lane(self.egress, false);
    }
}

// One egress's upload limits, watched apart from any lane: whether an
// article may start there now, and a wait for the limits to change. It
// holds no connection and is not counted as a lane on the egress.
#[derive(Clone)]
pub struct UploadWatch {
    meter: Arc<UploadMeter>,
    egress: u32,
    runtime: tokio::runtime::Handle,
}

impl UploadWatch {
    // Whether an article may start on the egress now.
    pub fn admitted(&self) -> Result<(), UploadHold> {
        self.meter.admit(self.egress)
    }

    // What rings at the next change of the egress's limits, armed now: take
    // it before asking [`Self::admitted`], so no change between the two is
    // missed.
    pub fn change(&self) -> UploadChange {
        self.meter.changes()
    }

    // Wait for `change` or `stop`, whichever is first: true when the limits
    // changed.
    pub fn wait_change<T>(&self, change: UploadChange, stop: impl Future<Output = T>) -> bool {
        self.runtime.block_on(async {
            tokio::select! {
                biased;
                _ = stop => false,
                () = change => true,
            }
        })
    }
}

#[cfg(test)]
mod tests;
