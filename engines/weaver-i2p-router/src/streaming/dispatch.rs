// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A paced segment owns a completion slot before it enters the local queues.
//! Every exit, including a cancelled worker or an expired tunnel, returns it.
//! Only atomic admission of the complete packet batch starts the wire timer.
use super::Path;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::sync::{Notify, mpsc};

#[cfg(test)]
mod measurement {
    use std::{cell::RefCell, collections::HashSet};

    use crate::{RouterHash, tunnels::TunnelId};
    use weaver_i2p_proto::lease::Lease;

    #[derive(Default)]
    struct Paths {
        local: HashSet<TunnelId>,
        remote: HashSet<(RouterHash, u32)>,
        live: HashSet<(RouterHash, u32)>,
        min: Option<u8>,
        max: u8,
    }

    thread_local! {
        static PATHS: RefCell<Option<Paths>> = const { RefCell::new(None) };
    }

    pub(crate) fn measure_paths() {
        PATHS.set(Some(Paths::default()));
    }

    pub(crate) fn observed_paths() -> (usize, usize, u8, u8) {
        let paths = PATHS.take().unwrap();
        (
            paths.local.len(),
            paths.remote.len(),
            paths.min.unwrap_or_default(),
            paths.max,
        )
    }

    // Snapshot the scheduler's view, reusing scratch storage for the
    // bounded LeaseSet. Commit the sample only if fresh data is sent.
    pub(in crate::streaming) fn live_choices(leases: &[Lease], wall: u32) -> Option<u8> {
        PATHS.with_borrow_mut(|measurement| {
            let paths = measurement.as_mut()?;
            paths.live.clear();
            paths.live.extend(
                leases
                    .iter()
                    .filter(|lease| lease.expires > wall)
                    .map(|lease| (lease.gateway, lease.tunnel)),
            );
            Some(u8::try_from(paths.live.len()).unwrap())
        })
    }

    pub(super) fn observe(via: TunnelId, gateway: RouterHash, id: u32, choices: u8) {
        PATHS.with_borrow_mut(|measurement| {
            if let Some(paths) = measurement {
                paths.local.insert(via);
                paths.remote.insert((gateway, id));
                paths.min = Some(paths.min.map_or(choices, |min| min.min(choices)));
                paths.max = paths.max.max(choices);
            }
        });
    }
}

#[cfg(test)]
pub(super) use measurement::live_choices;
#[cfg(test)]
pub(crate) use measurement::{measure_paths, observed_paths};

pub(super) struct Completion {
    pub id: u32,
    pub seq: u32,
    pub sent: Option<Instant>,
}

pub(super) type Permit = mpsc::OwnedPermit<Completion>;

pub(super) struct Receipts {
    tx: mpsc::Sender<Completion>,
    rx: mpsc::Receiver<Completion>,
}

impl Receipts {
    pub fn new() -> Self {
        // One full output queue plus a worker batch and a driver turn.
        let (tx, rx) = mpsc::channel(64);
        Self { tx, rx }
    }

    pub(super) fn available(&self) -> bool {
        self.tx.capacity() != 0
    }

    pub fn reserve(&self) -> Option<Permit> {
        self.tx.clone().try_reserve_owned().ok()
    }

    pub fn pop(&mut self) -> Option<Completion> {
        self.rx.try_recv().ok()
    }
}

pub(crate) struct Dispatch {
    pub path: Path,
    pub receipt: Receipt,
}

/// After sealing, the delivery owns the selected tunnel and lease. Only
/// the completion slot and cancellation state travel on to the link.
pub(crate) struct Receipt {
    id: u32,
    seq: u32,
    #[cfg(test)]
    fresh_choices: Option<u8>,
    permit: Option<Permit>,
    notify: Arc<Notify>,
    cancelled: Arc<AtomicBool>,
}

impl Dispatch {
    #[cfg(test)]
    pub(crate) fn fixture(path: Path) -> Self {
        let receipts = Receipts::new();
        Self::new(
            path,
            1,
            1,
            receipts.reserve().unwrap(),
            Arc::new(Notify::new()),
            Arc::default(),
            None,
        )
    }

    pub(super) fn new(
        path: Path,
        id: u32,
        seq: u32,
        permit: Permit,
        notify: Arc<Notify>,
        cancelled: Arc<AtomicBool>,
        #[cfg(test)] fresh_choices: Option<u8>,
    ) -> Self {
        Self {
            path,
            receipt: Receipt {
                id,
                seq,
                #[cfg(test)]
                fresh_choices,
                permit: Some(permit),
                notify,
                cancelled,
            },
        }
    }

    #[cfg(test)]
    pub(crate) fn sent(self, at: Instant) {
        self.receipt.observe(
            self.path.via,
            self.path.lease.gateway,
            self.path.lease.tunnel,
        );
        self.receipt.sent(at);
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.receipt.cancelled()
    }
}

impl Receipt {
    #[cfg(test)]
    pub(crate) fn observe(
        &self,
        via: crate::tunnels::TunnelId,
        gateway: crate::RouterHash,
        id: u32,
    ) {
        if let Some(choices) = self.fresh_choices {
            measurement::observe(via, gateway, id, choices);
        }
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub(crate) fn sent(mut self, at: Instant) {
        self.finish(Some(at));
    }

    fn finish(&mut self, sent: Option<Instant>) {
        if let Some(permit) = self.permit.take() {
            permit.send(Completion {
                id: self.id,
                seq: self.seq,
                sent,
            });
            self.notify.notify_one();
        }
    }
}

impl Drop for Receipt {
    fn drop(&mut self) {
        self.finish(None);
    }
}
