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
    use std::{
        cell::{Cell, RefCell},
        collections::HashSet,
    };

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
        static RESENDS: Cell<Option<Resends>> = const { Cell::new(None) };
    }

    // The Linux bridge and driver run on one thread. Both cuts are
    // synchronous, independent of the periodic diagnostics snapshot.
    #[derive(Clone, Copy, Default)]
    pub(crate) struct Resends {
        pub attempted_bytes: u64,
        pub committed_bytes: u64,
        pub fresh_probes: u64,
    }

    pub(crate) fn measure_resends() {
        RESENDS.set(Some(Resends::default()));
    }

    pub(crate) fn observed_resends() -> Resends {
        RESENDS.take().unwrap()
    }

    fn record(update: impl FnOnce(&mut Resends)) {
        if let Some(mut totals) = RESENDS.get() {
            update(&mut totals);
            RESENDS.set(Some(totals));
        }
    }

    #[derive(Clone, Copy)]
    pub(in super::super) enum Sample {
        Fresh { choices: Option<u8>, probe: bool },
        Repair(u16),
    }

    impl Sample {
        pub(in super::super) fn repair(bytes: usize) -> Self {
            let bytes = u16::try_from(bytes).unwrap();
            record(|totals| totals.attempted_bytes += u64::from(bytes));
            Self::Repair(bytes)
        }

        pub(super) fn sent(self) {
            match self {
                Self::Repair(bytes) => record(|totals| totals.committed_bytes += u64::from(bytes)),
                Self::Fresh { probe: true, .. } => record(|totals| totals.fresh_probes += 1),
                Self::Fresh { probe: false, .. } => {}
            }
        }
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
    pub(in super::super) fn live_choices(leases: &[Lease], wall: u32) -> Option<u8> {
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
pub(super) use measurement::{Sample, live_choices};
#[cfg(test)]
pub(crate) use measurement::{measure_paths, measure_resends, observed_paths, observed_resends};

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
    sample: Sample,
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
            Sample::Fresh {
                choices: None,
                probe: false,
            },
        )
    }

    pub(super) fn new(
        path: Path,
        id: u32,
        seq: u32,
        permit: Permit,
        notify: Arc<Notify>,
        cancelled: Arc<AtomicBool>,
        #[cfg(test)] sample: Sample,
    ) -> Self {
        Self {
            path,
            receipt: Receipt {
                id,
                seq,
                #[cfg(test)]
                sample,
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
        if let Sample::Fresh {
            choices: Some(choices),
            ..
        } = self.sample
        {
            measurement::observe(via, gateway, id, choices);
        }
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub(crate) fn sent(mut self, at: Instant) {
        #[cfg(test)]
        {
            self.sample.sent();
            super::trace::record(self.id, at, |bin| match self.sample {
                Sample::Repair(_) => bin.repairs += 1,
                Sample::Fresh { probe, .. } => {
                    bin.fresh += 1;
                    bin.probes += usize::from(probe);
                }
            });
        }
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
