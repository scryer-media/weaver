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
        self.sample.sent();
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

#[cfg(test)]
mod measurement;
#[cfg(test)]
pub(super) use measurement::{Sample, live_choices};
#[cfg(test)]
pub(crate) use measurement::{measure_paths, measure_resends, observed_paths, observed_resends};
