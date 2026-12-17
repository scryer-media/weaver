// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Generation-local totals shared by sockets even when the caller owns
//! the hub. Dropping a pending handshake never counts as a live link.
use crate::bootstrap;
use std::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
};

#[derive(Default)]
pub(crate) struct Gauge(Arc<AtomicUsize>);
pub(crate) struct Live(Arc<AtomicUsize>);
impl Drop for Live {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}
impl Gauge {
    pub(crate) fn open(&self) -> Live {
        self.0.fetch_add(1, Relaxed);
        Live(self.0.clone())
    }
    pub(crate) fn count(&self) -> usize {
        self.0.load(Relaxed)
    }
}

#[derive(Default)]
pub(crate) struct Links {
    pub(crate) tcp: Gauge,
    pub(crate) udp: Gauge,
    discarded: AtomicU64,
    resends: AtomicU64,
}
impl Links {
    pub(crate) fn discard(&self, bytes: usize) {
        self.discarded.fetch_add(bytes as u64, Relaxed);
    }
    pub(crate) fn resend(&self, packets: usize) {
        self.resends.fetch_add(packets as u64, Relaxed);
    }
    pub(crate) fn discarded(&self) -> u64 {
        self.discarded.load(Relaxed)
    }
    pub(crate) fn resends(&self) -> u64 {
        self.resends.load(Relaxed)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Reason {
    NeedsSources,
    InvalidSources,
    BootstrapFailed,
    UnreadableIdentity,
    NoTransport,
    Storage,
}

#[derive(Clone, Copy, Default, Debug)]
pub struct BootstrapTotals {
    pub succeeded: u64,
    pub failed: u64,
    pub source_failures: u64,
    pub imported: u64,
    pub single_source: u64,
}

#[derive(Default)]
pub(super) struct Progress {
    pub blocked: Option<Reason>,
    pub seeds: BootstrapTotals,
    pub wakeups: u64,
}

impl Progress {
    pub fn failed(&mut self, error: &bootstrap::Error) {
        use bootstrap::Error;
        self.blocked = match error {
            Error::NoSources => Some(Reason::NeedsSources),
            Error::InvalidManifest => Some(Reason::InvalidSources),
            Error::Failed(failures) => {
                self.seeds.source_failures += failures.len() as u64;
                Some(Reason::BootstrapFailed)
            }
            _ => None,
        };
        self.seeds.failed += 1;
    }
    pub fn imported(&mut self, added: usize, failures: usize, single: bool) {
        self.blocked = None;
        self.seeds.succeeded += 1;
        self.seeds.imported += added as u64;
        self.seeds.source_failures += failures as u64;
        self.seeds.single_source += u64::from(single);
    }
}

/// Logical I2NP lengths at the message boundary. These include stream
/// control, encryption and headers within the message. They do not measure
/// torrent payload, transport padding, retransmissions or socket bytes.
#[derive(Clone, Copy, Default, Debug)]
pub struct MessageBytes {
    pub queued: u64,
    pub received: u64,
}

#[derive(Default)]
pub(crate) struct Totals {
    queued: AtomicU64,
    received: AtomicU64,
}
impl Totals {
    pub(crate) fn queued(&self, n: usize) {
        self.queued.fetch_add(n as u64, Relaxed);
    }
    pub(crate) fn received(&self, n: usize) {
        self.received.fetch_add(n as u64, Relaxed);
    }
    pub(crate) fn read(&self) -> MessageBytes {
        MessageBytes {
            queued: self.queued.load(Relaxed),
            received: self.received.load(Relaxed),
        }
    }
}

#[derive(Default)]
pub(crate) struct AddressBytes {
    pub(crate) streams: Totals,
    pub(crate) directory: Totals,
}
