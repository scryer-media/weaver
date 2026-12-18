// SPDX-License-Identifier: GPL-3.0-or-later
//! A signalling context belongs to one live exit. It is never a peer dialer.
pub(crate) mod addresses;
mod channel;
mod driver;
mod offers;
mod port;
use crate::{core::hash_id::Id20, tracker::Hub};
pub(crate) use driver::{Endpoint, on_driver_thread};
pub(crate) use offers::{LocalOffer, Remote};
use parking_lot::Mutex;
pub(crate) use port::Shared;
use std::sync::{Arc, LazyLock};
use url::Url;
use weaver_webrtc::budget::Budget;

pub(crate) const INCOMING: usize = 128 << 10;
pub(crate) const OUTGOING: usize = 16 << 10;
// One complete inbound message, one outbound announce and the codec's read buffer.
pub(crate) const SOCKET_SPACE: usize = INCOMING + OUTGOING + 8192;

static PROCESS: LazyLock<Arc<Budget>> = LazyLock::new(Default::default);

pub(crate) struct Signalling {
    pub hub: Hub,
    offers_sent: std::sync::atomic::AtomicU64,
    answers_sent: std::sync::atomic::AtomicU64,
    pub budget: Arc<Budget>,
    book: Arc<Mutex<offers::Book>>,
}

/// A tracker can withdraw its own unsent offers and report writes. It never
/// receives the private keys or the ICE state of an outstanding offer.
pub(crate) struct TrackerAccess<'a>(&'a Signalling);

impl Signalling {
    pub(crate) fn trackers(&self) -> TrackerAccess<'_> {
        TrackerAccess(self)
    }
}

impl TrackerAccess<'_> {
    pub fn pool(&self) -> &Hub {
        &self.0.hub
    }

    pub fn budget(&self) -> Arc<Budget> {
        self.0.budget.clone()
    }

    pub fn forget(&self, hash: Id20, tracker: &Url) {
        self.0.end(hash, Some(tracker));
    }

    pub fn discard(&self, hash: Id20, tracker: &Url, id: Id20) {
        self.0.take(hash, tracker, id);
    }

    pub fn sent_offers(&self, used: usize) {
        self.0
            .offers_sent
            .fetch_add(used as u64, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn sent_answer(&self) {
        self.0
            .answers_sent
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

impl Default for Signalling {
    fn default() -> Self {
        Self {
            hub: Hub::default(),
            offers_sent: Default::default(),
            answers_sent: Default::default(),
            budget: PROCESS.session(),
            book: Default::default(),
        }
    }
}
