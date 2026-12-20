// SPDX-License-Identifier: GPL-3.0-or-later
//! A signalling context belongs to one live exit. It is never a peer dialer.
pub(crate) mod addresses;
mod channel;
mod driver;
mod offers;
mod port;
use crate::{core::hash_id::Id20, tracker::Hub};
#[cfg(test)]
pub(crate) use driver::Refusal;
pub(crate) use driver::{Endpoint, on_driver_thread};
pub(crate) use offers::{LocalOffer, Remote};
use parking_lot::Mutex;
pub(crate) use port::Shared;
use std::sync::{
    Arc, LazyLock,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use url::Url;
use weaver_webrtc::budget::Budget;

pub(crate) const INCOMING: usize = 128 << 10;
pub(crate) const OUTGOING: usize = 16 << 10;
// One complete inbound message, one outbound announce and the codec's read buffer.
pub(crate) const SOCKET_SPACE: usize = INCOMING + OUTGOING + 8192;

/// A standalone session uses the same process pool as other standalone sessions.
pub(crate) static PROCESS: LazyLock<Resources> =
    LazyLock::new(|| Resources::new(Budget::default()));

#[derive(Clone)]
pub(crate) struct Resources {
    budget: Arc<Budget>,
    setups: Arc<tokio::sync::Semaphore>,
    setup_denials: Arc<AtomicU64>,
}

fn setup_limit(budget: &Budget) -> usize {
    budget.maximum(weaver_webrtc::budget::Class::Handshake) / (64 << 10)
}

impl Resources {
    pub(crate) fn new(budget: Budget) -> Self {
        let slots = setup_limit(&budget);
        Self {
            budget: Arc::new(budget),
            setups: Arc::new(tokio::sync::Semaphore::new(slots)),
            setup_denials: Default::default(),
        }
    }
}

#[test]
fn eight_exits_share_the_fitted_window_and_setup_budget() {
    use weaver_webrtc::budget::Class;
    let resources = Resources::new(Budget::with_limits(1 << 20, 8 << 20, 2 << 20, 2 << 20));
    let exits: Vec<_> = (0..8)
        .map(|_| Signalling::with_resources(&resources))
        .collect();
    let held: Vec<_> = exits
        .iter()
        .map(|s| {
            (
                s.budget.reserve(Class::Receive, 1 << 20).unwrap(),
                s.setups.try_acquire_many(4).unwrap(),
            )
        })
        .collect();
    assert!(exits[0].budget.reserve(Class::Receive, 1).is_none());
    assert!(exits[7].setups.try_acquire().is_err());
    let pool = exits[0].trackers().setup_pool();
    assert_eq!((pool.used, pool.limit), (32, 32));
    drop(held);
    assert_eq!(exits[0].setups.available_permits(), 32);
    assert_eq!(exits[7].trackers().setup_pool().used, 0);
    assert!(exits[7].budget.reserve(Class::Receive, 8 << 20).is_some());
}

pub(crate) struct Signalling {
    pub hub: Hub,
    offers_sent: std::sync::atomic::AtomicU64,
    answers_sent: std::sync::atomic::AtomicU64,
    pub budget: Arc<Budget>,
    setups: Arc<tokio::sync::Semaphore>,
    setup_denials: Arc<AtomicU64>,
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

    pub fn setup_pool(&self) -> crate::session_stats::webrtc::WebRtcPool {
        let limit = setup_limit(&self.0.budget);
        crate::session_stats::webrtc::WebRtcPool {
            name: "setup",
            in_slots: true,
            used: limit.saturating_sub(self.0.setups.available_permits()) as u64,
            limit: limit as u64,
            denials: self.0.setup_denials.load(Relaxed),
        }
    }

    pub fn forget(&self, hash: Id20, tracker: &Url) {
        self.0.end(hash, Some(tracker));
    }

    pub fn discard(&self, hash: Id20, tracker: &Url, id: Id20) {
        self.0.take(hash, tracker, id);
    }

    /// Whether `id` names an offer that waits for its first answer; see
    /// [`Signalling::answered`].
    pub fn answered(&self, hash: Id20, tracker: &Url, id: Id20) -> bool {
        self.0.answered(hash, tracker, id)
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
        Self::with_resources(&PROCESS)
    }
}

impl Signalling {
    fn with_resources(resources: &Resources) -> Self {
        Self {
            hub: Hub::default(),
            offers_sent: Default::default(),
            answers_sent: Default::default(),
            budget: resources.budget.session(),
            setups: resources.setups.clone(),
            setup_denials: resources.setup_denials.clone(),
            book: Default::default(),
        }
    }
}
