// SPDX-License-Identifier: GPL-3.0-or-later
//! A signalling context belongs to one live exit. It is never a peer dialer.
pub(crate) mod addresses;
mod channel;
mod driver;
mod offers;
mod port;
use crate::tracker::Hub;
pub(crate) use driver::{Endpoint, on_driver_thread};
pub(crate) use offers::{LocalOffer, Remote};
use parking_lot::Mutex;
pub(crate) use port::Shared;
use weaver_webrtc::budget::Grant;

pub(crate) const INCOMING: usize = 128 << 10;
pub(crate) const OUTGOING: usize = 16 << 10;
pub(crate) const SOCKET_SPACE: usize = OUTGOING + 8192;

// Wake a reader after releasing a process-wide signalling grant.
pub(crate) static READ_SPACE: tokio::sync::Notify = tokio::sync::Notify::const_new();
pub(crate) struct Space(pub Option<Grant>);
impl Drop for Space {
    fn drop(&mut self) {
        drop(self.0.take());
        READ_SPACE.notify_one();
    }
}
use std::sync::{Arc, LazyLock};
use weaver_webrtc::budget::Budget;

static PROCESS: LazyLock<Arc<Budget>> = LazyLock::new(Default::default);

pub(crate) struct Signalling {
    pub hub: Hub,
    pub offers_sent: std::sync::atomic::AtomicU64,
    pub answers_sent: std::sync::atomic::AtomicU64,
    pub budget: Arc<Budget>,
    book: Arc<Mutex<offers::Book>>,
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
