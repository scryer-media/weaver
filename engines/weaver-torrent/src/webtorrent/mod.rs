// SPDX-License-Identifier: GPL-3.0-or-later
//! A signalling context belongs to one live exit. It is never a peer dialer.
pub(crate) mod addresses;
mod offers;
use crate::tracker::Hub;
pub(crate) use offers::{LocalOffer, Remote};
use parking_lot::Mutex;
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
    pub budget: Arc<Budget>,
    book: Arc<Mutex<offers::Book>>,
}

impl Default for Signalling {
    fn default() -> Self {
        Self {
            hub: Hub::default(),
            budget: PROCESS.session(),
            book: Default::default(),
        }
    }
}
