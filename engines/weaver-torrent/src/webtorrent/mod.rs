// SPDX-License-Identifier: GPL-3.0-or-later
//! A signalling context belongs to one live exit. It is never a peer dialer.
use crate::tracker::Hub;
use std::sync::{Arc, LazyLock};
use weaver_webrtc::budget::Budget;

static PROCESS: LazyLock<Arc<Budget>> = LazyLock::new(Default::default);

pub(crate) struct Signalling {
    pub hub: Hub,
    pub budget: Arc<Budget>,
}

impl Default for Signalling {
    fn default() -> Self {
        Self {
            hub: Hub::default(),
            budget: PROCESS.session(),
        }
    }
}
