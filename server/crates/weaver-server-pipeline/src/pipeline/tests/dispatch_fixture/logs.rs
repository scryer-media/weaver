// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{DispatchFixture, Duration, Instant, JobId};

impl DispatchFixture {
    pub const LOG_INTERVAL: Duration = crate::pipeline::download::DISPATCH_INELIGIBLE_LOG_INTERVAL;

    pub fn last_ineligible_log(&self, id: JobId) -> Option<Instant> {
        self.0.dispatch_ineligible_log_throttle.last_emitted_at(&id)
    }

    pub fn last_slot_wait_log(&self) -> Option<Instant> {
        self.0.dispatch_slot_wait_log_throttle.last_emitted_at(&())
    }

    pub fn last_stall_log(&self) -> Option<Instant> {
        self.0.last_download_dispatch_stall_log_at
    }

    // How many jobs may hold a slot at once.
    pub fn set_slots(&mut self, slots: u32) {
        self.0.shared_state.queue.write(|inner| {
            inner.globals.max_concurrent_nzbs = std::num::NonZeroU32::new(slots);
            crate::pipeline::queue::Change::changed(())
        });
    }

    // The job's slot is being written: it is taking one, between its
    // submit and its admission.
    pub fn admitting(&mut self, id: JobId) {
        self.0.nzb_admitted.remove(&id);
        self.0.nzb_admitting.insert(id);
    }

    // The job was paused and let its slot go, as a pause does.
    pub fn pause_and_release(&mut self, id: JobId) {
        self.request_pause(id);
        self.0.jobs.get_mut(&id).unwrap().run_state = crate::RunState::Paused;
        self.0.nzb_admitted.remove(&id);
    }
}
