// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

use crate::HardwareProfileInForce;
use crate::runtime::{HardwareProfile, ProfileTuning, Reservations};

// `webrtc` is whether the saved WebRTC setting is on, so its memory is
// counted.
pub(super) fn tune(
    shared: &SharedPipelineState,
    profile: HardwareProfile,
    probe: &SystemProfile,
    webrtc: bool,
) -> ProfileTuning {
    let runtime = shared.proxy_runtime();
    let memory = runtime
        .as_ref()
        .map(|r| r.network.i2p_memory())
        .unwrap_or_default();
    let tuning = profile.tuning(probe, Reservations::webrtc(webrtc).with_i2p(memory));
    if let Some(runtime) = runtime {
        runtime.network.update_i2p_allowance(tuning.i2p);
    }
    tuning
}

impl Pipeline {
    // Make `profile` the operator's choice. A profile this machine cannot
    // honour is never offered, so one arriving here means the machine shrank
    // since it was offered; the recommendation stands in, as it does at
    // startup.
    pub fn set_configured_hardware_profile(&mut self, profile: HardwareProfile) {
        let probe = self.tuner.system_profile();
        self.configured_hardware_profile = match profile.unmet_requirement(probe) {
            None => profile,
            Some(requirement) => {
                let recommended = HardwareProfile::recommended(probe);
                warn!(
                    requested = profile.as_str(),
                    using = recommended.as_str(),
                    requirement = %requirement,
                    "hardware profile unavailable on this machine; using the recommendation"
                );
                recommended
            }
        };
        self.apply_hardware_profile_in_force();
    }

    // Record the profile the schedule asks for, or `None` when no schedule
    // rule asks for one. A profile this machine cannot honour is skipped:
    // the operator's choice stays in force and the skip is logged once here,
    // since the schedule only sends a profile when it changes.
    pub(super) fn set_scheduled_hardware_profile(&mut self, profile: Option<HardwareProfile>) {
        if let Some(profile) = profile
            && let Some(requirement) = profile.unmet_requirement(self.tuner.system_profile())
        {
            warn!(
                scheduled = profile.as_str(),
                using = self.configured_hardware_profile.as_str(),
                requirement = %requirement,
                "scheduled hardware profile unavailable on this machine; keeping the chosen profile"
            );
        }
        self.scheduled_hardware_profile = profile;
        self.apply_hardware_profile_in_force();
    }

    // Count WebRTC's memory in the tuning while the saved setting is on.
    pub fn set_webrtc(&mut self, webrtc: bool) {
        self.webrtc = webrtc;
        self.apply_hardware_profile_in_force();
    }

    // The scheduled profile when there is one this machine can honour, the
    // operator's choice otherwise.
    fn hardware_profile_in_force(&self) -> HardwareProfileInForce {
        let probe = self.tuner.system_profile();
        let scheduled = self
            .scheduled_hardware_profile
            .filter(|profile| profile.unmet_requirement(probe).is_none());
        HardwareProfileInForce {
            active: scheduled.unwrap_or(self.configured_hardware_profile),
            scheduled,
            webrtc: self.webrtc,
        }
    }

    // Size every volume's buffer limits on the profile in force, the
    // machine's memory and the configured connections: when either of the
    // first and last changes. A job stopped at a volume's old limit looks
    // again.
    pub(in crate::pipeline) fn size_volume_buffers(&mut self) {
        let (figure_bytes, memory_ceiling_bytes) = super::runtime::volume_buffer_figure(
            self.hardware_profile_in_force().active,
            self.tuner.system_profile(),
            self.tuner.connection_limit(),
        );
        if self
            .volume_buffers
            .set_figure(figure_bytes, memory_ceiling_bytes)
        {
            self.volume_room_taken();
        }
    }

    // A saved route can add or release a router reservation, and the
    // operator can change its memory choice. Refit only when the choice the
    // plan was fitted for changed.
    pub(super) fn refresh_i2p_memory(&mut self) {
        let tuning = self.tuner.profile_tuning();
        if let Some(runtime) = self.shared_state.proxy_runtime()
            && runtime.network.i2p_memory() != tuning.i2p_memory
        {
            self.apply_hardware_profile_in_force();
        }
    }

    // Put the limits of the profile in force behind everything that starts
    // from now on.
    //
    // Active pipeline work keeps its existing grant. Each limit is taken where an
    // activity starts: a download reads the tuner when it is dispatched, a
    // decode when it is spawned, a graph run or repair takes the grant,
    // the extraction limits and its memory-budget view when it is admitted.
    // Replacing them here therefore leaves running work with what it started
    // on and gives the next activity the new values. A replaced pool is
    // dropped when the last activity holding it finishes.
    fn apply_hardware_profile_in_force(&mut self) {
        let in_force = self.hardware_profile_in_force();
        self.shared_state.set_hardware_profile_in_force(in_force);
        self.size_volume_buffers();
        let tuning = tune(
            &self.shared_state,
            in_force.active,
            self.tuner.system_profile(),
            in_force.webrtc,
        );
        crate::proxies::set_usenet_receive_bytes(tuning.wireguard_usenet_receive_bytes);
        if tuning == self.tuner.profile_tuning() {
            return;
        }

        self.tuner.set_profile_tuning(tuning);
        self.shared_state
            .set_sevenz_decode_memory_bytes(tuning.sevenz_decode_memory_bytes);

        let limits = self
            .extraction_limits
            .with_profile_ceiling(tuning.extraction_memory_bytes);
        if limits.max_memory_bytes != self.extraction_limits.max_memory_bytes {
            self.process_memory_budget = Arc::new(
                self.process_memory_budget
                    .with_limit(limits.max_memory_bytes),
            );
            self.extraction_limits = Arc::new(limits);
        }

        let extract_threads = self.tuner.params().extract_thread_count;
        self.graph_hardware.follow(&self.tuner);
        // The decode pool follows the profile; reservations already granted
        // stand.
        self.graph_decode.follow(&self.graph_hardware.grant().run);

        info!(
            hardware_profile = in_force.active.as_str(),
            scheduled = in_force.scheduled.is_some(),
            webrtc = in_force.webrtc,
            max_downloads = self.tuner.params().max_concurrent_downloads,
            decode_threads = self.tuner.params().decode_thread_count,
            extract_threads,
            sevenz_decode_memory_mb = tuning.sevenz_decode_memory_bytes / (1024 * 1024),
            repair_memory_mb = tuning.repair_memory_bytes / (1024 * 1024),
            memory_planned_mb = tuning.memory_plan.planned_bytes() / (1024 * 1024),
            extraction_memory_mb = self.extraction_limits.max_memory_bytes / (1024 * 1024),
            "hardware profile in force changed; applies to work that starts from now on"
        );

        // A raised download cap is used at once rather than at the next
        // completion, and a raised pool admits the runs waiting for it.
        self.dispatch_downloads();
        self.wake_memory_waiters();
    }
}
