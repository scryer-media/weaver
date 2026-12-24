// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub fn is_known_migration_hook_id(hook_id: &str) -> bool {
    matches!(
        hook_id,
        "adopt_legacy_schema_to_21"
            | "upgrade_to_schema_22"
            | "upgrade_to_schema_23"
            | "upgrade_to_schema_25"
            | "restart_active_jobs_drop_active_segments_v28"
            | "move_isp_cap_to_system_egress_v53"
            | "move_script_wiring_to_instances_v55"
            | "default_unwanted_extensions_v56"
            | "raise_script_concurrency_v58"
            | "name_proxy_resolvers_v64"
            | "move_nzbs_and_outlines_v85"
            | "fill_history_release_names_v87"
            | "fill_history_search_keys_v88"
            | "seed_history_retention_v89"
            | "trim_servers_to_limit_v92"
            | "move_bandwidth_to_networking_v94"
            | "fill_tracker_hosts_v105"
            | "dns_profiles_from_proxies_v125"
            | "fill_torrent_private_v126"
            | "move_torrent_metainfo_outputs_v140"
            | "move_torrent_saved_peers_v156"
            | "move_job_attributes_v157"
            | "move_rss_attributes_v158"
            | "move_history_attributes_v159"
            | "move_candidate_attributes_v160"
            | "one_form_per_stored_value_v197"
    )
}

pub fn validate_migration_hook_id(hook_id: &str) -> Result<(), String> {
    if is_known_migration_hook_id(hook_id) {
        Ok(())
    } else {
        Err(format!("unknown migration hook id '{hook_id}'"))
    }
}
