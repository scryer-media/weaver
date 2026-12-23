// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::SkipReason;

/// Why a key outside the plan is left out. Names from `cfg.py` L390-L796.
pub(super) fn misc_reason(key: &str) -> SkipReason {
    match key {
        // cfg.py L404-L444, L581-L587, L608-L616: the web interface and the API.
        "username"
        | "password"
        | "api_key"
        | "nzb_key"
        | "host"
        | "port"
        | "https_port"
        | "enable_https"
        | "https_cert"
        | "https_key"
        | "https_chain"
        | "inet_exposure"
        | "local_ranges"
        | "host_whitelist"
        | "url_base"
        | "xff_trusted_hosts"
        | "verify_xff_header"
        | "x_frame_options"
        | "api_warnings"
        | "api_logging"
        | "web_color"
        | "interface_settings"
        | "refresh_rate"
        | "queue_limit"
        | "history_limit"
        | "auto_browser"
        | "enable_broadcast"
        | "ipv6_hosting"
        | "ssdp_broadcast_interval" => SkipReason::OwnInterface,
        // cfg.py L471-L472, L521-L523, L558-L559.
        "nzb_backup_dir"
        | "admin_dir"
        | "history_retention"
        | "history_retention_option"
        | "history_retention_number"
        | "start_paused"
        | "preserve_paused_state" => SkipReason::QueueOrHistory,
        // cfg.py L551, L571, L595.
        "rss_rate" | "rss_filenames" | "rss_odd_titles" => SkipReason::Rss,
        // cfg.py L550.
        "schedlines" => SkipReason::Schedule,
        // cfg.py L626-L636.
        "email_server" | "email_to" | "email_from" | "email_account" | "email_pwd"
        | "email_endjob" | "email_full" | "email_dir" | "email_rss" | "email_cats" => {
            SkipReason::Notification
        }
        _ if MISC_WITHOUT_FIELD.contains(&key) => SkipReason::NoPlanField,
        _ => SkipReason::UnknownKey,
    }
}

/// The remaining `[misc]` options of `cfg.py`, and `par_option`, which L963
/// still reads.
const MISC_WITHOUT_FIELD: &[&str] = &[
    "action_on_unwanted_extensions",
    "allow_incomplete_nzb",
    "allow_old_ssl_tls",
    "ampm",
    "auto_disconnect",
    "auto_sort",
    "backup_dir",
    "backup_for_duplicates",
    "cache_limit",
    "check_new_rel",
    "cleanup_list",
    "complete_free",
    "config_conversion_version",
    "config_lock",
    "date_categories",
    "date_sort_string",
    "deobfuscate_final_filenames",
    "direct_decode",
    "direct_unpack",
    "direct_unpack_tested",
    "direct_unpack_threads",
    "direct_write",
    "dirscan_speed",
    "disable_archive",
    "download_free",
    "downloader_sleep_time",
    "dupes_propercheck",
    "enable_7zip",
    "enable_all_par",
    "enable_date_sorting",
    "enable_filejoin",
    "enable_https_verification",
    "enable_movie_sorting",
    "enable_nzbsearch",
    "enable_par_cleanup",
    "enable_recursive",
    "enable_season_sorting",
    "enable_tar",
    "enable_tsjoin",
    "enable_tv_sorting",
    "enable_unrar",
    "episode_rename_limit",
    "ext_rename_ignore",
    "fail_hopeless_jobs",
    "fast_fail",
    "fixed_ports",
    "flat_unpack",
    "folder_rename",
    "fulldisk_autoresume",
    "helpful_warnings",
    "ignore_samples",
    "ignore_unrar_dates",
    "ionice",
    "ipv6_servers",
    "ipv6_staging",
    "keep_awake",
    "language",
    "log_dir",
    "max_art_tries",
    "max_foldername_length",
    "max_url_retries",
    "movie_categories",
    "movie_rename_limit",
    "movie_sort_extra",
    "movie_sort_string",
    "new_nzb_on_failure",
    "nice",
    "no_dupes",
    "no_penalties",
    "no_series_dupes",
    "no_smart_dupes",
    "nomedia_marker",
    "notified_new_skin",
    "outgoing_nntp_ip",
    "overwrite_files",
    "par2_file_threads",
    "par2_quick_verify",
    "par2_threads",
    "par_option",
    "password_file",
    "pause_on_post_processing",
    "pause_on_pwrar",
    "permissions",
    "pre_check",
    "process_unpacked_par2",
    "propagation_delay",
    "queue_complete",
    "queue_complete_pers",
    "quick_check_ext_ignore",
    "quota_day",
    "quota_period",
    "quota_resume",
    "quota_size",
    "receive_threads",
    "replace_dots",
    "replace_spaces",
    "replace_underscores",
    "req_completion_rate",
    "safe_postproc",
    "sanitize_safe",
    "script_can_fail",
    "selftest_host",
    "sfv_check",
    "size_limit",
    "socks5_proxy_url",
    "sorters_converted",
    "switchinterval",
    "top_only",
    "tray_icon",
    "tv_categories",
    "tv_sort_string",
    "unrar_parameters",
    "unwanted_extensions",
    "unwanted_extensions_mode",
    "wait_ext_drive",
    "wait_for_dfolder",
    "warn_dupl_jobs",
    "win_process_prio",
];
