// The API tests, built as one binary: each file is a module of it.

#![recursion_limit = "256"]

mod common;
mod cross_seed_search_sources;

mod auth_and_keys;
mod backups;
mod bulk_and_speed;
mod category_management;
mod client_import;
mod directory_browser;
mod events_and_timeline;
mod facade_schema;
mod i2p_schema;
mod job_queries;
mod job_tags;
mod metrics_and_status;
mod network_access;
mod networking;
mod oidc_provider;
mod on_a_share;
mod post_processing;
mod posting;
mod proxies;
mod rss;
mod rules;
mod schedules;
mod script_run;
mod script_runtimes;
mod secrets;
mod security_policy;
mod server_management;
mod settings;
mod sign_in_methods;
mod smb_discovery;
mod smb_shares;
mod speed_test;
mod submit_and_lifecycle;
mod submit_any;
mod subscriptions;
mod support_report;
mod system_info;
mod torrents;
mod typed_errors;
mod usage_history;
mod vpn_providers;
mod webhooks;

#[cfg(unix)]
mod tests {
    // Re-executed as the real supervisor by the wrapper
    // `tag_reporting_queue_script_for_test` writes.
    #[test]
    fn post_processing_supervisor_child() {
        weaver_server_core::post_processing::events::post_processing_supervisor_child_for_test();
    }
}
