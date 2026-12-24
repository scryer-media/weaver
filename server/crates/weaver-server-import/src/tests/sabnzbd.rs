// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{
    SABNZBD, all_text, assert_absent, assert_skipped, at, read, schedule, skipped, try_read,
};
use crate::{
    CategoryPriority, CategoryScripts, CertificateCheck, ExternalCommands, ImportError, ImportPlan,
    ImportedCategory, ImportedFolders, ImportedLimits, ImportedSchedule, ImportedScheduleAction,
    ImportedScript, ImportedServer, ImportedServerRef, ImportedWeekday, PostProcessing,
    ScriptTrigger, Secret, SkipReason, SourceClient, TlsMode,
};

fn plan(text: &str) -> ImportPlan {
    read(SourceClient::Sabnzbd, text)
}

fn error(text: &str) -> ImportError {
    try_read(SourceClient::Sabnzbd, text).expect_err("a refused config")
}

/// The one server of a config, with these extra lines.
fn server(lines: &str) -> (ImportPlan, ImportedServer) {
    let plan = plan(&format!(
        "[misc]\nconfig_conversion_version = 6\n[servers]\n[[s]]\nhost = h\n{lines}\n"
    ));
    let server = plan.servers[0].clone();
    (plan, server)
}

fn category(lines: &str) -> (ImportPlan, ImportedCategory) {
    let plan = plan(&format!("[misc]\n[categories]\n[[c]]\n{lines}\n"));
    let category = plan.categories[0].clone();
    (plan, category)
}

#[test]
fn a_whole_config_is_read() {
    let plan = plan(SABNZBD);
    assert_eq!(
        plan.servers,
        [
            ImportedServer {
                display_name: "Primary".to_owned(),
                host: "news.primary.invalid".to_owned(),
                port: 563,
                tls: TlsMode::On(CertificateCheck::Strict),
                user_name: Some("reader1".to_owned()),
                password: Some(Secret::new("pa,ss#1")),
                connections: 30,
                priority: 0,
                enabled: true,
                retention_days: Some(4200),
                optional: false,
            },
            ImportedServer {
                display_name: "block.invalid".to_owned(),
                host: "block.invalid".to_owned(),
                port: 119,
                tls: TlsMode::Off,
                user_name: Some("reader2".to_owned()),
                password: Some(Secret::new("block-pass")),
                connections: 8,
                priority: 5,
                enabled: false,
                retention_days: None,
                optional: true,
            },
        ]
    );
    assert_eq!(
        plan.folders,
        ImportedFolders {
            main: None,
            complete: Some("/srv/media/complete".to_owned()),
            incomplete: Some("Downloads/incomplete".to_owned()),
            scripts: Some("scripts".to_owned()),
            watch: Some("/srv/media/watch".to_owned()),
        }
    );
    assert_eq!(
        plan.limits,
        ImportedLimits {
            download: Some(10 * 1024 * 1024),
            upload: None,
        }
    );
    assert_eq!(
        plan.categories,
        [
            ImportedCategory {
                name: "*".to_owned(),
                folder: None,
                job_folders: true,
                scripts: CategoryScripts::Named(vec!["after.py".to_owned()]),
                priority: Some(CategoryPriority::Normal),
                post_processing: Some(PostProcessing::RepairUnpackDelete),
                save_path: None,
            },
            ImportedCategory {
                name: "movies".to_owned(),
                folder: Some("movies".to_owned()),
                job_folders: true,
                scripts: CategoryScripts::ClientDefault,
                priority: Some(CategoryPriority::ClientDefault),
                post_processing: None,
                save_path: None,
            },
            ImportedCategory {
                name: "tv".to_owned(),
                folder: Some("/srv/tv".to_owned()),
                job_folders: false,
                scripts: CategoryScripts::Named(vec!["tv.sh".to_owned()]),
                priority: Some(CategoryPriority::High),
                post_processing: Some(PostProcessing::RepairUnpack),
                save_path: None,
            },
            ImportedCategory {
                name: "software".to_owned(),
                folder: Some("software".to_owned()),
                job_folders: true,
                scripts: CategoryScripts::NoScript,
                priority: Some(CategoryPriority::Paused),
                post_processing: Some(PostProcessing::DownloadOnly),
                save_path: None,
            },
        ]
    );
    assert_eq!(
        plan.schedules,
        [
            schedule(
                &[],
                at(3, 0),
                ImportedScheduleAction::DownloadLimit(Some(10 * 1024 * 1024)),
            ),
            schedule(
                &[ImportedWeekday::Monday],
                at(6, 30),
                ImportedScheduleAction::ResumeAll,
            ),
            ImportedSchedule {
                enabled: false,
                ..schedule(
                    &[ImportedWeekday::Saturday, ImportedWeekday::Sunday],
                    at(22, 0),
                    ImportedScheduleAction::ServerOff(ImportedServerRef {
                        name: "block.invalid".to_owned(),
                        server: Some(1),
                    }),
                )
            },
            schedule(&[], at(4, 15), ImportedScheduleAction::ScanWatchFolder),
        ]
    );
    let script = |name: &str, trigger, is_default, categories: &[&str]| ImportedScript {
        file_name: name.to_owned(),
        triggers: vec![trigger],
        is_default,
        categories: categories.iter().map(|name| (*name).to_owned()).collect(),
        options: Vec::new(),
    };
    assert_eq!(
        plan.scripts,
        [
            script("check_name.py", ScriptTrigger::Scan, false, &[]),
            script("after.py", ScriptTrigger::PostProcessing, true, &["*"]),
            script("tv.sh", ScriptTrigger::PostProcessing, false, &["tv"]),
        ]
    );
    assert_eq!(plan.external_commands, ExternalCommands::default());
    assert_eq!(plan.torrent_settings, None);
}

#[test]
fn what_is_left_out_is_listed() {
    let plan = plan(SABNZBD);
    assert_skipped(
        &plan,
        &[
            ("__version__", SkipReason::NoPlanField),
            ("misc.host", SkipReason::OwnInterface),
            ("misc.username", SkipReason::OwnInterface),
            ("misc.password", SkipReason::OwnInterface),
            ("misc.api_key", SkipReason::OwnInterface),
            ("misc.nzb_key", SkipReason::OwnInterface),
            ("misc.history_retention_option", SkipReason::QueueOrHistory),
            ("misc.schedlines[5]", SkipReason::Schedule),
            ("misc.rss_rate", SkipReason::Rss),
            ("misc.email_pwd", SkipReason::Notification),
            ("misc.end_queue_script", SkipReason::NoMatchingTrigger),
            ("misc.cleanup_list", SkipReason::NoPlanField),
            ("misc.made_up_option", SkipReason::UnknownKey),
            ("logging.log_level", SkipReason::NoPlanField),
            ("pushover.pushover_token", SkipReason::Notification),
            ("nscript.nscript_script", SkipReason::Notification),
            (
                "servers.news.primary.invalid.notes",
                SkipReason::NoPlanField,
            ),
            ("categories.tv.newzbin", SkipReason::NoPlanField),
            ("rss.feed one.uri", SkipReason::Rss),
            (
                "sorters.Series Sorting.sort_string",
                SkipReason::NoPlanField,
            ),
        ],
    );
}

#[test]
fn every_misc_key_is_used_or_listed() {
    let plan = plan(SABNZBD);
    let used = [
        "bandwidth_perc",
        "bandwidth_max",
        "download_dir",
        "complete_dir",
        "script_dir",
        "dirscan_dir",
        "pre_script",
        "schedlines",
    ];
    let misc = SABNZBD
        .split("[misc]\n")
        .nth(1)
        .and_then(|rest| rest.split("[logging]").next())
        .expect("the misc section");
    for line in misc.lines() {
        let key = line.split(" = ").next().expect("a key");
        let listed = skipped(&plan, &format!("misc.{key}")).len();
        assert_eq!(listed, usize::from(!used.contains(&key)), "{key}");
    }
}

#[test]
fn secrets_stay_out_of_debug_and_the_clients_own_out_of_the_plan() {
    let plan = plan(SABNZBD);
    let own = [
        "7765627061737331",
        "webpass1",
        "homeadmin",
        "0123456789abcdef",
        "fedcba9876543210",
        "mail-pass-1",
        "push-token-1",
        "feed-key-1",
    ];
    assert_absent(&all_text(&plan), &own);
    let debug = format!("{plan:?}");
    assert_absent(&debug, &own);
    assert_absent(&debug, &["pa,ss#1", "block-pass", "626c6f636b"]);
}

#[test]
fn quotes_lists_and_comments_are_read_as_the_client_does() {
    for (value, folder) in [
        ("plain  # a comment", Some("plain")),
        ("'single # quoted'", Some("single # quoted")),
        ("\"it's\"", Some("it's")),
        ("\"a\" # \"b\"", Some("a")),
        ("\"\"", None),
        ("", None),
        ("'''first", Some("first\nsecond \"x\"")),
    ] {
        let text = format!("[misc]\ncomplete_dir = {value}\n");
        let text = if value.starts_with("'''") {
            format!("{text}second \"x\"''' # done\nscript_dir = s\n")
        } else {
            text
        };
        assert_eq!(plan(&text).folders.complete.as_deref(), folder, "{value}");
    }
    // A list is no folder.
    for value in ["a, b", "a,", ","] {
        let plan = plan(&format!("[misc]\ncomplete_dir = {value}\n"));
        assert_eq!(plan.folders.complete, None);
        assert_skipped(
            &plan,
            &[("misc.complete_dir", SkipReason::UnsupportedValue)],
        );
    }
}

#[test]
fn quoted_names_and_comments_after_sections_are_read() {
    let plan = plan(
        "[misc] # settings\n\"complete_dir\" = c\n[ categories ]\n[[ \"a ] b\" ]] # one\ndir = d\n[[x]]\n[servers]\n",
    );
    assert_eq!(plan.folders.complete.as_deref(), Some("c"));
    assert_eq!(plan.categories[0].name, "a ] b");
    assert_eq!(plan.categories[0].folder.as_deref(), Some("d"));
    assert_eq!(plan.categories[1].name, "x");
}

#[test]
fn a_line_the_client_refuses_is_an_error() {
    for (text, line) in [
        ("[misc]\nno value\n", 2),
        ("[misc]\n= value\n", 2),
        ("[misc]\nhost = a\nhost = b\n", 3),
        ("[misc]\n[misc]\n", 2),
        ("[misc]\n[[a]\n", 2),
        ("[misc]\n[[[a]]]\n", 2),
        ("[misc]\nhost = \"open\n", 2),
        ("[misc]\nhost = a,,b\n", 2),
        ("[misc]\nhost = '''open\nend\n", 2),
    ] {
        assert_eq!(error(text), ImportError::Malformed { line }, "{text:?}");
    }
    let deep: String = (1..=9)
        .map(|depth| format!("{}s{}\n", "[".repeat(depth), "]".repeat(depth)))
        .collect();
    assert_eq!(
        error(&format!("[misc]\n{deep}")),
        ImportError::SectionTooDeep { line: 10 }
    );
}

#[test]
fn a_newer_config_version_is_refused() {
    assert_eq!(
        error("__version__ = 20\n[misc]\n"),
        ImportError::NewerConfigVersion { found: 20 }
    );
}

#[test]
fn certificate_levels_follow_the_conversion() {
    for (value, check) in [
        ("0", CertificateCheck::Off),
        ("1", CertificateCheck::Minimal),
        ("2", CertificateCheck::Medium),
        ("3", CertificateCheck::Strict),
    ] {
        let (_, server) = server(&format!("ssl = 1\nssl_verify = {value}"));
        assert_eq!(server.tls, TlsMode::On(check));
    }
    let old = plan("[servers]\n[[s]]\nhost = h\nssl = 1\nssl_verify = 2\n[misc]\n");
    assert_eq!(old.servers[0].tls, TlsMode::On(CertificateCheck::Strict));

    let (plan, server) = server("ssl = 1\nssl_verify = 7");
    assert_eq!(server.tls, TlsMode::On(CertificateCheck::Strict));
    assert_skipped(
        &plan,
        &[("servers.s.ssl_verify", SkipReason::UnsupportedValue)],
    );
}

#[test]
fn a_bad_server_value_keeps_the_default_and_is_listed() {
    let (plan, server) = server("port = 70000\nconnections = many\npassword = %(username)s\nx = 1");
    assert_eq!((server.port, server.connections), (119, 1));
    assert_eq!(server.password, None);
    assert_eq!(server.display_name, "s");
    assert_skipped(
        &plan,
        &[
            ("servers.s.port", SkipReason::UnsupportedValue),
            ("servers.s.connections", SkipReason::UnsupportedValue),
            ("servers.s.password", SkipReason::UnsupportedValue),
            ("servers.s.x", SkipReason::UnknownKey),
        ],
    );
}

#[test]
fn a_server_without_a_host_is_incomplete() {
    let plan = plan("[misc]\n[servers]\n[[s]]\nport = 1\n");
    assert!(plan.servers.is_empty());
    assert_skipped(&plan, &[("servers.s", SkipReason::Incomplete)]);
}

#[test]
fn encoded_passwords_are_decoded() {
    for (value, password) in [
        ("!!!encoded!!!c3a9", Some("\u{c3}\u{a9}")),
        ("\"!!!encoded!!!61 9\"", Some("a\t")),
        ("!!!encoded!!!", None),
        ("!!!encoded!!!6", None),
        ("!!!encoded!!!zz", None),
    ] {
        let (_, server) = server(&format!("password = {value}"));
        assert_eq!(
            server.password.as_ref().map(Secret::expose),
            password,
            "{value}"
        );
    }
}

#[test]
fn rates_take_the_clients_units() {
    for (lines, limit) in [
        ("bandwidth_max = 1.5 k", Some(1536)),
        ("bandwidth_max = 2G", Some(2 << 30)),
        ("bandwidth_max = 1000", Some(1000)),
        ("bandwidth_max = 10M\nbandwidth_perc = 0", None),
        ("bandwidth_max = 1K\nbandwidth_perc = 400", Some(1024)),
        ("bandwidth_max = \"\"", None),
        ("bandwidth_perc = 50", None),
    ] {
        let plan = plan(&format!("[misc]\n{lines}\n"));
        assert_eq!(plan.limits.download, limit, "{lines}");
        assert!(plan.skipped.is_empty(), "{lines}");
    }
    let plan = plan("[misc]\nbandwidth_max = -1\n");
    assert_eq!(plan.limits.download, None);
    assert_skipped(
        &plan,
        &[("misc.bandwidth_max", SkipReason::UnsupportedValue)],
    );
}

#[test]
fn category_values_are_converted_or_listed() {
    for (value, priority) in [
        ("2", CategoryPriority::Force),
        ("-1", CategoryPriority::Low),
        ("-4", CategoryPriority::Stop),
    ] {
        let (_, category) = category(&format!("priority = {value}"));
        assert_eq!(category.priority, Some(priority));
    }
    let (_, repair) = category("pp = 1");
    assert_eq!(repair.post_processing, Some(PostProcessing::Repair));
    let (plan, category) = category("priority = 9\npp = all");
    assert_eq!((category.priority, category.post_processing), (None, None));
    assert_skipped(
        &plan,
        &[
            ("categories.c.priority", SkipReason::UnsupportedValue),
            ("categories.c.pp", SkipReason::UnsupportedValue),
        ],
    );
}

fn schedules(lines: &str) -> ImportPlan {
    plan(&format!(
        "[misc]\nbandwidth_max = 10M\nschedlines = {lines}\n[servers]\n[[s]]\nhost = h\ndisplayname = Main\n[[t]]\n"
    ))
}

#[test]
fn schedule_actions_are_converted() {
    let server = |name: &str, server| ImportedServerRef {
        name: name.to_owned(),
        server,
    };
    for (action, converted) in [
        ("pause", ImportedScheduleAction::PauseDownload),
        ("PAUSE_ALL", ImportedScheduleAction::PauseAll),
        ("resume", ImportedScheduleAction::ResumeAll),
        ("pause_post", ImportedScheduleAction::PausePostProcessing),
        ("resume_post", ImportedScheduleAction::ResumePostProcessing),
        ("rss_scan", ImportedScheduleAction::FetchFeeds),
        ("enable_quota", ImportedScheduleAction::QuotaOn),
        ("disable_quota", ImportedScheduleAction::QuotaOff),
        ("remove_failed", ImportedScheduleAction::RemoveFailed),
        ("remove_completed", ImportedScheduleAction::RemoveCompleted),
        (
            "enable_server s",
            ImportedScheduleAction::ServerOn(server("Main", Some(0))),
        ),
        (
            "disable_server gone",
            ImportedScheduleAction::ServerOff(server("gone", None)),
        ),
        (
            "speedlimit 25",
            ImportedScheduleAction::DownloadLimit(Some(2_621_440)),
        ),
        (
            "speedlimit 50%",
            ImportedScheduleAction::DownloadLimit(Some(5_242_880)),
        ),
        (
            "speedlimit 200%",
            ImportedScheduleAction::DownloadLimit(Some(20_971_520)),
        ),
        (
            "speedlimit 500K",
            ImportedScheduleAction::DownloadLimit(Some(512_000)),
        ),
        ("speedlimit 0", ImportedScheduleAction::DownloadLimit(None)),
    ] {
        let plan = schedules(&format!("1 5 23 12 {action},"));
        assert_eq!(
            plan.schedules,
            [schedule(
                &[ImportedWeekday::Monday, ImportedWeekday::Tuesday],
                at(23, 5),
                converted,
            )],
            "{action}"
        );
    }
}

#[test]
fn schedules_that_cannot_be_stated_are_listed() {
    for (line, reason) in [
        ("1 0 3 1 shutdown", SkipReason::Schedule),
        ("1 0 3 1 restart", SkipReason::Schedule),
        ("1 0 3 1 create_backup", SkipReason::Schedule),
        ("1 0 3 1 pause_all_low", SkipReason::Schedule),
        ("1 0 3 1 pause_cat tv", SkipReason::Schedule),
        ("1 0 3 1 dance", SkipReason::IgnoredByClient),
        ("1 0 3 1 speedlimit", SkipReason::IgnoredByClient),
        ("1 0 3 1", SkipReason::IgnoredByClient),
        ("1 60 3 1 pause", SkipReason::UnsupportedValue),
        ("1 0 24 1 pause", SkipReason::UnsupportedValue),
        ("1 0 x 1 pause", SkipReason::UnsupportedValue),
        ("1 0 3 89 pause", SkipReason::UnsupportedValue),
        ("1 0 3 1 speedlimit x%", SkipReason::UnsupportedValue),
        ("1 0 3 1 speedlimit 1 2", SkipReason::UnsupportedValue),
    ] {
        let plan = schedules(&format!("{line}, 1 0 3 * pause"));
        assert_eq!(
            plan.schedules,
            [schedule(
                &[],
                at(3, 0),
                ImportedScheduleAction::PauseDownload
            )],
            "{line}"
        );
        assert_eq!(skipped(&plan, "misc.schedlines[1]"), [reason], "{line}");
    }
    // A share of a line speed that is not given.
    let unset = plan("[misc]\nschedlines = 1 0 3 1 speedlimit 50,\n");
    assert_skipped(
        &unset,
        &[("misc.schedlines[1]", SkipReason::UnsupportedValue)],
    );
    let text = schedules("1 0 3 1 pause");
    assert!(text.schedules.is_empty());
    assert_skipped(&text, &[("misc.schedlines", SkipReason::UnsupportedValue)]);
    let empty = schedules("\"\"");
    assert!(empty.schedules.is_empty());
    assert!(skipped(&empty, "misc.schedlines").is_empty());
}
