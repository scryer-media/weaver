// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{
    CATEGORIES, QBITTORRENT, all_text, assert_absent, assert_skipped, at, read, schedule, skipped,
};
use crate::{
    CategoryScripts, EncryptionMode, ExternalCommand, ExternalCommands, ImportInput, ImportPlan,
    ImportedCategory, ImportedFolders, ImportedLimits, ImportedSchedule, ImportedScheduleAction,
    ImportedWeekday, Limit, LimitAction, LimitMatch, ListenPort, ScriptTrigger, SkipReason,
    SourceClient, TorrentSettings, parse, qbittorrent::keys,
};

fn plan(text: &str) -> ImportPlan {
    read(SourceClient::Qbittorrent, text)
}

/// The settings of a `[BitTorrent]` section, at the newest version.
fn session(lines: &str) -> (ImportPlan, TorrentSettings) {
    let plan = plan(&format!(
        "[Meta]\nMigrationVersion=12\n[BitTorrent]\n{lines}\n"
    ));
    let settings = plan.torrent_settings.clone().expect("torrent settings");
    (plan, settings)
}

fn save_path(value: &str) -> Option<String> {
    session(&format!("Session\\DefaultSavePath={value}"))
        .1
        .default_save_path
}

fn category(name: &str, save_path: Option<&str>) -> ImportedCategory {
    ImportedCategory {
        name: name.to_owned(),
        folder: None,
        job_folders: true,
        scripts: CategoryScripts::ClientDefault,
        priority: None,
        post_processing: None,
        save_path: save_path.map(str::to_owned),
    }
}

#[test]
fn a_whole_config_is_read() {
    let plan = parse(
        SourceClient::Qbittorrent,
        ImportInput {
            config: QBITTORRENT.as_bytes(),
            categories: Some(CATEGORIES.as_bytes()),
        },
    )
    .expect("a readable config");
    assert!(plan.servers.is_empty());
    assert!(plan.scripts.is_empty());
    assert_eq!(
        plan.folders,
        ImportedFolders {
            main: None,
            complete: Some("/downloads/complete".to_owned()),
            incomplete: Some("/downloads/incomplete".to_owned()),
            scripts: None,
            watch: Some("/srv/watch".to_owned()),
        }
    );
    assert_eq!(
        plan.limits,
        ImportedLimits {
            download: Some(10240 * 1024),
            upload: Some(512 * 1024),
        }
    );
    // Hours that end on the next day.
    let friday = [ImportedWeekday::Friday];
    let saturday = [ImportedWeekday::Saturday];
    assert_eq!(
        plan.schedules,
        [
            schedule(
                &friday,
                at(22, 0),
                ImportedScheduleAction::DownloadLimit(Some(1024 * 1024)),
            ),
            schedule(
                &friday,
                at(22, 0),
                ImportedScheduleAction::UploadLimit(None)
            ),
            schedule(
                &saturday,
                at(6, 30),
                ImportedScheduleAction::DownloadLimit(Some(10240 * 1024)),
            ),
            schedule(
                &saturday,
                at(6, 30),
                ImportedScheduleAction::UploadLimit(Some(512 * 1024)),
            ),
        ]
    );
    for key in [
        "BitTorrent/Session/AlternativeGlobalDLSpeedLimit",
        "BitTorrent/Session/BandwidthSchedulerEnabled",
        "Preferences/Scheduler/days",
        "Preferences/Scheduler/end_time",
        "Preferences/Scheduler/start_time",
    ] {
        assert!(skipped(&plan, key).is_empty(), "{key}");
    }
    assert_eq!(
        plan.categories,
        [
            category("books/audio", None),
            category("linux", Some("/downloads/linux")),
        ]
    );
    assert_eq!(
        plan.external_commands,
        ExternalCommands {
            on_added: Some(ExternalCommand {
                command_line: "/scripts/added.sh \"%N\"".to_owned(),
                enabled: false,
                trigger: ScriptTrigger::TorrentAdded,
            }),
            on_finished: Some(ExternalCommand {
                command_line: "curl -d \"hash=%I\" http://127.0.0.1:9000/?token=hook-token-1; true"
                    .to_owned(),
                enabled: true,
                trigger: ScriptTrigger::TorrentFinished,
            }),
        }
    );
    assert_eq!(
        plan.torrent_settings,
        Some(TorrentSettings {
            listen_port: Some(ListenPort::Fixed(51413)),
            ratio_limit: Some(Limit::At(2.5)),
            seeding_minutes_limit: Some(Limit::At(10080)),
            inactive_seeding_minutes_limit: Some(Limit::Unlimited),
            limit_action: Some(LimitAction::RemoveWithContent),
            limit_match: Some(LimitMatch::Any),
            default_save_path: Some("/downloads/complete".to_owned()),
            temp_path: Some("/downloads/incomplete".to_owned()),
            temp_path_enabled: Some(true),
            max_connections: Some(Limit::Unlimited),
            max_connections_per_torrent: Some(Limit::At(100)),
            max_uploads: Some(Limit::At(40)),
            max_uploads_per_torrent: Some(Limit::Unlimited),
            dht: Some(false),
            pex: Some(true),
            lsd: Some(false),
            anonymous_mode: Some(false),
            encryption: Some(EncryptionMode::Required),
        })
    );
    assert_skipped(
        &plan,
        &[
            ("Application/FileLogger/Path", SkipReason::NoPlanField),
            ("BitTorrent/MergeTrackersEnabled", SkipReason::NoPlanField),
            ("BitTorrent/Session/Categories", SkipReason::IgnoredByClient),
            (
                "BitTorrent/Session/QueueingSystemEnabled",
                SkipReason::NoPlanField,
            ),
            ("BitTorrent/Session/Tags", SkipReason::QueueOrHistory),
            ("BitTorrent/Session/MadeUp", SkipReason::UnknownKey),
            ("Network/Proxy/Password", SkipReason::NoPlanField),
            (
                "Preferences/Connection/PortRangeMin",
                SkipReason::IgnoredByClient,
            ),
            ("Preferences/General/Locale", SkipReason::NoPlanField),
            (
                "Preferences/MailNotification/password",
                SkipReason::Notification,
            ),
            ("RSS/AutoDownloader/DownloadRepacks", SkipReason::Rss),
            ("WebUI/APIKey", SkipReason::OwnInterface),
            ("WebUI/Password_PBKDF2", SkipReason::OwnInterface),
            ("WebUI/Username", SkipReason::OwnInterface),
            (
                "categories.json: books/audio.ratio_limit",
                SkipReason::NoPlanField,
            ),
        ],
    );
}

#[test]
fn secrets_stay_out_of_debug_and_the_clients_own_out_of_the_plan() {
    let plan = plan(QBITTORRENT);
    let own = [
        "homeadmin",
        "web-key-1",
        "c2FsdHNhbHQ",
        "d2ViaGFzaA",
        "mail-pass-1",
        "proxy-pass-1",
    ];
    assert_absent(&all_text(&plan), &own);
    let debug = format!("{plan:?}");
    assert_absent(&debug, &own);
    assert_absent(&debug, &["hook-token-1"]);
}

#[test]
fn values_lose_their_escapes_and_quotes() {
    for (value, path) in [
        (r"C:\\Torrents\\user", r"C:\Torrents\user"),
        (r#""a, b; c""#, "a, b; c"),
        ("/a ; a comment", "/a"),
        ("  /a b  ", "/a b"),
        (r#""/a ""#, "/a "),
        (r"caf\xe9/\x65e5\x672c", "caf\u{e9}/\u{65e5}\u{672c}"),
        (r"\xd83d\xde00", "\u{1f600}"),
        (r"\101", "A"),
        (r"@@home", "@home"),
        (r"@home", "@home"),
        (r"@String(x)", "x"),
        ("/a\\\n/b", "/a/b"),
        (r"/a\qb", "/ab"),
    ] {
        assert_eq!(save_path(value).as_deref(), Some(path), "{value}");
    }
}

#[test]
fn names_lose_their_escapes() {
    let plan = plan(
        "; a comment\n[%General]\nA%20b=1\n[General]\nTop\\%U0041=1\n[BitTorrent]\nSession/Port = 7000\nno setting\n",
    );
    assert_skipped(
        &plan,
        &[
            ("General/A b", SkipReason::UnknownKey),
            ("Top/A", SkipReason::UnknownKey),
            ("line 8", SkipReason::NotASetting),
        ],
    );
    let settings = plan.torrent_settings.expect("torrent settings");
    assert_eq!(settings.listen_port, Some(ListenPort::Fixed(7000)));
}

#[test]
fn typed_values_are_unwrapped() {
    let (_, settings) = session(
        "Session\\GlobalMaxRatio=@Variant(\\0\\0\\0\\x87?\\xc0\\0\\0)\n\
         Session\\Port=@Variant(\\0\\0\\0\\x2\\0\\0\\x1a\\xe1)\n\
         Session\\DHTEnabled=@Variant(\\0\\0\\0\\x1\\x1)",
    );
    assert_eq!(settings.ratio_limit, Some(Limit::At(1.5)));
    assert_eq!(settings.listen_port, Some(ListenPort::Fixed(6881)));
    assert_eq!(settings.dht, Some(true));
}

#[test]
fn a_damaged_typed_value_is_listed() {
    let (plan, settings) = session(
        "Session\\Port=@Variant(\\0\\0\\0\\x2\\0)\n\
         Session\\Categories=@Variant(\\0\\0\\0\\b\\xff\\xff\\xff\\xff\\0)\n\
         Session\\DefaultSavePath=@ByteArray(abc)\nSession\\TempPath=a, b\nSession\\LSDEnabled=@Invalid()",
    );
    assert_eq!(
        settings,
        TorrentSettings::default(),
        "none of the values is of use"
    );
    assert_skipped(
        &plan,
        &[
            ("BitTorrent/Session/Port", SkipReason::UnsupportedValue),
            (
                "BitTorrent/Session/Categories",
                SkipReason::UnsupportedValue,
            ),
            (
                "BitTorrent/Session/DefaultSavePath",
                SkipReason::UnsupportedValue,
            ),
            ("BitTorrent/Session/TempPath", SkipReason::UnsupportedValue),
            ("BitTorrent/Session/LSDEnabled", SkipReason::IgnoredByClient),
        ],
    );
}

#[test]
fn categories_from_before_their_own_file_are_read() {
    let (plan, _) = session(
        "Session\\Categories=@Variant(\\0\\0\\0\\b\\0\\0\\0\\x1\\0\\0\\0\\x4\\0t\\0v\\0\\0\\0\\n\\0\\0\\0\\x4\\0/\\0t)",
    );
    assert_eq!(plan.categories, [category("tv", Some("/t"))]);
}

#[test]
fn an_old_name_counts_until_the_client_has_renamed_it() {
    let lines = "[BitTorrent]\nSession\\Port=2\n[Preferences]\nConnection\\PortRangeMin=1\n";
    let old = plan(lines);
    assert_eq!(
        old.torrent_settings
            .as_ref()
            .and_then(|settings| settings.listen_port),
        Some(ListenPort::Fixed(1))
    );
    assert_skipped(
        &old,
        &[("BitTorrent/Session/Port", SkipReason::IgnoredByClient)],
    );
    assert!(skipped(&old, "Preferences/Connection/PortRangeMin").is_empty());

    let new = plan(&format!("{lines}[Meta]\nMigrationVersion=2\n"));
    assert_eq!(
        new.torrent_settings
            .as_ref()
            .and_then(|settings| settings.listen_port),
        Some(ListenPort::Fixed(2))
    );
    assert_skipped(
        &new,
        &[(
            "Preferences/Connection/PortRangeMin",
            SkipReason::IgnoredByClient,
        )],
    );
}

#[test]
fn a_random_port_is_one_the_client_picks() {
    for lines in ["Session\\Port=-1", "Session\\Port=0"] {
        assert_eq!(session(lines).1.listen_port, Some(ListenPort::Random));
    }
    let old = plan("[BitTorrent]\nSession\\Port=7000\nSession\\UseRandomPort=true\n");
    let settings = old.torrent_settings.expect("torrent settings");
    assert_eq!(settings.listen_port, Some(ListenPort::Random));
}

#[test]
fn the_action_at_the_limit_was_a_number_once() {
    for (number, action) in [
        (0, Some(LimitAction::Stop)),
        (1, Some(LimitAction::Remove)),
        (2, Some(LimitAction::SuperSeed)),
        (3, Some(LimitAction::RemoveWithContent)),
        (4, None),
    ] {
        let plan = plan(&format!(
            "[Meta]\nMigrationVersion=6\n[BitTorrent]\nSession\\MaxRatioAction={number}\n"
        ));
        let settings = plan.torrent_settings.expect("torrent settings");
        assert_eq!(settings.limit_action, action);
    }
    let (plan, settings) = session(
        "Session\\MaxRatioAction=1\nSession\\ShareLimitAction=Stop\nSession\\ShareLimitsMode=Default",
    );
    assert_eq!(settings.limit_action, Some(LimitAction::Stop));
    assert_eq!(settings.limit_match, None);
    assert_skipped(
        &plan,
        &[
            (
                "BitTorrent/Session/MaxRatioAction",
                SkipReason::IgnoredByClient,
            ),
            (
                "BitTorrent/Session/ShareLimitsMode",
                SkipReason::UnsupportedValue,
            ),
        ],
    );
}

#[test]
fn an_unused_temporary_folder_is_not_the_incomplete_one() {
    let (plan, settings) = session("Session\\TempPath=/t\nSession\\TempPathEnabled=false");
    assert_eq!(plan.folders.incomplete, None);
    assert_eq!(settings.temp_path.as_deref(), Some("/t"));
}

#[test]
fn encryption_modes_are_converted() {
    for (value, mode) in [
        ("0", EncryptionMode::Allowed),
        ("1", EncryptionMode::Required),
        ("2", EncryptionMode::Disabled),
    ] {
        let (_, settings) = session(&format!("Session\\Encryption={value}"));
        assert_eq!(settings.encryption, Some(mode));
    }
}

#[test]
fn the_list_of_known_keys_is_sorted() {
    assert!(keys::known_is_sorted());
}

fn hours(
    enabled: bool,
    days: [&[ImportedWeekday]; 2],
    [start, end]: [(u8, u8); 2],
) -> Vec<ImportedSchedule> {
    let rate = Some(10 * 1024);
    [(days[0], start, rate), (days[1], end, None)]
        .into_iter()
        .flat_map(|(days, (hour, minute), rate)| {
            [
                ImportedScheduleAction::DownloadLimit(rate),
                ImportedScheduleAction::UploadLimit(rate),
            ]
            .map(|action| ImportedSchedule {
                enabled,
                ..schedule(days, at(hour, minute), action)
            })
        })
        .collect()
}

#[test]
fn a_scheduler_with_nothing_else_set_has_the_clients_defaults() {
    let (plan, _) = session("Session\\BandwidthSchedulerEnabled=true");
    assert_eq!(plan.schedules, hours(true, [&[], &[]], [(8, 0), (20, 0)]));
}

#[test]
fn alternative_rates_without_a_scheduler_are_listed() {
    let (plan, _) = session(
        "Session\\BandwidthSchedulerEnabled=false\nSession\\AlternativeGlobalDLSpeedLimit=5",
    );
    assert!(plan.schedules.is_empty());
    assert_skipped(
        &plan,
        &[(
            "BitTorrent/Session/AlternativeGlobalDLSpeedLimit",
            SkipReason::NoPlanField,
        )],
    );
}

#[test]
fn scheduler_days_are_converted() {
    use ImportedWeekday::{Friday, Monday, Saturday, Sunday, Thursday, Tuesday, Wednesday};
    let weekdays: &[_] = &[Monday, Tuesday, Wednesday, Thursday, Friday];
    for (version, value, days, listed) in [
        (12, "Weekday", weekdays, false),
        (12, "Weekend", &[Saturday, Sunday], false),
        (12, "EveryDay", &[], false),
        (12, "Someday", &[], true),
        (12, "1", &[], true),
        (0, "1", weekdays, false),
        (0, "2", &[Saturday, Sunday], false),
        (0, "9", &[Sunday], false),
        (0, "10", &[], true),
    ] {
        let plan = plan(&format!(
            "[Meta]\nMigrationVersion={version}\n[Preferences]\nScheduler\\days={value}\n"
        ));
        // It was set up once, and is switched off.
        assert_eq!(
            plan.schedules,
            hours(false, [days, days], [(8, 0), (20, 0)]),
            "{value}"
        );
        assert_eq!(
            skipped(&plan, "Preferences/Scheduler/days").len(),
            usize::from(listed),
            "{value}"
        );
    }
}

#[test]
fn scheduler_times_that_are_no_hours_are_listed() {
    // 20:00 to 20:00.
    let same = plan(
        "[Meta]\nMigrationVersion=12\n[Preferences]\n\
         Scheduler\\start_time=@Variant(\\0\\0\\0\\xf\\x4J\\xa2\\0)\n",
    );
    assert!(same.schedules.is_empty());
    assert_skipped(
        &same,
        &[(
            "Preferences/Scheduler/end_time",
            SkipReason::UnsupportedValue,
        )],
    );
    // A time that is not one, and text.
    let wrong = plan(
        "[Meta]\nMigrationVersion=12\n[Preferences]\n\
         Scheduler\\start_time=@Variant(\\0\\0\\0\\xf\\xff\\xff\\xff\\xff)\nScheduler\\end_time=20:00\n",
    );
    assert_eq!(wrong.schedules, hours(false, [&[], &[]], [(8, 0), (20, 0)]));
    assert_skipped(
        &wrong,
        &[
            (
                "Preferences/Scheduler/start_time",
                SkipReason::UnsupportedValue,
            ),
            (
                "Preferences/Scheduler/end_time",
                SkipReason::UnsupportedValue,
            ),
        ],
    );
}

#[test]
fn the_schedulers_old_names_count_before_the_renames() {
    let plan = plan(
        "[Meta]\nMigrationVersion=1\n[Preferences]\nScheduler\\Enabled=true\n\
         Connection\\GlobalDLLimitAlt=10\nConnection\\GlobalUPLimitAlt=10\n",
    );
    assert_eq!(plan.schedules, hours(true, [&[], &[]], [(8, 0), (20, 0)]));
}
