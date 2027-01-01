// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{
    NZBGET, all_text, assert_absent, assert_skipped, at, plain, read, schedule, skipped, try_read,
};
use crate::{
    CategoryScripts, CertificateCheck, ExternalCommands, ImportError, ImportPlan, ImportedCategory,
    ImportedFolders, ImportedLimits, ImportedScheduleAction, ImportedScript, ImportedServer,
    ImportedServerRef, ImportedTime, ImportedValue, ImportedWeekday, MAX_LINE_BYTES,
    PostProcessing, ScriptOption, ScriptTrigger, Secret, SkipReason, SourceClient, TlsMode,
};

fn plan(text: &str) -> ImportPlan {
    read(SourceClient::Nzbget, text)
}

fn option(name: &str, value: ImportedValue) -> ScriptOption {
    ScriptOption {
        name: name.to_owned(),
        value,
    }
}

#[test]
fn a_whole_config_is_read() {
    let plan = plan(NZBGET);
    assert_eq!(
        plan.servers,
        [
            ImportedServer {
                display_name: "Primary".to_owned(),
                host: "news.primary.invalid".to_owned(),
                port: 563,
                tls: TlsMode::On(CertificateCheck::Minimal),
                user_name: Some("reader1".to_owned()),
                password: Some(Secret::new("pa=ss#1")),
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
                user_name: None,
                password: None,
                connections: 8,
                priority: 2,
                enabled: false,
                retention_days: None,
                optional: true,
            },
        ]
    );
    assert_eq!(
        plan.folders,
        ImportedFolders {
            main: Some("/srv/nzbget".to_owned()),
            complete: Some("/srv/nzbget/completed".to_owned()),
            incomplete: Some("/srv/nzbget/intermediate".to_owned()),
            scripts: Some("/srv/nzbget/scripts;/opt/more-scripts".to_owned()),
            watch: Some("/srv/nzbget/nzb".to_owned()),
        }
    );
    assert_eq!(
        plan.limits,
        ImportedLimits {
            download: Some(2048 * 1024),
            upload: None,
        }
    );
    assert_eq!(
        plan.categories,
        [
            ImportedCategory {
                name: "Movies".to_owned(),
                folder: None,
                job_folders: true,
                scripts: CategoryScripts::ClientDefault,
                priority: None,
                post_processing: Some(PostProcessing::UnpackOn),
                save_path: None,
            },
            ImportedCategory {
                name: "Series".to_owned(),
                folder: Some("/srv/nzbget/completed/tv".to_owned()),
                job_folders: true,
                scripts: CategoryScripts::Named(vec![
                    "TvSort.py".to_owned(),
                    "Notify.py".to_owned(),
                ]),
                priority: None,
                post_processing: Some(PostProcessing::UnpackOff),
                save_path: None,
            },
        ]
    );
    let weekend = [ImportedWeekday::Saturday, ImportedWeekday::Sunday];
    let slow = ImportedScheduleAction::DownloadLimit(Some(512 * 1024));
    assert_eq!(
        plan.schedules,
        [
            schedule(&[], at(8, 0), ImportedScheduleAction::PauseDownload),
            schedule(
                &[],
                ImportedTime::EveryHour { minute: 30 },
                ImportedScheduleAction::RunScript("Nightly.sh".to_owned()),
            ),
            schedule(&weekend, at(22, 0), slow.clone()),
            schedule(&weekend, at(23, 30), slow),
            schedule(
                &[],
                at(2, 15),
                ImportedScheduleAction::ServerOff(ImportedServerRef {
                    name: "block.invalid".to_owned(),
                    server: Some(1),
                }),
            ),
        ]
    );
    let script = |name: &str, triggers: &[ScriptTrigger], is_default| ImportedScript {
        file_name: name.to_owned(),
        triggers: triggers.to_vec(),
        is_default,
        categories: Vec::new(),
        options: Vec::new(),
    };
    assert_eq!(
        plan.scripts,
        [
            ImportedScript {
                categories: vec!["Series".to_owned()],
                ..script("TvSort.py", &[], false)
            },
            ImportedScript {
                categories: vec!["Series".to_owned()],
                options: vec![
                    option("Host", plain("mail.invalid")),
                    option(
                        "Password",
                        ImportedValue::Secret(Secret::new("script-pass-1"))
                    ),
                    option("ApiKey", plain("script-token-1")),
                    option("Folder", plain("/srv/nzbget/completed")),
                ],
                ..script("Notify.py", &[], true)
            },
            ImportedScript {
                options: vec![option("Verbose", plain("yes"))],
                ..script("Cleaner", &[], true)
            },
            script("FeedClean.py", &[ScriptTrigger::Feed], false),
            script("Nightly.sh", &[ScriptTrigger::Scheduler], false),
        ]
    );
    assert_eq!(plan.external_commands, ExternalCommands::default());
    assert_eq!(plan.torrent_settings, None);
}

#[test]
fn what_is_left_out_is_listed() {
    let plan = plan(NZBGET);
    assert_skipped(
        &plan,
        &[
            ("QueueDir", SkipReason::QueueOrHistory),
            ("KeepHistory", SkipReason::QueueOrHistory),
            ("TempDir", SkipReason::NoPlanField),
            ("ParCheck", SkipReason::NoPlanField),
            ("Server1.Group", SkipReason::NoPlanField),
            ("Server1.IpVersion", SkipReason::NoPlanField),
            ("Category1.Aliases", SkipReason::NoPlanField),
            ("ControlPort", SkipReason::OwnInterface),
            ("ControlUsername", SkipReason::OwnInterface),
            ("ControlPassword", SkipReason::OwnInterface),
            ("RestrictedPassword", SkipReason::OwnInterface),
            ("AddPassword", SkipReason::OwnInterface),
            ("Feed1.Name", SkipReason::Rss),
            ("Feed1.URL", SkipReason::Rss),
            ("Task5.Command", SkipReason::Schedule),
            ("SaveQueue", SkipReason::IgnoredByClient),
            ("MadeUpOption", SkipReason::UnknownKey),
        ],
    );
    assert!(skipped(&plan, "MainDir").is_empty());
    for key in ["Task1.Command", "Task1.Time", "Task2.Param", "Task5.Param"] {
        assert!(skipped(&plan, key).is_empty(), "{key}");
    }
}

#[test]
fn secrets_stay_out_of_debug_and_the_clients_own_out_of_the_plan() {
    let plan = plan(NZBGET);
    let own = [
        "homeadmin",
        "web-pass-1",
        "web-pass-2",
        "web-pass-3",
        "feed-key-1",
        "task-key-1",
    ];
    assert_absent(&all_text(&plan), &own);
    let debug = format!("{plan:?}");
    assert_absent(&debug, &own);
    assert_absent(&debug, &["pa=ss#1", "script-pass-1", "script-token-1"]);
}

#[test]
fn a_reference_to_the_clients_own_password_is_not_filled_in() {
    let plan = plan(
        "ControlPassword=web-pass-1\nMail=${ControlPassword}\n\
         S.py:Url=http://x:${controlpassword}@h\nS.py:Again=${S.py:Url}\nDestDir=/a/${ControlPassword}\n\
         Server1.Host=h\nServer1.Port=1\nServer1.Connections=1\nServer1.Password=${ControlPassword}\n",
    );
    assert_absent(&all_text(&plan), &["web-pass-1"]);
    assert_eq!(plan.servers[0].password, None);
    assert_skipped(
        &plan,
        &[
            ("S.py:Url", SkipReason::UnsupportedValue),
            ("S.py:Again", SkipReason::UnsupportedValue),
            ("DestDir", SkipReason::UnsupportedValue),
            ("Server1.Password", SkipReason::UnsupportedValue),
        ],
    );
}

#[test]
fn a_reference_to_an_imported_password_stays_a_secret() {
    let plan = plan(
        "Server1.Host=h\nServer1.Port=1\nServer1.Connections=1\nServer1.Password=news-pass\n\
         S.py:Login=me/${Server1.Password}\nS.py:Hint=x\n*Unpack:Password=no\n",
    );
    let script = plan
        .scripts
        .iter()
        .find(|script| script.file_name == "S.py")
        .expect("the script");
    assert_eq!(
        script.options,
        [
            option("Login", ImportedValue::Secret(Secret::new("me/news-pass"))),
            option("Hint", plain("x")),
        ]
    );
    let unpack = plan
        .scripts
        .iter()
        .find(|script| script.file_name == "*Unpack")
        .expect("the unpack switch");
    assert_eq!(unpack.options, [option("Password", plain("no"))]);
}

#[test]
fn variables_are_filled_in_as_the_lines_are_read() {
    for (text, complete) in [
        // The value at that moment, not the last one.
        ("MainDir=/a\nDestDir=${maindir}/x\nMainDir=/b\n", "/a/x"),
        // The starting value.
        ("DestDir=${MainDir}/x\n", "~/downloads/x"),
        // The first unknown name ends it.
        (
            "DestDir=/x/${Nothing}/${MainDir}\n",
            "/x/${Nothing}/${MainDir}",
        ),
        ("DestDir=/x/${MainDir\n", "/x/${MainDir"),
        // Paths lose the blanks at their ends; a line may end in CRLF.
        ("DestDir= /x \r\n", "/x"),
        // The last line counts, in any case.
        ("DestDir=/a\nDESTDIR=/b\n", "/b"),
    ] {
        assert_eq!(
            plan(text).folders.complete.as_deref(),
            Some(complete),
            "{text}"
        );
    }
}

#[test]
fn the_main_folder_is_kept_for_the_relative_ones() {
    for (text, main, complete) in [
        ("MainDir=/x\nDestDir=dst\n", "/x", "dst"),
        ("DestDir=dst\nMainDir= ~/x \nMainDir=/y\n", "/y", "dst"),
        // The starting value.
        ("DestDir=dst\n", "~/downloads", "dst"),
    ] {
        let plan = plan(text);
        assert_eq!(plan.folders.main.as_deref(), Some(main), "{text}");
        assert_eq!(plan.folders.complete.as_deref(), Some(complete), "{text}");
        assert!(skipped(&plan, "MainDir").is_empty(), "{text}");
    }
    assert_eq!(plan("MainDir=\nDestDir=dst\n").folders.main, None);
}

#[test]
fn expansion_is_bound() {
    let text = "MainDir=/a\nS.py:A=${S.py:B}\nS.py:B=${S.py:B}\nS.py:C=${S.py:B}\n";
    assert_eq!(
        try_read(SourceClient::Nzbget, text),
        Err(ImportError::ExpansionTooLarge { line: 4 })
    );
    let half = "x".repeat(MAX_LINE_BYTES / 2);
    let text = format!("MainDir={half}\nA=${{MainDir}}${{MainDir}}${{MainDir}}\n");
    assert_eq!(
        try_read(SourceClient::Nzbget, &text),
        Err(ImportError::ExpansionTooLarge { line: 2 })
    );
}

#[test]
fn numbered_lists_end_at_the_first_gap() {
    let plan = plan(
        "Server1.Host=a\nServer1.Port=1\nServer1.Connections=1\n\
         Server3.Host=c\nServer3.Port=1\nServer3.Connections=1\n\
         Server01.Host=d\nCategory2.Name=x\n",
    );
    assert_eq!(plan.servers.len(), 1);
    assert!(plan.categories.is_empty());
    assert_skipped(
        &plan,
        &[
            ("Server3.Host", SkipReason::IgnoredByClient),
            ("Server01.Host", SkipReason::IgnoredByClient),
            ("Category2.Name", SkipReason::IgnoredByClient),
        ],
    );
}

#[test]
fn an_incomplete_entry_does_not_end_the_list() {
    let plan = plan(
        "Server1.Host=a\nServer1.Password=news-pass\n\
         Server2.Host=b\nServer2.Port=1\nServer2.Connections=1\n\
         Category1.Name=\nCategory2.Name=x\n",
    );
    assert_eq!(plan.servers.len(), 1);
    assert_eq!(plan.servers[0].host, "b");
    assert_eq!(plan.categories.len(), 1);
    assert_eq!(plan.categories[0].name, "x");
    assert_skipped(
        &plan,
        &[
            ("Server1", SkipReason::Incomplete),
            ("Category1", SkipReason::Incomplete),
        ],
    );
}

#[test]
fn values_the_client_does_not_know_are_listed() {
    let plan = plan(
        "Server1.Host=a\nServer1.Port=x\nServer1.Connections=1\nServer1.Encryption=maybe\n\
         Server1.CertVerification=lax\nDownloadRate=fast\nCategory1.Name=c\nCategory1.Unpack=2\n",
    );
    assert_eq!(plan.servers[0].port, 119);
    assert_eq!(plan.servers[0].tls, TlsMode::Off);
    assert_eq!(plan.limits.download, None);
    assert_eq!(plan.categories[0].post_processing, None);
    for key in [
        "Server1.Port",
        "Server1.Encryption",
        "Server1.CertVerification",
        "DownloadRate",
        "Category1.Unpack",
    ] {
        assert_eq!(skipped(&plan, key), [SkipReason::UnsupportedValue], "{key}");
    }
}

#[test]
fn old_script_lists_join_the_extensions() {
    let plan = plan(
        "MainDir=/a\nDefScript=A.py\nScanScript=B.py;a.py\nFeedScript=C.py\n\
         Category1.Name=x\nCategory1.PostScript=D.py\nCategory2.Name=y\n",
    );
    let names: Vec<&str> = plan
        .scripts
        .iter()
        .filter(|script| script.is_default)
        .map(|script| script.file_name.as_str())
        .collect();
    assert_eq!(names, ["A.py", "B.py", "C.py"]);
    assert_eq!(
        plan.categories[0].scripts,
        CategoryScripts::Named(vec![
            "D.py".to_owned(),
            "B.py".to_owned(),
            "a.py".to_owned()
        ])
    );
    assert_eq!(plan.categories[1].scripts, CategoryScripts::ClientDefault);
    assert_eq!(
        plan.scripts[0].triggers,
        [ScriptTrigger::Scan],
        "A.py is also a scan script"
    );
}

#[test]
fn a_line_that_is_no_setting_is_listed_by_number() {
    let plan = plan("MainDir=/a\nsecret words\n=x\n   \n #a=b\n");
    assert_skipped(
        &plan,
        &[
            ("line 2", SkipReason::NotASetting),
            ("line 3", SkipReason::NotASetting),
            (" #a", SkipReason::UnknownKey),
        ],
    );
    assert_absent(&format!("{plan:?}"), &["secret words"]);
}

/// One task with these fields, beside a server that is incomplete, one without
/// a name and one with a name.
fn task(fields: &str) -> ImportPlan {
    plan(&format!(
        "Server1.Host=a\nServer2.Host=b\nServer2.Port=1\nServer2.Connections=1\n\
         Server3.Name=Main\nServer3.Host=c\nServer3.Port=1\nServer3.Connections=1\n\
         {}\n",
        fields
            .split('|')
            .map(|field| format!("Task1.{field}"))
            .collect::<Vec<_>>()
            .join("\n")
    ))
}

#[test]
fn task_commands_are_converted() {
    let server = |name: &str, server| ImportedServerRef {
        name: name.to_owned(),
        server,
    };
    for (command, actions) in [
        ("pause", vec![ImportedScheduleAction::PauseDownload]),
        (
            "UnpauseDownload",
            vec![ImportedScheduleAction::ResumeDownload],
        ),
        (
            "PausePostProcess",
            vec![ImportedScheduleAction::PausePostProcessing],
        ),
        (
            "ResumePost",
            vec![ImportedScheduleAction::ResumePostProcessing],
        ),
        ("PauseScan", vec![ImportedScheduleAction::PauseWatchFolder]),
        (
            "UnpauseScan",
            vec![ImportedScheduleAction::ResumeWatchFolder],
        ),
        (
            "Rate|Param=0",
            vec![ImportedScheduleAction::DownloadLimit(None)],
        ),
        (
            "Rate|Param=",
            vec![ImportedScheduleAction::DownloadLimit(None)],
        ),
        (
            "Rate|DownloadRate=100",
            vec![ImportedScheduleAction::DownloadLimit(Some(102_400))],
        ),
        (
            "FetchFeed|Param=0",
            vec![ImportedScheduleAction::FetchFeeds],
        ),
        (
            "ActivateServer|Param=1, server2; MAIN, 9",
            vec![
                ImportedScheduleAction::ServerOn(server("1", None)),
                ImportedScheduleAction::ServerOn(server("b", Some(0))),
                ImportedScheduleAction::ServerOn(server("Main", Some(1))),
                ImportedScheduleAction::ServerOn(server("9", None)),
            ],
        ),
        (
            "Script|Process=A.py, a.PY",
            vec![
                ImportedScheduleAction::RunScript("A.py".to_owned()),
                ImportedScheduleAction::RunScript("A.py".to_owned()),
            ],
        ),
    ] {
        let plan = task(&format!("Time=1:05|Command={command}"));
        let expected: Vec<_> = actions
            .into_iter()
            .map(|action| schedule(&[], at(1, 5), action))
            .collect();
        assert_eq!(plan.schedules, expected, "{command}");
        assert_eq!(plan.skipped.len(), 1, "only the first server: {command}");
    }
}

#[test]
fn task_times_and_days_are_read_as_the_client_reads_them() {
    use ImportedWeekday::{Friday, Monday, Saturday, Thursday, Tuesday, Wednesday};
    let pause = ImportedScheduleAction::PauseDownload;
    for (days, read) in [
        ("1-3, 5", &[Monday, Tuesday, Wednesday, Friday][..]),
        ("4 6", &[Thursday, Saturday]),
        ("1-7", &[]),
        ("", &[]),
    ] {
        let plan = task(&format!("Time=8:5|WeekDays={days}|Command=Pause"));
        assert_eq!(
            plan.schedules,
            [schedule(read, at(8, 5), pause.clone())],
            "{days}"
        );
    }
    for days in ["5-1", "-3", "8", "Mon"] {
        let plan = task(&format!("Time=8:5|WeekDays={days}|Command=Pause"));
        assert!(plan.schedules.is_empty(), "{days}");
        assert_skipped(&plan, &[("Task1.WeekDays", SkipReason::UnsupportedValue)]);
    }
    // The times before a wrong one stay.
    for wrong in ["24:00", "8:60", "8", "8:0:0", "8:*", "noon"] {
        let plan = task(&format!("Time=*:07; 23:59, {wrong}, 1:00|Command=Pause"));
        assert_eq!(
            plan.schedules,
            [
                schedule(&[], ImportedTime::EveryHour { minute: 7 }, pause.clone()),
                schedule(&[], at(23, 59), pause.clone()),
            ],
            "{wrong}"
        );
        assert_skipped(&plan, &[("Task1.Time", SkipReason::UnsupportedValue)]);
    }
    let plan = task("Time=*, 1:00|Command=Pause");
    assert_eq!(plan.schedules, [schedule(&[], at(1, 0), pause)]);
    assert_skipped(&plan, &[("Task1.Time", SkipReason::Schedule)]);
}

#[test]
fn tasks_that_cannot_be_stated_are_listed() {
    for (fields, key, reason) in [
        ("Time=1:00", "Task1", SkipReason::Incomplete),
        ("Command=Pause", "Task1", SkipReason::Incomplete),
        (
            "Time=1:00|Command=Dance",
            "Task1.Command",
            SkipReason::UnsupportedValue,
        ),
        (
            "Time=1:00|Command=Process|Param=/x --key k",
            "Task1.Command",
            SkipReason::Schedule,
        ),
        (
            "Time=1:00|Command=FetchFeed|Param=2",
            "Task1.Command",
            SkipReason::Schedule,
        ),
        (
            "Time=1:00|Command=Script",
            "Task1.Command",
            SkipReason::IgnoredByClient,
        ),
        (
            "Time=1:00|Command=Rate",
            "Task1.Command",
            SkipReason::IgnoredByClient,
        ),
        (
            "Time=1:00|Command=Rate|Param=-1",
            "Task1.Param",
            SkipReason::UnsupportedValue,
        ),
        (
            "Time=1:00|Command=Rate|DownloadRate=fast",
            "Task1.DownloadRate",
            SkipReason::UnsupportedValue,
        ),
    ] {
        let plan = task(fields);
        assert!(plan.schedules.is_empty(), "{fields}");
        assert_eq!(skipped(&plan, key), [reason], "{fields}");
    }
}
