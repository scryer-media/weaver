// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{NZBGET, all_text, assert_absent, assert_skipped, plain, read, skipped, try_read};
use crate::{
    CategoryScripts, CertificateCheck, ExternalCommands, ImportError, ImportPlan, ImportedCategory,
    ImportedFolders, ImportedLimits, ImportedScript, ImportedServer, ImportedValue, MAX_LINE_BYTES,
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
            ("Task1.Command", SkipReason::Schedule),
            ("Task1.Time", SkipReason::Schedule),
            ("Task2.Time", SkipReason::Schedule),
            ("SaveQueue", SkipReason::IgnoredByClient),
            ("MadeUpOption", SkipReason::UnknownKey),
        ],
    );
    assert!(skipped(&plan, "MainDir").is_empty());
    assert!(skipped(&plan, "Task2.Param").is_empty());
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
