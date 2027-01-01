// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod bounds;
mod detection;
mod nzbget;
mod qbittorrent;
mod sabnzbd;

use crate::{
    ImportError, ImportInput, ImportPlan, ImportedSchedule, ImportedScheduleAction, ImportedTime,
    ImportedValue, ImportedWeekday, Secret, SkipReason, SourceClient, parse,
};

const SABNZBD: &str = include_str!("../../tests/fixtures/sabnzbd.ini");
const NZBGET: &str = include_str!("../../tests/fixtures/nzbget.conf");
const QBITTORRENT: &str = include_str!("../../tests/fixtures/qBittorrent.conf");
const CATEGORIES: &str = include_str!("../../tests/fixtures/categories.json");

fn try_read(client: SourceClient, config: &str) -> Result<ImportPlan, ImportError> {
    parse(
        client,
        ImportInput {
            config: config.as_bytes(),
            categories: None,
        },
    )
}

fn read(client: SourceClient, config: &str) -> ImportPlan {
    try_read(client, config).expect("a readable config")
}

/// Every reason the key was skipped for.
fn skipped(plan: &ImportPlan, key: &str) -> Vec<SkipReason> {
    plan.skipped
        .iter()
        .filter(|skipped| skipped.key == key)
        .map(|skipped| skipped.reason)
        .collect()
}

fn assert_skipped(plan: &ImportPlan, expected: &[(&str, SkipReason)]) {
    for (key, reason) in expected {
        assert_eq!(skipped(plan, key), [*reason], "{key}");
    }
}

fn plain(value: &str) -> ImportedValue {
    ImportedValue::Plain(value.to_owned())
}

const fn at(hour: u8, minute: u8) -> ImportedTime {
    ImportedTime::At { hour, minute }
}

/// One that is switched on.
fn schedule(
    days: &[ImportedWeekday],
    time: ImportedTime,
    action: ImportedScheduleAction,
) -> ImportedSchedule {
    ImportedSchedule {
        days: days.iter().copied().collect(),
        time,
        enabled: true,
        action,
    }
}

/// Every text the plan holds, secrets included.
fn all_text(plan: &ImportPlan) -> String {
    let mut text = Vec::new();
    for server in &plan.servers {
        text.push(server.display_name.clone());
        text.push(server.host.clone());
        text.extend(server.user_name.clone());
        text.extend(
            server
                .password
                .as_ref()
                .map(|password| password.expose().to_owned()),
        );
    }
    for script in &plan.scripts {
        for option in &script.options {
            text.push(match &option.value {
                ImportedValue::Plain(value) => value.clone(),
                ImportedValue::Secret(secret) => secret.expose().to_owned(),
            });
        }
    }
    for command in [
        &plan.external_commands.on_added,
        &plan.external_commands.on_finished,
    ] {
        text.extend(command.as_ref().map(|command| command.command_line.clone()));
    }
    // Everything whose `Debug` hides nothing.
    text.push(format!(
        "{:?} {:?} {:?} {:?} {:?}",
        plan.folders, plan.categories, plan.schedules, plan.torrent_settings, plan.skipped
    ));
    text.join("\n")
}

fn assert_absent(text: &str, values: &[&str]) {
    for value in values {
        assert!(!text.contains(value), "{value} is in the text");
    }
}

#[test]
fn a_secret_prints_redacted() {
    let secret = Secret::new("hunter2");
    assert_eq!(format!("{secret:?}"), "Secret([redacted])");
    assert_eq!(secret.expose(), "hunter2");
    assert_absent(&format!("{:?}", plain("hunter2")), &["hunter2"]);
}
