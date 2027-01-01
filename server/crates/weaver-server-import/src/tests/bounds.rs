// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt::Write as _;

use super::{QBITTORRENT, read, try_read};
use crate::{
    ImportError, ImportInput, MAX_CATEGORIES, MAX_INPUT_BYTES, MAX_KEYS, MAX_LINE_BYTES,
    MAX_NAME_BYTES, MAX_SCHEDULES, MAX_SCRIPT_OPTIONS, MAX_SCRIPTS, MAX_SERVERS, SourceClient,
    parse,
};

const CLIENTS: [(SourceClient, &str); 3] = [
    (SourceClient::Sabnzbd, "[misc]\n"),
    (SourceClient::Nzbget, "MainDir=/srv\n"),
    (SourceClient::Qbittorrent, "[BitTorrent]\n"),
];

fn lines(start: &str, count: usize, line: impl Fn(usize) -> String) -> String {
    let mut text = start.to_owned();
    for number in 1..=count {
        writeln!(text, "{}", line(number)).expect("writing to a string");
    }
    text
}

#[test]
fn the_file_size_is_bound() {
    for (client, start) in CLIENTS {
        let mut text = start.to_owned();
        while text.len() < MAX_INPUT_BYTES {
            text.push('\n');
        }
        assert!(try_read(client, &text).is_ok());
        text.push('\n');
        assert_eq!(try_read(client, &text), Err(ImportError::TooLarge));
    }
}

#[test]
fn the_line_length_is_bound() {
    for (client, start) in CLIENTS {
        let longest = format!("{start}a={}", "x".repeat(MAX_LINE_BYTES - 2));
        assert!(try_read(client, &longest).is_ok());
        assert_eq!(
            try_read(client, &format!("{longest}x")),
            Err(ImportError::LineTooLong { line: 2 })
        );
    }
}

#[test]
fn a_quoted_value_over_many_lines_is_one_line() {
    let text = format!("[BitTorrent]\na=\"{}", "x\n".repeat(MAX_LINE_BYTES));
    assert_eq!(
        try_read(SourceClient::Qbittorrent, &text),
        Err(ImportError::LineTooLong { line: 2 })
    );
}

#[test]
fn a_name_is_bound() {
    for (client, start) in CLIENTS {
        let name = "n".repeat(MAX_NAME_BYTES + 1);
        assert_eq!(
            try_read(client, &format!("{start}{name}=1\n")),
            Err(ImportError::NameTooLong { line: 2 })
        );
    }
    let section = "s".repeat(MAX_NAME_BYTES + 1);
    for (client, start) in [CLIENTS[0], CLIENTS[2]] {
        assert_eq!(
            try_read(client, &format!("{start}[{section}]\n")),
            Err(ImportError::NameTooLong { line: 2 })
        );
    }
}

#[test]
fn the_number_of_keys_is_bound() {
    for (client, start) in CLIENTS {
        let text = lines(start, MAX_KEYS + 1, |number| format!("k{number}=1"));
        assert_eq!(try_read(client, &text), Err(ImportError::TooManyKeys));
    }
}

#[test]
fn text_must_be_utf8() {
    let input = ImportInput {
        config: b"[misc]\nhost = \xe9\n",
        categories: None,
    };
    assert_eq!(
        parse(SourceClient::Sabnzbd, input),
        Err(ImportError::NotUtf8)
    );
}

#[test]
fn servers_are_bound() {
    let sabnzbd = |count| {
        lines("[servers]\n", count, |number| {
            format!("[[s{number}]]\nhost = h{number}")
        }) + "[misc]\n"
    };
    let nzbget = |count| {
        lines("", count, |number| {
            format!("Server{number}.Host=h\nServer{number}.Port=119\nServer{number}.Connections=1")
        })
    };
    let plan = read(SourceClient::Sabnzbd, &sabnzbd(MAX_SERVERS));
    assert_eq!(plan.servers.len(), MAX_SERVERS);
    let plan = read(SourceClient::Nzbget, &nzbget(MAX_SERVERS));
    assert_eq!(plan.servers.len(), MAX_SERVERS);
    assert_eq!(
        try_read(SourceClient::Sabnzbd, &sabnzbd(MAX_SERVERS + 1)),
        Err(ImportError::TooManyServers)
    );
    assert_eq!(
        try_read(SourceClient::Nzbget, &nzbget(MAX_SERVERS + 1)),
        Err(ImportError::TooManyServers)
    );
}

#[test]
fn categories_are_bound() {
    let sabnzbd = |count| {
        lines("[misc]\n[categories]\n", count, |number| {
            format!("[[c{number}]]")
        })
    };
    let nzbget = |count| {
        lines("", count, |number| {
            format!("Category{number}.Name=c{number}")
        })
    };
    for (client, text) in [
        (SourceClient::Sabnzbd, &sabnzbd as &dyn Fn(usize) -> String),
        (SourceClient::Nzbget, &nzbget as &dyn Fn(usize) -> String),
    ] {
        let plan = read(client, &text(MAX_CATEGORIES));
        assert_eq!(plan.categories.len(), MAX_CATEGORIES);
        assert_eq!(
            try_read(client, &text(MAX_CATEGORIES + 1)),
            Err(ImportError::TooManyCategories)
        );
    }
    let json = |count: usize| {
        let entries: Vec<String> = (0..count)
            .map(|number| format!("\"c{number}\":{{}}"))
            .collect();
        format!("{{{}}}", entries.join(","))
    };
    let import = |json: &str| {
        parse(
            SourceClient::Qbittorrent,
            ImportInput {
                config: QBITTORRENT.as_bytes(),
                categories: Some(json.as_bytes()),
            },
        )
    };
    let plan = import(&json(MAX_CATEGORIES)).expect("the most categories");
    assert_eq!(plan.categories.len(), MAX_CATEGORIES);
    assert_eq!(
        import(&json(MAX_CATEGORIES + 1)),
        Err(ImportError::TooManyCategories)
    );
}

#[test]
fn scripts_and_their_options_are_bound() {
    let scripts = |count| lines("MainDir=/\n", count, |number| format!("S{number}.py:A=1"));
    let plan = read(SourceClient::Nzbget, &scripts(MAX_SCRIPTS));
    assert_eq!(plan.scripts.len(), MAX_SCRIPTS);
    assert_eq!(
        try_read(SourceClient::Nzbget, &scripts(MAX_SCRIPTS + 1)),
        Err(ImportError::TooManyScripts)
    );
    let options = |count| lines("MainDir=/\n", count, |number| format!("S.py:O{number}=1"));
    let plan = read(SourceClient::Nzbget, &options(MAX_SCRIPT_OPTIONS));
    assert_eq!(plan.scripts[0].options.len(), MAX_SCRIPT_OPTIONS);
    assert_eq!(
        try_read(SourceClient::Nzbget, &options(MAX_SCRIPT_OPTIONS + 1)),
        Err(ImportError::TooManyScriptOptions)
    );
}

#[test]
fn the_categories_file_is_bound_and_must_be_an_object() {
    let import = |categories: &[u8]| {
        parse(
            SourceClient::Qbittorrent,
            ImportInput {
                config: QBITTORRENT.as_bytes(),
                categories: Some(categories),
            },
        )
        .map(|_| ())
    };
    assert_eq!(import(b"[]"), Err(ImportError::CategoriesNotJson));
    assert_eq!(import(b"{\"a\":"), Err(ImportError::CategoriesNotJson));
    assert_eq!(import(b"{\"\xff\":{}}"), Err(ImportError::NotUtf8));
    assert_eq!(
        import(&vec![b' '; MAX_INPUT_BYTES + 1]),
        Err(ImportError::TooLarge)
    );
    let long = format!("{{{}}}", " ".repeat(MAX_LINE_BYTES));
    assert_eq!(import(long.as_bytes()), Ok(()));
}

#[test]
fn schedules_are_bound() {
    let sabnzbd = |count| format!("[misc]\nschedlines = {}\n", "1 0 3 1 pause,".repeat(count));
    let tasks = |count| {
        lines("MainDir=/a\n", count, |number| {
            format!("Task{number}.Time=1:00\nTask{number}.Command=Pause")
        })
    };
    let times = |count| {
        format!(
            "MainDir=/a\nTask1.Command=Pause\nTask1.Time={}\n",
            "1:00,".repeat(count)
        )
    };
    for (client, config) in [
        (SourceClient::Sabnzbd, &sabnzbd as &dyn Fn(usize) -> String),
        (SourceClient::Nzbget, &tasks),
        (SourceClient::Nzbget, &times),
    ] {
        let plan = read(client, &config(MAX_SCHEDULES));
        assert_eq!(plan.schedules.len(), MAX_SCHEDULES);
        assert_eq!(
            try_read(client, &config(MAX_SCHEDULES + 1)),
            Err(ImportError::TooManySchedules)
        );
    }
}
