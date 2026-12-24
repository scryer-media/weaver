// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{CATEGORIES, NZBGET, QBITTORRENT, SABNZBD, try_read};
use crate::{ImportError, MAX_INPUT_BYTES, SourceClient, detect};

#[test]
fn each_client_is_told_by_its_file() {
    assert_eq!(detect(SABNZBD.as_bytes()), Some(SourceClient::Sabnzbd));
    assert_eq!(detect(NZBGET.as_bytes()), Some(SourceClient::Nzbget));
    assert_eq!(
        detect(QBITTORRENT.as_bytes()),
        Some(SourceClient::Qbittorrent)
    );
}

#[test]
fn one_mark_is_enough() {
    for (text, client) in [
        ("[misc]\r\nhost = x\r\n", SourceClient::Sabnzbd),
        ("\u{feff}__version__ = 19\n", SourceClient::Sabnzbd),
        ("server12.host=x\n", SourceClient::Nzbget),
        ("Category1.Name=x\n", SourceClient::Nzbget),
        (
            "[GUI]\nMainDir=x\n[Preferences]\n",
            SourceClient::Qbittorrent,
        ),
    ] {
        assert_eq!(detect(text.as_bytes()), Some(client), "{text:?}");
    }
}

#[test]
fn other_files_are_no_client() {
    let large = vec![b'\n'; MAX_INPUT_BYTES + 1];
    let files: [&[u8]; 7] = [
        b"",
        b"host = 0.0.0.0\n",
        b"[server]\nMainDir=x\n",
        b"ServerX.Host=x\n",
        b"\xff\xfe[\0m\0",
        CATEGORIES.as_bytes(),
        &large,
    ];
    for bytes in files {
        assert_eq!(detect(bytes), None);
    }
}

#[test]
fn a_file_of_another_client_is_refused() {
    assert_eq!(
        try_read(SourceClient::Sabnzbd, NZBGET),
        Err(ImportError::NotThisClient {
            expected: SourceClient::Sabnzbd,
            found: Some(SourceClient::Nzbget),
        })
    );
    assert_eq!(
        try_read(SourceClient::Qbittorrent, "hello"),
        Err(ImportError::NotThisClient {
            expected: SourceClient::Qbittorrent,
            found: None,
        })
    );
}
