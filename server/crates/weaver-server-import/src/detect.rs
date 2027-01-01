// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::{SourceClient, text};

/// Tells which client a config file belongs to from the file's own structure.
/// `None` for anything else, and for a file [`crate::parse`] would refuse on
/// size or encoding.
pub fn detect(bytes: &[u8]) -> Option<SourceClient> {
    detect_text(text::decode(bytes).ok()?)
}

pub(crate) fn detect_text(text: &str) -> Option<SourceClient> {
    let mut in_section = false;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with(['#', ';']) {
            continue;
        }
        if let Some(section) = line.strip_prefix('[') {
            in_section = true;
            let name = section.split_once(']').map_or(section, |(name, _)| name);
            match name.trim() {
                "misc" => return Some(SourceClient::Sabnzbd),
                "BitTorrent" | "Preferences" => return Some(SourceClient::Qbittorrent),
                _ => continue,
            }
        }
        let Some((key, _)) = line.split_once('=') else {
            continue;
        };
        if in_section {
            continue;
        }
        if key.trim_end() == "__version__" {
            return Some(SourceClient::Sabnzbd);
        }
        // NZBGet's file has no sections.
        if is_nzbget_key(key) {
            return Some(SourceClient::Nzbget);
        }
    }
    None
}

fn is_nzbget_key(key: &str) -> bool {
    const OWN: [&str; 4] = ["MainDir", "DestDir", "ScriptDir", "ControlPort"];
    if OWN.iter().any(|own| own.eq_ignore_ascii_case(key)) {
        return true;
    }
    const NUMBERED: [(&str, &[&str]); 2] = [
        ("server", &["host", "active", "name", "port"]),
        ("category", &["name", "destdir"]),
    ];
    let lower = key.to_ascii_lowercase();
    NUMBERED.iter().any(|(prefix, fields)| {
        lower
            .strip_prefix(prefix)
            .and_then(|rest| rest.split_once('.'))
            .is_some_and(|(number, field)| {
                !number.is_empty()
                    && number.bytes().all(|byte| byte.is_ascii_digit())
                    && fields.contains(&field)
            })
    })
}
