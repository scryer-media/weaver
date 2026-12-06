// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// The client Weaver announces itself as to Proton VPN's API: Proton's own
// Linux client, at the version Proton's Debian repository publishes, as
// gluetun's updater does (internal/provider/protonvpn/updater, MIT,
// Copyright (c) 2018 Quentin McGaw; translated, modified 2026-12-05).
// Every value of that identity is here and nowhere else; the rest of the
// module asks this one for its headers.

// The host of the API and of the repository the version is read from.
pub const API_BASE: &str = "https://vpn-api.proton.me";
pub const APT_INDEX_URL: &str =
    "https://repo.protonvpn.com/debian/dists/stable/main/binary-amd64/Packages";
// The package whose highest version is the client version announced.
pub const CLIENT_VERSION_PACKAGE: &str = "python3-proton-vpn-api-core";
// Announced when the repository cannot be read.
pub const FALLBACK_CLIENT_VERSION: &str = "6.2.0";

const LOCALE: &str = "en_US";

// The headers every request to the API carries, for client `version`.
pub fn headers(version: &str) -> Vec<(&'static str, String)> {
    vec![
        (
            "user-agent",
            format!("ProtonVPN/{version} (Linux; Debian/12)"),
        ),
        ("x-pm-appversion", format!("linux-vpn-gui@{version}")),
        ("x-pm-locale", LOCALE.to_owned()),
    ]
}

// The highest `major.minor.patch` version of the client package in a Debian
// package index, an epoch prefix and a revision suffix ignored.
pub fn latest_client_version(index: &str) -> Option<String> {
    let mut package = "";
    let mut best: Option<[u64; 3]> = None;
    for line in index.lines() {
        if let Some(name) = line.strip_prefix("Package: ") {
            package = name.trim();
        } else if let Some(version) = line.strip_prefix("Version: ") {
            if package != CLIENT_VERSION_PACKAGE {
                continue;
            }
            package = "";
            if let Some(parts) = semver_parts(version.trim())
                && best.is_none_or(|best| parts > best)
            {
                best = Some(parts);
            }
        }
    }
    best.map(|[a, b, c]| format!("{a}.{b}.{c}"))
}

fn semver_parts(version: &str) -> Option<[u64; 3]> {
    // An epoch is digits and a colon before the version proper.
    let version = match version.split_once(':') {
        Some((epoch, rest)) if !epoch.is_empty() && epoch.bytes().all(|b| b.is_ascii_digit()) => {
            rest
        }
        _ => version,
    };
    let mut parts = [0u64; 3];
    let mut rest = version;
    for (index, part) in parts.iter_mut().enumerate() {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return None;
        }
        *part = rest[..digits].parse().ok()?;
        rest = &rest[digits..];
        if index < 2 {
            rest = rest.strip_prefix('.')?;
        }
    }
    Some(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_headers_announce_the_linux_client() {
        assert_eq!(
            headers("4.9.1"),
            vec![
                (
                    "user-agent",
                    "ProtonVPN/4.9.1 (Linux; Debian/12)".to_owned()
                ),
                ("x-pm-appversion", "linux-vpn-gui@4.9.1".to_owned()),
                ("x-pm-locale", "en_US".to_owned()),
            ]
        );
    }

    #[test]
    fn the_highest_version_of_the_package_is_taken() {
        let index = "Package: python3-proton-vpn-api-core\nVersion: 0.39.0\n\n\
                     Package: proton-vpn-gnome-desktop\nVersion: 9.9.9\n\n\
                     Package: python3-proton-vpn-api-core\nVersion: 1:4.10.2-1\n\n\
                     Package: python3-proton-vpn-api-core\nVersion: 4.9.7\n";
        assert_eq!(latest_client_version(index).as_deref(), Some("4.10.2"));
        assert_eq!(
            latest_client_version("Package: other\nVersion: 1.2.3\n"),
            None
        );
        assert_eq!(semver_parts("x1.2.3"), None);
    }
}
