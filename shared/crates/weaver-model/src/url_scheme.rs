// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/// The scheme of a parsed URL, as far as Weaver decides by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UrlScheme {
    Http,
    Https,
    Ftp,
    File,
    Magnet,
    Udp,
    Ws,
    Wss,
    /// Any scheme Weaver has no use for.
    Other,
}

impl UrlScheme {
    /// The scheme a parsed URL names, which is lowercase (`Url::scheme`).
    pub fn of(scheme: &str) -> Self {
        match scheme {
            "http" => Self::Http,
            "https" => Self::Https,
            "ftp" => Self::Ftp,
            "file" => Self::File,
            "magnet" => Self::Magnet,
            "udp" => Self::Udp,
            "ws" => Self::Ws,
            "wss" => Self::Wss,
            _ => Self::Other,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
            Self::Ftp => "ftp",
            Self::File => "file",
            Self::Magnet => "magnet",
            Self::Udp => "udp",
            Self::Ws => "ws",
            Self::Wss => "wss",
            Self::Other => "other",
        }
    }

    /// Whether an HTTP client fetches it: http or https.
    pub const fn is_http(self) -> bool {
        match self {
            Self::Http | Self::Https => true,
            Self::Ftp
            | Self::File
            | Self::Magnet
            | Self::Udp
            | Self::Ws
            | Self::Wss
            | Self::Other => false,
        }
    }
}
