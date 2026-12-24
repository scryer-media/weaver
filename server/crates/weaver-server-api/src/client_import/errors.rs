// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use async_graphql::{ErrorExtensions, resolver_utils::enum_value};
use weaver_server_import::ImportError;
use weaver_server_import::path_map::PathMapError;

use super::types::{InvalidReason, PathMapReason};
use crate::auth::graphql_error;
use crate::refusal_code::RefusalCode;

/// The codes a refused config answers with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientConfigCode {
    TooLarge,
    NotRecognised,
    WrongClient,
    Invalid,
    PathMapInvalid,
}

impl ClientConfigCode {
    #[cfg(test)]
    pub(crate) const ALL: &'static [Self] = &[
        Self::TooLarge,
        Self::NotRecognised,
        Self::WrongClient,
        Self::Invalid,
        Self::PathMapInvalid,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TooLarge => "CLIENT_CONFIG_TOO_LARGE",
            Self::NotRecognised => "CLIENT_CONFIG_NOT_RECOGNISED",
            Self::WrongClient => "CLIENT_CONFIG_WRONG_CLIENT",
            Self::Invalid => "CLIENT_CONFIG_INVALID",
            Self::PathMapInvalid => "CLIENT_CONFIG_PATH_MAP_INVALID",
        }
    }
}

/// Why an uploaded config was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClientConfigError {
    TooLarge,
    /// No client's config, whichever one was named.
    NotRecognised,
    /// Another client's config than the one named.
    WrongClient,
    Invalid {
        reason: InvalidReason,
        line: Option<usize>,
    },
    /// The path map sent with it, not the config.
    PathMap(PathMapReason),
}

impl ClientConfigError {
    pub(super) const fn invalid(reason: InvalidReason) -> Self {
        Self::Invalid { reason, line: None }
    }

    const fn at_line(reason: InvalidReason, line: usize) -> Self {
        Self::Invalid {
            reason,
            line: Some(line),
        }
    }

    const fn code(self) -> ClientConfigCode {
        match self {
            Self::TooLarge => ClientConfigCode::TooLarge,
            Self::NotRecognised => ClientConfigCode::NotRecognised,
            Self::WrongClient => ClientConfigCode::WrongClient,
            Self::Invalid { .. } => ClientConfigCode::Invalid,
            Self::PathMap(_) => ClientConfigCode::PathMapInvalid,
        }
    }

    const fn message(self) -> &'static str {
        match self {
            Self::TooLarge => "The config file is too large.",
            Self::NotRecognised => "The file is not a config file Weaver can read.",
            Self::WrongClient => "The file is another client's config file.",
            Self::Invalid { .. } => "The config file cannot be read.",
            Self::PathMap(_) => "The path mapping is not valid.",
        }
    }
}

impl From<ImportError> for ClientConfigError {
    fn from(error: ImportError) -> Self {
        match error {
            ImportError::TooLarge => Self::TooLarge,
            ImportError::NotThisClient { found: None, .. } => Self::NotRecognised,
            ImportError::NotThisClient { found: Some(_), .. } => Self::WrongClient,
            ImportError::NotUtf8 => Self::invalid(InvalidReason::NotUtf8),
            ImportError::LineTooLong { line } => Self::at_line(InvalidReason::LineTooLong, line),
            ImportError::NewerConfigVersion { .. } => Self::invalid(InvalidReason::NewerVersion),
            ImportError::Malformed { line } => Self::at_line(InvalidReason::Malformed, line),
            ImportError::SectionTooDeep { line } => {
                Self::at_line(InvalidReason::SectionTooDeep, line)
            }
            ImportError::NameTooLong { line } => Self::at_line(InvalidReason::NameTooLong, line),
            ImportError::TooManyKeys => Self::invalid(InvalidReason::TooManyKeys),
            ImportError::ExpansionTooLarge { line } => {
                Self::at_line(InvalidReason::ExpansionTooLarge, line)
            }
            ImportError::CategoriesNotJson => Self::invalid(InvalidReason::CategoriesNotJson),
            ImportError::TooManyServers => Self::invalid(InvalidReason::TooManyServers),
            ImportError::TooManyCategories => Self::invalid(InvalidReason::TooManyCategories),
            ImportError::TooManyScripts => Self::invalid(InvalidReason::TooManyScripts),
            ImportError::TooManySchedules => Self::invalid(InvalidReason::TooManySchedules),
            ImportError::TooManyScriptOptions => Self::invalid(InvalidReason::TooManyScriptOptions),
        }
    }
}

impl From<PathMapError> for ClientConfigError {
    fn from(error: PathMapError) -> Self {
        Self::PathMap(error.into())
    }
}

impl From<ClientConfigError> for async_graphql::Error {
    fn from(error: ClientConfigError) -> Self {
        let refused = graphql_error(RefusalCode::ClientConfig(error.code()), error.message());
        match error {
            ClientConfigError::Invalid { reason, line } => refused.extend_with(|_, extensions| {
                extensions.set("reason", enum_value(reason));
                if let Some(line) = line {
                    extensions.set("line", line as u64);
                }
            }),
            ClientConfigError::PathMap(reason) => refused.extend_with(|_, extensions| {
                extensions.set("reason", enum_value(reason));
            }),
            ClientConfigError::TooLarge
            | ClientConfigError::NotRecognised
            | ClientConfigError::WrongClient => refused,
        }
    }
}
