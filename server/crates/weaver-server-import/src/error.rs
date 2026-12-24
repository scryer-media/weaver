// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::SourceClient;

/// Why a file was refused. The cause is the variant; the text is for display.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ImportError {
    #[error("the file is larger than 4 MiB")]
    TooLarge,
    #[error("the file is not UTF-8 text")]
    NotUtf8,
    #[error("line {line} is longer than 64 KiB")]
    LineTooLong { line: usize },
    #[error("the file is not a config file of the expected client")]
    NotThisClient {
        expected: SourceClient,
        found: Option<SourceClient>,
    },
    #[error("the file is of config version {found}, which is newer than supported")]
    NewerConfigVersion { found: i64 },
    #[error("line {line} cannot be read")]
    Malformed { line: usize },
    #[error("a section on line {line} is nested too deep")]
    SectionTooDeep { line: usize },
    #[error("a section or key name on line {line} is too long")]
    NameTooLong { line: usize },
    #[error("the file has too many keys")]
    TooManyKeys,
    #[error("the value on line {line} grows past its bound when its variables are filled in")]
    ExpansionTooLarge { line: usize },
    #[error("the categories file is not a JSON object")]
    CategoriesNotJson,
    #[error("the file has too many servers")]
    TooManyServers,
    #[error("the file has too many categories")]
    TooManyCategories,
    #[error("the file has too many scripts")]
    TooManyScripts,
    #[error("a script has too many options")]
    TooManyScriptOptions,
    #[error("the file has too many schedules")]
    TooManySchedules,
}
