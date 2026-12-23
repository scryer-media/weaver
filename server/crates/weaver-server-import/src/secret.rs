// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt;

/// A password taken from the file. It prints as `[redacted]`, has no `Display`
/// and cannot be serialized; the one way to the text is [`Secret::expose`].
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub(crate) fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret([redacted])")
    }
}

/// The value of a script option.
///
/// Neither variant prints its text: scripts take tokens and webhook addresses
/// under names no client marks as a password.
#[derive(Clone, PartialEq, Eq)]
pub enum ImportedValue {
    Plain(String),
    Secret(Secret),
}

impl fmt::Debug for ImportedValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plain(_) => f.write_str("Plain([not shown])"),
            Self::Secret(secret) => fmt::Debug::fmt(secret, f),
        }
    }
}
