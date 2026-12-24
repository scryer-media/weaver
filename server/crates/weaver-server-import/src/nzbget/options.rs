// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! NZBGet's option store: `Name=value` lines, names in any case, the last one
//! winning, and `${Name}` filled in as each line is read.

use std::collections::HashMap;

use super::keys;
use crate::{ImportError, ImportPlan, MAX_KEYS, MAX_LINE_BYTES, SkipReason, text::check_name};

/// Most replacements in one value. The client has no bound and never returns
/// from an option that refers to itself.
const MAX_REPLACEMENTS: usize = 64;
/// Most text one file may produce by filling in variables.
const MAX_EXPANDED_BYTES: usize = 16 * 1024 * 1024;

/// What a value was put together from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Holds {
    PlainText,
    /// A password that is imported as a secret.
    Password,
    /// One of NZBGet's own names or passwords, which is never imported.
    OwnCredential,
}

struct OptionEntry {
    /// As written in the file. `None` for a value the client starts from.
    written: Option<String>,
    value: String,
    holds: Holds,
    used: bool,
}

pub(super) struct Options {
    entries: Vec<OptionEntry>,
    index: HashMap<String, usize>,
    expanded: usize,
}

impl Options {
    pub(super) fn read(text: &str, plan: &mut ImportPlan) -> Result<Self, ImportError> {
        let mut options = Self {
            entries: Vec::new(),
            index: HashMap::new(),
            expanded: 0,
        };
        for (name, value, _) in keys::OPTIONS {
            options.set(name, None, value, 0)?;
        }
        for (index, content) in text.split('\n').enumerate() {
            let line = index + 1;
            // Options.cpp L1475: only the line ending goes; blanks stay.
            let content = content.strip_suffix('\r').unwrap_or(content);
            if content.starts_with('#') || content.bytes().all(|byte| byte == b' ') {
                continue;
            }
            // Options.cpp L1556.
            match content.split_once('=') {
                Some((name, value)) if !name.is_empty() => {
                    check_name(name, line)?;
                    options.set(name, Some(name), value, line)?;
                }
                _ => plan.skip(format!("line {line}"), SkipReason::NotASetting),
            }
            if options.entries.len() > MAX_KEYS {
                return Err(ImportError::TooManyKeys);
            }
        }
        Ok(options)
    }

    /// Options.cpp L866: SetOption.
    fn set(
        &mut self,
        name: &str,
        written: Option<&str>,
        value: &str,
        line: usize,
    ) -> Result<(), ImportError> {
        let key = keys::current_name(name);
        // Options.cpp L859: paths lose the blanks at their ends.
        let value = if is_path(&key) { value.trim() } else { value };
        let (value, inner) = self.expand(value, line)?;
        let holds = own_holding(&key).max(inner);
        let entry = OptionEntry {
            written: written.map(str::to_owned),
            value,
            holds,
            used: false,
        };
        match self.index.get(&key) {
            Some(position) => self.entries[*position] = entry,
            None => {
                self.index.insert(key, self.entries.len());
                self.entries.push(entry);
            }
        }
        Ok(())
    }

    /// Fills in the first `${...}` again and again, and stops at the first one
    /// that names nothing, as the client does.
    fn expand(&mut self, value: &str, line: usize) -> Result<(String, Holds), ImportError> {
        let mut value = value.to_owned();
        let mut holds = Holds::PlainText;
        let mut replacements = 0;
        while let Some(start) = value.find("${") {
            let Some(length) = value[start..].find('}') else {
                break;
            };
            let name = value[start + 2..start + length].to_ascii_lowercase();
            let Some(position) = self.index.get(&name) else {
                break;
            };
            let variable = &self.entries[*position];
            replacements += 1;
            self.expanded += value.len() + variable.value.len();
            if replacements > MAX_REPLACEMENTS
                || value.len() + variable.value.len() > MAX_LINE_BYTES
                || self.expanded > MAX_EXPANDED_BYTES
            {
                return Err(ImportError::ExpansionTooLarge { line });
            }
            holds = holds.max(variable.holds);
            value.replace_range(start..=start + length, &variable.value);
        }
        Ok((value, holds))
    }

    fn written(&self, key: &str) -> Option<usize> {
        let position = *self.index.get(key)?;
        self.entries[position].written.is_some().then_some(position)
    }

    pub(super) fn is_set(&self, key: &str) -> bool {
        self.written(key).is_some()
    }

    /// Marks the option as dealt with and gives its value and what it holds.
    pub(super) fn take_any(&mut self, key: &str) -> Option<(String, Holds)> {
        let position = self.written(key)?;
        let entry = &mut self.entries[position];
        entry.used = true;
        Some((entry.value.clone(), entry.holds))
    }

    /// The value of an option that holds plain text. One put together from a
    /// password is reported and not given.
    pub(super) fn take(&mut self, key: &str, plan: &mut ImportPlan) -> Option<String> {
        match self.take_any(key)? {
            (value, Holds::PlainText) => Some(value),
            (_, Holds::Password | Holds::OwnCredential) => {
                self.unsupported(key, plan);
                None
            }
        }
    }

    /// As `take`, with the value the client starts from when the file has none.
    pub(super) fn take_or_start(&mut self, key: &str, plan: &mut ImportPlan) -> Option<String> {
        if self.is_set(key) {
            return self.take(key, plan);
        }
        let position = *self.index.get(key)?;
        Some(self.entries[position].value.clone())
    }

    /// Reports the option under its own spelling.
    pub(super) fn unsupported(&self, key: &str, plan: &mut ImportPlan) {
        self.skip(key, SkipReason::UnsupportedValue, plan);
    }

    pub(super) fn skip(&self, key: &str, reason: SkipReason, plan: &mut ImportPlan) {
        if let Some(position) = self.written(key)
            && let Some(written) = &self.entries[position].written
        {
            plan.skip(written, reason);
        }
    }

    pub(super) fn mark(&mut self, key: &str) {
        if let Some(position) = self.written(key) {
            self.entries[position].used = true;
        }
    }

    /// Names of the file's options not yet dealt with, in file order.
    pub(super) fn left(&self) -> Vec<String> {
        self.entries
            .iter()
            .filter(|entry| !entry.used)
            .filter_map(|entry| entry.written.clone())
            .collect()
    }
}

fn own_holding(key: &str) -> Holds {
    if keys::CREDENTIALS
        .iter()
        .any(|credential| credential.eq_ignore_ascii_case(key))
    {
        Holds::OwnCredential
    } else if is_password(key) {
        Holds::Password
    } else {
        Holds::PlainText
    }
}

/// webui/config.js L1264 shows an option as a password field when its caption
/// holds "password", except the unpack password switch.
fn is_password(key: &str) -> bool {
    let field = key.rsplit_once(':').map_or(key, |(_, field)| field);
    field.to_ascii_lowercase().contains("password") && !key.eq_ignore_ascii_case("*unpack:password")
}

/// Options.cpp L837: PATH_OPTIONS, and L843 for categories.
fn is_path(key: &str) -> bool {
    matches!(
        key,
        "maindir"
            | "destdir"
            | "interdir"
            | "tempdir"
            | "queuedir"
            | "webdir"
            | "nzbdir"
            | "scriptdir"
            | "configtemplate"
            | "securecert"
            | "securekey"
            | "certstore"
            | "lockfile"
            | "logfile"
            | "unpackpassfile"
    ) || matches!(keys::numbered(key, "category"), Some((_, "destdir")))
}
