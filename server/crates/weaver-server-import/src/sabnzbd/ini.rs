// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The ini dialect SABnzbd reads and writes through ConfigObj: nested
//! `[[sections]]`, quoted keys and values, comma lists, triple-quoted text.

use std::collections::HashSet;

use crate::{ImportError, MAX_KEYS, text::check_name};

/// SABnzbd nests two deep.
const MAX_DEPTH: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IniValue {
    Text(String),
    List(Vec<String>),
}

#[derive(Debug, Default)]
pub(crate) struct Section {
    pub(crate) name: String,
    pub(crate) keys: Vec<(String, IniValue)>,
    pub(crate) sections: Vec<Section>,
    /// Keys and sections share one namespace.
    names: HashSet<String>,
}

impl Section {
    fn named(name: String) -> Self {
        Self {
            name,
            ..Self::default()
        }
    }

    pub(crate) fn get(&self, key: &str) -> Option<&IniValue> {
        self.keys
            .iter()
            .find_map(|(name, value)| (name == key).then_some(value))
    }

    pub(crate) fn section(&self, name: &str) -> Option<&Section> {
        self.sections.iter().find(|section| section.name == name)
    }
}

/// Reads the whole file. One bad line refuses the file, as in the client.
pub(crate) fn read(text: &str) -> Result<Section, ImportError> {
    // The open sections, outermost first. The root is always there.
    let mut root = Section::default();
    let mut open: Vec<Section> = Vec::new();
    let mut names = 0usize;
    let mut lines = text.lines().enumerate();
    while let Some((index, raw)) = lines.next() {
        let line = index + 1;
        let malformed = ImportError::Malformed { line };
        let content = raw.trim();
        if content.is_empty() || content.starts_with('#') {
            continue;
        }
        names += 1;
        if names > MAX_KEYS {
            return Err(ImportError::TooManyKeys);
        }
        if let Some(marker) = section_marker(content) {
            let (depth, name) = marker.ok_or(malformed)?;
            check_name(name, line)?;
            if depth > MAX_DEPTH {
                return Err(ImportError::SectionTooDeep { line });
            }
            // A section may be at most one deeper than the one it follows.
            if depth > open.len() + 1 {
                return Err(malformed);
            }
            close_to(&mut root, &mut open, depth - 1);
            if !current(&mut root, &mut open).names.insert(name.to_owned()) {
                return Err(malformed);
            }
            open.push(Section::named(name.to_owned()));
            continue;
        }
        let (key, value) = split_key(content).ok_or(malformed)?;
        check_name(key, line)?;
        let value = match ["\"\"\"", "'''"]
            .into_iter()
            .find(|quote| value.starts_with(quote))
        {
            Some(quote) => {
                let rest = &mut lines.by_ref().map(|(_, line)| line);
                IniValue::Text(read_multiline(&value[3..], quote, rest).ok_or(malformed)?)
            }
            None => read_value(value).ok_or(malformed)?,
        };
        let section = current(&mut root, &mut open);
        if !section.names.insert(key.to_owned()) {
            return Err(malformed);
        }
        section.keys.push((key.to_owned(), value));
    }
    close_to(&mut root, &mut open, 0);
    Ok(root)
}

fn current<'a>(root: &'a mut Section, open: &'a mut [Section]) -> &'a mut Section {
    open.last_mut().unwrap_or(root)
}

fn close_to(root: &mut Section, open: &mut Vec<Section>, depth: usize) {
    while open.len() > depth {
        if let Some(done) = open.pop() {
            current(root, open).sections.push(done);
        }
    }
}

/// `None`: not a section line. `Some(None)`: brackets that do not match.
fn section_marker(content: &str) -> Option<Option<(usize, &str)>> {
    let mut rest = content;
    let mut depth = 0;
    while let Some(after) = rest.strip_prefix('[') {
        depth += 1;
        rest = after.trim_start();
    }
    if depth == 0 {
        return None;
    }
    let quote = rest
        .chars()
        .next()
        .filter(|first| matches!(first, '"' | '\''));
    let closer = quote.unwrap_or(']');
    let mut from = quote.map_or(0, char::len_utf8);
    while let Some(found) = rest[from..].find(closer) {
        let at = from + found;
        let after = if quote.is_some() { at + 1 } else { at };
        let (closed, used) = closing_brackets(&rest[after..]);
        let tail = &rest[after + used..];
        if closed > 0 && (tail.is_empty() || tail.starts_with('#')) {
            let name = match quote {
                Some(_) => &rest[1..at],
                None => rest[..at].trim_end(),
            };
            if name.is_empty() {
                return None;
            }
            return Some((closed == depth).then_some((depth, name)));
        }
        from = if quote.is_some() { after } else { after + used };
    }
    None
}

/// Counts closing brackets, blanks between them allowed, and their length.
fn closing_brackets(text: &str) -> (usize, usize) {
    let mut rest = text.trim_start();
    let mut closed = 0;
    while let Some(after) = rest.strip_prefix(']') {
        closed += 1;
        rest = after.trim_start();
    }
    (closed, text.len() - rest.len())
}

fn split_key(content: &str) -> Option<(&str, &str)> {
    let first = content.chars().next()?;
    if matches!(first, '"' | '\'') {
        let mut from = 1;
        while let Some(found) = content[from..].find(first) {
            let at = from + found;
            if let Some(value) = content[at + 1..].trim_start().strip_prefix('=') {
                return Some((&content[1..at], value.trim_start()));
            }
            from = at + 1;
        }
        return None;
    }
    let (key, value) = content.split_once('=')?;
    let key = key.trim_end();
    (!key.is_empty()).then(|| (key, value.trim_start()))
}

/// Triple-quoted text, on this line or up to the line that closes it.
fn read_multiline<'a>(
    first: &str,
    quote: &str,
    lines: &mut dyn Iterator<Item = &'a str>,
) -> Option<String> {
    let closes = |tail: &str| {
        let tail = tail.trim_start();
        tail.is_empty() || tail.starts_with('#')
    };
    if let Some((text, tail)) = first.split_once(quote) {
        return closes(tail).then(|| text.to_owned());
    }
    let mut value = first.to_owned();
    for line in lines {
        value.push('\n');
        if let Some((text, tail)) = line.split_once(quote) {
            value.push_str(text);
            return closes(tail).then_some(value);
        }
        value.push_str(line);
    }
    None
}

/// One value, or a comma list. A trailing comma makes a list of one, a lone
/// comma an empty list, and `#` outside quotes starts a comment.
fn read_value(value: &str) -> Option<IniValue> {
    let mut rest = value.trim();
    if let Some(tail) = rest.strip_prefix(',') {
        let tail = tail.trim_start();
        return (tail.is_empty() || tail.starts_with('#')).then(|| IniValue::List(Vec::new()));
    }
    let mut list = Vec::new();
    loop {
        if rest.is_empty() || rest.starts_with('#') {
            return Some(if list.is_empty() {
                IniValue::Text(String::new())
            } else {
                IniValue::List(list)
            });
        }
        let (item, after) = read_item(rest)?;
        match after.strip_prefix(',') {
            Some(next) => {
                list.push(item.to_owned());
                rest = next.trim_start();
            }
            None if list.is_empty() => return Some(IniValue::Text(item.to_owned())),
            None => {
                list.push(item.to_owned());
                return Some(IniValue::List(list));
            }
        }
    }
}

/// One item and what follows it: nothing, a comma or a comment.
fn read_item(text: &str) -> Option<(&str, &str)> {
    let first = text.chars().next()?;
    if matches!(first, '"' | '\'') {
        let mut from = 1;
        while let Some(found) = text[from..].find(first) {
            let at = from + found;
            let after = text[at + 1..].trim_start();
            if after.is_empty() || after.starts_with([',', '#']) {
                return Some((&text[1..at], after));
            }
            from = at + 1;
        }
        return None;
    }
    let end = text.find([',', '#']).unwrap_or(text.len());
    let item = text[..end].trim_end();
    (!item.is_empty()).then(|| (item, &text[end..]))
}
