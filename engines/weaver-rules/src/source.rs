// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Turns a stored source into the text Regorus loads, and positions in that
//! text back into positions in the stored one.

use core::num::{NonZeroU32, NonZeroUsize};

use regorus::PolicyLengthConfig;
use regorus::unstable::{Lexer, Source, Token, TokenKind};

use crate::diagnostic::{Diagnostic, DiagnosticCause};
use crate::family::Family;
use crate::limits::Limits;
use crate::rule::{RuleId, rule_package};

/// The stored source is measured before it is loaded, and the lines the
/// engine writes are its own, so Regorus's length bounds stay out of the way.
pub(crate) const LOADED_LENGTHS: PolicyLengthConfig = PolicyLengthConfig {
    max_col: NonZeroU32::MAX,
    max_file_bytes: NonZeroUsize::MAX,
    max_lines: NonZeroUsize::MAX,
};

/// A rule's source as Regorus loads it: the package and import lines, then
/// the stored source with its own package statement blanked out. Every other
/// character keeps its line and column, below the lines put in front.
pub(crate) struct LoadedSource {
    package: String,
    import: Option<&'static str>,
    body: String,
    /// Where the stored source stops being readable as Rego words, as an
    /// offset into the body.
    unreadable: Option<usize>,
}

/// A place in the stored source, both parts from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Position {
    pub(crate) line: u32,
    pub(crate) column: u32,
}

impl LoadedSource {
    pub(crate) fn new<F: Family>(id: RuleId, stored: &str) -> Self {
        let words = Words::scan(stored);
        let mut body = String::with_capacity(stored.len());
        if let Some((start, end)) = words.package {
            body.push_str(&stored[..start]);
            body.extend(
                stored[start..end]
                    .chars()
                    .map(|c| if c == '\n' { c } else { ' ' }),
            );
        }
        let kept = words.package.map_or(0, |(_, end)| end);
        // Blanking a wide character shortens the text before `kept`.
        let shift = kept - body.len();
        body.push_str(&stored[kept..]);
        Self {
            package: format!("package {}", rule_package::<F>(id)),
            import: (!words.imports_v1).then_some("import rego.v1"),
            body,
            unreadable: words.unreadable.map(|offset| offset - shift),
        }
    }

    /// The text that is loaded.
    pub(crate) fn text(&self) -> String {
        self.joined("\n")
    }

    /// The same text with the added statements on the first line, so the
    /// line numbers in what Regorus says of it are those of the stored source.
    pub(crate) fn text_for_messages(&self) -> String {
        self.joined(" ")
    }

    fn joined(&self, separator: &str) -> String {
        let mut text = self.package.clone();
        text.push_str(separator);
        if let Some(import) = self.import {
            text.push_str(import);
            text.push_str(separator);
        }
        text.push_str(&self.body);
        text
    }

    fn body_start(&self) -> usize {
        self.package.len() + 1 + self.import.map_or(0, |import| import.len() + 1)
    }

    /// Where the loaded text stops being readable as Rego words.
    pub(crate) fn unreadable(&self) -> Option<usize> {
        self.unreadable.map(|offset| offset + self.body_start())
    }

    /// The place in the stored source of an offset into the loaded text, or
    /// nothing for the lines put in front.
    pub(crate) fn position(&self, offset: usize) -> Option<Position> {
        let before = self.body.get(..offset.checked_sub(self.body_start())?)?;
        let line_start = before.rfind('\n').map_or(0, |newline| newline + 1);
        Some(Position {
            line: count(before.matches('\n').count()),
            column: count(before[line_start..].chars().count()),
        })
    }
}

/// A count of what lies before a place, as the place's number from 1.
fn count(before: usize) -> u32 {
    u32::try_from(before).map_or(u32::MAX, |before| before.saturating_add(1))
}

/// What the engine must know of a source before it can be parsed.
#[derive(Default)]
struct Words {
    /// The bytes of the package statement.
    package: Option<(usize, usize)>,
    imports_v1: bool,
    unreadable: Option<usize>,
}

impl Words {
    fn scan(stored: &str) -> Self {
        let mut words = Self::default();
        let Ok(source) = Source::from_contents_with_limits(
            String::new(),
            stored.to_owned(),
            LOADED_LENGTHS.max_file_bytes,
            LOADED_LENGTHS.max_lines,
        ) else {
            return words;
        };
        let mut lexer = Lexer::new(&source);
        lexer.set_max_col(LOADED_LENGTHS.max_col);
        let mut tokens = Vec::new();
        loop {
            match lexer.next_token() {
                Ok(Token(TokenKind::Eof, _)) => break,
                Ok(token) => tokens.push(token),
                Err(_) => {
                    let read = tokens.last().map_or(0, token_end);
                    words.unreadable = Some(skip_blank(stored, read));
                    break;
                }
            }
        }
        words.package = package_statement(&tokens);
        words.imports_v1 = tokens.windows(4).any(|window| {
            window
                .iter()
                .zip(["import", "rego", ".", "v1"])
                .all(|(token, text)| is_word(token, text))
        });
        words
    }
}

fn is_word(token: &Token, text: &str) -> bool {
    matches!(token.0, TokenKind::Ident | TokenKind::Symbol) && token.1.text() == text
}

pub(crate) fn token_start(token: &Token) -> usize {
    match token.0 {
        TokenKind::String | TokenKind::RawString => token.1.start as usize - 1,
        _ => token.1.start as usize,
    }
}

pub(crate) fn token_end(token: &Token) -> usize {
    match token.0 {
        TokenKind::String | TokenKind::RawString => token.1.end as usize + 1,
        _ => token.1.end as usize,
    }
}

/// The bytes of a leading `package <path>`. A path is one word followed by
/// `.word` and `["text"]` parts with no space before each.
fn package_statement(tokens: &[Token]) -> Option<(usize, usize)> {
    let [keyword, root, rest @ ..] = tokens else {
        return None;
    };
    if !is_word(keyword, "package") || root.0 != TokenKind::Ident {
        return None;
    }
    let mut end = token_end(root);
    let mut rest = rest;
    loop {
        match rest {
            [dot, name, tail @ ..]
                if is_word(dot, ".") && token_start(dot) == end && name.0 == TokenKind::Ident =>
            {
                end = token_end(name);
                rest = tail;
            }
            [open, name, close, tail @ ..]
                if is_word(open, "[")
                    && token_start(open) == end
                    && name.0 == TokenKind::String
                    && is_word(close, "]") =>
            {
                end = token_end(close);
                rest = tail;
            }
            _ => return Some((token_start(keyword), end)),
        }
    }
}

/// The first byte at or after `offset` that is neither space nor comment.
pub(crate) fn skip_blank(text: &str, mut offset: usize) -> usize {
    loop {
        let rest = &text[offset..];
        let blank = rest.len() - rest.trim_start().len();
        offset += blank;
        if !text[offset..].starts_with('#') {
            return offset;
        }
        offset = text[offset..]
            .find('\n')
            .map_or(text.len(), |newline| offset + newline);
    }
}

/// Refuses a stored source that is over a limit, at the first place it is.
pub(crate) fn measure(stored: &str, limits: &Limits) -> Result<(), Diagnostic> {
    if stored.len() > limits.source_bytes.get() {
        return Err(Diagnostic {
            cause: DiagnosticCause::SourceTooLong {
                limit: limits.source_bytes.get(),
            },
            line: None,
            column: None,
        });
    }
    for (index, line) in stored.lines().enumerate() {
        if index >= limits.source_lines.get() {
            return Err(Diagnostic {
                cause: DiagnosticCause::TooManyLines {
                    limit: limits.source_lines.get(),
                },
                line: Some(count(index)),
                column: Some(1),
            });
        }
        let columns = limits.source_columns.get() as usize;
        if line.chars().nth(columns).is_some() {
            return Err(Diagnostic {
                cause: DiagnosticCause::LineTooLong { limit: columns },
                line: Some(count(index)),
                column: Some(count(columns)),
            });
        }
    }
    Ok(())
}
