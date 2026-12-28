// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Template text to `Template`, in one pass.

use std::collections::HashMap;

use crate::template::{
    Filter, FilterName, MAX_FILTERS, MAX_JOIN_BYTES, MAX_LIST_LIMIT, MAX_PADDING_WIDTH,
    MAX_TEMPLATE_BYTES, MAX_TOKENS, MAX_TRUNCATE_CHARS, NameUse, Padding, Part, SecretUse, Step,
    Template, TemplateError, Token,
};

/// What opens a secret's placeholder. The rest of it is the secret's id.
const SECRET_OPEN: &str = "{secret:";

pub(crate) fn parse(text: &str) -> Result<Template, TemplateError> {
    if text.len() > MAX_TEMPLATE_BYTES {
        return Err(TemplateError::TooLong {
            limit: MAX_TEMPLATE_BYTES,
        });
    }
    let mut parser = Parser {
        text,
        at: 0,
        tokens: 0,
        names: HashMap::new(),
        secrets: HashMap::new(),
    };
    let parts = parser.parts(Within::Template)?;
    Ok(Template {
        parts,
        names: by_position(parser.names),
        secrets: by_position(parser.secrets),
    })
}

fn by_position(found: HashMap<String, usize>) -> Vec<String> {
    let mut ordered = vec![String::new(); found.len()];
    for (text, position) in found {
        ordered[position] = text;
    }
    ordered
}

#[derive(Clone, Copy)]
enum Within {
    Template,
    /// The body of the optional group that opens at `offset`.
    Group {
        offset: usize,
    },
}

struct Parser<'t> {
    text: &'t str,
    at: usize,
    tokens: usize,
    names: HashMap<String, usize>,
    secrets: HashMap<String, usize>,
}

impl<'t> Parser<'t> {
    fn rest(&self) -> &'t str {
        &self.text[self.at..]
    }

    /// Reads up to the end of the template, or past the brace that closes the
    /// group.
    fn parts(&mut self, within: Within) -> Result<Vec<Part>, TemplateError> {
        let mut parts = Vec::new();
        // Braces written `{{` and not closed yet. While there is one, a single
        // `}` is text too.
        let mut open = 0usize;
        loop {
            let offset = self.at;
            let rest = self.rest();
            if rest.starts_with("{{") {
                literal(&mut parts, "{");
                open += 1;
                self.at += 2;
            } else if rest.starts_with("{?") {
                match within {
                    Within::Template => parts.push(self.group(offset)?),
                    Within::Group { .. } => return Err(TemplateError::NestedGroup { offset }),
                }
            } else if rest.starts_with(SECRET_OPEN) {
                parts.push(Part::Secret(self.secret(offset)?));
            } else if rest.starts_with('{') {
                parts.push(Part::Token(self.token(offset)?));
            } else if rest.starts_with('}') {
                match within {
                    Within::Group { .. } if open == 0 => {
                        self.at += 1;
                        return Ok(parts);
                    }
                    Within::Template | Within::Group { .. } => {}
                }
                if rest.starts_with("}}") {
                    self.at += 2;
                } else if open > 0 {
                    self.at += 1;
                } else {
                    return Err(TemplateError::UnmatchedClose { offset });
                }
                literal(&mut parts, "}");
                open = open.saturating_sub(1);
            } else if rest.is_empty() {
                return match within {
                    Within::Template => Ok(parts),
                    Within::Group { offset } => Err(TemplateError::UnmatchedOpen { offset }),
                };
            } else {
                let run = &rest[..rest.find(['{', '}']).unwrap_or(rest.len())];
                match within {
                    Within::Group { .. } if open == 0 => {
                        if let Some(at) = alternative(run) {
                            return Err(TemplateError::GroupAlternative {
                                offset: offset + at,
                            });
                        }
                    }
                    Within::Template | Within::Group { .. } => {}
                }
                literal(&mut parts, run);
                self.at += run.len();
            }
        }
    }

    fn group(&mut self, offset: usize) -> Result<Part, TemplateError> {
        let inside = &self.text[offset + 2..];
        let end = inside
            .find([':', '{', '}'])
            .ok_or(TemplateError::UnmatchedOpen { offset })?;
        let guard = inside[..end].trim();
        if !inside[end..].starts_with(':') || guard.contains('|') {
            return Err(TemplateError::BadGuard { offset });
        }
        let guard = self.name(guard, offset)?;
        self.at = offset + 2 + end + 1;
        let body = self.parts(Within::Group { offset })?;
        Ok(Part::Group { guard, body })
    }

    fn secret(&mut self, offset: usize) -> Result<SecretUse, TemplateError> {
        let start = offset + SECRET_OPEN.len();
        let inside = &self.text[start..];
        let end = inside
            .find(['{', '}'])
            .filter(|end| inside[*end..].starts_with('}'))
            .ok_or(TemplateError::UnmatchedOpen { offset })?;
        let id = &inside[..end];
        if let Some(at) = id.find('|') {
            return Err(TemplateError::SecretFilter {
                offset: text_start(&id[at + 1..], start + at + 1),
            });
        }
        if id.trim().is_empty() {
            return Err(TemplateError::EmptyName { offset });
        }
        self.count_token(offset)?;
        self.at = start + end + 1;
        let next = self.secrets.len();
        let secret = *self.secrets.entry(id.to_owned()).or_insert(next);
        Ok(SecretUse { secret, offset })
    }

    fn token(&mut self, offset: usize) -> Result<Token, TemplateError> {
        let start = offset + 1;
        let inside = &self.text[start..];
        let end = inside
            .find(['{', '}'])
            .filter(|end| inside[*end..].starts_with('}'))
            .ok_or(TemplateError::UnmatchedOpen { offset })?;
        let spec = &inside[..end];
        let (core, filter_specs) = match spec.split_once('|') {
            Some((core, filters)) => (core, Some(filters)),
            None => (spec, None),
        };
        let (name, padding) = match core.split_once(':') {
            Some((name, width)) => {
                let at = start + name.len() + 1;
                (name, Some(padding(width.trim(), text_start(width, at))?))
            }
            None => (core, None),
        };
        let used = self.name(name.trim(), offset)?;

        let mut filters = Vec::new();
        let mut json_list = None;
        let mut at = start + core.len() + 1;
        for spec in filter_specs.into_iter().flat_map(|specs| specs.split('|')) {
            if let Some(offset) = json_list {
                return Err(TemplateError::JsonListNotLast { offset });
            }
            if filters.len() == MAX_FILTERS {
                return Err(TemplateError::TooManyFilters {
                    offset,
                    limit: MAX_FILTERS,
                });
            }
            let filter_offset = text_start(spec, at);
            match filter(spec.trim_start(), filter_offset)? {
                Some(step) => filters.push(Filter {
                    offset: filter_offset,
                    step,
                }),
                None => json_list = Some(filter_offset),
            }
            at += spec.len() + 1;
        }
        self.at = start + end + 1;
        Ok(Token {
            used,
            padding,
            filters,
            json_list,
        })
    }

    fn name(&mut self, name: &str, offset: usize) -> Result<NameUse, TemplateError> {
        if name.is_empty() {
            return Err(TemplateError::EmptyName { offset });
        }
        self.count_token(offset)?;
        let next = self.names.len();
        let name = *self.names.entry(name.to_lowercase()).or_insert(next);
        Ok(NameUse { name, offset })
    }

    fn count_token(&mut self, offset: usize) -> Result<(), TemplateError> {
        if self.tokens == MAX_TOKENS {
            return Err(TemplateError::TooManyTokens {
                offset,
                limit: MAX_TOKENS,
            });
        }
        self.tokens += 1;
        Ok(())
    }
}

fn literal(parts: &mut Vec<Part>, text: &str) {
    if let Some(Part::Literal(last)) = parts.last_mut() {
        last.push_str(text);
    } else {
        parts.push(Part::Literal(text.to_string()));
    }
}

/// Where `|else:` or `|?` starts in a group's text. Neither can span a brace.
fn alternative(run: &str) -> Option<usize> {
    run.match_indices('|')
        .map(|(at, _)| at)
        .find(|at| run[at + 1..].starts_with("else:") || run[at + 1..].starts_with('?'))
}

/// The offset of the first character of `text` that is not a space, for a
/// `text` at `at`.
fn text_start(text: &str, at: usize) -> usize {
    at + text.len() - text.trim_start().len()
}

enum NumberFault {
    NotANumber,
    TooLarge,
}

fn number(text: &str, limit: usize) -> Result<usize, NumberFault> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(NumberFault::NotANumber);
    }
    // Digits alone fail to parse only when they do not fit.
    match text.parse::<usize>() {
        Ok(value) if value <= limit => Ok(value),
        Ok(_) | Err(_) => Err(NumberFault::TooLarge),
    }
}

fn padding(width: &str, offset: usize) -> Result<Padding, TemplateError> {
    match number(width, MAX_PADDING_WIDTH) {
        Ok(width) => Ok(Padding { width, offset }),
        Err(NumberFault::NotANumber) => Err(TemplateError::BadPadding { offset }),
        Err(NumberFault::TooLarge) => Err(TemplateError::PaddingTooWide {
            offset,
            limit: MAX_PADDING_WIDTH,
        }),
    }
}

/// One filter, or `None` for `json_list`, which is not a step but the form the
/// list takes. Spaces after a filter are dropped, but for `join`, whose
/// argument is taken as written.
fn filter(spec: &str, offset: usize) -> Result<Option<Step>, TemplateError> {
    let (name, argument) = match spec.split_once(':') {
        Some((name, argument)) => (name, Some(argument)),
        None => (spec.trim_end(), None),
    };
    let filter = FilterName::parse(name).ok_or(TemplateError::UnknownFilter { offset })?;
    let bad = TemplateError::BadFilterArgument { offset, filter };
    let too_large = |limit| TemplateError::FilterArgumentTooLarge {
        offset,
        filter,
        limit,
    };
    let count = |argument: &str, limit| match number(argument.trim_end(), limit) {
        Ok(0) | Err(NumberFault::NotANumber) => Err(bad.clone()),
        Ok(count) => Ok(count),
        Err(NumberFault::TooLarge) => Err(too_large(limit)),
    };
    match (filter, argument) {
        (FilterName::JsonList, None) => Ok(None),
        (FilterName::Space, Some(argument)) => match argument.trim_end() {
            "" => Ok(Some(Step::Space(None))),
            "_" => Ok(Some(Step::Space(Some('_')))),
            "." => Ok(Some(Step::Space(Some('.')))),
            "-" => Ok(Some(Step::Space(Some('-')))),
            _ => Err(bad),
        },
        (FilterName::Truncate, Some(argument)) => {
            Ok(Some(Step::Truncate(count(argument, MAX_TRUNCATE_CHARS)?)))
        }
        (FilterName::Limit, Some(argument)) => {
            Ok(Some(Step::Limit(count(argument, MAX_LIST_LIMIT)?)))
        }
        (FilterName::Join, Some(argument)) => {
            if argument.len() > MAX_JOIN_BYTES {
                return Err(too_large(MAX_JOIN_BYTES));
            }
            let with = argument.replace("\\n", "\n").replace("\\t", "\t");
            Ok(Some(Step::Join(with)))
        }
        (FilterName::JsonList, Some(_))
        | (FilterName::Space | FilterName::Truncate | FilterName::Limit | FilterName::Join, None) => {
            Err(bad)
        }
    }
}
