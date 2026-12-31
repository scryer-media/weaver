// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Message templates.
//!
//! - `{name}` inserts a fact; `{name:NN}` pads an all-digit one with zeros.
//! - `{name|filter|filter}` passes it through filters, in order: `space:X`,
//!   `truncate:N`, and for a list `limit:N`, `join:S` and `json_list`.
//! - `{secret:ID}` inserts a stored secret. It takes no padding or filter.
//! - `{?guard:body}` keeps its body only when `guard` has a value.
//! - `{{` and `}}` are braces.
//!
//! A template is parsed once. The value of a fact or a secret is never read as
//! template text.

use std::borrow::Cow;

use crate::escape::Escape;
use crate::parse;

/// The longest template, in bytes.
pub const MAX_TEMPLATE_BYTES: usize = 64 * 1024;
/// The most tokens in one template, the guards of optional groups included.
pub const MAX_TOKENS: usize = 512;
/// The most filters on one token.
pub const MAX_FILTERS: usize = 8;
/// The widest zero padding.
pub const MAX_PADDING_WIDTH: usize = 240;
/// The largest `truncate:N`, in characters.
pub const MAX_TRUNCATE_CHARS: usize = 65_536;
/// The largest `limit:N`, in items.
pub const MAX_LIST_LIMIT: usize = 10_000;
/// The longest `join:S`, in bytes as written.
pub const MAX_JOIN_BYTES: usize = 64;

/// What stands between a list's items when no `join:S` says otherwise.
const DEFAULT_JOIN: &str = ", ";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FactKind {
    Text,
    List,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fact<'a> {
    Text(Cow<'a, str>),
    List(Vec<Cow<'a, str>>),
}

impl Fact<'_> {
    /// Whether an optional group guarded by this fact is kept.
    fn has_value(&self) -> bool {
        match self {
            Fact::Text(text) => !text.trim().is_empty(),
            Fact::List(items) => items.iter().any(|item| !item.trim().is_empty()),
        }
    }
}

/// Where a render gets its facts. Only the names a template reads are asked
/// for, each once for every place that reads it.
pub trait Facts {
    /// The fact called `name`, which is lowercase.
    fn fact(&self, name: &str) -> Option<Fact<'_>>;
}

/// Where a render gets the secrets its template links, by id.
pub trait Secrets {
    /// None for one that is gone or cannot be read.
    fn secret(&self, id: &str) -> Option<SecretText<'_>>;
}

/// What stands where a template links a secret.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SecretText<'a> {
    /// Its value, escaped as a fact's is.
    Value(&'a str),
    /// What is shown for the value, as it is.
    Shown(&'a str),
}

/// For a template that links none.
pub struct NoSecrets;

impl Secrets for NoSecrets {
    fn secret(&self, _id: &str) -> Option<SecretText<'_>> {
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterName {
    Space,
    Truncate,
    Limit,
    Join,
    JsonList,
}

impl FilterName {
    pub fn as_str(self) -> &'static str {
        match self {
            FilterName::Space => "space",
            FilterName::Truncate => "truncate",
            FilterName::Limit => "limit",
            FilterName::Join => "join",
            FilterName::JsonList => "json_list",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "space" => Some(FilterName::Space),
            "truncate" => Some(FilterName::Truncate),
            "limit" => Some(FilterName::Limit),
            "join" => Some(FilterName::Join),
            "json_list" => Some(FilterName::JsonList),
            _ => None,
        }
    }
}

/// Why a template was refused. An `offset` is in bytes from its start: that
/// of the filter or padding at fault, else of the brace that opens the token.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TemplateError {
    #[error("the template is longer than {limit} bytes")]
    TooLong { limit: usize },
    #[error("the template has more than {limit} tokens")]
    TooManyTokens { offset: usize, limit: usize },
    #[error("the token at {offset} has more than {limit} filters")]
    TooManyFilters { offset: usize, limit: usize },
    #[error("the '{{' at {offset} is not closed")]
    UnmatchedOpen { offset: usize },
    #[error("the '}}' at {offset} closes nothing")]
    UnmatchedClose { offset: usize },
    #[error("the token at {offset} has no name")]
    EmptyName { offset: usize },
    #[error("the padding at {offset} is not a number")]
    BadPadding { offset: usize },
    #[error("the padding at {offset} is wider than {limit}")]
    PaddingTooWide { offset: usize, limit: usize },
    #[error("the filter at {offset} is not known")]
    UnknownFilter { offset: usize },
    #[error("the {} filter at {offset} has a bad argument", filter.as_str())]
    BadFilterArgument { offset: usize, filter: FilterName },
    #[error("the {} filter at {offset} takes at most {limit}", filter.as_str())]
    FilterArgumentTooLarge {
        offset: usize,
        filter: FilterName,
        limit: usize,
    },
    #[error("the json_list filter at {offset} is not the last one")]
    JsonListNotLast { offset: usize },
    #[error("the optional group at {offset} needs a plain name before its ':'")]
    BadGuard { offset: usize },
    #[error("the optional group at {offset} is inside another")]
    NestedGroup { offset: usize },
    #[error("the optional group has an alternative at {offset}, which is not supported")]
    GroupAlternative { offset: usize },
    #[error("the token at {offset} names an unknown fact: {name}")]
    UnknownName { offset: usize, name: String },
    #[error("the padding at {offset} is on a list")]
    PaddingOnList { offset: usize },
    #[error("the {} filter at {offset} is for lists only", filter.as_str())]
    ListFilterOnText { offset: usize, filter: FilterName },
    #[error("the json_list filter at {offset} is for JSON only")]
    JsonListOutsideJson { offset: usize },
    #[error("the secret at {offset} takes no filter")]
    SecretFilter { offset: usize },
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RenderError {
    #[error("the message is longer than {limit} bytes")]
    TooLong { limit: usize },
    /// A secret it links is gone or cannot be read.
    #[error("the secret at {offset} has no value")]
    NoSecret { offset: usize },
    /// `Template::validate` would have refused this use of the fact.
    #[error(transparent)]
    Template(#[from] TemplateError),
}

/// A parsed template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Template {
    pub(crate) parts: Vec<Part>,
    /// Each name read, once; parts refer to them by position.
    pub(crate) names: Vec<String>,
    /// The id of each secret linked, once; parts refer to them by position.
    pub(crate) secrets: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Part {
    Literal(String),
    Token(Token),
    Secret(SecretUse),
    Group { guard: NameUse, body: Vec<Part> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NameUse {
    /// Position in `Template::names`.
    pub(crate) name: usize,
    pub(crate) offset: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SecretUse {
    /// Position in `Template::secrets`.
    pub(crate) secret: usize,
    pub(crate) offset: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Token {
    pub(crate) used: NameUse,
    pub(crate) padding: Option<Padding>,
    pub(crate) filters: Vec<Filter>,
    /// The offset of a closing `json_list`.
    pub(crate) json_list: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Padding {
    pub(crate) width: usize,
    pub(crate) offset: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Filter {
    pub(crate) offset: usize,
    pub(crate) step: Step,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Step {
    /// What each whitespace character becomes.
    Space(Option<char>),
    Truncate(usize),
    Limit(usize),
    Join(String),
}

impl Template {
    pub fn parse(text: &str) -> Result<Self, TemplateError> {
        parse::parse(text)
    }

    /// Every fact name the template reads, lowercased, each once, guards
    /// included.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.names.iter().map(String::as_str)
    }

    /// The id of every secret the template links, each once.
    pub fn secrets(&self) -> impl Iterator<Item = &str> {
        self.secrets.iter().map(String::as_str)
    }

    /// The names the template reads that `known` does not have.
    pub fn unknown_names(&self, known: &dyn Fn(&str) -> Option<FactKind>) -> Vec<&str> {
        self.names().filter(|name| known(name).is_none()).collect()
    }

    /// Checks names, fact kinds against filters, and `json_list` against
    /// `escape`.
    pub fn validate(
        &self,
        known: &dyn Fn(&str) -> Option<FactKind>,
        escape: Escape,
    ) -> Result<(), TemplateError> {
        self.validate_parts(&self.parts, known, escape)
    }

    fn validate_parts(
        &self,
        parts: &[Part],
        known: &dyn Fn(&str) -> Option<FactKind>,
        escape: Escape,
    ) -> Result<(), TemplateError> {
        let kind_of = |used: NameUse| {
            let name = &self.names[used.name];
            known(name).ok_or_else(|| TemplateError::UnknownName {
                offset: used.offset,
                name: name.clone(),
            })
        };
        for part in parts {
            match part {
                Part::Literal(_) | Part::Secret(_) => {}
                Part::Token(token) => {
                    let empty = match kind_of(token.used)? {
                        FactKind::Text => Fact::Text(Cow::Borrowed("")),
                        FactKind::List => Fact::List(Vec::new()),
                    };
                    token.check_escape(escape)?;
                    token.flow(&empty)?;
                }
                Part::Group { guard, body } => {
                    kind_of(*guard)?;
                    self.validate_parts(body, known, escape)?;
                }
            }
        }
        Ok(())
    }

    /// Renders; refuses to grow past `limit` bytes.
    pub fn render(
        &self,
        facts: &dyn Facts,
        secrets: &dyn Secrets,
        escape: Escape,
        limit: usize,
    ) -> Result<String, RenderError> {
        let mut out = Output {
            text: String::new(),
            escape,
            limit,
        };
        self.render_parts(&self.parts, facts, secrets, &mut out)?;
        Ok(out.text)
    }

    fn render_parts(
        &self,
        parts: &[Part],
        facts: &dyn Facts,
        secrets: &dyn Secrets,
        out: &mut Output,
    ) -> Result<(), RenderError> {
        for part in parts {
            match part {
                Part::Literal(text) => out.push(text)?,
                Part::Token(token) => {
                    token.render(facts.fact(&self.names[token.used.name]), out)?
                }
                Part::Secret(used) => match secrets.secret(&self.secrets[used.secret]) {
                    Some(SecretText::Value(value)) => out.push_fact(value.chars())?,
                    Some(SecretText::Shown(text)) => out.push(text)?,
                    None => {
                        return Err(RenderError::NoSecret {
                            offset: used.offset,
                        });
                    }
                },
                Part::Group { guard, body } => {
                    if facts
                        .fact(&self.names[guard.name])
                        .is_some_and(|fact| fact.has_value())
                    {
                        self.render_parts(body, facts, secrets, out)?;
                    }
                }
            }
        }
        Ok(())
    }
}

type Chars<'v> = Box<dyn Iterator<Item = char> + 'v>;

/// A fact's value on its way through a token's filters. Nothing is copied:
/// characters are drawn as the output takes them, so a render that stops at
/// its limit has read no further.
enum Flow<'v> {
    Text(Chars<'v>),
    Items(Box<dyn Iterator<Item = Chars<'v>> + 'v>),
}

impl Token {
    fn check_escape(&self, escape: Escape) -> Result<(), TemplateError> {
        match (self.json_list, escape) {
            (Some(offset), Escape::None | Escape::Url | Escape::Xml) => {
                Err(TemplateError::JsonListOutsideJson { offset })
            }
            (Some(_), Escape::Json) | (None, _) => Ok(()),
        }
    }

    fn flow<'v>(&'v self, fact: &'v Fact<'_>) -> Result<Flow<'v>, TemplateError> {
        let mut flow = match (fact, self.padding) {
            (Fact::List(_), Some(padding)) => {
                return Err(TemplateError::PaddingOnList {
                    offset: padding.offset,
                });
            }
            (Fact::List(items), None) => Flow::Items(Box::new(
                items.iter().map(|item| Box::new(item.chars()) as Chars<'v>),
            )),
            (Fact::Text(text), Some(padding)) => {
                let zeros = if !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()) {
                    padding.width.saturating_sub(text.len())
                } else {
                    0
                };
                Flow::Text(Box::new(
                    std::iter::repeat_n('0', zeros).chain(text.chars()),
                ))
            }
            (Fact::Text(text), None) => Flow::Text(Box::new(text.chars())),
        };
        for filter in &self.filters {
            flow = filter.apply(flow)?;
        }
        match (flow, self.json_list) {
            (Flow::Text(_), Some(offset)) => Err(TemplateError::ListFilterOnText {
                offset,
                filter: FilterName::JsonList,
            }),
            (flow, _) => Ok(flow),
        }
    }

    fn render(&self, fact: Option<Fact<'_>>, out: &mut Output) -> Result<(), RenderError> {
        self.check_escape(out.escape)?;
        // A list that is not there is an empty one where an array is due:
        // nothing at all would leave the JSON around it broken.
        let fact = match (fact, self.json_list) {
            (Some(fact), _) => fact,
            (None, Some(_)) => Fact::List(Vec::new()),
            (None, None) => return Ok(()),
        };
        match (self.flow(&fact)?, self.json_list) {
            (Flow::Text(text), _) => out.push_fact(text),
            (Flow::Items(items), None) => out.push_fact(joined(items, DEFAULT_JOIN)),
            (Flow::Items(items), Some(_)) => {
                out.push("[")?;
                for (index, item) in items.enumerate() {
                    out.push(if index == 0 { "\"" } else { ",\"" })?;
                    out.push_fact(item)?;
                    out.push("\"")?;
                }
                out.push("]")
            }
        }
    }
}

impl Filter {
    /// A text filter works on each item of a list; `join` makes the list one
    /// text, which later filters see whole.
    fn apply<'v>(&'v self, flow: Flow<'v>) -> Result<Flow<'v>, TemplateError> {
        let for_lists = |filter| TemplateError::ListFilterOnText {
            offset: self.offset,
            filter,
        };
        Ok(match (&self.step, flow) {
            (&Step::Space(with), Flow::Text(text)) => Flow::Text(spaced(text, with)),
            (&Step::Space(with), Flow::Items(items)) => {
                Flow::Items(Box::new(items.map(move |item| spaced(item, with))))
            }
            (&Step::Truncate(limit), Flow::Text(text)) => Flow::Text(Box::new(text.take(limit))),
            (&Step::Truncate(limit), Flow::Items(items)) => Flow::Items(Box::new(
                items.map(move |item| Box::new(item.take(limit)) as Chars<'v>),
            )),
            (&Step::Limit(limit), Flow::Items(items)) => Flow::Items(Box::new(items.take(limit))),
            (Step::Limit(_), Flow::Text(_)) => return Err(for_lists(FilterName::Limit)),
            (Step::Join(with), Flow::Items(items)) => Flow::Text(joined(items, with)),
            (Step::Join(_), Flow::Text(_)) => return Err(for_lists(FilterName::Join)),
        })
    }
}

fn spaced(text: Chars<'_>, with: Option<char>) -> Chars<'_> {
    Box::new(text.filter_map(move |ch| if ch.is_whitespace() { with } else { Some(ch) }))
}

fn joined<'v>(items: impl Iterator<Item = Chars<'v>> + 'v, with: &'v str) -> Chars<'v> {
    Box::new(items.enumerate().flat_map(move |(index, item)| {
        let before = if index == 0 { "" } else { with };
        before.chars().chain(item)
    }))
}

struct Output {
    text: String,
    escape: Escape,
    limit: usize,
}

impl Output {
    fn push(&mut self, text: &str) -> Result<(), RenderError> {
        if text.len() > self.limit - self.text.len() {
            return Err(RenderError::TooLong { limit: self.limit });
        }
        let needed = self.text.len() + text.len();
        if needed > self.text.capacity() {
            // Grows by doubling, but holds no more than the limit.
            let room = (self.text.capacity() * 2).clamp(needed, self.limit);
            self.text.reserve_exact(room - self.text.len());
        }
        self.text.push_str(text);
        Ok(())
    }

    fn push_fact(&mut self, value: impl Iterator<Item = char>) -> Result<(), RenderError> {
        let escape = self.escape;
        for ch in value {
            escape.char(ch, |piece| self.push(piece))?;
        }
        Ok(())
    }
}
