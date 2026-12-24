// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use core::fmt;

use crate::depth::TooDeep;
use crate::references::FACTS;

/// Why a rule was refused, as an API or a stored record carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DiagnosticCode {
    /// Regorus refused the source, or would refuse it when it ran.
    Syntax,
    /// Over a source limit.
    TooLarge,
    /// Imports `input` or part of it.
    InputImport,
    /// Reads `input` as a whole.
    WholeInput,
    /// Reads the subject as a whole, in a way that names no field.
    WholeSubject,
    /// Reads `input.facts` as a whole.
    WholeFacts,
    /// Reads a field of the subject by a computed name.
    DynamicField,
    /// Reads a fact by a computed name.
    DynamicFact,
    /// Reads a section of `input` that does not exist.
    UnknownSection,
    /// Reads a field that is not in the catalog.
    UnknownField,
    /// Reads a fact that is not in the catalog.
    UnknownFact,
    /// Reads `data` outside the rule's own package.
    OutsideData,
    /// Nests or recurses past what the stack is known to hold.
    TooDeep,
    /// Matches against a regular expression that is not a literal text.
    DynamicPattern,
    /// Calls a builtin that rules may not call.
    UnsupportedBuiltin,
    /// Another rule loaded with it has the same id.
    DuplicateRule,
}

impl DiagnosticCode {
    pub const ALL: [Self; 16] = [
        Self::Syntax,
        Self::TooLarge,
        Self::InputImport,
        Self::WholeInput,
        Self::WholeSubject,
        Self::WholeFacts,
        Self::DynamicField,
        Self::DynamicFact,
        Self::UnknownSection,
        Self::UnknownField,
        Self::UnknownFact,
        Self::OutsideData,
        Self::TooDeep,
        Self::DynamicPattern,
        Self::UnsupportedBuiltin,
        Self::DuplicateRule,
    ];

    /// The stable code an API or a stored record carries.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Syntax => "RULE_SYNTAX",
            Self::TooLarge => "RULE_TOO_LARGE",
            Self::InputImport => "RULE_INPUT_IMPORT",
            Self::WholeInput => "RULE_WHOLE_INPUT",
            Self::WholeSubject => "RULE_WHOLE_SUBJECT",
            Self::WholeFacts => "RULE_WHOLE_FACTS",
            Self::DynamicField => "RULE_DYNAMIC_FIELD",
            Self::DynamicFact => "RULE_DYNAMIC_FACT",
            Self::UnknownSection => "RULE_UNKNOWN_SECTION",
            Self::UnknownField => "RULE_UNKNOWN_FIELD",
            Self::UnknownFact => "RULE_UNKNOWN_FACT",
            Self::OutsideData => "RULE_OUTSIDE_DATA",
            Self::TooDeep => "RULE_TOO_DEEP",
            Self::DynamicPattern => "RULE_DYNAMIC_PATTERN",
            Self::UnsupportedBuiltin => "RULE_UNSUPPORTED_BUILTIN",
            Self::DuplicateRule => "RULE_DUPLICATE",
        }
    }

    /// Reads a code back, or nothing when it is not one of ours.
    pub fn parse(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.as_str() == code)
    }
}

/// Why a rule was refused, with what the refusal is about. Its [`Display`]
/// is the sentence to show.
///
/// [`Display`]: fmt::Display
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DiagnosticCause {
    /// Regorus refused the source, or would refuse it when it ran. The detail
    /// is its own words: to show, never to decide on.
    Regorus { detail: String },
    /// The source is longer than `limit` bytes.
    SourceTooLong { limit: usize },
    /// The source has more than `limit` lines.
    TooManyLines { limit: usize },
    /// A line is longer than `limit` characters.
    LineTooLong { limit: usize },
    /// Imports `input` or part of it.
    InputImport,
    /// Reads `input` as a whole. `subject` is what the family calls its own.
    WholeInput { subject: &'static str },
    /// Reads the subject as a whole, in a way that names no field.
    WholeSubject { subject: &'static str },
    /// Reads `input.facts` as a whole.
    WholeFacts,
    /// Reads a field of the subject by a computed name.
    DynamicField { subject: &'static str },
    /// Reads a fact by a computed name.
    DynamicFact,
    /// Reads a section of `input` that does not exist.
    UnknownSection { section: String },
    /// Reads a field that is not in the catalog.
    UnknownField { subject: &'static str, name: String },
    /// Reads a fact that is not in the catalog.
    UnknownFact { name: String },
    /// Reads `data` outside the rule's own package.
    OutsideData,
    /// Nests or recurses past what the stack is known to hold.
    TooDeep(TooDeep),
    /// Matches against a regular expression that is not a literal text.
    DynamicPattern,
    /// Calls a builtin that rules may not call.
    UnsupportedBuiltin { name: String },
    /// Another rule loaded with it has the same id.
    DuplicateRule,
}

impl DiagnosticCause {
    pub const fn code(&self) -> DiagnosticCode {
        match self {
            Self::Regorus { .. } => DiagnosticCode::Syntax,
            Self::SourceTooLong { .. } | Self::TooManyLines { .. } | Self::LineTooLong { .. } => {
                DiagnosticCode::TooLarge
            }
            Self::InputImport => DiagnosticCode::InputImport,
            Self::WholeInput { .. } => DiagnosticCode::WholeInput,
            Self::WholeSubject { .. } => DiagnosticCode::WholeSubject,
            Self::WholeFacts => DiagnosticCode::WholeFacts,
            Self::DynamicField { .. } => DiagnosticCode::DynamicField,
            Self::DynamicFact => DiagnosticCode::DynamicFact,
            Self::UnknownSection { .. } => DiagnosticCode::UnknownSection,
            Self::UnknownField { .. } => DiagnosticCode::UnknownField,
            Self::UnknownFact { .. } => DiagnosticCode::UnknownFact,
            Self::OutsideData => DiagnosticCode::OutsideData,
            Self::TooDeep(_) => DiagnosticCode::TooDeep,
            Self::DynamicPattern => DiagnosticCode::DynamicPattern,
            Self::UnsupportedBuiltin { .. } => DiagnosticCode::UnsupportedBuiltin,
            Self::DuplicateRule => DiagnosticCode::DuplicateRule,
        }
    }
}

impl fmt::Display for DiagnosticCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Regorus { detail } => f.write_str(detail),
            Self::SourceTooLong { limit } => {
                write!(f, "The rule is longer than {limit} bytes.")
            }
            Self::TooManyLines { limit } => write!(f, "The rule has more than {limit} lines."),
            Self::LineTooLong { limit } => {
                write!(f, "The line is longer than {limit} characters.")
            }
            Self::InputImport => {
                f.write_str("A rule cannot import `input`. Read it by its full path.")
            }
            Self::WholeInput { subject } => write!(
                f,
                "Read a field under `input.{subject}` or a fact under `input.{FACTS}`."
            ),
            Self::WholeSubject { subject } => {
                write!(f, "Read `input.{subject}` one name at a time.")
            }
            Self::WholeFacts => write!(f, "Read `input.{FACTS}` one name at a time."),
            Self::DynamicField { subject } => {
                write!(f, "A name under `input.{subject}` must be written out.")
            }
            Self::DynamicFact => write!(f, "A name under `input.{FACTS}` must be written out."),
            Self::UnknownSection { section } => write!(f, "There is no `input.{section}`."),
            Self::UnknownField { subject, name } => {
                write!(f, "There is no `input.{subject}.{name}`.")
            }
            Self::UnknownFact { name } => write!(f, "There is no `input.{FACTS}.{name}`."),
            Self::OutsideData => {
                f.write_str("A rule can read nothing under `data` but its own rules, each by name.")
            }
            Self::TooDeep(TooDeep::Cycle) => {
                f.write_str("This uses itself, directly or through others.")
            }
            Self::TooDeep(TooDeep::Nesting) => f.write_str("This nests too deep."),
            Self::TooDeep(TooDeep::Value) => {
                f.write_str("This may build a value that nests too deep.")
            }
            Self::TooDeep(TooDeep::Pattern) => {
                f.write_str("This regular expression nests too deep.")
            }
            Self::DynamicPattern => {
                f.write_str("A regular expression must be written out as a text.")
            }
            Self::UnsupportedBuiltin { name } => write!(
                f,
                "`{name}` is not a function of this rule or a builtin rules may call."
            ),
            Self::DuplicateRule => f.write_str("Another rule has the same id."),
        }
    }
}

/// One reason a rule was refused, and where.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    pub cause: DiagnosticCause,
    /// Line in the stored source, from 1.
    pub line: Option<u32>,
    /// Character in that line, from 1.
    pub column: Option<u32>,
}

impl Diagnostic {
    pub const fn code(&self) -> DiagnosticCode {
        self.cause.code()
    }
}
