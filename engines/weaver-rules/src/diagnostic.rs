// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/// Why a rule was refused.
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

/// One reason a rule was refused, and where.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    pub code: DiagnosticCode,
    /// Line in the stored source, from 1.
    pub line: Option<u32>,
    /// Character in that line, from 1.
    pub column: Option<u32>,
    /// For display only. Decide on `code`.
    pub text: String,
}
