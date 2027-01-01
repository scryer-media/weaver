// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/// An enum with two stable forms of each variant: the number a stored form
/// carries, and the text an API does.
macro_rules! coded {
    (
        $(#[$about:meta])*
        $name:ident {
            $($(#[$variant_about:meta])* $variant:ident = $number:literal $text:literal,)+
        }
    ) => {
        $(#[$about])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[repr(u8)]
        pub enum $name {
            $($(#[$variant_about])* $variant = $number,)+
        }

        impl $name {
            pub const ALL: &'static [Self] = &[$(Self::$variant,)+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $text,)+
                }
            }

            pub fn parse(text: &str) -> Option<Self> {
                Self::ALL.iter().copied().find(|known| known.as_str() == text)
            }
        }
    };
}

coded! {
    /// The part of the input a condition reads.
    Section {
        Subject = 1 "SUBJECT",
        Facts = 2 "FACTS",
    }
}

coded! {
    /// How the conditions of a form combine.
    Join {
        All = 1 "ALL",
        Any = 2 "ANY",
    }
}

coded! {
    /// What a condition asks of a value. A missing value satisfies none of
    /// them but `HasNoValue`.
    Comparison {
        IsTrue = 1 "IS_TRUE",
        IsFalse = 2 "IS_FALSE",
        Equals = 3 "EQUALS",
        NotEquals = 4 "NOT_EQUALS",
        GreaterThan = 5 "GREATER_THAN",
        GreaterOrEqual = 6 "GREATER_OR_EQUAL",
        LessThan = 7 "LESS_THAN",
        LessOrEqual = 8 "LESS_OR_EQUAL",
        IsOneOf = 9 "IS_ONE_OF",
        IsNotOneOf = 10 "IS_NOT_ONE_OF",
        /// A text has this part, or a list has this item.
        Contains = 11 "CONTAINS",
        NotContains = 12 "NOT_CONTAINS",
        ContainsAny = 13 "CONTAINS_ANY",
        ContainsNone = 14 "CONTAINS_NONE",
        IsEmpty = 15 "IS_EMPTY",
        IsNotEmpty = 16 "IS_NOT_EMPTY",
        HasValue = 17 "HAS_VALUE",
        HasNoValue = 18 "HAS_NO_VALUE",
    }
}

coded! {
    /// What a comparison takes beside the value it looks at.
    OperandKind {
        None = 1 "NONE",
        Number = 2 "NUMBER",
        Text = 3 "TEXT",
        TextSet = 4 "TEXT_SET",
    }
}

coded! {
    /// What is wrong with a row of a form. Of several, the first in this
    /// order is reported.
    Problem {
        /// Nothing is picked or typed yet, or what is picked is not offered.
        Unfinished = 1 "UNFINISHED",
        NotANumber = 2 "NOT_A_NUMBER",
        NotWhole = 3 "NOT_WHOLE",
        Negative = 4 "NEGATIVE",
        TooLarge = 5 "TOO_LARGE",
        TooLong = 6 "TOO_LONG",
        TooMany = 7 "TOO_MANY",
        Empty = 8 "EMPTY",
        NotAChoice = 9 "NOT_A_CHOICE",
        /// A rule cannot hold this text.
        Unrepresentable = 10 "UNREPRESENTABLE",
        Duplicate = 11 "DUPLICATE",
    }
}
