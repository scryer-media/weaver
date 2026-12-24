// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt;
use std::io;

use sonic_rs::error::Category;

use crate::read::MAX_DEPTH;

/// What went wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// The text is not JSON.
    Syntax,
    /// The text stops before its value does.
    UnexpectedEnd,
    /// The text is JSON, of a shape the type does not take.
    Shape,
    /// Arrays and objects nest deeper than [`MAX_DEPTH`](crate::MAX_DEPTH).
    TooDeep,
    /// The value has no JSON form, as a map whose keys are lists has none.
    Unwritable,
    /// The writer refused the output.
    Io,
}

/// Why JSON could not be read or written. Neither its text nor its `Debug`
/// form carries anything of the JSON itself.
#[derive(Debug)]
pub struct JsonError {
    kind: ErrorKind,
    // Counted from 1. None for a value that was never text.
    position: Option<(usize, usize)>,
    io: Option<io::Error>,
}

impl JsonError {
    pub(crate) fn new(kind: ErrorKind) -> Self {
        Self {
            kind,
            position: None,
            io: None,
        }
    }

    pub(crate) fn io(error: io::Error) -> Self {
        Self {
            io: Some(error),
            ..Self::new(ErrorKind::Io)
        }
    }

    pub(crate) fn reading(error: &sonic_rs::Error, too_deep: bool) -> Self {
        let kind = if too_deep {
            ErrorKind::TooDeep
        } else {
            match error.classify() {
                Category::Eof => ErrorKind::UnexpectedEnd,
                Category::TypeUnmatched | Category::NotFound => ErrorKind::Shape,
                Category::Io => ErrorKind::Io,
                _ => ErrorKind::Syntax,
            }
        };
        Self {
            position: Some((error.line(), error.column())),
            ..Self::new(kind)
        }
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// The line the text went wrong on, from 1.
    pub fn line(&self) -> Option<usize> {
        self.position.map(|(line, _)| line)
    }

    /// The column of [`JsonError::line`] it went wrong at.
    pub fn column(&self) -> Option<usize> {
        self.position.map(|(_, column)| column)
    }
}

impl fmt::Display for JsonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            ErrorKind::Syntax => f.write_str("not valid JSON")?,
            ErrorKind::UnexpectedEnd => f.write_str("the JSON ends early")?,
            ErrorKind::Shape => f.write_str("the JSON is not of the expected shape")?,
            ErrorKind::TooDeep => write!(f, "the JSON nests deeper than {MAX_DEPTH} levels")?,
            ErrorKind::Unwritable => f.write_str("the value cannot be written as JSON")?,
            ErrorKind::Io => match &self.io {
                Some(error) => write!(f, "the JSON could not be written: {error}")?,
                None => f.write_str("the JSON could not be written")?,
            },
        }
        if let Some((line, column)) = self.position {
            write!(f, " at line {line} column {column}")?;
        }
        Ok(())
    }
}

impl std::error::Error for JsonError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.io.as_ref().map(|error| error as _)
    }
}

impl From<JsonError> for io::Error {
    fn from(error: JsonError) -> Self {
        let kind = match error.kind {
            ErrorKind::UnexpectedEnd => io::ErrorKind::UnexpectedEof,
            ErrorKind::Io => {
                return match error.io {
                    Some(error) => error,
                    None => io::ErrorKind::Other.into(),
                };
            }
            ErrorKind::Syntax | ErrorKind::Shape | ErrorKind::TooDeep | ErrorKind::Unwritable => {
                io::ErrorKind::InvalidData
            }
        };
        Self::new(kind, error)
    }
}

// The sentence a type raises may quote the value it refused, so it goes no
// further than this.
impl serde::de::Error for JsonError {
    fn custom<T: fmt::Display>(_: T) -> Self {
        Self::new(ErrorKind::Shape)
    }
}

impl serde::ser::Error for JsonError {
    fn custom<T: fmt::Display>(_: T) -> Self {
        Self::new(ErrorKind::Unwritable)
    }
}
