// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use regorus::Value;

/// What a field or a known fact holds.
#[derive(Debug, Clone, PartialEq)]
pub enum Scalar {
    Bool(bool),
    Int(i64),
    Uint(u64),
    /// A finite number.
    Float(f64),
    Text(Arc<str>),
    TextList(Arc<[Arc<str>]>),
}

/// The type of a [`Scalar`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarKind {
    Bool,
    Int,
    Uint,
    Float,
    Text,
    TextList,
}

impl Scalar {
    pub fn kind(&self) -> ScalarKind {
        match self {
            Self::Bool(_) => ScalarKind::Bool,
            Self::Int(_) => ScalarKind::Int,
            Self::Uint(_) => ScalarKind::Uint,
            Self::Float(_) => ScalarKind::Float,
            Self::Text(_) => ScalarKind::Text,
            Self::TextList(_) => ScalarKind::TextList,
        }
    }

    /// The bytes this value counts toward [`crate::Limits::input_bytes`].
    pub fn size(&self) -> usize {
        match self {
            Self::Bool(_) => 1,
            Self::Int(_) | Self::Uint(_) | Self::Float(_) => 8,
            Self::Text(text) => text.len(),
            Self::TextList(items) => items.iter().map(|item| item.len() + 1).sum(),
        }
    }

    pub(crate) fn to_rego(&self) -> Value {
        match self {
            Self::Bool(value) => Value::from(*value),
            Self::Int(value) => Value::from(*value),
            Self::Uint(value) => Value::from(*value),
            Self::Float(value) => Value::from(*value),
            Self::Text(text) => Value::String(Arc::clone(text)),
            Self::TextList(items) => Value::from(
                items
                    .iter()
                    .map(|item| Value::String(Arc::clone(item)))
                    .collect::<Vec<_>>(),
            ),
        }
    }
}
