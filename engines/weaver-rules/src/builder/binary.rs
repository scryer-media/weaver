// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The stored form of a [`Model`]: a version, then each part in order. A
//! number is little-endian; a text and a list follow their own length.

use super::{Comparison, Condition, Entry, Join, MAX_MODEL_BYTES, Model, Output, Section};
use crate::family::{Family, Name};

const VERSION: u8 = 2;

/// Bytes in a length.
const LENGTH: usize = 2;
/// The least a condition can take: three codes and two lengths.
const LEAST_CONDITION: usize = 3 + 2 * LENGTH;
/// The least an output can take: a code and two lengths.
const LEAST_OUTPUT: usize = 1 + 2 * LENGTH;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EncodeError {
    #[error("the form is over {MAX_MODEL_BYTES} bytes")]
    TooLarge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    #[error("the stored form has an unknown version")]
    UnknownVersion,
    #[error("the stored form ends too early")]
    Truncated,
    #[error("the stored form is over {MAX_MODEL_BYTES} bytes")]
    TooLarge,
    #[error("the stored form has an unknown code")]
    UnknownCode { what: Coded },
    #[error("the stored form has a text that is not UTF-8")]
    NotText,
    #[error("the stored form goes on after its end")]
    Trailing,
}

/// What a code in the stored form stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coded {
    Join,
    Section,
    Field,
    Fact,
    Comparison,
    Head,
}

impl EncodeError {
    pub const ALL: [Self; 1] = [Self::TooLarge];
}

impl DecodeError {
    pub const ALL: [Self; 11] = [
        Self::UnknownVersion,
        Self::Truncated,
        Self::TooLarge,
        Self::UnknownCode { what: Coded::Join },
        Self::UnknownCode {
            what: Coded::Section,
        },
        Self::UnknownCode { what: Coded::Field },
        Self::UnknownCode { what: Coded::Fact },
        Self::UnknownCode {
            what: Coded::Comparison,
        },
        Self::UnknownCode { what: Coded::Head },
        Self::NotText,
        Self::Trailing,
    ];
}

impl Coded {
    pub const ALL: [Self; 6] = [
        Self::Join,
        Self::Section,
        Self::Field,
        Self::Fact,
        Self::Comparison,
        Self::Head,
    ];
}

pub fn encode<F: Family>(model: &Model<F>) -> Result<Vec<u8>, EncodeError> {
    let mut out = Writer(vec![VERSION, model.join as u8]);
    out.length(model.conditions.len())?;
    for condition in &model.conditions {
        let entry = match condition.entry {
            Entry::Field(field) => field.code(),
            Entry::Fact(fact) => fact.code(),
        };
        out.put(&[
            condition.entry.section() as u8,
            entry,
            condition.comparison as u8,
        ])?;
        out.text(&condition.value)?;
        out.texts(&condition.values)?;
    }
    out.length(model.outputs.len())?;
    for output in &model.outputs {
        out.put(&[output.head.code()])?;
        out.text(&output.value)?;
        out.texts(&output.values)?;
    }
    Ok(out.0)
}

struct Writer(Vec<u8>);

impl Writer {
    fn put(&mut self, bytes: &[u8]) -> Result<(), EncodeError> {
        if self.0.len() + bytes.len() > MAX_MODEL_BYTES {
            return Err(EncodeError::TooLarge);
        }
        self.0.extend_from_slice(bytes);
        Ok(())
    }

    fn length(&mut self, length: usize) -> Result<(), EncodeError> {
        let length = u16::try_from(length).map_err(|_| EncodeError::TooLarge)?;
        self.put(&length.to_le_bytes())
    }

    fn text(&mut self, text: &str) -> Result<(), EncodeError> {
        self.length(text.len())?;
        self.put(text.as_bytes())
    }

    fn texts(&mut self, texts: &[String]) -> Result<(), EncodeError> {
        self.length(texts.len())?;
        texts.iter().try_for_each(|text| self.text(text))
    }
}

/// Reads what [`encode`] wrote. Any bytes at all give a form or an error.
pub fn decode<F: Family>(bytes: &[u8]) -> Result<Model<F>, DecodeError> {
    if bytes.len() > MAX_MODEL_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let mut from = Reader(bytes);
    if from.byte()? != VERSION {
        return Err(DecodeError::UnknownVersion);
    }
    let model = Model {
        join: from.code(Coded::Join, Join::ALL, |known| known as u8)?,
        conditions: from.list(LEAST_CONDITION, |from| {
            Ok(Condition {
                entry: match from.code(Coded::Section, Section::ALL, |known| known as u8)? {
                    Section::Subject => Entry::Field(from.name(Coded::Field)?),
                    Section::Facts => Entry::Fact(from.name(Coded::Fact)?),
                },
                comparison: from.code(Coded::Comparison, Comparison::ALL, |known| known as u8)?,
                value: from.text()?,
                values: from.list(LENGTH, Reader::text)?,
            })
        })?,
        outputs: from.list(LEAST_OUTPUT, |from| {
            Ok(Output {
                head: from.name(Coded::Head)?,
                value: from.text()?,
                values: from.list(LENGTH, Reader::text)?,
            })
        })?,
    };
    if from.0.is_empty() {
        Ok(model)
    } else {
        Err(DecodeError::Trailing)
    }
}

/// The bytes not read yet.
struct Reader<'b>(&'b [u8]);

impl<'b> Reader<'b> {
    fn take(&mut self, length: usize) -> Result<&'b [u8], DecodeError> {
        let (taken, rest) = self
            .0
            .split_at_checked(length)
            .ok_or(DecodeError::Truncated)?;
        self.0 = rest;
        Ok(taken)
    }

    fn byte(&mut self) -> Result<u8, DecodeError> {
        let (byte, rest) = self.0.split_first().ok_or(DecodeError::Truncated)?;
        self.0 = rest;
        Ok(*byte)
    }

    fn length(&mut self) -> Result<usize, DecodeError> {
        Ok(usize::from(u16::from_le_bytes([
            self.byte()?,
            self.byte()?,
        ])))
    }

    fn text(&mut self) -> Result<String, DecodeError> {
        let length = self.length()?;
        let text = str::from_utf8(self.take(length)?).map_err(|_| DecodeError::NotText)?;
        Ok(text.to_owned())
    }

    /// Reads a list whose items take at least `least` bytes each.
    fn list<T>(
        &mut self,
        least: usize,
        mut item: impl FnMut(&mut Self) -> Result<T, DecodeError>,
    ) -> Result<Vec<T>, DecodeError> {
        let length = self.length()?;
        if length * least > self.0.len() {
            return Err(DecodeError::Truncated);
        }
        (0..length).map(|_| item(self)).collect()
    }

    fn name<N: Name>(&mut self, what: Coded) -> Result<N, DecodeError> {
        N::from_code(self.byte()?).ok_or(DecodeError::UnknownCode { what })
    }

    fn code<T: Copy>(
        &mut self,
        what: Coded,
        known: &[T],
        number: impl Fn(T) -> u8,
    ) -> Result<T, DecodeError> {
        let byte = self.byte()?;
        known
            .iter()
            .copied()
            .find(|known| number(*known) == byte)
            .ok_or(DecodeError::UnknownCode { what })
    }
}
