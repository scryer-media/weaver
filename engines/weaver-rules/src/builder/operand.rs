// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Reads the numbers and texts of a form and writes them as Rego literals.

use super::{MAX_OPERAND_BYTES, MAX_SET_ITEMS, Problem};

/// Most digits after the point.
const FRACTION_DIGITS: usize = 6;

/// The numbers a value may be compared with or set to.
#[derive(Clone, Copy)]
pub(super) enum Range {
    Int,
    Uint { max: u64 },
    Float,
}

/// Reads a decimal number and writes it with no needless digit.
pub(super) fn number(typed: &str, range: Range) -> Result<String, Problem> {
    if typed.is_empty() {
        return Err(Problem::Unfinished);
    }
    let (negative, digits) = match typed.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, typed),
    };
    let (whole, fraction) = match digits.split_once('.') {
        Some((_, "")) => return Err(Problem::NotANumber),
        Some((whole, fraction)) => (whole, fraction),
        None => (digits, ""),
    };
    let decimal = |digits: &str| digits.bytes().all(|digit| digit.is_ascii_digit());
    if whole.is_empty() || !decimal(whole) || !decimal(fraction) {
        return Err(Problem::NotANumber);
    }
    let typed_fraction = fraction.len();
    let whole = whole.trim_start_matches('0');
    let fraction = fraction.trim_end_matches('0');
    let negative = negative && !(whole.is_empty() && fraction.is_empty());

    match range {
        Range::Int | Range::Uint { .. } if !fraction.is_empty() => return Err(Problem::NotWhole),
        Range::Uint { .. } if negative => return Err(Problem::Negative),
        Range::Int | Range::Uint { .. } | Range::Float => {}
    }
    // Nothing but a length past `u64` is left to go wrong in a run of digits.
    let size = match whole {
        "" => Some(0),
        digits => digits.parse::<u64>().ok(),
    };
    let most = match range {
        Range::Int if negative => i64::MIN.unsigned_abs(),
        Range::Int => i64::MAX.unsigned_abs(),
        Range::Uint { max } => max,
        Range::Float => u64::MAX,
    };
    let size = size.filter(|size| *size <= most).ok_or(Problem::TooLarge)?;
    if typed_fraction > FRACTION_DIGITS || typed.len() > MAX_OPERAND_BYTES {
        return Err(Problem::TooLong);
    }
    let sign = if negative { "-" } else { "" };
    Ok(if fraction.is_empty() {
        format!("{sign}{size}")
    } else {
        format!("{sign}{size}.{fraction}")
    })
}

/// What one text must be.
#[derive(Clone, Copy)]
pub(super) struct TextRules {
    pub(super) max_len: usize,
    pub(super) choices: &'static [&'static str],
    pub(super) may_be_empty: bool,
}

/// Writes a text as a literal.
pub(super) fn text(text: &str, rules: TextRules) -> Result<String, Problem> {
    let picks = !rules.choices.is_empty();
    if picks && text.is_empty() {
        return Err(Problem::Unfinished);
    }
    if text.len() > rules.max_len.min(MAX_OPERAND_BYTES) {
        return Err(Problem::TooLong);
    }
    if text.is_empty() && !rules.may_be_empty {
        return Err(Problem::Empty);
    }
    if picks && !rules.choices.contains(&text) {
        return Err(Problem::NotAChoice);
    }
    // These end a line or cannot stand in a literal as they are.
    if text.contains(|c: char| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}')) {
        return Err(Problem::Unrepresentable);
    }
    let escaped = text.replace('\\', "\\\\").replace('"', "\\\"");
    Ok(format!("\"{escaped}\""))
}

/// Writes texts as the literals of a set or array, without its brackets.
pub(super) fn texts(
    items: &[String],
    max_items: usize,
    rules: TextRules,
) -> Result<String, Problem> {
    let mut first = if items.is_empty() {
        Some(Problem::Empty)
    } else if items.len() > max_items.min(MAX_SET_ITEMS) {
        Some(Problem::TooMany)
    } else {
        None
    };
    let mut written = String::new();
    for item in items {
        match text(item, rules) {
            Ok(literal) => {
                if !written.is_empty() {
                    written.push_str(", ");
                }
                written.push_str(&literal);
            }
            Err(problem) => first = Some(first.map_or(problem, |first| first.min(problem))),
        }
    }
    match first {
        Some(problem) => Err(problem),
        None => Ok(written),
    }
}
