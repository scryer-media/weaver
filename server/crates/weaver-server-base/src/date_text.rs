// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Dates as text: the one place that writes and reads them.
//!
//! What is written here was released: stored text, answers, logs and file
//! names keep their exact bytes, so each form is spelled out and none is a
//! library's default. What is read comes from feeds, trackers, servers and
//! stored rows. A reader takes one form and refuses anything near it: a zone
//! name it does not know is no date, never one in UTC.

use std::fmt::Write as _;
use std::ops::RangeInclusive;

use jiff::civil::{Date, DateTime, Time, Weekday};
use jiff::tz::{Offset, TimeZone};
use jiff::{Timestamp, ZonedDateTime};

/// How much of a second is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fraction {
    /// None of it.
    Seconds,
    Millis,
    Micros,
    Nanos,
    /// As many of three, six or nine digits as it takes, and none for none.
    Shortest,
}

/// How an offset of zero is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UtcMark {
    Z,
    /// `+00:00`.
    Numeric,
}

/// Why a text is no date.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DateTextFault {
    #[error("input is out of range")]
    OutOfRange,
    #[error("no possible date and time matching input")]
    Impossible,
    #[error("input contains invalid characters")]
    Invalid,
    #[error("premature end of input")]
    TooShort,
    #[error("trailing input")]
    TooLong,
}

/// An instant in UTC as RFC 3339.
pub fn rfc3339(at: Timestamp, fraction: Fraction, utc: UtcMark) -> String {
    rfc3339_at_offset(at, Offset::UTC, fraction, utc)
}

/// An instant as RFC 3339, in the local time of its zone.
pub fn rfc3339_zoned(at: &ZonedDateTime, fraction: Fraction, utc: UtcMark) -> String {
    rfc3339_at_offset(at.timestamp(), at.offset(), fraction, utc)
}

fn rfc3339_at_offset(at: Timestamp, offset: Offset, fraction: Fraction, utc: UtcMark) -> String {
    let local = offset.to_datetime(at);
    let nanos = local.subsec_nanosecond();
    let mut text = String::with_capacity(35);
    write_day(&mut text, local.date());
    // Writing to a `String` cannot fail.
    let _ = write!(
        text,
        "T{:02}:{:02}:{:02}",
        local.hour(),
        local.minute(),
        local.second()
    );
    let _ = match fraction {
        Fraction::Seconds => Ok(()),
        Fraction::Shortest if nanos == 0 => Ok(()),
        Fraction::Millis => write!(text, ".{:03}", nanos / 1_000_000),
        Fraction::Shortest if nanos % 1_000_000 == 0 => {
            write!(text, ".{:03}", nanos / 1_000_000)
        }
        Fraction::Micros => write!(text, ".{:06}", nanos / 1_000),
        Fraction::Shortest if nanos % 1_000 == 0 => write!(text, ".{:06}", nanos / 1_000),
        Fraction::Nanos | Fraction::Shortest => write!(text, ".{nanos:09}"),
    };
    if offset.is_zero() && utc == UtcMark::Z {
        text.push('Z');
        return text;
    }
    // To the nearest minute, and never up to a whole day.
    let minutes = ((offset.seconds().abs() + 30) / 60).min(24 * 60 - 1);
    let _ = write!(
        text,
        "{}{:02}:{:02}",
        sign(offset),
        minutes / 60,
        minutes % 60
    );
    text
}

/// An offset as `+HH:MM`, with its seconds where it has any.
pub fn offset_text(offset: Offset) -> String {
    let seconds = offset.seconds().abs();
    let (hours, minutes, rest) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    let sign = sign(offset);
    match rest {
        0 => format!("{sign}{hours:02}:{minutes:02}"),
        _ => format!("{sign}{hours:02}:{minutes:02}:{rest:02}"),
    }
}

fn sign(offset: Offset) -> char {
    if offset.is_negative() { '-' } else { '+' }
}

/// An instant in UTC as RFC 2822 with `+0000`. None for one before year 0,
/// which the form has no text for.
pub fn rfc2822(at: Timestamp) -> Option<String> {
    jiff::fmt::rfc2822::to_string(&at.to_zoned_datetime(TimeZone::UTC)).ok()
}

/// The whole seconds since the epoch at or before an instant. An instant's own
/// count is cut towards the epoch, a second late for a fraction before 1970.
pub fn unix_seconds(at: Timestamp) -> i64 {
    at.as_second() - i64::from(at.subsec_nanosecond() < 0)
}

/// The same in milliseconds.
pub fn unix_millis(at: Timestamp) -> i64 {
    at.as_millisecond() - i64::from(at.subsec_nanosecond() % 1_000_000 < 0)
}

/// A day as `YYYY-MM-DD`.
pub fn day(day: Date) -> String {
    let mut text = String::with_capacity(10);
    write_day(&mut text, day);
    text
}

fn write_day(text: &mut String, day: Date) {
    // Writing to a `String` cannot fail.
    let _ = match day.year() {
        year @ 0.. => write!(text, "{year:04}"),
        year => write!(text, "{year:+05}"),
    };
    let _ = write!(text, "-{:02}-{:02}", day.month(), day.day());
}

/// Reads an instant as RFC 3339: seconds are required, and so is an offset,
/// as `Z` or `+HH:MM`. Digits past nanoseconds are dropped. A leap second
/// reads as the second before it.
pub fn parse_rfc3339(text: &str) -> Result<Timestamp, DateTextFault> {
    // The digits and marks up to the seconds stand at fixed places.
    if text.len() < 19 {
        return Err(DateTextFault::TooShort);
    }
    let mut text = Reader(text);
    let year = text.digits(4, 4)?;
    text.mark('-')?;
    let month = text.digits(2, 2)?;
    text.mark('-')?;
    let day = text.digits(2, 2)?;
    let date = date(year, month, day)?;
    if !matches!(text.next(), Some('T' | 't' | ' ')) {
        return Err(DateTextFault::Invalid);
    }
    let hour = text.digits(2, 2)?;
    text.mark(':')?;
    let minute = text.digits(2, 2)?;
    text.mark(':')?;
    let second = text.digits(2, 2)?;
    let nanos = if text.skip('.') { text.nanos()? } else { 0 };
    let time = time(hour, minute, second, nanos)?;
    let offset = if text.skip('Z') || text.skip('z') {
        0
    } else {
        let sign = text.sign(true)?;
        let hours = text.digits(2, 2)?;
        text.mark(':')?;
        sign * offset_seconds(hours, text.digits(2, 2)?)?
    };
    text.end()?;
    instant(date, time, offset)
}

/// Reads an instant as RFC 2822, with the year forms of RFC 822. Of the zone
/// names it takes those the standard gives an offset, and refuses others.
pub fn parse_rfc2822(text: &str) -> Result<Timestamp, DateTextFault> {
    let mut text = Reader(text);
    text.space();
    let weekday = text.weekday()?;
    text.space();
    let day = text.part(1, 1..=31)?;
    text.some_space()?;
    let month = text.month()?;
    text.some_space()?;
    let before = text.0.len();
    let year = text.digits(2, usize::MAX)?;
    let year = match (before - text.0.len(), year) {
        (2, 0..=49) => year + 2000,
        (2 | 3, _) => year + 1900,
        _ => year,
    };
    text.some_space()?;
    let hour = text.part(2, 0..=23)?;
    text.space();
    text.mark(':')?;
    text.space();
    let minute = text.part(2, 0..=59)?;
    let second = if text.skip_after_space(':') {
        text.part(2, 0..=60)?
    } else {
        0
    };
    text.some_space()?;
    let offset = text.zone()?;
    while text.comment() {}
    text.end()?;
    let date = date(year, month, day)?;
    let time = time(hour, minute, second, 0)?;
    if weekday.is_some_and(|weekday| weekday != date.weekday()) {
        return Err(DateTextFault::Impossible);
    }
    instant(date, time, offset)
}

/// Reads a day as `YYYY-MM-DD`, where a part may be written short or after
/// spaces, and the year with its sign.
pub fn parse_day(text: &str) -> Result<Date, DateTextFault> {
    let mut text = Reader(text);
    text.space();
    let year = match text.sign(false) {
        Ok(sign) => text.digits(1, usize::MAX)? * i64::from(sign),
        Err(_) => text.digits(1, 4)?,
    };
    text.mark('-')?;
    text.space();
    let month = text.part(1, 1..=12)?;
    text.mark('-')?;
    text.space();
    let day = text.part(1, 1..=31)?;
    text.end()?;
    date(year, month, day)
}

fn date(year: i64, month: i64, day: i64) -> Result<Date, DateTextFault> {
    match (i16::try_from(year), i8::try_from(month), i8::try_from(day)) {
        (Ok(year), Ok(month), Ok(day)) => {
            Date::new(year, month, day).map_err(|_| DateTextFault::OutOfRange)
        }
        _ => Err(DateTextFault::OutOfRange),
    }
}

fn time(hour: i64, minute: i64, second: i64, nanos: i32) -> Result<Time, DateTextFault> {
    let second = if second == 60 { 59 } else { second };
    match (
        i8::try_from(hour),
        i8::try_from(minute),
        i8::try_from(second),
    ) {
        (Ok(hour), Ok(minute), Ok(second)) => {
            Time::new(hour, minute, second, nanos).map_err(|_| DateTextFault::OutOfRange)
        }
        _ => Err(DateTextFault::OutOfRange),
    }
}

// The seconds of an offset of less than a day.
fn offset_seconds(hours: i64, minutes: i64) -> Result<i32, DateTextFault> {
    match (i32::try_from(hours), i32::try_from(minutes)) {
        (Ok(hours @ 0..=23), Ok(minutes @ 0..=59)) => Ok(hours * 3600 + minutes * 60),
        _ => Err(DateTextFault::OutOfRange),
    }
}

fn instant(date: Date, time: Time, offset: i32) -> Result<Timestamp, DateTextFault> {
    Offset::from_seconds(offset)
        .and_then(|offset| offset.to_timestamp(DateTime::from_parts(date, time)))
        .map_err(|_| DateTextFault::OutOfRange)
}

// What is left of a text that is read from its start.
struct Reader<'a>(&'a str);

impl Reader<'_> {
    fn next(&mut self) -> Option<char> {
        let mut chars = self.0.chars();
        let next = chars.next();
        self.0 = chars.as_str();
        next
    }

    fn skip(&mut self, mark: char) -> bool {
        match self.0.strip_prefix(mark) {
            Some(rest) => {
                self.0 = rest;
                true
            }
            None => false,
        }
    }

    fn skip_after_space(&mut self, mark: char) -> bool {
        match self.0.trim_start().strip_prefix(mark) {
            Some(rest) => {
                self.0 = rest;
                true
            }
            None => false,
        }
    }

    fn mark(&mut self, mark: char) -> Result<(), DateTextFault> {
        if self.skip(mark) {
            Ok(())
        } else {
            Err(self.fault())
        }
    }

    // What is wrong where something else was due.
    fn fault(&self) -> DateTextFault {
        if self.0.is_empty() {
            DateTextFault::TooShort
        } else {
            DateTextFault::Invalid
        }
    }

    fn space(&mut self) {
        self.0 = self.0.trim_start();
    }

    fn some_space(&mut self) -> Result<(), DateTextFault> {
        let rest = self.0.trim_start();
        if rest.len() == self.0.len() {
            return Err(self.fault());
        }
        self.0 = rest;
        Ok(())
    }

    fn end(&self) -> Result<(), DateTextFault> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(DateTextFault::TooLong)
        }
    }

    // A number of `min` to `max` digits.
    fn digits(&mut self, min: usize, max: usize) -> Result<i64, DateTextFault> {
        if self.0.len() < min {
            return Err(DateTextFault::TooShort);
        }
        let mut number = 0i64;
        let mut read = 0;
        for digit in self.0.bytes().take(max) {
            if !digit.is_ascii_digit() {
                break;
            }
            number = number
                .checked_mul(10)
                .and_then(|number| number.checked_add(i64::from(digit - b'0')))
                .ok_or(DateTextFault::OutOfRange)?;
            read += 1;
        }
        if read < min {
            return Err(DateTextFault::Invalid);
        }
        self.0 = self.0.get(read..).unwrap_or_default();
        Ok(number)
    }

    // A number of `min` to two digits that is within `range`.
    fn part(&mut self, min: usize, range: RangeInclusive<i64>) -> Result<i64, DateTextFault> {
        let number = self.digits(min, 2)?;
        if range.contains(&number) {
            Ok(number)
        } else {
            Err(DateTextFault::OutOfRange)
        }
    }

    // A fraction's digits as nanoseconds: those past the ninth are dropped.
    fn nanos(&mut self) -> Result<i32, DateTextFault> {
        let before = self.0.len();
        let number = self.digits(1, 9)?;
        let short = 9usize.saturating_sub(before - self.0.len());
        self.0 = self
            .0
            .trim_start_matches(|digit: char| digit.is_ascii_digit());
        let nanos = (0..short).fold(number, |number, _| number.saturating_mul(10));
        i32::try_from(nanos).map_err(|_| DateTextFault::OutOfRange)
    }

    // A sign as one or minus one; `dashes` takes U+2212 for a minus too.
    fn sign(&mut self, dashes: bool) -> Result<i32, DateTextFault> {
        if self.skip('+') {
            Ok(1)
        } else if self.skip('-') || (dashes && self.skip('\u{2212}')) {
            Ok(-1)
        } else {
            Err(self.fault())
        }
    }

    // Three letters of any case, left in place.
    fn letters(&self) -> Option<[u8; 3]> {
        let letters = self.0.as_bytes().first_chunk::<3>()?;
        Some(letters.map(|letter| letter.to_ascii_lowercase()))
    }

    // A day's name and its comma, where there is one.
    fn weekday(&mut self) -> Result<Option<Weekday>, DateTextFault> {
        let weekday = match self.letters().as_ref() {
            Some(b"mon") => Weekday::Monday,
            Some(b"tue") => Weekday::Tuesday,
            Some(b"wed") => Weekday::Wednesday,
            Some(b"thu") => Weekday::Thursday,
            Some(b"fri") => Weekday::Friday,
            Some(b"sat") => Weekday::Saturday,
            Some(b"sun") => Weekday::Sunday,
            _ => return Ok(None),
        };
        self.0 = self.0.get(3..).unwrap_or_default();
        if !self.skip(',') {
            return Err(DateTextFault::Invalid);
        }
        Ok(Some(weekday))
    }

    fn month(&mut self) -> Result<i64, DateTextFault> {
        const MONTHS: [&[u8; 3]; 12] = [
            b"jan", b"feb", b"mar", b"apr", b"may", b"jun", b"jul", b"aug", b"sep", b"oct", b"nov",
            b"dec",
        ];
        let letters = self.letters().ok_or(DateTextFault::TooShort)?;
        let month = (1..)
            .zip(MONTHS)
            .find_map(|(number, name)| (*name == letters).then_some(number))
            .ok_or(DateTextFault::Invalid)?;
        self.0 = self.0.get(3..).unwrap_or_default();
        Ok(month)
    }

    // A zone as the seconds it is ahead of UTC.
    fn zone(&mut self) -> Result<i32, DateTextFault> {
        let length = self.0.bytes().take_while(u8::is_ascii_alphabetic).count();
        if length == 0 {
            let sign = self.sign(false)?;
            let hours = self.digits(2, 2)?;
            return Ok(sign * offset_seconds(hours, self.digits(2, 2)?)?);
        }
        let (name, rest) = self.0.split_at_checked(length).unwrap_or((self.0, ""));
        let hours = match name.to_ascii_lowercase().as_bytes() {
            b"gmt" | b"ut" | b"z" => 0,
            b"edt" => -4,
            b"est" | b"cdt" => -5,
            b"cst" | b"mdt" => -6,
            b"mst" | b"pdt" => -7,
            b"pst" => -8,
            // The military letters, which the standard reads as no offset.
            [b'a'..=b'i' | b'k'..=b'y'] => 0,
            _ => return Err(DateTextFault::Invalid),
        };
        self.0 = rest;
        Ok(hours * 3600)
    }

    // Whether a comment, which may hold others, was read.
    fn comment(&mut self) -> bool {
        let Some(inside) = self.0.trim_start().strip_prefix('(') else {
            return false;
        };
        let mut depth = 1usize;
        let mut escaped = false;
        for (at, byte) in inside.bytes().enumerate() {
            match byte {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'(' => depth += 1,
                b')' if depth == 1 => {
                    self.0 = inside.get(at + 1..).unwrap_or_default();
                    return true;
                }
                b')' => depth -= 1,
                _ => {}
            }
        }
        false
    }
}

/// An instant in stored JSON: RFC 3339 in UTC with `Z` and the shortest
/// fraction.
pub mod stored {
    use jiff::Timestamp;
    use serde::{Deserialize, Deserializer, Serializer, de::Error as _};

    use super::{Fraction, UtcMark, parse_rfc3339, rfc3339};

    pub fn serialize<S: Serializer>(at: &Timestamp, to: S) -> Result<S::Ok, S::Error> {
        to.serialize_str(&rfc3339(*at, Fraction::Shortest, UtcMark::Z))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Timestamp, D::Error> {
        let text = std::borrow::Cow::<'de, str>::deserialize(from)?;
        parse_rfc3339(&text).map_err(D::Error::custom)
    }

    /// The same for one that may be null.
    pub mod optional {
        use jiff::Timestamp;
        use serde::{Deserialize, Deserializer, Serializer};

        #[derive(Deserialize)]
        struct Stored(#[serde(with = "super")] Timestamp);

        pub fn serialize<S: Serializer>(at: &Option<Timestamp>, to: S) -> Result<S::Ok, S::Error> {
            match at {
                Some(at) => super::serialize(at, to),
                None => to.serialize_none(),
            }
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(
            from: D,
        ) -> Result<Option<Timestamp>, D::Error> {
            Ok(Option::<Stored>::deserialize(from)?.map(|stored| stored.0))
        }
    }
}

#[cfg(test)]
mod tests;
