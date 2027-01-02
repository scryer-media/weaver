// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Every text here was written, or read, by release 0.18.

use super::*;

type Read = Result<(i64, i32), DateTextFault>;

const fn at(seconds: i64) -> Read {
    Ok((seconds, 0))
}

fn read(found: Result<Timestamp, DateTextFault>) -> Read {
    found.map(|found| (found.as_second(), found.subsec_nanosecond()))
}

const OUT_OF_RANGE: Read = Err(DateTextFault::OutOfRange);
const IMPOSSIBLE: Read = Err(DateTextFault::Impossible);
const INVALID: Read = Err(DateTextFault::Invalid);
const TOO_SHORT: Read = Err(DateTextFault::TooShort);
const TOO_LONG: Read = Err(DateTextFault::TooLong);

// A leap second was read as the second before it, with the second after it as
// its fraction. It is now that second itself, the same whole second.
#[test]
fn rfc_3339_is_read_as_before() {
    let read_before: &[(&str, Read)] = &[
        ("2026-01-02T03:04:05Z", at(1_767_323_045)),
        ("2026-01-02t03:04:05z", at(1_767_323_045)),
        ("2026-01-02 03:04:05Z", at(1_767_323_045)),
        ("2026-01-02T03:04:05+01:30", at(1_767_317_645)),
        ("2026-01-02T03:04:05-07:00", at(1_767_348_245)),
        ("2026-01-02T03:04:05\u{2212}07:00", at(1_767_348_245)),
        ("2026-01-02T03:04:05-00:00", at(1_767_323_045)),
        ("2026-01-02T03:04:05.5Z", Ok((1_767_323_045, 500_000_000))),
        (
            "2026-01-02T03:04:05.123456789Z",
            Ok((1_767_323_045, 123_456_789)),
        ),
        (
            "2026-01-02T03:04:05.1234567899Z",
            Ok((1_767_323_045, 123_456_789)),
        ),
        ("2026-01-02T23:59:60Z", at(1_767_398_399)),
        ("2026-01-02T23:59:60.25Z", Ok((1_767_398_399, 250_000_000))),
        ("0000-01-01T00:00:00Z", at(-62_167_219_200)),
        ("9999-12-30T22:00:00Z", at(253_402_207_200)),
        ("2026-01-02T03:04:05", TOO_SHORT),
        ("2026-01-02T03:04Z", TOO_SHORT),
        ("2026-01-02", TOO_SHORT),
        ("2026-01-02T03:04:05Z[UTC]", TOO_LONG),
        ("2026-01-02T03:04:05+01:00[Europe/Paris]", TOO_LONG),
        ("2026-01-02T03:04:05+0100", INVALID),
        ("2026-01-02T03:04:05+01", TOO_SHORT),
        ("2026-01-02T03:04:05+24:00", OUT_OF_RANGE),
        ("2026-01-02T03:04:05+01:60", OUT_OF_RANGE),
        ("2026-01-02T03:04:05 Z", INVALID),
        ("2026-01-02T03:04:05UTC", INVALID),
        ("2026-01-02T03:04:05,5Z", INVALID),
        ("2026-01-02T03:04:05.Z", INVALID),
        ("2026-01-02_03:04:05Z", INVALID),
        ("2026-1-2T03:04:05Z", TOO_SHORT),
        ("20260102T030405Z", TOO_SHORT),
        ("2026-02-29T03:04:05Z", OUT_OF_RANGE),
        ("2026-13-02T03:04:05Z", OUT_OF_RANGE),
        ("2026-01-02T24:00:00Z", OUT_OF_RANGE),
        ("2026-01-02T03:60:05Z", OUT_OF_RANGE),
        ("2026-01-02T03:04:61Z", OUT_OF_RANGE),
        (" 2026-01-02T03:04:05Z", INVALID),
        ("2026-01-02T03:04:05Z ", TOO_LONG),
        ("+002026-01-02T03:04:05Z", INVALID),
        ("", TOO_SHORT),
        ("soon", TOO_SHORT),
    ];
    for (text, before) in read_before {
        assert_eq!(read(parse_rfc3339(text)), *before, "{text:?}");
    }
}

#[test]
fn a_fraction_before_the_epoch_counts_down() {
    for (text, seconds, millis) in [
        ("1969-12-31T23:59:59.5Z", -1, -500),
        ("1969-12-31T23:59:58.9999Z", -2, -1_001),
        ("1969-12-31T23:59:59Z", -1, -1_000),
        ("1970-01-01T00:00:00.5Z", 0, 500),
    ] {
        let at = parse_rfc3339(text).unwrap();
        assert_eq!((unix_seconds(at), unix_millis(at)), (seconds, millis));
    }
}

#[test]
fn rfc_2822_is_read_as_before() {
    let read_before: &[(&str, Read)] = &[
        ("Fri, 02 Jan 2026 03:04:05 +0000", at(1_767_323_045)),
        ("Fri, 2 Jan 2026 03:04:05 GMT", at(1_767_323_045)),
        ("02 Jan 2026 03:04:05 GMT", at(1_767_323_045)),
        ("fri, 02 jan 2026 03:04:05 gmt", at(1_767_323_045)),
        ("Fri,02 Jan 2026 03:04:05 -0700", at(1_767_348_245)),
        ("02 Jan 2026 03:04 +0000", at(1_767_323_040)),
        ("02 Jan 26 03:04:05 +0000", at(1_767_323_045)),
        ("02 Jan 79 03:04:05 +0000", at(284_094_245)),
        ("02 Jan 112 03:04:05 +0000", at(1_325_473_445)),
        ("02 Jan 2026 03 : 04 : 05 +0000", INVALID),
        ("02 Jan 2026 03:04:05 UT", at(1_767_323_045)),
        ("02 Jan 2026 03:04:05 Z", at(1_767_323_045)),
        ("02 Jan 2026 03:04:05 EST", at(1_767_341_045)),
        ("02 Jan 2026 03:04:05 EDT", at(1_767_337_445)),
        ("02 Jan 2026 03:04:05 CST", at(1_767_344_645)),
        ("02 Jan 2026 03:04:05 CDT", at(1_767_341_045)),
        ("02 Jan 2026 03:04:05 MST", at(1_767_348_245)),
        ("02 Jan 2026 03:04:05 MDT", at(1_767_344_645)),
        ("02 Jan 2026 03:04:05 PST", at(1_767_351_845)),
        ("02 Jan 2026 03:04:05 PDT", at(1_767_348_245)),
        ("02 Jan 2026 03:04:05 A", at(1_767_323_045)),
        (
            "02 Jan 2026 03:04:05 +0000 (a (nested) \\) note)",
            at(1_767_323_045),
        ),
        ("02 Jan 2026 23:59:60 +0000", at(1_767_398_399)),
        ("01 Jan 0000 00:00:00 +0000", at(-62_167_219_200)),
        ("30 Dec 9999 22:00:00 +0000", at(253_402_207_200)),
        ("02 Jan 2026 03:04:05 UTC", INVALID),
        ("02 Jan 2026 03:04:05 CET", INVALID),
        ("02 Jan 2026 03:04:05 BST", INVALID),
        ("02 Jan 2026 03:04:05 J", INVALID),
        ("Thu, 02 Jan 2026 03:04:05 +0000", IMPOSSIBLE),
        ("Friday, 02 Jan 2026 03:04:05 +0000", INVALID),
        ("Fri 02 Jan 2026 03:04:05 +0000", INVALID),
        ("02 January 2026 03:04:05 +0000", INVALID),
        ("02 Jan 2026 3:04:05 +0000", INVALID),
        ("02 Jan 2026 03:04:05", TOO_SHORT),
        ("02 Jan 2026 03:04:05 +00:00", INVALID),
        ("02 Jan 2026 03:04:05 +00", TOO_SHORT),
        ("02 Jan 2026 03:04:05 +2400", OUT_OF_RANGE),
        ("02 Jan 2026 03:04:05 +0060", OUT_OF_RANGE),
        ("02 Jan 2026 03:04:05+0000", INVALID),
        ("02 Jan 2026 03:04:05.5 +0000", INVALID),
        ("02 Jan 2026 03:04:61 +0000", OUT_OF_RANGE),
        ("02 Jan 2026 24:04:05 +0000", OUT_OF_RANGE),
        ("30 Feb 2026 03:04:05 +0000", OUT_OF_RANGE),
        ("02 Jan 2026 03:04:05 +0000 ", TOO_LONG),
        ("02 Jan 2026 03:04:05 +0000 (open", TOO_LONG),
        ("02 Jan 2026 03:04:05 +0000 x", TOO_LONG),
        ("02-Jan-2026 03:04:05 GMT", INVALID),
        ("", TOO_SHORT),
        ("soon", INVALID),
    ];
    for (text, before) in read_before {
        assert_eq!(read(parse_rfc2822(text)), *before, "{text:?}");
    }
}

// An instant is kept to 9999-12-30T22:00Z: one after it is out of range, and
// was not before.
#[test]
fn an_instant_past_the_last_is_out_of_range() {
    for text in ["9999-12-30T22:00:01Z", "9999-12-31T23:59:59Z"] {
        assert_eq!(read(parse_rfc3339(text)), OUT_OF_RANGE, "{text:?}");
    }
    for text in [
        "30 Dec 9999 22:00:01 +0000",
        "31 Dec 9999 23:59:59 +0000",
        "01 Jan 12026 00:00:00 +0000",
    ] {
        assert_eq!(read(parse_rfc2822(text)), OUT_OF_RANGE, "{text:?}");
    }
}

#[test]
fn a_day_is_read_as_before() {
    let read_before: &[(&str, Result<&str, DateTextFault>)] = &[
        ("2026-01-02", Ok("2026-01-02")),
        ("0000-01-01", Ok("0000-01-01")),
        ("9999-12-31", Ok("9999-12-31")),
        ("2026-1-2", Ok("2026-01-02")),
        ("26-01-02", Ok("0026-01-02")),
        (" 2026-01-02", Ok("2026-01-02")),
        ("2026- 1- 2", Ok("2026-01-02")),
        ("+2026-01-02", Ok("2026-01-02")),
        ("-0001-01-02", Ok("-0001-01-02")),
        ("2026-01-02 ", Err(DateTextFault::TooLong)),
        ("2026-02-29", Err(DateTextFault::OutOfRange)),
        ("2024-02-29", Ok("2024-02-29")),
        ("2026-13-01", Err(DateTextFault::OutOfRange)),
        ("2026-00-01", Err(DateTextFault::OutOfRange)),
        ("2026-01-00", Err(DateTextFault::OutOfRange)),
        ("2026-01-021", Err(DateTextFault::TooLong)),
        ("20260102", Err(DateTextFault::Invalid)),
        ("12026-01-02", Err(DateTextFault::Invalid)),
        ("2026/01/02", Err(DateTextFault::Invalid)),
        ("2026-01", Err(DateTextFault::TooShort)),
        ("2026-01 -02", Err(DateTextFault::Invalid)),
        ("", Err(DateTextFault::TooShort)),
        ("today", Err(DateTextFault::Invalid)),
    ];
    for (text, before) in read_before {
        assert_eq!(
            parse_day(text).map(day).as_deref().map_err(|fault| *fault),
            *before,
            "{text:?}"
        );
    }
}

struct Written {
    at: (i64, i32),
    numeric: &'static str,
    shortest: &'static str,
    seconds: &'static str,
    millis: &'static str,
    micros: &'static str,
    nanos: &'static str,
    rfc2822: Option<&'static str>,
    day: &'static str,
}

const WRITTEN: &[Written] = &[
    Written {
        at: (1_767_323_045, 0),
        numeric: "2026-01-02T03:04:05+00:00",
        shortest: "2026-01-02T03:04:05Z",
        seconds: "2026-01-02T03:04:05Z",
        millis: "2026-01-02T03:04:05.000Z",
        micros: "2026-01-02T03:04:05.000000Z",
        nanos: "2026-01-02T03:04:05.000000000Z",
        rfc2822: Some("Fri, 2 Jan 2026 03:04:05 +0000"),
        day: "2026-01-02",
    },
    Written {
        at: (1_767_323_045, 120_000_000),
        numeric: "2026-01-02T03:04:05.120+00:00",
        shortest: "2026-01-02T03:04:05.120Z",
        seconds: "2026-01-02T03:04:05Z",
        millis: "2026-01-02T03:04:05.120Z",
        micros: "2026-01-02T03:04:05.120000Z",
        nanos: "2026-01-02T03:04:05.120000000Z",
        rfc2822: Some("Fri, 2 Jan 2026 03:04:05 +0000"),
        day: "2026-01-02",
    },
    Written {
        at: (1_767_323_045, 123_456_000),
        numeric: "2026-01-02T03:04:05.123456+00:00",
        shortest: "2026-01-02T03:04:05.123456Z",
        seconds: "2026-01-02T03:04:05Z",
        millis: "2026-01-02T03:04:05.123Z",
        micros: "2026-01-02T03:04:05.123456Z",
        nanos: "2026-01-02T03:04:05.123456000Z",
        rfc2822: Some("Fri, 2 Jan 2026 03:04:05 +0000"),
        day: "2026-01-02",
    },
    Written {
        at: (1_767_323_045, 123_456_789),
        numeric: "2026-01-02T03:04:05.123456789+00:00",
        shortest: "2026-01-02T03:04:05.123456789Z",
        seconds: "2026-01-02T03:04:05Z",
        millis: "2026-01-02T03:04:05.123Z",
        micros: "2026-01-02T03:04:05.123456Z",
        nanos: "2026-01-02T03:04:05.123456789Z",
        rfc2822: Some("Fri, 2 Jan 2026 03:04:05 +0000"),
        day: "2026-01-02",
    },
    Written {
        at: (1_767_323_045, 1),
        numeric: "2026-01-02T03:04:05.000000001+00:00",
        shortest: "2026-01-02T03:04:05.000000001Z",
        seconds: "2026-01-02T03:04:05Z",
        millis: "2026-01-02T03:04:05.000Z",
        micros: "2026-01-02T03:04:05.000000Z",
        nanos: "2026-01-02T03:04:05.000000001Z",
        rfc2822: Some("Fri, 2 Jan 2026 03:04:05 +0000"),
        day: "2026-01-02",
    },
    Written {
        at: (0, 0),
        numeric: "1970-01-01T00:00:00+00:00",
        shortest: "1970-01-01T00:00:00Z",
        seconds: "1970-01-01T00:00:00Z",
        millis: "1970-01-01T00:00:00.000Z",
        micros: "1970-01-01T00:00:00.000000Z",
        nanos: "1970-01-01T00:00:00.000000000Z",
        rfc2822: Some("Thu, 1 Jan 1970 00:00:00 +0000"),
        day: "1970-01-01",
    },
    Written {
        at: (-62_167_219_200, 0),
        numeric: "0000-01-01T00:00:00+00:00",
        shortest: "0000-01-01T00:00:00Z",
        seconds: "0000-01-01T00:00:00Z",
        millis: "0000-01-01T00:00:00.000Z",
        micros: "0000-01-01T00:00:00.000000Z",
        nanos: "0000-01-01T00:00:00.000000000Z",
        rfc2822: Some("Sat, 1 Jan 0000 00:00:00 +0000"),
        day: "0000-01-01",
    },
    Written {
        at: (-62_167_219_201, 0),
        numeric: "-0001-12-31T23:59:59+00:00",
        shortest: "-0001-12-31T23:59:59Z",
        seconds: "-0001-12-31T23:59:59Z",
        millis: "-0001-12-31T23:59:59.000Z",
        micros: "-0001-12-31T23:59:59.000000Z",
        nanos: "-0001-12-31T23:59:59.000000000Z",
        rfc2822: None,
        day: "-0001-12-31",
    },
    Written {
        at: (253_402_207_200, 0),
        numeric: "9999-12-30T22:00:00+00:00",
        shortest: "9999-12-30T22:00:00Z",
        seconds: "9999-12-30T22:00:00Z",
        millis: "9999-12-30T22:00:00.000Z",
        micros: "9999-12-30T22:00:00.000000Z",
        nanos: "9999-12-30T22:00:00.000000000Z",
        rfc2822: Some("Thu, 30 Dec 9999 22:00:00 +0000"),
        day: "9999-12-30",
    },
];

#[test]
fn an_instant_is_written_as_before() {
    for written in WRITTEN {
        let at = Timestamp::new(written.at.0, written.at.1).unwrap();
        let z = |fraction| rfc3339(at, fraction, UtcMark::Z);
        assert_eq!(
            rfc3339(at, Fraction::Shortest, UtcMark::Numeric),
            written.numeric
        );
        assert_eq!(z(Fraction::Shortest), written.shortest);
        assert_eq!(z(Fraction::Seconds), written.seconds);
        assert_eq!(z(Fraction::Millis), written.millis);
        assert_eq!(z(Fraction::Micros), written.micros);
        assert_eq!(z(Fraction::Nanos), written.nanos);
        assert_eq!(rfc2822(at).as_deref(), written.rfc2822);
        assert_eq!(day(Offset::UTC.to_datetime(at).date()), written.day);
    }
}

#[test]
fn a_local_time_is_written_as_before() {
    // The offset, as text, and an instant with microseconds and milliseconds.
    let before: &[(i32, &str, &str, &str, &str)] = &[
        (
            0,
            "+00:00",
            "2026-01-02T03:04:05.123456Z",
            "2026-01-02T03:04:05.123+00:00",
            "2026-01-02T03:04:05.123Z",
        ),
        (
            -25_200,
            "-07:00",
            "2026-01-01T20:04:05.123456-07:00",
            "2026-01-01T20:04:05.123-07:00",
            "2026-01-01T20:04:05.123-07:00",
        ),
        (
            19_800,
            "+05:30",
            "2026-01-02T08:34:05.123456+05:30",
            "2026-01-02T08:34:05.123+05:30",
            "2026-01-02T08:34:05.123+05:30",
        ),
        (
            -37_886,
            "-10:31:26",
            "2026-01-01T16:32:39.123456-10:31",
            "2026-01-01T16:32:39.123-10:31",
            "2026-01-01T16:32:39.123-10:31",
        ),
        (
            3_599,
            "+00:59:59",
            "2026-01-02T04:04:04.123456+01:00",
            "2026-01-02T04:04:04.123+01:00",
            "2026-01-02T04:04:04.123+01:00",
        ),
        (
            86_399,
            "+23:59:59",
            "2026-01-03T03:04:04.123456+23:59",
            "2026-01-03T03:04:04.123+23:59",
            "2026-01-03T03:04:04.123+23:59",
        ),
    ];
    let at = Timestamp::new(1_767_323_045, 123_456_789).unwrap();
    for (offset, text, micros, millis_numeric, millis) in before {
        let offset = Offset::from_seconds(*offset).unwrap();
        let local = at.to_zoned_datetime(offset.to_time_zone());
        assert_eq!(offset_text(offset), *text);
        assert_eq!(rfc3339_zoned(&local, Fraction::Micros, UtcMark::Z), *micros);
        assert_eq!(
            rfc3339_zoned(&local, Fraction::Millis, UtcMark::Numeric),
            *millis_numeric
        );
        assert_eq!(rfc3339_zoned(&local, Fraction::Millis, UtcMark::Z), *millis);
    }
}

#[test]
fn a_stored_instant_keeps_its_text() {
    #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Row {
        #[serde(with = "stored")]
        at: Timestamp,
        #[serde(default, with = "stored::optional")]
        then: Option<Timestamp>,
    }
    for written in WRITTEN.iter().filter(|written| written.rfc2822.is_some()) {
        let at = Timestamp::new(written.at.0, written.at.1).unwrap();
        for (then, text) in [
            (Some(at), format!("\"{}\"", written.shortest)),
            (None, "null".to_owned()),
        ] {
            let row = Row { at, then };
            let before = format!("{{\"at\":\"{}\",\"then\":{text}}}", written.shortest);
            assert_eq!(weaver_json::to_string(&row).unwrap(), before);
            assert_eq!(weaver_json::from_str::<Row>(&before).unwrap(), row);
        }
    }
    let absent = weaver_json::from_str::<Row>("{\"at\":\"2026-01-02T03:04:05Z\"}").unwrap();
    assert_eq!(absent.then, None);
    assert!(weaver_json::from_str::<Row>("{\"at\":\"soon\"}").is_err());
}
