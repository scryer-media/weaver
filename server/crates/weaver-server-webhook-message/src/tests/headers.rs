// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::headers::{MAX_HEADERS, MAX_NAME_BYTES, MAX_VALUE_BYTES};
use crate::{
    HeaderError, HeadersError, ID_HEADER, SIGNATURE_HEADER, TIMESTAMP_HEADER, validate_header,
    validate_headers,
};

#[test]
fn ordinary_headers_are_taken() {
    let longest_name = "n".repeat(MAX_NAME_BYTES);
    let longest_value = "v".repeat(MAX_VALUE_BYTES);
    for (name, value) in [
        ("Authorization", "Bearer abc.def-ghi"),
        ("X-Api-Key", "a\tb c~!"),
        ("Title", ""),
        ("!#$%&'*+-.^_`|~09azAZ", "1"),
        (&longest_name, &longest_value),
    ] {
        assert_eq!(validate_header(name, value), Ok(()), "{name}");
    }
}

#[test]
fn each_fault_in_a_header_is_named() {
    let long_name = "n".repeat(MAX_NAME_BYTES + 1);
    let long_value = "v".repeat(MAX_VALUE_BYTES + 1);
    for (name, value, error) in [
        ("", "x", HeaderError::EmptyName),
        (
            &long_name,
            "x",
            HeaderError::NameTooLong {
                limit: MAX_NAME_BYTES,
            },
        ),
        ("A\r", "x", HeaderError::NameLineBreak),
        ("A\nB", "x", HeaderError::NameLineBreak),
        ("A B", "x", HeaderError::NameNotToken),
        (" A", "x", HeaderError::NameNotToken),
        ("A:", "x", HeaderError::NameNotToken),
        ("\u{e9}", "x", HeaderError::NameNotToken),
        (
            "A",
            &long_value,
            HeaderError::ValueTooLong {
                limit: MAX_VALUE_BYTES,
            },
        ),
        ("A", "x\r\nB: y", HeaderError::ValueLineBreak),
        ("A", "x\n", HeaderError::ValueLineBreak),
        ("A", "x\0", HeaderError::ValueNotVisibleAscii),
        ("A", "x\u{7f}", HeaderError::ValueNotVisibleAscii),
        ("A", "caf\u{e9}", HeaderError::ValueNotVisibleAscii),
    ] {
        assert_eq!(validate_header(name, value), Err(error), "{name:?}");
    }
}

#[test]
fn the_senders_own_headers_are_refused_in_any_case() {
    for name in [
        "Host",
        "content-length",
        "CONTENT-TYPE",
        "Transfer-Encoding",
        "Connection",
        "Upgrade",
        ID_HEADER,
        TIMESTAMP_HEADER,
        SIGNATURE_HEADER,
        "Webhook-Id",
        "WEBHOOK-TIMESTAMP",
        "Webhook-Signature",
    ] {
        assert_eq!(
            validate_header(name, "x"),
            Err(HeaderError::SetBySender),
            "{name}"
        );
    }
}

#[test]
fn a_list_names_the_header_at_fault() {
    assert_eq!(validate_headers([("A", "1"), ("B", "1")]), Ok(()));
    assert_eq!(
        validate_headers([("X-Key", "1"), ("B", "2"), ("x-kEY", "3")]),
        Err(HeadersError {
            index: 2,
            error: HeaderError::Duplicate
        })
    );
    assert_eq!(
        validate_headers([("A", "1"), ("Host", "2")]),
        Err(HeadersError {
            index: 1,
            error: HeaderError::SetBySender
        })
    );
}

#[test]
fn a_list_is_bounded() {
    let names: Vec<String> = (0..=MAX_HEADERS).map(|n| format!("X-{n}")).collect();
    let list = |count| names.iter().take(count).map(|name| (name.as_str(), "v"));
    assert_eq!(validate_headers(list(MAX_HEADERS)), Ok(()));
    assert_eq!(
        validate_headers(list(MAX_HEADERS + 1)),
        Err(HeadersError {
            index: MAX_HEADERS,
            error: HeaderError::TooMany { limit: MAX_HEADERS }
        })
    );
}
