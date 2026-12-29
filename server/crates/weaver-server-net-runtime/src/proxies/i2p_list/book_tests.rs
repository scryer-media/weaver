// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::super::{BUILT_IN, BUILT_IN_BUNDLE, BUILT_IN_RELEASE};
use super::*;
use serde_json::{Value, json};

const B32: &str = "w7tpbzncbcocrqtwwm3nezhnnsw4ozadvi2hmvzdhrqzfxfum7wa";

fn read(book: &Value) -> Result<Vec<BookEntry>, Failure> {
    entries(book.to_string().as_bytes())
}

fn packed(json: &[u8]) -> Vec<u8> {
    zstd::encode_all(json, 3).unwrap()
}

#[test]
fn a_book_is_its_names_packed_or_not() {
    let book = json!({"version": 1, "names": [
        {"name": "b.i2p", "b32": B32}, {"name": "a.i2p", "b32": B32},
    ]});
    let names = read(&book).unwrap();
    assert_eq!(
        names.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
        ["a.i2p", "b.i2p"]
    );
    assert!(names.iter().all(|entry| entry.b32 == B32));
    let json = unpacked(&packed(book.to_string().as_bytes())).unwrap();
    assert_eq!(entries(&json).unwrap(), names);
    assert!(
        read(&json!({"version": 1, "names": []}))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn an_unknown_version_is_told_from_a_damaged_book() {
    let later = json!({"version": 2, "sites": {"a.i2p": B32}});
    assert_eq!(read(&later), Err(Failure::UnknownVersion));
    let entry = json!({"name": "a.i2p", "b32": B32});
    for book in [
        json!([1, []]),
        json!({"names": []}),
        json!({"version": "1", "names": []}),
        json!({"version": 1}),
        json!({"version": 1, "names": [], "more": 1}),
        json!({"version": 1, "names": [["a.i2p", B32]]}),
        json!({"version": 1, "names": [{"name": "a.i2p"}]}),
        json!({"version": 1, "names": [{"name": "A.i2p", "b32": B32}]}),
        json!({"version": 1, "names": [{"name": "a.example", "b32": B32}]}),
        json!({"version": 1, "names": [{"name": "a.i2p", "b32": &B32[1..]}]}),
        json!({"version": 1, "names": [{"name": "a.i2p", "b32": B32.to_uppercase()}]}),
        json!({"version": 1, "names": [{"name": "a.i2p", "b32": "1".repeat(52)}]}),
        json!({"version": 1, "names": [entry, entry]}),
    ] {
        assert_eq!(read(&book), Err(Failure::Malformed), "{book}");
    }
    assert_eq!(entries(b"\xff"), Err(Failure::Malformed));
}

#[test]
fn a_book_past_its_bounds_is_refused() {
    let named = |count: usize| {
        let names: Vec<_> = (0..count)
            .map(|n| json!({"name": format!("site{n}.i2p"), "b32": B32}))
            .collect();
        json!({"version": 1, "names": names})
    };
    assert_eq!(read(&named(MAX_BOOK_NAMES)).unwrap().len(), MAX_BOOK_NAMES);
    assert_eq!(read(&named(MAX_BOOK_NAMES + 1)), Err(Failure::Malformed));
    let mut json = json!({"version": 1, "names": []}).to_string().into_bytes();
    json.resize(MAX_BOOK_BYTES, b' ');
    assert_eq!(entries(&json), Ok(vec![]));
    json.push(b' ');
    assert_eq!(entries(&json), Err(Failure::Malformed));
    // Far more than a book, in a small file: no more than a byte past the
    // bound is ever read of it.
    json.resize(4 * MAX_BOOK_BYTES, b' ');
    let read = unpacked(&packed(&json)).unwrap();
    assert_eq!(read.len(), MAX_BOOK_BYTES + 1);
    assert_eq!(entries(&read), Err(Failure::Malformed));
    assert_eq!(unpacked(b"not zstd"), Err(Failure::Malformed));
}

#[tokio::test]
async fn a_book_is_read_only_once_its_release_is_shown_to_have_signed_it() {
    let read = |release, file: &[u8], bundle: &[u8]| {
        read_book(release, BookForm::Json, file.to_vec(), bundle.to_vec())
    };
    let book = json!({"version": 1, "names": []}).to_string();
    assert_eq!(
        read(BUILT_IN_RELEASE, book.as_bytes(), BUILT_IN_BUNDLE).await,
        Err(Failure::Signature)
    );
    assert_eq!(
        read(BUILT_IN_RELEASE, book.as_bytes(), b"{}").await,
        Err(Failure::Signature)
    );
    // What is signed is read, and a starter list is no book.
    assert_eq!(
        read(BUILT_IN_RELEASE, BUILT_IN.as_bytes(), BUILT_IN_BUNDLE).await,
        Err(Failure::Malformed)
    );
}
