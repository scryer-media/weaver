// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

fn pair(key: &str, value: &str) -> (String, String) {
    (key.to_string(), value.to_string())
}

fn entry(name: &str, full_name: &str) -> FullFileName {
    FullFileName {
        name: name.to_string(),
        full_name: full_name.to_string(),
    }
}

// What the rows of `list` read back as.
fn round_trip(list: &[(String, String)]) -> Vec<(String, String)> {
    let (rows, entries) = stored_rows(list);
    StoredAttributes {
        rows: rows
            .into_iter()
            .map(|(position, key, value)| (position, key.to_string(), value.to_string()))
            .collect(),
        names: entries
            .into_iter()
            .enumerate()
            .map(|(position, entry)| (position as i64 * 3, entry))
            .collect(),
    }
    .list()
}

// The record comes back at its index, between, before or after the other
// pairs, and every other pair keeps its place, duplicates included.
#[test]
fn a_list_reads_back_as_it_was_held() {
    let record =
        serde_json::to_string(&[entry("a.mkv", "A long name.mkv"), entry("b.nfo", "B.nfo")])
            .unwrap();
    for at in 0..=3 {
        let mut list = vec![pair("drone", "1"), pair("Drone", "2"), pair("drone", "1")];
        list.insert(at, pair(FULL_FILE_NAMES_METADATA_KEY, &record));
        let (rows, entries) = stored_rows(&list);
        assert_eq!(rows.len(), 3);
        assert_eq!(entries.len(), 2);
        assert_eq!(round_trip(&list), list, "record at {at}");
    }
    assert_eq!(round_trip(&[]), Vec::<(String, String)>::new());
}

// A value under the record's key that is not the record as written is an
// ordinary row, so it too reads back byte for byte.
#[test]
fn a_value_that_is_not_the_record_is_an_ordinary_row() {
    for value in ["not json", "[]", "[ {\"name\":\"a\",\"full_name\":\"b\"} ]"] {
        let list = vec![pair("x", "1"), pair(FULL_FILE_NAMES_METADATA_KEY, value)];
        let (rows, entries) = stored_rows(&list);
        assert_eq!(rows.len(), 2, "{value}");
        assert!(entries.is_empty());
        assert_eq!(round_trip(&list), list);
    }
}
