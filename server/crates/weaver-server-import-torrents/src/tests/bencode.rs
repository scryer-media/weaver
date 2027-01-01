// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::MAX_DEPTH;
use crate::bencode::{Fault, NotADictionary, Value, decode};

fn fault(input: &[u8]) -> Option<Fault> {
    decode(input, 1000).err()
}

#[test]
fn reads_every_kind_and_leaves_what_follows() {
    let Ok(Value::Dict(root)) = decode(b"d1:ai-7e1:bl2:hii3ee1:cd1:x0:eeleftover", 100) else {
        panic!("a dictionary");
    };
    assert_eq!(root.raw(), b"d1:ai-7e1:bl2:hii3ee1:cd1:x0:ee");
    assert!(matches!(root.get(b"a"), Some(Value::Int(-7))));
    let Some(Value::List(list)) = root.get(b"b") else {
        panic!("a list");
    };
    let mut items = list.iter();
    assert!(matches!(items.next(), Some(Value::Bytes(b"hi"))));
    assert!(matches!(items.next(), Some(Value::Int(3))));
    assert!(items.next().is_none());
    let Some(Value::Dict(inner)) = root.get(b"c") else {
        panic!("a dictionary");
    };
    assert_eq!(inner.raw(), b"d1:x0:e");
    assert!(root.get(b"d").is_none());
}

#[test]
fn the_first_of_a_repeated_key_is_read() {
    let Ok(Value::Dict(root)) = decode(b"d1:ai1e1:ai2ee", 100) else {
        panic!("a dictionary");
    };
    assert!(matches!(root.get(b"a"), Some(Value::Int(1))));
}

#[test]
fn refuses_what_is_not_bencode() {
    let malformed: [&[u8]; 20] = [
        b"",
        b"x",
        b"e",
        b"i",
        b"ie",
        b"i-e",
        b"i+1e",
        b"i1",
        b"i9223372036854775808e",
        b"5:four",
        b"5",
        b":",
        b"99999999999999999999999999:a",
        b"18446744073709551615:a",
        b"l",
        b"d1:a",
        b"d1:ae",
        b"di1ei2ee",
        b"dle1:ae",
        b"l1:ai1e",
    ];
    for input in malformed {
        assert_eq!(
            fault(input),
            Some(Fault::Malformed),
            "{}",
            String::from_utf8_lossy(input)
        );
    }
}

#[test]
fn reads_the_whole_range_of_an_integer() {
    for number in [i64::MIN, -1, 0, i64::MAX] {
        let input = format!("i{number}e");
        assert!(matches!(decode(input.as_bytes(), 1), Ok(Value::Int(read)) if read == number));
    }
}

#[test]
fn nests_to_the_bound_and_no_deeper() {
    let nested = |depth: usize| [b"l".repeat(depth), b"e".repeat(depth)].concat();
    assert_eq!(fault(&nested(MAX_DEPTH)), None);
    assert_eq!(fault(&nested(MAX_DEPTH + 1)), Some(Fault::TooDeep));
    assert_eq!(fault(&b"d1:a".repeat(MAX_DEPTH + 1)), Some(Fault::TooDeep));
}

#[test]
fn counts_the_end_of_a_container_as_a_token() {
    assert!(decode(b"li1ei2ee", 4).is_ok());
    assert_eq!(decode(b"li1ei2ee", 3).err(), Some(Fault::TooManyTokens));
}

#[test]
fn walks_the_leaves_of_a_tree_in_order() {
    let Ok(Value::Dict(root)) = decode(b"d1:ad0:i1ee1:bd1:cd0:i2ee1:ddeee", 100) else {
        panic!("a dictionary");
    };
    let leaves: Vec<_> = root
        .leaves()
        .map(|leaf| leaf.ok().and_then(Value::int))
        .collect();
    assert_eq!(leaves, [Some(1), Some(2)]);
    let Ok(Value::Dict(root)) = decode(b"d1:ai1e1:bd0:i2eee", 100) else {
        panic!("a dictionary");
    };
    let mut leaves = root.leaves();
    assert!(matches!(leaves.next(), Some(Err(NotADictionary))));
    assert!(leaves.next().is_none());
}
