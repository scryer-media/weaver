// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What the module accepts, reads and writes is held to `serde_json` with
//! the features Weaver's shipped build turns on, for each pair of a reader
//! and a writer.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io;
use std::marker::PhantomData;

use serde::de::{DeserializeOwned, IgnoredAny};
use serde::{Deserialize, Serialize};

use crate::backend::{Layout, Portable, ReadJson, Vector, WriteJson};
use crate::{ErrorKind, JsonError, MAX_DEPTH, Map, Value, from_value, json, to_value};

trait Backend: ReadJson + WriteJson {}

// Reads with one and writes with the other.
struct Pair<R, W>(PhantomData<(R, W)>);

impl<R: ReadJson, W: WriteJson> Backend for Pair<R, W> {}

impl<R: ReadJson, W> ReadJson for Pair<R, W> {
    fn from_str<'a, T: Deserialize<'a>>(text: &'a str) -> Result<T, JsonError> {
        R::from_str(text)
    }

    fn from_slice<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, JsonError> {
        R::from_slice(bytes)
    }
}

impl<R, W: WriteJson> WriteJson for Pair<R, W> {
    fn extend<T: Serialize + ?Sized>(
        out: &mut Vec<u8>,
        value: &T,
        layout: Layout,
    ) -> Result<(), JsonError> {
        W::extend(out, value, layout)
    }

    fn to_vec<T: Serialize + ?Sized>(value: &T, layout: Layout) -> Result<Vec<u8>, JsonError> {
        W::to_vec(value, layout)
    }

    fn to_string<T: Serialize + ?Sized>(value: &T, layout: Layout) -> Result<String, JsonError> {
        W::to_string(value, layout)
    }

    fn to_writer<O: io::Write, T: Serialize + ?Sized>(
        writer: O,
        value: &T,
        layout: Layout,
    ) -> Result<(), JsonError> {
        W::to_writer(writer, value, layout)
    }
}

macro_rules! on_each_backend {
    ($($case:ident),* $(,)?) => {
        on_each_backend!(@pair vector, Vector, Vector, $($case),*);
        on_each_backend!(@pair vector_to_portable, Vector, Portable, $($case),*);
        on_each_backend!(@pair portable_to_vector, Portable, Vector, $($case),*);
        on_each_backend!(@pair portable, Portable, Portable, $($case),*);
    };
    (@pair $name:ident, $reads:ident, $writes:ident, $($case:ident),*) => {
        mod $name {
            $(
                #[test]
                fn $case() {
                    super::$case::<super::Pair<super::$reads, super::$writes>>();
                }
            )*
        }
    };
}

on_each_backend!(
    a_value_reads_and_writes_as_before,
    skipped_text_is_accepted_as_before,
    types_write_as_before,
    types_read_as_before,
    a_value_in_memory_reads_as_its_text_does,
    bytes_that_are_not_utf8_are_refused_where_they_are_read,
    an_error_says_where_and_never_what,
    nesting_stops_at_the_bound_inside_a_two_mebibyte_stack,
    an_object_keeps_the_order_it_was_built_in,
    json_in_place_is_what_it_reads_as,
    every_character_is_escaped_as_before,
    a_long_string_takes_its_own_length,
    a_writer_gets_its_own_error_back,
    appended_text_follows_what_was_there,
    a_failed_append_leaves_the_buffer_as_it_was,
);

fn to_string<B: Backend, T: Serialize + ?Sized>(value: &T) -> Result<String, JsonError> {
    B::to_vec(value, Layout::Compact).map(|bytes| String::from_utf8(bytes).unwrap())
}

const TEXTS: &[&str] = &[
    "null",
    "true",
    "false",
    "0",
    "1",
    "-1",
    "42",
    " 7 ",
    "\t[\n1 ,\r2 ] ",
    "{}",
    "[]",
    "{ }",
    "[ ]",
    "18446744073709551615",
    "18446744073709551616",
    "9223372036854775807",
    "9223372036854775808",
    "-9223372036854775808",
    "-9223372036854775809",
    "123456789012345678901234567890",
    "0.0",
    "0.1",
    "1.0",
    "-1.5",
    "1e2",
    "1E+2",
    "1e-2",
    "100000000000000000000.0",
    "1e16",
    "1e17",
    "1e21",
    "1.7976931348623157e308",
    "5e-324",
    "2.2250738585072014e-308",
    "1e-400",
    "0.30000000000000004",
    "9007199254740993",
    "9007199254740993.0",
    "123456.789e3",
    "1e309",
    "-1e309",
    "01",
    "-",
    "+1",
    "1.",
    ".5",
    "1e",
    "1e+",
    "0x10",
    "NaN",
    "Infinity",
    "--1",
    "-01",
    r#""""#,
    r#""a""#,
    r#""\"\\\/\b\f\n\r\t""#,
    r#""\u0041\u00e9\u6f22""#,
    r#""\ud83d\ude00""#,
    r#""\ud83d""#,
    r#""\ude00""#,
    r#""\ud83dx""#,
    r#""\ud83d\u0041""#,
    r#""\uZZZZ""#,
    r#""\x""#,
    r#""\u12""#,
    "\"a\nb\"",
    "\"a\tb\"",
    "\"\u{0}\"",
    "\"\u{7f}é漢😀\"",
    "\"open",
    "\"open\\",
    "[1,]",
    "[,1]",
    "[1 2]",
    "[1",
    "[",
    "]",
    "{",
    "}",
    "{\"a\"",
    "{\"a\":",
    "{\"a\":1",
    "{\"a\":1,",
    "{\"a\":1,}",
    "{,}",
    "{a:1}",
    "{'a':1}",
    "{\"a\" 1}",
    "{\"a\":1 \"b\":2}",
    "{1:2}",
    r#"{"b":1,"a":2,"c":{"z":[1,"x",null],"y":{}}}"#,
    r#"{"a":1,"b":2,"a":3}"#,
    r#"{"":0}"#,
    r#"{"\u0061":1,"a":2}"#,
    "",
    " ",
    "nul",
    "nulll",
    "tru",
    "True",
    "1 1",
    "{} []",
    "[] x",
    "\u{feff}1",
    "/* c */ 1",
    "[1,2.5,\"three\",[4],{\"five\":5}]",
];

// Broken text and the wrong shape are told apart alike. Text cut inside a
// number or a word may be called broken where it was called cut short.
fn refused_alike(text: &str, read: &JsonError, expected: &serde_json::Error) {
    assert_eq!(
        read.kind() == ErrorKind::Shape,
        expected.is_data(),
        "{text:?}: {read} / {expected}"
    );
    if read.kind() == ErrorKind::UnexpectedEnd {
        assert!(expected.is_eof(), "{text:?}: {expected}");
    }
}

// Both read `text` as `T` to the same value, or both refuse it and call it
// broken text or the wrong shape alike.
fn reads_alike<B: Backend, T: DeserializeOwned + Debug + PartialEq>(text: &str) {
    let expected = serde_json::from_str::<T>(text);
    for read in [B::from_str::<T>(text), B::from_slice::<T>(text.as_bytes())] {
        match (&expected, read) {
            (Ok(expected), Ok(read)) => assert_eq!(&read, expected, "{text:?}"),
            (Err(expected), Err(read)) => refused_alike(text, &read, expected),
            (expected, read) => panic!("{text:?}: {read:?} / {expected:?}"),
        }
    }
}

fn values_alike<B: Backend>(text: &str) {
    let expected = serde_json::from_str::<serde_json::Value>(text);
    let read = B::from_str::<Value>(text);
    match (expected, read) {
        (Ok(expected), Ok(read)) => {
            assert_eq!(
                to_string::<B, _>(&read).unwrap(),
                expected.to_string(),
                "{text:?}"
            );
            assert_eq!(read.to_string(), expected.to_string());
            assert_eq!(format!("{read:#}"), format!("{expected:#}"));
            assert_eq!(
                B::to_vec(&read, Layout::Pretty).unwrap(),
                serde_json::to_vec_pretty(&expected).unwrap()
            );
        }
        (Err(expected), Err(read)) => refused_alike(text, &read, &expected),
        (expected, read) => panic!("{text:?}: {read:?} / {expected:?}"),
    }
}

fn a_value_reads_and_writes_as_before<B: Backend>() {
    for text in TEXTS {
        values_alike::<B>(text);
    }
}

fn skipped_text_is_accepted_as_before<B: Backend>() {
    // The one text of the list the skipper takes and did not before.
    for text in TEXTS.iter().filter(|text| !text.contains("\\uZZZZ")) {
        assert_eq!(
            B::from_str::<IgnoredAny>(text).is_ok(),
            serde_json::from_str::<IgnoredAny>(text).is_ok(),
            "{text:?}"
        );
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Shape {
    whole: u32,
    signed: i64,
    single: f32,
    double: f64,
    text: String,
    letter: char,
    maybe: Option<bool>,
    #[serde(default)]
    list: Vec<u8>,
    pair: (u8, String),
    by_number: BTreeMap<u16, i8>,
    unit: (),
    kind: Kind,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
enum Kind {
    Plain,
    One(u8),
    Two(u8, u8),
    Named { left: i32, right: Option<Box<Kind>> },
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Tagged {
    First { size: u64 },
    Second { name: String },
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum Either {
    Number(u64),
    Text(String),
    Many(Vec<Either>),
    Object { inner: Box<Either> },
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Flat {
    id: u8,
    #[serde(flatten)]
    rest: BTreeMap<String, u32>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Strict {
    a: u8,
}

fn shape() -> Shape {
    Shape {
        whole: u32::MAX,
        signed: i64::MIN,
        single: 0.1,
        double: 1e21,
        text: "a\"\\/\u{1}\n\u{1f}é漢😀\u{7f}".into(),
        letter: '\\',
        maybe: None,
        list: vec![0, 255],
        pair: (1, String::new()),
        by_number: BTreeMap::from([(1, -1), (65_535, 2)]),
        unit: (),
        kind: Kind::Named {
            left: -7,
            right: Some(Box::new(Kind::Two(1, 2))),
        },
    }
}

fn writes_alike<B: Backend, T: Serialize>(value: &T) {
    let expected = serde_json::to_string(value).unwrap();
    let pretty = serde_json::to_string_pretty(value).unwrap();
    assert_eq!(to_string::<B, _>(value).unwrap(), expected);
    assert_eq!(
        B::to_vec(value, Layout::Compact).unwrap(),
        expected.as_bytes()
    );
    assert_eq!(
        String::from_utf8(B::to_vec(value, Layout::Pretty).unwrap()).unwrap(),
        pretty
    );
    let (mut plain, mut indented) = (Vec::new(), Vec::new());
    B::to_writer(&mut plain, value, Layout::Compact).unwrap();
    B::to_writer(&mut indented, value, Layout::Pretty).unwrap();
    assert_eq!(plain, expected.as_bytes());
    assert_eq!(indented, pretty.as_bytes());
    let (mut plain, mut indented) = (Vec::new(), Vec::new());
    B::append(&mut plain, value, Layout::Compact).unwrap();
    B::append(&mut indented, value, Layout::Pretty).unwrap();
    assert_eq!(plain, expected.as_bytes());
    assert_eq!(indented, pretty.as_bytes());
    assert_eq!(
        to_value(value).unwrap().to_string(),
        serde_json::to_value(value).unwrap().to_string()
    );
}

fn types_write_as_before<B: Backend>() {
    writes_alike::<B, _>(&shape());
    for kind in [Kind::Plain, Kind::One(3)] {
        writes_alike::<B, _>(&kind);
    }
    writes_alike::<B, _>(&Tagged::First { size: 9 });
    writes_alike::<B, _>(&Flat {
        id: 1,
        rest: BTreeMap::from([("x".into(), 2)]),
    });
    writes_alike::<B, _>(&[
        f64::NAN,
        f64::INFINITY,
        -0.0,
        0.0,
        1e15,
        1e16,
        5e-324,
        1.5e-7,
    ]);
    writes_alike::<B, _>(&[f32::NAN, f32::MAX, f32::MIN_POSITIVE, 16_777_216.0, 0.3]);
    writes_alike::<B, _>(&BTreeMap::from([(true, 'x'), (false, '"')]));
    writes_alike::<B, _>(&(u64::MAX, i64::MIN, i8::MIN, u8::MAX, Some("s"), None::<u8>));
    writes_alike::<B, _>(&(
        Vec::<u8>::new(),
        BTreeMap::<String, u8>::new(),
        [[(); 1]; 2],
    ));
}

fn types_read_as_before<B: Backend>() {
    let text = serde_json::to_string(&shape()).unwrap();
    reads_alike::<B, Shape>(&text);
    for (from, to) in [
        ("4294967295", "4294967296"),
        ("4294967295", "-1"),
        ("4294967295", "1.0"),
        ("4294967295", "\"1\""),
        ("4294967295", "null"),
        ("\"maybe\":null", "\"maybe\":true"),
        ("\"maybe\":null", "\"maybe\":0"),
        ("\"maybe\":null,", ""),
        ("\"unit\":null,", ""),
        ("[0,255]", "[0,256]"),
        ("[1,\"\"]", "[1]"),
        ("[1,\"\"]", "[1,\"\",2]"),
        ("0.1", "1e39"),
        ("0.1", "0.123456789012345678901234567890"),
        ("0.1", "7"),
        ("1e+21", "1e999"),
        ("\"65535\"", "\"65536\""),
        ("\"65535\"", "\"x\""),
        ("\"65535\"", "65535"),
        ("\"Named\"", "\"Other\""),
        ("\"left\":-7", "\"left\":-7,\"left\":8"),
        ("\"left\":-7", "\"left\":-7,\"more\":[{}]"),
        ("\"whole\"", "\"whole\":1,\"whole\""),
        ("\"letter\":\"", "\"letter\":\"xx"),
    ] {
        assert!(text.contains(from), "{from}");
        reads_alike::<B, Shape>(&text.replacen(from, to, 1));
    }
    for text in [
        "\"Plain\"",
        "{\"Plain\":null}",
        "\"One\"",
        "{\"One\":1}",
        "{\"One\":1,\"Two\":2}",
        "{}",
        "3",
        "{\"Two\":[1,2]}",
        "{\"Two\":[1]}",
        "{\"Named\":{\"left\":1}}",
        "{\"Named\":{}}",
    ] {
        reads_alike::<B, Kind>(text);
    }
    for text in [
        r#"{"type":"first","size":1}"#,
        r#"{"size":1,"type":"first"}"#,
        r#"{"type":"third"}"#,
        r#"{"type":"second","name":"\u00e9"}"#,
        "{}",
        "[]",
    ] {
        reads_alike::<B, Tagged>(text);
    }
    for text in [
        "1",
        "\"a\"",
        "[1,[\"b\"]]",
        r#"{"inner":{"inner":[2]}}"#,
        "true",
        "-1",
        "[1,",
    ] {
        reads_alike::<B, Either>(text);
    }
    for text in [
        r#"{"id":1,"a":2,"b":3}"#,
        r#"{"a":2}"#,
        r#"{"id":1,"a":"x"}"#,
    ] {
        reads_alike::<B, Flat>(text);
    }
    for text in [r#"{"a":1}"#, r#"{"a":1,"b":2}"#, r#"[1]"#, r#"{"a":1} x"#] {
        reads_alike::<B, Strict>(text);
    }
}

fn a_value_in_memory_reads_as_its_text_does<B: Backend>() {
    let shape = shape();
    let value = to_value(&shape).unwrap();
    let expected: Shape = serde_json::from_str(&value.to_string()).unwrap();
    assert_eq!(from_value::<Shape>(value).unwrap(), expected);
    assert_eq!(
        from_value::<Tagged>(json!({ "type": "first", "size": 4 })).unwrap(),
        Tagged::First { size: 4 }
    );
    assert_eq!(
        from_value::<Flat>(json!({ "id": 1, "b": 2 })).unwrap().rest["b"],
        2
    );
    for wrong in [
        json!({ "a": 256 }),
        json!({ "a": "1" }),
        json!({}),
        json!({ "a": 1, "b": 2 }),
        json!([1, 2]),
        json!(null),
    ] {
        let kind = from_value::<Strict>(wrong).unwrap_err().kind();
        assert_eq!(kind, ErrorKind::Shape);
    }
    assert!(to_value(&BTreeMap::from([(vec![1], 1)])).is_err());
    assert!(to_string::<B, _>(&BTreeMap::from([(vec![1], 1)])).is_err());
}

fn bytes_that_are_not_utf8_are_refused_where_they_are_read<B: Backend>() {
    #[derive(Debug, PartialEq, Deserialize)]
    struct Named {
        a: String,
    }
    for bytes in [
        &b"{\"a\":\"\xff\"}"[..],
        b"{\"a\":\"x\",\"\xff\":1}",
        b"{\"a\":\"x\",\"b\":\"\xff\"}",
        b"{\"a\":\"x\"}\xff",
        b"\xff",
    ] {
        assert_eq!(
            B::from_slice::<Named>(bytes).ok(),
            serde_json::from_slice::<Named>(bytes).ok(),
            "{bytes:?}"
        );
        assert!(B::from_slice::<Value>(bytes).is_err(), "{bytes:?}");
    }
}

fn an_error_says_where_and_never_what<B: Backend>() {
    #[derive(Debug, Deserialize)]
    #[expect(dead_code, reason = "only refused")]
    struct Typed {
        secret: u8,
    }
    #[derive(Debug, Deserialize)]
    enum Choice {}

    let mut errors: Vec<JsonError> = Vec::new();
    for text in [
        "{\"secret\":\"hunter2\"}",
        "{\"secret\": hunter2}",
        "{\"secret\":1,\"hunter2",
        "{\"hunter2\":1}",
    ] {
        errors.push(B::from_str::<Typed>(text).unwrap_err());
    }
    errors.push(B::from_str::<Choice>("\"hunter2\"").unwrap_err());
    errors.push(from_value::<Typed>(json!({ "secret": "hunter2" })).unwrap_err());
    for error in errors {
        assert!(std::error::Error::source(&error).is_none());
        let mut shown = format!("{error} {error:?}");
        shown += &format!("{:?}", io::Error::from(error));
        assert!(!shown.contains("hunter"), "{shown}");
    }

    let error = B::from_str::<Value>("{\n  \"a\": ?}").unwrap_err();
    assert_eq!((error.kind(), error.line()), (ErrorKind::Syntax, Some(2)));
    assert!(
        error
            .to_string()
            .starts_with("not valid JSON at line 2 column ")
    );
}

fn nested(levels: usize) -> [String; 3] {
    [
        "[".repeat(levels) + &"]".repeat(levels),
        r#"{"a":"#.repeat(levels) + "1" + &"}".repeat(levels),
        "[[".repeat(levels / 2) + &"[".repeat(levels % 2) + &"]".repeat(levels),
    ]
}

#[derive(Debug, Deserialize)]
struct Chain {
    #[serde(rename = "a")]
    _next: Option<Box<Link>>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Link {
    Next(#[expect(dead_code, reason = "only read")] Box<Chain>),
    End(#[expect(dead_code, reason = "only read")] u8),
}

#[derive(Debug, Deserialize)]
enum Step {
    A(#[expect(dead_code, reason = "only read")] Box<Step>),
    End,
}

#[derive(Debug, Deserialize)]
struct Lists(#[expect(dead_code, reason = "only read")] Vec<Lists>);

// The smallest stack a caller has: a test thread, with no optimisation.
fn nesting_stops_at_the_bound_inside_a_two_mebibyte_stack<B: Backend>() {
    fn check<B: Backend, T: DeserializeOwned + Debug>(text: &str, allowed: bool) {
        let read = B::from_str::<T>(text);
        assert_eq!(read.is_ok(), allowed, "{:?}", read.err());
        assert_eq!(serde_json::from_str::<T>(text).is_ok(), allowed);
        if let Err(error) = read {
            assert_eq!(error.kind(), ErrorKind::TooDeep);
        }
    }
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            for (levels, allowed) in [(MAX_DEPTH, true), (MAX_DEPTH + 1, false)] {
                let [lists, objects, _] = nested(levels);
                check::<B, Value>(&lists, allowed);
                check::<B, Value>(&objects, allowed);
                check::<B, Lists>(&lists, allowed);
                check::<B, Chain>(&objects, allowed);
                check::<B, Either>(&objects.replace("\"a\"", "\"inner\""), allowed);
                check::<B, Step>(
                    &(r#"{"A":"#.repeat(levels) + "\"End\"" + &"}".repeat(levels)),
                    allowed,
                );
            }
            let deepest = B::from_str::<Value>(&nested(MAX_DEPTH)[1]).unwrap();
            let copy = from_value::<Value>(to_value(&deepest).unwrap()).unwrap();
            assert_eq!(copy, deepest);
            assert_eq!(copy.to_string(), nested(MAX_DEPTH)[1]);
            // What is skipped takes no stack, however deep.
            for text in nested(200_000) {
                B::from_str::<IgnoredAny>(&text).unwrap();
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

fn an_object_keeps_the_order_it_was_built_in<B: Backend>() {
    let mut object = Map::new();
    object.insert("z", 1);
    object.insert("a", Value::Null);
    object.insert("m", "x");
    assert_eq!(object.insert("z", 2), Some(json!(1)));
    assert_eq!(
        to_string::<B, _>(&object).unwrap(),
        r#"{"z":2,"a":null,"m":"x"}"#
    );
    assert_eq!(object.keys().collect::<Vec<_>>(), ["z", "a", "m"]);
    assert_eq!(Value::from(object), json!({ "a": null, "m": "x", "z": 2 }));
}

fn json_in_place_is_what_it_reads_as<B: Backend>() {
    const KEY: &str = "constant";
    let owned = String::from("owned");
    let list = vec!["a", "b"];
    let built = json!({
        "z": null,
        KEY: [null, [], {}, [1, -2.5], { "x": true },],
        (format!("{owned}!")): owned,
        "expression": list.len() + 1,
        "method": list.join(","),
        "list": list,
        "none": None::<u8>,
        "nan": f64::NAN,
        "some": Some("s"),
        "nested": json!({ "y": owned.as_str() }),
    });
    let text = r#"{"z":null,"constant":[null,[],{},[1,-2.5],{"x":true}],"owned!":"owned","expression":3,"method":"a,b","list":["a","b"],"none":null,"nan":null,"some":"s","nested":{"y":"owned"}}"#;
    assert_eq!(built.to_string(), text);
    assert_eq!(built, B::from_str::<Value>(text).unwrap());
    assert_eq!(json!([]).to_string(), "[]");
    assert_eq!(json!("x"), "x");

    assert_eq!(built["constant"][3][1], -2.5);
    assert_eq!(built["constant"][4]["x"], true);
    assert_eq!(built["expression"], 3);
    assert_eq!(
        built.pointer("/constant/3/0").and_then(Value::as_i64),
        Some(1)
    );
    assert_eq!(built.pointer("/constant/03"), None);
    assert!(built["absent"]["deeper"][0].is_null());
}

// What either reads, both write to the same bytes.
#[test]
fn both_writers_write_the_same_bytes() {
    fn same<T: Serialize + ?Sized>(value: &T) {
        for layout in [Layout::Compact, Layout::Pretty] {
            let written = Portable::to_vec(value, layout).unwrap();
            assert_eq!(Vector::to_vec(value, layout).unwrap(), written);
            for text in [
                Portable::to_string(value, layout),
                Vector::to_string(value, layout),
            ] {
                assert_eq!(text.unwrap().as_bytes(), written);
            }
            let (mut portable, mut vector) = (Vec::new(), Vec::new());
            Portable::to_writer(&mut portable, value, layout).unwrap();
            Vector::to_writer(&mut vector, value, layout).unwrap();
            assert_eq!(portable, written);
            assert_eq!(vector, written);
            let (mut portable, mut vector) = (Vec::new(), Vec::new());
            Portable::append(&mut portable, value, layout).unwrap();
            Vector::append(&mut vector, value, layout).unwrap();
            assert_eq!(portable, written);
            assert_eq!(vector, written);
        }
    }
    let mut read = 0;
    for text in TEXTS {
        for value in [
            Vector::from_str::<Value>(text),
            Portable::from_str::<Value>(text),
        ]
        .into_iter()
        .flatten()
        {
            read += 1;
            same(&value);
        }
    }
    assert!(read > TEXTS.len() / 2, "{read}");
    same(&shape());
    same(&to_value(&shape()).unwrap());
}

// An escape at every place in short text, in a block and around a piece.
fn every_character_is_escaped_as_before<B: Backend>() {
    let all: String = (0..0x300).filter_map(char::from_u32).collect();
    writes_alike::<B, _>(&all);
    for length in (0..70).chain(250..260) {
        for at in 0..=length {
            for special in [
                "\"",
                "\\",
                "\u{0}",
                "\u{1f}",
                "\u{8}\u{c}",
                "é",
                "\u{7f}",
                "\u{10ffff}",
            ] {
                let text = format!("{}{special}{}", "x".repeat(at), "!".repeat(length - at));
                let expected = serde_json::to_vec(&text).unwrap();
                assert_eq!(
                    B::to_vec(&text, Layout::Compact).unwrap(),
                    expected,
                    "{text:?}"
                );
            }
        }
    }
}

fn a_long_string_takes_its_own_length<B: Backend>() {
    let text = "A".repeat(8 * 1024 * 1024);
    let written = B::to_vec(&text, Layout::Compact).unwrap();
    assert_eq!(written.len(), text.len() + 2);
    assert!(written.capacity() <= 2 * text.len() + 256);

    // Into a writer, the largest single write is the text itself.
    struct Largest(usize);
    impl io::Write for Largest {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self.0.max(bytes.len());
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut largest = Largest(0);
    B::to_writer(&mut largest, &text, Layout::Compact).unwrap();
    assert_eq!(largest.0, text.len());
}

fn a_writer_gets_its_own_error_back<B: Backend>() {
    struct Full;
    impl io::Write for Full {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "the disk is full",
            ))
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    for result in [
        B::to_writer(Full, &[1, 2], Layout::Compact),
        B::to_writer(Full, &[1, 2], Layout::Pretty),
    ] {
        let error = result.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Io);
        let error = io::Error::from(error);
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        assert_eq!(error.to_string(), "the disk is full");
    }
}

fn appended_text_follows_what_was_there<B: Backend>() {
    for layout in [Layout::Compact, Layout::Pretty] {
        let mut out = b"[".to_vec();
        let mut expected = out.clone();
        for value in [json!({ "id": 1, "name": "a\"b" }), json!([]), json!(null)] {
            B::append(&mut out, &value, layout).unwrap();
            out.push(b',');
            expected.extend(B::to_vec(&value, layout).unwrap());
            expected.push(b',');
        }
        assert_eq!(out, expected);
    }
}

fn a_failed_append_leaves_the_buffer_as_it_was<B: Backend>() {
    // The first member is written before the second is refused, and is longer
    // than the room `out` starts with.
    #[derive(Serialize)]
    struct Half {
        written: String,
        refused: BTreeMap<Vec<u8>, u8>,
    }
    let half = Half {
        written: "w".repeat(4096),
        refused: BTreeMap::from([(vec![1], 2)]),
    };
    for layout in [Layout::Compact, Layout::Pretty] {
        let mut part = Vec::new();
        B::extend(&mut part, &half, layout).unwrap_err();
        assert!(part.len() > 4096, "{}", part.len());

        let mut out = b"kept,".to_vec();
        let error = B::append(&mut out, &half, layout).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unwritable);
        assert_eq!(out, b"kept,");
        B::append(&mut out, &1, layout).unwrap();
        assert_eq!(out, b"kept,1");
    }
}

// Where the parser differs from `serde_json` and the module cannot make it
// agree without a second pass over the text.
#[test]
fn the_parsers_own_differences_are_these() {
    for zero in ["-0", "-0.0", "-0e5"] {
        assert!(!Vector::from_str::<f64>(zero).unwrap().is_sign_negative());
        assert!(Vector::from_str::<f32>(zero).unwrap().is_sign_negative());
        assert!(
            serde_json::from_str::<f64>(zero)
                .unwrap()
                .is_sign_negative()
        );
    }
    assert!(
        Vector::from_str::<f64>("-0.5e-400")
            .unwrap()
            .is_sign_negative()
    );

    let skipped = r#"{"skipped":"\uZZZZ"}"#;
    Vector::from_str::<IgnoredAny>(skipped).unwrap();
    serde_json::from_str::<IgnoredAny>(skipped).unwrap_err();
    Vector::from_str::<Value>(skipped).unwrap_err();

    // A bad byte that is stepped over refuses the next string that is read.
    let bytes = b"[\"\xff\",\"x\"]";
    Vector::from_slice::<(IgnoredAny, String)>(bytes).unwrap_err();
    serde_json::from_slice::<(IgnoredAny, String)>(bytes).unwrap();
}
