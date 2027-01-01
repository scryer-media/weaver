// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::BTreeMap;

use percent_encoding::percent_decode_str;

use crate::template::{
    MAX_FILTERS, MAX_JOIN_BYTES, MAX_LIST_LIMIT, MAX_PADDING_WIDTH, MAX_TEMPLATE_BYTES, MAX_TOKENS,
    MAX_TRUNCATE_CHARS,
};
use crate::{
    Escape, Fact, FactKind, Facts, FilterName, NoSecrets, RenderError, SecretText, Secrets,
    Template, TemplateError,
};

const ROOMY: usize = 1 << 20;

#[derive(Default)]
struct Held {
    facts: BTreeMap<&'static str, Fact<'static>>,
    asked: RefCell<Vec<String>>,
}

impl Held {
    fn text(mut self, name: &'static str, value: &str) -> Self {
        self.facts
            .insert(name, Fact::Text(Cow::Owned(value.to_string())));
        self
    }

    fn list(mut self, name: &'static str, items: &[&str]) -> Self {
        let items = items.iter().map(|item| Cow::Owned(item.to_string()));
        self.facts.insert(name, Fact::List(items.collect()));
        self
    }
}

impl Facts for Held {
    fn fact(&self, name: &str) -> Option<Fact<'_>> {
        self.asked.borrow_mut().push(name.to_string());
        self.facts.get(name).cloned()
    }
}

fn render_as(template: &str, facts: &Held, escape: Escape) -> String {
    Template::parse(template)
        .unwrap()
        .render(facts, &NoSecrets, escape, ROOMY)
        .unwrap()
}

fn render(template: &str, facts: &Held) -> String {
    render_as(template, facts, Escape::None)
}

fn refusal(template: &str) -> TemplateError {
    Template::parse(template).expect_err(template)
}

fn kinds(name: &str) -> Option<FactKind> {
    match name {
        "name" | "status" => Some(FactKind::Text),
        "files" => Some(FactKind::List),
        _ => None,
    }
}

fn validate(template: &str, escape: Escape) -> Result<(), TemplateError> {
    Template::parse(template).unwrap().validate(&kinds, escape)
}

#[test]
fn tokens_insert_facts() {
    let facts = Held::default()
        .text("name", "Neon Cipher")
        .text("year", "2010")
        .text("ext", "iso");
    for (template, expected) in [
        ("", ""),
        ("plain text, no tokens", "plain text, no tokens"),
        ("{name} ({year}).{ext}", "Neon Cipher (2010).iso"),
        ("{Name}{ NAME }", "Neon CipherNeon Cipher"),
        ("{name} ({missing}).{ext}", "Neon Cipher ().iso"),
        ("caf\u{e9} {year} \u{1f680}", "caf\u{e9} 2010 \u{1f680}"),
        ("  {year}..  ", "  2010..  "),
    ] {
        assert_eq!(render(template, &facts), expected, "{template}");
    }
}

#[test]
fn padding_fills_all_digit_values_only() {
    let facts = Held::default()
        .text("n", "5")
        .text("long", "123")
        .text("mixed", "1080p")
        .text("empty", "")
        .text("arabic", "\u{665}");
    for (template, expected) in [
        ("{n:3}", "005"),
        ("{n: 2 }", "05"),
        ("{n:0}", "5"),
        ("{long:2}", "123"),
        ("{mixed:9}", "1080p"),
        ("{empty:4}", ""),
        ("{arabic:4}", "\u{665}"),
        ("{missing:4}", ""),
        ("{n:3|truncate:2}", "00"),
    ] {
        assert_eq!(render(template, &facts), expected, "{template}");
    }
    assert_eq!(render("{n:240}", &facts).len(), MAX_PADDING_WIDTH);
}

#[test]
fn text_filters_run_in_order() {
    let facts = Held::default()
        .text("name", "12 Tides a\tShore")
        .text("wide", "\u{e9}\u{1f680}\u{e9}");
    for (template, expected) in [
        ("{name|space:_}", "12_Tides_a_Shore"),
        ("{name|space:.}", "12.Tides.a.Shore"),
        ("{name|space:-}", "12-Tides-a-Shore"),
        ("{name|space:}", "12TidesaShore"),
        ("{name|truncate:4}", "12 T"),
        ("{name|truncate:400}", "12 Tides a\tShore"),
        ("{name|truncate:8|space:}", "12Tides"),
        ("{name|space:|truncate:8}", "12Tidesa"),
        ("{name | truncate:8 | space:_ }", "12_Tides"),
        ("{wide|truncate:2}", "\u{e9}\u{1f680}"),
    ] {
        assert_eq!(render(template, &facts), expected, "{template}");
    }
}

#[test]
fn doubled_braces_are_text() {
    let facts = Held::default()
        .text("edition", "Directors Cut")
        .text("n", "3");
    for (template, expected) in [
        ("{{edition}}", "{edition}"),
        ("{{edition-{edition}}}", "{edition-Directors Cut}"),
        ("{{edition-{edition|space:_}}}", "{edition-Directors_Cut}"),
        ("{{S{n}}}", "{S3}"),
        ("{{name|truncate:0}}", "{name|truncate:0}"),
        ("{{a:{{b:{n}}}}}", "{a:{b:3}}"),
        // One brace closes a doubled one, and either may stand alone.
        ("{{{n}}", "{3}"),
        ("{{x}", "{x}"),
        ("{{", "{"),
        ("}}", "}"),
    ] {
        assert_eq!(render(template, &facts), expected, "{template}");
    }
}

#[test]
fn optional_groups_follow_their_guard() {
    let template = "{name}{?part: ({part})}{?note: - {note|truncate:6}}.";
    let bare = Held::default()
        .text("name", "Quiet")
        .text("part", "")
        .text("note", " \t");
    assert_eq!(render(template, &bare), "Quiet.");
    let full = Held::default()
        .text("name", "Quiet")
        .text("part", "0")
        .text("note", "Sudden Signal");
    assert_eq!(render(template, &full), "Quiet (0) - Sudden.");

    for (template, expected) in [
        ("{?name:{{cut-{name|space:_}}}}", "{cut-Quiet}"),
        ("{?name:{{literal|else:name}}}", "{literal|else:name}"),
        ("{?name:{{a:{{b}}}}}", "{a:{b}}"),
        ("{? NAME :a:b|c}", "a:b|c"),
        ("{?name:}", ""),
        ("{?name:{part}{gone}}", "0"),
        ("{?gone:{name}}", ""),
        ("{{{?name:x}}}", "{x}"),
    ] {
        assert_eq!(render(template, &full), expected, "{template}");
    }

    let lists = Held::default()
        .list("empty", &[])
        .list("blank", &["", " "])
        .list("some", &["", "a"]);
    assert_eq!(render("{?empty:1}{?blank:2}{?some:3}", &lists), "3");
}

#[test]
fn each_syntax_fault_has_its_place() {
    use FilterName::{Join, JsonList, Limit, Space, Truncate};
    let bad = |offset, filter| TemplateError::BadFilterArgument { offset, filter };
    for (template, error) in [
        ("prefix {", TemplateError::UnmatchedOpen { offset: 7 }),
        ("\u{e9} {name", TemplateError::UnmatchedOpen { offset: 3 }),
        ("{name {status}", TemplateError::UnmatchedOpen { offset: 0 }),
        ("ab{?name", TemplateError::UnmatchedOpen { offset: 2 }),
        ("ab{?name:x", TemplateError::UnmatchedOpen { offset: 2 }),
        ("ab{?name:{x", TemplateError::UnmatchedOpen { offset: 9 }),
        ("ab{?name:{{x}}", TemplateError::UnmatchedOpen { offset: 2 }),
        ("prefix }", TemplateError::UnmatchedClose { offset: 7 }),
        ("{{a}} }", TemplateError::UnmatchedClose { offset: 6 }),
        ("{?name:x}}", TemplateError::UnmatchedClose { offset: 9 }),
        ("a{}", TemplateError::EmptyName { offset: 1 }),
        ("a{ }", TemplateError::EmptyName { offset: 1 }),
        ("a{:2}", TemplateError::EmptyName { offset: 1 }),
        ("a{|truncate:2}", TemplateError::EmptyName { offset: 1 }),
        ("a{?:x}", TemplateError::EmptyName { offset: 1 }),
        ("{n:}", TemplateError::BadPadding { offset: 3 }),
        ("{n: abc}", TemplateError::BadPadding { offset: 4 }),
        ("{n:2x}", TemplateError::BadPadding { offset: 3 }),
        ("{n:-1}", TemplateError::BadPadding { offset: 3 }),
        (
            "{n:241}",
            TemplateError::PaddingTooWide {
                offset: 3,
                limit: MAX_PADDING_WIDTH,
            },
        ),
        (
            "{n:999999999999999999999999999999999999999}",
            TemplateError::PaddingTooWide {
                offset: 3,
                limit: MAX_PADDING_WIDTH,
            },
        ),
        ("{n|upper}", TemplateError::UnknownFilter { offset: 3 }),
        ("{n|}", TemplateError::UnknownFilter { offset: 3 }),
        ("{n|Truncate:3}", TemplateError::UnknownFilter { offset: 3 }),
        (
            "{n|space:_| raw:1}",
            TemplateError::UnknownFilter { offset: 12 },
        ),
        ("{n|truncate:0}", bad(3, Truncate)),
        ("{n|truncate:abc}", bad(3, Truncate)),
        ("{n|truncate:}", bad(3, Truncate)),
        ("{n|truncate}", bad(3, Truncate)),
        ("{n:2| space:x}", bad(6, Space)),
        ("{n|space}", bad(3, Space)),
        ("{n|limit:0}", bad(3, Limit)),
        ("{n|limit}", bad(3, Limit)),
        ("{n|join}", bad(3, Join)),
        ("{n|json_list:}", bad(3, JsonList)),
        (
            "{n|json_list|limit:2}",
            TemplateError::JsonListNotLast { offset: 3 },
        ),
        ("a{?name|x:y}", TemplateError::BadGuard { offset: 1 }),
        ("a{?name}", TemplateError::BadGuard { offset: 1 }),
        ("a{?na{me:x}", TemplateError::BadGuard { offset: 1 }),
        (
            "{?name: {?status: x}}",
            TemplateError::NestedGroup { offset: 8 },
        ),
        (
            "{?name: {name}|else: none}",
            TemplateError::GroupAlternative { offset: 14 },
        ),
        (
            "{?name:a|b|?status:c}",
            TemplateError::GroupAlternative { offset: 10 },
        ),
    ] {
        assert_eq!(refusal(template), error, "{template}");
    }
}

#[test]
fn the_size_of_a_template_is_bounded() {
    assert!(Template::parse(&"x".repeat(MAX_TEMPLATE_BYTES)).is_ok());
    assert_eq!(
        refusal(&"x".repeat(MAX_TEMPLATE_BYTES + 1)),
        TemplateError::TooLong {
            limit: MAX_TEMPLATE_BYTES
        }
    );

    assert!(Template::parse(&"{n}".repeat(MAX_TOKENS)).is_ok());
    assert_eq!(
        refusal(&"{n}".repeat(MAX_TOKENS + 1)),
        TemplateError::TooManyTokens {
            offset: 3 * MAX_TOKENS,
            limit: MAX_TOKENS
        }
    );
    // A group's guard counts as a token.
    assert!(matches!(
        refusal(&"{?n:{n}}".repeat(MAX_TOKENS / 2 + 1)),
        TemplateError::TooManyTokens { .. }
    ));

    assert!(Template::parse(&format!("{{n{}}}", "|space:_".repeat(MAX_FILTERS))).is_ok());
    assert_eq!(
        refusal(&format!("a{{n{}}}", "|space:_".repeat(MAX_FILTERS + 1))),
        TemplateError::TooManyFilters {
            offset: 1,
            limit: MAX_FILTERS
        }
    );
}

#[test]
fn filter_arguments_are_bounded() {
    let longest = "-".repeat(MAX_JOIN_BYTES);
    for (filter, most, over, limit) in [
        (
            FilterName::Truncate,
            MAX_TRUNCATE_CHARS.to_string(),
            (MAX_TRUNCATE_CHARS + 1).to_string(),
            MAX_TRUNCATE_CHARS,
        ),
        (
            FilterName::Limit,
            MAX_LIST_LIMIT.to_string(),
            "9".repeat(60),
            MAX_LIST_LIMIT,
        ),
        (
            FilterName::Join,
            longest.clone(),
            format!("{longest}-"),
            MAX_JOIN_BYTES,
        ),
    ] {
        let name = filter.as_str();
        assert!(Template::parse(&format!("{{n|{name}:{most}}}")).is_ok());
        assert_eq!(
            refusal(&format!("{{n|{name}:{over}}}")),
            TemplateError::FilterArgumentTooLarge {
                offset: 3,
                filter,
                limit
            }
        );
    }
}

#[test]
fn a_filter_has_one_name() {
    for filter in [
        FilterName::Space,
        FilterName::Truncate,
        FilterName::Limit,
        FilterName::Join,
        FilterName::JsonList,
    ] {
        assert_eq!(FilterName::parse(filter.as_str()), Some(filter));
    }
}

#[test]
fn lists_are_joined_and_cut() {
    let facts = Held::default()
        .list("files", &["a one", "b two", "c three"])
        .list("none", &[]);
    for (template, expected) in [
        ("{files}", "a one, b two, c three"),
        ("{files|limit:2}", "a one, b two"),
        ("{files|limit:9}", "a one, b two, c three"),
        ("{files|join:}", "a oneb twoc three"),
        ("{files|join:; }", "a one; b two; c three"),
        ("{files| join: / |space:_}", "a_one_/_b_two_/_c_three"),
        ("{files|join::}", "a one:b two:c three"),
        ("{files|join:\\n}", "a one\nb two\nc three"),
        ("{files|join:\\t-\\x}", "a one\t-\\xb two\t-\\xc three"),
        ("{files|truncate:3}", "a o, b t, c t"),
        ("{files|space:_|limit:1}", "a_one"),
        // Joined, a list is one text.
        ("{files|limit:2|join:+|truncate:8}", "a one+b "),
        ("[{none}]", "[]"),
        ("[{none|join:x}]", "[]"),
    ] {
        assert_eq!(render(template, &facts), expected, "{template}");
    }
}

#[test]
fn json_list_is_an_array_of_the_items() {
    let items = ["a \"b\"", "c\\d", "\n\u{1f680}", ""];
    let facts = Held::default().list("files", &items).list("none", &[]);
    let parsed = |template| {
        let text = render_as(template, &facts, Escape::Json);
        weaver_json::from_str::<Vec<String>>(&text).unwrap()
    };
    assert_eq!(parsed("{files|json_list}"), items);
    assert_eq!(parsed("{files|limit:1|json_list }"), items[..1]);
    assert_eq!(parsed("{files|truncate:1|json_list}"), ["a", "c", "\n", ""]);
    assert_eq!(
        render_as("{none|json_list}{missing|json_list}", &facts, Escape::Json),
        "[][]"
    );
    let simple = Held::default().list("files", &["a", "b"]);
    assert_eq!(
        render_as("{files|json_list}", &simple, Escape::Json),
        r#"["a","b"]"#
    );
}

#[test]
fn validation_checks_names_and_kinds() {
    for template in [
        "{Name:3|space:_|truncate:4} {files} {files|space:_|limit:3|join:, |truncate:9}",
        "{?files:{files}}{?status:{name}}",
        "{{unknown}}",
    ] {
        for escape in [Escape::None, Escape::Json, Escape::Url] {
            assert_eq!(validate(template, escape), Ok(()), "{template}");
        }
    }
    assert_eq!(validate("{files|json_list}", Escape::Json), Ok(()));

    let unknown = |offset, name: &str| TemplateError::UnknownName {
        offset,
        name: name.to_string(),
    };
    let on_text = |offset, filter| TemplateError::ListFilterOnText { offset, filter };
    for (template, error) in [
        ("{name} {Nmae}", unknown(7, "nmae")),
        ("a{?gone:{name}}", unknown(1, "gone")),
        ("{?name:{gone}}", unknown(7, "gone")),
        ("{files:2}", TemplateError::PaddingOnList { offset: 7 }),
        ("{name|limit:2}", on_text(6, FilterName::Limit)),
        ("{name| join:x}", on_text(7, FilterName::Join)),
        ("{name|json_list}", on_text(6, FilterName::JsonList)),
        ("{files|join:x|limit:2}", on_text(14, FilterName::Limit)),
        (
            "{files|join:x|json_list}",
            on_text(14, FilterName::JsonList),
        ),
        ("{?name:{name|limit:2}}", on_text(13, FilterName::Limit)),
    ] {
        assert_eq!(validate(template, Escape::Json), Err(error), "{template}");
    }
    for escape in [Escape::None, Escape::Url] {
        assert_eq!(
            validate("{files|json_list}", escape),
            Err(TemplateError::JsonListOutsideJson { offset: 7 })
        );
    }
}

#[test]
fn unknown_names_are_listed_once() {
    let template = Template::parse("{gone}{name}{?lost:{GONE}{files}}").unwrap();
    assert_eq!(template.unknown_names(&kinds), ["gone", "lost"]);
}

#[test]
fn a_render_refuses_what_validation_would() {
    let facts = Held::default().text("name", "x").list("files", &["x"]);
    for (template, escape, error) in [
        (
            "{name|limit:1}",
            Escape::None,
            TemplateError::ListFilterOnText {
                offset: 6,
                filter: FilterName::Limit,
            },
        ),
        (
            "{files:2}",
            Escape::None,
            TemplateError::PaddingOnList { offset: 7 },
        ),
        (
            "{files|json_list}",
            Escape::Url,
            TemplateError::JsonListOutsideJson { offset: 7 },
        ),
    ] {
        let rendered = Template::parse(template)
            .unwrap()
            .render(&facts, &NoSecrets, escape, ROOMY);
        assert_eq!(rendered, Err(RenderError::Template(error)), "{template}");
    }
}

#[test]
fn only_named_facts_are_asked_for() {
    let facts = Held::default()
        .text("name", "x")
        .text("status", "")
        .list("files", &["a"]);
    let template =
        Template::parse("{Name}{?status:{files}}{?name:{name}{size}} {{files}}").unwrap();
    assert_eq!(
        template.names().collect::<Vec<_>>(),
        ["name", "status", "files", "size"]
    );
    assert_eq!(*facts.asked.borrow(), Vec::<String>::new());
    template
        .render(&facts, &NoSecrets, Escape::None, ROOMY)
        .unwrap();
    // The files stand in a group that is left out, so nothing loads them.
    assert_eq!(
        *facts.asked.borrow(),
        ["name", "status", "name", "name", "size"]
    );
}

#[test]
fn a_fact_is_never_read_as_template_text() {
    let facts = Held::default()
        .text("name", "{status} {{x}} {?status:y} }")
        .text("status", "secret");
    assert_eq!(render("{name}", &facts), "{status} {{x}} {?status:y} }");
}

#[test]
fn only_facts_are_escaped() {
    let facts = Held::default()
        .text("name", "a\"\\\n<b> \u{e9}")
        .list("files", &["x\"", "y z"]);
    assert_eq!(
        render_as("\"<{name}> {files|join:\\n}\"", &facts, Escape::Json),
        "\"<a\\\"\\\\\\u000a<b> \u{e9}> x\\\"\\u000ay z\""
    );
    assert_eq!(
        render_as("https://h/a b?t={name}&f={files}", &facts, Escape::Url),
        "https://h/a b?t=a%22%5C%0A%3Cb%3E%20%C3%A9&f=x%22%2C%20y%20z"
    );
    // The cut is made before the escape, so it never splits one.
    assert_eq!(
        render_as("{name|truncate:2}", &facts, Escape::Json),
        "a\\\""
    );
    assert_eq!(
        render_as("{name|space:}", &facts, Escape::Url),
        "a%22%5C%3Cb%3E%C3%A9"
    );
}

/// Every character there is, and every run of three from a set of awkward
/// ones.
#[test]
fn escaped_facts_read_back_as_they_were() {
    let every: Vec<char> = ('\0'..=char::MAX).collect();
    let mut values: Vec<String> = every.chunks(8192).map(|run| run.iter().collect()).collect();
    let awkward = [
        '"',
        '\\',
        '/',
        'u',
        'n',
        '0',
        '%',
        '2',
        '+',
        ' ',
        '\0',
        '\n',
        '\u{1f}',
        '\u{7f}',
        '\u{2028}',
        '\u{feff}',
        '\u{1f680}',
        '{',
        '}',
    ];
    for a in awkward {
        for b in awkward {
            values.extend(awkward.map(|c| String::from_iter([a, b, c])));
        }
    }
    let json = Template::parse("\"{name}\"").unwrap();
    let url = Template::parse("{name}").unwrap();
    for value in values {
        let facts = Held::default().text("name", &value);
        let text = json
            .render(&facts, &NoSecrets, Escape::Json, ROOMY)
            .unwrap();
        assert!(weaver_json::from_str::<String>(&text).unwrap() == value);

        let text = url.render(&facts, &NoSecrets, Escape::Url, ROOMY).unwrap();
        assert!(
            text.bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-._~%".contains(&byte))
        );
        assert!(percent_decode_str(&text).decode_utf8().unwrap() == value);
    }
}

#[test]
fn a_render_stops_at_its_limit() {
    let facts = Held::default()
        .text("name", "ab\"d")
        .list("files", &["aa", "bb"]);
    for (template, escape, length) in [
        ("literal", Escape::None, 7),
        ("x{name}", Escape::None, 5),
        ("x{name}", Escape::Json, 6),
        ("{name}", Escape::Url, 6),
        ("{files}", Escape::None, 6),
        ("{files|json_list}", Escape::Json, 11),
        ("", Escape::None, 0),
    ] {
        let parsed = Template::parse(template).unwrap();
        for limit in 0..length {
            assert_eq!(
                parsed.render(&facts, &NoSecrets, escape, limit),
                Err(RenderError::TooLong { limit }),
                "{template}"
            );
        }
        let whole = parsed.render(&facts, &NoSecrets, escape, length).unwrap();
        assert_eq!(whole.len(), length, "{template}");
    }

    // What follows the limit is not looked up.
    let facts = Held::default().text("name", "abc").text("status", "x");
    let parsed = Template::parse("{name}{status}").unwrap();
    assert!(parsed.render(&facts, &NoSecrets, Escape::None, 2).is_err());
    assert_eq!(*facts.asked.borrow(), ["name"]);
}

#[test]
fn a_message_takes_no_more_room_than_its_limit() {
    let facts = Held::default().text("name", &"x".repeat(1000));
    let template = Template::parse("{name}").unwrap();
    for limit in [1000, 1001, 1023, 1500] {
        let message = template
            .render(&facts, &NoSecrets, Escape::None, limit)
            .unwrap();
        assert!(message.capacity() <= limit, "{limit}");
    }
}

/// Has a value for `a1` and shows `b2`.
struct Linked;

impl Secrets for Linked {
    fn secret(&self, id: &str) -> Option<SecretText<'_>> {
        match id {
            "a1" => Some(SecretText::Value("p/\"{name}")),
            "b2" => Some(SecretText::Shown("{secret:My \"b\"}")),
            _ => None,
        }
    }
}

fn render_linked(text: &str, escape: Escape, limit: usize) -> Result<String, RenderError> {
    let facts = Held::default().text("name", "Neon");
    Template::parse(text)
        .unwrap()
        .render(&facts, &Linked, escape, limit)
}

#[test]
fn a_secrets_value_is_escaped_and_never_read_as_a_template() {
    for (escape, expected) in [
        (Escape::None, "Neon p/\"{name}"),
        (Escape::Json, "Neon p/\\\"{name}"),
        (Escape::Url, "Neon p%2F%22%7Bname%7D"),
    ] {
        assert_eq!(
            render_linked("{name} {secret:a1}", escape, ROOMY).unwrap(),
            expected
        );
        let limit = expected.len() - 1;
        assert_eq!(
            render_linked("{name} {secret:a1}", escape, limit),
            Err(RenderError::TooLong { limit }),
            "a secret counts toward the limit"
        );
        assert_eq!(
            render_linked("{secret:b2}", escape, ROOMY).unwrap(),
            "{secret:My \"b\"}",
            "what is shown for a value stands as it is"
        );
    }
}

#[test]
fn a_secret_without_a_value_fails_where_it_stands() {
    assert_eq!(
        render_linked("ab{secret:gone}", Escape::None, ROOMY),
        Err(RenderError::NoSecret { offset: 2 })
    );
    assert_eq!(
        render_linked("ab{?none:{secret:gone}}", Escape::None, ROOMY).unwrap(),
        "ab",
        "a group left out asks for nothing"
    );
}

#[test]
fn a_template_names_each_secret_once_and_no_fact_for_it() {
    let template = Template::parse("{secret:a1}{name}{?name:{secret:b2}}{secret:a1}").unwrap();
    assert_eq!(template.secrets().collect::<Vec<_>>(), ["a1", "b2"]);
    assert_eq!(template.validate(&kinds, Escape::Json), Ok(()));
    let literal = Template::parse("{{secret:a1}}").unwrap();
    assert_eq!(literal.secrets().count(), 0);
    assert_eq!(
        literal
            .render(&Held::default(), &NoSecrets, Escape::None, ROOMY)
            .unwrap(),
        "{secret:a1}"
    );
}

#[test]
fn a_secret_takes_no_filter_and_guards_nothing() {
    for (text, expected) in [
        (
            "x{secret:a1|upper}",
            TemplateError::SecretFilter { offset: 12 },
        ),
        ("{secret: }", TemplateError::EmptyName { offset: 0 }),
        ("x{secret:a1", TemplateError::UnmatchedOpen { offset: 1 }),
        (
            "{secret:a{name}}",
            TemplateError::UnmatchedOpen { offset: 0 },
        ),
    ] {
        assert_eq!(Template::parse(text), Err(expected), "{text}");
    }
    let guarded = Template::parse("{?secret:a1}").unwrap();
    assert_eq!(guarded.secrets().count(), 0, "a guard is a fact's name");
    assert!(guarded.validate(&kinds, Escape::None).is_err());
}

/// The syntax characters, a letter, two digits, a space, and characters of
/// two, three and four bytes; U+3000 is one that trimming takes away.
const ALPHABET: [char; 14] = [
    '{',
    '}',
    '?',
    ':',
    '|',
    '\\',
    'a',
    '0',
    '1',
    ' ',
    '\u{e9}',
    '\u{20ac}',
    '\u{3000}',
    '\u{1f680}',
];

/// Every string of up to `longest` characters from the alphabet, the empty
/// one first.
fn every_string(longest: u32) -> impl Iterator<Item = String> {
    (0..=longest).flat_map(|length| {
        (0..ALPHABET.len().pow(length)).map(move |mut number| {
            (0..length)
                .map(|_| {
                    let ch = ALPHABET[number % ALPHABET.len()];
                    number /= ALPHABET.len();
                    ch
                })
                .collect()
        })
    })
}

/// Has a value of one kind for every name, or none for any.
struct Same(Option<Fact<'static>>);

impl Facts for Same {
    fn fact(&self, _name: &str) -> Option<Fact<'_>> {
        self.0.clone()
    }
}

fn offset_of(error: &TemplateError) -> Option<usize> {
    match error {
        TemplateError::TooLong { .. } => None,
        TemplateError::TooManyTokens { offset, .. }
        | TemplateError::TooManyFilters { offset, .. }
        | TemplateError::UnmatchedOpen { offset }
        | TemplateError::UnmatchedClose { offset }
        | TemplateError::EmptyName { offset }
        | TemplateError::BadPadding { offset }
        | TemplateError::PaddingTooWide { offset, .. }
        | TemplateError::UnknownFilter { offset }
        | TemplateError::BadFilterArgument { offset, .. }
        | TemplateError::FilterArgumentTooLarge { offset, .. }
        | TemplateError::JsonListNotLast { offset }
        | TemplateError::BadGuard { offset }
        | TemplateError::NestedGroup { offset }
        | TemplateError::GroupAlternative { offset }
        | TemplateError::UnknownName { offset, .. }
        | TemplateError::PaddingOnList { offset }
        | TemplateError::ListFilterOnText { offset, .. }
        | TemplateError::JsonListOutsideJson { offset }
        | TemplateError::SecretFilter { offset } => Some(*offset),
    }
}

/// Takes `text` through everything a template goes through, whatever it holds.
/// Returns whether it parsed.
fn withstands(text: &str) -> bool {
    let check = |error: &TemplateError| {
        let offset = offset_of(error).expect("a short template is not too long");
        assert!(
            offset < text.len() && text.is_char_boundary(offset),
            "{text:?}: {error:?}"
        );
    };
    let template = match Template::parse(text) {
        Ok(template) => template,
        Err(error) => {
            check(&error);
            return false;
        }
    };
    if let Err(error) = template.validate(&|_| None, Escape::None) {
        check(&error);
    }
    let value = "1 \u{e9}\u{3000}\u{20ac}\"\u{1f680}";
    let one = Same(Some(Fact::Text(value.into())));
    let many = Same(Some(Fact::List(vec![value.into(), "".into(), "2".into()])));
    for escape in [Escape::None, Escape::Json, Escape::Url] {
        for (kind, facts) in [(FactKind::Text, &one), (FactKind::List, &many)] {
            let valid = template.validate(&|_| Some(kind), escape);
            if let Err(error) = &valid {
                check(error);
            }
            for limit in [0, 1, 5, ROOMY] {
                match template.render(facts, &NoSecrets, escape, limit) {
                    Ok(message) => assert!(message.len() <= limit, "{text:?}"),
                    Err(RenderError::TooLong { limit: at }) => {
                        assert_eq!(at, limit);
                        assert_ne!(limit, ROOMY, "{text:?}");
                    }
                    Err(RenderError::Template(error)) => {
                        assert!(valid.is_err(), "{text:?}");
                        check(&error);
                    }
                    Err(RenderError::NoSecret { offset }) => {
                        assert!(text[offset..].starts_with("{secret:"), "{text:?}");
                    }
                }
            }
        }
        match template.render(&Same(None), &NoSecrets, escape, ROOMY) {
            Ok(_) | Err(RenderError::TooLong { .. } | RenderError::NoSecret { .. }) => {}
            Err(RenderError::Template(error)) => check(&error),
        }
    }
    true
}

#[test]
fn every_short_text_is_withstood() {
    let mut tried = 0;
    let mut parsed = 0;
    for text in every_string(4).skip(1) {
        tried += 1;
        parsed += usize::from(withstands(&text));
    }
    assert_eq!(tried, 14 + 14 * 14 + 14 * 14 * 14 + 14 * 14 * 14 * 14);
    assert!(0 < parsed && parsed < tried);
}

/// Every string of up to three characters, in each place a template has.
/// No filter has a name that short.
#[test]
fn every_short_text_is_withstood_in_every_place() {
    let mut tried = 0;
    for (before, after, some_parse) in [
        ("{", "}", true),
        ("{a", "}", true),
        ("{a:", "}", true),
        ("{a|", "}", false),
        ("{a|", ":1}", false),
        ("{a|space:", "}", true),
        ("{a|truncate:", "}", true),
        ("{a|limit:", "}", true),
        ("{a|join:", "}", true),
        ("{a|join:", "|truncate:1}", true),
        ("{a|json_list", "}", true),
        ("{?", ":a}", true),
        ("{?a:", "}", true),
        ("{?a:{a}", "{{b}}}", true),
        ("{{", "}}", true),
    ] {
        let mut parsed = 0;
        for text in every_string(3) {
            tried += 1;
            parsed += usize::from(withstands(&format!("{before}{text}{after}")));
        }
        assert_eq!(parsed > 0, some_parse, "{before}..{after}");
    }
    assert_eq!(tried, 15 * (1 + 14 + 14 * 14 + 14 * 14 * 14));
}

#[test]
fn wide_characters_beside_every_delimiter_are_withstood() {
    for (template, parses) in [
        ("\u{e9}{\u{e9}}\u{e9}", true),
        ("\u{1f680}{\u{1f680}:3}\u{1f680}", true),
        ("{\u{3000}\u{20ac}\u{3000}:\u{3000}3\u{3000}}", true),
        (
            "{\u{130}\u{1e9e}|\u{a0}truncate:2\u{a0}|\u{2028}space:\u{2028}}",
            true,
        ),
        ("{\u{20ac}|join:\u{20ac}|truncate:1}\u{20ac}", true),
        ("{\u{20ac}|join:\\\u{1f680}\\n\u{1f680}\\}", true),
        ("{\u{20ac}|\u{3000}json_list\u{3000}}", true),
        ("{?\u{1f680}:\u{1f680}{\u{1f680}}\u{1f680}}\u{1f680}", true),
        ("{?\u{3000}\u{e9}\u{3000}:\u{e9}|\u{e9}}", true),
        ("\u{e9}{{\u{e9}}}\u{e9}{{\u{e9}}\u{e9}", true),
        ("\u{1f680}{\u{1f680}", false),
        ("\u{1f680}}\u{1f680}", false),
        ("\u{1f680}{?\u{1f680}", false),
        ("\u{1f680}{?\u{1f680}|\u{1f680}:\u{1f680}}", false),
        (
            "\u{1f680}{?\u{1f680}:\u{1f680}{?\u{1f680}:\u{1f680}}}",
            false,
        ),
        ("{?\u{e9}:\u{e9}|\u{e9}|else:\u{e9}}", false),
        ("{?\u{e9}:\u{e9}|?\u{e9}}", false),
        ("{\u{e9}:\u{663}}", false),
        ("{\u{e9}:\u{3000}\u{3000}}", false),
        ("{\u{e9}:3\u{20ac}}", false),
        ("{\u{e9}|\u{3000}\u{e9}:\u{e9}}", false),
        ("{\u{e9}|spac\u{e9}:_}", false),
        ("{\u{e9}|space\u{3000}:_}", false),
        ("{\u{e9}|space:\u{20ac}}", false),
        ("{\u{e9}|truncate:\u{ff11}}", false),
        ("{\u{e9}|limit:1\u{1f680}}", false),
        ("{\u{e9}|json_list|\u{1f680}}", false),
        ("{\u{3000}}", false),
    ] {
        assert_eq!(withstands(template), parses, "{template:?}");
    }
    // The longest separator is counted in bytes and may end in a wide one.
    let wide = "\u{1f680}".repeat(MAX_JOIN_BYTES / 4);
    assert!(withstands(&format!("{{a|join:{wide}}}")));
    assert!(!withstands(&format!("{{a|join:{wide}\u{e9}}}")));
}
