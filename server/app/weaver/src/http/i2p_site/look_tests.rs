// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::borrow::Cow;
use std::io::Write;

use lol_html::errors::RewritingError;
use weaver_server_api::proxies::I2pColorScheme::{Dark, Light};
use weaver_server_api::proxies::{I2pColorScheme, I2pSiteColors, PageLook};

use super::super::colors::{Color, Role};
use super::super::page::{candidate, decoded, reference};
use super::super::recolor::{self, Recolor};
use super::*;

fn read(given: &str) -> Option<Color> {
    let within = |name: &str| given.strip_prefix(name)?.strip_suffix(')');
    if let Some(digits) = given.strip_prefix('#') {
        Color::hex(digits.as_bytes())
    } else if let Some(within) = within("rgb(").or(within("rgba(")) {
        Color::rgb(within.as_bytes())
    } else if let Some(within) = within("hsl(").or(within("hsla(")) {
        Color::hsl(within.as_bytes())
    } else {
        Color::named(given.as_bytes())
    }
}

#[test]
fn every_form_of_a_colour_is_read() {
    for (given, rgb, alpha) in [
        ("aliceblue", [240, 248, 255], 1.0),
        ("Black", [0, 0, 0], 1.0),
        ("WHITE", [255, 255, 255], 1.0),
        ("cornflowerblue", [100, 149, 237], 1.0),
        ("darkslategrey", [47, 79, 79], 1.0),
        ("gold", [255, 215, 0], 1.0),
        ("grey", [128, 128, 128], 1.0),
        ("lightgoldenrodyellow", [250, 250, 210], 1.0),
        ("navy", [0, 0, 128], 1.0),
        ("rebeccapurple", [102, 51, 153], 1.0),
        ("tomato", [255, 99, 71], 1.0),
        ("yellowgreen", [154, 205, 50], 1.0),
        ("#f80", [255, 136, 0], 1.0),
        ("#f803", [255, 136, 0], 0.2),
        ("#4682B4", [70, 130, 180], 1.0),
        ("#4682b466", [70, 130, 180], 0.4),
        ("rgb(1,2,3)", [1, 2, 3], 1.0),
        ("rgb( 1 , 2 , 300 )", [1, 2, 255], 1.0),
        ("rgb(1 2 3)", [1, 2, 3], 1.0),
        ("rgb(100%, 0%, 20%)", [255, 0, 51], 1.0),
        ("rgb(100% 0% 20% / 50%)", [255, 0, 51], 0.5),
        ("rgba(1, 2, 3, .25)", [1, 2, 3], 0.25),
        ("rgba(1 2 3/2)", [1, 2, 3], 1.0),
        ("hsl(120, 100%, 25%)", [0, 128, 0], 1.0),
        ("hsl(120deg 100% 25%)", [0, 128, 0], 1.0),
        ("hsl(-240 100 25)", [0, 128, 0], 1.0),
        ("hsl(.5turn 100% 50%)", [0, 255, 255], 1.0),
        ("hsl(200grad 100% 50%)", [0, 255, 255], 1.0),
        ("hsl(3.14159265rad 100% 50%)", [0, 255, 255], 1.0),
        ("hsla(0, 100%, 50%, 0.5)", [255, 0, 0], 0.5),
        ("hsl(0 0% 50% / 25%)", [128, 128, 128], 0.25),
    ] {
        let color = read(given).unwrap_or_else(|| panic!("{given}"));
        for (is, wanted) in [color.red, color.green, color.blue].iter().zip(rgb) {
            assert_eq!(is.round(), f64::from(wanted), "{given}");
        }
        assert_eq!(color.alpha, alpha, "{given}");
    }
}

#[test]
fn what_is_no_colour_is_none_and_harms_nothing() {
    let brackets = "(".repeat(10 * 1024);
    for given in [
        "",
        "#",
        "#12",
        "#12345",
        "#1234567",
        "#ggg",
        "#\u{e9}a",
        "rgb()",
        "rgb(1,2)",
        "rgb(1,2,3,4,5)",
        "rgb(1 2 3 4)",
        "rgb(1. 2 3)",
        "rgb(nan, 2, 3)",
        "rgb(inf 2 3)",
        "rgb(1e999 2 3)",
        "rgb(1deg 2 3)",
        "rgb(1 2 3 / )",
        "hsl(a,b,c)",
        "hsl(1% 2% 3%)",
        "currentcolor",
        "transparent",
        "inherit",
        "Canvas",
        brackets.as_str(),
    ] {
        assert_eq!(read(given), None, "{given}");
    }
    for given in [
        "#",
        "#12",
        "rgb(",
        "rgb(1,2)",
        "hsl(a,b,c)",
        "\\",
        "/*",
        "\"",
        brackets.as_str(),
    ] {
        for scheme in [Dark, Light] {
            assert_eq!(recolor::value(given, Role::Surface, scheme), None);
            let style = format!("color:{given}");
            assert_eq!(Recolor::attribute(scheme, &style), style);
        }
    }
}

#[test]
fn a_colour_goes_to_a_scheme_by_its_lightness() {
    use Role::{Ink, Line, Surface};
    // A colour that stays is none: it is left as the site wrote it.
    for (given, role, dark, light) in [
        ("#ffffff", Surface, Some("#1a1a1a"), None),
        ("#000000", Surface, None, Some("#fafafa")),
        ("#808080", Surface, Some("#7f7f7f"), None),
        ("#ffffff", Ink, None, Some("#1a1a1a")),
        ("#000000", Ink, Some("#e6e6e6"), None),
        ("#ffffff", Line, Some("#404040"), Some("#bfbfbf")),
        ("#000000", Line, Some("#404040"), Some("#bfbfbf")),
        // A red and a blue keep their hue. A surface is eased, ink is not.
        ("#ff0000", Surface, Some("#e61919"), Some("#e61919")),
        ("#0000ff", Surface, Some("#1919e6"), Some("#1919e6")),
        ("#ff0000", Ink, None, None),
        ("#0000ff", Ink, None, None),
        ("#000080", Ink, Some("#7272f2"), None),
        // All but white is not made colourful.
        ("#fffffe", Surface, Some("#1a1a19"), None),
        (
            "rgba(255, 255, 255, 0.5)",
            Surface,
            Some("rgba(26, 26, 26, 0.5)"),
            None,
        ),
        (
            "rgba(0, 0, 0, 0.125)",
            Ink,
            Some("rgba(230, 230, 230, 0.125)"),
            None,
        ),
        ("#0000", Surface, None, Some("rgba(250, 250, 250, 0)")),
    ] {
        let color = read(given).unwrap();
        for (scheme, wanted) in [(Dark, dark), (Light, light)] {
            let is = color.brought(role, scheme);
            assert_eq!(is.as_deref(), wanted, "{given} {role:?} {scheme:?}");
        }
    }
}

fn whole_sheet(scheme: I2pColorScheme, given: &str) -> String {
    let mut recolor = Recolor::new(scheme);
    let mut out = Vec::new();
    recolor.push(given.as_bytes(), &mut out);
    recolor.end(&mut out);
    String::from_utf8(out).unwrap()
}

#[test]
fn each_property_is_brought_by_what_it_colours() {
    let surfaces = ["background", "background-color", "BACKGROUND-image"];
    let inks = [
        "color",
        "caret-color",
        "-webkit-text-fill-color",
        "-webkit-text-stroke-color",
        "text-decoration-color",
        "text-emphasis-color",
        "fill",
        "stroke",
    ];
    let lines = [
        "border",
        "border-color",
        "border-left",
        "border-block-end-color",
        "outline",
        "outline-color",
        "column-rule",
        "column-rule-color",
    ];
    let of = |names: &[&str], given: &str, dark: &str, light: &str| {
        for name in names {
            for (scheme, wanted) in [(Dark, dark), (Light, light)] {
                assert_eq!(
                    whole_sheet(scheme, &format!("a{{{name} : {given}}}")),
                    format!("a{{{name} : {wanted}}}")
                );
            }
        }
    };
    of(&surfaces, "#fff", "#1a1a1a", "#fff");
    of(&surfaces, "black", "black", "#fafafa");
    of(&inks, "#fff", "#fff", "#1a1a1a");
    of(&inks, "black", "#e6e6e6", "black");
    of(&lines, "#fff", "#404040", "#bfbfbf");
    of(&lines, "black", "#404040", "#bfbfbf");
}

#[test]
fn the_colours_within_a_value_are_brought_and_the_rest_of_it_stays() {
    for (given, dark) in [
        (
            "background: url(\"/w#fff;}white\") calc(100% - 8px) 0 / cover White !important;",
            "background: url(\"/w#fff;}white\") calc(100% - 8px) 0 / cover #1a1a1a !important;",
        ),
        (
            "background-image:linear-gradient(to right, #fff 0%, rgba(255,255,255,.5) 50%), url(x)",
            "background-image:linear-gradient(to right, #1a1a1a 0%, rgba(26, 26, 26, 0.5) 50%), url(x)",
        ),
        (
            "background:-webkit-gradient(linear,left top,from(#fff),to(hsl(0 0% 100%)))",
            "background:-webkit-gradient(linear,left top,from(#1a1a1a),to(#1a1a1a))",
        ),
        ("border:1px solid #fff;", "border:1px solid #404040;"),
        (
            "color:/* white */black/*x*/;",
            "color:/* white */#e6e6e6/*x*/;",
        ),
        ("*zoom:1;color:black", "*zoom:1;color:#e6e6e6"),
    ] {
        assert_eq!(Recolor::attribute(Dark, given), dark);
    }
}

#[test]
fn what_names_no_colour_of_a_page_is_passed_on_as_it_is() {
    for given in [
        "a{margin:0 white;content:\"color:black;}\";unknown:#fff}",
        "a{--ink:black;--wide:{color:black;background:#fff};--b:#fff}",
        "a{background:url(data:x;a:b}color:black;#fff)}",
        "a{background:url( \"a;b}c:#fff\" )}",
        "/* a{color:black} */a{/*color:black;*/margin:0}",
        "a{box-shadow:0 0 1px black;text-shadow:0 0 #000;accent-color:black}",
        "a{scrollbar-color:#000 #fff}",
        "a{color:transparent;background:currentColor;fill:none;border-color:inherit}",
        "a{background:var(--x) #fff;border:1px solid var(--line)}",
        "a{color:calc(1 + 2)}",
        "a{color\\:x:black}",
        "color:hover{margin:0}",
        "@import \"a.css\" screen;@font-face{src:url(\"white\")}",
        "a{color:black",
        "a{color:'black\n;margin:0}",
        "a{color:rgb(0,0,0;}b{color:black}",
        "a{color:rgb(0,0}",
    ] {
        for scheme in [Dark, Light] {
            assert_eq!(whole_sheet(scheme, given), given);
        }
    }
}

#[test]
fn a_colour_only_the_browser_can_work_out_is_worked_out_there() {
    for (given, dark, light) in [
        ("color:var(--ink)", "max", "min"),
        ("background-color:var( --a, #fff )", "min", "max"),
        ("border-color:oklch(0.9 0 0)", "min", "max"),
        ("fill:rgb(var(--rgb))", "max", "min"),
        ("outline-color:color-mix(in srgb, red, white)", "min", "max"),
        ("stroke:light-dark(#fff, #000)", "max", "min"),
        ("caret-color:rgb(from red r g b)", "max", "min"),
    ] {
        let (name, value) = given.split_once(':').unwrap();
        for (scheme, side) in [(Dark, dark), (Light, light)] {
            let from = format!("oklch(from {value} {side}(l, calc(1 - l)) c h)");
            assert_eq!(
                whole_sheet(scheme, &format!("a{{{given};b:c}}")),
                format!("a{{{given};{name}:{from};b:c}}")
            );
            assert_eq!(
                whole_sheet(scheme, &format!("a{{{given} ! Important}}")),
                format!("a{{{given} ! Important;{name}:{from}!important}}")
            );
        }
    }
    // More than one colour, or a property that takes more than colours.
    for given in [
        "border-color:var(--a) var(--b)",
        "background:var(--a)",
        "border-color:oklch(1 0 0) #fff",
    ] {
        assert_eq!(Recolor::attribute(Dark, given), given);
    }
}

#[test]
fn a_declaration_is_brought_however_deep_its_rule_is() {
    let of = |ink: &str, back: &str| {
        [
            "<!-- @charset \"utf-8\";@media (min-width:1px) and (color){@supports (color:black){",
            "a:not([href=\"}\"]):hover{color:INK;&:focus{background:BACK}}}}",
            "@layer x{b{color:INK}}@container (width>1px){c{color:INK}}",
            "@keyframes k{from{color:INK}50.5%{background:BACK}}d{};;e{color:INK;}",
        ]
        .concat()
        .replace("INK", ink)
        .replace("BACK", back)
    };
    let given = of("black", "white");
    assert_eq!(whole_sheet(Dark, &given), of("#e6e6e6", "#1a1a1a"));
    assert_eq!(whole_sheet(Light, &given), given);
}

#[test]
fn a_page_of_the_scheme_already_keeps_its_colours() {
    let dark = "a{background:#181a1b;color:#e8e6e3;border:1px solid #555}";
    let light = "a{background:#fafafa;color:#222;border:1px solid #bbb}";
    assert_eq!(whole_sheet(Dark, dark), dark);
    assert_eq!(whole_sheet(Light, light), light);
    assert_ne!(whole_sheet(Light, dark), dark);
    assert_ne!(whole_sheet(Dark, light), light);
}

#[test]
fn a_declaration_too_long_to_hold_is_passed_on_and_the_next_is_not() {
    let blanks = " ".repeat(5 * 1024);
    let comment = format!("/*{}*/", "x;".repeat(4 * 1024));
    for (long, next) in [
        // The bound is met within a text, a bracket and a comment.
        (format!("color:black\"{}\"", "a;}".repeat(2000)), ""),
        (format!("color:black,f({})", "a;}".repeat(2000)), ""),
        (format!("color:black{comment}"), ""),
        (format!("--x:{{{}}}", "a:b;".repeat(2000)), ""),
        // What is before a declaration is no part of it.
        (String::new(), blanks.as_str()),
        (String::new(), comment.as_str()),
    ] {
        assert_eq!(
            whole_sheet(
                Dark,
                &format!("a{{{long};{next}color:black}}b{{color:black}}")
            ),
            format!("a{{{long};{next}color:#e6e6e6}}b{{color:#e6e6e6}}")
        );
    }
    let most = format!("color:black{}", " ".repeat(4 * 1024 - 11));
    let is = whole_sheet(Dark, &format!("a{{{most};}}"));
    assert_eq!(is, format!("a{{{};}}", most.replace("black", "#e6e6e6")));
}

const SHEET: &str = "/* color:black; */@import 'a;b.css';a{color:black;background:URL( x;y ) #fff;\
    --x:{a:b};color:var(--x)!important;content:'\\';}';/**/color:/*;*/rgb(0 0 0/.5)}\
    @media print{b{border:1px solid \\31 white}}c{fill:#000";

#[test]
fn a_sheet_is_brought_the_same_wherever_it_is_cut() {
    let address = Address::new("/base", "pass", HOST, "/", Place::Site).unwrap();
    for scheme in [None, Some(Dark), Some(Light)] {
        let of = |parts: [&[u8]; 2]| {
            let recolor = scheme.map(Recolor::new);
            let mut rewriter = Rewriter::Style(Box::new((address.clone(), Style::new(), recolor)));
            let mut out = Vec::new();
            for part in parts {
                out.extend(rewriter.push(part).unwrap());
            }
            out.extend(rewriter.end().unwrap());
            String::from_utf8(out).unwrap()
        };
        let whole = of([SHEET.as_bytes(), b""]);
        let addresses = Style::whole(&address, SHEET);
        assert_eq!(whole == addresses, scheme.is_none());
        for at in 0..=SHEET.len() {
            let (first, second) = SHEET.as_bytes().split_at(at);
            assert_eq!(of([first, second]), whole, "{at}");
        }
    }
}

const PAGE: &str = "<!doctype html><html><head><title>t</title>\
    <style>a{color:black;b:'caf\u{e9}'}</style></head>\
    <body bgcolor=#FFFFFF text=black link=\"#000080\" vlink=ffffff>\
    <p style=\"color:black;background:url('/p.png') white\">\
    <font color=Black>f</font><font color=#0000>g</font><table bordercolor=white bgcolor=nope>\
    <hr color=\"#000\"><i color=black fill=black>i</i>\
    <svg fill=black><path fill=\"url(#a)\" stroke=\"rgb(0,0,0)\" bgcolor=white></path></svg>\
    <noscript><b style=\"color:black\">n</b><style>i{color:black}</style></noscript></body></html>";

fn page(
    scripts: SiteScripts,
    colors: PageColors,
    parts: &[&[u8]],
) -> Result<String, RewritingError> {
    let address = Address::new("/base", "pass", HOST, "/", Place::Site).unwrap();
    let icon = PageIcon::default();
    let mut page = Page::new(&address, Some("utf-8"), scripts, colors, icon).unwrap();
    let mut out = Vec::new();
    for part in parts {
        out.extend(page.push(part)?);
    }
    out.extend(page.end()?);
    Ok(String::from_utf8(out).unwrap())
}

const EVERY: [PageColors; 4] = [
    PageColors::Sites,
    PageColors::Rewritten(Dark),
    PageColors::Rewritten(Light),
    PageColors::Library,
];

#[test]
fn a_page_is_brought_the_same_wherever_it_is_cut() {
    for scripts in [SiteScripts::On, SiteScripts::Off] {
        for colors in EVERY {
            let whole = page(scripts, colors, &[PAGE.as_bytes()]).unwrap();
            for at in 0..=PAGE.len() {
                let (first, second) = PAGE.as_bytes().split_at(at);
                let cut = page(scripts, colors, &[first, second]).unwrap();
                assert_eq!(cut, whole, "{at} {colors:?}");
            }
        }
    }
}

#[test]
fn the_colours_a_page_names_itself_are_brought() {
    let of = |scripts, scheme, given: &str| {
        page(scripts, PageColors::Rewritten(scheme), &[given.as_bytes()]).unwrap()
    };
    let dark = of(SiteScripts::Off, Dark, PAGE);
    for held in [
        "<head><style>:root{color-scheme:dark}:where(html){background-color:#181a1b;",
        "<style>a{color:#e6e6e6;b:'caf\u{e9}'}</style>",
        "bgcolor=\"#1a1a1a\" text=\"#e6e6e6\" link=\"#7272f2\" vlink=ffffff>\
         <style>:where(a:link){color:#7272f2}</style>",
        "<p style=\"color:#e6e6e6;background:\
         url(&quot;/base/i2p/site/pass/tracker.i2p/p.png&quot;) #1a1a1a\">",
        "<font color=\"#e6e6e6\">f</font><font color=#0000>g</font>",
        "<table bordercolor=\"#404040\" bgcolor=nope>",
        "<hr color=\"#e6e6e6\"><i color=black fill=black>",
        "<svg fill=\"#e6e6e6\"><path fill=\"url(#a)\" stroke=\"#e6e6e6\" bgcolor=white>",
        "<noscript><b style=\"color:#e6e6e6\">n</b><style>i{color:#e6e6e6}</style></noscript>",
    ] {
        assert!(dark.contains(held), "{held}\n{dark}");
    }
    assert_eq!(dark.matches("color-scheme").count(), 1);

    // It is light already, but for what gives no colour.
    let light = of(SiteScripts::On, Light, PAGE);
    let base = "<style>:root{color-scheme:light}:where(html){background-color:#ffffff;";
    assert!(light.contains(&format!("<head>{base}")), "{light}");
    assert!(light.contains("bgcolor=#FFFFFF text=black"), "{light}");
    let brought = of(SiteScripts::On, Light, "<body bgcolor=black text=white>");
    assert!(brought.starts_with(base), "{brought}");
    assert!(brought.ends_with("<body bgcolor=\"#fafafa\" text=\"#1a1a1a\">"));
}

#[test]
fn what_weaver_puts_in_a_page_is_before_its_first_element() {
    for (before, after) in [
        ("<!doctype html><html><head a=b>", "<title>t</title></head>"),
        ("<!doctype html><!-- c --><html>", "<body><p>a</body>"),
        ("", "<title>t</title><p>a"),
        ("text", "<p>a"),
        ("", "<frameset cols=1><frame></frameset>"),
        ("", "<noscript>a</noscript><head><title>t</title></head>"),
    ] {
        let given = format!("{before}{after}");
        for colors in EVERY {
            let is = page(SiteScripts::On, colors, &[given.as_bytes()]).unwrap();
            let opening = is
                .strip_prefix(before)
                .and_then(|is| is.strip_suffix(after))
                .unwrap_or_else(|| panic!("{given}\n{is}"));
            let root = "/base/i2p/site/pass/tracker.i2p/.weaver-colors";
            match colors {
                PageColors::Sites => assert_eq!(opening, ""),
                PageColors::Rewritten(_) => {
                    assert!(opening.starts_with("<style>:root{color-scheme:"));
                    assert_eq!(opening.matches('<').count(), 2);
                }
                PageColors::Library => assert_eq!(
                    opening,
                    format!(
                        "<style>:root{{color-scheme:dark}}</style>\
                         <script src=\"{root}/dark.js\"></script>\
                         <script src=\"{root}/dark-start.js\"></script>"
                    )
                ),
            }
        }
    }
    // An element that is taken out is one all the same.
    let dark = PageColors::Rewritten(Dark);
    let is = page(SiteScripts::On, dark, &[b"<base href=/x><p>a"]).unwrap();
    assert!(is.starts_with("<style>"), "{is}");
    assert!(is.ends_with("</style><p>a"), "{is}");
}

#[test]
fn the_library_leaves_the_colours_to_itself_and_shows_what_is_for_no_scripts() {
    let of = |scripts, colors| page(scripts, colors, &[PAGE.as_bytes()]).unwrap();
    let after = |page: &str, part: &str| page.split_once(part).unwrap().1.to_owned();
    let whole = "<noscript><b style=\"color:black\">n</b><style>i{color:black}</style></noscript>";
    let within = "<b style=\"color:black\">n</b><style>i{color:black}</style>";

    let off = of(SiteScripts::Off, PageColors::Library);
    assert!(!off.contains("noscript"), "{off}");
    let sites = of(SiteScripts::Off, PageColors::Sites);
    assert_eq!(
        after(&off, "dark-start.js\"></script>"),
        after(&sites, "<head>").replace(whole, within)
    );

    let on = of(SiteScripts::On, PageColors::Library);
    assert!(on.contains(whole), "{on}");
    for scripts in [SiteScripts::On, SiteScripts::Off] {
        for scheme in [Dark, Light] {
            let is = of(scripts, PageColors::Rewritten(scheme));
            assert!(is.contains("<noscript>") && is.contains("</noscript>"));
        }
        assert!(of(scripts, PageColors::Sites).contains(whole));
    }
    // What is in one is rewritten as it is where it stays, also in a head, and
    // one left open is left out.
    for (given, held) in [
        (
            "<head><noscript><link rel=stylesheet href=/a.css></noscript></head>",
            "<link rel=stylesheet href=\"/base/i2p/site/pass/tracker.i2p/a.css\"></head>",
        ),
        (
            "<p><noscript><a href=\"http://other.i2p/\">o</a></noscript>",
            "<a href=\"/base/i2p/site/pass/tracker.i2p/.weaver-leave/other.i2p/\">o</a>",
        ),
        ("<p>a<noscript><!-- </noscript>b", "<p>ab"),
        ("<p>a<noscript></noscript>b", "<p>ab"),
    ] {
        let is = page(SiteScripts::Off, PageColors::Library, &[given.as_bytes()]).unwrap();
        assert!(is.ends_with(held), "{is}");
    }
}

fn packed_library() -> Option<Cow<'static, [u8]>> {
    let mut packed = Vec::new();
    brotli::CompressorWriter::new(&mut packed, 4096, 5, 22)
        .write_all(b"the library")
        .unwrap();
    Some(packed.into())
}

impl Bench {
    fn set_look(&mut self, scripts: SiteScripts, colors: I2pSiteColors, scheme: I2pColorScheme) {
        let look = PageLook { colors, scheme };
        let tab = SiteTab::default();
        let given = self
            .passes
            .give_in_look(HOST, tab, holder(identity()), scripts, look);
        self.pass = given.unwrap();
    }
}

// And whether the library runs in it.
const LOOKS: [(I2pSiteColors, I2pColorScheme, bool); 6] = [
    (I2pSiteColors::Sites, Dark, false),
    (I2pSiteColors::Sites, Light, false),
    (I2pSiteColors::Rewritten, Dark, false),
    (I2pSiteColors::Rewritten, Light, false),
    (I2pSiteColors::DarkReader, Light, false),
    (I2pSiteColors::DarkReader, Dark, true),
];

#[tokio::test]
async fn the_librarys_scripts_are_weavers_and_for_its_pages_alone() {
    for has in [packed_library as Library, || None] {
        let mut bench = bench_with(I2pSitePasses::default(), has).await;
        for (colors, scheme, runs) in LOOKS {
            for scripts in [SiteScripts::On, SiteScripts::Off] {
                bench.set_look(scripts, colors, scheme);
                // `own` holds that the site is never asked for one.
                for (path, body) in [
                    ("dark.js", has().map(|_| "the library")),
                    ("dark-start.js", Some(library::START)),
                    ("dark.js?a", None),
                    ("light-start.js", None),
                    ("", None),
                    ("dark.js/", None),
                ] {
                    let shown = bench.own(&format!("/.weaver-colors/{path}")).await;
                    let Some(body) = body.filter(|_| runs) else {
                        assert_eq!(shown.status, StatusCode::NOT_FOUND, "{path}");
                        continue;
                    };
                    assert_eq!(shown.status, StatusCode::OK, "{path}");
                    assert_eq!(shown.body, body, "{path}");
                    for (name, value) in [
                        (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
                        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                        (header::CACHE_CONTROL, "private, max-age=43200, immutable"),
                    ] {
                        assert_eq!(shown.headers.get(name).unwrap(), value, "{path}");
                    }
                }
            }
        }
        let beside = bench.own("/.weaver-colorsx").await;
        assert_eq!(beside.status, StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn a_policy_lets_the_library_run_and_nothing_else_more() {
    let mut bench = bench().await;
    for (colors, scheme, runs) in LOOKS {
        for scripts in [SiteScripts::On, SiteScripts::Off] {
            bench.set_look(scripts, colors, scheme);
            let site = format!("http://{WEAVER}{}/", bench.root());
            let wanted = match (scripts, runs) {
                (SiteScripts::On, _) => policy_on(&site),
                (SiteScripts::Off, false) => policy_off(&site),
                (SiteScripts::Off, true) => format!(
                    "sandbox allow-scripts allow-forms allow-downloads; \
                     default-src {site} data: blob:; \
                     script-src {site}.weaver-colors/dark.js {site}.weaver-colors/dark-start.js; \
                     style-src {site} 'unsafe-inline'; \
                     connect-src {site}; frame-src {site}; child-src {site}; worker-src {site}; \
                     object-src 'none'; webrtc 'block'; \
                     form-action {site}; frame-ancestors 'self'; base-uri 'none'"
                ),
            };
            let html = "200 OK\r\nContent-Type: text/html";
            let shown = bench.get("/", html, "<p>a").await;
            let policy = shown.headers.get(header::CONTENT_SECURITY_POLICY);
            assert_eq!(policy.unwrap(), wanted.as_str());
            assert_eq!(shown.body.contains("<script"), runs);
            // Weaver's own pages are as ever.
            let left = bench.own("/.weaver-leave/other.i2p/").await;
            let policy = left.headers.get(header::CONTENT_SECURITY_POLICY);
            assert_eq!(policy.unwrap(), policy_on(&site).as_str());
        }
    }
}

#[tokio::test]
async fn a_page_that_fails_tells_why_in_no_look_of_its_pass() {
    let mut bench = bench_with(I2pSitePasses::default(), packed_library).await;
    let mut told = Vec::new();
    for (colors, scheme, _) in LOOKS {
        for scripts in [SiteScripts::On, SiteScripts::Off] {
            bench.set_look(scripts, colors, scheme);
            let site = format!("http://{WEAVER}{}/", bench.root());
            let shown = bench.fails(no_route, "/a", "iframe").await;
            let policy = shown.headers.get(header::CONTENT_SECURITY_POLICY);
            assert_eq!(policy.unwrap(), policy_on(&site).as_str());
            assert!(!shown.body.contains("color-scheme"), "{}", shown.body);
            assert!(!shown.body.contains(".weaver-colors"), "{}", shown.body);
            told.push(shown.body);
        }
    }
    told.dedup();
    assert_eq!(told.len(), 1);
    assert!(told[0].contains("route_down"), "{}", told[0]);
}

#[tokio::test]
async fn a_sites_pages_and_sheets_are_shown_in_the_look_of_its_pass() {
    let mut bench = bench().await;
    let html = "200 OK\r\nContent-Type: text/html";
    let css = "200 OK\r\nContent-Type: text/css";
    let given = "a{color:black;background:black}";
    for (colors, scheme, _) in LOOKS {
        bench.set_look(SiteScripts::On, colors, scheme);
        let sheet = bench.get("/a.css", css, given).await;
        let page = bench.get("/", html, "<p style=\"color:black\">").await;
        let (sheets, ink, opens) = match (colors, scheme) {
            (I2pSiteColors::Sites, _) => (given, "black", ""),
            (I2pSiteColors::DarkReader, Dark) => (given, "black", "color-scheme:dark}</style>"),
            (I2pSiteColors::Rewritten, Dark) => (
                "a{color:#e6e6e6;background:black}",
                "#e6e6e6",
                "color-scheme:dark}:where(html)",
            ),
            // The library makes nothing light, so that Weaver does.
            (I2pSiteColors::Rewritten | I2pSiteColors::DarkReader, Light) => (
                "a{color:black;background:#fafafa}",
                "black",
                "color-scheme:light}:where(html)",
            ),
        };
        assert_eq!(sheet.body, sheets, "{colors:?} {scheme:?}");
        assert!(page.body.contains(opens), "{}", page.body);
        assert_eq!(page.body.contains("color-scheme"), !opens.is_empty());
        assert!(page.body.ends_with(&format!("<p style=\"color:{ink}\">")));
    }
}

// As `decoded` was: it looked for the end of each reference through all that
// followed it.
fn decoded_to_the_end(value: &str) -> String {
    let mut out = String::new();
    let mut rest = value;
    while let Some((before, after)) = rest.split_once('&') {
        out.push_str(before);
        let read = after
            .split_once(';')
            .and_then(|(name, after)| Some((reference(name)?, after)));
        rest = match read {
            Some((read, after)) => {
                out.push(read);
                after
            }
            None => {
                out.push('&');
                after
            }
        };
    }
    out.push_str(rest);
    out
}

#[test]
fn a_reference_is_read_as_before_and_each_byte_looked_through_once() {
    let zeros = format!("&#x{}41;", "0".repeat(5000));
    for (given, wanted) in [
        ("a&amp;b&lt;&gt;&quot;&apos;c", "a&b<>\"'c"),
        (
            "&#104;&#x68;&#X68;&#x10FFFF;&#1114111;",
            "hhh\u{10ffff}\u{10ffff}",
        ),
        (zeros.as_str(), "A"),
        (
            "&nbsp;&#;&#x;&#x110000;&#xd800;",
            "&nbsp;&#;&#x;&#x110000;&#xd800;",
        ),
        ("&AMP;&amp", "&AMP;&amp"),
        ("&", "&"),
        ("a&", "a&"),
        ("&;", "&;"),
        ("&&amp;&", "&&&"),
        ("&a&#65;;", "&aA;"),
        ("&\u{e9};&amp;amp;", "&\u{e9};&amp;"),
        ("&aaaaaaaaaaaaaaaaaaaa;&amp;", "&aaaaaaaaaaaaaaaaaaaa;&"),
        ("?a=1&b=2;&c", "?a=1&b=2;&c"),
    ] {
        assert_eq!(decoded(given), wanted);
        assert_eq!(decoded_to_the_end(given), wanted);
    }

    let looked_through = |given: &str| -> usize {
        let after = given
            .match_indices('&')
            .filter_map(|(at, _)| given.get(at + 1..));
        after.map(|after| candidate(after).len()).sum()
    };
    let run = "&".repeat(1024 * 1024);
    assert_eq!(looked_through(&run), 0);
    assert_eq!(decoded(&run), run);
    let run = "&a".repeat(512 * 1024);
    assert_eq!(looked_through(&run), 512 * 1024);
    assert_eq!(decoded(&run), run);
}
