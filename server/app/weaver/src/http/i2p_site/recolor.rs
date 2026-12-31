// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Brings the colours of a style sheet to a scheme as it streams. It reads what
// `style` has passed on, so every address in it is one of Weaver's by then,
// and changes none.

use weaver_server_api::proxies::I2pColorScheme;

use super::colors::{Color, Role};

// The longest declaration held to be read. A longer one is passed on as it is.
const MAX_HELD: usize = 4 * 1024;

// What a byte is part of.
#[derive(Clone, Copy)]
enum Within {
    Plain,
    // After a `/`, which may begin a comment.
    Slash,
    // After a `\` that is not in a text.
    Escape,
    // `star` where the last byte was one.
    Comment { star: bool },
    Text { quote: u8, escaped: bool },
    // After `url(`, before what tells a text from an address without quotes.
    Opening,
    Address { escaped: bool },
}

const BLANK: [u8; 4] = [b' '; 4];

pub(super) struct Recolor {
    scheme: I2pColorScheme,
    within: Within,
    // The last bytes in lower case, which tell `url(`.
    tail: [u8; 4],
    // How many brackets of any kind are open in this declaration, and how many
    // of them are braces.
    nested: u32,
    braces: u32,
    // The declaration so far, or what may turn out to be a selector.
    held: Vec<u8>,
    // It is a custom property, whose value may hold braces.
    custom: bool,
    // It was too long to hold, so the rest is passed on as it comes.
    passing: bool,
    // The comment is before anything of a declaration, and is passed on too.
    leading: bool,
}

impl Recolor {
    pub(super) fn new(scheme: I2pColorScheme) -> Self {
        Self {
            scheme,
            within: Within::Plain,
            tail: BLANK,
            nested: 0,
            braces: 0,
            held: Vec::new(),
            custom: false,
            passing: false,
            leading: false,
        }
    }

    // The declarations of a `style` attribute, whose end ends the last.
    pub(super) fn attribute(scheme: I2pColorScheme, given: &str) -> String {
        let mut recolor = Self::new(scheme);
        let mut out = Vec::with_capacity(given.len());
        recolor.push(given.as_bytes(), &mut out);
        let whole = matches!(recolor.within, Within::Plain | Within::Slash) && recolor.nested == 0;
        if whole && !recolor.passing {
            declaration(scheme, &recolor.held, &mut out);
        } else {
            recolor.end(&mut out);
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    pub(super) fn push(&mut self, chunk: &[u8], out: &mut Vec<u8>) {
        for byte in chunk {
            self.byte(*byte, out);
        }
    }

    // The sheet ends. What it leaves open is passed on as it is.
    pub(super) fn end(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.held);
    }

    fn byte(&mut self, byte: u8, out: &mut Vec<u8>) {
        if self.leading {
            out.push(byte);
            self.read(byte);
            self.leading = matches!(self.within, Within::Comment { .. });
            return;
        }
        let first = self.held.is_empty() && !self.passing;
        if first && byte.is_ascii_whitespace() {
            out.push(byte);
            return;
        }
        if self.read(byte) {
            if byte == b'{' {
                out.extend_from_slice(&self.held);
            } else if !self.passing {
                declaration(self.scheme, &self.held, out);
            }
            out.push(byte);
            self.held.clear();
            (self.nested, self.braces) = (0, 0);
            (self.custom, self.passing) = (false, false);
            return;
        }
        if self.passing {
            out.push(byte);
            return;
        }
        self.held.push(byte);
        match self.held.as_slice() {
            b"--" => self.custom = true,
            b"/*" if matches!(self.within, Within::Comment { .. }) => {
                self.leading = true;
                out.append(&mut self.held);
            }
            held if held.len() > MAX_HELD => {
                self.passing = true;
                out.append(&mut self.held);
            }
            _ => {}
        }
    }

    // Take `byte` in, and tell whether it ends what was before it.
    fn read(&mut self, byte: u8) -> bool {
        if let Within::Slash = self.within {
            self.within = Within::Plain;
            if byte == b'*' {
                self.within = Within::Comment { star: false };
                self.tail = BLANK;
                return false;
            }
        }
        match self.within {
            Within::Plain | Within::Slash => return self.plain(byte),
            Within::Escape => self.within = Within::Plain,
            Within::Comment { star: true } if byte == b'/' => self.within = Within::Plain,
            Within::Comment { .. } => {
                self.within = Within::Comment { star: byte == b'*' };
            }
            Within::Text { quote, escaped } => {
                // A line that ends unescaped ends its text.
                let ends = byte == quote || matches!(byte, b'\n' | b'\r' | b'\x0c');
                self.within = if ends && !escaped {
                    Within::Plain
                } else {
                    Within::Text {
                        quote,
                        escaped: byte == b'\\' && !escaped,
                    }
                };
            }
            Within::Opening => match byte {
                b'"' | b'\'' => {
                    self.nested = self.nested.saturating_add(1);
                    self.within = Within::Text {
                        quote: byte,
                        escaped: false,
                    };
                }
                b')' => self.within = Within::Plain,
                _ if byte.is_ascii_whitespace() => {}
                _ => {
                    self.within = Within::Address {
                        escaped: byte == b'\\',
                    };
                }
            },
            Within::Address { escaped } => {
                self.within = if byte == b')' && !escaped {
                    Within::Plain
                } else {
                    Within::Address {
                        escaped: byte == b'\\' && !escaped,
                    }
                };
            }
        }
        false
    }

    fn plain(&mut self, byte: u8) -> bool {
        let [before, u, r, l] = self.tail;
        let opens_address = [u, r, l] == *b"url" && !in_name(before);
        self.tail = [u, r, l, byte.to_ascii_lowercase()];
        match byte {
            b'/' => self.within = Within::Slash,
            b'\\' => {
                self.within = Within::Escape;
                // What follows it is part of a name.
                self.tail = [b'_'; 4];
            }
            b'"' | b'\'' => {
                self.within = Within::Text {
                    quote: byte,
                    escaped: false,
                };
            }
            b'(' if opens_address => self.within = Within::Opening,
            b'(' | b'[' => self.nested = self.nested.saturating_add(1),
            b')' | b']' if self.nested > self.braces => self.nested -= 1,
            b'{' if self.custom || self.nested > 0 => {
                self.nested = self.nested.saturating_add(1);
                self.braces = self.braces.saturating_add(1);
            }
            b'}' if self.nested > 0 => {
                // One that nothing opened within a bracket ends nothing.
                if self.braces > 0 {
                    self.nested -= 1;
                    self.braces -= 1;
                }
            }
            b'{' | b'}' => return true,
            b';' => return self.nested == 0,
            _ => {}
        }
        false
    }
}

// The role of a property's colours, and whether it takes one colour alone.
fn property(name: &[u8]) -> Option<(Role, bool)> {
    PROPERTIES
        .iter()
        .find(|(named, ..)| name.eq_ignore_ascii_case(named.as_bytes()))
        .map(|(_, role, one)| (*role, *one))
}

// Every property that is brought to a scheme. Shadows and the colours of a
// browser's own controls are not.
const PROPERTIES: [(&str, Role, bool); 39] = [
    ("background", Role::Surface, false),
    ("background-color", Role::Surface, true),
    ("background-image", Role::Surface, false),
    ("color", Role::Ink, true),
    ("caret-color", Role::Ink, true),
    ("-webkit-text-fill-color", Role::Ink, true),
    ("-webkit-text-stroke-color", Role::Ink, true),
    ("text-decoration-color", Role::Ink, true),
    ("text-emphasis-color", Role::Ink, true),
    ("fill", Role::Ink, true),
    ("stroke", Role::Ink, true),
    ("border", Role::Line, false),
    ("border-color", Role::Line, true),
    ("border-top", Role::Line, false),
    ("border-top-color", Role::Line, true),
    ("border-right", Role::Line, false),
    ("border-right-color", Role::Line, true),
    ("border-bottom", Role::Line, false),
    ("border-bottom-color", Role::Line, true),
    ("border-left", Role::Line, false),
    ("border-left-color", Role::Line, true),
    ("border-block", Role::Line, false),
    ("border-block-color", Role::Line, true),
    ("border-block-start", Role::Line, false),
    ("border-block-start-color", Role::Line, true),
    ("border-block-end", Role::Line, false),
    ("border-block-end-color", Role::Line, true),
    ("border-inline", Role::Line, false),
    ("border-inline-color", Role::Line, true),
    ("border-inline-start", Role::Line, false),
    ("border-inline-start-color", Role::Line, true),
    ("border-inline-end", Role::Line, false),
    ("border-inline-end-color", Role::Line, true),
    ("outline", Role::Line, false),
    ("outline-color", Role::Line, true),
    ("column-rule", Role::Line, false),
    ("column-rule-color", Role::Line, true),
    ("-webkit-column-rule", Role::Line, false),
    ("-webkit-column-rule-color", Role::Line, true),
];

// What a function in a value is.
enum Function {
    Rgb,
    Hsl,
    // Its colour stops are within it.
    Gradient,
    Address,
    // A colour, or what may be one, that only the browser can work out.
    Unknown,
    Other,
}

impl Function {
    fn of(name: &[u8]) -> Self {
        let is = |names: &[&str]| {
            names
                .iter()
                .any(|named| name.eq_ignore_ascii_case(named.as_bytes()))
        };
        let gradient = name
            .len()
            .checked_sub(8)
            .and_then(|at| name.get(at..))
            .is_some_and(|end| end.eq_ignore_ascii_case(b"gradient"));
        if is(&["rgb", "rgba"]) {
            Self::Rgb
        } else if is(&["hsl", "hsla"]) {
            Self::Hsl
        } else if gradient || is(&["from", "to", "color-stop"]) {
            Self::Gradient
        } else if is(&["url"]) {
            Self::Address
        } else if is(&[
            "var",
            "attr",
            "lab",
            "lch",
            "oklab",
            "oklch",
            "hwb",
            "color",
            "color-mix",
            "light-dark",
        ]) {
            Self::Unknown
        } else {
            Self::Other
        }
    }
}

// Write the declaration `given`, without what ends it, in `scheme`.
fn declaration(scheme: I2pColorScheme, given: &[u8], out: &mut Vec<u8>) {
    if !brought(scheme, given, out) {
        out.extend_from_slice(given);
    }
}

// As `declaration`, where that changes anything. Nothing is written otherwise.
fn brought(scheme: I2pColorScheme, given: &[u8], out: &mut Vec<u8>) -> bool {
    let name = given.iter().take_while(|byte| in_name(**byte)).count();
    let (name, rest) = given.split_at(name);
    let Some((role, one)) = property(name) else {
        return false;
    };
    let blanks = after_blanks(rest, 0);
    if rest.get(blanks) != Some(&b':') {
        return false;
    }
    let (colon, value) = rest.split_at(blanks + 1);
    match values(value, role, scheme) {
        Values::Read(value) => {
            for part in [name, colon, &value] {
                out.extend_from_slice(part);
            }
            true
        }
        Values::Unknown if one => {
            let (alone, important) = split_important(value);
            if !is_one_unknown(alone) {
                return false;
            }
            // The first is for a browser that does not read the second.
            for part in [
                given,
                b";",
                name,
                b":oklch(from ",
                alone,
                turned(role, scheme),
                important,
            ] {
                out.extend_from_slice(part);
            }
            true
        }
        Values::Unknown => false,
    }
}

// The rest of a colour worked out from another, whose lightness goes as
// `Color::brought` takes it.
fn turned(role: Role, scheme: I2pColorScheme) -> &'static [u8] {
    match (role, scheme) {
        (Role::Surface | Role::Line, I2pColorScheme::Dark) | (Role::Ink, I2pColorScheme::Light) => {
            b" min(l, calc(1 - l)) c h)"
        }
        (Role::Surface | Role::Line, I2pColorScheme::Light) | (Role::Ink, I2pColorScheme::Dark) => {
            b" max(l, calc(1 - l)) c h)"
        }
    }
}

enum Values {
    // The value with its colours in the scheme.
    Read(Vec<u8>),
    // It holds a colour, or what may be one, that cannot be read here.
    Unknown,
}

// The colours in `value`, and all else in it as it is.
fn values(value: &[u8], role: Role, scheme: I2pColorScheme) -> Values {
    let mut out = Vec::with_capacity(value.len());
    let mut at = 0;
    while let Some(byte) = value.get(at).copied() {
        let rest = value.get(at..).unwrap_or_default();
        let run = |from: usize| {
            let rest = rest.get(from..).unwrap_or_default();
            from + rest.iter().take_while(|byte| in_name(**byte)).count()
        };
        // How many bytes are read, and the colour they are.
        let (used, color) = match byte {
            b'#' => {
                let end = run(1);
                (end, Color::hex(rest.get(1..end).unwrap_or_default()))
            }
            b'"' | b'\'' => (text_length(rest), None),
            b'/' if rest.starts_with(b"/*") => (comment_length(rest), None),
            b'\\' => (run(2), None),
            _ if in_name(byte) => {
                let end = run(0);
                let name = rest.get(..end).unwrap_or_default();
                match rest.get(end) {
                    Some(b'\\') => (end, None),
                    Some(b'(') => match Function::of(name) {
                        Function::Gradient => (end + 1, None),
                        Function::Unknown => return Values::Unknown,
                        function @ (Function::Address | Function::Other) => {
                            let raw = matches!(function, Function::Address);
                            (bracket_length(rest, end, raw).unwrap_or(rest.len()), None)
                        }
                        function @ (Function::Rgb | Function::Hsl) => {
                            let Some(used) = bracket_length(rest, end, false) else {
                                out.extend_from_slice(rest);
                                return Values::Read(out);
                            };
                            let inside = rest.get(end + 1..used - 1).unwrap_or_default();
                            let color = match function {
                                Function::Hsl => Color::hsl(inside),
                                _ => Color::rgb(inside),
                            };
                            if color.is_none() && is_worked_out(inside) {
                                return Values::Unknown;
                            }
                            (used, color)
                        }
                    },
                    _ => (end, Color::named(name)),
                }
            }
            _ => (1, None),
        };
        match color.and_then(|color| color.brought(role, scheme)) {
            Some(color) => out.extend_from_slice(color.as_bytes()),
            None => out.extend_from_slice(rest.get(..used).unwrap_or(rest)),
        }
        at += used.max(1);
    }
    Values::Read(out)
}

// A value outside a sheet, in `scheme`. None where it is that already, or
// cannot be read.
pub(super) fn value(given: &str, role: Role, scheme: I2pColorScheme) -> Option<String> {
    match values(given.as_bytes(), role, scheme) {
        Values::Read(out) if out != given.as_bytes() => String::from_utf8(out).ok(),
        Values::Read(_) | Values::Unknown => None,
    }
}

// Whether what is within a colour function is for the browser to work out: it
// holds another function, or another colour that it is made from.
fn is_worked_out(inside: &[u8]) -> bool {
    let inside = inside.trim_ascii_start();
    let from = inside.get(..5).unwrap_or_default();
    inside.contains(&b'(') || from.eq_ignore_ascii_case(b"from ")
}

// Whether `value` is one colour function and nothing else, one that `values`
// could not read.
fn is_one_unknown(value: &[u8]) -> bool {
    let name = value.iter().take_while(|byte| in_name(**byte)).count();
    let function = Function::of(value.get(..name).unwrap_or_default());
    value.get(name) == Some(&b'(')
        && matches!(function, Function::Rgb | Function::Hsl | Function::Unknown)
        && bracket_length(value, name, false) == Some(value.len())
}

// `value` without the blanks around it, and what makes it important apart.
fn split_important(value: &[u8]) -> (&[u8], &[u8]) {
    let value = value.trim_ascii();
    let important = value.iter().rposition(|byte| *byte == b'!').filter(|at| {
        let after = value.get(at + 1..).unwrap_or_default();
        after.trim_ascii().eq_ignore_ascii_case(b"important")
    });
    match important {
        Some(at) => {
            let (value, _) = value.split_at(at);
            (value.trim_ascii_end(), b"!important")
        }
        None => (value, b""),
    }
}

fn after_blanks(bytes: &[u8], at: usize) -> usize {
    let rest = bytes.get(at..).unwrap_or_default();
    at + rest
        .iter()
        .take_while(|byte| byte.is_ascii_whitespace())
        .count()
}

// How long the text that `bytes` start with is, with both its quotes.
fn text_length(bytes: &[u8]) -> usize {
    let mut escaped = false;
    for (at, byte) in bytes.iter().enumerate().skip(1) {
        if escaped {
            escaped = false;
        } else if *byte == b'\\' {
            escaped = true;
        } else if Some(byte) == bytes.first() {
            return at + 1;
        }
    }
    bytes.len()
}

// How long the comment that `bytes` start with is.
fn comment_length(bytes: &[u8]) -> usize {
    let inside = bytes.get(2..).unwrap_or_default();
    inside
        .windows(2)
        .position(|part| part == b"*/")
        .map_or(bytes.len(), |end| end + 4)
}

// How long `bytes` are up to the end of the bracket that is open at `open`,
// with it. None where it is not closed. What is in a `raw` one without quotes
// is an address, and no quote or bracket in it counts.
fn bracket_length(bytes: &[u8], open: usize, raw: bool) -> Option<usize> {
    let mut at = open + 1;
    let quoted = matches!(bytes.get(after_blanks(bytes, at)), Some(b'"' | b'\''));
    let raw = raw && !quoted;
    let mut nested = 1_u32;
    loop {
        let rest = bytes.get(at..)?;
        at += match rest.first()? {
            b'\\' => 2,
            b')' if nested == 1 => return Some(at + 1),
            _ if raw => 1,
            b')' => {
                nested -= 1;
                1
            }
            b'(' => {
                nested = nested.saturating_add(1);
                1
            }
            b'"' | b'\'' => text_length(rest),
            b'/' if rest.starts_with(b"/*") => comment_length(rest),
            _ => 1,
        };
    }
}

fn in_name(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_') || !byte.is_ascii()
}
