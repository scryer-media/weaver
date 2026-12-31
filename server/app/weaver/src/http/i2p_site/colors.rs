// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Reads a colour as a page or a style sheet writes it, and brings it to a
// light or a dark scheme by its lightness. Its hue and how colourful it is
// stay.

use weaver_server_api::proxies::I2pColorScheme;

// What a colour is for, which says which way it goes in a scheme.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Role {
    // What is behind something: dark in a dark scheme.
    Surface,
    // What is read: light in a dark scheme.
    Ink,
    // What parts one surface from another. It goes with them, but not so far
    // that it is lost on them.
    Line,
}

// The lightness a white surface has once it is dark, that of #181a1b, and
// black ink once it is light, that of #e8e6e3.
const DARK_SURFACE: f64 = 0.1;
const LIGHT_INK: f64 = 0.9;
// And a black surface once it is light, that of #fafafa, and white ink once it
// is dark, that of #1a1a1a.
const LIGHT_SURFACE: f64 = 250.0 / 255.0;
const DARK_INK: f64 = 26.0 / 255.0;
// How dark and how light a line is at most.
const DARKEST_LINE: f64 = 0.25;
const LIGHTEST_LINE: f64 = 0.75;
// How saturated a surface or a line is before it is eased, and how much of
// what is over that it keeps.
const SATURATED: f64 = 0.6;
const EASED: f64 = 0.5;

// Red, green and blue from 0 to 255, and how opaque it is from 0 to 1.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Color {
    pub(super) red: f64,
    pub(super) green: f64,
    pub(super) blue: f64,
    pub(super) alpha: f64,
}

// The hue in turns, the saturation and the lightness, each from 0 to 1.
struct Hsl {
    hue: f64,
    saturation: f64,
    lightness: f64,
}

// One part of a colour function.
#[derive(Clone, Copy)]
enum Part {
    Number(f64),
    // A hundredth of what is written.
    Percent(f64),
    // In turns.
    Angle(f64),
}

impl Color {
    fn opaque(red: u8, green: u8, blue: u8) -> Self {
        Self {
            red: red.into(),
            green: green.into(),
            blue: blue.into(),
            alpha: 1.0,
        }
    }

    // The colour a name means, in either case.
    pub(super) fn named(name: &[u8]) -> Option<Self> {
        let at = NAMED
            .binary_search_by(|(named, ..)| {
                let given = name.iter().map(u8::to_ascii_lowercase);
                named.bytes().cmp(given)
            })
            .ok()?;
        let (_, red, green, blue) = NAMED.get(at)?;
        Some(Self::opaque(*red, *green, *blue))
    }

    // What follows a `#`: three, four, six or eight digits.
    pub(super) fn hex(digits: &[u8]) -> Option<Self> {
        let digit = |at: usize| {
            let digit = char::from(*digits.get(at)?).to_digit(16)?;
            u8::try_from(digit).ok()
        };
        let one = |at: usize| Some(digit(at)? * 17);
        let two = |at: usize| Some(digit(at)? * 16 + digit(at + 1)?);
        let (red, green, blue, alpha) = match digits.len() {
            3 => (one(0)?, one(1)?, one(2)?, 255),
            4 => (one(0)?, one(1)?, one(2)?, one(3)?),
            6 => (two(0)?, two(2)?, two(4)?, 255),
            8 => (two(0)?, two(2)?, two(4)?, two(6)?),
            _ => return None,
        };
        Some(Self {
            alpha: f64::from(alpha) / 255.0,
            ..Self::opaque(red, green, blue)
        })
    }

    // `rgb(…)` or `rgba(…)`, by what is within its brackets.
    pub(super) fn rgb(within: &[u8]) -> Option<Self> {
        let ([red, green, blue], alpha) = parts(within)?;
        let channel = |part: Part| match part {
            Part::Number(value) => Some(value.clamp(0.0, 255.0)),
            Part::Percent(value) => Some((value * 255.0).clamp(0.0, 255.0)),
            Part::Angle(_) => None,
        };
        Some(Self {
            red: channel(red)?,
            green: channel(green)?,
            blue: channel(blue)?,
            alpha,
        })
    }

    // `hsl(…)` or `hsla(…)`, by what is within its brackets.
    pub(super) fn hsl(within: &[u8]) -> Option<Self> {
        let ([hue, saturation, lightness], alpha) = parts(within)?;
        let hue = match hue {
            Part::Number(degrees) => degrees / 360.0,
            Part::Angle(turns) => turns,
            Part::Percent(_) => return None,
        };
        let share = |part: Part| match part {
            Part::Number(value) => Some((value / 100.0).clamp(0.0, 1.0)),
            Part::Percent(value) => Some(value.clamp(0.0, 1.0)),
            Part::Angle(_) => None,
        };
        let hsl = Hsl {
            hue: hue.rem_euclid(1.0),
            saturation: share(saturation)?,
            lightness: share(lightness)?,
        };
        Some(Self::of(&hsl, alpha))
    }

    fn of(hsl: &Hsl, alpha: f64) -> Self {
        let most = hsl.saturation * hsl.lightness.min(1.0 - hsl.lightness);
        let channel = |from: f64| {
            let at = (from + hsl.hue * 12.0).rem_euclid(12.0);
            let off = (at - 3.0).min(9.0 - at).clamp(-1.0, 1.0);
            (hsl.lightness - most * off) * 255.0
        };
        Self {
            red: channel(0.0),
            green: channel(8.0),
            blue: channel(4.0),
            alpha,
        }
    }

    fn to_hsl(self) -> Hsl {
        let (red, green, blue) = (self.red / 255.0, self.green / 255.0, self.blue / 255.0);
        let most = red.max(green).max(blue);
        let least = red.min(green).min(blue);
        let chroma = most - least;
        let lightness = (most + least) / 2.0;
        let hue = if chroma <= 0.0 {
            0.0
        } else if most <= red {
            (green - blue) / chroma
        } else if most <= green {
            (blue - red) / chroma + 2.0
        } else {
            (red - green) / chroma + 4.0
        };
        Hsl {
            hue: (hue / 6.0).rem_euclid(1.0),
            saturation: saturation(chroma, lightness),
            lightness,
        }
    }

    // What this is in `scheme`, as a sheet writes it. None where it is that
    // already, so that it stays as the site wrote it.
    pub(super) fn brought(self, role: Role, scheme: I2pColorScheme) -> Option<String> {
        let mut hsl = self.to_hsl();
        let chroma = hsl.saturation * (1.0 - (2.0 * hsl.lightness - 1.0).abs());
        let lightness = brought(hsl.lightness, role, scheme);
        // By how colourful it is, and not by its saturation, which is high in
        // what is all but white or black.
        if (lightness - hsl.lightness).abs() > f64::EPSILON {
            hsl.saturation = saturation(chroma, lightness);
            hsl.lightness = lightness;
        }
        match role {
            Role::Surface | Role::Line if hsl.saturation > SATURATED => {
                hsl.saturation = SATURATED + (hsl.saturation - SATURATED) * EASED;
            }
            Role::Surface | Role::Line | Role::Ink => {}
        }
        let to = Self::of(&hsl, self.alpha);
        (to.bytes() != self.bytes()).then(|| to.written())
    }

    fn bytes(self) -> [u8; 3] {
        // It is held to a byte, so nothing of it is lost but its fraction.
        [self.red, self.green, self.blue].map(|part| part.round().clamp(0.0, 255.0) as u8)
    }

    fn written(self) -> String {
        let [red, green, blue] = self.bytes();
        if self.alpha >= 1.0 {
            format!("#{red:02x}{green:02x}{blue:02x}")
        } else {
            let alpha = (self.alpha * 1000.0).round() / 1000.0;
            format!("rgba({red}, {green}, {blue}, {alpha})")
        }
    }
}

fn saturation(chroma: f64, lightness: f64) -> f64 {
    let most = 1.0 - (2.0 * lightness - 1.0).abs();
    if most <= f64::EPSILON {
        0.0
    } else {
        (chroma / most).clamp(0.0, 1.0)
    }
}

// Where a lightness goes. What is on the right side of the middle stays, and
// the other half is turned over onto it, down to `DARK_SURFACE` and the like.
fn brought(lightness: f64, role: Role, scheme: I2pColorScheme) -> f64 {
    let darker = |base: f64| {
        if lightness <= 0.5 {
            lightness
        } else {
            base + (1.0 - lightness) * 2.0 * (0.5 - base)
        }
    };
    let lighter = |base: f64| {
        if lightness >= 0.5 {
            lightness
        } else {
            0.5 + (0.5 - lightness) * 2.0 * (base - 0.5)
        }
    };
    match (role, scheme) {
        (Role::Surface, I2pColorScheme::Dark) => darker(DARK_SURFACE),
        (Role::Line, I2pColorScheme::Dark) => darker(DARK_SURFACE).max(DARKEST_LINE),
        (Role::Ink, I2pColorScheme::Dark) => lighter(LIGHT_INK),
        (Role::Surface, I2pColorScheme::Light) => lighter(LIGHT_SURFACE),
        (Role::Line, I2pColorScheme::Light) => lighter(LIGHT_SURFACE).min(LIGHTEST_LINE),
        (Role::Ink, I2pColorScheme::Light) => darker(DARK_INK),
    }
}

// The three parts of a colour function and its alpha: with a comma between
// each, or with blanks and a `/` before the alpha.
fn parts(within: &[u8]) -> Option<([Part; 3], f64)> {
    let within = std::str::from_utf8(within).ok()?;
    let (first, alpha) = if within.contains(',') {
        let mut parts = within.split(',');
        let first = [
            part(parts.next()?)?,
            part(parts.next()?)?,
            part(parts.next()?)?,
        ];
        let alpha = parts.next();
        if parts.next().is_some() {
            return None;
        }
        (first, alpha)
    } else {
        let (first, alpha) = match within.split_once('/') {
            Some((first, alpha)) => (first, Some(alpha)),
            None => (within, None),
        };
        let mut parts = first.split_ascii_whitespace();
        let first = [
            part(parts.next()?)?,
            part(parts.next()?)?,
            part(parts.next()?)?,
        ];
        if parts.next().is_some() {
            return None;
        }
        (first, alpha)
    };
    let alpha = match alpha.map(part) {
        None => 1.0,
        Some(Some(Part::Number(value) | Part::Percent(value))) => value.clamp(0.0, 1.0),
        Some(Some(Part::Angle(_)) | None) => return None,
    };
    Some((first, alpha))
}

fn part(given: &str) -> Option<Part> {
    let given = given.trim_ascii();
    let unit = given
        .rfind(|c: char| c.is_ascii_digit())
        .and_then(|last| last.checked_add(1))?;
    let (value, unit) = given.split_at_checked(unit)?;
    let value = number(value)?;
    let is = |name: &str| unit.eq_ignore_ascii_case(name);
    if unit.is_empty() {
        Some(Part::Number(value))
    } else if unit == "%" {
        Some(Part::Percent(value / 100.0))
    } else if is("deg") {
        Some(Part::Angle(value / 360.0))
    } else if is("grad") {
        Some(Part::Angle(value / 400.0))
    } else if is("rad") {
        Some(Part::Angle(value / std::f64::consts::TAU))
    } else if is("turn") {
        Some(Part::Angle(value))
    } else {
        None
    }
}

// A number as a sheet writes one, which has a digit at its end and after a dot.
fn number(given: &str) -> Option<f64> {
    let written = given
        .bytes()
        .all(|byte| byte.is_ascii_digit() || matches!(byte, b'+' | b'-' | b'.' | b'e' | b'E'));
    if !written || given.contains(".e") || given.contains(".E") {
        return None;
    }
    given.parse().ok().filter(|value: &f64| value.is_finite())
}

// Every colour that has a name, in the order of those.
const NAMED: [(&str, u8, u8, u8); 148] = [
    ("aliceblue", 0xf0, 0xf8, 0xff),
    ("antiquewhite", 0xfa, 0xeb, 0xd7),
    ("aqua", 0x00, 0xff, 0xff),
    ("aquamarine", 0x7f, 0xff, 0xd4),
    ("azure", 0xf0, 0xff, 0xff),
    ("beige", 0xf5, 0xf5, 0xdc),
    ("bisque", 0xff, 0xe4, 0xc4),
    ("black", 0x00, 0x00, 0x00),
    ("blanchedalmond", 0xff, 0xeb, 0xcd),
    ("blue", 0x00, 0x00, 0xff),
    ("blueviolet", 0x8a, 0x2b, 0xe2),
    ("brown", 0xa5, 0x2a, 0x2a),
    ("burlywood", 0xde, 0xb8, 0x87),
    ("cadetblue", 0x5f, 0x9e, 0xa0),
    ("chartreuse", 0x7f, 0xff, 0x00),
    ("chocolate", 0xd2, 0x69, 0x1e),
    ("coral", 0xff, 0x7f, 0x50),
    ("cornflowerblue", 0x64, 0x95, 0xed),
    ("cornsilk", 0xff, 0xf8, 0xdc),
    ("crimson", 0xdc, 0x14, 0x3c),
    ("cyan", 0x00, 0xff, 0xff),
    ("darkblue", 0x00, 0x00, 0x8b),
    ("darkcyan", 0x00, 0x8b, 0x8b),
    ("darkgoldenrod", 0xb8, 0x86, 0x0b),
    ("darkgray", 0xa9, 0xa9, 0xa9),
    ("darkgreen", 0x00, 0x64, 0x00),
    ("darkgrey", 0xa9, 0xa9, 0xa9),
    ("darkkhaki", 0xbd, 0xb7, 0x6b),
    ("darkmagenta", 0x8b, 0x00, 0x8b),
    ("darkolivegreen", 0x55, 0x6b, 0x2f),
    ("darkorange", 0xff, 0x8c, 0x00),
    ("darkorchid", 0x99, 0x32, 0xcc),
    ("darkred", 0x8b, 0x00, 0x00),
    ("darksalmon", 0xe9, 0x96, 0x7a),
    ("darkseagreen", 0x8f, 0xbc, 0x8f),
    ("darkslateblue", 0x48, 0x3d, 0x8b),
    ("darkslategray", 0x2f, 0x4f, 0x4f),
    ("darkslategrey", 0x2f, 0x4f, 0x4f),
    ("darkturquoise", 0x00, 0xce, 0xd1),
    ("darkviolet", 0x94, 0x00, 0xd3),
    ("deeppink", 0xff, 0x14, 0x93),
    ("deepskyblue", 0x00, 0xbf, 0xff),
    ("dimgray", 0x69, 0x69, 0x69),
    ("dimgrey", 0x69, 0x69, 0x69),
    ("dodgerblue", 0x1e, 0x90, 0xff),
    ("firebrick", 0xb2, 0x22, 0x22),
    ("floralwhite", 0xff, 0xfa, 0xf0),
    ("forestgreen", 0x22, 0x8b, 0x22),
    ("fuchsia", 0xff, 0x00, 0xff),
    ("gainsboro", 0xdc, 0xdc, 0xdc),
    ("ghostwhite", 0xf8, 0xf8, 0xff),
    ("gold", 0xff, 0xd7, 0x00),
    ("goldenrod", 0xda, 0xa5, 0x20),
    ("gray", 0x80, 0x80, 0x80),
    ("green", 0x00, 0x80, 0x00),
    ("greenyellow", 0xad, 0xff, 0x2f),
    ("grey", 0x80, 0x80, 0x80),
    ("honeydew", 0xf0, 0xff, 0xf0),
    ("hotpink", 0xff, 0x69, 0xb4),
    ("indianred", 0xcd, 0x5c, 0x5c),
    ("indigo", 0x4b, 0x00, 0x82),
    ("ivory", 0xff, 0xff, 0xf0),
    ("khaki", 0xf0, 0xe6, 0x8c),
    ("lavender", 0xe6, 0xe6, 0xfa),
    ("lavenderblush", 0xff, 0xf0, 0xf5),
    ("lawngreen", 0x7c, 0xfc, 0x00),
    ("lemonchiffon", 0xff, 0xfa, 0xcd),
    ("lightblue", 0xad, 0xd8, 0xe6),
    ("lightcoral", 0xf0, 0x80, 0x80),
    ("lightcyan", 0xe0, 0xff, 0xff),
    ("lightgoldenrodyellow", 0xfa, 0xfa, 0xd2),
    ("lightgray", 0xd3, 0xd3, 0xd3),
    ("lightgreen", 0x90, 0xee, 0x90),
    ("lightgrey", 0xd3, 0xd3, 0xd3),
    ("lightpink", 0xff, 0xb6, 0xc1),
    ("lightsalmon", 0xff, 0xa0, 0x7a),
    ("lightseagreen", 0x20, 0xb2, 0xaa),
    ("lightskyblue", 0x87, 0xce, 0xfa),
    ("lightslategray", 0x77, 0x88, 0x99),
    ("lightslategrey", 0x77, 0x88, 0x99),
    ("lightsteelblue", 0xb0, 0xc4, 0xde),
    ("lightyellow", 0xff, 0xff, 0xe0),
    ("lime", 0x00, 0xff, 0x00),
    ("limegreen", 0x32, 0xcd, 0x32),
    ("linen", 0xfa, 0xf0, 0xe6),
    ("magenta", 0xff, 0x00, 0xff),
    ("maroon", 0x80, 0x00, 0x00),
    ("mediumaquamarine", 0x66, 0xcd, 0xaa),
    ("mediumblue", 0x00, 0x00, 0xcd),
    ("mediumorchid", 0xba, 0x55, 0xd3),
    ("mediumpurple", 0x93, 0x70, 0xdb),
    ("mediumseagreen", 0x3c, 0xb3, 0x71),
    ("mediumslateblue", 0x7b, 0x68, 0xee),
    ("mediumspringgreen", 0x00, 0xfa, 0x9a),
    ("mediumturquoise", 0x48, 0xd1, 0xcc),
    ("mediumvioletred", 0xc7, 0x15, 0x85),
    ("midnightblue", 0x19, 0x19, 0x70),
    ("mintcream", 0xf5, 0xff, 0xfa),
    ("mistyrose", 0xff, 0xe4, 0xe1),
    ("moccasin", 0xff, 0xe4, 0xb5),
    ("navajowhite", 0xff, 0xde, 0xad),
    ("navy", 0x00, 0x00, 0x80),
    ("oldlace", 0xfd, 0xf5, 0xe6),
    ("olive", 0x80, 0x80, 0x00),
    ("olivedrab", 0x6b, 0x8e, 0x23),
    ("orange", 0xff, 0xa5, 0x00),
    ("orangered", 0xff, 0x45, 0x00),
    ("orchid", 0xda, 0x70, 0xd6),
    ("palegoldenrod", 0xee, 0xe8, 0xaa),
    ("palegreen", 0x98, 0xfb, 0x98),
    ("paleturquoise", 0xaf, 0xee, 0xee),
    ("palevioletred", 0xdb, 0x70, 0x93),
    ("papayawhip", 0xff, 0xef, 0xd5),
    ("peachpuff", 0xff, 0xda, 0xb9),
    ("peru", 0xcd, 0x85, 0x3f),
    ("pink", 0xff, 0xc0, 0xcb),
    ("plum", 0xdd, 0xa0, 0xdd),
    ("powderblue", 0xb0, 0xe0, 0xe6),
    ("purple", 0x80, 0x00, 0x80),
    ("rebeccapurple", 0x66, 0x33, 0x99),
    ("red", 0xff, 0x00, 0x00),
    ("rosybrown", 0xbc, 0x8f, 0x8f),
    ("royalblue", 0x41, 0x69, 0xe1),
    ("saddlebrown", 0x8b, 0x45, 0x13),
    ("salmon", 0xfa, 0x80, 0x72),
    ("sandybrown", 0xf4, 0xa4, 0x60),
    ("seagreen", 0x2e, 0x8b, 0x57),
    ("seashell", 0xff, 0xf5, 0xee),
    ("sienna", 0xa0, 0x52, 0x2d),
    ("silver", 0xc0, 0xc0, 0xc0),
    ("skyblue", 0x87, 0xce, 0xeb),
    ("slateblue", 0x6a, 0x5a, 0xcd),
    ("slategray", 0x70, 0x80, 0x90),
    ("slategrey", 0x70, 0x80, 0x90),
    ("snow", 0xff, 0xfa, 0xfa),
    ("springgreen", 0x00, 0xff, 0x7f),
    ("steelblue", 0x46, 0x82, 0xb4),
    ("tan", 0xd2, 0xb4, 0x8c),
    ("teal", 0x00, 0x80, 0x80),
    ("thistle", 0xd8, 0xbf, 0xd8),
    ("tomato", 0xff, 0x63, 0x47),
    ("turquoise", 0x40, 0xe0, 0xd0),
    ("violet", 0xee, 0x82, 0xee),
    ("wheat", 0xf5, 0xde, 0xb3),
    ("white", 0xff, 0xff, 0xff),
    ("whitesmoke", 0xf5, 0xf5, 0xf5),
    ("yellow", 0xff, 0xff, 0x00),
    ("yellowgreen", 0x9a, 0xcd, 0x32),
];
