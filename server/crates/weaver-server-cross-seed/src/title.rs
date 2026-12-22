// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a torrent's name is compared by: its letters and digits, whatever
// their case, their accents and what is between them. Two names of one key
// may be of the same files, which the matcher tells. Nothing in a name is
// read for what it means.

/// The most of a name that is read. What is past it is no part of its key.
pub const MAX_NAME_BYTES: usize = 1024;

/// The key of `name`; None for a name with no letter or digit.
pub fn title_key(name: &str) -> Option<String> {
    let mut key = String::new();
    for ch in stem(bounded(name)).chars() {
        // An accent may be spelled as a character of its own.
        if ch.is_alphanumeric() {
            fold(ch, &mut key);
        }
    }
    (!key.is_empty()).then_some(key)
}

fn bounded(name: &str) -> &str {
    &name[..name.floor_char_boundary(MAX_NAME_BYTES)]
}

/// `name` without what it ends in as a file's does: a torrent of one file is
/// named with it, and announced without. That is what follows the last dot
/// when it is three or four letters, or those and one digit. A longer word,
/// and one with more digits, are part of the name.
pub fn stem(name: &str) -> &str {
    let name = name.trim_end();
    let name = match name.rsplit_once('.') {
        Some((stem, "torrent")) => stem,
        _ => name,
    };
    match name.rsplit_once('.') {
        Some((stem, last))
            if (3..=4).contains(&last.len())
                && last.bytes().all(|byte| byte.is_ascii_alphanumeric())
                && last.bytes().filter(u8::is_ascii_digit).count() <= 1 =>
        {
            stem
        }
        _ => name,
    }
}

// `ch` in lower case, a Latin letter without its accent.
fn fold(ch: char, into: &mut String) {
    for ch in ch.to_lowercase() {
        let plain = match ch {
            'à'..='å' | 'ā' | 'ă' | 'ą' => "a",
            'æ' => "ae",
            'ç' | 'ć' | 'ĉ' | 'ċ' | 'č' => "c",
            'ď' | 'đ' | 'ð' => "d",
            'è'..='ë' | 'ē' | 'ĕ' | 'ė' | 'ę' | 'ě' => "e",
            'ĝ' | 'ğ' | 'ġ' | 'ģ' => "g",
            'ì'..='ï' | 'ĩ' | 'ī' | 'ĭ' | 'į' | 'ı' => "i",
            'ĺ' | 'ļ' | 'ľ' | 'ł' => "l",
            'ñ' | 'ń' | 'ņ' | 'ň' => "n",
            'ò'..='ö' | 'ø' | 'ō' | 'ŏ' | 'ő' => "o",
            'œ' => "oe",
            'ŕ' | 'ř' => "r",
            'ś' | 'ŝ' | 'ş' | 'š' | 'ș' => "s",
            'ß' => "ss",
            'ţ' | 'ť' | 'ț' => "t",
            'ù'..='ü' | 'ũ' | 'ū' | 'ŭ' | 'ů' | 'ű' | 'ų' => "u",
            'ý' | 'ÿ' => "y",
            'ź' | 'ż' | 'ž' => "z",
            // An accent spelled as a character of its own.
            '\u{300}'..='\u{36f}' => "",
            _ => {
                into.push(ch);
                continue;
            }
        };
        into.push_str(plain);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str) -> String {
        title_key(name).unwrap_or_else(|| panic!("{name} has a key"))
    }

    #[test]
    fn names_that_differ_in_case_accents_and_separators_key_alike() {
        for (is, alike) in [
            (
                "silverhorizons01e021080pwebgrp",
                &[
                    "Silver.Horizon.S01E02.1080p.WEB-GRP",
                    "silver horizon s01e02 1080p web grp",
                    "Silver_Horizon_-_S01E02_[1080p]_(WEB)-GRP",
                    "[Silver] Horizon - S01 - E02 1080p WEB GRP",
                    "Silver.Horizon.S01E02.1080p.WEB-GRP.mkv",
                    "Silver.Horizon.S01E02.1080p.WEB-GRP.torrent",
                    "Silver.Horizon.S01E02.1080p.WEB-GRP.mkv.torrent",
                ][..],
            ),
            (
                "pokefilm1998",
                &[
                    "Pok\u{e9}film.1998",
                    "Poke\u{301}film 1998",
                    "POKEFILM (1998)",
                ],
            ),
            (
                "bobsbook",
                &["Bob's Book", "Bobs.Book.epub", "BOB’S BOOK.m4b"],
            ),
            ("片2020", &["片.2020", "片 (2020)"]),
            ("tool1264", &["tool-1.2.64", "Tool 1.2.64"]),
        ] {
            for name in alike {
                assert_eq!(key(name), is, "{name}");
            }
        }
    }

    // Whatever the letters and digits mean: no part of a name is left out or
    // told from the rest.
    #[test]
    fn names_that_differ_in_any_letter_or_digit_key_apart() {
        let names = [
            "Silver.Horizon.S01E02.1080p.WEB-GRP",
            "Silver.Horizon.S01E03.1080p.WEB-GRP",
            "Silver.Horizon.S02E02.1080p.WEB-GRP",
            "Silver.Horizon.S01E02.2160p.WEB-GRP",
            "Silver.Horizon.S01E02.1080p.WEB-OTHER",
            "Silver.Horizon.S01E02.PROPER.1080p.WEB-GRP",
            "Silver.Horizon.2019.S01E02.1080p.WEB-GRP",
            "[Group] Silver.Horizon.S01E02.1080p.WEB-GRP",
            "Silver.Horizon.1x02.1080p.WEB-GRP",
            "Silver.Horizons.S01E02.1080p.WEB-GRP",
            "Silver.Horizon.S01",
            "Silver.Horizon.S02",
            "Silver.Horizon.2019",
            "Silver.Horizon.2020",
            "Silver.Horizon",
            "system-12.1.0-amd64-netinst.iso",
            "system-12.2.0-amd64-netinst.iso",
            "tool-1.2",
            "tool-1.3",
        ];
        for (at, one) in names.iter().enumerate() {
            for other in &names[at + 1..] {
                assert_ne!(key(one), key(other), "{one}, {other}");
            }
        }
    }

    #[test]
    fn an_odd_or_long_name_is_bounded() {
        for name in ["", " ", "...", "[]", "-", "'", "&", ".mkv", "\u{301}"] {
            assert_eq!(title_key(name), None, "{name:?}");
        }
        for name in [
            "a".repeat(5_000_000),
            "é".repeat(2_000_000),
            ".mkv".repeat(1_000_000),
        ] {
            assert!(key(&name).len() <= MAX_NAME_BYTES);
        }
        let long = "x".repeat(MAX_NAME_BYTES);
        assert_eq!(key(&long), key(&format!("{long} and more")));
        // A cut within a character takes none of it.
        assert_eq!(key(&format!("{}é", &long[1..])), long[1..]);
    }
}
