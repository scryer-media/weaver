// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a release's name says it is, apart from how it was made: the title,
// and the season, the episodes, the day or the year. Two names of one key may
// be of the same files, and two of different keys are not. The group, the
// resolution, the source and the codec are left out: files that differ in
// them differ in length, which the matcher compares.

/// The most of a name that is read. What is past it is no part of its key.
pub const MAX_NAME_BYTES: usize = 1024;

/// What a name says a release is.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TitleKey {
    // The letters and digits of the title, in lower case and unaccented.
    title: String,
    part: TitlePart,
}

/// Which part of its title a release is.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TitlePart {
    /// The name says none.
    Whole,
    /// A film, or anything else named by its year.
    Year(u16),
    /// Whole seasons.
    Seasons(Vec<u16>),
    /// Episodes of a season, or of a series that has none.
    Episodes {
        season: Option<u16>,
        episodes: Vec<u16>,
    },
    /// The episode of a day.
    Day { year: u16, month: u16, day: u16 },
}

impl TitleKey {
    /// The key of `name`; None for a name with no letter or digit.
    pub fn of(name: &str) -> Option<Self> {
        let words = words(stem(bounded(name)));
        let of = |title: &[Word], part| {
            let title = joined(title);
            (!title.is_empty()).then_some(Self { title, part })
        };
        // The first word is always the title's: `1917`, `24`, `S01E02.mkv`.
        for at in 1..words.len() {
            if let Some(part) = series_part(&words[at..]) {
                // A series is named with its year or without.
                let title = &words[..at];
                let bare: Vec<_> = title
                    .iter()
                    .filter(|word| year(&word.text).is_none())
                    .cloned()
                    .collect();
                let named = joined(&bare).chars().count() > 4;
                return of(if named { &bare } else { title }, part);
            }
        }
        let made = (1..words.len()).find(|&at| tells_how_made(&words[at..]));
        let years =
            |from: usize, to: usize| (from..to).filter_map(|at| Some((at, year(&words[at].text)?)));
        // The last year before what tells how it was made: a title may hold
        // one of its own.
        let titled = made.unwrap_or(words.len());
        let dated = years(1, titled).next_back();
        match dated.or_else(|| years(titled, words.len()).next()) {
            Some((at, year)) => of(&words[..at.min(titled)], TitlePart::Year(year)),
            None => of(&words[..titled], TitlePart::Whole),
        }
    }

    /// The key as bytes, one spelling each.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.title.len() + 16);
        let numbers = |bytes: &mut Vec<u8>, numbers: &[u16]| {
            for number in numbers {
                bytes.extend(number.to_be_bytes());
            }
        };
        match &self.part {
            TitlePart::Whole => bytes.push(0),
            TitlePart::Year(year) => {
                bytes.push(1);
                numbers(&mut bytes, &[*year]);
            }
            TitlePart::Seasons(seasons) => {
                bytes.push(2);
                bytes.extend((seasons.len() as u64).to_be_bytes());
                numbers(&mut bytes, seasons);
            }
            TitlePart::Episodes { season, episodes } => {
                bytes.push(if season.is_some() { 3 } else { 4 });
                numbers(&mut bytes, season.as_slice());
                bytes.extend((episodes.len() as u64).to_be_bytes());
                numbers(&mut bytes, episodes);
            }
            TitlePart::Day { year, month, day } => {
                bytes.push(5);
                numbers(&mut bytes, &[*year, *month, *day]);
            }
        }
        bytes.extend(self.title.as_bytes());
        bytes
    }
}

// A word of a name, in lower case, and what is between it and the last.
#[derive(Debug, Clone)]
struct Word {
    text: String,
    gap: Gap,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gap {
    // No dash.
    Apart,
    // A dash among other things: ` - `.
    Spaced,
    // A dash and nothing else.
    Joined,
}

fn bounded(name: &str) -> &str {
    &name[..name.floor_char_boundary(MAX_NAME_BYTES)]
}

const EXTENSIONS: [&str; 25] = [
    "torrent", "mkv", "mp4", "avi", "m4v", "ts", "m2ts", "wmv", "mov", "mpg", "mpeg", "webm",
    "flv", "vob", "iso", "mp3", "flac", "m4a", "m4b", "ogg", "opus", "epub", "mobi", "azw3", "pdf",
];

// `name` without the extensions of a file.
fn stem(mut name: &str) -> &str {
    while let Some((stem, extension)) = name.trim_end().rsplit_once('.')
        && EXTENSIONS
            .iter()
            .any(|known| known.eq_ignore_ascii_case(extension))
    {
        name = stem;
    }
    name
}

// The words of `name`, without the tags in brackets it begins with: the group
// that made it. A name that is only those is read whole.
fn words(name: &str) -> Vec<Word> {
    let mut rest = name.trim_start();
    while let Some(close) = match rest.chars().next() {
        Some('[') => Some(']'),
        Some('【') => Some('】'),
        Some('「') => Some('」'),
        _ => None,
    } && let Some((_, after)) = rest.split_once(close)
    {
        rest = after.trim_start();
    }
    let words = split(rest);
    if words.is_empty() { split(name) } else { words }
}

fn split(name: &str) -> Vec<Word> {
    let mut words: Vec<Word> = Vec::new();
    let mut text = String::new();
    let (mut between, mut dashes) = (0_usize, 0_usize);
    // The space ends the last word.
    for ch in name.chars().chain([' ']) {
        match ch {
            '&' => text.push_str("and"),
            // `Bob's` and `Bobs` are one title.
            '\'' | '’' | '`' => {}
            ch if ch.is_alphanumeric() => fold(ch, &mut text),
            ch => {
                if !text.is_empty() {
                    let gap = match (between, dashes) {
                        (_, 0) => Gap::Apart,
                        (1, _) => Gap::Joined,
                        _ => Gap::Spaced,
                    };
                    let text = std::mem::take(&mut text);
                    words.push(Word { text, gap });
                    (between, dashes) = (0, 0);
                }
                between += 1;
                dashes += usize::from(ch == '-');
            }
        }
    }
    words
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

// A title is compared without its spaces: `Spider-Man` is also `Spiderman`.
fn joined(words: &[Word]) -> String {
    words.iter().map(|word| word.text.as_str()).collect()
}

// The digits `text` begins with, at most `most` of them, and what follows.
fn digits(text: &str, most: usize) -> Option<(u16, &str)> {
    let end = text
        .bytes()
        .take_while(u8::is_ascii_digit)
        .take(most + 1)
        .count();
    if end == 0 || end > most {
        return None;
    }
    Some((text[..end].parse().ok()?, &text[end..]))
}

fn number(text: &str, most: usize) -> Option<u16> {
    digits(text, most).and_then(|(number, rest)| rest.is_empty().then_some(number))
}

fn year(text: &str) -> Option<u16> {
    (text.len() == 4)
        .then(|| number(text, 4))
        .flatten()
        .filter(|year| (1800..2100).contains(year))
}

// The season, episodes or day that `words` begin with.
fn series_part(words: &[Word]) -> Option<TitlePart> {
    let (first, rest) = words.split_first()?;
    let text = first.text.as_str();
    if let Some(year) = year(text)
        && let [month, day, ..] = rest
        && month.text.len() == 2
        && day.text.len() == 2
        && let Some(month) = number(&month.text, 2).filter(|month| (1..=12).contains(month))
        && let Some(day) = number(&day.text, 2).filter(|day| (1..=31).contains(day))
    {
        return Some(TitlePart::Day { year, month, day });
    }
    // `1x02`
    if let Some((season, after)) = digits(text, 2)
        && let Some(episode) = after.strip_prefix('x')
        && episode.len() >= 2
        && let Some(episode) = number(episode, 3)
    {
        return Some(TitlePart::Episodes {
            season: Some(season),
            episodes: vec![episode],
        });
    }
    // `E05`, of a series with no seasons.
    if let Some(mut episodes) = episodes_of(text) {
        more_episodes(&mut episodes, rest);
        return Some(TitlePart::Episodes {
            season: None,
            episodes,
        });
    }
    // `S01`, `S01E02`, `Season 1`, `Season01`.
    let (season, after, rest) = if text == "season" {
        let (next, rest) = rest.split_first()?;
        (number(&next.text, 4)?, "", rest)
    } else {
        let numbered = text
            .strip_prefix("season")
            .or_else(|| text.strip_prefix('s'))?;
        let (season, after) = digits(numbered, 4)?;
        (season, after, rest)
    };
    if !after.is_empty() {
        let mut episodes = episodes_of(after)?;
        more_episodes(&mut episodes, rest);
        return Some(TitlePart::Episodes {
            season: Some(season),
            episodes,
        });
    }
    // `S01.E02`, `Season 1 Episode 2`.
    let apart = match rest {
        [word, episode, after @ ..] if word.text == "episode" => {
            number(&episode.text, 4).map(|episode| (vec![episode], after))
        }
        [word, after @ ..] => episodes_of(&word.text).map(|episodes| (episodes, after)),
        [] => None,
    };
    if let Some((mut episodes, after)) = apart {
        more_episodes(&mut episodes, after);
        return Some(TitlePart::Episodes {
            season: Some(season),
            episodes,
        });
    }
    // `S01-S03`, `S01-03`; what follows ` - ` with no `S` is a title.
    let mut seasons = vec![season];
    for word in rest {
        let (numbered, goes_on) = match word.text.strip_prefix('s') {
            Some(numbered) => (numbered, word.gap != Gap::Apart),
            None => (word.text.as_str(), word.gap == Gap::Joined),
        };
        match number(numbered, 2) {
            Some(season) if goes_on => seasons.push(season),
            _ => break,
        }
    }
    Some(TitlePart::Seasons(seasons))
}

// The episodes of `e02`, `e02e03` and `e02v2`; None for any other word.
fn episodes_of(mut text: &str) -> Option<Vec<u16>> {
    let mut episodes = Vec::new();
    while let Some(after) = text.strip_prefix('e')
        && let Some((episode, rest)) = digits(after, 4)
    {
        episodes.push(episode);
        text = rest;
    }
    // What is left may be the version of a release, and no more.
    let whole = text.is_empty()
        || text
            .strip_prefix('v')
            .is_some_and(|v| number(v, 1).is_some());
    (whole && !episodes.is_empty()).then_some(episodes)
}

// The episodes that go on from the last word: `-E03`, `.E03`, `-03`. A bare
// number after ` - ` begins the title of the episode.
fn more_episodes(episodes: &mut Vec<u16>, rest: &[Word]) {
    for word in rest {
        if let Some(more) = episodes_of(&word.text) {
            episodes.extend(more);
        } else if word.gap == Gap::Joined
            && word.text.len() >= 2
            && let Some(episode) = number(&word.text, 3)
        {
            episodes.push(episode);
        } else {
            break;
        }
    }
}

// Whether `words` begin with one that tells how a release was made: its
// resolution, its source or its codec.
fn tells_how_made(words: &[Word]) -> bool {
    let Some((first, rest)) = words.split_first() else {
        return false;
    };
    let next = rest.first().map(|word| word.text.as_str());
    if let Some((_, scan)) = digits(&first.text, 4)
        && matches!(scan, "p" | "i")
        && first.text.len() >= 4
    {
        return true;
    }
    match first.text.as_str() {
        "h" | "x" => matches!(next, Some("264" | "265")),
        "blu" => next == Some("ray"),
        "web" | "webrip" | "webdl" | "bluray" | "bd" | "bdrip" | "brrip" | "bdremux" | "hdtv"
        | "pdtv" | "sdtv" | "dvd" | "dvdr" | "dvdrip" | "dvd5" | "dvd9" | "remux" | "uhd"
        | "4k" | "x264" | "x265" | "h264" | "h265" | "hevc" | "avc" | "av1" | "xvid" | "divx" => {
            true
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str) -> TitleKey {
        TitleKey::of(name).unwrap_or_else(|| panic!("{name} has a key"))
    }

    #[test]
    fn a_release_keys_alike_however_it_is_named_or_made() {
        for alike in [
            &[
                "The.Show.S01E02.1080p.WEB-DL.H264-GRP",
                "The Show S01E02 720p HDTV x265-OTHER",
                "the_show_s01e02_2160p-grp.mkv",
                "[Group] The Show - S01E02 [1080p]",
                "The.Show.S01.E02.PROPER.1080p.BluRay-GRP",
                "The.Show.2019.S01E02.1080p-GRP",
                "The Show - 1x02 - Its Name",
                "The Show Season 1 Episode 2",
                "The.Show.S01E02v2.1080p",
            ][..],
            &[
                "A.Film.2020.1080p.BluRay.x264-GRP",
                "A Film (2020) [2160p] [WEB]",
                "A.Film.2020.PROPER.REPACK.UHD.BluRay.2160p-OTHER.mkv",
                "A Film 1080p 2020",
                "a-film-2020-dvdrip-grp",
            ],
            &[
                "The.Show.S02.1080p.WEB-DL-GRP",
                "The Show S02 COMPLETE 720p",
                "The Show Season 2",
                "The.Show.Season02.2160p",
            ],
            &[
                "The.Show.S01E02E03.1080p-GRP",
                "The.Show.S01E02-E03.720p",
                "The Show S01E02-03",
            ],
            &[
                "The.Show.S01E05.11.Something.1080p-GRP",
                "The Show - S01E05 - 11 Something [1080p]",
                "The Show S01E05 - 11 - Something",
                "The_Show_-_S01E05_-_11_Something",
                "The.Show.S01E05.1080p-GRP",
            ],
            &[
                "The.Show.S02.10.Something.1080p-GRP",
                "The Show S02 - 10 Something [1080p]",
                "The.Show.S02.1080p-GRP",
            ],
            &[
                "The.Show.S01E05E06.1080p-GRP",
                "The Show - S01E05-E06 - 11 Something",
                "The Show S01E05-06 - 11 Something",
                "The Show S01E05 - E06",
            ],
            &[
                "The.Show.S01-S02.1080p-GRP",
                "The Show S01-02",
                "The Show S01 - S02",
            ],
            &["The.Show.2024.01.31.1080p-GRP", "The Show 2024-01-31 720p"],
            &["Bob's.Film.1999", "Bobs Film 1999", "BOB’S FILM (1999)"],
            &["Spider-Film.2002", "Spider Film 2002", "Spiderfilm.2002"],
            &[
                "Pok\u{e9}film.1998",
                "Poke\u{301}film 1998",
                "Pokefilm.1998",
            ],
            &["You.&.Me.2010", "You and Me 2010"],
            &["Some.Title.1080p.WEB-A", "Some Title 720p BluRay-B"],
        ] {
            for name in alike {
                assert_eq!(key(name), key(alike[0]), "{name}");
                assert_eq!(key(name).to_bytes(), key(alike[0]).to_bytes());
            }
        }
    }

    #[test]
    fn another_part_or_title_keys_apart() {
        let names = [
            "The.Show.S01E02.1080p-GRP",
            "The.Show.S01E03.1080p-GRP",
            "The.Show.S02E02.1080p-GRP",
            "The.Show.S01E02E03.1080p-GRP",
            "The.Show.S01.1080p-GRP",
            "The.Show.S01-S03.1080p-GRP",
            "The.Show.S02.1080p-GRP",
            "The.Show.E02.1080p-GRP",
            "The.Show.2024.01.31.1080p-GRP",
            "The.Show.2024.02.01.1080p-GRP",
            "The.Show.2024.1080p-GRP",
            "The.Show.2023.1080p-GRP",
            "The.Show.1080p-GRP",
            "The.Shows.S01E02.1080p-GRP",
            "Blade.Film.2049.2017.1080p-GRP",
            "Blade.Film.2017.1080p-GRP",
            "system-12.1.0-amd64-netinst.iso",
            "system-12.2.0-amd64-netinst.iso",
        ];
        for (at, one) in names.iter().enumerate() {
            for other in &names[at + 1..] {
                assert_ne!(key(one), key(other), "{one}, {other}");
                assert_ne!(key(one).to_bytes(), key(other).to_bytes());
            }
        }
    }

    // A number that begins a name is its title, and one of the title is not
    // taken for the year.
    #[test]
    fn the_parts_of_a_name_are_told_from_its_title() {
        let is = |name: &str, title: &str, part| {
            assert_eq!(
                key(name),
                TitleKey {
                    title: title.to_owned(),
                    part
                },
                "{name}"
            );
        };
        is("1917.2019.1080p", "1917", TitlePart::Year(2019));
        is("2012.1080p", "2012", TitlePart::Whole);
        is(
            "1923.S01E01",
            "1923",
            TitlePart::Episodes {
                season: Some(1),
                episodes: vec![1],
            },
        );
        is(
            "Blade.Film.2049.2017.1080p",
            "bladefilm2049",
            TitlePart::Year(2017),
        );
        is("Se7en.1995", "se7en", TitlePart::Year(1995));
        is("S01E02.mkv", "s01e02", TitlePart::Whole);
        is("Show S01-S03", "show", TitlePart::Seasons(vec![1, 3]));
        is("片.2020", "片", TitlePart::Year(2020));
        is("[Group]", "group", TitlePart::Whole);
        is("Clip.1920x1080", "clip1920x1080", TitlePart::Whole);
    }

    #[test]
    fn an_odd_or_long_name_is_bounded() {
        for name in ["", " ", "...", "[]", "[", "-", "'", ".mkv", "\u{301}"] {
            assert_eq!(TitleKey::of(name), None, "{name:?}");
        }
        for name in [
            "a".repeat(5_000_000),
            "é".repeat(2_000_000),
            "[a]".repeat(1_000_000),
            ".mkv".repeat(1_000_000),
            format!("Show.S01{}", "E01".repeat(1_000_000)),
            format!("Show S99999E99999 {}", "2020 ".repeat(1_000_000)),
        ] {
            let bytes = TitleKey::of(&name).map_or(0, |key| key.to_bytes().len());
            assert!(bytes <= 2 * MAX_NAME_BYTES, "{bytes}");
        }
        let long = "x".repeat(MAX_NAME_BYTES);
        assert_eq!(key(&long), key(&format!("{long}.S01E02")));
        // A cut within a character takes none of it.
        assert!(TitleKey::of(&format!("{}é", "x".repeat(MAX_NAME_BYTES - 1))).is_some());
    }
}
