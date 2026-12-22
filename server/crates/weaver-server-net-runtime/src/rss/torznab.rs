// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What an indexer is asked for a torrent held here, and what it answers. The
// address of a request holds the indexer's key and what is searched for, and
// an answer holds links that may hold passkeys: nothing here is written to a
// log, and no error names any of it.

use std::sync::LazyLock;

use quick_xml::events::{BytesStart, Event};
use quick_xml::{Reader, XmlVersion};
use regex::Regex;
use reqwest::Url;
use weaver_server_torrent_store::torrents::indexers::{IndexerCaps, SearchIds};

use super::model::{FeedItem, parse_search_entries};

/// The most results of one search read.
pub const MAX_RESULTS: usize = 2000;

/// A kind of search an indexer may answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchKind {
    Any,
    Tv,
    Movie,
}

impl SearchKind {
    // As the protocol spells it.
    const fn code(self) -> &'static str {
        match self {
            Self::Any => "search",
            Self::Tv => "tvsearch",
            Self::Movie => "movie",
        }
    }

    // The element of an indexer's caps that says it answers this kind.
    fn of_caps(element: &str) -> Option<Self> {
        match element {
            "search" => Some(Self::Any),
            "tv-search" => Some(Self::Tv),
            "movie-search" => Some(Self::Movie),
            _ => None,
        }
    }
}

/// What an indexer is asked for one torrent.
#[derive(Clone, PartialEq, Eq)]
pub struct SearchQuery {
    pub kind: SearchKind,
    pub text: String,
    pub season: Option<String>,
    pub episode: Option<String>,
}

// Never what is searched for: it names a torrent held here.
impl std::fmt::Debug for SearchQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchQuery")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

/// Why an indexer's answer is of no use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerFault {
    /// It is not one of the protocol.
    Malformed,
    /// It lists more than [`MAX_RESULTS`].
    TooMany,
    /// It is that the key is wrong, or may not do this.
    Unauthorized,
    /// It is that too much was asked of it.
    RateLimited,
    /// It is another error.
    Refused,
}

/// One result of a search.
#[derive(Debug, Clone)]
pub struct SearchItem {
    pub item: FeedItem,
    /// The v1 hash of the torrent, when the indexer says it.
    pub v1: Option<[u8; 20]>,
}

fn regex(pattern: &str) -> Regex {
    Regex::new(pattern).expect("the pattern is a constant")
}

const VIDEO_EXTENSIONS: [&str; 13] = [
    "mkv", "mp4", "avi", "m4v", "ts", "m2ts", "wmv", "mov", "mpg", "mpeg", "webm", "flv", "vob",
];
const OTHER_EXTENSIONS: [&str; 11] = [
    "iso", "mp3", "flac", "m4a", "m4b", "ogg", "opus", "epub", "mobi", "azw3", "pdf",
];

// `The.Show.S01E02`, `The Show - S01.E02E03`, `The.Show.E05`.
static EPISODE: LazyLock<Regex> = LazyLock::new(|| {
    regex(r"(?i)^(.+?)[_.\s-]+(?:S(\d{1,4})[_.\s-]{0,3})?E(\d{1,4})(?:[^0-9pix]|$)")
});
// `The.Show.2024.01.31`.
static DAILY: LazyLock<Regex> = LazyLock::new(|| {
    regex(r"^(.+?)[_.\s-]+((?:19|20)\d{2})[_.\s-](\d{2})[_.\s-](\d{2})(?:[^0-9]|$)")
});
// `The.Show.S01`, `The Show Season 1`.
static SEASON: LazyLock<Regex> =
    LazyLock::new(|| regex(r"(?i)^(.+?)[\[(_.\s-]+S(?:eason)?\s*(\d{1,4})(?:[^0-9A-Z]|$)"));
// `The.Film.2020`, the last year when there is more than one.
static FILM: LazyLock<Regex> =
    LazyLock::new(|| regex(r"^(.+)-?[_.\s][\[(]?((?:18|19|20)\d{2})[)\]]?(?:[^0-9A-Za-z]|$)"));
// What the name of a video says and that of an album or a book does not.
static VIDEO: LazyLock<Regex> = LazyLock::new(|| {
    regex(
        r"(?i)\b(?:\d{3,4}[pi]|[xh][ .]?26[45]|hevc|avc|av1|xvid|divx|blu-?ray|b[dr]rip|web-?(?:dl|rip)|hdtv|dvd(?:rip|r|[59])?|remux|uhd)\b",
    )
});
static YEAR: LazyLock<Regex> = LazyLock::new(|| regex(r"\s*\b(?:19|20)\d{2}\b"));
static BRACKETED: LazyLock<Regex> = LazyLock::new(|| regex(r"\[[^\]]*\]|「[^」]*」|【[^】]*】"));
static SCENE_PREFIX: LazyLock<Regex> = LazyLock::new(|| regex(r"^[a-z0-9]{3,5}-"));

// `name` as it is searched for: with no bracketed tag, the separators of a
// release name as spaces.
fn cleaned(name: &str) -> String {
    let name = SCENE_PREFIX.replace(name, "");
    let name = BRACKETED.replace_all(&name, " ");
    name.split(|c: char| c.is_whitespace() || matches!(c, '.' | '_' | '(' | ')' | '[' | ']'))
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
        .trim_matches([' ', '-'])
        .to_owned()
}

// The title of a series: without its year, which indexers file it without,
// unless what is left names nothing.
fn series(title: &str) -> String {
    let title = cleaned(title);
    let bare = YEAR.replace_all(&title, "").trim().to_owned();
    if bare.chars().count() > 4 {
        bare
    } else {
        title
    }
}

fn number(digits: &str) -> String {
    let bare = digits.trim_start_matches('0');
    if bare.is_empty() { "0" } else { bare }.to_owned()
}

/// What to ask an indexer that answers `caps` for a torrent of `name`; None
/// when it answers no search this could be, or the name says nothing.
pub fn search_query(name: &str, caps: IndexerCaps) -> Option<SearchQuery> {
    if !caps.search {
        return None;
    }
    let is_one_of = |extensions: &[&str], extension: &str| {
        extensions
            .iter()
            .any(|media| media.eq_ignore_ascii_case(extension))
    };
    let (stem, video) = match name.rsplit_once('.') {
        Some((stem, extension)) if is_one_of(&VIDEO_EXTENSIONS, extension) => (stem, true),
        Some((stem, extension)) if is_one_of(&OTHER_EXTENSIONS, extension) => (stem, false),
        _ => (name, false),
    };
    let ask = |kind, text: String, season: Option<String>, episode: Option<String>| {
        (!text.is_empty()).then_some(SearchQuery {
            kind,
            text,
            season,
            episode,
        })
    };
    let typed = if caps.tv_search
        && let Some(found) = EPISODE.captures(stem)
    {
        let season = found.get(2).map(|season| number(season.as_str()));
        ask(
            SearchKind::Tv,
            series(&found[1]),
            season,
            Some(number(&found[3])),
        )
    } else if caps.tv_search
        && let Some(found) = DAILY.captures(stem)
    {
        ask(
            SearchKind::Tv,
            series(&found[1]),
            Some(found[2].to_owned()),
            Some(format!("{}/{}", &found[3], &found[4])),
        )
    } else if caps.tv_search
        && let Some(found) = SEASON.captures(stem)
    {
        ask(
            SearchKind::Tv,
            series(&found[1]),
            Some(number(&found[2])),
            None,
        )
    } else if caps.movie_search
        && (video || VIDEO.is_match(stem))
        && !EPISODE.is_match(stem)
        && !SEASON.is_match(stem)
        && let Some(found) = FILM.captures(stem)
    {
        let title = cleaned(&found[1]);
        (!title.is_empty())
            .then(|| {
                ask(
                    SearchKind::Movie,
                    format!("{title} {}", &found[2]),
                    None,
                    None,
                )
            })
            .flatten()
    } else {
        None
    };
    typed.or_else(|| {
        let text = cleaned(stem);
        // A name that is all tags is searched for as it is.
        let text = if text.is_empty() {
            stem.trim().to_owned()
        } else {
            text
        };
        ask(SearchKind::Any, text, None, None)
    })
}

fn request(base: &str, key: Option<&str>, kind: &str) -> Option<Url> {
    let mut url = Url::parse(base).ok()?;
    let mut query = url.query_pairs_mut();
    query.append_pair("t", kind);
    if let Some(key) = key {
        query.append_pair("apikey", key);
    }
    drop(query);
    Some(url)
}

/// Where an indexer says what it answers. It holds the key: never a log's.
pub fn caps_request(base: &str, key: Option<&str>) -> Option<Url> {
    request(base, key, "caps")
}

/// Where `query` is answered, within `categories` when there are any. It
/// holds the key and what is searched for: never a log's.
pub fn search_request(
    base: &str,
    key: Option<&str>,
    categories: &[u32],
    query: &SearchQuery,
) -> Option<Url> {
    let mut url = request(base, key, query.kind.code())?;
    let mut pairs = url.query_pairs_mut();
    pairs.append_pair("q", &query.text);
    if let Some(season) = &query.season {
        pairs.append_pair("season", season);
    }
    if let Some(episode) = &query.episode {
        pairs.append_pair("ep", episode);
    }
    if !categories.is_empty() {
        let categories: Vec<_> = categories.iter().map(u32::to_string).collect();
        pairs.append_pair("cat", &categories.join(","));
    }
    drop(pairs);
    Some(url)
}

fn local(name: &str) -> &str {
    name.rsplit(':').next().unwrap_or(name)
}

fn attribute(element: &BytesStart<'_>, wanted: &str) -> Result<Option<String>, AnswerFault> {
    for attribute in element.attributes() {
        let attribute = attribute.map_err(|_| AnswerFault::Malformed)?;
        if local(attribute.key.as_ref()).eq_ignore_ascii_case(wanted) {
            return attribute
                .normalized_value(XmlVersion::Implicit1_0)
                .map(|value| Some(value.into_owned()))
                .map_err(|_| AnswerFault::Malformed);
        }
    }
    Ok(None)
}

// What the error element of an answer says, by its code.
fn error_of(element: &BytesStart<'_>) -> Result<AnswerFault, AnswerFault> {
    let code = attribute(element, "code")?.and_then(|code| code.trim().parse::<u32>().ok());
    Ok(match code {
        Some(100..=199) => AnswerFault::Unauthorized,
        // The request limit, and the download limit.
        Some(429 | 500 | 501) => AnswerFault::RateLimited,
        _ => AnswerFault::Refused,
    })
}

// Hands each element of `xml` its opening finds to `visit`, by its name in
// lower case with no prefix, the first one first.
fn each_element(
    xml: &[u8],
    mut visit: impl FnMut(&str, &BytesStart<'_>) -> Result<Visit, AnswerFault>,
) -> Result<(), AnswerFault> {
    let mut reader = Reader::from_reader(xml);
    let mut buffer = Vec::new();
    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Eof) => return Ok(()),
            Ok(Event::Start(element) | Event::Empty(element)) => {
                let name = element.name();
                let name = local(name.as_ref()).to_ascii_lowercase();
                match visit(&name, &element)? {
                    Visit::On => {}
                    Visit::Enough => return Ok(()),
                }
            }
            Ok(_) => {}
            Err(_) => return Err(AnswerFault::Malformed),
        }
        buffer.clear();
    }
}

enum Visit {
    On,
    Enough,
}

// Checks that the first element of `xml` is one of `roots`, and not an error.
fn check_root(xml: &[u8], roots: &[&str]) -> Result<(), AnswerFault> {
    let mut found = false;
    each_element(xml, |name, element| {
        if name == "error" {
            return Err(error_of(element)?);
        }
        found = roots.contains(&name);
        Ok(Visit::Enough)
    })?;
    if found {
        Ok(())
    } else {
        Err(AnswerFault::Malformed)
    }
}

/// What an indexer's caps say it answers.
pub fn parse_caps(xml: &[u8]) -> Result<IndexerCaps, AnswerFault> {
    check_root(xml, &["caps"])?;
    let mut caps = IndexerCaps::default();
    each_element(xml, |name, element| {
        let Some(kind) = SearchKind::of_caps(name) else {
            return Ok(Visit::On);
        };
        let available = attribute(element, "available")?
            .is_some_and(|available| available.trim().eq_ignore_ascii_case("yes"));
        let params = attribute(element, "supportedparams")?.unwrap_or_default();
        let takes = |id: &str| {
            params
                .split(',')
                .any(|param| param.trim().eq_ignore_ascii_case(id))
        };
        let ids = SearchIds {
            tvdb: takes("tvdbid"),
            tmdb: takes("tmdbid"),
            imdb: takes("imdbid"),
            tvmaze: takes("tvmazeid"),
        };
        match kind {
            SearchKind::Any => caps.search = available,
            SearchKind::Tv => (caps.tv_search, caps.tv_ids) = (available, ids),
            SearchKind::Movie => {
                caps.movie_search = available;
                caps.movie_ids = SearchIds {
                    tvdb: false,
                    tvmaze: false,
                    ..ids
                };
            }
        }
        Ok(Visit::On)
    })?;
    Ok(caps)
}

// Whether `xml` opens more than `most` results, by its tags alone.
fn lists_more_than(xml: &[u8], most: usize) -> bool {
    xml.split(|byte| *byte == b'<')
        .skip(1)
        .filter(|tag| {
            let end = tag
                .iter()
                .position(|byte| byte.is_ascii_whitespace() || matches!(byte, b'>' | b'/'))
                .unwrap_or(tag.len());
            let name = tag[..end].rsplit(|byte| *byte == b':').next();
            name.is_some_and(|name| {
                name.eq_ignore_ascii_case(b"item") || name.eq_ignore_ascii_case(b"entry")
            })
        })
        .nth(most)
        .is_some()
}

/// The results of a search, no more than [`MAX_RESULTS`]: a longer answer is
/// refused before any of it is read.
pub fn parse_results(xml: &[u8]) -> Result<Vec<SearchItem>, AnswerFault> {
    if lists_more_than(xml, MAX_RESULTS) {
        return Err(AnswerFault::TooMany);
    }
    check_root(xml, &["rss", "rdf", "feed"])?;
    parse_search_entries(xml).map_err(|_| AnswerFault::Malformed)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: IndexerCaps = IndexerCaps {
        search: true,
        tv_search: true,
        movie_search: true,
        tv_ids: SearchIds {
            tvdb: false,
            tmdb: false,
            imdb: false,
            tvmaze: false,
        },
        movie_ids: SearchIds {
            tvdb: false,
            tmdb: false,
            imdb: false,
            tvmaze: false,
        },
    };

    fn asked(name: &str, caps: IndexerCaps) -> (SearchKind, String, String) {
        let query = search_query(name, caps).unwrap();
        let place = [query.season, query.episode]
            .map(Option::unwrap_or_default)
            .join("x");
        (query.kind, query.text, place)
    }

    #[test]
    fn a_name_is_asked_for_by_what_it_names() {
        use SearchKind::{Any, Movie, Tv};
        for (name, kind, text, place) in [
            ("The.Show.S01E02.1080p.WEB-DL-GRP", Tv, "The Show", "1x2"),
            ("The.Show.2020.S10E123.mkv", Tv, "The Show", "10x123"),
            ("Lost.2004.S02E03.720p", Tv, "Lost 2004", "2x3"),
            ("The Show - S01E02E03 [1080p]", Tv, "The Show", "1x2"),
            ("The.Show.2024.01.31.720p", Tv, "The Show", "2024x01/31"),
            ("The.Show.S03.1080p.BluRay", Tv, "The Show", "3x"),
            ("The Show Season 4 (1080p)", Tv, "The Show", "4x"),
            (
                "A.Film.2020.1080p.BluRay.x264-GRP",
                Movie,
                "A Film 2020",
                "x",
            ),
            ("Tag.2049.2017.2160p.mkv", Movie, "Tag 2049 2017", "x"),
            ("An Album (2019) [FLAC]", Any, "An Album 2019", "x"),
            ("abc-some_thing.v1.2", Any, "some thing v1 2", "x"),
            ("[only.tags]", Any, "[only.tags]", "x"),
        ] {
            assert_eq!(
                asked(name, ALL),
                (kind, text.into(), place.into()),
                "{name}"
            );
        }
    }

    // A kind of search the indexer does not answer is not asked of it.
    #[test]
    fn a_kind_the_caps_do_not_list_is_not_asked_for() {
        let plain = IndexerCaps {
            search: true,
            ..IndexerCaps::default()
        };
        for name in [
            "The.Show.S01E02.720p",
            "The.Show.S01.720p",
            "Film.2020.720p",
        ] {
            assert_eq!(asked(name, plain).0, SearchKind::Any, "{name}");
        }
        assert_eq!(
            asked("The.Show.S01E02.720p", plain).1,
            "The Show S01E02 720p"
        );
        let none = IndexerCaps {
            search: false,
            ..ALL
        };
        assert_eq!(search_query("The.Show.S01E02", none), None);
        assert_eq!(search_query(" ", ALL), None);
    }

    #[test]
    fn a_request_holds_what_the_protocol_names() {
        let query = search_query("A&B Show.S01E02", ALL).unwrap();
        let url = search_request("http://h:9/1/api", Some("k y"), &[5000, 5040], &query);
        assert_eq!(
            url.unwrap().as_str(),
            "http://h:9/1/api?t=tvsearch&apikey=k+y&q=A%26B+Show&season=1&ep=2&cat=5000%2C5040"
        );
        let url = caps_request("https://h/api", None).unwrap();
        assert_eq!(url.as_str(), "https://h/api?t=caps");
        assert!(!format!("{query:?}").contains("Show"));
    }

    #[test]
    fn caps_say_which_searches_and_ids_are_taken() {
        let caps = parse_caps(
            br#"<?xml version="1.0"?><caps><server title="x"/><searching>
              <search available="yes" supportedParams="q"/>
              <tv-search available="yes" supportedParams="q,season,ep,tvdbid,imdbid"/>
              <movie-search available="no" supportedParams="q,tmdbid"/>
              </searching></caps>"#,
        )
        .unwrap();
        assert!(caps.search && caps.tv_search && !caps.movie_search);
        assert!(caps.tv_ids.tvdb && caps.tv_ids.imdb && !caps.tv_ids.tmdb);
        assert!(caps.movie_ids.tmdb);
    }

    #[test]
    fn an_answer_that_is_an_error_says_which() {
        use AnswerFault::{Malformed, RateLimited, Refused, Unauthorized};
        for (body, fault) in [
            (
                r#"<error code="100" description="Incorrect"/>"#,
                Unauthorized,
            ),
            (r#"<error code="500" description="Limit"/>"#, RateLimited),
            (r#"<error code="201" description="Wrong"/>"#, Refused),
            (r#"<error/>"#, Refused),
            ("<html><body>no</body></html>", Malformed),
            ("not xml", Malformed),
            ("", Malformed),
        ] {
            assert_eq!(parse_caps(body.as_bytes()).unwrap_err(), fault, "{body}");
            assert_eq!(parse_results(body.as_bytes()).unwrap_err(), fault, "{body}");
        }
        assert_eq!(
            parse_results(b"<rss><channel><item></wrong></rss>").unwrap_err(),
            Malformed
        );
    }

    #[test]
    fn results_are_counted_before_they_are_read() {
        let body = |count: usize, item: &str| {
            format!("<rss><channel>{}</channel></rss>", item.repeat(count)).into_bytes()
        };
        let item = "<item><guid>g</guid></item>";
        assert_eq!(
            parse_results(&body(MAX_RESULTS, item)).unwrap().len(),
            MAX_RESULTS
        );
        for item in [item, "<x:ITEM\n>", "<entry/>"] {
            assert_eq!(
                parse_results(&body(MAX_RESULTS + 1, item)).unwrap_err(),
                AnswerFault::TooMany
            );
        }
    }

    // The size an indexer states in an element or an attribute is taken
    // where its enclosure says none, or 0.
    #[test]
    fn a_result_says_its_size_and_hash() {
        let results = parse_results(
            br#"<rss xmlns:torznab="t"><channel>
              <item><title>a</title><guid>g1</guid><size>300</size>
                <enclosure url="http://h/dl/1" length="0" type="application/x-bittorrent"/>
                <torznab:attr name="infohash" value="00112233445566778899AABBCCDDEEFF00112233"/>
              </item>
              <item><title>b</title><guid>g2</guid>
                <enclosure url="http://h/dl/2" length="400" type="application/x-bittorrent"/>
                <torznab:attr name="infohash" value="nonsense"/>
              </item></channel></rss>"#,
        )
        .unwrap();
        assert_eq!(results[0].item.size_bytes, Some(300));
        assert_eq!(results[0].v1.unwrap()[..3], [0x00, 0x11, 0x22]);
        assert_eq!(results[1].item.size_bytes, Some(400));
        assert_eq!(results[1].v1, None);
    }
}
