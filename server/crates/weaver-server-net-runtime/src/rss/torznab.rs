// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What an indexer is asked for a torrent held here, and what it answers. The
// address of a request holds the indexer's key and what is searched for, and
// an answer holds links that may hold passkeys: nothing here is written to a
// log, and no error names any of it.

use quick_xml::events::{BytesStart, Event};
use quick_xml::{Reader, XmlVersion};
use reqwest::Url;
use weaver_server_torrent_store::torrents::indexers::IndexerCaps;
use weaver_server_torrent_store::torrents::title_key::stem;

use super::model::{FeedItem, parse_search_entries};

/// The most results of one search read.
pub const MAX_RESULTS: usize = 2000;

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

/// The words an indexer is asked for a torrent of `name`: that name, with
/// what separates its words as spaces and nothing left out but the ending of
/// a file. None when there are none.
pub fn search_words(name: &str) -> Option<String> {
    // Marks an indexer may read as an operator of its own search.
    let apart = |ch: char| {
        ch.is_whitespace()
            || (ch.is_ascii_punctuation() && ch != '\'')
            || matches!(ch, '【' | '】' | '「' | '」')
    };
    let words: Vec<_> = stem(name)
        .split(apart)
        .filter(|word| !word.is_empty())
        .collect();
    (!words.is_empty()).then(|| words.join(" "))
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

/// Where a search for `words` is answered, within `categories` when there are
/// any. It holds the key and what is searched for: never a log's.
pub fn search_request(
    base: &str,
    key: Option<&str>,
    categories: &[u32],
    words: &str,
) -> Option<Url> {
    let mut url = request(base, key, "search")?;
    let mut pairs = url.query_pairs_mut();
    pairs.append_pair("q", words);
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
        if name == "search" {
            caps.search = attribute(element, "available")?
                .is_some_and(|available| available.trim().eq_ignore_ascii_case("yes"));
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

    // The whole name, whatever its words mean.
    #[test]
    fn a_name_is_asked_for_as_it_is_held() {
        for (name, words) in [
            (
                "The.Show.S01E02.1080p.WEB-DL-GRP",
                "The Show S01E02 1080p WEB DL GRP",
            ),
            ("The.Show.2020.S10E123.mkv", "The Show 2020 S10E123"),
            ("The Show - S01 [1080p]", "The Show S01 1080p"),
            ("A.Film.2020.BluRay-GRP", "A Film 2020 BluRay GRP"),
            ("An Album (2019) [FLAC]", "An Album 2019 FLAC"),
            ("[Group] Bob's_thing.v1.2", "Group Bob's thing v1 2"),
            ("system-12.1.0-amd64.iso", "system 12 1 0 amd64"),
            ("【片】.2020", "片 2020"),
        ] {
            assert_eq!(search_words(name).as_deref(), Some(words), "{name}");
        }
        for name in ["", " ", "...", "[]"] {
            assert_eq!(search_words(name), None, "{name:?}");
        }
    }

    #[test]
    fn a_request_holds_what_the_protocol_names() {
        let url = search_request(
            "http://h:9/1/api",
            Some("k y"),
            &[5000, 5040],
            "A&B Show S01",
        );
        assert_eq!(
            url.unwrap().as_str(),
            "http://h:9/1/api?t=search&apikey=k+y&q=A%26B+Show+S01&cat=5000%2C5040"
        );
        let url = search_request("https://h/api", None, &[], "A");
        assert_eq!(url.unwrap().as_str(), "https://h/api?t=search&q=A");
        let url = caps_request("https://h/api", None).unwrap();
        assert_eq!(url.as_str(), "https://h/api?t=caps");
    }

    #[test]
    fn caps_say_whether_words_are_searched_for() {
        for (available, search) in [("yes", true), ("no", false)] {
            let caps = format!(
                r#"<?xml version="1.0"?><caps><server title="x"/><searching>
                   <search available="{available}" supportedParams="q"/>
                   <tv-search available="yes" supportedParams="q,season,ep"/>
                   </searching></caps>"#
            );
            assert_eq!(parse_caps(caps.as_bytes()).unwrap().search, search);
        }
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
