// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a search source answers: a feed, whose items are results. An answer
// holds links that may hold passkeys: nothing here is written to a log, and
// no error names any of it.

use quick_xml::events::{BytesStart, Event};
use quick_xml::{Reader, XmlVersion};

use super::model::{FeedItem, parse_search_entries};

/// The most results of one search read.
pub const MAX_RESULTS: usize = 2000;

/// Why a source's answer is of no use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerFault {
    /// It is not a feed.
    Malformed,
    /// It lists more than [`MAX_RESULTS`].
    TooMany,
    /// It is that the secret is wrong, or may not do this.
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
    /// The hash of the torrent, when the source says it.
    pub hash: Option<SaidHash>,
}

/// A torrent's hash, as a source says it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaidHash {
    /// Its v1 hash, or the first bytes of its v2 one.
    Short([u8; 20]),
    V2([u8; 32]),
}

impl SaidHash {
    // The hash `text` is, in hex.
    pub(super) fn read(text: &str) -> Option<Self> {
        let digits = text.trim().as_bytes();
        match digits.len() {
            40 => from_hex(digits).map(Self::Short),
            64 => from_hex(digits).map(Self::V2),
            _ => None,
        }
    }
}

fn from_hex<const N: usize>(digits: &[u8]) -> Option<[u8; N]> {
    let mut hash = [0; N];
    for (byte, digits) in hash.iter_mut().zip(digits.as_chunks::<2>().0) {
        let [high, low] = digits.map(|digit| char::from(digit).to_digit(16));
        *byte = u8::try_from(high? * 16 + low?).ok()?;
    }
    Some(hash)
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

// Checks that the first element of `xml` is a feed's, and not an error.
fn check_root(xml: &[u8]) -> Result<(), AnswerFault> {
    let mut reader = Reader::from_reader(xml);
    let mut buffer = Vec::new();
    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Start(element) | Event::Empty(element)) => {
                let name = element.name();
                return match local(name.as_ref()).to_ascii_lowercase().as_str() {
                    "rss" | "rdf" | "feed" => Ok(()),
                    "error" => Err(error_of(&element)?),
                    _ => Err(AnswerFault::Malformed),
                };
            }
            Ok(Event::Eof) | Err(_) => return Err(AnswerFault::Malformed),
            Ok(_) => {}
        }
        buffer.clear();
    }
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
    check_root(xml)?;
    parse_search_entries(xml).map_err(|_| AnswerFault::Malformed)
}

#[cfg(test)]
mod tests {
    use super::*;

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

    // The size a source states in an element or an attribute is taken
    // where its enclosure says none, or 0.
    #[test]
    fn a_result_says_its_size_and_hash() {
        let results = parse_results(
            br#"<rss xmlns:x="t"><channel>
              <item><title>a</title><guid>g1</guid><size>300</size>
                <enclosure url="http://h/dl/1" length="0" type="application/x-bittorrent"/>
                <x:attr name="infohash" value="00112233445566778899AABBCCDDEEFF00112233"/>
              </item>
              <item><title>b</title><guid>g2</guid>
                <enclosure url="http://h/dl/2" length="400" type="application/x-bittorrent"/>
                <x:attr name="infohash" value="nonsense"/>
              </item></channel></rss>"#,
        )
        .unwrap();
        assert_eq!(results[0].item.size_bytes, Some(300));
        assert_eq!(
            results[0].hash,
            SaidHash::read("00112233445566778899aabbccddeeff00112233")
        );
        assert_eq!(results[1].item.size_bytes, Some(400));
        assert_eq!(results[1].hash, None);
        assert_eq!(
            SaidHash::read(&"0a".repeat(20)),
            Some(SaidHash::Short([10; 20]))
        );
        assert_eq!(
            SaidHash::read(&"0A".repeat(32)),
            Some(SaidHash::V2([10; 32]))
        );
        for none in ["", "0a", "+a".repeat(20).as_str(), "é".repeat(20).as_str()] {
            assert_eq!(SaidHash::read(none), None, "{none}");
        }
    }
}
