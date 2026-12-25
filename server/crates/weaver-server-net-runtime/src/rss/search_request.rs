// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The request a search source is asked with: what the operator wrote, with
// what is searched for and the source's secret put where it says. Nothing
// else is added to it. A filled request holds the secret: it is not written
// to a log, and no error here names any part of one.

use bytes::Bytes;
use http::header::{
    CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, HOST, HeaderMap, HeaderName, HeaderValue,
    PROXY_AUTHORIZATION, TE, TRAILER, TRANSFER_ENCODING, UPGRADE,
};
use reqwest::Url;
use weaver_server_torrent_store::torrents::search_sources::{SearchHeader, SearchMethod};
use weaver_server_webhook_message::Escape;

use crate::proxies::FirstRequest;

/// The most characters of a search source's name.
pub const MAX_NAME_CHARS: usize = 200;
/// The most characters of its secret.
pub const MAX_SECRET_CHARS: usize = 2_000;
/// The most bytes of its URL.
pub const MAX_URL_BYTES: usize = 2_000;
/// The most headers it is asked with.
pub const MAX_HEADERS: usize = 16;
/// The most bytes of a header's name, and of its value.
pub const MAX_HEADER_NAME_BYTES: usize = 128;
pub const MAX_HEADER_VALUE_BYTES: usize = 2_000;
/// The most bytes of its body.
pub const MAX_BODY_BYTES: usize = 8 * 1024;

const QUERY: &str = "{query}";
const KEY: &str = "{key}";

/// Why a request template is not one to ask with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemplateFault {
    /// The URL is not an http or https address with a host of its own.
    Url,
    /// The URL holds a user name or password.
    UrlCredentials,
    /// The URL holds a fragment.
    UrlFragment,
    /// The URL or a header holds a brace that is not of a placeholder.
    Placeholder,
    /// No part of it holds what is searched for.
    NoQuery,
    TooManyHeaders,
    HeaderName,
    /// The header is not the operator's to set.
    HeaderRefused,
    HeaderRepeated,
    HeaderValue,
    /// A GET sends no body.
    BodyWithoutPost,
    BodyTooLong,
    /// A body is sent, and no header says what it is.
    NoContentType,
}

/// Why a request could not be made of a template.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FillFault {
    /// It holds the secret, and there is none.
    NoSecret,
    /// What was stored is not a request.
    Unusable,
}

/// What a search source is asked with, as the operator wrote it.
#[derive(Clone, Copy)]
pub struct RequestTemplate<'a> {
    pub method: SearchMethod,
    pub url: &'a str,
    pub headers: &'a [SearchHeader],
    pub body: Option<&'a str>,
}

/// A request to send: it may hold the secret, so it is not to be printed.
pub struct SearchRequest {
    pub url: Url,
    pub first: FirstRequest,
}

/// The words a source is asked for a torrent of `name`: that name, with what
/// separates its words as spaces and nothing left out. None when there are
/// none.
pub fn search_words(name: &str) -> Option<String> {
    // Marks a source may read as an operator of its own search.
    let apart = |ch: char| {
        ch.is_whitespace()
            || (ch.is_ascii_punctuation() && ch != '\'')
            || matches!(ch, '【' | '】' | '「' | '」')
    };
    let words: Vec<_> = name.split(apart).filter(|word| !word.is_empty()).collect();
    (!words.is_empty()).then(|| words.join(" "))
}

// A piece of a template.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Piece<'a> {
    Text(&'a str),
    Query,
    Key,
    // One brace, of no placeholder.
    Brace(&'a str),
}

fn pieces(template: &str) -> impl Iterator<Item = Piece<'_>> {
    let mut rest = template;
    std::iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        if let Some(after) = rest.strip_prefix(QUERY) {
            rest = after;
            return Some(Piece::Query);
        }
        if let Some(after) = rest.strip_prefix(KEY) {
            rest = after;
            return Some(Piece::Key);
        }
        let brace = |ch| matches!(ch, '{' | '}');
        let (piece, after) = match rest.find(brace) {
            Some(0) => {
                let (text, after) = rest.split_at(1);
                (Piece::Brace(text), after)
            }
            Some(at) => {
                let (text, after) = rest.split_at(at);
                (Piece::Text(text), after)
            }
            None => (Piece::Text(rest), ""),
        };
        rest = after;
        Some(piece)
    })
}

// What a body is, by its media type: what is put in it is escaped for that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyKind {
    Form,
    Json,
    Xml,
    Plain,
}

impl BodyKind {
    fn of(content_type: &str) -> Self {
        let media = content_type.split(';').next().unwrap_or_default().trim();
        let media = media.to_ascii_lowercase();
        match media.as_str() {
            "application/x-www-form-urlencoded" => Self::Form,
            "application/json" => Self::Json,
            "application/xml" | "text/xml" => Self::Xml,
            media if media.ends_with("+json") => Self::Json,
            media if media.ends_with("+xml") => Self::Xml,
            _ => Self::Plain,
        }
    }

    const fn escape(self) -> Escape {
        match self {
            Self::Form => Escape::Url,
            Self::Json => Escape::Json,
            Self::Xml => Escape::Xml,
            Self::Plain => Escape::None,
        }
    }
}

// The headers the client, the connection or a proxy sets.
fn is_refused(name: &HeaderName) -> bool {
    [
        HOST,
        CONTENT_LENGTH,
        TRANSFER_ENCODING,
        CONNECTION,
        UPGRADE,
        TE,
        TRAILER,
        PROXY_AUTHORIZATION,
        HeaderName::from_static("proxy-connection"),
    ]
    .contains(name)
}

// How a query's words stand in a header: as they are, unless a header cannot
// hold them so.
fn query_escape(words: &str) -> Escape {
    if words.bytes().all(|byte| matches!(byte, b' '..=b'~')) {
        Escape::None
    } else {
        Escape::Url
    }
}

// What stands for the placeholders.
struct Filling<'a> {
    words: &'a str,
    secret: Option<&'a str>,
}

impl Filling<'_> {
    // `template` with each placeholder filled, once: braces in what fills
    // one are text.
    fn fill(&self, template: &str, query: Escape, key: Escape) -> Result<String, FillFault> {
        let mut filled = String::with_capacity(template.len() + self.words.len());
        for piece in pieces(template) {
            match piece {
                Piece::Text(text) | Piece::Brace(text) => filled.push_str(text),
                Piece::Query => filled.push_str(&query.text(self.words)),
                Piece::Key => {
                    filled.push_str(&key.text(self.secret.ok_or(FillFault::NoSecret)?));
                }
            }
        }
        Ok(filled)
    }
}

impl RequestTemplate<'_> {
    fn content_type(&self) -> Option<&str> {
        self.headers
            .iter()
            .find(|header| header.name.eq_ignore_ascii_case(CONTENT_TYPE.as_str()))
            .map(|header| header.value.as_str())
            .filter(|value| !value.trim().is_empty())
    }

    fn holds(&self, wanted: Piece<'_>) -> bool {
        std::iter::once(self.url)
            .chain(self.headers.iter().map(|header| header.value.as_str()))
            .chain(self.body)
            .flat_map(pieces)
            .any(|piece| piece == wanted)
    }

    /// Whether the secret is part of the request.
    pub fn holds_key(&self) -> bool {
        self.holds(Piece::Key)
    }

    /// Whether it is one to ask with, given its secret if it holds one.
    pub fn check(&self) -> Result<(), TemplateFault> {
        self.check_url()?;
        self.check_headers()?;
        if let Some(body) = self.body {
            match self.method {
                SearchMethod::Get => return Err(TemplateFault::BodyWithoutPost),
                SearchMethod::Post => {}
            }
            if body.len() > MAX_BODY_BYTES {
                return Err(TemplateFault::BodyTooLong);
            }
            if self.content_type().is_none() {
                return Err(TemplateFault::NoContentType);
            }
        }
        if !self.holds(Piece::Query) {
            return Err(TemplateFault::NoQuery);
        }
        Ok(())
    }

    fn check_url(&self) -> Result<(), TemplateFault> {
        if self.url.len() > MAX_URL_BYTES {
            return Err(TemplateFault::Url);
        }
        let url = Url::parse(self.url).map_err(|_| TemplateFault::Url)?;
        // Nothing is put into the host: whom a source is asked at is fixed.
        let host = url.host_str().unwrap_or_default();
        if !matches!(url.scheme(), "http" | "https") || host.is_empty() || host.contains(['{', '}'])
        {
            return Err(TemplateFault::Url);
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(TemplateFault::UrlCredentials);
        }
        if url.fragment().is_some() {
            return Err(TemplateFault::UrlFragment);
        }
        if has_brace(self.url) {
            return Err(TemplateFault::Placeholder);
        }
        Ok(())
    }

    fn check_headers(&self) -> Result<(), TemplateFault> {
        if self.headers.len() > MAX_HEADERS {
            return Err(TemplateFault::TooManyHeaders);
        }
        let mut names = HeaderMap::with_capacity(self.headers.len());
        for header in self.headers {
            let name = Some(header.name.as_bytes())
                .filter(|name| name.len() <= MAX_HEADER_NAME_BYTES)
                .and_then(|name| HeaderName::from_bytes(name).ok())
                .ok_or(TemplateFault::HeaderName)?;
            if is_refused(&name) {
                return Err(TemplateFault::HeaderRefused);
            }
            if names.insert(name, ()).is_some() {
                return Err(TemplateFault::HeaderRepeated);
            }
            if header.value.len() > MAX_HEADER_VALUE_BYTES
                || HeaderValue::from_bytes(header.value.as_bytes()).is_err()
            {
                return Err(TemplateFault::HeaderValue);
            }
            if has_brace(&header.value) {
                return Err(TemplateFault::Placeholder);
            }
        }
        Ok(())
    }

    /// The request that asks for `words`.
    pub fn fill(&self, words: &str, secret: Option<&str>) -> Result<SearchRequest, FillFault> {
        let filling = Filling { words, secret };
        let url = filling.fill(self.url, Escape::Url, Escape::Url)?;
        let url = Url::parse(&url).map_err(|_| FillFault::Unusable)?;
        let headers = filled_headers(self.headers.iter(), &filling)?;
        let body = match self.body {
            Some(body) => {
                let kind = BodyKind::of(self.content_type().unwrap_or_default());
                let body = filling.fill(body, kind.escape(), kind.escape())?;
                Some(Bytes::from(body))
            }
            None => None,
        };
        let method = match self.method {
            SearchMethod::Get => http::Method::GET,
            SearchMethod::Post => http::Method::POST,
        };
        Ok(SearchRequest {
            url,
            first: FirstRequest {
                method,
                headers,
                body,
            },
        })
    }
}

impl SearchRequest {
    /// The GET of what is at `url` alone, with nothing of a template's.
    pub fn plain(url: Url) -> Self {
        Self {
            url,
            first: FirstRequest {
                method: http::Method::GET,
                headers: HeaderMap::new(),
                body: None,
            },
        }
    }

    /// The GET of what is at `url`, with `headers` and the secret in them:
    /// all but one that names what is searched for, as nothing is.
    pub fn with_headers(
        url: Url,
        headers: &[SearchHeader],
        secret: Option<&str>,
    ) -> Result<Self, FillFault> {
        let filling = Filling { words: "", secret };
        let kept = headers.iter().filter(|header| {
            let mut pieces = pieces(&header.value);
            pieces.all(|piece| piece != Piece::Query)
        });
        let mut request = Self::plain(url);
        request.first.headers = filled_headers(kept, &filling)?;
        Ok(request)
    }
}

/// Whether the secret is part of any of `headers`.
pub fn headers_hold_key(headers: &[SearchHeader]) -> bool {
    let mut pieces = headers.iter().flat_map(|header| pieces(&header.value));
    pieces.any(|piece| piece == Piece::Key)
}

fn filled_headers<'a>(
    headers: impl Iterator<Item = &'a SearchHeader>,
    filling: &Filling<'_>,
) -> Result<HeaderMap, FillFault> {
    let mut filled = HeaderMap::new();
    for header in headers {
        let name =
            HeaderName::from_bytes(header.name.as_bytes()).map_err(|_| FillFault::Unusable)?;
        let value = filling.fill(&header.value, query_escape(filling.words), Escape::None)?;
        let mut value =
            HeaderValue::from_bytes(value.as_bytes()).map_err(|_| FillFault::Unusable)?;
        value.set_sensitive(true);
        filled.insert(name, value);
    }
    Ok(filled)
}

/// Whether `secret` can stand in any part of a request: it holds no control
/// character, and is not longer than one may be.
pub fn is_secret(secret: &str) -> bool {
    secret.chars().count() <= MAX_SECRET_CHARS && !secret.chars().any(char::is_control)
}

fn has_brace(template: &str) -> bool {
    pieces(template).any(|piece| matches!(piece, Piece::Brace(_)))
}

#[cfg(test)]
mod tests {
    use super::*;

    const URL: &str = "https://h.test/api?t=search&q={query}";

    fn header(name: &str, value: &str) -> SearchHeader {
        SearchHeader {
            name: name.to_owned(),
            value: value.to_owned(),
        }
    }

    fn get<'a>(url: &'a str, headers: &'a [SearchHeader]) -> RequestTemplate<'a> {
        RequestTemplate {
            method: SearchMethod::Get,
            url,
            headers,
            body: None,
        }
    }

    fn post<'a>(headers: &'a [SearchHeader], body: &'a str) -> RequestTemplate<'a> {
        RequestTemplate {
            method: SearchMethod::Post,
            url: "https://h.test/api",
            headers,
            body: Some(body),
        }
    }

    // The whole name, whatever its words mean.
    #[test]
    fn a_name_is_asked_for_as_it_is_held() {
        for (name, words) in [
            ("tool-1.2.iso", "tool 1 2 iso"),
            ("The - Tool [arm64]", "The Tool arm64"),
            ("A.Set.of.Maps.2020-X", "A Set of Maps 2020 X"),
            ("Field Notes (2019) [text]", "Field Notes 2019 text"),
            ("[Group] Bob's_thing.v1.2", "Group Bob's thing v1 2"),
            ("system-12.1.0-amd64.iso", "system 12 1 0 amd64 iso"),
            ("【片】.2020", "片 2020"),
        ] {
            assert_eq!(search_words(name).as_deref(), Some(words), "{name}");
        }
        for name in ["", " ", "...", "[]"] {
            assert_eq!(search_words(name), None, "{name:?}");
        }
    }

    #[test]
    fn a_url_is_one_to_ask_or_says_why_not() {
        use TemplateFault as Fault;
        let long = format!("https://h.test/{}?q={{query}}", "a".repeat(MAX_URL_BYTES));
        for (url, came) in [
            (URL, Ok(())),
            ("http://h.test:9/find/{query}?k={key}", Ok(())),
            ("https://h.test/api?q=x", Err(Fault::NoQuery)),
            ("https://h.test/api?q={words}", Err(Fault::Placeholder)),
            ("https://h.test/api?q={query}}", Err(Fault::Placeholder)),
            ("https://h.test/api?q={Query}", Err(Fault::Placeholder)),
            ("https://{query}/api", Err(Fault::Url)),
            ("https://a{key}.test/{query}", Err(Fault::Url)),
            ("https://h.test:{key}/{query}", Err(Fault::Url)),
            ("ftp://h.test/{query}", Err(Fault::Url)),
            ("h.test/{query}", Err(Fault::Url)),
            ("", Err(Fault::Url)),
            (long.as_str(), Err(Fault::Url)),
            ("https://{key}@h.test/{query}", Err(Fault::UrlCredentials)),
            ("https://me:x@h.test/{query}", Err(Fault::UrlCredentials)),
            ("https://h.test/{query}#a", Err(Fault::UrlFragment)),
        ] {
            assert_eq!(get(url, &[]).check(), came, "{url}");
        }
    }

    #[test]
    fn headers_are_ones_to_send_or_say_why_not() {
        use TemplateFault as Fault;
        let long_name = "x".repeat(MAX_HEADER_NAME_BYTES + 1);
        let long_value = "x".repeat(MAX_HEADER_VALUE_BYTES + 1);
        for (name, value, came) in [
            ("X-Key", "Bearer {key}", Ok(())),
            ("User-Agent", "mine/1.0", Ok(())),
            ("", "a", Err(Fault::HeaderName)),
            ("X Key", "a", Err(Fault::HeaderName)),
            (long_name.as_str(), "a", Err(Fault::HeaderName)),
            ("X-A", "a\r\nb: c", Err(Fault::HeaderValue)),
            ("X-A", "a\0", Err(Fault::HeaderValue)),
            ("X-A", long_value.as_str(), Err(Fault::HeaderValue)),
            ("X-A", "{secret}", Err(Fault::Placeholder)),
            ("x-key", "a", Ok(())),
        ] {
            assert_eq!(get(URL, &[header(name, value)]).check(), came, "{name}");
        }
        for name in [
            "Host",
            "content-length",
            "Transfer-Encoding",
            "CONNECTION",
            "Upgrade",
            "TE",
            "Trailer",
            "Proxy-Authorization",
            "proxy-connection",
        ] {
            let came = get(URL, &[header(name, "a")]).check();
            assert_eq!(came, Err(Fault::HeaderRefused), "{name}");
        }
        let twice = [header("X-Key", "a"), header("x-key", "b")];
        assert_eq!(get(URL, &twice).check(), Err(Fault::HeaderRepeated));
        let mut many: Vec<_> = (0..MAX_HEADERS)
            .map(|at| header(&format!("X-{at}"), "a"))
            .collect();
        assert_eq!(get(URL, &many).check(), Ok(()));
        many.push(header("X-Last", "a"));
        assert_eq!(get(URL, &many).check(), Err(Fault::TooManyHeaders));
    }

    #[test]
    fn a_body_is_a_posts_and_says_what_it_is() {
        use TemplateFault as Fault;
        let json = [header("content-type", "application/json")];
        let body = r#"{"q":"{query}","page":{"size":{words}}}"#;
        assert_eq!(post(&json, body).check(), Ok(()));
        assert_eq!(post(&json, "{}").check(), Err(Fault::NoQuery));
        assert_eq!(post(&[], body).check(), Err(Fault::NoContentType));
        let blank = [header("Content-Type", " ")];
        assert_eq!(post(&blank, body).check(), Err(Fault::NoContentType));
        let long = format!("{{query}}{}", "a".repeat(MAX_BODY_BYTES));
        assert_eq!(post(&json, &long).check(), Err(Fault::BodyTooLong));
        let got = RequestTemplate {
            method: SearchMethod::Get,
            ..post(&json, body)
        };
        assert_eq!(got.check(), Err(Fault::BodyWithoutPost));
        // A post with no body is one, when its URL holds the query.
        let bare = RequestTemplate {
            method: SearchMethod::Post,
            ..get(URL, &[])
        };
        assert_eq!(bare.check(), Ok(()));
    }

    // Each part takes what fills it as that part writes it, once: a secret
    // that reads as a placeholder is text.
    #[test]
    fn each_part_is_filled_as_it_is_written() {
        let words = "a \"b\" & <c>";
        let secret = "k/{query}&'";
        let filled = |kind: &str, body: &str| {
            let headers = [header("Content-Type", kind)];
            let made = post(&headers, body).fill(words, Some(secret));
            let made = made.ok().and_then(|made| made.first.body);
            String::from_utf8(made.unwrap().to_vec()).unwrap()
        };
        assert_eq!(
            filled("application/x-www-form-urlencoded", "q={query}&k={key}"),
            "q=a%20%22b%22%20%26%20%3Cc%3E&k=k%2F%7Bquery%7D%26%27"
        );
        for kind in [
            "Application/JSON; charset=utf-8",
            "application/vnd.api+json",
        ] {
            assert_eq!(
                filled(kind, r#"{"q":"{query}","k":"{key}"}"#),
                r#"{"q":"a \"b\" & <c>","k":"k/{query}&'"}"#
            );
        }
        for kind in ["application/xml", "text/xml", "application/soap+xml"] {
            assert_eq!(
                filled(kind, "<q>{query}</q><k>{key}</k>"),
                "<q>a &quot;b&quot; &amp; &lt;c&gt;</q><k>k/{query}&amp;&apos;</k>"
            );
        }
        assert_eq!(
            filled("text/plain", "{query}|{key}"),
            "a \"b\" & <c>|k/{query}&'"
        );
    }

    #[test]
    fn a_url_and_its_headers_are_filled() {
        let headers = [
            header("X-Words", "for {query}"),
            header("Authorization", "Bearer {key}"),
        ];
        let template = get("https://h.test/{key}/find?q={query}", &headers);
        let made = template.fill("a b&c", Some("k/é")).ok().unwrap();
        assert_eq!(
            made.url.as_str(),
            "https://h.test/k%2F%C3%A9/find?q=a%20b%26c"
        );
        assert_eq!(made.first.method, http::Method::GET);
        assert_eq!(made.first.headers["x-words"].as_bytes(), b"for a b&c");
        assert_eq!(
            made.first.headers["authorization"].as_bytes(),
            "Bearer k/é".as_bytes()
        );
        assert!(!format!("{:?}", made.first.headers).contains("Bearer"));
        // Words a header cannot hold are encoded.
        let made = template.fill("片 a", Some("k")).ok().unwrap();
        assert_eq!(
            made.first.headers["x-words"].as_bytes(),
            b"for %E7%89%87%20a"
        );
        assert_eq!(
            template.fill("a", None).err(),
            Some(FillFault::NoSecret),
            "the secret is part of it"
        );
        assert!(template.holds_key() && !get(URL, &[]).holds_key());
    }

    // What is fetched by a link of its own takes the headers alone, and not
    // one that says what is searched for.
    #[test]
    fn a_link_is_asked_for_with_the_headers_alone() {
        let headers = [
            header("X-Words", "for {query}"),
            header("Authorization", "Bearer {key}"),
            header("X-Other", "as it is"),
        ];
        let link = Url::parse("https://h.test/a.torrent").unwrap();
        let made = SearchRequest::with_headers(link.clone(), &headers, Some("k/é"));
        let made = made.ok().unwrap();
        assert_eq!((&made.url, &made.first.method), (&link, &http::Method::GET));
        assert!(made.first.body.is_none());
        let named: Vec<_> = made.first.headers.keys().map(HeaderName::as_str).collect();
        assert_eq!(named, ["authorization", "x-other"]);
        assert_eq!(
            made.first.headers["authorization"].as_bytes(),
            "Bearer k/é".as_bytes()
        );
        assert!(!format!("{:?}", made.first.headers).contains("Bearer"));
        assert!(headers_hold_key(&headers) && !headers_hold_key(&headers[2..]));
        let unfilled = SearchRequest::with_headers(link, &headers, None);
        assert_eq!(unfilled.err(), Some(FillFault::NoSecret));
    }
}
