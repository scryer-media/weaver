// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A release another program announces, to be a cross-seed of a torrent held
// here. The body and the answers are those such programs already send and
// read: 200 for a release that is a torrent here, 202 for one that is to be
// fetched or not settled yet, and 204 for one nothing comes of, none with a
// body. The answer waits for no fetch. A build without cross-seeding refuses
// every one, with 403.

use std::net::SocketAddr;

use axum::body::Body;
use axum::extract::{ConnectInfo, Extension};
use axum::http::{HeaderValue, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use weaver_json::{Map, Value};

use weaver_server_api::RssService;
use weaver_server_core::Protocol;
use weaver_server_core::rss::{AnnounceRefusal, Announced, Announcement};

use super::mcp::{BodyRefusal, read_body};
use weaver_server_api::refusal_code::RefusalCode;

// Of a name and two links, each many times as long as any is.
pub(super) const MAX_ANNOUNCE_BODY_BYTES: usize = 64 * 1024;

// The caller is resolved before any of the body is read. A key is taken from
// a header alone: a URL ends up in logs.
pub(super) async fn announce_handler(
    Extension(request_auth): Extension<super::RequestAuthContext>,
    Extension(rss): Extension<RssService>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    request: Request<Body>,
) -> Response {
    let peer = peer.map(|Extension(ConnectInfo(peer))| peer);
    let (parts, body) = request.into_parts();
    let caller = match super::auth::resolve_caller(
        &request_auth.db,
        &request_auth.auth_cache,
        &request_auth.api_key_cache,
        request_auth.session_token.0.as_str(),
        &request_auth.security,
        super::auth::BrowserSessionPolicy::TrustedPeer(peer),
        &parts.headers,
    )
    .await
    {
        Ok(caller) => caller,
        Err(status) => {
            return super::refusal_response(super::Refused::Caller(status), &parts.headers);
        }
    };
    if !caller.scope.can_control() {
        return super::refusal_response(super::Refused::Scope, &parts.headers);
    }
    let body = match read_body(&parts.headers, body, MAX_ANNOUNCE_BODY_BYTES).await {
        Ok(body) => body,
        Err(BodyRefusal::TooLarge) => {
            return super::status_error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "the announce is too large",
            );
        }
        Err(BodyRefusal::Unreadable) => return bad(BadAnnounce::Unreadable),
    };
    let release = match parse(&body) {
        Ok(release) => release,
        Err(refusal) => return bad(refusal),
    };
    match rss.announce(release).await {
        Ok(Announced::Here) => StatusCode::OK.into_response(),
        Ok(Announced::Taken) => StatusCode::ACCEPTED.into_response(),
        Ok(Announced::Nothing) => StatusCode::NO_CONTENT.into_response(),
        Err(refusal @ AnnounceRefusal::NotInBuild(_)) => super::coded_error_response(
            StatusCode::FORBIDDEN,
            RefusalCode::NotInBuild,
            &refusal.to_string(),
        ),
        Err(refusal @ AnnounceRefusal::Off) => not_now(
            RefusalCode::Disabled(Protocol::Torrent.names().disabled_code),
            &refusal,
        ),
        Err(refusal @ AnnounceRefusal::Full) => not_now(RefusalCode::AnnouncesFull, &refusal),
        Err(AnnounceRefusal::State(error)) => {
            tracing::error!(%error, "an announced release could not be looked up");
            super::status_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the announce could not be looked up",
            )
        }
    }
}

fn not_now(code: RefusalCode, refusal: &AnnounceRefusal) -> Response {
    super::coded_error_response(StatusCode::SERVICE_UNAVAILABLE, code, &refusal.to_string())
}

fn bad(refusal: BadAnnounce) -> Response {
    super::status_error_response(StatusCode::BAD_REQUEST, &refusal.to_string())
}

// What an announce may say.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Said {
    Name,
    Link,
    Tracker,
    Guid,
    Cookie,
    Size,
}

impl Said {
    const ALL: [Self; 6] = [
        Self::Name,
        Self::Link,
        Self::Tracker,
        Self::Guid,
        Self::Cookie,
        Self::Size,
    ];

    const fn key(self) -> &'static str {
        match self {
            Self::Name => "name",
            Self::Link => "link",
            Self::Tracker => "tracker",
            Self::Guid => "guid",
            Self::Cookie => "cookie",
            Self::Size => "size",
        }
    }
}

// Why a body is no announce. No text repeats what the body holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BadAnnounce {
    Unreadable,
    // Not JSON, or not an object.
    NoObject,
    UnknownField,
    Missing(Said),
    NotText(Said),
    Blank(Said),
    // The link is no http or https URL.
    Link,
    // The cookie cannot be sent as a header.
    Cookie,
    // The size is no whole number of bytes.
    Size,
}

impl std::fmt::Display for BadAnnounce {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unreadable => f.write_str("the announce could not be read"),
            Self::NoObject => f.write_str("the announce must be a JSON object"),
            Self::UnknownField => {
                f.write_str("the announce may hold only ")?;
                for (at, said) in Said::ALL.into_iter().enumerate() {
                    write!(f, "{}{}", if at == 0 { "" } else { ", " }, said.key())?;
                }
                Ok(())
            }
            Self::Missing(said) => write!(f, "{} is required", said.key()),
            Self::NotText(said) => write!(f, "{} must be a string", said.key()),
            Self::Blank(said) => write!(f, "{} must not be blank", said.key()),
            Self::Link => f.write_str("link must be an http or https URL"),
            Self::Cookie => f.write_str("cookie is not one a request may carry"),
            Self::Size => f.write_str("size must be a whole number of bytes"),
        }
    }
}

pub(super) fn parse(body: &[u8]) -> Result<Announcement, BadAnnounce> {
    let Ok(Value::Object(mut held)) = weaver_json::from_slice(body) else {
        return Err(BadAnnounce::NoObject);
    };
    let name = required(&mut held, Said::Name)?;
    let link = required(&mut held, Said::Link)?;
    let tracker = required(&mut held, Said::Tracker)?;
    let guid = match text(&mut held, Said::Guid)? {
        Some(guid) if guid.trim().is_empty() => return Err(BadAnnounce::Blank(Said::Guid)),
        Some(guid) => guid,
        None => link.clone(),
    };
    let link = reqwest::Url::parse(&link)
        .ok()
        .filter(|link| matches!(link.scheme(), "http" | "https"))
        .ok_or(BadAnnounce::Link)?;
    let cookie = text(&mut held, Said::Cookie)?
        .map(|cookie| cookie.trim().to_owned())
        .filter(|cookie| !cookie.is_empty());
    if cookie
        .as_deref()
        .is_some_and(|cookie| HeaderValue::from_str(cookie).is_err())
    {
        return Err(BadAnnounce::Cookie);
    }
    let size = match held.remove(Said::Size.key()) {
        None | Some(Value::Null) => None,
        // None is known of a release said to be of no bytes.
        Some(size) => Some(size.as_u64().ok_or(BadAnnounce::Size)?).filter(|size| *size > 0),
    };
    if !held.is_empty() {
        return Err(BadAnnounce::UnknownField);
    }
    Ok(Announcement {
        name,
        link,
        tracker,
        guid,
        cookie,
        size,
    })
}

// The text of a field that must say something, trimmed.
fn required(held: &mut Map, said: Said) -> Result<String, BadAnnounce> {
    let given = text(held, said)?.ok_or(BadAnnounce::Missing(said))?;
    let given = given.trim();
    if given.is_empty() {
        return Err(BadAnnounce::Blank(said));
    }
    Ok(given.to_owned())
}

fn text(held: &mut Map, said: Said) -> Result<Option<String>, BadAnnounce> {
    match held.remove(said.key()) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(given)) => Ok(Some(given)),
        Some(_) => Err(BadAnnounce::NotText(said)),
    }
}
