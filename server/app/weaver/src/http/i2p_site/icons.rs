// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The icons of the sites shown: saved as a frame's page is given its own, and
// served at `/i2p/icon/{host}`.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};

use axum::body::{Body, to_bytes};
use axum::extract::{ConnectInfo, Extension, Path};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use graphql_turbo::futures_util::stream;
use jiff::Timestamp;
use tokio::task::JoinSet;
use weaver_server_core::Database;
use weaver_server_core::persistence::i2p::{
    BrowsingStore, MAX_SITE_ICON_BYTES, SiteIcon, SiteIconKind, UnixSeconds,
};
use weaver_server_core::proxies::browsing_proxy::site_host;

use super::coding::{self, Coding};
use super::{Shared, chunk, refused, text};
use crate::http::RequestAuthContext;

// The most icons being saved at once. One more is left for the next time its
// site is opened.
const MAX_SAVING: usize = 4;

// The icons being saved. What saves them ends with the sites shown.
#[derive(Default)]
pub(super) struct Icons(Mutex<JoinSet<()>>);

impl Icons {
    fn save(&self, icon: Arriving) {
        let mut saving = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        while saving.try_join_next().is_some() {}
        if saving.len() < MAX_SAVING {
            saving.spawn(icon.save());
        }
    }

    // Until each that was begun has ended.
    #[cfg(test)]
    pub(super) async fn saved(&self) {
        let mut saving = std::mem::take(&mut *self.0.lock().unwrap());
        while let Some(ended) = saving.join_next().await {
            ended.unwrap();
        }
    }
}

// An icon as it comes, so far.
struct Arriving {
    store: BrowsingStore,
    host: String,
    kind: SiteIconKind,
    coding: Coding,
    // How many bytes the site says there are.
    declared: Option<usize>,
    sent: Vec<u8>,
}

impl Arriving {
    // None once it is too large to save.
    fn with(mut self, next: &[u8]) -> Option<Self> {
        if next.len() > MAX_SITE_ICON_BYTES.saturating_sub(self.sent.len()) {
            return None;
        }
        self.sent.extend_from_slice(next);
        Some(self)
    }

    fn is_whole(&self) -> bool {
        self.declared == Some(self.sent.len())
    }

    async fn save(self) {
        let sent = coding::unpacked(Body::from(self.sent), self.coding, MAX_SITE_ICON_BYTES);
        let Ok(bytes) = to_bytes(sent, MAX_SITE_ICON_BYTES).await else {
            // It does not unpack, or to more than is held.
            return;
        };
        let Ok(now) = u64::try_from(Timestamp::now().as_second()) else {
            return;
        };
        if bytes.is_empty() {
            return;
        }
        let icon = SiteIcon {
            kind: self.kind,
            bytes: bytes.into(),
        };
        let saved = self
            .store
            .save_site_icon(&self.host, icon, UnixSeconds(now));
        if let Err(fault) = saved.await {
            tracing::warn!(error = %fault, "the icon of an I2P site was not saved");
        }
    }
}

impl Shared {
    // `answer` as it is, which is the icon of the site at `host`. It is saved
    // once all of it has been passed on, if it is an image that is held.
    pub(super) fn saving_icon(
        self: &Arc<Self>,
        db: &Database,
        host: &str,
        answer: Response,
    ) -> Response {
        let headers = answer.headers();
        let kind = text(headers, header::CONTENT_TYPE).and_then(SiteIconKind::of_content_type);
        let coding = Coding::of(headers);
        let declared = text(headers, header::CONTENT_LENGTH).and_then(|length| length.parse().ok());
        let too_large = declared.is_some_and(|length: usize| length > MAX_SITE_ICON_BYTES);
        let Some(kind) = kind else {
            return answer;
        };
        if answer.status() != StatusCode::OK || coding == Coding::Other || too_large {
            return answer;
        }
        let arriving = Arriving {
            store: BrowsingStore::dispatched(db),
            host: host.to_owned(),
            kind,
            coding,
            declared,
            sent: Vec::new(),
        };
        let shared = Arc::clone(self);
        answer.map(|body| copied(body, shared, arriving))
    }
}

// `body` as it comes, saved with the last of it. One that breaks off, or that
// the browser leaves, is not.
fn copied(body: Body, shared: Arc<Shared>, arriving: Arriving) -> Body {
    Body::from_stream(stream::try_unfold(
        (body, shared, Some(arriving)),
        |(mut body, shared, arriving)| async move {
            let Some(next) = chunk(&mut body).await.transpose()? else {
                // One of a length that is told is whole before this, or is not.
                if let Some(icon) = arriving.filter(|icon| icon.declared.is_none()) {
                    shared.icons.save(icon);
                }
                return Ok::<_, axum::Error>(None);
            };
            let mut arriving = arriving.and_then(|icon| icon.with(&next));
            // Nothing asks for more than the length that was told.
            if let Some(icon) = arriving.take_if(|icon| icon.is_whole()) {
                shared.icons.save(icon);
            }
            Ok(Some((next, (body, shared, arriving))))
        },
    ))
}

// The icon saved of a site. Nothing is asked of the site for it.
pub(super) async fn icon_handler(
    Path(host): Path<String>,
    Extension(auth): Extension<RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
) -> Response {
    if let Err(refused) = crate::http::jobs::require_read(
        &auth.db,
        &auth.auth_cache,
        &auth.api_key_cache,
        auth.session_token.0.as_str(),
        &auth.security,
        peer.map(|Extension(ConnectInfo(peer))| peer),
        &headers,
    )
    .await
    {
        return crate::http::refusal_response(refused, &headers);
    }
    if let Err(status) = crate::http::i2p_browsing::browsing_on(&auth.db).await {
        return status.into_response();
    }
    let Some(host) = site_host(&host).filter(|named| *named == host) else {
        return refused();
    };
    match BrowsingStore::dispatched(&auth.db).site_icon(&host).await {
        Ok(Some(icon)) => (
            [
                (header::CONTENT_TYPE, icon.kind.content_type()),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                (
                    header::CONTENT_SECURITY_POLICY,
                    "default-src 'none'; sandbox",
                ),
                (header::CACHE_CONTROL, "private, max-age=86400"),
            ],
            icon.bytes,
        )
            .into_response(),
        Ok(None) => refused(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}
