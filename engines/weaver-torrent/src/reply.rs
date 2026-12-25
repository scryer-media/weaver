// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! An HTTP answer, from one of the route's clients or from a host on I2P
//! through the route's I2P leg, read the same way by whoever asked.

use std::net::SocketAddr;

use bytes::Bytes;
use http::{HeaderMap, StatusCode, header};
use url::Url;
use weaver_tunnel::i2p::http::{HttpFault, Redirected};

use crate::core::net::{ClientShape, HttpClients, NoI2p, is_i2p_name};
use crate::i2p::reply::I2pReply;

/// The most redirects a fetch follows, as the route's client does.
const MAX_REDIRECTS: usize = 10;

pub(crate) enum Reply {
    Routed(reqwest::Response),
    I2p(I2pReply),
}

impl Reply {
    pub(crate) fn status(&self) -> StatusCode {
        match self {
            Self::Routed(response) => response.status(),
            Self::I2p(reply) => reply.status,
        }
    }

    pub(crate) fn headers(&self) -> &HeaderMap {
        match self {
            Self::Routed(response) => response.headers(),
            Self::I2p(reply) => &reply.headers,
        }
    }

    /// The address that answered; none on I2P, which has no address.
    pub(crate) fn remote_addr(&self) -> Option<SocketAddr> {
        match self {
            Self::Routed(response) => response.remote_addr(),
            Self::I2p(_) => None,
        }
    }

    /// The body's length, as its head gives it.
    pub(crate) fn content_length(&self) -> Option<u64> {
        match self {
            Self::Routed(response) => response.content_length(),
            Self::I2p(reply) => reply
                .headers
                .get(header::CONTENT_LENGTH)?
                .to_str()
                .ok()?
                .parse()
                .ok(),
        }
    }

    /// The body's next bytes; None once it ended. A client's error loses
    /// the URL it names.
    pub(crate) async fn chunk(&mut self) -> anyhow::Result<Option<Bytes>> {
        match self {
            Self::Routed(response) => Ok(response
                .chunk()
                .await
                .map_err(reqwest::Error::without_url)?),
            Self::I2p(reply) => Ok(reply.chunk().await?),
        }
    }
}

/// Whether a status is a redirect the route's client follows.
pub(crate) fn followed(status: StatusCode) -> bool {
    matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308)
}

/// A GET of `url` for metainfo or a list: an `.i2p` host through the
/// route's I2P leg, refused on a route with none; any other host through
/// the route's client, refused on a route that exits on I2P, which reaches
/// I2P hosts alone. Redirects are followed, at most [`MAX_REDIRECTS`] of
/// them, and one on I2P stays on I2P.
pub(crate) async fn fetch(clients: &dyn HttpClients, url: &Url) -> anyhow::Result<Reply> {
    let on_i2p = url.host_str().is_some_and(is_i2p_name);
    let leg = match (clients.i2p(), on_i2p) {
        (Some(leg), true) => leg,
        (None, true) => return Err(NoI2p.into()),
        (Some(_), false) => return Err(HttpFault::OffI2p.into()),
        (None, false) => {
            let response = clients
                .client(None, &ClientShape::FETCH)?
                .get(url.clone())
                .send()
                .await
                .map_err(reqwest::Error::without_url)?;
            return Ok(Reply::Routed(response));
        }
    };
    let mut url = url.clone();
    for _ in 0..=MAX_REDIRECTS {
        let reply = crate::i2p::reply::get(
            &*leg,
            &url,
            HeaderMap::new(),
            false,
            None,
            weaver_tunnel::i2p::session::Caller::SHARED,
        )
        .await?;
        if !followed(reply.status) {
            return Ok(Reply::I2p(reply));
        }
        let location = reply
            .headers
            .get(header::LOCATION)
            .and_then(|location| location.to_str().ok())
            .and_then(|location| crate::core::net::redirect_url(&url, None, location).ok())
            .ok_or(HttpFault::Redirect(Redirected::NoLocation))?;
        url = location.0;
        if !url.host_str().is_some_and(is_i2p_name) {
            return Err(HttpFault::Redirect(Redirected::OffI2p).into());
        }
    }
    Err(HttpFault::Redirect(Redirected::TooMany).into())
}
