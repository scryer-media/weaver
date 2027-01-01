// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The server's half of the desktop proof: answers the wrapper that started it,
// and is not there on a server no wrapper started.

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, RawQuery};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Router};

use crate::desktop_proof::{PROOF_PATH, ProofNonce, ProofSecret};

// Public, for a caller with no login yet: the answer says only that this
// server holds the secret the wrapper made. To a loopback peer alone, and
// behind the other-devices gate like every route.
pub(super) fn routes(secret: Option<ProofSecret>) -> Router {
    match secret {
        Some(secret) => Router::new().route(
            PROOF_PATH,
            get(
                move |peer: Option<Extension<ConnectInfo<SocketAddr>>>,
                      RawQuery(query): RawQuery| async move {
                    let peer = peer.map(|Extension(ConnectInfo(peer))| peer);
                    answer(&secret, peer, query.as_deref())
                },
            ),
        ),
        None => Router::new(),
    }
}

// The proof `query` asks for. The wrapper always connects over loopback, so
// any other peer is refused.
pub(super) fn answer(
    secret: &ProofSecret,
    peer: Option<SocketAddr>,
    query: Option<&str>,
) -> Response {
    if !peer.is_some_and(|peer| peer.ip().to_canonical().is_loopback()) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(nonce) = query.and_then(ProofNonce::from_query) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    (
        [
            (header::CONTENT_TYPE, "application/octet-stream"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        secret.prove(&nonce).as_ref().to_vec(),
    )
        .into_response()
}
