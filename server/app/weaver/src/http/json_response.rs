// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use axum::body::Body;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

// A JSON answer. One that cannot be written is a 500 that says so in text.
// `axum::Json` is for reading a request alone.
pub(super) struct JsonResponse<T>(pub(super) T);

impl<T: Serialize> IntoResponse for JsonResponse<T> {
    fn into_response(self) -> Response {
        match weaver_json::to_vec(&self.0) {
            Ok(body) => (
                [(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                body,
            )
                .into_response(),
            Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
        }
    }
}

// The answer to a GraphQL request, with the headers the schema's answer
// carries: how long it may be kept, and any a resolver set.
pub(super) struct GraphqlResponse(pub(super) async_graphql::Response);

impl IntoResponse for GraphqlResponse {
    fn into_response(self) -> Response {
        let Self(answer) = self;
        let mut response = match weaver_json::to_vec(&answer) {
            Ok(body) => Response::new(Body::from(body)),
            Err(error) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
            }
        };
        let headers = response.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/graphql-response+json"),
        );
        if answer.is_ok()
            && let Some(kept) = answer.cache_control.value()
            && let Ok(kept) = HeaderValue::from_str(&kept)
        {
            headers.insert(header::CACHE_CONTROL, kept);
        }
        headers.extend(answer.http_headers);
        response
    }
}

#[cfg(test)]
pub(super) mod tests;
