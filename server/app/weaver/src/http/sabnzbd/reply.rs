// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What the facade answers with, and the text of each error.

use crate::http::json_response::JsonResponse;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use weaver_json::{Value, json};

// Why a call was not carried out. The words are SABnzbd's own where it has
// them (`_MSG_*`, `api.py`); clients show them to a person.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ApiError {
    MissingValue,
    MissingSecondValue,
    NotAnInteger,
    NoSuchItem,
    NotImplemented,
    UnsupportedFormat,
    ConfigurationLocked,
    TooManyItems,
    HistoryUnavailable,
    QueueUnavailable,
}

impl ApiError {
    fn text(self) -> &'static str {
        match self {
            Self::MissingValue => "expects one parameter",
            Self::MissingSecondValue => "expects two parameters",
            Self::NotAnInteger => "expects integer value",
            Self::NoSuchItem => "item does not exist",
            Self::NotImplemented => "not implemented",
            Self::UnsupportedFormat => "Format not supported",
            Self::ConfigurationLocked => "Configuration locked",
            Self::TooManyItems => "too many items",
            Self::HistoryUnavailable => "history is not available",
            Self::QueueUnavailable => "queue is not available",
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        data(json!({ "status": false, "error": self.text() }))
    }
}

pub(super) fn data(value: Value) -> Response {
    ([(header::CACHE_CONTROL, "no-store")], JsonResponse(value)).into_response()
}

pub(super) fn done() -> Response {
    data(json!({ "status": true }))
}

// Why a caller was turned away before its call was looked at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    MissingKey,
    IncorrectKey,
    // The key could not be checked.
    Unchecked(StatusCode),
    TooLarge,
    Unreadable,
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let (status, text) = match self {
            Self::MissingKey => (StatusCode::FORBIDDEN, "API Key Required"),
            Self::IncorrectKey => (StatusCode::FORBIDDEN, "API Key Incorrect"),
            Self::Unchecked(status) => (status, "API Key could not be checked"),
            Self::TooLarge => (StatusCode::PAYLOAD_TOO_LARGE, "Request too large"),
            Self::Unreadable => (StatusCode::BAD_REQUEST, "Request could not be read"),
        };
        (
            status,
            [
                (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
                (header::CACHE_CONTROL, "no-store"),
            ],
            text,
        )
            .into_response()
    }
}
