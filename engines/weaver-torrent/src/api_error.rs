// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use http::StatusCode;
use serde::{Serialize, Serializer};

use crate::api::TorrentIdOrHash;

// Convenience error type.
#[derive(Debug)]
pub struct ApiError {
    status: Option<StatusCode>,
    kind: ApiErrorKind,
}

pub trait WithStatus<T> {
    fn with_status(self, status: StatusCode) -> Result<T, ApiError>;
}

pub trait WithStatusError<T> {
    fn with_status_error<E: Into<ApiErrorKind>>(
        self,
        status: StatusCode,
        err: E,
    ) -> Result<T, ApiError>;
}

impl<T> WithStatusError<T> for Option<T> {
    fn with_status_error<E: Into<ApiErrorKind>>(
        self,
        status: StatusCode,
        err: E,
    ) -> Result<T, ApiError> {
        self.ok_or(ApiError {
            status: Some(status),
            kind: err.into(),
        })
    }
}

impl<T, RE> WithStatusError<T> for Result<T, RE> {
    fn with_status_error<E: Into<ApiErrorKind>>(
        self,
        status: StatusCode,
        err: E,
    ) -> Result<T, ApiError> {
        self.map_err(|_| ApiError::from((status, err.into())))
    }
}

impl<T, RE> WithStatus<T> for Result<T, RE>
where
    ApiErrorKind: From<RE>,
{
    fn with_status(self, status: StatusCode) -> Result<T, ApiError> {
        self.map_err(|e| ApiError::from((status, ApiErrorKind::from(e))))
    }
}

impl ApiError {
    pub const fn torrent_not_found(torrent_id: TorrentIdOrHash) -> Self {
        Self {
            status: Some(StatusCode::NOT_FOUND),
            kind: ApiErrorKind::TorrentNotFound(torrent_id),
        }
    }

    pub const fn dht_disabled() -> Self {
        Self {
            status: Some(StatusCode::NOT_FOUND),
            kind: ApiErrorKind::DhtDisabled,
        }
    }

    pub const fn unauthorized() -> Self {
        Self {
            status: Some(StatusCode::UNAUTHORIZED),
            kind: ApiErrorKind::Unauthorized,
        }
    }

    pub fn status(&self) -> StatusCode {
        self.status.unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
    }
}

/// What an [`ApiError`] is to a caller: the `error_kind` it is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErrorCode {
    TorrentNotFound,
    DhtDisabled,
    Unauthorized,
    Internal,
}

impl ErrorCode {
    const fn as_str(self) -> &'static str {
        match self {
            Self::TorrentNotFound => "torrent_not_found",
            Self::DhtDisabled => "dht_disabled",
            Self::Unauthorized => "unauthorized",
            Self::Internal => "internal_error",
        }
    }
}

impl Serialize for ErrorCode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

#[derive(thiserror::Error, Debug)]
pub enum ApiErrorKind {
    #[error("torrent not found {0}")]
    TorrentNotFound(TorrentIdOrHash),
    #[error("DHT is disabled")]
    DhtDisabled,
    #[error("unauthorized")]
    Unauthorized,
    #[error("torrent not live")]
    StatsNotLive,
    #[error("cannot determine mime type for file")]
    UnknownMimeType,
    #[error("rust_log_reload_tx was not set")]
    LogReloadUnset,
    #[error("noone is listening to RUST_LOG changes: {0}")]
    LogReloadUnheard(#[source] tokio::sync::mpsc::error::SendError<String>),

    // TODO: consider just boxing all other errors into anyhow
    #[error(transparent)]
    OtherAnyhow(#[from] anyhow::Error),
    #[error(transparent)]
    OtherCore(#[from] crate::core::Error),
    #[error(transparent)]
    OtherError(#[from] crate::Error),
}

impl ApiErrorKind {
    const fn code(&self) -> ErrorCode {
        match self {
            Self::TorrentNotFound(_) => ErrorCode::TorrentNotFound,
            Self::DhtDisabled => ErrorCode::DhtDisabled,
            Self::Unauthorized => ErrorCode::Unauthorized,
            Self::StatsNotLive
            | Self::UnknownMimeType
            | Self::LogReloadUnset
            | Self::LogReloadUnheard(_)
            | Self::OtherAnyhow(_)
            | Self::OtherCore(_)
            | Self::OtherError(_) => ErrorCode::Internal,
        }
    }

    // The torrent it is about, where the caller is told which.
    const fn torrent(&self) -> Option<TorrentIdOrHash> {
        match self {
            Self::TorrentNotFound(id) => Some(*id),
            Self::DhtDisabled
            | Self::Unauthorized
            | Self::StatsNotLive
            | Self::UnknownMimeType
            | Self::LogReloadUnset
            | Self::LogReloadUnheard(_)
            | Self::OtherAnyhow(_)
            | Self::OtherCore(_)
            | Self::OtherError(_) => None,
        }
    }
}

impl Serialize for ApiError {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        struct SerializedError {
            error_kind: ErrorCode,
            human_readable: String,
            status: u16,
            status_text: String,
            #[serde(skip_serializing_if = "Option::is_none")]
            id: Option<TorrentIdOrHash>,
        }
        SerializedError {
            error_kind: self.kind.code(),
            human_readable: format!("{self}"),
            status: self.status().as_u16(),
            status_text: self.status().to_string(),
            id: self.kind.torrent(),
        }
        .serialize(serializer)
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(value: anyhow::Error) -> Self {
        let status = value.downcast_ref::<ApiError>().and_then(|e| e.status);
        Self {
            status,
            kind: ApiErrorKind::OtherAnyhow(value),
        }
    }
}

impl From<crate::Error> for ApiError {
    fn from(e: crate::Error) -> Self {
        Self {
            status: Some(StatusCode::INTERNAL_SERVER_ERROR),
            kind: ApiErrorKind::OtherError(e),
        }
    }
}

impl From<crate::core::Error> for ApiError {
    fn from(e: crate::core::Error) -> Self {
        Self {
            status: Some(StatusCode::INTERNAL_SERVER_ERROR),
            kind: ApiErrorKind::OtherCore(e),
        }
    }
}

impl<E> From<(StatusCode, E)> for ApiError
where
    ApiErrorKind: From<E>,
{
    fn from(value: (StatusCode, E)) -> Self {
        Self {
            status: Some(value.0),
            kind: value.1.into(),
        }
    }
}

impl std::error::Error for ApiError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.kind {
            ApiErrorKind::OtherAnyhow(err) => Some(err.as_ref()),
            ApiErrorKind::OtherError(err) => Some(err),
            ApiErrorKind::LogReloadUnheard(err) => Some(err),
            ApiErrorKind::TorrentNotFound(_)
            | ApiErrorKind::DhtDisabled
            | ApiErrorKind::Unauthorized
            | ApiErrorKind::StatsNotLive
            | ApiErrorKind::UnknownMimeType
            | ApiErrorKind::LogReloadUnset
            | ApiErrorKind::OtherCore(_) => None,
        }
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#}", self.kind)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;

    // What a caller is sent for each kind of error, byte for byte.
    #[test]
    fn each_error_is_sent_as_it_always_was() {
        let internal = StatusCode::INTERNAL_SERVER_ERROR;
        let unheard = tokio::sync::mpsc::error::SendError("info".to_owned());
        let wrapped: anyhow::Result<()> = Err(anyhow::anyhow!("no such file"));
        for (error, sent) in [
            (
                ApiError::torrent_not_found(TorrentIdOrHash::Id(7)),
                r#"{"error_kind":"torrent_not_found","human_readable":"torrent not found 7","status":404,"status_text":"404 Not Found","id":7}"#,
            ),
            (
                ApiError::dht_disabled(),
                r#"{"error_kind":"dht_disabled","human_readable":"DHT is disabled","status":404,"status_text":"404 Not Found"}"#,
            ),
            (
                ApiError::unauthorized(),
                r#"{"error_kind":"unauthorized","human_readable":"unauthorized","status":401,"status_text":"401 Unauthorized"}"#,
            ),
            (
                (internal, ApiErrorKind::StatsNotLive).into(),
                r#"{"error_kind":"internal_error","human_readable":"torrent not live","status":500,"status_text":"500 Internal Server Error"}"#,
            ),
            (
                (internal, ApiErrorKind::UnknownMimeType).into(),
                r#"{"error_kind":"internal_error","human_readable":"cannot determine mime type for file","status":500,"status_text":"500 Internal Server Error"}"#,
            ),
            (
                (internal, ApiErrorKind::LogReloadUnset).into(),
                r#"{"error_kind":"internal_error","human_readable":"rust_log_reload_tx was not set","status":500,"status_text":"500 Internal Server Error"}"#,
            ),
            (
                (internal, ApiErrorKind::LogReloadUnheard(unheard)).into(),
                r#"{"error_kind":"internal_error","human_readable":"noone is listening to RUST_LOG changes: channel closed","status":500,"status_text":"500 Internal Server Error"}"#,
            ),
            (
                wrapped.context("error adding torrent").unwrap_err().into(),
                r#"{"error_kind":"internal_error","human_readable":"error adding torrent: no such file","status":500,"status_text":"500 Internal Server Error"}"#,
            ),
            (
                crate::core::Error::BadTorrentFileNoName.into(),
                r#"{"error_kind":"internal_error","human_readable":"torrent has a file with no name","status":500,"status_text":"500 Internal Server Error"}"#,
            ),
            (
                (
                    StatusCode::PRECONDITION_FAILED,
                    crate::Error::TorrentIsNotLive,
                )
                    .into(),
                r#"{"error_kind":"internal_error","human_readable":"torrent is not live","status":412,"status_text":"412 Precondition Failed"}"#,
            ),
        ] {
            assert_eq!(weaver_json::to_string(&error).unwrap(), sent, "{error:?}");
        }
    }
}
