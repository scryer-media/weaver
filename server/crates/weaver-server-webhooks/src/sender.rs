// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One webhook's request, written from an event and sent on the webhook's
// route. Nothing here logs or returns the address, a header or a secret, and
// no word of a transport's error leaves: only its kind does.

use std::borrow::Cow;
use std::time::{Duration, Instant, SystemTime};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use http::StatusCode;
use http::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, RETRY_AFTER};
use weaver_server_net_runtime::proxies::{
    FailedAt, FetchFailure, FetchFailureKind, ProxyRuntime, RoutedRequest, routed_send,
};
use weaver_server_postproc::post_processing::deliveries::DeliveryCause;
use weaver_server_postproc::post_processing::facts::{EventMessage, FactValue};
use weaver_server_postproc::post_processing::model::QueueEvent;
use weaver_server_secrets::{SecretId, SecretValues, placeholder};
use weaver_server_webhook_message::{
    Escape, Fact, FactKind, Facts, ID_HEADER, RenderError, SIGNATURE_HEADER, SecretText, Secrets,
    SigningKey, TIMESTAMP_HEADER, Template, sign, validate_header,
};

use crate::bounds::{MAX_BODY_BYTES, MAX_RETRY_AFTER, MAX_SENT_ADDRESS_BYTES, SEND_TIMEOUT};
use crate::check::{body_escape, known_kind};
use crate::links::IN_HEADER;
use crate::model::{Credential, Method, StoredSecret, Webhook, WebhookHeader};

const USER_AGENT: &str = concat!("weaver/", env!("CARGO_PKG_VERSION"));

// What one try came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Tried {
    Delivered(StatusCode),
    // Its route carried nothing, so nothing was asked of the receiver.
    RouteDown(DeliveryCause),
    // Another try may do better, no sooner than the receiver asked.
    Again {
        cause: DeliveryCause,
        status: Option<StatusCode>,
        after: Option<Duration>,
    },
    // No other try would do better.
    Failed {
        cause: DeliveryCause,
        status: Option<StatusCode>,
    },
}

impl Tried {
    fn failed(cause: DeliveryCause) -> Self {
        Self::Failed {
            cause,
            status: None,
        }
    }
}

// The facts of one event, as a template reads them.
pub(crate) struct Told<'a>(pub &'a EventMessage<'a>);

impl Facts for Told<'_> {
    // One another event has is empty.
    fn fact(&self, name: &str) -> Option<Fact<'_>> {
        if let Some(value) = self.0.fact(name) {
            return Some(match value {
                FactValue::Text(text) => Fact::Text(text),
                FactValue::List(items) => Fact::List(items),
            });
        }
        known_kind(QueueEvent::ALL, name).map(|kind| match kind {
            FactKind::Text => Fact::Text("".into()),
            FactKind::List => Fact::List(Vec::new()),
        })
    }
}

// The values of the secrets a webhook links.
struct Values<'a>(&'a SecretValues);

impl Secrets for Values<'_> {
    fn secret(&self, id: &str) -> Option<SecretText<'_>> {
        self.0.open(&SecretId::new(id)).map(SecretText::Value)
    }
}

fn written(
    template: &str,
    message: &EventMessage<'_>,
    secrets: &SecretValues,
    escape: Escape,
    limit: usize,
    invalid: DeliveryCause,
) -> Result<String, DeliveryCause> {
    Template::parse(template)
        .map_err(|_| invalid)?
        .render(&Told(message), &Values(secrets), escape, limit)
        .map_err(|error| match error {
            RenderError::TooLong { .. } => DeliveryCause::MessageTooLong,
            RenderError::NoSecret { .. } => DeliveryCause::SecretUnreadable,
            RenderError::Template(_) => invalid,
        })
}

fn opened(secret: &StoredSecret) -> Result<Option<&str>, DeliveryCause> {
    match secret {
        StoredSecret::None => Ok(None),
        StoredSecret::Open(secret) => Ok(Some(secret)),
        StoredSecret::Sealed => Err(DeliveryCause::SecretUnreadable),
    }
}

fn credential<'a>(
    credential: &'a Credential,
    secrets: &'a SecretValues,
) -> Result<Option<&'a str>, DeliveryCause> {
    match credential {
        Credential::Typed(secret) => opened(secret),
        Credential::Linked(secret) => secrets
            .open(&SecretId::new(secret.id.as_str()))
            .map(Some)
            .ok_or(DeliveryCause::SecretUnreadable),
    }
}

// A header's value with its secrets in it. None for one left out: a header
// stored without a value is not sent empty.
fn header_value(
    header: &WebhookHeader,
    secrets: &SecretValues,
) -> Result<Option<HeaderValue>, DeliveryCause> {
    let Some(stored) = opened(&header.value)? else {
        return Ok(None);
    };
    let value = placeholder::filled(stored, IN_HEADER, &|id| {
        let value = secrets.open(id).ok_or(DeliveryCause::SecretUnreadable)?;
        Ok(Cow::Borrowed(value))
    })?;
    // What was typed was checked as it was saved.
    if placeholder::ids(stored, IN_HEADER).next().is_some() {
        validate_header(&header.name, &value).map_err(|_| DeliveryCause::SecretUnusable)?;
    }
    if value.trim().is_empty() {
        return Ok(None);
    }
    secret_value(&value).map(Some)
}

fn secret_value(value: &str) -> Result<HeaderValue, DeliveryCause> {
    let mut value = HeaderValue::from_str(value).map_err(|_| DeliveryCause::Internal)?;
    value.set_sensitive(true);
    Ok(value)
}

// The request that tells `webhook` of `message`, signed at `now_ms`.
fn request(
    webhook: &Webhook,
    secrets: &SecretValues,
    message: &EventMessage<'_>,
    now_ms: i64,
) -> Result<RoutedRequest, DeliveryCause> {
    let address = opened(&webhook.address)?.ok_or(DeliveryCause::BadAddress)?;
    let address = written(
        address,
        message,
        secrets,
        Escape::Url,
        MAX_SENT_ADDRESS_BYTES,
        DeliveryCause::BadAddress,
    )?;
    let url = url::Url::parse(&address).map_err(|_| DeliveryCause::BadAddress)?;
    let mut headers = HeaderMap::new();
    for header in &webhook.headers {
        let Some(value) = header_value(header, secrets)? else {
            continue;
        };
        headers.insert(
            HeaderName::from_bytes(header.name.as_bytes()).map_err(|_| DeliveryCause::Internal)?,
            value,
        );
    }
    let password = credential(&webhook.password, secrets)?;
    if webhook.username.is_some() || password.is_some() {
        let pair = format!(
            "{}:{}",
            webhook.username.as_deref().unwrap_or_default(),
            password.unwrap_or_default()
        );
        headers.insert(
            AUTHORIZATION,
            secret_value(&format!("Basic {}", STANDARD.encode(pair)))?,
        );
    }
    let method = match webhook.method {
        Method::Post => http::Method::POST,
        Method::Put => http::Method::PUT,
        Method::Get => http::Method::GET,
    };
    let body = match (webhook.method, &webhook.body_template) {
        (Method::Get, _) => String::new(),
        (Method::Post | Method::Put, template) => {
            // The default message is JSON whatever a template would be.
            let (mime, body) = match template {
                Some(template) => (
                    webhook.content_type.mime(),
                    written(
                        template,
                        message,
                        secrets,
                        body_escape(webhook.content_type),
                        MAX_BODY_BYTES,
                        DeliveryCause::Internal,
                    )?,
                ),
                None => (
                    crate::model::ContentType::Json.mime(),
                    message
                        .default_body()
                        .map_err(|_| DeliveryCause::Internal)?,
                ),
            };
            headers.insert(CONTENT_TYPE, HeaderValue::from_static(mime));
            body
        }
    };
    let timestamp = u64::try_from(now_ms / 1_000).map_err(|_| DeliveryCause::Internal)?;
    headers.insert(
        ID_HEADER,
        HeaderValue::from_str(message.delivery_id).map_err(|_| DeliveryCause::Internal)?,
    );
    headers.insert(TIMESTAMP_HEADER, HeaderValue::from(timestamp));
    if let Some(secret) = credential(&webhook.signing_secret, secrets)? {
        let key = SigningKey::of(secret).map_err(|_| match &webhook.signing_secret {
            Credential::Typed(_) => DeliveryCause::Internal,
            // It was given another value since it was linked.
            Credential::Linked(_) => DeliveryCause::SecretUnusable,
        })?;
        let signature = sign(&key, message.delivery_id, timestamp, body.as_bytes());
        headers.insert(
            SIGNATURE_HEADER,
            HeaderValue::from_str(&signature.to_string()).map_err(|_| DeliveryCause::Internal)?,
        );
    }
    Ok(RoutedRequest {
        label: "webhook",
        method,
        url,
        headers,
        body: body.into(),
        timeout: SEND_TIMEOUT,
        user_agent: USER_AGENT,
    })
}

// How long the receiver asked to be left alone, in seconds or until a date.
fn retry_after(headers: &HeaderMap, now_ms: i64) -> Option<Duration> {
    let asked = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    let wait = match asked.parse::<u64>() {
        Ok(seconds) => Duration::from_secs(seconds),
        Err(_) => {
            let now = SystemTime::UNIX_EPOCH
                + Duration::from_millis(u64::try_from(now_ms).unwrap_or_default());
            httpdate::parse_http_date(asked)
                .ok()?
                .duration_since(now)
                .ok()?
        }
    };
    Some(wait.min(MAX_RETRY_AFTER))
}

fn answered(status: StatusCode, headers: &HeaderMap, now_ms: i64) -> Tried {
    if status.is_success() {
        Tried::Delivered(status)
    } else if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
        Tried::Again {
            cause: DeliveryCause::HttpStatus,
            status: Some(status),
            after: retry_after(headers, now_ms),
        }
    } else {
        Tried::Failed {
            cause: DeliveryCause::HttpStatus,
            status: Some(status),
        }
    }
}

fn not_carried(failure: &FetchFailure) -> Tried {
    let again = |cause| Tried::Again {
        cause,
        status: None,
        after: None,
    };
    match failure.at {
        FailedAt::Route => {
            let cause = match failure.kind {
                FetchFailureKind::RoutesChanging => DeliveryCause::RoutesChanging,
                FetchFailureKind::NoRoute
                | FetchFailureKind::Resolve
                | FetchFailureKind::AddressRefused
                | FetchFailureKind::Tls
                | FetchFailureKind::TimedOut
                | FetchFailureKind::Refused
                | FetchFailureKind::Connection
                | FetchFailureKind::Url
                | FetchFailureKind::Redirect
                | FetchFailureKind::I2pHostOffI2p
                | FetchFailureKind::OtherHostOnI2p
                | FetchFailureKind::HttpsOnI2p => DeliveryCause::NoRoute,
            };
            // A route that ended under a request may have delivered it.
            return if failure.asked {
                again(cause)
            } else {
                Tried::RouteDown(cause)
            };
        }
        FailedAt::Destination => {}
    }
    match failure.kind {
        FetchFailureKind::Resolve => again(DeliveryCause::NameUnresolved),
        FetchFailureKind::AddressRefused => Tried::failed(DeliveryCause::AddressRefused),
        FetchFailureKind::Tls => again(DeliveryCause::Tls),
        FetchFailureKind::TimedOut => again(DeliveryCause::TimedOut),
        FetchFailureKind::NoRoute
        | FetchFailureKind::RoutesChanging
        | FetchFailureKind::Refused
        | FetchFailureKind::Connection => again(DeliveryCause::Connection),
        FetchFailureKind::Url | FetchFailureKind::Redirect => {
            Tried::failed(DeliveryCause::BadAddress)
        }
        FetchFailureKind::I2pHostOffI2p => Tried::failed(DeliveryCause::I2pHostOffI2p),
        FetchFailureKind::OtherHostOnI2p => Tried::failed(DeliveryCause::OtherHostOnI2p),
        FetchFailureKind::HttpsOnI2p => Tried::failed(DeliveryCause::HttpsOnI2p),
    }
}

// Tell `webhook`, whose linked secrets hold `secrets`, of `message`, once, and
// how long that took.
pub(crate) async fn send(
    proxies: &ProxyRuntime,
    webhook: &Webhook,
    secrets: &SecretValues,
    message: &EventMessage<'_>,
    now_ms: i64,
) -> (Tried, Duration) {
    let started = Instant::now();
    let tried = match request(webhook, secrets, message, now_ms) {
        Err(cause) => Tried::failed(cause),
        Ok(request) => match routed_send(proxies, webhook.route.consumer(), &request).await {
            Ok(reply) => answered(reply.status, &reply.headers, now_ms),
            Err(failure) => not_carried(&failure),
        },
    };
    (tried, started.elapsed())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asked(value: &str, now_ms: i64) -> Option<Duration> {
        let headers = HeaderMap::from_iter([(RETRY_AFTER, HeaderValue::from_str(value).unwrap())]);
        retry_after(&headers, now_ms)
    }

    #[test]
    fn a_receiver_may_put_a_try_off_so_far_and_no_further() {
        assert_eq!(asked("120", 0), Some(Duration::from_secs(120)));
        assert_eq!(
            asked("Thu, 01 Jan 1970 00:10:00 GMT", 540_000),
            Some(Duration::from_secs(60))
        );
        assert_eq!(asked("Thu, 01 Jan 1970 00:10:00 GMT", 900_000), None);
        assert_eq!(asked("999999", 0), Some(MAX_RETRY_AFTER));
        assert_eq!(asked("soon", 0), None);
    }

    #[test]
    fn an_answer_is_tried_again_only_where_that_may_help() {
        let of =
            |status: u16| answered(StatusCode::from_u16(status).unwrap(), &HeaderMap::new(), 0);
        assert_eq!(of(204), Tried::Delivered(StatusCode::NO_CONTENT));
        for status in [429, 500, 503] {
            assert!(matches!(of(status), Tried::Again { .. }), "{status}");
        }
        for status in [302, 400, 404, 410] {
            assert!(matches!(of(status), Tried::Failed { .. }), "{status}");
        }
    }
}
