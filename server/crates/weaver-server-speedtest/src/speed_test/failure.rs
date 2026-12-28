// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::error::Error;
use std::fmt::{self, Debug, Display, Formatter};
use std::sync::Arc;

use super::asked::AskedUrl;

// The typed failure behind a report, held by all who carry it: the component
// that met it owns its type, and the report its words. Two are equal when
// they say the same.
#[derive(Clone)]
pub struct Cause(Arc<dyn Error + Send + Sync>);

impl Cause {
    pub fn new(fault: impl Error + Send + Sync + 'static) -> Self {
        Self(Arc::new(fault))
    }

    // The failure itself, for whoever knows its type.
    pub fn is<E: Error + 'static>(&self) -> bool {
        self.0.is::<E>()
    }
}

impl Display for Cause {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(&self.0, f)
    }
}

impl Debug for Cause {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Debug::fmt(&self.0, f)
    }
}

impl PartialEq for Cause {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.to_string() == other.to_string()
    }
}

impl Eq for Cause {}

// Why a run that started failed, or why one of its connections ended. A
// cause of its own is a variant a client words itself; `Display` is the
// daemon's own account, naming the URL, host or status, for logs and for a
// cause a client has no words for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpeedTestFailure {
    // The provider answered HTTP 429: it is rate limiting this address.
    RateLimited {
        url: String,
    },
    // The provider answered another status that is not a success.
    HttpStatus {
        url: String,
        status: u16,
    },
    TlsVerification {
        host: String,
    },
    // The host did not resolve through the leg; `reason` is the resolver's,
    // absent when it answered with no address.
    Unresolved {
        host: String,
        reason: Option<Cause>,
    },
    // The host resolves to an address the egress block rules refuse.
    AddressNotAllowed {
        host: String,
    },
    EgressQuotaUsed {
        egress: u32,
    },
    NoLegUp,
    // The live pool would not lend the server's connections.
    LeaseRefused {
        server: u32,
        name: String,
        reason: weaver_server_base::operations::speed_test::LeaseRefusal,
    },
    ServerLeftPool,
    // Stopped from outside the run, as when Weaver shuts down.
    Stopped,
    // Stopped on a fault of its own.
    StoppedUnexpectedly,
    // Nothing was received, and no connection said why.
    NoBytes,
    // Any other cause, in its own words.
    Other(Cause),
}

impl SpeedTestFailure {
    // A cause with no variant of its own.
    pub fn other(fault: impl Error + Send + Sync + 'static) -> Self {
        Self::Other(Cause::new(fault))
    }

    // A GET of `url` answered with `status`, which is not a success.
    pub fn answered(url: &AskedUrl, status: http::StatusCode) -> Self {
        if status == http::StatusCode::TOO_MANY_REQUESTS {
            Self::RateLimited {
                url: url.to_string(),
            }
        } else {
            Self::HttpStatus {
                url: url.to_string(),
                status: status.as_u16(),
            }
        }
    }

    // The values a client's sentence for the failure may name.
    pub fn params(&self) -> weaver_json::Map {
        let value = match self {
            Self::RateLimited { url } => weaver_json::json!({ "url": url }),
            Self::HttpStatus { url, status } => {
                weaver_json::json!({ "url": url, "status": status })
            }
            Self::TlsVerification { host }
            | Self::Unresolved { host, .. }
            | Self::AddressNotAllowed { host } => weaver_json::json!({ "host": host }),
            Self::EgressQuotaUsed { egress } => weaver_json::json!({ "egressId": egress }),
            Self::LeaseRefused {
                server,
                name,
                reason,
            } => {
                weaver_json::json!({ "serverId": server, "name": name, "reason": reason.to_string() })
            }
            Self::NoLegUp
            | Self::ServerLeftPool
            | Self::Stopped
            | Self::StoppedUnexpectedly
            | Self::NoBytes
            | Self::Other(_) => return weaver_json::Map::new(),
        };
        match value {
            weaver_json::Value::Object(params) => params,
            _ => weaver_json::Map::new(),
        }
    }
}

// A status as an HTTP status line words it: "429 Too Many Requests".
fn status_line(status: u16) -> String {
    http::StatusCode::from_u16(status)
        .map(|status| status.to_string())
        .unwrap_or_else(|_| status.to_string())
}

impl Display for SpeedTestFailure {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::RateLimited { url } => write!(
                f,
                "GET {url} answered HTTP {}",
                http::StatusCode::TOO_MANY_REQUESTS
            ),
            Self::HttpStatus { url, status } => {
                write!(f, "GET {url} answered HTTP {}", status_line(*status))
            }
            Self::TlsVerification { host } => write!(f, "TLS verification failed for {host}"),
            Self::Unresolved {
                host,
                reason: Some(reason),
            } => write!(f, "could not resolve {host}: {reason}"),
            Self::Unresolved { host, reason: None } => write!(f, "no address resolved for {host}"),
            Self::AddressNotAllowed { host } => {
                write!(f, "{host} resolves to an address that is not allowed")
            }
            Self::EgressQuotaUsed { egress } => {
                write!(f, "egress {egress} has used its download quota")
            }
            Self::NoLegUp => f.write_str("no leg is up"),
            Self::LeaseRefused { name, reason, .. } => {
                write!(f, "server {name} cannot lend its connections: {reason}")
            }
            Self::ServerLeftPool => f.write_str("the server left the live pool"),
            Self::Stopped => f.write_str("the speed test was stopped"),
            Self::StoppedUnexpectedly => f.write_str("the speed test stopped unexpectedly"),
            Self::NoBytes => f.write_str("no bytes were received"),
            Self::Other(cause) => Display::fmt(cause, f),
        }
    }
}

impl Error for SpeedTestFailure {}
