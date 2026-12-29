// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use smb_share::{
    ConnectOptions, Credentials, DialRefused, Share, ShareDial, ShareError, ShareTarget,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use weaver_tunnel::pipe::{DialError, Dialer as _, HostLookupFailed, Purpose, Target, TimedOut};
use weaver_tunnel::resolution::record::LookupFailure;
use weaver_tunnel::{DialCause, NameFault, TunnelError, TunnelStream};

use super::ShareConfig;
use crate::proxies::{Consumer, NetworkRuntime};
use crate::servers::connectivity::SERVER_CONNECT_TIMEOUT;

// How many connections a share's route may hold at once.
pub const SHARE_CONNECTIONS: u16 = 4;

// Slack past the route's own budget before a dial is given up. The route
// books a leg that ran out of time against that leg, so its deadline comes
// first.
const ROUTE_BUDGET_BACKSTOP: Duration = Duration::from_secs(1);

// Opens an SMB connection on the saved route of the consumer it is for, and
// nowhere else: a route that is down, or gone, gives no stream.
pub struct ShareRouteDial {
    network: Arc<NetworkRuntime>,
    consumer: Consumer,
}

impl ShareRouteDial {
    pub fn new(network: Arc<NetworkRuntime>, consumer: Consumer) -> Self {
        Self { network, consumer }
    }
}

// What a tunnel on the route is told the connection is for.
fn purpose(consumer: Consumer) -> Purpose {
    match consumer {
        Consumer::Share(share) => Purpose::Share { share },
        Consumer::ShareDiscovery
        | Consumer::Server(_)
        | Consumer::Post(_)
        | Consumer::Rss(_)
        | Consumer::Outbound
        | Consumer::SignIn
        | Consumer::CrossSeedSearch
        | Consumer::Torrent(_) => Purpose::ShareHost,
    }
}

#[async_trait::async_trait]
impl ShareDial for ShareRouteDial {
    async fn dial(&self, target: &ShareTarget) -> Result<Box<dyn smb_share::Stream>, DialRefused> {
        let route = self
            .network
            .route(self.consumer, SHARE_CONNECTIONS, SERVER_CONNECT_TIMEOUT)
            .map_err(|_| DialRefused::RouteDown)?;
        let target = Target {
            host: target.host.clone(),
            port: target.port,
            purpose: purpose(self.consumer),
            addresses: Vec::new(),
        };
        let dialed = tokio::time::timeout(
            route.weighted.budget() + ROUTE_BUDGET_BACKSTOP,
            route.weighted.dial(&target),
        )
        .await
        .unwrap_or_else(|_| {
            Err(DialError::Timeout {
                stage: TimedOut::NetworkRoute,
            })
        })
        .map_err(|error| refused(&error))?;
        let egress = dialed.path.egress;
        Ok(Box::new(ShareStream {
            inner: self.network.paced_stream(dialed),
            network: Arc::clone(&self.network),
            egress,
        }))
    }
}

// A failed dial, as the share library names it.
fn refused(error: &DialError) -> DialRefused {
    match error {
        DialError::Destination(source) => {
            if let Some(failure) = resolver_failure(source) {
                return lookup_refused(failure);
            }
            carried(source)
                .or_else(|| error.dial_cause())
                .map_or(DialRefused::Unreachable, refused_beyond)
        }
        DialError::Refused(_) => DialRefused::Refused,
        DialError::I2pNameOffI2p { .. } | DialError::NotAnI2pName { .. } => {
            DialRefused::Unreachable
        }
        DialError::I2p(_) => error
            .dial_cause()
            .map_or(DialRefused::RouteDown, refused_beyond),
        DialError::Skipped(_)
        | DialError::AtCapacity(_)
        | DialError::SessionBudget
        | DialError::Bind(_)
        | DialError::Egress(_)
        | DialError::Hop { .. }
        | DialError::Timeout { .. }
        | DialError::Fatal(_) => DialRefused::RouteDown,
    }
}

// Why the host's own resolver found no address, when that is what failed.
fn resolver_failure(error: &std::io::Error) -> Option<LookupFailure> {
    let failed = error.get_ref()?.downcast_ref::<HostLookupFailed>()?;
    Some(failed.failure)
}

// What a proxy that tried the server itself says of it.
fn carried(error: &std::io::Error) -> Option<DialCause> {
    if let TunnelError::Dial { cause, .. } = error.get_ref()?.downcast_ref()? {
        Some(*cause)
    } else {
        None
    }
}

// Only an answer that gives no address is `NameNotFound`: a name whose
// lookup went unanswered may yet be found.
fn lookup_refused(failure: LookupFailure) -> DialRefused {
    match failure {
        LookupFailure::NoSuchName | LookupFailure::NoAddress => DialRefused::NameNotFound,
        LookupFailure::TimedOut
        | LookupFailure::ServerFailure
        | LookupFailure::NoReply
        | LookupFailure::Bogus
        | LookupFailure::DnssecUnavailable
        | LookupFailure::TlsFailed
        | LookupFailure::Other => DialRefused::Unreachable,
    }
}

// Why the far end could not be reached once the route carried the dial.
fn refused_beyond(cause: DialCause) -> DialRefused {
    match cause {
        DialCause::Refused => DialRefused::Refused,
        DialCause::Name(name) => match name {
            NameFault::Unknown | NameFault::NoAddress | NameFault::Invalid | NameFault::TooLong => {
                DialRefused::NameNotFound
            }
            NameFault::Unanswered
            | NameFault::SlotTimedOut
            | NameFault::ResolverStopped
            | NameFault::TooManyQueries => DialRefused::Unreachable,
        },
        DialCause::ChannelRefused(_)
        | DialCause::Session(_)
        | DialCause::DestinationSilent
        | DialCause::ChannelSilent
        | DialCause::TunnelSilent
        | DialCause::ConnectSilent
        | DialCause::Unaddressable
        | DialCause::Unreachable
        | DialCause::NoSocket
        | DialCause::NoUsableAddress => DialRefused::Unreachable,
    }
}

// A share's connection. What it reads is paced and counted as every read on
// its egress is; what it sends is counted in the egress's upload total.
struct ShareStream {
    inner: Box<dyn TunnelStream>,
    network: Arc<NetworkRuntime>,
    egress: u32,
}

impl AsyncRead for ShareStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for ShareStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(sent)) = &result {
            self.network.record_sent_bytes(self.egress, *sent as u64);
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

// How a caller gets a connection to a saved share.
#[async_trait::async_trait]
pub trait ShareConnector: Send + Sync {
    async fn connect(&self, share: &ShareConfig) -> Result<Share, ShareError>;
}

// Connects over the share's saved route.
pub struct RoutedConnector(pub Arc<NetworkRuntime>);

#[async_trait::async_trait]
impl ShareConnector for RoutedConnector {
    async fn connect(&self, share: &ShareConfig) -> Result<Share, ShareError> {
        connect_share(Arc::clone(&self.0), share).await
    }
}

// Connects to a saved share on its route and signs in. A share without a
// password is refused before anything is dialled.
pub async fn connect_share(
    network: Arc<NetworkRuntime>,
    share: &ShareConfig,
) -> Result<Share, ShareError> {
    let Some(password) = share.password.as_deref().filter(|p| !p.is_empty()) else {
        return Err(ShareError::SignInRefused);
    };
    Share::connect(
        Arc::new(ShareRouteDial::new(network, Consumer::Share(share.id))),
        ShareTarget {
            host: share.host.clone(),
            port: share.port,
            share: share.share.clone(),
        },
        Credentials::new(share.username.as_str(), password, share.domain.as_str()),
        ConnectOptions {
            require_encryption: share.require_encryption,
            ..ConnectOptions::default()
        },
    )
    .await
}

#[cfg(test)]
mod tests;
