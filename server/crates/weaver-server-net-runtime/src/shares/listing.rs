// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use smb_share::{Credentials, Share, ShareError};

use super::{ShareConfig, ShareInvalid, ShareRouteDial, model::validate_host};
use crate::proxies::{Consumer, NetworkRuntime};

// The most shares of one server that are answered.
pub const MAX_LISTED_SHARES: usize = 1000;

// A server and the account that asks it for its shares.
#[derive(Clone, PartialEq, Eq)]
pub struct ShareHost {
    // Whose route the server is reached on.
    pub consumer: Consumer,
    pub host: String,
    pub port: u16,
    pub username: String,
    pub domain: String,
    pub password: String,
    // Refuse a connection the server does not encrypt.
    pub require_encryption: bool,
}

// Never prints the password.
impl std::fmt::Debug for ShareHost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            consumer,
            host,
            port,
            username,
            domain,
            password: _,
            require_encryption,
        } = self;
        f.debug_struct("ShareHost")
            .field("consumer", consumer)
            .field("host", host)
            .field("port", port)
            .field("username", username)
            .field("domain", domain)
            .field("password", &"[REDACTED]")
            .field("require_encryption", require_encryption)
            .finish()
    }
}

impl ShareHost {
    // The server of a saved share, on that share's route.
    pub fn saved(share: ShareConfig) -> Self {
        Self {
            consumer: Consumer::Share(share.id),
            host: share.host,
            port: share.port,
            username: share.username,
            domain: share.domain,
            password: share.password.unwrap_or_default(),
            require_encryption: share.require_encryption,
        }
    }
}

impl ShareHost {
    // Whether there is a server and an account to ask it with. A missing
    // password is the server's to refuse, as when a share is tested.
    pub fn validate(&self) -> Result<(), ShareInvalid> {
        validate_host(&self.host)?;
        if self.port == 0 {
            return Err(ShareInvalid::PortZero);
        }
        if self.username.trim().is_empty() {
            return Err(ShareInvalid::UsernameEmpty);
        }
        Ok(())
    }
}

// Asks a server which shares it has.
#[async_trait::async_trait]
pub trait ShareLister: Send + Sync {
    async fn list(&self, host: &ShareHost) -> Result<Vec<String>, ShareError>;
}

// Asks on the saved route of the host's consumer.
pub struct RoutedLister(pub Arc<NetworkRuntime>);

#[async_trait::async_trait]
impl ShareLister for RoutedLister {
    async fn list(&self, host: &ShareHost) -> Result<Vec<String>, ShareError> {
        Share::list_shares(
            Arc::new(ShareRouteDial::new(Arc::clone(&self.0), host.consumer)),
            &host.host,
            host.port,
            Credentials::new(
                host.username.as_str(),
                host.password.as_str(),
                host.domain.as_str(),
            ),
        )
        .await
    }
}

// The disk shares of a server, in name order. An account without a password
// is refused before anything is dialled, and so is a host whose connections
// must be encrypted: a listing cannot hold its connection to that.
pub async fn list_host_shares(
    lister: &dyn ShareLister,
    host: &ShareHost,
) -> Result<Vec<String>, ShareError> {
    if host.password.is_empty() {
        return Err(ShareError::SignInRefused);
    }
    if host.require_encryption {
        return Err(ShareError::EncryptionUnavailable);
    }
    let mut shares = lister.list(host).await?;
    shares.sort_unstable();
    shares.truncate(MAX_LISTED_SHARES);
    Ok(shares)
}
