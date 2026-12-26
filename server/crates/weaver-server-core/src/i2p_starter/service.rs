// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Fetches a newer signed starter list on the update check's schedule, and
//! gives it to the list's owner and to the running router.

use super::fetch::{self, Fetched};
use crate::proxies::ProxyRuntime;
use crate::proxies::i2p_list::{Failure, Kept, Release};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, info};

type Download<'a> = Pin<Box<dyn Future<Output = Result<Option<Fetched>, Failure>> + Send + 'a>>;

// The download, apart so tests can supply one without the network.
trait ListFetcher: Send + Sync + 'static {
    /// The newest release, or none when it is `in_use` already.
    fn newer(&self, in_use: Release) -> Download<'_>;
}

struct RoutedFetcher(Arc<ProxyRuntime>);

impl ListFetcher for RoutedFetcher {
    fn newer(&self, in_use: Release) -> Download<'_> {
        Box::pin(fetch::newer(&self.0, in_use))
    }
}

/// What a pass did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pass {
    /// Updating is off, the built-in list is, or no saved route uses the
    /// built-in I2P router. No host was contacted.
    NotWanted,
    /// The list in use is the newest.
    Current,
    /// A newer list is in use from here.
    Updated,
}

pub struct StarterListService {
    proxies: Arc<ProxyRuntime>,
    fetcher: Box<dyn ListFetcher>,
}

impl StarterListService {
    /// Downloads over Default outbound, and fails closed with it.
    pub fn new(proxies: Arc<ProxyRuntime>) -> Self {
        let fetcher = Box::new(RoutedFetcher(proxies.clone()));
        Self { proxies, fetcher }
    }

    async fn pass(&self) -> Result<Pass, Failure> {
        let network = &self.proxies.network;
        let store = network.i2p_store().map_err(|_| Failure::Storage)?;
        let settings = store.list_settings().await.map_err(|_| Failure::Storage)?;
        if !settings.auto_update || settings.built_in_disabled || network.i2p_route_key().is_err() {
            return Ok(Pass::NotWanted);
        }
        let lists = network.i2p_lists();
        let in_use = lists
            .signed(&store)
            .await
            .map_err(|_| Failure::Storage)?
            .release();
        let Some(Fetched {
            release,
            list,
            bundle,
        }) = self.fetcher.newer(in_use).await?
        else {
            return Ok(Pass::Current);
        };
        match lists.keep(&store, release, list, bundle).await? {
            Kept::Current => return Ok(Pass::Current),
            Kept::Newer => info!(
                release = release.number(),
                "a newer I2P starter list is in use"
            ),
        }
        if let Some(_changing) = network.lock_i2p_mutations().await {
            network.apply_newer_i2p_list().await;
        }
        Ok(Pass::Updated)
    }

    /// Run a pass on each of `ticks`. Ends with the ticks' sender, or when
    /// the caller aborts it at shutdown.
    pub fn start_background_loop(self, mut ticks: watch::Receiver<u64>) -> JoinHandle<()> {
        tokio::spawn(async move {
            while ticks.changed().await.is_ok() {
                let result = self.pass().await;
                self.proxies.network.i2p_lists().note(result.err());
                if let Err(failure) = result {
                    debug!(?failure, "the I2P starter list was not updated");
                }
            }
        })
    }
}

#[cfg(test)]
#[path = "service_tests.rs"]
mod tests;
