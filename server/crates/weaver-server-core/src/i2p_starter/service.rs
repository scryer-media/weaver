// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Fetches a newer signed starter list on the update check's schedule, and
//! gives it to the list's owner and to the running router. The address book
//! for browsing comes the same way, then and when it is asked for.

use super::fetch::{self, Fetched, FetchedBook};
use crate::proxies::ProxyRuntime;
use crate::proxies::i2p_list::{Failure, Kept, Release, read_book};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, info};
use weaver_server_db::persistence::i2p::{BookRelease, UnixSeconds};

type Download<'a, T> = Pin<Box<dyn Future<Output = Result<Option<T>, Failure>> + Send + 'a>>;

// The download, apart so tests can supply one without the network.
trait ListFetcher: Send + Sync + 'static {
    /// The newest release, or none when it is `in_use` already.
    fn newer(&self, in_use: Release) -> Download<'_, Fetched>;
    /// The newest release's address book, or none when it is `held` already.
    fn newer_book(&self, held: Option<Release>) -> Download<'_, FetchedBook>;
}

struct RoutedFetcher(Arc<ProxyRuntime>);

impl ListFetcher for RoutedFetcher {
    fn newer(&self, in_use: Release) -> Download<'_, Fetched> {
        Box::pin(fetch::newer(&self.0, in_use))
    }

    fn newer_book(&self, held: Option<Release>) -> Download<'_, FetchedBook> {
        Box::pin(fetch::newer_book(&self.0, held))
    }
}

fn now() -> Option<UnixSeconds> {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    Some(UnixSeconds(since.as_secs()))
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

/// Why the address book is looked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BookAsked {
    /// The schedule came round.
    Tick,
    /// Browsing was turned on, or the operator asked.
    Operator,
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

    async fn book_pass(&self, asked: BookAsked) -> Result<Pass, Failure> {
        let network = &self.proxies.network;
        if !network.i2p_browsing_built() {
            return Ok(Pass::NotWanted);
        }
        let store = network.i2p_browsing_store();
        if !store
            .settings()
            .await
            .map_err(|_| Failure::Storage)?
            .enabled
        {
            return Ok(Pass::NotWanted);
        }
        let wanted = match asked {
            BookAsked::Operator => true,
            BookAsked::Tick => {
                network.i2p_browsing_routed().is_ok()
                    && network
                        .i2p_store()
                        .map_err(|_| Failure::Storage)?
                        .list_settings()
                        .await
                        .map_err(|_| Failure::Storage)?
                        .auto_update
            }
        };
        if !wanted {
            return Ok(Pass::NotWanted);
        }
        let held = store
            .book_release()
            .await
            .map_err(|_| Failure::Storage)?
            .map(|held| Release::from(held.release));
        let Some(FetchedBook {
            release,
            form,
            file,
            bundle,
        }) = self.fetcher.newer_book(held).await?
        else {
            return Ok(Pass::Current);
        };
        if held.is_some_and(|held| release < held) {
            return Err(Failure::Older);
        }
        let entries = read_book(release, form, file, bundle).await?;
        let names = entries.len();
        let book = BookRelease {
            release: release.number(),
            fetched_at: now().ok_or(Failure::Storage)?,
        };
        if !store
            .replace_book(book, entries)
            .await
            .map_err(|_| Failure::Storage)?
        {
            return Ok(Pass::NotWanted);
        }
        info!(
            release = release.number(),
            names, "a newer I2P address book is in use"
        );
        Ok(Pass::Updated)
    }

    async fn update_book(&self, asked: BookAsked) {
        let result = self.book_pass(asked).await;
        let browsing = self.proxies.network.i2p_browsing();
        match result {
            Ok(Pass::NotWanted) => {}
            Ok(Pass::Current | Pass::Updated) => browsing.note_book(None),
            Err(failure) => {
                browsing.note_book(Some(failure));
                debug!(?failure, "the I2P address book was not updated");
            }
        }
    }

    /// Run a pass on each of `ticks`, and one for the address book each time
    /// it is asked for. Ends with the ticks' sender, or when
    /// the caller aborts it at shutdown.
    pub fn start_background_loop(self, mut ticks: watch::Receiver<u64>) -> JoinHandle<()> {
        let browsing = Arc::clone(self.proxies.network.i2p_browsing());
        let mut asks = browsing.book_wanted();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    ticked = ticks.changed() => {
                        if ticked.is_err() {
                            break;
                        }
                        let result = self.pass().await;
                        self.proxies.network.i2p_lists().note(result.err());
                        if let Err(failure) = result {
                            debug!(?failure, "the I2P starter list was not updated");
                        }
                        self.update_book(BookAsked::Tick).await;
                    }
                    asked = asks.changed() => {
                        if asked.is_err() {
                            break;
                        }
                        let ask = *asks.borrow_and_update();
                        self.update_book(BookAsked::Operator).await;
                        browsing.answered_book(ask);
                    }
                }
            }
        })
    }
}

#[cfg(test)]
#[path = "service_tests.rs"]
mod tests;
