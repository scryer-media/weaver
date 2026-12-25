// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Keeps the newest verified signed list in memory for the operator to
//! preview. Only its release number is saved, so that no older list is given
//! after it, across restarts too.

use super::fetch::{self, Fetched};
use super::{Failure, Release, verify};
use crate::persistence::Database;
use crate::proxies::ProxyRuntime;
use crate::settings::{persistence::SettingsPersistenceQueries, queries::SettingsQueries};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::debug;

// Settings key holding the highest release number verified, in digits.
const RELEASE_SETTING_KEY: &str = "i2p_starter_release";

/// A signed starter list whose signature holds. Nothing in it is trusted
/// until the operator accepts it.
#[derive(Debug)]
pub struct Verified {
    pub release: Release,
    pub json: String,
}

type Download<'a> = Pin<Box<dyn Future<Output = Result<Fetched, Failure>> + Send + 'a>>;

// The download, apart so tests can supply one without the network.
trait ListFetcher: Send + Sync + 'static {
    fn newest(&self) -> Download<'_>;
}

struct RoutedFetcher(Arc<ProxyRuntime>);

impl ListFetcher for RoutedFetcher {
    fn newest(&self) -> Download<'_> {
        Box::pin(fetch::newest(&self.0))
    }
}

#[derive(Clone)]
pub struct StarterListService {
    inner: Arc<Inner>,
}

struct Inner {
    db: Database,
    fetcher: Box<dyn ListFetcher>,
    // Held from the download to `latest`, so the background loop and an
    // operator never fetch at the same time.
    fetching: tokio::sync::Mutex<()>,
    latest: Mutex<Option<Arc<Verified>>>,
}

impl Inner {
    // The last verified list. It is only ever replaced whole, so a holder
    // that panicked leaves nothing half written.
    fn held(&self) -> MutexGuard<'_, Option<Arc<Verified>>> {
        self.latest.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn saved_release(db: &Database) -> Result<Option<Release>, Failure> {
    db.get_setting(RELEASE_SETTING_KEY)
        .map_err(|_| Failure::Storage)?
        .map(|digits| Release::from_digits(&digits).ok_or(Failure::Storage))
        .transpose()
}

// Save `release` as the highest verified, unless a later one is saved.
fn raise_release(db: &Database, release: Release) -> Result<(), Failure> {
    match saved_release(db)? {
        Some(saved) if saved > release => Err(Failure::Older),
        Some(saved) if saved == release => Ok(()),
        Some(_) | None => db
            .set_setting(RELEASE_SETTING_KEY, &release.number().to_string())
            .map_err(|_| Failure::Storage),
    }
}

impl StarterListService {
    /// Downloads over Default outbound, and fails closed with it.
    pub fn new(db: Database, proxies: Arc<ProxyRuntime>) -> Self {
        Self::with_fetcher(db, Box::new(RoutedFetcher(proxies)))
    }

    fn with_fetcher(db: Database, fetcher: Box<dyn ListFetcher>) -> Self {
        Self {
            inner: Arc::new(Inner {
                db,
                fetcher,
                fetching: tokio::sync::Mutex::new(()),
                latest: Mutex::new(None),
            }),
        }
    }

    /// Download the newest signed list, check its signature and that no later
    /// release was verified before, and keep it. A call made while another
    /// runs waits for it first. A failure leaves the kept list as it was.
    pub async fn fetch_now(&self) -> Result<Arc<Verified>, Failure> {
        let _fetching = self.inner.fetching.lock().await;
        let Fetched {
            release,
            list,
            bundle,
        } = self.inner.fetcher.newest().await?;
        let json = verify(list, bundle, release).await?;
        let db = self.inner.db.clone();
        tokio::task::spawn_blocking(move || raise_release(&db, release))
            .await
            .map_err(|_| Failure::Storage)??;
        let verified = Arc::new(Verified { release, json });
        *self.inner.held() = Some(verified.clone());
        Ok(verified)
    }

    /// The last list verified since this process started. Contacts no host.
    pub fn latest(&self) -> Option<Arc<Verified>> {
        self.inner.held().clone()
    }

    /// Fetch on each of `ticks` while `in_use`. Ends with the ticks' sender.
    pub fn start_background_loop(
        &self,
        mut ticks: watch::Receiver<u64>,
        in_use: impl Fn() -> bool + Send + 'static,
    ) -> JoinHandle<()> {
        let service = self.clone();
        tokio::spawn(async move {
            while ticks.changed().await.is_ok() {
                if !in_use() {
                    continue;
                }
                if let Err(failure) = service.fetch_now().await {
                    debug!(?failure, "I2P starter list was not fetched");
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{BUNDLE, LIST, release};
    use super::*;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, Ordering};

    // Hands out its answers in order, counting the calls and refusing two at
    // once. No socket is ever opened.
    struct Scripted {
        answers: Mutex<VecDeque<Result<Fetched, Failure>>>,
        calls: watch::Sender<usize>,
        running: AtomicBool,
    }

    impl ListFetcher for Arc<Scripted> {
        fn newest(&self) -> Download<'_> {
            Box::pin(async move {
                assert!(
                    !self.running.swap(true, Ordering::SeqCst),
                    "two downloads at once"
                );
                self.calls.send_modify(|calls| *calls += 1);
                tokio::task::yield_now().await;
                self.running.store(false, Ordering::SeqCst);
                self.answers.lock().unwrap().pop_front().unwrap()
            })
        }
    }

    // The signed bytes of release 2, offered as the release `tag` names.
    fn offered(tag: &str) -> Result<Fetched, Failure> {
        Ok(Fetched {
            release: release(tag),
            list: LIST.to_vec(),
            bundle: BUNDLE.to_vec(),
        })
    }

    fn service(
        db: &Database,
        answers: Vec<Result<Fetched, Failure>>,
    ) -> (StarterListService, Arc<Scripted>) {
        let scripted = Arc::new(Scripted {
            answers: Mutex::new(answers.into()),
            calls: watch::channel(0).0,
            running: AtomicBool::new(false),
        });
        let service = StarterListService::with_fetcher(db.clone(), Box::new(scripted.clone()));
        (service, scripted)
    }

    fn db() -> Database {
        Database::open_in_memory().unwrap()
    }

    #[test]
    fn the_saved_release_is_only_ever_raised() {
        let db = db();
        assert_eq!(saved_release(&db), Ok(None));
        assert_eq!(raise_release(&db, release("v5")), Ok(()));
        assert_eq!(raise_release(&db, release("v3")), Err(Failure::Older));
        assert_eq!(saved_release(&db), Ok(Some(release("v5"))));
        assert_eq!(raise_release(&db, release("v10")), Ok(()));
        assert_eq!(db.get_setting(RELEASE_SETTING_KEY).unwrap().unwrap(), "10");
    }

    #[test]
    fn an_unreadable_saved_release_is_a_storage_failure() {
        let db = db();
        for text in ["", "0", "v5", "05", "-1", "1234567890"] {
            db.set_setting(RELEASE_SETTING_KEY, text).unwrap();
            assert_eq!(saved_release(&db), Err(Failure::Storage), "{text:?}");
            assert_eq!(raise_release(&db, release("v9")), Err(Failure::Storage));
            assert_eq!(db.get_setting(RELEASE_SETTING_KEY).unwrap().unwrap(), text);
        }
    }

    #[tokio::test]
    async fn a_verified_list_is_kept_and_a_failure_leaves_it() {
        let db = db();
        let (service, _) = service(
            &db,
            vec![offered("v2"), Err(Failure::Unreachable), offered("v9")],
        );
        assert!(service.latest().is_none());
        let given = service.fetch_now().await.unwrap();
        assert_eq!(given.release, release("v2"));
        assert_eq!(given.json.as_bytes(), LIST);
        assert!(Arc::ptr_eq(&given, &service.latest().unwrap()));
        // A signature for release 2 does not carry to a later number.
        for failure in [Failure::Unreachable, Failure::Signature] {
            assert_eq!(service.fetch_now().await.unwrap_err(), failure);
            assert!(Arc::ptr_eq(&given, &service.latest().unwrap()));
            assert_eq!(saved_release(&db), Ok(Some(release("v2"))));
        }
    }

    #[tokio::test]
    async fn a_list_older_than_the_saved_release_is_refused() {
        let db = db();
        raise_release(&db, release("v3")).unwrap();
        let (service, _) = service(&db, vec![offered("v2")]);
        assert_eq!(service.fetch_now().await.unwrap_err(), Failure::Older);
        assert!(service.latest().is_none());
        assert_eq!(saved_release(&db), Ok(Some(release("v3"))));
    }

    #[tokio::test]
    async fn two_requests_never_download_at_once() {
        let (service, scripted) = service(&db(), vec![offered("v2"), offered("v2")]);
        let (first, second) = tokio::join!(service.fetch_now(), service.fetch_now());
        assert!(first.is_ok() && second.is_ok());
        assert_eq!(*scripted.calls.borrow(), 2);
    }

    #[tokio::test]
    async fn a_tick_fetches_once_and_only_while_in_use() {
        let (service, scripted) = service(&db(), vec![offered("v2"), Err(Failure::Status)]);
        let (ticks, receiver) = watch::channel(0);
        let used = Arc::new(AtomicBool::new(false));
        let (asked, mut answers) = tokio::sync::mpsc::unbounded_channel();
        let in_use = {
            let used = used.clone();
            move || {
                let used = used.load(Ordering::SeqCst);
                asked.send(used).unwrap();
                used
            }
        };
        let task = service.start_background_loop(receiver, in_use);

        ticks.send_modify(|tick| *tick += 1);
        assert_eq!(answers.recv().await, Some(false));
        used.store(true, Ordering::SeqCst);
        ticks.send_modify(|tick| *tick += 1);
        assert_eq!(answers.recv().await, Some(true));
        // The loop ends with the ticks, once the fetch it began is done.
        drop(ticks);
        task.await.unwrap();
        assert_eq!(*scripted.calls.borrow(), 1);
        assert_eq!(service.latest().unwrap().release, release("v2"));
    }

    #[tokio::test]
    async fn a_failed_tick_keeps_the_list_and_the_loop() {
        let (service, scripted) = service(
            &db(),
            vec![offered("v2"), Err(Failure::Unreachable), offered("v2")],
        );
        let given = service.fetch_now().await.unwrap();
        let (ticks, receiver) = watch::channel(0);
        let mut calls = scripted.calls.subscribe();
        let task = service.start_background_loop(receiver, || true);
        ticks.send_modify(|tick| *tick += 1);
        calls.wait_for(|calls| *calls == 2).await.unwrap();
        // The failed fetch holds the lock until it is done.
        drop(service.inner.fetching.lock().await);
        assert!(Arc::ptr_eq(&given, &service.latest().unwrap()));
        ticks.send_modify(|tick| *tick += 1);
        calls.wait_for(|calls| *calls == 3).await.unwrap();
        drop(ticks);
        task.await.unwrap();
    }
}
