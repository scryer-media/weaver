// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The I2P starter list in effect: the signed list Weaver was built with, or
//! a newer signed one fetched since, with the operator's own list added.
//! This is the one place that puts them together; the router and the API
//! both read it here.

mod book;
mod format;
mod merge;

pub use book::{BookForm, MAX_BOOK_BYTES, MAX_BOOK_FILE_BYTES, read_book};
pub use format::{List, ListFault, MAX_ENTRIES, name_entry};
pub use merge::{ListOrigin, Listed};
#[cfg(any(test, feature = "test-support"))]
pub use weaver_server_i2p_list::BUILT_IN_BUNDLE;
pub use weaver_server_i2p_list::{BUILT_IN, BUILT_IN_RELEASE, Failure, Release};

use merge::NameTable;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use weaver_i2p_router::{DestHash, Page, UnixSeconds, names};
use weaver_server_db::persistence::i2p::{
    Bootstrap, CheckedName, I2pFault, I2pResult, ListChange, ListSettings, Name, Signer, Source,
    SqlRouterStore, StoredSignedList, name_storage,
};
use weaver_server_i2p_list::verify;

/// The most names the router resolves at once: the operator's and the signed
/// list's.
const MAX_TABLE: usize = names::MAX_TABLE;

/// A list whose signature holds, for the release it was signed for.
pub struct SignedList {
    release: Release,
    bootstrap: Bootstrap,
    /// In order of name.
    names: Vec<CheckedName>,
}

impl SignedList {
    fn new(release: Release, json: &[u8]) -> Result<Self, Failure> {
        // A signed list names sources and never carries a file, so nothing
        // of it depends on the time.
        let List {
            bootstrap,
            mut names,
            upload,
        } = List::parse(json, UnixSeconds(0)).map_err(|_| Failure::Malformed)?;
        if upload.is_some() || bootstrap.sources.is_empty() {
            return Err(Failure::Malformed);
        }
        names.sort_unstable_by(|a, b| a.name().cmp(b.name()));
        Ok(Self {
            release,
            bootstrap,
            names,
        })
    }

    pub fn release(&self) -> Release {
        self.release
    }

    fn name(&self, name: &str) -> Option<&CheckedName> {
        let at = self.names.binary_search_by(|held| held.name().cmp(name));
        at.ok().and_then(|at| self.names.get(at))
    }

    // The entries past `after`, in order.
    fn names_after(&self, after: &str) -> &[CheckedName] {
        let from = self.names.partition_point(|held| held.name() <= after);
        self.names.get(from..).unwrap_or_default()
    }
}

/// The sources and signers in effect, and why it is those.
pub struct EffectiveList {
    pub settings: ListSettings,
    /// The release in use; none while the built-in list is disabled.
    pub release: Option<Release>,
    /// Whether the operator has a list of their own.
    pub own: bool,
    /// Those of the operator's list first.
    pub sources: Vec<Listed<Source>>,
    pub signers: Vec<Listed<Signer>>,
}

/// What became of a fetched list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kept {
    /// It is newer, and is the one in use from here.
    Newer,
    /// It is the release in use already.
    Current,
}

#[derive(Clone, Copy)]
struct BuiltIn {
    release: Release,
    json: &'static str,
}

/// The owner of the list in effect. The signed list is held once read, in
/// the 20 KiB or so it takes; it is read from the database, and verified
/// again, once in a run.
pub struct I2pLists {
    built_in: BuiltIn,
    signed: Mutex<Option<Arc<SignedList>>>,
    failure: Mutex<Option<Failure>>,
}

impl Default for I2pLists {
    fn default() -> Self {
        Self::with(BuiltIn {
            release: BUILT_IN_RELEASE,
            json: BUILT_IN,
        })
    }
}

// Each is only ever replaced whole, so a holder that panicked leaves nothing
// half written.
fn held<T>(lock: &Mutex<T>) -> MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(PoisonError::into_inner)
}

impl I2pLists {
    fn with(built_in: BuiltIn) -> Self {
        Self {
            built_in,
            signed: Mutex::new(None),
            failure: Mutex::new(None),
        }
    }

    /// Lists as a build of an earlier release than the pinned one has them.
    #[cfg(any(test, feature = "test-support"))]
    pub fn built_with(release: Release, json: &'static str) -> Self {
        Self::with(BuiltIn { release, json })
    }

    /// Go on as if `release` were in use and nothing newer known.
    #[cfg(any(test, feature = "test-support"))]
    pub fn go_back_to(&self, release: Release, json: &str) -> Result<(), Failure> {
        let list = SignedList::new(release, json.as_bytes())?;
        *held(&self.signed) = Some(Arc::new(list));
        Ok(())
    }

    /// The release Weaver was built with.
    pub fn built_in_release(&self) -> Release {
        self.built_in.release
    }

    /// Why the last fetch gave no list, until one succeeds.
    pub fn last_failure(&self) -> Option<Failure> {
        *held(&self.failure)
    }

    pub fn note(&self, failure: Option<Failure>) {
        *held(&self.failure) = failure;
    }

    // Use `list` unless one as new is in use, and give the one that is.
    fn raise(&self, list: SignedList) -> Arc<SignedList> {
        let mut signed = held(&self.signed);
        match signed.as_ref() {
            Some(current) if current.release >= list.release => Arc::clone(current),
            Some(_) | None => Arc::clone(signed.insert(Arc::new(list))),
        }
    }

    /// The signed list this instance has, whether or not it is disabled: the
    /// built-in one, or a newer one fetched since.
    pub async fn signed(&self, store: &SqlRouterStore) -> I2pResult<Arc<SignedList>> {
        if let Some(list) = held(&self.signed).as_ref() {
            return Ok(Arc::clone(list));
        }
        if let Some(stored) = store.signed_list(self.built_in.release.number()).await? {
            let release = Release::from(stored.release);
            match signed_list(release, stored.list, stored.bundle).await {
                Ok(list) => return Ok(self.raise(list)),
                Err(failure) => tracing::warn!(
                    release = release.number(),
                    ?failure,
                    "the stored I2P starter list does not verify; the built-in one is used"
                ),
            }
        }
        let list = SignedList::new(self.built_in.release, self.built_in.json.as_bytes())
            .map_err(|_| I2pFault::Refused)?;
        Ok(self.raise(list))
    }

    /// Verify a fetched list and use it from here when it is newer than the
    /// one in use. An older one is refused.
    pub async fn keep(
        &self,
        store: &SqlRouterStore,
        release: Release,
        list: Vec<u8>,
        bundle: Vec<u8>,
    ) -> Result<Kept, Failure> {
        let current = self
            .signed(store)
            .await
            .map_err(|_| Failure::Storage)?
            .release;
        match release.cmp(&current) {
            std::cmp::Ordering::Less => return Err(Failure::Older),
            std::cmp::Ordering::Equal => return Ok(Kept::Current),
            std::cmp::Ordering::Greater => {}
        }
        let verified = signed_list(release, list.clone(), bundle.clone()).await?;
        store
            .save_signed_list(StoredSignedList {
                release: release.number(),
                list,
                bundle,
            })
            .await
            .map_err(|_| Failure::Storage)?;
        self.raise(verified);
        Ok(Kept::Newer)
    }

    // The signed list where it is in use.
    async fn in_use(
        &self,
        store: &SqlRouterStore,
        settings: ListSettings,
    ) -> I2pResult<Option<Arc<SignedList>>> {
        if settings.built_in_disabled {
            return Ok(None);
        }
        self.signed(store).await.map(Some)
    }

    pub async fn effective(&self, store: &SqlRouterStore) -> I2pResult<EffectiveList> {
        let settings = store.list_settings().await?;
        let signed = self.in_use(store, settings).await?;
        let own = store.own_list().await?;
        let has_own = !own.signers.is_empty() || store.lists_names().await?;
        let (sources, signers) = merge::bootstrap(signed.as_ref().map(|list| &list.bootstrap), own);
        Ok(EffectiveList {
            settings,
            release: signed.map(|list| list.release),
            own: has_own,
            sources,
            signers,
        })
    }

    /// Every name in effect, for the router's table.
    pub async fn name_table(&self, store: &SqlRouterStore) -> I2pResult<Vec<(String, DestHash)>> {
        let settings = store.list_settings().await?;
        let signed = self.in_use(store, settings).await?;
        let mut table = NameTable::new(
            signed
                .iter()
                .flat_map(|list| &list.names)
                .map(|entry| (entry.name().to_owned(), entry.hash())),
        );
        let mut after: Option<String> = None;
        // Held names and as many removed ones; more is a damaged table.
        for _ in 0..=name_storage::LIMIT.div_ceil(name_storage::PAGE) {
            let page = store
                .name_targets(after.as_deref(), name_storage::PAGE)
                .await?;
            after = page.rows.last().map(|(target, _)| target.name.clone());
            table.store(page.rows);
            if !page.more {
                let entries = table.into_entries();
                return if entries.len() > MAX_TABLE {
                    Err(I2pFault::Refused)
                } else {
                    Ok(entries)
                };
            }
        }
        Err(I2pFault::Refused)
    }

    // The signed list's entries past `after` that nothing stored replaces or
    // removed.
    async fn unstored(&self, store: &SqlRouterStore, after: Option<&str>) -> I2pResult<Vec<Name>> {
        let settings = store.list_settings().await?;
        let Some(signed) = self.in_use(store, settings).await? else {
            return Ok(Vec::new());
        };
        let offered = signed.names_after(after.unwrap_or_default());
        let stored = store
            .stored_names(
                offered
                    .iter()
                    .map(|entry| entry.name().to_owned())
                    .collect(),
            )
            .await?;
        Ok(offered
            .iter()
            .filter(|entry| !stored.contains(entry.name()))
            .map(|entry| entry.clone().into_entry())
            .collect())
    }

    /// A page of the names in effect past the canonical name `after`.
    pub async fn names(
        &self,
        store: &SqlRouterStore,
        after: Option<&str>,
        limit: usize,
    ) -> I2pResult<Page<Name>> {
        let limit = limit.min(name_storage::PAGE);
        let stored = store.names(after, limit).await?;
        let signed = self.unstored(store, after).await?;
        Ok(merge::page(stored, signed, limit, |entry| &entry.name))
    }

    /// The same page without the addresses.
    pub async fn name_keys(
        &self,
        store: &SqlRouterStore,
        after: Option<&str>,
        limit: usize,
    ) -> I2pResult<Page<String>> {
        let limit = limit.min(name_storage::PAGE);
        let stored = store.name_keys(after, limit).await?;
        let signed = self.unstored(store, after).await?;
        let signed = signed.into_iter().map(|entry| entry.name).collect();
        Ok(merge::page(stored, signed, limit, String::as_str))
    }

    /// Take `name`, a canonical one, out of effect. One the signed list has
    /// is kept as removed, while that list is disabled too, so that it does
    /// not come back with it.
    pub async fn remove_name(&self, store: &SqlRouterStore, name: &str) -> I2pResult<ListChange> {
        let signed = self.signed(store).await?;
        store.remove_name(name, signed.name(name)).await
    }
}

async fn signed_list(
    release: Release,
    list: Vec<u8>,
    bundle: Vec<u8>,
) -> Result<SignedList, Failure> {
    verify(list.clone(), bundle, release).await?;
    tokio::task::spawn_blocking(move || SignedList::new(release, &list))
        .await
        .map_err(|_| Failure::Malformed)?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_built_in_list_is_usable_as_it_is() {
        let list = SignedList::new(BUILT_IN_RELEASE, BUILT_IN.as_bytes()).unwrap();
        // A pass counts operators, so every source says who runs it.
        assert!(list.bootstrap.sources.len() > 1);
        assert!(list.bootstrap.sources.iter().all(|s| s.operator.is_some()));
        assert!(!list.bootstrap.signers.is_empty());
        assert!(!list.names.is_empty());
        for entry in &list.names {
            assert_eq!(list.name(entry.name()).unwrap().hash(), entry.hash());
        }
        let last = list.names.last().unwrap();
        assert!(list.names_after(last.name()).is_empty());
        assert_eq!(list.names_after("").len(), list.names.len());
        assert!(list.name("not.there.i2p").is_none());
    }
}
