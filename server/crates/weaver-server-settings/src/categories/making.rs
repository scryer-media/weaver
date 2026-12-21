// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The one owner of making a category: the qBittorrent facade's
// `createCategory`, the GraphQL `addCategory`, and a torrent add that names a
// category Weaver does not have (qBittorrent `SessionImpl::addTorrent_impl`
// makes it, sessionimpl.cpp:2853-2857) all make one here.

use crate::categories::persistence::CategoriesPersistenceQueries;
use crate::categories::queries::CategoriesQueries;
use std::sync::LazyLock;

use crate::categories::CategoryConfig;
use crate::settings::model::SharedConfig;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;

// Held across every change to the categories, so two makers of one name
// make one category.
static WRITES: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

/// The hold every change to the categories takes first.
pub struct CategoryWrites {
    _held: tokio::sync::MutexGuard<'static, ()>,
}

/// Waits for the hold on the categories.
pub async fn category_writes() -> CategoryWrites {
    CategoryWrites {
        _held: WRITES.lock().await,
    }
}

/// What a make came to.
#[derive(Debug, Clone)]
pub enum Made {
    /// Made now, under the id it was given.
    New(CategoryConfig),
    /// One of that name, in any letter case, was there already; nothing was
    /// made.
    There(CategoryConfig),
}

impl Made {
    pub fn category(&self) -> &CategoryConfig {
        match self {
            Self::New(category) | Self::There(category) => category,
        }
    }
}

/// Makes `category`, under the next free id, unless a category of its name
/// is there. The row is one write through the writer gate, off the async
/// runtime; the settings take it once it is written. Its name is the
/// caller's to check.
pub async fn make_category(
    _held: &CategoryWrites,
    config: &SharedConfig,
    db: &Database,
    category: CategoryConfig,
) -> Result<Made, StateError> {
    if let Some(there) = config
        .read()
        .await
        .categories
        .iter()
        .find(|there| there.name.eq_ignore_ascii_case(&category.name))
    {
        return Ok(Made::There(there.clone()));
    }
    let db = db.clone();
    let made = tokio::task::spawn_blocking(move || {
        let category = CategoryConfig {
            id: db.next_category_id()?,
            ..category
        };
        db.insert_category(&category).map(|()| category)
    })
    .await
    .map_err(|error| StateError::Database(format!("making a category ended early: {error}")))??;
    config.write().await.categories.push(made.clone());
    Ok(Made::New(made))
}

/// Removes each category of `ids`, with its torrent route: the GraphQL
/// `removeCategory` and the qBittorrent facade's `removeCategories` remove
/// one here. The rows go in one write through the writer gate, off the
/// async runtime; the settings drop them once they are written. Returns
/// the ids that were there; an id not there is left out.
pub async fn remove_categories(
    _held: &CategoryWrites,
    config: &SharedConfig,
    db: &Database,
    ids: &[u32],
) -> Result<Vec<u32>, StateError> {
    let there: Vec<u32> = {
        let config = config.read().await;
        let known: std::collections::HashSet<u32> = config
            .categories
            .iter()
            .map(|category| category.id)
            .collect();
        let mut seen = std::collections::HashSet::new();
        ids.iter()
            .copied()
            .filter(|id| known.contains(id) && seen.insert(*id))
            .collect()
    };
    if there.is_empty() {
        return Ok(there);
    }
    let db = db.clone();
    let gone = there.clone();
    tokio::task::spawn_blocking(move || db.delete_categories(&gone))
        .await
        .map_err(|error| {
            StateError::Database(format!("removing categories ended early: {error}"))
        })??;
    let removed: std::collections::HashSet<u32> = there.iter().copied().collect();
    config
        .write()
        .await
        .categories
        .retain(|category| !removed.contains(&category.id));
    Ok(there)
}
