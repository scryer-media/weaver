// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 209 is SQL alone: the I2P sites the operator marked.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::StoreDatastore;
use std::num::NonZeroU32;
use weaver_server_db::persistence::i2p::{
    BookEntry, BookRelease, BookSites, BrowsingSettings, BrowsingStore, MAX_SITE_FAVORITES,
    SetFavorite, SiteSource, UnixSeconds,
};

const AT: UnixSeconds = UnixSeconds(1_800_000_000);

fn entry(name: &str) -> BookEntry {
    BookEntry {
        name: name.into(),
        b32: "a".repeat(52),
    }
}

async fn hold(store: &BrowsingStore, release: u32, names: &[&str]) {
    let held = BookRelease {
        release: NonZeroU32::new(release).unwrap(),
        fetched_at: AT,
    };
    let entries = names.iter().copied().map(entry).collect();
    assert!(store.replace_book(held, entries).await.unwrap());
}

/// Every name in the order it is listed, read `limit` at a time, with whether
/// each is a favourite.
async fn listed(store: &BrowsingStore, filter: Option<&str>, limit: usize) -> Vec<(String, bool)> {
    listed_of(store, BookSites::All, filter, limit).await
}

async fn listed_of(
    store: &BrowsingStore,
    sites: BookSites,
    filter: Option<&str>,
    limit: usize,
) -> Vec<(String, bool)> {
    let mut all: Vec<(String, bool)> = Vec::new();
    loop {
        let after = all.last().map(|(name, _)| name.clone());
        let page = store
            .book_page(sites, filter, after.as_deref(), limit)
            .await
            .unwrap();
        assert!(page.rows.len() <= limit);
        let more = page.more;
        all.extend(page.rows.into_iter().map(|s| (s.name, s.favorite)));
        if !more {
            return all;
        }
    }
}

fn order(favorites: &[&str], rest: &[&str]) -> Vec<(String, bool)> {
    let marked = favorites.iter().map(|name| ((*name).to_owned(), true));
    marked
        .chain(rest.iter().map(|name| ((*name).to_owned(), false)))
        .collect()
}

/// An upgraded instance has no favourite, and lists those it is given first.
pub(crate) async fn favorites_come_first_and_outlast_the_book(db: &StoreDatastore) {
    let s = BrowsingStore::new(db.clone());
    let settings = BrowsingSettings {
        enabled: true,
        ..Default::default()
    };
    s.save_settings(&settings).await.unwrap();
    // A hyphen sorts before a letter by byte, and not by every locale.
    let book = [
        "a-z.i2p",
        "aa.i2p",
        "b.site.i2p",
        "c.site.i2p",
        "d.i2p",
        "e.site.i2p",
    ];
    hold(&s, 1, &book).await;
    assert_eq!(listed(&s, None, 10).await, order(&[], &book));

    // Marked twice is marked, and so is unmarked.
    for name in ["e.site.i2p", "aa.i2p", "c.site.i2p", "aa.i2p"] {
        let set = s.set_favorite(name, true, AT).await;
        assert_eq!(set, Ok(SetFavorite::Saved));
    }
    let marked = order(
        &["aa.i2p", "c.site.i2p", "e.site.i2p"],
        &["a-z.i2p", "b.site.i2p", "d.i2p"],
    );
    // Whatever row a page ends on, none is lost or listed twice.
    for limit in 1..=7 {
        assert_eq!(listed(&s, None, limit).await, marked, "{limit}");
    }
    let filtered = order(&["c.site.i2p", "e.site.i2p"], &["b.site.i2p"]);
    for limit in 1..=4 {
        assert_eq!(listed(&s, Some("site"), limit).await, filtered, "{limit}");
    }

    // The next book keeps them, and one it does not have is the operator's own.
    hold(&s, 2, &["aa.i2p", "b.site.i2p", "e.site.i2p"]).await;
    let next = order(&["aa.i2p", "c.site.i2p", "e.site.i2p"], &["b.site.i2p"]);
    for limit in 1..=5 {
        assert_eq!(listed(&s, None, limit).await, next, "{limit}");
    }
    let page = s.book_page(BookSites::All, None, None, 10).await.unwrap();
    let own = page.rows.iter().filter(|s| s.source == SiteSource::Own);
    assert_eq!(
        own.map(|s| (&*s.name, &s.b32)).collect::<Vec<_>>(),
        [("c.site.i2p", &None)]
    );
    // So does turning browsing off, which empties the book.
    s.save_settings(&BrowsingSettings::default()).await.unwrap();
    assert!(listed(&s, None, 10).await.is_empty());
    s.save_settings(&settings).await.unwrap();
    hold(&s, 3, &book).await;
    assert_eq!(listed(&s, None, 2).await, marked);

    for _ in 0..2 {
        let set = s.set_favorite("aa.i2p", false, AT).await;
        assert_eq!(set, Ok(SetFavorite::Saved));
    }
    let rest = ["a-z.i2p", "aa.i2p", "b.site.i2p", "d.i2p"];
    // One the book never had is listed among them, until it is unmarked.
    let hash = "b".repeat(52);
    let b32 = format!("{hash}.b32.site.i2p");
    let named = format!("{hash}.b32.i2p");
    for name in ["d.own-site.i2p", &b32, &named] {
        let set = s.set_favorite(name, true, AT).await;
        assert_eq!(set, Ok(SetFavorite::Saved));
        assert!(s.is_favorite(name).await.unwrap());
    }
    let with = order(
        &[&named, &b32, "c.site.i2p", "d.own-site.i2p", "e.site.i2p"],
        &rest,
    );
    for limit in 1..=10 {
        assert_eq!(listed(&s, None, limit).await, with, "{limit}");
        let alone = listed_of(&s, BookSites::Favorites, None, limit).await;
        assert_eq!(alone, with[..5], "{limit}");
    }
    let filtered = order(
        &[&b32, "c.site.i2p", "d.own-site.i2p", "e.site.i2p"],
        &["b.site.i2p"],
    );
    for limit in 1..=6 {
        assert_eq!(listed(&s, Some("site"), limit).await, filtered, "{limit}");
        let alone = listed_of(&s, BookSites::Favorites, Some("site"), limit).await;
        assert_eq!(alone, filtered[..4], "{limit}");
    }
    let first = s
        .book_page(BookSites::All, None, None, 1)
        .await
        .unwrap()
        .rows
        .remove(0);
    assert_eq!((first.b32, first.source), (Some(hash), SiteSource::Own));
    for name in ["d.own-site.i2p", &b32, &named] {
        let set = s.set_favorite(name, false, AT).await;
        assert_eq!(set, Ok(SetFavorite::Saved));
        assert!(!s.is_favorite(name).await.unwrap());
    }
    let left = order(&["c.site.i2p", "e.site.i2p"], &rest);
    assert_eq!(listed(&s, None, 3).await, left);

    // One the book no longer has can still be removed.
    hold(&s, 4, &["aa.i2p"]).await;
    let set = s.set_favorite("c.site.i2p", false, AT).await;
    assert_eq!(set, Ok(SetFavorite::Saved));
    hold(&s, 5, &book).await;
    let left = listed(&s, None, 10).await;
    assert_eq!(left.iter().filter(|(_, favorite)| *favorite).count(), 1);
}

/// The bound holds, and leaves what is held as it was.
pub(crate) async fn favorites_are_bounded(db: &StoreDatastore) {
    let s = BrowsingStore::new(db.clone());
    let settings = BrowsingSettings {
        enabled: true,
        ..Default::default()
    };
    s.save_settings(&settings).await.unwrap();
    let names: Vec<_> = (0..=MAX_SITE_FAVORITES)
        .map(|n| format!("s{n:03}.i2p"))
        .collect();
    hold(&s, 1, &names.iter().map(String::as_str).collect::<Vec<_>>()).await;
    let (past, held) = names.split_last().unwrap();
    for name in held {
        let set = s.set_favorite(name, true, AT).await;
        assert_eq!(set, Ok(SetFavorite::Saved));
    }
    assert_eq!(s.set_favorite(past, true, AT).await, Ok(SetFavorite::Full));
    // One already held is no more of them, and one the book lacks is one more.
    let again = s.set_favorite(&held[0], true, AT).await;
    assert_eq!(again, Ok(SetFavorite::Saved));
    let unknown = s.set_favorite("unknown.i2p", true, AT).await;
    assert_eq!(unknown, Ok(SetFavorite::Full));
    let rows = listed(&s, None, 200).await;
    assert_eq!(
        rows.iter().filter(|(_, favorite)| *favorite).count(),
        MAX_SITE_FAVORITES
    );
    assert_eq!(rows.last(), Some(&(past.clone(), false)));

    let removed = s.set_favorite(&held[0], false, AT).await;
    assert_eq!(removed, Ok(SetFavorite::Saved));
    assert_eq!(s.set_favorite(past, true, AT).await, Ok(SetFavorite::Saved));
}

#[tokio::test]
async fn an_upgraded_instance_lists_favorites_first() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(208, &directory, "").await;
    favorites_come_first_and_outlast_the_book(&db.datastore()).await;
}

#[tokio::test]
async fn an_upgraded_instance_bounds_favorites() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(208, &directory, "").await;
    favorites_are_bounded(&db.datastore()).await;
}
