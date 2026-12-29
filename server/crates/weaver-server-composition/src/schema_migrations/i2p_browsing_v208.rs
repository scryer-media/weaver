// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 208 is SQL alone: the choices for browsing I2P sites, the login
//! of their browsers, and the address book.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::{SqlRuntime, StoreDatastore};
use std::num::NonZeroU32;
use weaver_server_db::persistence::i2p::{
    BookEntry, BookRelease, BookSites, BrowsingLogin, BrowsingSettings, BrowsingStore, UnixSeconds,
};

/// An upgraded instance has browsing off and no book, and holds each of them
/// from there.
pub(crate) async fn browsing_starts_off_and_is_held(db: &StoreDatastore) {
    let store = BrowsingStore::new(db.clone());
    assert!(store.settings().await.unwrap() == BrowsingSettings::default());
    assert_eq!(store.book_release().await.unwrap(), None);
    let settings = BrowsingSettings {
        enabled: true,
        login: Some(BrowsingLogin {
            username: "amber-turtle".into(),
            password_hash: [7; 32],
        }),
        ..Default::default()
    };
    store.save_settings(&settings).await.unwrap();
    assert!(store.settings().await.unwrap() == settings);
    let held = BookRelease {
        release: NonZeroU32::MIN,
        fetched_at: UnixSeconds(1),
    };
    let entries: Vec<_> = ["a_b.i2p", "acb.i2p"]
        .map(|name| BookEntry {
            name: name.into(),
            b32: "a".repeat(52),
        })
        .into();
    assert!(store.replace_book(held, entries).await.unwrap());
    assert_eq!(store.book_release().await.unwrap(), Some(held));
    // An underscore of the filter is one of the name's.
    let page = store
        .book_page(BookSites::All, Some("a_b"), None, 10)
        .await
        .unwrap();
    let listed: Vec<_> = page.rows.into_iter().map(|s| (s.name, s.b32)).collect();
    assert_eq!(listed, [("a_b.i2p".to_owned(), Some("a".repeat(52)))]);
    assert!(store.book_b32("acb.i2p").await.unwrap().is_some());
    for refused in [
        "INSERT INTO i2p_browsing_settings (id, enabled, port, bind) VALUES (2, 0, 4444, 0)",
        "UPDATE i2p_browsing_settings SET port = 0",
        "UPDATE i2p_browsing_settings SET bind = 2",
        "UPDATE i2p_browsing_settings SET username = NULL",
        "UPDATE i2p_address_book SET b32 = 'a'",
    ] {
        assert!(
            SqlRuntime::execute(db.write_exec(), refused, &[])
                .await
                .is_err(),
            "{refused}"
        );
    }
}

#[tokio::test]
async fn an_upgraded_instance_has_browsing_off() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(207, &directory, "").await;
    browsing_starts_off_and_is_held(&db.datastore()).await;
}
