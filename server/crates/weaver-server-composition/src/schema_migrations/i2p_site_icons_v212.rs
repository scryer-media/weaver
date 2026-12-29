// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 212 is SQL alone: the icons of the I2P sites shown.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::StoreDatastore;
use std::num::NonZeroU32;
use weaver_server_db::persistence::i2p::{
    BookEntry, BookRelease, BrowsingSettings, BrowsingStore, MAX_SITE_ICON_BYTES, MAX_SITE_ICONS,
    SaveIcon, SetFavorite, SiteIcon, SiteIconKind, UnixSeconds,
};

fn at(seconds: usize) -> UnixSeconds {
    UnixSeconds(1_800_000_000 + u64::try_from(seconds).unwrap())
}

fn icon(kind: SiteIconKind, bytes: &[u8]) -> SiteIcon {
    SiteIcon {
        kind,
        bytes: bytes.to_vec(),
    }
}

/// Each kind is read back as it was saved, the same one is written once, and
/// a page of names is answered with when each was saved.
pub(crate) async fn icons_are_as_last_saved(db: &StoreDatastore) {
    let s = BrowsingStore::new(db.clone());
    assert_eq!(s.site_icon("a.i2p").await, Ok(None));
    assert!(s.site_icons_saved(&["a.i2p"]).await.unwrap().is_empty());
    // One second for all of them, each of which is a new one all the same.
    for (n, kind) in [
        SiteIconKind::Png,
        SiteIconKind::Ico,
        SiteIconKind::Gif,
        SiteIconKind::Jpeg,
        SiteIconKind::Webp,
    ]
    .into_iter()
    .enumerate()
    {
        for saved in [SaveIcon::Saved, SaveIcon::Held] {
            let save = s.save_site_icon("a.i2p", icon(kind, b"a"), at(0)).await;
            assert_eq!(save, Ok(saved), "{kind:?}");
            let held = s.site_icon("a.i2p").await;
            assert_eq!(held, Ok(Some(icon(kind, b"a"))));
            let when = s.site_icons_saved(&["a.i2p"]).await.unwrap();
            assert_eq!(when["a.i2p"], at(n), "{kind:?}");
        }
    }
    let most = icon(SiteIconKind::Png, &[7; MAX_SITE_ICON_BYTES]);
    let save = s.save_site_icon("b.i2p", most.clone(), at(9)).await;
    assert_eq!(save, Ok(SaveIcon::Saved));
    assert_eq!(s.site_icon("b.i2p").await, Ok(Some(most)));
    for refused in [&[][..], &[7; MAX_SITE_ICON_BYTES + 1]] {
        let refused = icon(SiteIconKind::Png, refused);
        assert!(s.save_site_icon("c.i2p", refused, at(9)).await.is_err());
    }
    let when = s.site_icons_saved(&["c.i2p", "b.i2p", "a.i2p"]).await;
    let mut when: Vec<_> = when.unwrap().into_iter().collect();
    when.sort();
    assert_eq!(
        when,
        [("a.i2p".to_owned(), at(4)), ("b.i2p".to_owned(), at(9))]
    );
}

/// One site past the bound takes the place of the one saved longest ago.
pub(crate) async fn the_icon_saved_longest_ago_goes_first(db: &StoreDatastore) {
    let s = BrowsingStore::new(db.clone());
    let save = async |host: &str, bytes: &[u8], now| {
        let save = s.save_site_icon(host, icon(SiteIconKind::Png, bytes), now);
        assert_eq!(save.await, Ok(SaveIcon::Saved), "{host}");
    };
    let holds = async |host: &str| s.site_icon(host).await.unwrap().is_some();
    let host = |n: usize| format!("s{n}.i2p");
    for n in 0..MAX_SITE_ICONS {
        save(&host(n), b"a", at(n)).await;
    }
    // One held already is no more of them, and is then the last saved.
    save(&host(0), b"b", at(MAX_SITE_ICONS)).await;
    for n in 0..MAX_SITE_ICONS {
        assert!(holds(&host(n)).await, "{n}");
    }
    save("x.i2p", b"a", at(MAX_SITE_ICONS + 1)).await;
    assert!(!holds(&host(1)).await);
    // The icon just saved stays, also where the clock was put back.
    save("back.i2p", b"a", at(0)).await;
    assert!(!holds(&host(2)).await);
    for held in [&host(0), &host(3), "x.i2p", "back.i2p"] {
        assert!(holds(held).await, "{held}");
    }
}

/// A favourite that is only the operator's takes its icon with it. One the
/// address book has is still listed, and keeps it.
pub(crate) async fn an_own_site_takes_its_icon_with_it(db: &StoreDatastore) {
    let s = BrowsingStore::new(db.clone());
    let settings = BrowsingSettings {
        enabled: true,
        ..Default::default()
    };
    s.save_settings(&settings).await.unwrap();
    let held = BookRelease {
        release: NonZeroU32::MIN,
        fetched_at: at(0),
    };
    let book = BookEntry {
        name: "book.i2p".into(),
        b32: "a".repeat(52),
    };
    s.replace_book(held, vec![book]).await.unwrap();
    for host in ["book.i2p", "own.i2p", "seen.i2p"] {
        let save = s.save_site_icon(host, icon(SiteIconKind::Png, b"a"), at(0));
        assert_eq!(save.await, Ok(SaveIcon::Saved));
    }
    for host in ["book.i2p", "own.i2p"] {
        let set = s.set_favorite(host, true, at(0)).await;
        assert_eq!(set, Ok(SetFavorite::Saved));
    }
    // The last was no favourite, so nothing of it is taken away.
    for (host, holds) in [("book.i2p", true), ("own.i2p", false), ("seen.i2p", true)] {
        let set = s.set_favorite(host, false, at(0)).await;
        assert_eq!(set, Ok(SetFavorite::Saved));
        assert_eq!(s.site_icon(host).await.unwrap().is_some(), holds, "{host}");
    }
}

#[tokio::test]
async fn an_upgraded_instance_holds_the_icons_last_saved() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(211, &directory, "").await;
    icons_are_as_last_saved(&db.datastore()).await;
}

#[tokio::test]
async fn an_upgraded_instance_lets_the_oldest_icon_go() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(211, &directory, "").await;
    the_icon_saved_longest_ago_goes_first(&db.datastore()).await;
}

#[tokio::test]
async fn an_upgraded_instance_drops_an_own_sites_icon_with_it() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(211, &directory, "").await;
    an_own_site_takes_its_icon_with_it(&db.datastore()).await;
}
