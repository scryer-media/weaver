// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 211 is SQL alone: what the operator chose for each I2P site's
//! scripts, with the sites whose scripts were off before it.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::StoreDatastore;
use weaver_server_db::persistence::i2p::{
    BrowsingStore, MAX_SITE_SCRIPTS, SiteScripts, SiteScriptsChoice, UnixSeconds,
};

/// Sites whose scripts were off before the upgrade.
pub(crate) const OFF_BEFORE: &str = "INSERT INTO i2p_site_scripts_off (name, added_at)
    VALUES ('older.i2p', 1700000000), ('newer.i2p', 1700000001)";

fn at(seconds: usize) -> UnixSeconds {
    UnixSeconds(1_800_000_000 + u64::try_from(seconds).unwrap())
}

/// A site whose scripts were off has them off, and any other is one still to
/// be asked about. Seeded with `OFF_BEFORE`.
pub(crate) async fn scripts_off_before_stay_off(db: &StoreDatastore) {
    let s = BrowsingStore::new(db.clone());
    for (host, choice) in [
        ("older.i2p", SiteScriptsChoice::Off),
        ("newer.i2p", SiteScriptsChoice::Off),
        ("other.i2p", SiteScriptsChoice::NotChosen),
    ] {
        assert_eq!(s.site_scripts(host).await, Ok(choice), "{host}");
    }
    // Each came with when it was turned off, so the older one goes first.
    for n in 0..MAX_SITE_SCRIPTS - 1 {
        let host = format!("s{n}.i2p");
        let set = s.set_site_scripts(&host, SiteScripts::On, at(n)).await;
        assert_eq!(set, Ok(()));
    }
    let choice = s.site_scripts("older.i2p").await;
    assert_eq!(choice, Ok(SiteScriptsChoice::NotChosen));
    let choice = s.site_scripts("newer.i2p").await;
    assert_eq!(choice, Ok(SiteScriptsChoice::Off));
}

/// Nothing is chosen until it is set, and each choice is for its own host,
/// listed in the address book or not.
pub(crate) async fn scripts_are_as_last_chosen(db: &StoreDatastore) {
    let s = BrowsingStore::new(db.clone());
    let of = async |host: &str| s.site_scripts(host).await.unwrap();
    for host in ["a.i2p", "b.i2p"] {
        assert_eq!(of(host).await, SiteScriptsChoice::NotChosen);
    }
    // Asked for twice is as asked, either way.
    for (scripts, choice) in [
        (SiteScripts::On, SiteScriptsChoice::On),
        (SiteScripts::Off, SiteScriptsChoice::Off),
        (SiteScripts::On, SiteScriptsChoice::On),
    ] {
        for _ in 0..2 {
            assert_eq!(s.set_site_scripts("a.i2p", scripts, at(0)).await, Ok(()));
            assert_eq!(of("a.i2p").await, choice);
            assert_eq!(of("b.i2p").await, SiteScriptsChoice::NotChosen);
        }
    }
}

/// One site past the bound takes the place of the one set longest ago.
pub(crate) async fn the_site_set_longest_ago_goes_first(db: &StoreDatastore) {
    let s = BrowsingStore::new(db.clone());
    let set = async |host: &str, scripts, now| {
        assert_eq!(s.set_site_scripts(host, scripts, now).await, Ok(()));
    };
    let of = async |host: &str| s.site_scripts(host).await.unwrap();
    // The longest host there is, and the shortest, set at one time.
    let long = format!("{}.i2p", "b".repeat(249));
    let mut held = vec!["a.i2p".to_owned(), long];
    held.extend((held.len()..MAX_SITE_SCRIPTS).map(|n| format!("s{n}.i2p")));
    for (n, host) in held.iter().enumerate() {
        set(host, SiteScripts::Off, at(n.max(1))).await;
    }
    // One held already is no more of them, and is then the last set.
    set(&held[2], SiteScripts::On, at(held.len())).await;
    assert_eq!(of(&held[2]).await, SiteScriptsChoice::On);
    for host in held.iter().filter(|host| **host != held[2]) {
        assert_eq!(of(host).await, SiteScriptsChoice::Off, "{host}");
    }

    // Of two set at one time the first by name goes first.
    for (past, gone) in [("x.i2p", 0), ("y.i2p", 1), ("z.i2p", 3)] {
        assert_eq!(of(&held[gone]).await, SiteScriptsChoice::Off);
        set(past, SiteScripts::On, at(held.len() + 1)).await;
        assert_eq!(of(past).await, SiteScriptsChoice::On);
        assert_eq!(of(&held[gone]).await, SiteScriptsChoice::NotChosen);
    }
    // The site just set stays, also where the clock was put back.
    set("back.i2p", SiteScripts::Off, at(0)).await;
    assert_eq!(of("back.i2p").await, SiteScriptsChoice::Off);
    assert_eq!(of(&held[4]).await, SiteScriptsChoice::NotChosen);
    assert_eq!(of(&held[5]).await, SiteScriptsChoice::Off);
}

#[tokio::test]
async fn an_upgraded_instance_keeps_the_scripts_that_were_off() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(210, &directory, OFF_BEFORE).await;
    scripts_off_before_stay_off(&db.datastore()).await;
}

#[tokio::test]
async fn an_upgraded_instance_holds_what_was_last_chosen() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(210, &directory, "").await;
    scripts_are_as_last_chosen(&db.datastore()).await;
}

#[tokio::test]
async fn an_upgraded_instance_lets_the_oldest_choice_go() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(210, &directory, "").await;
    the_site_set_longest_ago_goes_first(&db.datastore()).await;
}
