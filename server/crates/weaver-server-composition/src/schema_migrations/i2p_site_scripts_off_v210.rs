// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 210 is SQL alone: the I2P sites whose scripts are off.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::StoreDatastore;
use weaver_server_db::persistence::i2p::{
    BrowsingStore, MAX_SITES_SCRIPTS_OFF, SetSiteScripts, SiteScripts, UnixSeconds,
};

const AT: UnixSeconds = UnixSeconds(1_800_000_000);

/// An upgraded instance has every site's scripts on, and keeps each choice
/// for its own host, listed in the address book or not.
pub(crate) async fn scripts_are_on_until_turned_off(db: &StoreDatastore) {
    let s = BrowsingStore::new(db.clone());
    let of = async |host: &str| s.site_scripts(host).await.unwrap();
    for host in ["a.i2p", "b.i2p"] {
        assert_eq!(of(host).await, SiteScripts::On);
    }
    // Asked for twice is as asked, either way.
    for scripts in [SiteScripts::Off, SiteScripts::On] {
        for _ in 0..2 {
            let set = s.set_site_scripts("a.i2p", scripts, AT).await;
            assert_eq!(set, Ok(SetSiteScripts::Saved));
            assert_eq!(of("a.i2p").await, scripts);
            assert_eq!(of("b.i2p").await, SiteScripts::On);
        }
    }
}

/// The bound holds, and leaves what is held as it was.
pub(crate) async fn scripts_off_are_bounded(db: &StoreDatastore) {
    let s = BrowsingStore::new(db.clone());
    // The longest host there is, and the shortest.
    let long = format!("{}.i2p", "a".repeat(249));
    let mut held = vec![long, "a.i2p".to_owned()];
    held.extend((held.len()..MAX_SITES_SCRIPTS_OFF).map(|n| format!("s{n}.i2p")));
    let set = async |host: &str, scripts| s.set_site_scripts(host, scripts, AT).await;
    for host in &held {
        assert_eq!(set(host, SiteScripts::Off).await, Ok(SetSiteScripts::Saved));
    }
    let past = "past.i2p";
    assert_eq!(set(past, SiteScripts::Off).await, Ok(SetSiteScripts::Full));
    assert_eq!(s.site_scripts(past).await, Ok(SiteScripts::On));
    // One already off is no more of them, and one on needs no room.
    assert_eq!(
        set(&held[0], SiteScripts::Off).await,
        Ok(SetSiteScripts::Saved)
    );
    assert_eq!(set(past, SiteScripts::On).await, Ok(SetSiteScripts::Saved));
    for host in &held {
        assert_eq!(s.site_scripts(host).await, Ok(SiteScripts::Off));
    }

    assert_eq!(
        set(&held[0], SiteScripts::On).await,
        Ok(SetSiteScripts::Saved)
    );
    assert_eq!(set(past, SiteScripts::Off).await, Ok(SetSiteScripts::Saved));
}

#[tokio::test]
async fn an_upgraded_instance_has_scripts_on_until_turned_off() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(209, &directory, "").await;
    scripts_are_on_until_turned_off(&db.datastore()).await;
}

#[tokio::test]
async fn an_upgraded_instance_bounds_the_sites_with_scripts_off() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(209, &directory, "").await;
    scripts_off_are_bounded(&db.datastore()).await;
}
