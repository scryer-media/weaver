// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The starter list in effect, over the real schema.

use crate::Database;
use crate::proxies::i2p_list::{
    BUILT_IN, BUILT_IN_BUNDLE, BUILT_IN_RELEASE, EffectiveList, Failure, I2pLists, Kept, List,
    ListFault, ListOrigin, Release,
};
use crate::proxies::network_runtime::i2p_fixture::UnixSeconds;
use std::num::NonZeroU32;
use weaver_server_db::persistence::i2p::{
    Bootstrap, ListSettings, SqlRouterStore, StoredSignedList,
};

/// An address a tracker name of the tests has.
fn address(byte: u8) -> String {
    use base64::{Engine, alphabet::Alphabet, engine::general_purpose::PAD};
    let letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-~";
    let alphabet = Alphabet::new(letters).unwrap();
    let base64 = base64::engine::GeneralPurpose::new(&alphabet, PAD);
    let mut wire = [byte; 391];
    wire[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    base64.encode(wire)
}

fn list(sources: &[&str], signer: &str, names: &[(&str, u8)]) -> String {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let names: Vec<_> = names
        .iter()
        .map(|(name, byte)| serde_json::json!({"name": name, "addressBase64": address(*byte)}))
        .collect();
    serde_json::json!({
        "version": 1,
        "sources": sources,
        "signers": [{"name": signer, "modulusBase64": STANDARD.encode([129; 512])}],
        "names": names,
    })
    .to_string()
}

fn store() -> SqlRouterStore {
    let db = Database::open_in_memory().unwrap();
    SqlRouterStore::new(db.datastore(), db.encryption_key().unwrap()).unwrap()
}

fn release(number: u32) -> Release {
    Release::from(NonZeroU32::new(number).unwrap())
}

/// Lists as a build with a small list of release 1 has them.
fn earlier_build() -> I2pLists {
    let json = list(
        &["https://one.invalid/", "https://two.invalid/"],
        "signed",
        &[("a.i2p", 1), ("c.i2p", 1)],
    );
    I2pLists::built_with(release(1), Box::leak(json.into_boxed_str()))
}

async fn set_own(store: &SqlRouterStore, json: &str) {
    let List {
        bootstrap,
        names,
        upload,
    } = List::parse(json.as_bytes(), UnixSeconds(5)).unwrap();
    store
        .replace_own_list(&bootstrap, names, upload)
        .await
        .unwrap();
}

fn own_list() -> String {
    list(
        &["https://two.invalid/mine", "https://three.invalid/"],
        "own",
        &[("b.i2p", 2), ("c.i2p", 2)],
    )
}

async fn disable(store: &SqlRouterStore, built_in_disabled: bool) {
    let settings = ListSettings {
        built_in_disabled,
        ..Default::default()
    };
    store.save_list_settings(settings).await.unwrap();
}

fn sources(list: &EffectiveList) -> Vec<(&str, ListOrigin)> {
    let shown = list.sources.iter();
    shown
        .map(|s| (s.entry.location.as_str(), s.origin))
        .collect()
}

fn signers(list: &EffectiveList) -> Vec<&str> {
    list.signers.iter().map(|s| s.entry.name.as_str()).collect()
}

async fn names(lists: &I2pLists, store: &SqlRouterStore) -> Vec<String> {
    let page = lists.name_keys(store, None, 64).await.unwrap();
    assert!(!page.more);
    let table = lists.name_table(store).await.unwrap();
    let resolved: Vec<_> = table.into_iter().map(|(name, _)| name).collect();
    assert_eq!(
        page.rows, resolved,
        "the page and the router's table differ"
    );
    page.rows
}

#[tokio::test]
async fn a_new_install_uses_the_built_in_list_with_nothing_saved() {
    let store = store();
    let lists = I2pLists::default();
    let list = lists.effective(&store).await.unwrap();
    assert_eq!(list.settings, ListSettings::default());
    assert_eq!(list.release, Some(BUILT_IN_RELEASE));
    assert!(!list.own);
    assert!(!list.sources.is_empty() && !list.signers.is_empty());
    assert!(list.sources.iter().all(|s| s.origin == ListOrigin::BuiltIn));
    let names = names(&lists, &store).await;
    assert!(names.contains(&"tracker2.postman.i2p".to_owned()));
}

#[tokio::test]
async fn the_operators_list_adds_to_the_built_in_one_or_stands_alone() {
    use ListOrigin::{BuiltIn, Own};
    let store = store();
    let lists = earlier_build();

    let list = lists.effective(&store).await.unwrap();
    assert_eq!(
        sources(&list),
        [
            ("https://one.invalid/", BuiltIn),
            ("https://two.invalid/", BuiltIn)
        ]
    );
    assert_eq!(names(&lists, &store).await, ["a.i2p", "c.i2p"]);

    set_own(&store, &own_list()).await;
    let list = lists.effective(&store).await.unwrap();
    assert!(list.own);
    assert_eq!(list.release, Some(release(1)));
    assert_eq!(
        sources(&list),
        [
            ("https://two.invalid/mine", Own),
            ("https://three.invalid/", Own),
            ("https://one.invalid/", BuiltIn),
        ]
    );
    assert_eq!(signers(&list), ["own", "signed"]);
    assert_eq!(names(&lists, &store).await, ["a.i2p", "b.i2p", "c.i2p"]);
    let page = lists.names(&store, Some("b.i2p"), 1).await.unwrap();
    assert_eq!(page.rows[0].name, "c.i2p");
    assert_eq!(page.rows[0].address[0], 2, "the operator's address is used");

    disable(&store, true).await;
    let list = lists.effective(&store).await.unwrap();
    assert_eq!(list.release, None);
    assert!(list.own);
    assert_eq!(
        sources(&list),
        [
            ("https://two.invalid/mine", Own),
            ("https://three.invalid/", Own)
        ]
    );
    assert_eq!(signers(&list), ["own"]);
    assert_eq!(names(&lists, &store).await, ["b.i2p", "c.i2p"]);

    let removed = store
        .replace_own_list(&Bootstrap::default(), Vec::new(), None)
        .await;
    removed.unwrap();
    let list = lists.effective(&store).await.unwrap();
    assert!(!list.own && list.release.is_none());
    assert!(list.sources.is_empty() && list.signers.is_empty());
    assert!(names(&lists, &store).await.is_empty());
}

#[tokio::test]
async fn a_file_of_names_alone_is_an_own_list() {
    let store = store();
    let lists = earlier_build();
    let mut file: serde_json::Value = serde_json::from_str(&own_list()).unwrap();
    file["sources"] = serde_json::json!([]);
    file["signers"] = serde_json::json!([]);
    set_own(&store, &file.to_string()).await;
    let list = lists.effective(&store).await.unwrap();
    assert!(list.own);
    assert!(list.sources.iter().all(|s| s.origin == ListOrigin::BuiltIn));
    assert_eq!(signers(&list), ["signed"]);
    assert_eq!(names(&lists, &store).await, ["a.i2p", "b.i2p", "c.i2p"]);

    let removed = store
        .replace_own_list(&Bootstrap::default(), Vec::new(), None)
        .await;
    removed.unwrap();
    assert!(!lists.effective(&store).await.unwrap().own);
    assert_eq!(names(&lists, &store).await, ["a.i2p", "c.i2p"]);

    file["names"] = serde_json::json!([]);
    assert_eq!(
        List::parse(file.to_string().as_bytes(), UnixSeconds(5)).err(),
        Some(ListFault::Incomplete),
        "a file of nothing is no list"
    );
}

#[tokio::test]
async fn a_removed_built_in_name_stays_removed() {
    let store = store();
    let lists = earlier_build();
    lists.remove_name(&store, "a.i2p").await.unwrap();
    assert_eq!(names(&lists, &store).await, ["c.i2p"]);
    disable(&store, true).await;
    lists.remove_name(&store, "c.i2p").await.unwrap();
    disable(&store, false).await;
    assert!(names(&lists, &store).await.is_empty());
}

#[tokio::test]
async fn a_newer_signed_list_takes_the_built_in_ones_place_and_survives_a_restart() {
    let store = store();
    let lists = earlier_build();
    let (list, bundle) = (BUILT_IN.as_bytes(), BUILT_IN_BUNDLE);
    let keep = |lists, release, list: &[u8]| {
        let (list, bundle) = (list.to_vec(), bundle.to_vec());
        let store = &store;
        async move { I2pLists::keep(lists, store, release, list, bundle).await }
    };
    // Not a byte of it may differ, nor the release it was signed for.
    let mut other = list.to_vec();
    other.push(b' ');
    assert_eq!(
        keep(&lists, BUILT_IN_RELEASE, &other).await,
        Err(Failure::Signature)
    );
    assert_eq!(
        keep(&lists, release(9_999), list).await,
        Err(Failure::Signature)
    );
    let in_use = lists.effective(&store).await.unwrap().release;
    assert_eq!(in_use, Some(release(1)));

    assert_eq!(keep(&lists, BUILT_IN_RELEASE, list).await, Ok(Kept::Newer));
    assert_eq!(
        keep(&lists, BUILT_IN_RELEASE, list).await,
        Ok(Kept::Current)
    );
    assert_eq!(keep(&lists, release(1), list).await, Err(Failure::Older));
    for lists in [lists, earlier_build()] {
        let list = lists.effective(&store).await.unwrap();
        assert_eq!(list.release, Some(BUILT_IN_RELEASE));
        assert!(
            sources(&list)
                .iter()
                .all(|(url, _)| *url != "https://one.invalid/")
        );
    }
}

#[tokio::test]
async fn a_stored_list_that_no_longer_verifies_is_not_used() {
    let store = store();
    let stored = StoredSignedList {
        release: BUILT_IN_RELEASE.number(),
        list: own_list().into_bytes(),
        bundle: BUILT_IN_BUNDLE.to_vec(),
    };
    assert!(store.save_signed_list(stored).await.unwrap());
    let list = earlier_build().effective(&store).await.unwrap();
    assert_eq!(list.release, Some(release(1)));
    assert_eq!(signers(&list), ["signed"]);
}
