// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::auth::CallerScope;
use crate::persistence::ApiKeyStoreFault;
use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
use crate::{Database, StateError};

fn test_hash(seed: u8) -> [u8; 32] {
    let mut h = [0u8; 32];
    h[0] = seed;
    h
}

#[test]
fn insert_and_lookup() {
    let db = Database::open_in_memory().unwrap();
    let hash = test_hash(1);
    let id = db
        .insert_api_key("scryer", &hash, CallerScope::Control)
        .unwrap();
    assert!(id > 0);

    let row = db.lookup_api_key(&hash).unwrap().unwrap();
    assert_eq!(row.id, id);
    assert_eq!(row.name, "scryer");
    assert_eq!(row.scope, CallerScope::Control);
    assert!(row.last_used_at.is_none());
}

#[test]
fn lookup_missing_returns_none() {
    let db = Database::open_in_memory().unwrap();
    let hash = test_hash(99);
    assert!(db.lookup_api_key(&hash).unwrap().is_none());
}

#[test]
fn duplicate_hash_rejected() {
    let db = Database::open_in_memory().unwrap();
    let hash = test_hash(2);
    db.insert_api_key("first", &hash, CallerScope::Control)
        .unwrap();
    assert!(
        db.insert_api_key("second", &hash, CallerScope::Admin)
            .is_err()
    );
}

#[test]
fn list_and_delete() {
    let db = Database::open_in_memory().unwrap();
    let h1 = test_hash(10);
    let h2 = test_hash(11);
    let id1 = db
        .insert_api_key("key1", &h1, CallerScope::Control)
        .unwrap();
    let _id2 = db.insert_api_key("key2", &h2, CallerScope::Admin).unwrap();

    let keys = db.list_api_keys().unwrap();
    assert_eq!(keys.len(), 2);

    assert!(db.delete_api_key(id1).unwrap());
    assert!(!db.delete_api_key(id1).unwrap()); // already gone

    let keys = db.list_api_keys().unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0].name, "key2");
}

#[test]
fn touch_last_used() {
    let db = Database::open_in_memory().unwrap();
    let hash = test_hash(3);
    let id = db
        .insert_api_key("test", &hash, CallerScope::Control)
        .unwrap();

    db.touch_api_key_last_used(id, 1234567890).unwrap();
    let row = db.lookup_api_key(&hash).unwrap().unwrap();
    assert_eq!(row.last_used_at, Some(1234567890));
}

// The scope `id`'s row holds, as it is stored.
fn stored(db: &Database, id: i64) -> String {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_optional(
            datastore.read_exec(),
            "SELECT scope FROM api_keys WHERE id = {}",
            &[SqlArg::I64(id)],
        )
        .await?
        .unwrap()
        .text("scope")
    })
    .unwrap()
}

fn store(db: &Database, id: i64, scope: &'static str) {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "UPDATE api_keys SET scope = {} WHERE id = {}",
            &[SqlArg::Text(scope.to_owned()), SqlArg::I64(id)],
        )
        .await?;
        Ok(())
    })
    .unwrap();
}

#[test]
fn a_scope_is_stored_under_its_own_text_and_reads_back() {
    let db = Database::open_in_memory().unwrap();
    for (seed, scope, text) in [
        (20, CallerScope::Read, "read"),
        (21, CallerScope::Control, "control"),
        (22, CallerScope::Admin, "admin"),
    ] {
        let hash = test_hash(seed);
        let id = db.insert_api_key(text, &hash, scope).unwrap();
        assert_eq!(stored(&db, id), text);
        assert_eq!(db.lookup_api_key(&hash).unwrap().unwrap().scope, scope);
    }
    for scope in [CallerScope::Local, CallerScope::ScriptRun] {
        assert!(matches!(
            db.insert_api_key("none", &test_hash(23), scope),
            Err(StateError::ApiKey(ApiKeyStoreFault::ScopeNotForKeys))
        ));
    }
    assert_eq!(db.list_api_keys().unwrap().len(), 3);
}

#[test]
fn an_integration_key_is_a_control_key() {
    let db = Database::open_in_memory().unwrap();
    let hash = test_hash(24);
    let id = db.insert_api_key("old", &hash, CallerScope::Admin).unwrap();
    store(&db, id, "integration");
    let row = db.lookup_api_key(&hash).unwrap().unwrap();
    assert_eq!(row.scope, CallerScope::Control);
    assert_eq!(
        db.list_api_key_auth_rows().unwrap()[0].scope,
        CallerScope::Control
    );
}

// The key with the unknown scope is refused, and the others still load.
#[test]
fn a_key_with_an_unknown_stored_scope_is_refused() {
    let db = Database::open_in_memory().unwrap();
    let (good, odd) = (test_hash(25), test_hash(26));
    let kept = db.insert_api_key("good", &good, CallerScope::Read).unwrap();
    let id = db.insert_api_key("odd", &odd, CallerScope::Read).unwrap();
    store(&db, id, "readonly");
    assert!(matches!(
        db.lookup_api_key(&odd),
        Err(StateError::ApiKey(ApiKeyStoreFault::UnknownScope))
    ));
    assert_eq!(db.lookup_api_key(&good).unwrap().unwrap().id, kept);
    let auth: Vec<i64> = db
        .list_api_key_auth_rows()
        .unwrap()
        .iter()
        .map(|row| row.id)
        .collect();
    assert_eq!(auth, [kept]);
    let listed: Vec<i64> = db
        .list_api_keys()
        .unwrap()
        .iter()
        .map(|row| row.id)
        .collect();
    assert_eq!(listed, [kept]);
}
