// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_i2p_router::names::destination;

fn checked(entries: &[Name]) -> Vec<CheckedName> {
    entries.iter().map(|e| e.clone().check().unwrap()).collect()
}

fn sample() -> Vec<u8> {
    let mut address = vec![255; 387];
    address[384..].fill(0);
    address
}

#[tokio::test]
async fn names_page_in_key_order_and_startup_only_reads_targets() {
    check_paging(store().await).await;
}

pub(super) async fn check_paging(s: SqlRouterStore) {
    let [destination_arg, target] =
        name_storage::encode(&sample(), destination(&sample()).unwrap());
    Sql::execute(
        s.db.write_exec(),
        "WITH RECURSIVE names(n) AS (SELECT 100 UNION ALL SELECT n+1 FROM names WHERE n<229)
         INSERT INTO i2p_name (name, destination, target, origin) SELECT n || '.i2p', {}, {}, 0 FROM names",
        &[destination_arg, target],
    )
    .await
    .unwrap();
    let hash = destination(&sample()).unwrap();
    let first = s.name_targets(None, usize::MAX).await.unwrap();
    assert_eq!(first.rows.len(), 64);
    assert!(first.more);
    assert!(first.rows.iter().all(|row| row.hash == hash));
    let last = s.names(Some("227.i2p"), 64).await.unwrap();
    assert_eq!(last.rows.len(), 2);
    assert!(!last.more);
    assert_eq!(last.rows[1].name, "229.i2p");
    assert_eq!(last.rows[1].address, sample());

    // A different, syntactically valid destination must not be returned
    // alongside this target. The narrow startup query uses the hash alone.
    let mut other = sample();
    other[0] = 1;
    let [address, _] = name_storage::encode(&other, destination(&other).unwrap());
    Sql::execute(
        s.db.write_exec(),
        "UPDATE i2p_name SET destination = {} WHERE name = '100.i2p'",
        &[address],
    )
    .await
    .unwrap();
    assert!(s.names(None, 1).await.is_err());
    assert_eq!(s.name_targets(None, 1).await.unwrap().rows[0].hash, hash);
    let entry = Name {
        name: "100.i2p".into(),
        address: sample(),
    };
    assert!(matches!(
        s.set_name(&entry).await.unwrap(),
        ListChange::Names(_)
    ));
    assert_eq!(s.names(None, 1).await.unwrap().rows[0].address, sample());
    assert!(matches!(
        s.set_name(&entry).await.unwrap(),
        ListChange::Unchanged
    ));
}

#[tokio::test]
async fn a_list_keeps_the_operators_edits_and_removals_and_moves_its_own_names() {
    check_origin(store().await).await;
}

fn named(name: &str, first: u8) -> Name {
    let mut address = sample();
    address[0] = first;
    Name {
        name: name.into(),
        address,
    }
}

async fn address_of(s: &SqlRouterStore, name: &str) -> Option<Vec<u8>> {
    let page = s.names(None, 64).await.unwrap();
    page.rows
        .into_iter()
        .find(|row| row.name == name)
        .map(|row| row.address)
}

pub(super) async fn check_origin(s: SqlRouterStore) {
    let list = Bootstrap {
        sources: vec![Source {
            id: SourceId(3),
            kind: SourceKind::Https,
            location: "https://seed.invalid/source".into(),
            operator: None,
        }],
        signers: vec![Signer {
            name: "fixture".into(),
            modulus: [0x81; 512],
            added_at: UnixSeconds(4),
        }],
    };
    let first = vec![
        named("edited.i2p", 1),
        named("removed.i2p", 1),
        named("listed.i2p", 1),
        named("mine.i2p", 1),
    ];
    s.set_name(&named("mine.i2p", 9)).await.unwrap();
    s.accept_list(&list, first.clone()).await.unwrap();
    assert_eq!(
        address_of(&s, "mine.i2p").await,
        Some(named("mine.i2p", 9).address)
    );

    // The operator repoints one listed name and removes another.
    s.set_name(&named("edited.i2p", 2)).await.unwrap();
    assert!(matches!(
        s.remove_name("removed.i2p").await.unwrap(),
        ListChange::Names(edits) if edits == [("removed.i2p".into(), None)]
    ));
    assert_eq!(address_of(&s, "removed.i2p").await, None);
    assert!(
        s.name_targets(None, 64)
            .await
            .unwrap()
            .rows
            .iter()
            .all(|row| row.name != "removed.i2p")
    );

    // The list changes every entry and adds one.
    let second = vec![
        named("edited.i2p", 3),
        named("removed.i2p", 3),
        named("listed.i2p", 3),
        named("mine.i2p", 3),
        named("new.i2p", 3),
    ];
    assert_eq!(
        s.list_changes(&checked(&second)).await.unwrap(),
        [
            ListNameChange::KeptEdited,
            ListNameChange::KeptRemoved,
            ListNameChange::Updated,
            ListNameChange::KeptEdited,
            ListNameChange::Added,
        ]
    );
    let ListChange::Names(mut edits) = s
        .accept_with_upload(&list, second.clone(), None)
        .await
        .unwrap()
    else {
        panic!("expected live name edits");
    };
    edits.sort_by(|a, b| a.0.cmp(&b.0));
    let moved = destination(&named("listed.i2p", 3).address).unwrap();
    assert_eq!(
        edits,
        [
            ("listed.i2p".into(), Some(moved)),
            ("new.i2p".into(), Some(moved)),
        ]
    );
    assert_eq!(
        address_of(&s, "edited.i2p").await,
        Some(named("edited.i2p", 2).address)
    );
    assert_eq!(address_of(&s, "removed.i2p").await, None);
    assert_eq!(
        address_of(&s, "listed.i2p").await,
        Some(named("listed.i2p", 3).address)
    );
    assert_eq!(
        address_of(&s, "mine.i2p").await,
        Some(named("mine.i2p", 9).address)
    );
    assert_eq!(
        s.list_changes(&checked(&second)).await.unwrap(),
        [
            ListNameChange::KeptEdited,
            ListNameChange::KeptRemoved,
            ListNameChange::Unchanged,
            ListNameChange::KeptEdited,
            ListNameChange::Unchanged,
        ]
    );
    assert!(matches!(
        s.accept_with_upload(&list, second.clone(), None)
            .await
            .unwrap(),
        ListChange::Unchanged
    ));

    // A name a list named stays removed once the operator removes it, even
    // one the operator set first; the operator may set it again.
    s.remove_name("mine.i2p").await.unwrap();
    s.accept_list(&list, second).await.unwrap();
    assert_eq!(address_of(&s, "mine.i2p").await, None);
    s.set_name(&named("removed.i2p", 4)).await.unwrap();
    assert_eq!(
        address_of(&s, "removed.i2p").await,
        Some(named("removed.i2p", 4).address)
    );

    // One only the operator ever set leaves no trace when removed.
    s.set_name(&named("only.i2p", 5)).await.unwrap();
    s.remove_name("only.i2p").await.unwrap();
    let held = Sql::fetch_optional(
        s.db.read_exec(),
        "SELECT COUNT(*) AS held FROM i2p_name WHERE name = 'only.i2p'",
        &[],
    )
    .await
    .unwrap()
    .unwrap()
    .i64("held")
    .unwrap();
    assert_eq!(held, 0);
}
