// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_i2p_router::names::destination;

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
         INSERT INTO i2p_name (name, destination, target) SELECT n || '.i2p', {}, {} FROM names",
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
