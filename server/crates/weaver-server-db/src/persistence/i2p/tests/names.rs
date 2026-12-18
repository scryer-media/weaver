// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_i2p_router::names::destination;

fn legacy() -> Vec<u8> {
    let mut address = vec![255; 387];
    address[384..].fill(0);
    address
}

#[tokio::test]
async fn legacy_records_migrate_in_key_order_and_startup_only_reads_targets() {
    check_migration(store().await).await;
}

pub(super) async fn check_migration(s: SqlRouterStore) {
    Sql::run_in_transaction(&s.db, "i2p_name_migration", |tx| {
        Box::pin(async move {
            let binary = if matches!(tx, SqlTx::Postgres(_)) {
                "BYTEA"
            } else {
                "BLOB"
            };
            tx.execute(
                &format!("CREATE TABLE i2p_name_legacy (name TEXT PRIMARY KEY, address {binary} NOT NULL)"),
                &[],
            )
            .await?;
            tx.execute(
                "WITH RECURSIVE names(n) AS (SELECT 100 UNION ALL SELECT n+1 FROM names WHERE n<229)
                 INSERT INTO i2p_name_legacy (name, address) SELECT n || '.i2p', {} FROM names",
                &[Arg::Bytes(legacy())],
            )
            .await?;
            name_storage::migrate(&mut tx.conn()).await
        })
    })
    .await
    .unwrap();
    let hash = destination(&legacy()).unwrap();
    let first = s.name_targets(None, usize::MAX).await.unwrap();
    assert_eq!(first.rows.len(), 64);
    assert!(first.more);
    assert!(first.rows.iter().all(|row| row.hash == hash));
    let last = s.names(Some("227.i2p"), 64).await.unwrap();
    assert_eq!(last.rows.len(), 2);
    assert!(!last.more);
    assert_eq!(last.rows[1].name, "229.i2p");
    assert_eq!(last.rows[1].address, legacy());

    // A different, syntactically valid destination must not be returned
    // alongside this target. The narrow startup query uses the hash alone.
    let mut other = legacy();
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
        address: legacy(),
    };
    assert!(matches!(
        s.set_name(&entry).await.unwrap(),
        ListChange::Names(_)
    ));
    assert_eq!(s.names(None, 1).await.unwrap().rows[0].address, legacy());
    assert!(matches!(
        s.set_name(&entry).await.unwrap(),
        ListChange::Unchanged
    ));
}

#[tokio::test]
async fn malformed_legacy_name_on_second_page_rolls_back_the_whole_upgrade() {
    const UPGRADE: &str = include_str!(
        "../../../../../weaver-server-migrations/src/db/migrations/0167_i2p_name_targets/sqlite.sql"
    );
    let (old_schema, finish) = SQLITE.split_once(UPGRADE).unwrap();
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    let db = StoreDatastore::Sqlite {
        pool,
        writer_gate: new_writer_gate(None),
    };
    for statement in old_schema.split(';').filter(|sql| !sql.trim().is_empty()) {
        Sql::execute(db.write_exec(), statement, &[]).await.unwrap();
    }
    Sql::execute(
        db.write_exec(),
        "WITH RECURSIVE names(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM names WHERE n<{})
         INSERT INTO i2p_name (name, address) SELECT n || '.i2p', {} FROM names
         UNION ALL SELECT 'z.i2p', {}",
        &[
            Arg::I64(name_storage::PAGE as i64),
            Arg::Bytes(legacy()),
            Arg::Bytes(vec![0]),
        ],
    )
    .await
    .unwrap();
    let result = Sql::run_in_transaction(&db, "i2p_name_upgrade", move |tx| {
        Box::pin(async move {
            for sql in UPGRADE.split(';').filter(|sql| !sql.trim().is_empty()) {
                tx.execute(sql, &[]).await?;
            }
            name_storage::migrate(&mut tx.conn()).await?;
            tx.execute(finish, &[]).await?;
            Ok(())
        })
    })
    .await;
    assert!(matches!(
        result,
        Err(StateError::Io(error)) if error.kind() == io::ErrorKind::InvalidData
    ));
    assert_eq!(
        number(&db, "SELECT COUNT(*) AS held FROM i2p_name", "held").await,
        name_storage::PAGE as i64 + 1
    );
    let row = Sql::fetch_optional(
        db.read_exec(),
        "SELECT address FROM i2p_name WHERE name = 'z.i2p'",
        &[],
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(row.bytes("address").unwrap(), [0]);
    assert_eq!(
        number(
            &db,
            "SELECT COUNT(*) AS held FROM sqlite_master WHERE name = 'i2p_name_legacy'",
            "held",
        )
        .await,
        0
    );
}
