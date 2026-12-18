// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Restore runs on the current schema. Legacy backups still contain the
//! binary address. Newer ones must carry the hash of that very destination.

use super::*;
use weaver_server_db::persistence::i2p::name_storage::{self, LIMIT, PAGE, Record, VERSION};

fn invalid() -> StateError {
    StateError::Database("invalid I2P name in backup".into())
}

fn record(row: JsonMap<String, JsonValue>, legacy: bool) -> Result<Record, StateError> {
    let text = |key: &str| row.get(key).and_then(JsonValue::as_str).ok_or_else(invalid);
    let name = text("name")?.to_owned();
    if legacy {
        let address = row
            .get("address")
            .filter(|a| is_blob(a))
            .ok_or_else(invalid)?;
        if row.len() != 2 {
            return Err(invalid());
        }
        Ok(Record::legacy(name, &blob_bytes(address)?)?)
    } else {
        if row.len() != 3 {
            return Err(invalid());
        }
        Ok(Record::current(
            name,
            text("destination")?.to_owned(),
            text("target")?,
        )?)
    }
}

pub(super) async fn restore(
    conn: &mut SqlConn<'_>,
    path: &Path,
    source: &TablePartMetadata,
    version: i64,
) -> Result<(), StateError> {
    let mut columns: Vec<_> = source.columns.iter().map(String::as_str).collect();
    columns.sort_unstable();
    let legacy = match columns.as_slice() {
        ["address", "name"] if version < VERSION => true,
        ["destination", "name", "target"] => false,
        _ => return Err(invalid()),
    };
    if source.rows > LIMIT as u64 {
        return Err(invalid());
    }
    let path = path.to_owned();
    let mut reader = tokio::task::spawn_blocking(move || read_ndjson_rows(&path))
        .await
        .map_err(db_err)??;
    // A canonical row holds at most a 255-byte name, 524 address characters
    // and a 44-character hash. Leave room for JSON and the old blob marker.
    reader.line_limit = reader.line_limit.min(2048);
    let mut count = 0;
    loop {
        let (next, page) = tokio::task::spawn_blocking(move || {
            let page = reader
                .by_ref()
                .take(PAGE)
                .map(|row| record(row?.1, legacy))
                .collect::<Result<Vec<_>, _>>()?;
            Ok::<_, StateError>((reader, page))
        })
        .await
        .map_err(db_err)??;
        reader = next;
        if page.is_empty() {
            break;
        }
        count += page.len() as u64;
        if count > source.rows {
            return Err(invalid());
        }
        name_storage::insert_page(conn, page).await?;
    }
    if count != source.rows {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_name_backups_restore_with_a_checked_public_destination() {
        let source = Database::open_in_memory().unwrap();
        let mut archive = source.export_logical_backup().unwrap();
        let tables = archive.staging.path().join("tables");
        let mut address = vec![255; 387];
        address[384..].fill(0);
        let mut output = ExportTableWriter::new(&tables.join("i2p_name.ndjson")).unwrap();
        for n in 0..=PAGE {
            output
                .write(serde_json::json!({
                    "name": format!("node-{n}.i2p"),
                    "address": encode_blob(&address),
                }))
                .unwrap();
        }
        let part = output
            .finish(vec!["name".into(), "address".into()])
            .unwrap();
        archive.tables.insert("i2p_name".into(), part);
        let target = Database::open_in_memory().unwrap();
        target
            .import_logical_backup(&tables, &archive.tables, VERSION - 1)
            .unwrap();
        let mut upgraded = target.export_logical_backup().unwrap();
        assert_eq!(upgraded.tables["i2p_name"].rows, PAGE as u64 + 1);
        let tables = upgraded.staging.path().join("tables");
        let (_, mut row) = read_ndjson_rows(&tables.join("i2p_name.ndjson"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(
            row["destination"],
            STANDARD.encode(&address).replace('/', "~")
        );
        source
            .import_logical_backup(&tables, &upgraded.tables, upgraded.schema_version)
            .unwrap();
        // A forged projection with a valid archive checksum must still fail
        // validation, leaving the names from the last good restore intact.
        row.insert("target".into(), JsonValue::String(STANDARD.encode([1; 32])));
        let mut output = ExportTableWriter::new(&tables.join("i2p_name.ndjson")).unwrap();
        output.write(JsonValue::Object(row)).unwrap();
        let part = output
            .finish(upgraded.tables["i2p_name"].columns.clone())
            .unwrap();
        upgraded.tables.insert("i2p_name".into(), part);
        assert!(
            source
                .import_logical_backup(&tables, &upgraded.tables, upgraded.schema_version)
                .is_err()
        );
        let preserved = source.export_logical_backup().unwrap();
        assert_eq!(preserved.tables["i2p_name"].rows, PAGE as u64 + 1);
    }
}
