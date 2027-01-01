// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Restore runs on the current schema. A backup must carry the hash of
//! that very destination.

use super::*;
use weaver_server_db::persistence::i2p::name_storage::{self, LIMIT, PAGE, Record};

fn invalid() -> StateError {
    StateError::I2p(weaver_server_db::persistence::i2p::I2pFault::Refused)
}

fn record(row: JsonMap<String, JsonValue>) -> Result<Record, StateError> {
    let text = |key: &str| row.get(key).and_then(JsonValue::as_str).ok_or_else(invalid);
    if row.len() != 4 {
        return Err(invalid());
    }
    let origin = row
        .get("origin")
        .and_then(JsonValue::as_i64)
        .ok_or_else(invalid)?;
    Ok(Record::current(
        text("name")?.to_owned(),
        text("destination")?.to_owned(),
        text("target")?,
        origin,
    )?)
}

pub(super) async fn restore(
    conn: &mut SqlConn<'_>,
    path: &Path,
    source: &TablePartMetadata,
) -> Result<(), StateError> {
    let mut columns: Vec<_> = source.columns.iter().map(String::as_str).collect();
    columns.sort_unstable();
    if columns.as_slice() != ["destination", "name", "origin", "target"] {
        return Err(invalid());
    }
    if source.rows > LIMIT as u64 {
        return Err(invalid());
    }
    let path = path.to_owned();
    let mut reader = tokio::task::spawn_blocking(move || read_ndjson_rows(&path))
        .await
        .map_err(StateError::TaskEnded)??;
    // A canonical row holds at most a 255-byte name, 524 address characters
    // and a 44-character hash. Leave room for JSON.
    reader.line_limit = reader.line_limit.min(2048);
    let mut count = 0;
    loop {
        let (next, page) = tokio::task::spawn_blocking(move || {
            let page = reader
                .by_ref()
                .take(PAGE)
                .map(|row| record(row?.1))
                .collect::<Result<Vec<_>, _>>()?;
            Ok::<_, StateError>((reader, page))
        })
        .await
        .map_err(StateError::TaskEnded)??;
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
