// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A job's attributes as stored: every pair of its list is a row of
// `job_attributes` at its index, except the record of full file names
// (`weaver.full_file_names`), whose entries are rows of
// `job_full_file_names` and whose index is left without a row. Reading the
// rows back puts the record at that index, so the list comes back as it was
// held, in order and byte for byte.
//
// A record is kept apart only when its value is the record exactly as it is
// written; any other value under that key is an ordinary row.

use std::collections::HashMap;

use weaver_server_base::ingest::metadata::{FULL_FILE_NAMES_METADATA_KEY, FullFileName};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::attribute_rows::{
    AttributeReader, AttributeRow, JOB_ATTRIBUTES, binds,
};
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlTx, max_rows_for_engine, max_rows_for_tx,
};

// What is stored of one job's list.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoredAttributes {
    pub rows: Vec<AttributeRow>,
    // The record's entries, each at its position in `job_full_file_names`.
    pub names: Vec<(i64, FullFileName)>,
}

impl StoredAttributes {
    // The list the rows make.
    pub fn list(self) -> Vec<(String, String)> {
        let record = (!self.names.is_empty()).then(|| {
            let entries: Vec<&FullFileName> = self.names.iter().map(|(_, entry)| entry).collect();
            weaver_json::to_string(&entries).unwrap_or_default()
        });
        let mut list = Vec::with_capacity(self.rows.len() + 1);
        let mut record = record;
        for (position, key, value) in self.rows {
            if position > list.len() as i64
                && let Some(value) = record.take()
            {
                list.push((FULL_FILE_NAMES_METADATA_KEY.to_string(), value));
            }
            list.push((key, value));
        }
        if let Some(value) = record {
            list.push((FULL_FILE_NAMES_METADATA_KEY.to_string(), value));
        }
        list
    }
}

// The index and entries of the record in `list`, when it is kept apart.
fn record_of(list: &[(String, String)]) -> Option<(usize, Vec<FullFileName>)> {
    let (index, (_, value)) = list
        .iter()
        .enumerate()
        .find(|(_, (key, _))| key == FULL_FILE_NAMES_METADATA_KEY)?;
    let entries: Vec<FullFileName> = weaver_json::from_str(value).ok()?;
    (!entries.is_empty() && weaver_json::to_string(&entries).ok()? == *value)
        .then_some((index, entries))
}

// The rows `list` is stored as, and the record's entries.
pub fn stored_rows(list: &[(String, String)]) -> (Vec<(i64, &str, &str)>, Vec<FullFileName>) {
    let record = record_of(list);
    let skip = record.as_ref().map(|(index, _)| *index);
    let rows = list
        .iter()
        .enumerate()
        .filter(|(index, _)| Some(*index) != skip)
        .map(|(index, (key, value))| (index as i64, key.as_str(), value.as_str()))
        .collect();
    (rows, record.map(|(_, entries)| entries).unwrap_or_default())
}

// The statement that reads the full file names of `count` jobs.
pub fn full_file_names_read(count: usize) -> String {
    format!(
        "SELECT job_id, position, name, full_name FROM job_full_file_names \
         WHERE job_id IN ({}) ORDER BY job_id, position",
        binds(count)
    )
}

// The stored lists of `jobs` that have any, one statement per bind-safe
// chunk for each table.
pub async fn load_stored(
    mut reader: AttributeReader<'_, '_>,
    jobs: &[i64],
) -> Result<HashMap<i64, StoredAttributes>, StateError> {
    let mut stored: HashMap<i64, StoredAttributes> = HashMap::new();
    for (job_id, rows) in JOB_ATTRIBUTES.load(reader.reborrow(), jobs).await? {
        stored.entry(job_id).or_default().rows = rows;
    }
    for chunk in jobs.chunks(max_rows_for_engine(reader.engine(), 1)) {
        let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
        let sql = full_file_names_read(chunk.len());
        for row in reader.fetch_all(&sql, &args).await? {
            stored.entry(row.i64("job_id")?).or_default().names.push((
                row.i64("position")?,
                FullFileName {
                    name: row.text("name")?,
                    full_name: row.text("full_name")?,
                },
            ));
        }
    }
    Ok(stored)
}

// The lists of `jobs` that have any.
pub async fn load_lists(
    reader: AttributeReader<'_, '_>,
    jobs: &[i64],
) -> Result<HashMap<i64, Vec<(String, String)>>, StateError> {
    Ok(load_stored(reader, jobs)
        .await?
        .into_iter()
        .map(|(job_id, stored)| (job_id, stored.list()))
        .collect())
}

// What is stored of one job.
pub async fn load_one(
    reader: AttributeReader<'_, '_>,
    job_id: i64,
) -> Result<StoredAttributes, StateError> {
    Ok(load_stored(reader, &[job_id])
        .await?
        .remove(&job_id)
        .unwrap_or_default())
}

async fn insert_names(
    tx: &mut SqlTx<'_>,
    job_id: i64,
    names: &[(i64, &FullFileName)],
) -> Result<(), StateError> {
    for chunk in names.chunks(max_rows_for_tx(tx, 4)) {
        let values = vec!["({}, {}, {}, {})"; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk
            .iter()
            .flat_map(|(position, entry)| {
                [
                    SqlArg::I64(job_id),
                    SqlArg::I64(*position),
                    SqlArg::Text(entry.name.clone()),
                    SqlArg::Text(entry.full_name.clone()),
                ]
            })
            .collect();
        tx.execute(
            &format!(
                "INSERT INTO job_full_file_names (job_id, position, name, full_name) VALUES {values}"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

// Store the list of a job written anew: whatever an earlier run of its id
// left goes first.
pub async fn insert(
    tx: &mut SqlTx<'_>,
    job_id: i64,
    list: &[(String, String)],
) -> Result<(), StateError> {
    delete(tx, &[job_id]).await?;
    write(tx, job_id, &StoredAttributes::default(), list).await
}

// Bring what is stored of a job from `before` to `list`. Attribute rows are
// rewritten from the first position that changed; the record's entries
// change by the entries a rename dropped and added, the rest kept where
// they are.
pub async fn write(
    tx: &mut SqlTx<'_>,
    job_id: i64,
    before: &StoredAttributes,
    list: &[(String, String)],
) -> Result<(), StateError> {
    let (rows, entries) = stored_rows(list);
    let old: Vec<(i64, &str, &str)> = before
        .rows
        .iter()
        .map(|(position, key, value)| (*position, key.as_str(), value.as_str()))
        .collect();
    JOB_ATTRIBUTES.replace(tx, job_id, &old, &rows).await?;

    let kept: Vec<&(i64, FullFileName)> = before
        .names
        .iter()
        .filter(|(_, entry)| entries.contains(entry))
        .collect();
    let in_order =
        kept.len() <= entries.len() && kept.iter().zip(&entries).all(|((_, old), new)| old == new);
    let (dropped, added, first): (Vec<i64>, &[FullFileName], i64) = if in_order {
        (
            before
                .names
                .iter()
                .filter(|(_, entry)| !entries.contains(entry))
                .map(|(position, _)| *position)
                .collect(),
            &entries[kept.len()..],
            before.names.last().map_or(0, |(position, _)| position + 1),
        )
    } else {
        (
            before.names.iter().map(|(position, _)| *position).collect(),
            &entries[..],
            0,
        )
    };
    for chunk in dropped.chunks(max_rows_for_tx(tx, 1).saturating_sub(1).max(1)) {
        let mut args = vec![SqlArg::I64(job_id)];
        args.extend(chunk.iter().copied().map(SqlArg::I64));
        tx.execute(
            &format!(
                "DELETE FROM job_full_file_names WHERE job_id = {{}} AND position IN ({})",
                binds(chunk.len())
            ),
            &args,
        )
        .await?;
    }
    let added: Vec<(i64, &FullFileName)> = added
        .iter()
        .enumerate()
        .map(|(offset, entry)| (first + offset as i64, entry))
        .collect();
    insert_names(tx, job_id, &added).await
}

// Remove what is stored of `jobs`.
pub async fn delete(tx: &mut SqlTx<'_>, jobs: &[i64]) -> Result<(), StateError> {
    JOB_ATTRIBUTES.delete_owners(tx, jobs).await?;
    for chunk in jobs.chunks(max_rows_for_tx(tx, 1)) {
        let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
        tx.execute(
            &format!(
                "DELETE FROM job_full_file_names WHERE job_id IN ({})",
                binds(chunk.len())
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
