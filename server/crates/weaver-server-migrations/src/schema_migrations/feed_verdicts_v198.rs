// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Migration 198, upgrade step: why the feed gave a queued job's post up is
// kept as its kind and its figures.
//
// The releases from 0.17.0 to 0.18.1 kept the sentence the operator reads and
// the numbers of the files alone. There were three sentences, each written
// from the figures it holds. One that is none of them is damaged, and stays
// as it is for its reader to say so.
//
// The sentences and the form are spelled out here as they stood at schema
// 198, so later changes to the code do not change what this step does.

use serde_json::{Map, Value, json};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlConn};

use super::history_release_name_v87::PAGE_ROWS;

// "76.2%" in thousandths.
fn thousandths(shown: &str) -> Option<u32> {
    let (whole, tenths) = shown.strip_suffix('%')?.split_once('.')?;
    if tenths.len() != 1 {
        return None;
    }
    whole
        .parse::<u32>()
        .ok()?
        .checked_mul(10)?
        .checked_add(tenths.parse().ok()?)
}

fn stop(sentence: &str) -> Option<Value> {
    if let Some(rest) = sentence.strip_prefix("aborted: ") {
        let (missing, total) = rest
            .strip_suffix(" first articles are missing, the post cannot complete")?
            .split_once(" of ")?;
        return Some(json!({
            "kind": "first_articles",
            "missing": missing.parse::<u64>().ok()?,
            "total": total.parse::<u64>().ok()?,
        }));
    }
    let (sampled, below) = match sentence.strip_prefix("health probe: ") {
        Some(rest) => {
            let (round, below) = rest.split_once(" samples missing; ")?;
            let (missed, asked) = round.split_once(" of ")?;
            let sampled = json!({
                "missed": missed.parse::<u64>().ok()?,
                "asked": asked.parse::<u64>().ok()?,
            });
            (sampled, below)
        }
        None => (Value::Null, sentence),
    };
    let (health, critical) = below
        .strip_prefix("health ")?
        .split_once(" below critical ")?;
    Some(json!({
        "kind": "health",
        "health": thousandths(health)?,
        "critical": thousandths(critical)?,
        "sampled": sampled,
    }))
}

// The present form of a version 1 verdict; `None` of any other value. Which
// of a file's articles were abandoned was not kept.
fn present_form(stored: &str) -> Option<String> {
    let older: Value = serde_json::from_str(stored).ok()?;
    if older.get("version")?.as_u64() != Some(1) {
        return None;
    }
    let stop = stop(older.get("reason")?.as_str()?)?;
    let abandoned = older
        .get("abandoned_files")?
        .as_array()?
        .iter()
        .map(|file| Some((file.as_u64()?.to_string(), json!([]))))
        .collect::<Option<Map<_, _>>>()?;
    Some(json!({ "version": 2, "stop": stop, "abandoned": abandoned }).to_string())
}

// On a connection that is already inside the transaction it belongs to. One
// value per queued job whose post was given up.
pub async fn store_feed_verdicts(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    let mut after = i64::MIN;
    loop {
        let rows = conn
            .fetch_all(
                "SELECT job_id, feed_verdict
                   FROM active_jobs
                  WHERE job_id > {} AND feed_verdict IS NOT NULL
                  ORDER BY job_id
                  LIMIT {}",
                &[SqlArg::I64(after), SqlArg::I64(PAGE_ROWS)],
            )
            .await?;
        let Some(last) = rows.last() else {
            return Ok(());
        };
        after = last.i64("job_id")?;
        let mut changed = Vec::new();
        for row in &rows {
            if let Some(verdict) = present_form(&row.text("feed_verdict")?) {
                changed.push((row.i64("job_id")?, verdict));
            }
        }
        store_values(conn, "feed_verdict", changed).await?;
    }
}

// Give each job of the queue in `values` its value of `column`, a page of
// them at most, in one statement.
pub(super) async fn store_values(
    conn: &mut SqlConn<'_>,
    column: &str,
    values: Vec<(i64, String)>,
) -> Result<(), StateError> {
    if values.is_empty() {
        return Ok(());
    }
    let cases = vec!["WHEN {} THEN {}"; values.len()].join(" ");
    let places = vec!["{}"; values.len()].join(", ");
    let ids: Vec<_> = values.iter().map(|(job_id, _)| *job_id).collect();
    let mut args = Vec::with_capacity(values.len() * 3);
    for (job_id, value) in values {
        args.push(SqlArg::I64(job_id));
        args.push(SqlArg::Text(value));
    }
    args.extend(ids.into_iter().map(SqlArg::I64));
    conn.execute(
        &format!(
            "UPDATE active_jobs SET {column} = CASE job_id {cases} END
              WHERE job_id IN ({places})"
        ),
        &args,
    )
    .await?;
    Ok(())
}
