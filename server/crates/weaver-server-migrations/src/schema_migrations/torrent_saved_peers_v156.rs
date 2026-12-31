// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Migration 156, upgrade step: each torrent's saved peers and bans move from
// the JSON lists of its ledger row (`peers`, `banned_peers`, `found_peers`)
// to `torrent_saved_peers` and `torrent_bans`, before the step after this
// one drops the three columns.
//
// A page of ledger rows at a time by job id, inside the migration's
// transaction. A ban was saved as an address or an endpoint, and whose it
// was is not known, so each becomes the operator's ban of its address, which
// is never lost: the newest kept up to the operator's bound, the rest
// skipped and counted, each `made` in the order the list saved it. The
// peers keep their order and their marks, up to
// the bound a torrent saves. A list that does not read is skipped, logged
// by job id: the torrent has none of it, and keeps the other lists.

use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlConn};
use weaver_server_torrent_store::torrents::saved_peers::{
    Ban, BanInsert, MAX_OPERATOR_BANS, MAX_SAVED_PEERS, ban_rows, encode_peers, insert_ban_rows,
    insert_saved_peers,
};

pub const HOOK_ID: &str = "move_torrent_saved_peers_v156";

// The ledger rows a page reads. Each holds at most a few hundred kilobytes
// of lists.
const PAGE_ROWS: i64 = 64;

// The strings of a saved JSON list, or None, logged by job id and named
// by its column, for one that does not read.
fn strings(job_id: i64, column: &str, json: Option<String>) -> Option<Vec<String>> {
    let json = json?;
    match weaver_json::from_str::<Vec<String>>(&json) {
        Ok(items) => Some(items),
        Err(_) => {
            tracing::warn!(
                job_id,
                column,
                "a torrent's saved list does not read; it is skipped"
            );
            None
        }
    }
}

// The address a saved ban names: a bare address, or an endpoint's.
fn ban_address(text: &str) -> Option<IpAddr> {
    text.parse::<SocketAddr>()
        .map(|addr| addr.ip())
        .or_else(|_| text.parse::<IpAddr>())
        .ok()
}

/// The operator's bans an old saved list becomes, in the order listed:
/// each address once, at its last listing, the newest kept up to
/// [`MAX_OPERATOR_BANS`]; and how many were skipped, as no address or past
/// the bound.
pub fn old_bans(listed: &[String]) -> (Vec<Ban>, usize) {
    let mut seen = HashSet::new();
    let mut bans = Vec::new();
    let mut skipped = 0;
    for text in listed.iter().rev() {
        match ban_address(text) {
            Some(ip) if seen.insert(ip) => {
                if bans.len() < MAX_OPERATOR_BANS {
                    bans.push(Ban::Operator(ip));
                } else {
                    skipped += 1;
                }
            }
            Some(_) => {}
            None => skipped += 1,
        }
    }
    bans.reverse();
    (bans, skipped)
}

// The peers of an old saved list, each once and in order, at most
// MAX_SAVED_PEERS, and how many were skipped.
fn old_peers(listed: &[String]) -> (Vec<SocketAddr>, usize) {
    let mut seen = HashSet::new();
    let mut peers = Vec::new();
    let mut skipped = 0;
    for text in listed {
        match text.parse::<SocketAddr>() {
            Ok(addr) if seen.insert(addr) => {
                if peers.len() < MAX_SAVED_PEERS {
                    peers.push(addr);
                } else {
                    skipped += 1;
                }
            }
            Ok(_) => {}
            Err(_) => skipped += 1,
        }
    }
    (peers, skipped)
}

// Run the step on a connection that is already inside the transaction it
// belongs to.
pub async fn move_torrent_saved_peers(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    let mut after = i64::MIN;
    loop {
        let rows = conn
            .fetch_all(
                "SELECT job_id, peers, banned_peers, found_peers FROM torrent_counters
                  WHERE job_id > {} ORDER BY job_id LIMIT {}",
                &[SqlArg::I64(after), SqlArg::I64(PAGE_ROWS)],
            )
            .await?;
        let Some(last) = rows.last() else {
            return Ok(());
        };
        after = last.i64("job_id")?;
        let read = rows.len();
        let mut bans: Vec<BanInsert> = Vec::new();
        let mut saved: Vec<(i64, Vec<u8>)> = Vec::new();
        for row in &rows {
            let job_id = row.i64("job_id")?;
            if let Some(listed) = strings(job_id, "banned_peers", row.opt_text("banned_peers")?) {
                let (held, skipped) = old_bans(&listed);
                if skipped > 0 {
                    tracing::warn!(job_id, skipped, "saved bans of a torrent were skipped");
                }
                // Made in the order the list saved them, oldest first.
                bans.extend(ban_rows(&held).into_iter().zip(0..).map(
                    |((address, port, operator), made)| (job_id, address, port, operator, made),
                ));
            }
            if let Some(listed) = strings(job_id, "peers", row.opt_text("peers")?) {
                let (peers, skipped) = old_peers(&listed);
                if skipped > 0 {
                    tracing::warn!(job_id, skipped, "saved peers of a torrent were skipped");
                }
                let found: Vec<SocketAddr> =
                    strings(job_id, "found_peers", row.opt_text("found_peers")?)
                        .unwrap_or_default()
                        .iter()
                        .filter_map(|text| text.parse().ok())
                        .collect();
                if let Some(value) = encode_peers(&peers, &found)? {
                    saved.push((job_id, value));
                }
            }
        }
        insert_ban_rows(conn, &bans).await?;
        insert_saved_peers(conn, &saved).await?;
        if read < PAGE_ROWS as usize {
            return Ok(());
        }
    }
}
