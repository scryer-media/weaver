// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A torrent's saved peers and bans, kept apart from its ledger row: each
//! ban is a row of `torrent_bans`, and the peers are one value of
//! `torrent_saved_peers`. A save writes only what changed since the last
//! one, and a restore reads both for a page of torrents in one statement
//! each.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlConn, SqlEngine, SqlRow, SqlRuntime, StoreDatastore, max_rows_for_engine,
};
pub use weaver_torrent::{Ban, MAX_OPERATOR_BANS};
use weaver_torrent::{MAX_OWN_BANS, ResumePeers};

/// The most ban rows a torrent holds: its own bans and the operator's,
/// each bounded by the session.
pub const MAX_BAN_ROWS: usize = MAX_OWN_BANS + MAX_OPERATOR_BANS;

/// The most peers a torrent saves: every peer its peer list holds.
pub const MAX_SAVED_PEERS: usize = ResumePeers::MAX_PEERS;

// The saved peers' value (`torrent_saved_peers.peers`), version 1:
//
//   byte 0       version, 1
//   then, for each peer in the order saved, 20 bytes:
//   byte 0       flags: bit 0 set when the peer was found elsewhere than
//                the torrent's trackers and the operator (`found`); the
//                other bits are zero
//   byte 1       family: 4 or 6
//   bytes 2..18  the address: IPv4 in bytes 2..6 and zero in 6..18, or
//                IPv6 in all 16
//   bytes 18..20 the port, big-endian
//
// At most MAX_SAVED_PEERS records, so at most 1 + 20 * MAX_SAVED_PEERS
// bytes (100,001). A torrent with no saved peers has no row.
const VERSION: u8 = 1;
const RECORD: usize = 20;
const FOUND: u8 = 1;

/// The largest saved peers' value written.
pub const MAX_SAVED_PEERS_BYTES: usize = 1 + RECORD * MAX_SAVED_PEERS;

/// Why a saved peers' value does not read.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum PeersDecodeError {
    #[error("unknown version {0}")]
    Version(u8),
    #[error("a record is cut short")]
    Short,
    #[error("a record is not a peer")]
    Record,
    #[error("more peers than a torrent saves")]
    TooMany,
}

/// The value of `peers` with `found` marked, or None when there are no
/// peers. Refused past [`MAX_SAVED_PEERS`].
pub fn encode_peers(
    peers: &[SocketAddr],
    found: &[SocketAddr],
) -> Result<Option<Vec<u8>>, StateError> {
    if peers.is_empty() {
        return Ok(None);
    }
    if peers.len() > MAX_SAVED_PEERS {
        return Err(StateError::Database(format!(
            "a torrent saves at most {MAX_SAVED_PEERS} peers, not {}",
            peers.len()
        )));
    }
    let found: HashSet<&SocketAddr> = found.iter().collect();
    let mut value = Vec::with_capacity(1 + RECORD * peers.len());
    value.push(VERSION);
    for peer in peers {
        value.push(if found.contains(peer) { FOUND } else { 0 });
        match peer.ip() {
            IpAddr::V4(ip) => {
                value.push(4);
                value.extend_from_slice(&ip.octets());
                value.extend_from_slice(&[0; 12]);
            }
            IpAddr::V6(ip) => {
                value.push(6);
                value.extend_from_slice(&ip.octets());
            }
        }
        value.extend_from_slice(&peer.port().to_be_bytes());
    }
    Ok(Some(value))
}

/// The peers, and of them those found elsewhere, a value holds.
pub fn decode_peers(value: &[u8]) -> Result<(Vec<SocketAddr>, Vec<SocketAddr>), PeersDecodeError> {
    let (&version, records) = value.split_first().ok_or(PeersDecodeError::Short)?;
    if version != VERSION {
        return Err(PeersDecodeError::Version(version));
    }
    if records.len() % RECORD != 0 {
        return Err(PeersDecodeError::Short);
    }
    if records.len() / RECORD > MAX_SAVED_PEERS {
        return Err(PeersDecodeError::TooMany);
    }
    let mut peers = Vec::with_capacity(records.len() / RECORD);
    let mut found = Vec::new();
    // Whole records: the length was checked above.
    let (records, _) = records.as_chunks::<RECORD>();
    for record in records {
        let flags = record[0];
        if flags & !FOUND != 0 {
            return Err(PeersDecodeError::Record);
        }
        let address = &record[2..18];
        let ip = match record[1] {
            4 if address[4..].iter().all(|byte| *byte == 0) => IpAddr::V4(Ipv4Addr::new(
                address[0], address[1], address[2], address[3],
            )),
            6 => IpAddr::V6(Ipv6Addr::from(
                <[u8; 16]>::try_from(address).map_err(|_| PeersDecodeError::Record)?,
            )),
            _ => return Err(PeersDecodeError::Record),
        };
        let peer = SocketAddr::new(ip, u16::from_be_bytes([record[18], record[19]]));
        if flags & FOUND != 0 {
            found.push(peer);
        }
        peers.push(peer);
    }
    Ok((peers, found))
}

/// A ban as its row's key and whose it is: the address as 4 or 16 bytes,
/// the endpoint's port or 0 for every port of the address (0 is no peer's
/// port), and 1 for the operator's. The operator's always have port 0.
pub type BanRow = (Vec<u8>, i32, i32);

fn address_bytes(ip: IpAddr) -> Vec<u8> {
    match ip {
        IpAddr::V4(ip) => ip.octets().to_vec(),
        IpAddr::V6(ip) => ip.octets().to_vec(),
    }
}

fn ban_row(ban: &Ban) -> BanRow {
    match ban {
        Ban::Address(ip) => (address_bytes(*ip), 0, 0),
        Ban::Operator(ip) => (address_bytes(*ip), 0, 1),
        Ban::Endpoint(addr) => (address_bytes(addr.ip()), i32::from(addr.port()), 0),
    }
}

/// The ban a row holds; None for a row that is no ban.
pub fn row_ban(address: &[u8], port: i64, operator: i64) -> Option<Ban> {
    let ip = match address.len() {
        4 => IpAddr::V4(Ipv4Addr::from(<[u8; 4]>::try_from(address).ok()?)),
        16 => IpAddr::V6(Ipv6Addr::from(<[u8; 16]>::try_from(address).ok()?)),
        _ => return None,
    };
    match (u16::try_from(port).ok()?, operator) {
        (0, 1) => Some(Ban::Operator(ip)),
        (0, 0) => Some(Ban::Address(ip)),
        (port, 0) => Some(Ban::Endpoint(SocketAddr::new(ip, port))),
        _ => None,
    }
}

/// The ban rows of `bans`, in the order listed, each key once (its last
/// listing), at most [`MAX_BAN_ROWS`]: past it the newest, the last
/// listed, are kept.
pub fn ban_rows(bans: &[Ban]) -> Vec<BanRow> {
    let mut seen = HashSet::new();
    let mut rows: Vec<BanRow> = bans
        .iter()
        .rev()
        .map(ban_row)
        .filter(|(address, port, _)| seen.insert((address.clone(), *port)))
        .take(MAX_BAN_ROWS)
        .collect();
    rows.reverse();
    rows
}

/// A `torrent_bans` row to insert: the torrent, the ban's key, whose it
/// is, and `made`, its place in the order the torrent's bans were made.
pub type BanInsert = (i64, Vec<u8>, i32, i32, i64);

fn engine_of(conn: &SqlConn<'_>) -> SqlEngine {
    match conn {
        SqlConn::Sqlite(_) => SqlEngine::Sqlite,
        SqlConn::Postgres(_) => SqlEngine::Postgres,
    }
}

/// Inserts `rows` of the torrents given, in statements sized to the bind
/// limit.
pub async fn insert_ban_rows(
    conn: &mut SqlConn<'_>,
    rows: &[BanInsert],
) -> Result<u64, StateError> {
    let mut statements = 0;
    for chunk in rows.chunks(max_rows_for_engine(engine_of(conn), 5)) {
        let values = vec!["({}, {}, {}, {}, {})"; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk
            .iter()
            .flat_map(|(job_id, address, port, operator, made)| {
                [
                    SqlArg::I64(*job_id),
                    SqlArg::Bytes(address.clone()),
                    SqlArg::I32(*port),
                    SqlArg::I32(*operator),
                    SqlArg::I64(*made),
                ]
            })
            .collect();
        conn.execute(
            &format!(
                "INSERT INTO torrent_bans (job_id, addr, port, operator, made) VALUES {values}"
            ),
            &args,
        )
        .await?;
        statements += 1;
    }
    Ok(statements)
}

/// Inserts each torrent's saved peers' value, in statements sized to the
/// bind limit.
pub async fn insert_saved_peers(
    conn: &mut SqlConn<'_>,
    rows: &[(i64, Vec<u8>)],
) -> Result<(), StateError> {
    for chunk in rows.chunks(max_rows_for_engine(engine_of(conn), 2)) {
        let values = vec!["({}, {})"; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk
            .iter()
            .flat_map(|(job_id, value)| [SqlArg::I64(*job_id), SqlArg::Bytes(value.clone())])
            .collect();
        conn.execute(
            &format!("INSERT INTO torrent_saved_peers (job_id, peers) VALUES {values}"),
            &args,
        )
        .await?;
    }
    Ok(())
}

// A ban row's key beside its torrent: the address bytes and the port.
type BanKey = (Vec<u8>, i32);

/// What the database holds of one torrent's saved peers and bans, as the
/// last write of them that landed left it. A save is the difference
/// between it and the peers to save ([`PeersSaved::delta`]), so it reads
/// nothing back. A part not known is written whole by the next save: the
/// bans when a write of them failed, or a restore read a row that is no
/// ban or more rows than a torrent holds; the peers when their value did
/// not read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeersSaved {
    // Each ban row by key, with whose it is; None when not known.
    bans: Option<HashMap<BanKey, i32>>,
    // The peers, and of them those found elsewhere; None when not known.
    peers: Option<(Vec<SocketAddr>, Vec<SocketAddr>)>,
    // The `made` the next new ban takes: one past the newest held.
    next_made: i64,
}

/// A torrent with nothing saved: no ban rows and no peers.
impl Default for PeersSaved {
    fn default() -> Self {
        Self {
            bans: Some(HashMap::new()),
            peers: Some((Vec::new(), Vec::new())),
            next_made: 0,
        }
    }
}

impl PeersSaved {
    /// Nothing known: the next save writes all of it.
    pub fn unknown() -> Self {
        Self {
            bans: None,
            peers: None,
            next_made: 0,
        }
    }

    /// What a write of all of `peers` leaves, as one over nothing known
    /// does: each ban made in the order listed from 0.
    pub fn written(peers: &ResumePeers) -> Self {
        let listed = ban_rows(&peers.banned);
        let next_made = listed.len() as i64;
        Self::after(peers, &listed, next_made)
    }

    /// The save of `peers` as the torrent `job_id`'s, from what this holds,
    /// and what the database holds once that save lands. Each new ban is
    /// `made` after every ban held, in the order `peers` lists them. Refused
    /// when `peers` holds more peers than a torrent saves.
    pub fn delta(
        &self,
        job_id: i64,
        peers: &ResumePeers,
    ) -> Result<(PeersDelta, PeersSaved), StateError> {
        let listed = ban_rows(&peers.banned);
        let mut delta = PeersDelta {
            job_id,
            ..PeersDelta::default()
        };
        let next = match &self.bans {
            Some(saved) => {
                let held: HashSet<(&[u8], i32)> = listed
                    .iter()
                    .map(|(address, port, _)| (address.as_slice(), *port))
                    .collect();
                delta.gone = saved
                    .keys()
                    .filter(|(address, port)| !held.contains(&(address.as_slice(), *port)))
                    .cloned()
                    .collect();
                // A key held with another owner is written again.
                delta.put = listed
                    .iter()
                    .filter(|(address, port, operator)| {
                        saved.get(&(address.clone(), *port)) != Some(operator)
                    })
                    .zip(self.next_made..)
                    .map(|((address, port, operator), made)| {
                        (job_id, address.clone(), *port, *operator, made)
                    })
                    .collect();
                self.next_made
            }
            None => {
                delta.whole = true;
                delta.put = listed
                    .iter()
                    .zip(0..)
                    .map(|((address, port, operator), made)| {
                        (job_id, address.clone(), *port, *operator, made)
                    })
                    .collect();
                0
            }
        };
        let changed = self.peers.as_ref().is_none_or(|(saved, found)| {
            !same_set(saved, &peers.peers) || !same_set(found, &peers.found)
        });
        if changed {
            delta.peers = Some(encode_peers(&peers.peers, &peers.found)?);
        }
        let next = next.saturating_add(delta.put.len() as i64);
        Ok((delta, Self::after(peers, &listed, next)))
    }

    fn after(peers: &ResumePeers, listed: &[BanRow], next_made: i64) -> Self {
        let bans = listed
            .iter()
            .map(|(address, port, operator)| ((address.clone(), *port), *operator))
            .collect();
        Self {
            bans: Some(bans),
            peers: Some((peers.peers.clone(), peers.found.clone())),
            next_made,
        }
    }
}

/// One torrent's save of its peers and bans, as [`PeersSaved::delta`] makes
/// it: written by [`write_peers`] with others in one transaction.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PeersDelta {
    /// The torrent.
    pub job_id: i64,
    // Every ban row of the torrent goes before `put` is written.
    whole: bool,
    // The ban rows that go.
    gone: Vec<BanKey>,
    // The ban rows written, new or with another owner.
    put: Vec<BanInsert>,
    // The peers' value written, or its row deleted for none; None when the
    // peers did not change.
    peers: Option<Option<Vec<u8>>>,
}

impl PeersDelta {
    /// Whether the save writes nothing.
    pub fn is_empty(&self) -> bool {
        !self.whole && self.gone.is_empty() && self.put.is_empty() && self.peers.is_none()
    }
}

/// What a write of saved peers and bans did: the ban rows deleted and
/// written, the peers' values written or deleted, and the statements that
/// took.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PeersWrite {
    pub bans_deleted: u64,
    pub bans_written: u64,
    pub peers_written: u64,
    pub statements: u64,
}

// The most bytes of values one statement carries.
const VALUES_PER_STATEMENT_BYTES: usize = 4 << 20;

// `rows` in chunks of at most `most` rows and, past each chunk's first row,
// at most `VALUES_PER_STATEMENT_BYTES` of `weight`.
pub(crate) fn sized_chunks<T>(
    rows: &[T],
    most: usize,
    weight: impl Fn(&T) -> usize,
) -> impl Iterator<Item = &[T]> {
    let mut rest = rows;
    std::iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        let mut bytes = 0;
        let taken = rest
            .iter()
            .take(most.max(1))
            .take_while(|row| {
                bytes += weight(row);
                bytes <= VALUES_PER_STATEMENT_BYTES
            })
            .count()
            .max(1);
        let (chunk, left) = rest.split_at(taken);
        rest = left;
        Some(chunk)
    })
}

/// Writes `deltas`, each torrent's save of its peers and bans, in the
/// transaction `conn` is in, the torrents together: each kind of write is
/// one statement for every chunk the bind limit allows across all of them,
/// never one a torrent or a ban. The ban rows that go are deleted by key,
/// those of a whole save by torrent, then the rows written are put by key;
/// the peers' values are put by torrent, and those of none deleted. A
/// torrent gone meanwhile takes no row, so the others still land.
pub async fn write_peers(
    conn: &mut SqlConn<'_>,
    deltas: &[PeersDelta],
) -> Result<PeersWrite, StateError> {
    let mut written = PeersWrite::default();
    let engine = engine_of(conn);
    let whole: Vec<i64> = deltas
        .iter()
        .filter(|delta| delta.whole)
        .map(|delta| delta.job_id)
        .collect();
    for chunk in whole.chunks(max_rows_for_engine(engine, 1)) {
        let placeholders = vec!["{}"; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
        written.bans_deleted += conn
            .execute(
                &format!("DELETE FROM torrent_bans WHERE job_id IN ({placeholders})"),
                &args,
            )
            .await?;
        written.statements += 1;
    }
    let gone: Vec<(i64, &BanKey)> = deltas
        .iter()
        .flat_map(|delta| delta.gone.iter().map(|key| (delta.job_id, key)))
        .collect();
    let row = match engine {
        SqlEngine::Sqlite => "({}, {}, {})",
        SqlEngine::Postgres => "(CAST({} AS BIGINT), CAST({} AS BYTEA), CAST({} AS INTEGER))",
    };
    for chunk in gone.chunks(max_rows_for_engine(engine, 3)) {
        let values = vec![row; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk
            .iter()
            .flat_map(|(job_id, (address, port))| {
                [
                    SqlArg::I64(*job_id),
                    SqlArg::Bytes(address.clone()),
                    SqlArg::I32(*port),
                ]
            })
            .collect();
        written.bans_deleted += conn
            .execute(
                &format!(
                    "DELETE FROM torrent_bans WHERE (job_id, addr, port) IN (VALUES {values})"
                ),
                &args,
            )
            .await?;
        written.statements += 1;
    }
    let put: Vec<&BanInsert> = deltas.iter().flat_map(|delta| &delta.put).collect();
    for chunk in put.chunks(max_rows_for_engine(engine, 5)) {
        let values = vec!["({}, {}, {}, {}, {})"; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk
            .iter()
            .flat_map(|(job_id, address, port, operator, made)| {
                [
                    SqlArg::I64(*job_id),
                    SqlArg::Bytes(address.clone()),
                    SqlArg::I32(*port),
                    SqlArg::I32(*operator),
                    SqlArg::I64(*made),
                ]
            })
            .collect();
        // A torrent gone meanwhile takes no row.
        written.bans_written += conn
            .execute(
                &format!(
                    "WITH v (job_id, addr, port, operator, made) AS (VALUES {values}) \
                     INSERT INTO torrent_bans (job_id, addr, port, operator, made) \
                     SELECT v.job_id, v.addr, v.port, v.operator, v.made FROM v, torrents t \
                     WHERE t.job_id = v.job_id \
                     ON CONFLICT (job_id, addr, port) \
                     DO UPDATE SET operator = excluded.operator, made = excluded.made"
                ),
                &args,
            )
            .await?;
        written.statements += 1;
    }
    // Each statement carries at most VALUES_PER_STATEMENT_BYTES of values,
    // and at least one.
    let values: Vec<(i64, &Vec<u8>)> = deltas
        .iter()
        .filter_map(|delta| Some((delta.job_id, delta.peers.as_ref()?.as_ref()?)))
        .collect();
    for chunk in sized_chunks(&values, max_rows_for_engine(engine, 2), |(_, value)| {
        value.len()
    }) {
        let placeholders = vec!["({}, {})"; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk
            .iter()
            .flat_map(|(job_id, value)| [SqlArg::I64(*job_id), SqlArg::Bytes((*value).clone())])
            .collect();
        written.peers_written += conn
            .execute(
                &format!(
                    "WITH v (job_id, peers) AS (VALUES {placeholders}) \
                     INSERT INTO torrent_saved_peers (job_id, peers) \
                     SELECT v.job_id, v.peers FROM v, torrents t WHERE t.job_id = v.job_id \
                     ON CONFLICT (job_id) DO UPDATE SET peers = excluded.peers"
                ),
                &args,
            )
            .await?;
        written.statements += 1;
    }
    let none: Vec<i64> = deltas
        .iter()
        .filter(|delta| matches!(delta.peers, Some(None)))
        .map(|delta| delta.job_id)
        .collect();
    for chunk in none.chunks(max_rows_for_engine(engine, 1)) {
        let placeholders = vec!["{}"; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
        written.peers_written += conn
            .execute(
                &format!("DELETE FROM torrent_saved_peers WHERE job_id IN ({placeholders})"),
                &args,
            )
            .await?;
        written.statements += 1;
    }
    Ok(written)
}

// The same peers, in whatever order: the session lists those it never
// reached in no fixed order.
fn same_set(a: &[SocketAddr], b: &[SocketAddr]) -> bool {
    a.len() == b.len() && a.iter().collect::<HashSet<_>>() == b.iter().collect::<HashSet<_>>()
}

/// The ban a `torrent_bans` row holds, or None, with a warning naming the
/// torrent, for a row that is no ban: that row alone is lost.
pub fn ban_of_row(job_id: i64, row: &SqlRow) -> Result<Option<Ban>, StateError> {
    let operator = row.i64("operator")?;
    let ban = row_ban(&row.bytes("addr")?, row.i64("port")?, operator);
    if ban.is_none() {
        tracing::warn!(
            job_id,
            "a saved ban of a torrent does not read; it is skipped"
        );
    }
    Ok(ban)
}

/// The saved peers of a `torrent_saved_peers` value, or none, with a
/// warning naming the torrent, for one that does not read: the torrent
/// starts with no saved peers, and keeps its bans.
pub fn peers_of_value(job_id: i64, value: &[u8]) -> (Vec<SocketAddr>, Vec<SocketAddr>) {
    decode_peers(value).unwrap_or_else(|error| {
        tracing::warn!(job_id, %error, "a torrent's saved peers do not read; it starts with none");
        (Vec::new(), Vec::new())
    })
}

/// The bans read in [`peers_among`]: at most [`MAX_BAN_ROWS`] a torrent,
/// the newest, each torrent's in the order they were made, with how many
/// rows the torrent holds. One window, in the order of
/// `idx_torrent_bans_job_made`, so SQLite reads each torrent's rows through
/// that index with no sort for the window; the outer `ORDER BY` sorts the
/// bounded result. The statement is valid on Postgres too, where the count
/// copies the window and adds its whole-partition frame.
pub const BANS_AMONG: &str = "SELECT job_id, addr, port, operator, made, held FROM (
         SELECT job_id, addr, port, operator, made,
                ROW_NUMBER() OVER w AS rank,
                COUNT(*) OVER (w ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS held
           FROM torrent_bans WHERE job_id IN ({among})
         WINDOW w AS (PARTITION BY job_id ORDER BY made)
     ) AS bans
      WHERE held - rank < {limit} ORDER BY job_id, made";

/// The saved peers and bans of the torrents `among`'s binds `args` name,
/// by job id, in one statement for each table, with what the database
/// holds of them as a save reckons from ([`PeersSaved`]). A torrent with
/// neither is not in the map: it holds nothing. A ban row or a peers' value
/// that does not read costs itself alone, and leaves its part to be written
/// whole by the next save, as do more ban rows than a torrent holds.
pub async fn peers_among(
    datastore: &StoreDatastore,
    among: &str,
    args: &[SqlArg],
) -> Result<HashMap<i64, (ResumePeers, PeersSaved)>, StateError> {
    let mut saved: HashMap<i64, (ResumePeers, PeersSaved)> = HashMap::new();
    let mut limited = args.to_vec();
    limited.push(SqlArg::I64(MAX_BAN_ROWS as i64));
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        &BANS_AMONG
            .replace("{among}", among)
            .replace("{limit}", "{}"),
        &limited,
    )
    .await?;
    for row in &rows {
        let job_id = row.i64("job_id")?;
        let (peers, known) = saved.entry(job_id).or_default();
        known.next_made = known.next_made.max(row.i64("made")?.saturating_add(1));
        let ban = ban_of_row(job_id, row)?;
        let whole = ban.is_none() || row.i64("held")? > MAX_BAN_ROWS as i64;
        match (ban, &mut known.bans) {
            (Some(ban), Some(bans)) if !whole => {
                let (address, port, operator) = ban_row(&ban);
                bans.insert((address, port), operator);
                peers.banned.push(ban);
            }
            (Some(ban), _) => {
                known.bans = None;
                peers.banned.push(ban);
            }
            (None, _) => known.bans = None,
        }
    }
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        &format!("SELECT job_id, peers FROM torrent_saved_peers WHERE job_id IN ({among})"),
        args,
    )
    .await?;
    for row in &rows {
        let job_id = row.i64("job_id")?;
        let value = row.bytes("peers")?;
        let (peers, known) = saved.entry(job_id).or_default();
        match decode_peers(&value) {
            Ok((listed, found)) => {
                known.peers = Some((listed.clone(), found.clone()));
                peers.peers = listed;
                peers.found = found;
            }
            Err(error) => {
                tracing::warn!(job_id, %error, "a torrent's saved peers do not read; it starts with none");
                known.peers = None;
            }
        }
    }
    Ok(saved)
}

#[cfg(test)]
mod tests {
    use super::*;

    // The value is the layout the comment states, reads back as written,
    // and each way a value can be wrong is an error, never a panic.
    #[test]
    fn the_saved_peers_value_round_trips_and_refuses_what_is_not_one() {
        let four: SocketAddr = "10.0.0.1:6881".parse().unwrap();
        let six: SocketAddr = "[2001:db8::1]:51413".parse().unwrap();
        let value = encode_peers(&[four, six], &[six]).unwrap().unwrap();
        let mut expected = vec![VERSION, 0, 4, 10, 0, 0, 1];
        expected.extend([0; 12]);
        expected.extend(6881_u16.to_be_bytes());
        expected.extend([FOUND, 6]);
        expected.extend(match six.ip() {
            IpAddr::V6(ip) => ip.octets(),
            IpAddr::V4(_) => unreachable!(),
        });
        expected.extend(51413_u16.to_be_bytes());
        assert_eq!(value, expected);
        assert_eq!(decode_peers(&value), Ok((vec![four, six], vec![six])));
        assert_eq!(encode_peers(&[], &[]).unwrap(), None);

        assert_eq!(decode_peers(&[]), Err(PeersDecodeError::Short));
        assert_eq!(decode_peers(&[2]), Err(PeersDecodeError::Version(2)));
        assert_eq!(
            decode_peers(&value[..value.len() - 1]),
            Err(PeersDecodeError::Short)
        );
        let mut family = value.clone();
        family[2] = 5;
        assert_eq!(decode_peers(&family), Err(PeersDecodeError::Record));
        let mut flags = value.clone();
        flags[1] = 2;
        assert_eq!(decode_peers(&flags), Err(PeersDecodeError::Record));
        let mut padding = value.clone();
        padding[10] = 1;
        assert_eq!(decode_peers(&padding), Err(PeersDecodeError::Record));
        let mut many = vec![VERSION];
        many.extend(value[1..21].repeat(MAX_SAVED_PEERS + 1));
        assert_eq!(decode_peers(&many), Err(PeersDecodeError::TooMany));
        assert_eq!(peers_of_value(1, &family), (Vec::new(), Vec::new()));

        let crowded: Vec<SocketAddr> = (0..=MAX_SAVED_PEERS)
            .map(|n| SocketAddr::new(Ipv4Addr::from(n as u32).into(), 1))
            .collect();
        assert!(encode_peers(&crowded, &[]).is_err());
        let full = encode_peers(&crowded[..MAX_SAVED_PEERS], &[])
            .unwrap()
            .unwrap();
        assert_eq!(full.len(), MAX_SAVED_PEERS_BYTES);
    }

    // Each kind of ban is a row and reads back as itself; a row that is no
    // ban reads as none; the rows of a list keep its order, each key once at
    // its last listing, the newest kept to the bound.
    #[test]
    fn bans_are_rows_in_the_order_listed() {
        let ip: IpAddr = "10.0.0.9".parse().unwrap();
        let endpoint: SocketAddr = "10.0.0.9:6881".parse().unwrap();
        for ban in [Ban::Address(ip), Ban::Operator(ip), Ban::Endpoint(endpoint)] {
            let (address, port, operator) = ban_row(&ban);
            assert_eq!(
                row_ban(&address, i64::from(port), i64::from(operator)),
                Some(ban)
            );
        }
        assert_eq!(row_ban(&[1, 2, 3], 0, 0), None);
        assert_eq!(row_ban(&[10, 0, 0, 9], 6881, 1), None);
        assert_eq!(row_ban(&[10, 0, 0, 9], 0, 2), None);
        assert_eq!(row_ban(&[10, 0, 0, 9], 70_000, 0), None);

        let other: IpAddr = "10.0.0.8".parse().unwrap();
        let rows = ban_rows(&[Ban::Address(ip), Ban::Address(other), Ban::Operator(ip)]);
        assert_eq!(
            rows,
            vec![ban_row(&Ban::Address(other)), ban_row(&Ban::Operator(ip))]
        );
        let many: Vec<Ban> = (0..MAX_BAN_ROWS + 2)
            .map(|n| Ban::Address(Ipv4Addr::from(n as u32).into()))
            .collect();
        let rows = ban_rows(&many);
        assert_eq!(rows.len(), MAX_BAN_ROWS);
        assert_eq!(rows[0], ban_row(&many[2]));
        assert_eq!(rows.last(), Some(&ban_row(&many[MAX_BAN_ROWS + 1])));
    }
}
