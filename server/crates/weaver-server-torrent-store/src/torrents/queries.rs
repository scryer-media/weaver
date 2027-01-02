// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::torrents::model::{
    ContentLayout, CrossSeed, CrossSeedOrigin, CrossSeedSourceKind, FilePriority, Infohash,
    KeptIntent, LinkKind, LinkedFiles, PendingWebSeed, TorrentCounters, TorrentRecord,
    TorrentSource, TrackerEntry, UnpackCause, UnpackEnd, UnpackResult,
};
use crate::torrents::model::{parse_file_priorities, parse_named_by};
use crate::torrents::row_fault::TorrentRowFault;
use crate::torrents::sealed::Unopened;
use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::attribute_rows::AttributeReader;
use weaver_server_db::persistence::encryption::EncryptionKey;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRow, SqlRuntime, SqlTx, max_rows_for_engine,
};
use weaver_server_db::persistence::{StateError, TorrentColumn};
use weaver_server_settings::settings::SeedingPolicy;

pub const TORRENT_COLUMNS: &str = "job_id, infohash_v1, infohash_v2, name, custom_name, source, \
     category_id, added_at_ms, state, forced, completed_at_ms, storage_dir, \
     policy_override, unpack, unpack_in_force, upload_limit, download_limit, \
     sequential, first_last_piece_first, super_seeding, save_path, content_layout, files_dir, seed_mode, move_to, \
     queue_position, pool_member, private, unpack_over, download_ends, unpack_end, unpack_why, unpack_cause, i2p, resolved_dir";

pub fn corrupt(what: TorrentColumn, value: impl std::fmt::Display) -> StateError {
    TorrentRowFault::NotValid {
        what,
        value: value.to_string(),
    }
    .into()
}

pub(super) fn hash<const N: usize>(
    row: &SqlRow,
    column: TorrentColumn,
) -> Result<Option<[u8; N]>, StateError> {
    row.opt_bytes(column.as_str())?
        .map(|bytes| {
            <[u8; N]>::try_from(bytes.as_slice()).map_err(|_| corrupt(column, bytes.len()))
        })
        .transpose()
}

pub fn count(row: &SqlRow, column: TorrentColumn) -> Result<u64, StateError> {
    let value = row.i64(column.as_str())?;
    u64::try_from(value).map_err(|_| corrupt(column, value))
}

// A tracker row, its URL opened; the error is why the URL did not open.
pub fn tracker_entry(
    row: &SqlRow,
    key: Option<&EncryptionKey>,
) -> Result<Result<TrackerEntry, Unopened>, StateError> {
    let tier = row.i64("tier")?;
    let named_by = row.text("named_by")?;
    let url = match super::sealed::open_url(key, &row.text("url")?) {
        Ok(url) => url,
        Err(error) => return Ok(Err(error)),
    };
    Ok(Ok(TrackerEntry {
        tier: u32::try_from(tier).map_err(|_| corrupt(TorrentColumn::TrackerTier, tier))?,
        url,
        named_by: parse_named_by(&named_by)
            .ok_or_else(|| corrupt(TorrentColumn::TrackerNaming, &named_by))?,
    }))
}

pub(super) fn opt_u64(row: &SqlRow, column: TorrentColumn) -> Result<Option<u64>, StateError> {
    row.opt_i64(column.as_str())?
        .map(|value| u64::try_from(value).map_err(|_| corrupt(column, value)))
        .transpose()
}

fn opt_u32(row: &SqlRow, column: TorrentColumn) -> Result<Option<u32>, StateError> {
    row.opt_i64(column.as_str())?
        .map(|value| u32::try_from(value).map_err(|_| corrupt(column, value)))
        .transpose()
}

// A stored metainfo opened, and why it did not open when it did not: the
// torrent then reads with no metainfo.
pub fn opened_metainfo(
    key: Option<&EncryptionKey>,
    stored: Vec<u8>,
) -> (Option<bytes::Bytes>, Option<Unopened>) {
    match super::sealed::open_metainfo(key, stored) {
        Ok(metainfo) => (Some(bytes::Bytes::from(metainfo)), None),
        Err(error) => (None, Some(error)),
    }
}

// `record` with its stored metainfo opened; one that does not open is
// warned of, and the torrent reads with none.
#[cfg(any(test, feature = "test-support"))]
fn with_metainfo(
    mut record: TorrentRecord,
    stored: Option<Vec<u8>>,
    key: Option<&EncryptionKey>,
) -> TorrentRecord {
    if let Some(stored) = stored {
        let (metainfo, sealed) = opened_metainfo(key, stored);
        if let Some(error) = sealed {
            tracing::warn!(job_id = record.job_id.0, error = %error, "a torrent's stored metainfo does not decrypt");
        }
        record.metainfo = metainfo;
    }
    record
}

// The stored metainfo of the torrents `among`'s binds `args` name, sealed
// as kept, by torrent: one read by its table's key. A torrent with none
// has no row.
pub async fn metainfo_among(
    datastore: &weaver_server_db::persistence::sql_runtime::StoreDatastore,
    among: &str,
    args: &[SqlArg],
) -> Result<Vec<(JobId, Vec<u8>)>, StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        &format!("SELECT job_id, metainfo FROM torrent_metainfo WHERE job_id IN ({among})"),
        args,
    )
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok((
                JobId(count(&row, TorrentColumn::JobId)?),
                row.bytes("metainfo")?,
            ))
        })
        .collect()
}

// The files unpacking placed for each of the torrents `among`'s binds
// `args` name, each torrent's in the order they are kept: one read by its
// table's key. A torrent with none has no row.
pub async fn outputs_among(
    datastore: &weaver_server_db::persistence::sql_runtime::StoreDatastore,
    among: &str,
    args: &[SqlArg],
) -> Result<Vec<(JobId, String)>, StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        &format!(
            "SELECT job_id, name FROM torrent_outputs WHERE job_id IN ({among}) \
             ORDER BY job_id, place"
        ),
        args,
    )
    .await?;
    rows.iter()
        .map(|row| Ok((JobId(count(row, TorrentColumn::JobId)?), row.text("name")?)))
        .collect()
}

// The web seeds each of the magnets `among`'s binds `args` name holds
// before its metainfo, each magnet's in the order they were named, each URL
// opened, or why it did not open: one read by its table's key. A magnet
// with none has no row.
pub async fn pending_web_seeds_among(
    datastore: &weaver_server_db::persistence::sql_runtime::StoreDatastore,
    among: &str,
    args: &[SqlArg],
    key: Option<&EncryptionKey>,
) -> Result<Vec<(JobId, Result<PendingWebSeed, Unopened>)>, StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        &format!(
            "SELECT job_id, url, named_by FROM torrent_pending_web_seeds \
              WHERE job_id IN ({among}) ORDER BY job_id, position"
        ),
        args,
    )
    .await?;
    let mut seeds = Vec::with_capacity(rows.len());
    for row in &rows {
        let named_by = row.text("named_by")?;
        let named_by = parse_named_by(&named_by)
            .ok_or_else(|| corrupt(TorrentColumn::WebSeedNaming, &named_by))?;
        let seed = super::sealed::open_url(key, &row.text("url")?)
            .map(|url| PendingWebSeed { url, named_by });
        seeds.push((JobId(count(row, TorrentColumn::JobId)?), seed));
    }
    Ok(seeds)
}

// The web seeds the operator named of each of the torrents `among`'s binds
// `args` name, onto its row of `restored` (at `at`), whose metainfo is
// opened: one read by its table's key. A seed is its metainfo's `url-list`
// entry of the same keyed digest; a row no entry matches is left.
pub async fn operator_web_seeds_among(
    datastore: &weaver_server_db::persistence::sql_runtime::StoreDatastore,
    among: &str,
    args: &[SqlArg],
    key: Option<&EncryptionKey>,
    at: &std::collections::HashMap<u64, usize>,
    restored: &mut [RestoredTorrent],
) -> Result<(), StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        &format!(
            "SELECT job_id, url_key FROM torrent_operator_web_seeds WHERE job_id IN ({among})"
        ),
        args,
    )
    .await?;
    let mut keys: std::collections::HashMap<usize, std::collections::HashSet<Vec<u8>>> =
        std::collections::HashMap::new();
    for row in &rows {
        if let Some(&index) = at.get(&count(row, TorrentColumn::JobId)?) {
            keys.entry(index).or_default().insert(row.bytes("url_key")?);
        }
    }
    for (index, keys) in keys {
        let row = &mut restored[index];
        let Some(metainfo) = row.record.metainfo.as_deref() else {
            continue;
        };
        let Some((urls, _)) = super::metainfo::url_list(metainfo) else {
            continue;
        };
        for url in urls {
            let Ok(url) = std::str::from_utf8(url) else {
                continue;
            };
            if keys.contains(&super::sealed::url_key(key, url)?) {
                row.operator_web_seeds.push(url.to_owned());
            }
        }
    }
    Ok(())
}

// The names each of the torrents `among`'s binds `args` name gives its
// renamed files, by torrent and file: one read by its table's key. A
// torrent none of whose files was renamed has no row; a row this build
// cannot place is no name, and that file goes by its metainfo's.
pub async fn names_among(
    datastore: &weaver_server_db::persistence::sql_runtime::StoreDatastore,
    among: &str,
    args: &[SqlArg],
) -> Result<Vec<(JobId, u32, String)>, StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        &format!(
            "SELECT job_id, file_index, name FROM torrent_file_names WHERE job_id IN ({among})"
        ),
        args,
    )
    .await?;
    let mut names = Vec::with_capacity(rows.len());
    for row in &rows {
        if let Ok(file) = u32::try_from(row.i64("file_index")?) {
            names.push((
                JobId(count(row, TorrentColumn::JobId)?),
                file,
                row.text("name")?,
            ));
        }
    }
    Ok(names)
}

// How each of the torrents `among`'s binds `args` name was placed from
// another's files: one read by its table's key, no row for a torrent that
// was not.
pub async fn cross_seeds_among(
    datastore: &weaver_server_db::persistence::sql_runtime::StoreDatastore,
    among: &str,
    args: &[SqlArg],
) -> Result<Vec<(JobId, CrossSeed)>, StateError> {
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        &format!(
            "SELECT job_id, source_kind, source_job_id, usenet_job_id, link_kind, origin, \
                    origin_id, linked_files \
               FROM torrent_cross_seeds \
              WHERE job_id IN ({among})"
        ),
        args,
    )
    .await?;
    rows.iter()
        .map(|row| {
            let job_id = JobId(count(row, TorrentColumn::JobId)?);
            let placed = CrossSeed {
                source_kind: CrossSeedSourceKind::of_code(&row.text("source_kind")?),
                source: opt_u64(row, TorrentColumn::SourceJobId)?.map(JobId),
                usenet_source: opt_u64(row, TorrentColumn::UsenetJobId)?.map(JobId),
                link: LinkKind::of_code(&row.text("link_kind")?),
                origin: CrossSeedOrigin::of_code(&row.text("origin")?),
                origin_id: opt_u32(row, TorrentColumn::OriginId)?,
                linked_files: row
                    .opt_bytes("linked_files")?
                    .and_then(|kept| linked_files(job_id, &kept)),
            };
            Ok((job_id, placed))
        })
        .collect()
}

// None, which is every file linked and none written, for what does not read.
fn linked_files(job_id: JobId, kept: &[u8]) -> Option<LinkedFiles> {
    let read = LinkedFiles::decode(kept);
    if read.is_none() {
        tracing::warn!(
            job_id = job_id.0,
            "which files of a cross-seed are linked does not read; all are taken as linked"
        );
    }
    read
}

// A torrent's row, with no metainfo: that is read from its own table.
pub fn torrent_from_row(row: &SqlRow) -> Result<TorrentRecord, StateError> {
    let source = row.text("source")?;
    let state = row.text("state")?;
    let kept = KeptIntent::parse(&state).ok_or_else(|| corrupt(TorrentColumn::Intent, &state))?;
    let policy_override = SeedingPolicy::kept(
        row.opt_text("policy_override")?
            .map(|json| {
                weaver_json::from_str(&json).map_err(|error| corrupt(TorrentColumn::Policy, error))
            })
            .transpose()?,
    );
    Ok(TorrentRecord {
        job_id: JobId(count(row, TorrentColumn::JobId)?),
        infohash_v1: hash(row, TorrentColumn::InfohashV1)?,
        infohash_v2: hash(row, TorrentColumn::InfohashV2)?,
        name: row.text("name")?,
        custom_name: row.opt_text("custom_name")?,
        source: TorrentSource::parse(&source)
            .ok_or_else(|| corrupt(TorrentColumn::Source, &source))?,
        metainfo: None,
        category_id: opt_u32(row, TorrentColumn::CategoryId)?,
        added_at_ms: row.i64("added_at_ms")?,
        kept,
        forced: row.bool("forced")?,
        completed_at_ms: row.opt_i64("completed_at_ms")?,
        storage_dir: row.opt_text("storage_dir")?,
        policy_override,
        unpack: row.opt_bool("unpack")?,
        unpack_in_force: row.opt_bool("unpack_in_force")?,
        // Read by the callers that use it, from its own rows.
        metadata: Default::default(),
        cross_seed: None,
        upload_limit: opt_u64(row, TorrentColumn::UploadLimit)?,
        download_limit: opt_u64(row, TorrentColumn::DownloadLimit)?,
        sequential: row.bool("sequential")?,
        first_last_piece_first: row.bool("first_last_piece_first")?,
        super_seeding: row.bool("super_seeding")?,
        i2p: row.bool("i2p")?,
        save_path: row.opt_text("save_path")?,
        content_layout: row
            .opt_text("content_layout")?
            .map(|layout| {
                ContentLayout::parse(&layout).ok_or_else(|| corrupt(TorrentColumn::Layout, &layout))
            })
            .transpose()?,
        files_dir: row.opt_text("files_dir")?,
        resolved_dir: row.opt_text("resolved_dir")?,
        seed_mode: row.bool("seed_mode")?,
        move_to: row.opt_text("move_to")?,
        queue_position: row.i64("queue_position")?,
        pool_member: opt_u32(row, TorrentColumn::PoolMember)?,
        private: row.bool("private")?,
        unpack_over: row.bool("unpack_over")?,
        unpack_end: unpack_end_of(row)?,
        download_ends: opt_u64(row, TorrentColumn::DownloadEnds)?.unwrap_or_default(),
    })
}

// How its unpacking came out, as its row keeps it; none while it is not
// over, or when it never unpacked.
fn unpack_end_of(row: &SqlRow) -> Result<Option<UnpackEnd>, StateError> {
    let Some(result) = row.opt_text("unpack_end")? else {
        return Ok(None);
    };
    let result = UnpackResult::parse(&result)
        .ok_or_else(|| corrupt(TorrentColumn::UnpackResult, &result))?;
    Ok(Some(UnpackEnd {
        result,
        why: row.opt_text("unpack_why")?,
        // A code it does not know, as from a later release, reads as none.
        cause: row
            .opt_text("unpack_cause")?
            .as_deref()
            .and_then(UnpackCause::parse),
    }))
}

// The torrents going by any of `infohashes`; it matches none when empty.
pub fn infohash_filter(infohashes: &[Infohash]) -> (String, Vec<SqlArg>) {
    let (columns, args): (Vec<_>, Vec<_>) = infohashes
        .iter()
        .map(|infohash| match infohash {
            Infohash::V1(hash) => ("infohash_v1 = {}", SqlArg::Bytes(hash.to_vec())),
            Infohash::V2(hash) => ("infohash_v2 = {}", SqlArg::Bytes(hash.to_vec())),
        })
        .unzip();
    let filter = if columns.is_empty() {
        "1 = 0".to_owned()
    } else {
        columns.join(" OR ")
    };
    (filter, args)
}

/// The categories a torrent list keeps, by id: the torrents in one of
/// `ids`, those in one of `ordinary` that are not shown apart from it
/// (`CrossSeed::set_apart`), those in one of `set_apart` that are, and those
/// in no category, which is no id or one that is not among `known`, the ids
/// the settings name: when `none` is set the ones not shown apart, and when
/// `none_set_apart` is the ones that are. An id is in one list at most.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CategoryIds {
    pub ids: Vec<u32>,
    pub ordinary: Vec<u32>,
    pub set_apart: Vec<u32>,
    pub none: bool,
    pub none_set_apart: bool,
    pub known: Vec<u32>,
}

// Whether a torrent is a cross-seed the operator did not ask for, as
// `CrossSeed::set_apart` reads its record.
const IS_SET_APART: &str = "EXISTS (SELECT 1 FROM torrent_cross_seeds placed \
      WHERE placed.job_id = torrents.job_id AND placed.origin <> 'operator')";

// The predicate that keeps every torrent.
fn every() -> String {
    "1 = 1".to_owned()
}

impl CategoryIds {
    // Each id it keeps, with what is asked of a torrent beside it.
    fn asked(&self) -> impl Iterator<Item = (u32, Option<String>)> {
        let of = |ids: &[u32], also: Option<String>| -> Vec<(u32, Option<String>)> {
            ids.iter().map(|id| (*id, also.clone())).collect()
        };
        [
            of(&self.ids, None),
            of(&self.ordinary, Some(format!("NOT {IS_SET_APART}"))),
            of(&self.set_apart, Some(IS_SET_APART.to_owned())),
        ]
        .into_iter()
        .flatten()
    }

    // What it asks of a torrent in no category, and the ids that are some
    // category's; none when it keeps no such torrent, and no predicate when
    // it keeps every one.
    fn uncategorised(&self) -> Option<(Option<String>, Vec<SqlArg>)> {
        let apart = match (self.none, self.none_set_apart) {
            (false, false) => return None,
            (true, true) => None,
            (true, false) => Some(format!("NOT {IS_SET_APART}")),
            (false, true) => Some(IS_SET_APART.to_owned()),
        };
        let none = (!self.known.is_empty()).then(|| {
            format!(
                "(category_id IS NULL OR category_id NOT IN ({}))",
                binds(self.known.len())
            )
        });
        let asked = match (none, apart) {
            (None, None) => None,
            (Some(asked), None) | (None, Some(asked)) => Some(asked),
            (Some(none), Some(apart)) => Some(format!("({none} AND {apart})")),
        };
        let known = self.known.iter().map(|id| SqlArg::I64(i64::from(*id)));
        Some((asked, known.collect()))
    }
}

/// Which torrents a list reads from the table: every one, or those a
/// category match, named hashes and a privacy keep.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TorrentListFilter {
    pub categories: Option<CategoryIds>,
    /// The torrents whose hash is one of these: the v1 hash, or the v2 hash
    /// cut to 20 bytes for a torrent with no v1 hash.
    pub hashes: Option<Vec<[u8; 20]>>,
    /// The torrents whose metainfo marks them private, or those it does not.
    pub private: Option<bool>,
}

impl TorrentListFilter {
    // Its predicate after `WHERE`, its binds pushed onto `args`, with the
    // named hashes of `hashes`, a chunk of its own; `1 = 1` keeps every
    // torrent.
    fn predicate(&self, hashes: Option<&[[u8; 20]]>, args: &mut Vec<SqlArg>) -> String {
        let mut terms = Vec::new();
        if let Some(categories) = &self.categories {
            let mut kept = Vec::new();
            if !categories.ids.is_empty() {
                kept.push(format!("category_id IN ({})", binds(categories.ids.len())));
                args.extend(categories.ids.iter().map(|id| SqlArg::I64(i64::from(*id))));
            }
            for (ids, not) in [(&categories.ordinary, "NOT "), (&categories.set_apart, "")] {
                if !ids.is_empty() {
                    kept.push(format!(
                        "(category_id IN ({}) AND {not}{IS_SET_APART})",
                        binds(ids.len())
                    ));
                    args.extend(ids.iter().map(|id| SqlArg::I64(i64::from(*id))));
                }
            }
            if let Some((asked, known)) = categories.uncategorised() {
                kept.push(asked.unwrap_or_else(every));
                args.extend(known);
            }
            terms.push(match kept.len() {
                0 => "1 = 0".to_owned(),
                _ => format!("({})", kept.join(" OR ")),
            });
        }
        if let Some(hashes) = hashes {
            // A v2-only torrent goes by its v2 hash cut to 20 bytes: every v2
            // hash that starts with those bytes lies between them padded
            // with zeros and them padded with 0xff.
            let named = hashes
                .iter()
                .map(|hash| {
                    args.push(SqlArg::Bytes(hash.to_vec()));
                    args.push(SqlArg::Bytes(padded(hash, 0x00)));
                    args.push(SqlArg::Bytes(padded(hash, 0xff)));
                    "infohash_v1 = {} OR (infohash_v1 IS NULL AND infohash_v2 BETWEEN {} AND {})"
                })
                .collect::<Vec<_>>();
            terms.push(match named.len() {
                0 => "1 = 0".to_owned(),
                _ => format!("({})", named.join(" OR ")),
            });
        }
        if let Some(private) = self.private {
            terms.push("private = {}".to_owned());
            args.push(SqlArg::Bool(private));
        }
        match terms.len() {
            0 => every(),
            _ => terms.join(" AND "),
        }
    }

    // Its category match as arms that keep no torrent twice, each with its
    // binds: one per category id, which walks the index of that category
    // in the order of adding, and one for the torrents in no category.
    // Every torrent is one arm, `1 = 1`, and a match of nothing is none.
    // With a privacy, each arm keeps that privacy's torrents alone, and
    // walks the index of that privacy instead.
    fn arms(&self) -> Vec<(String, Vec<SqlArg>)> {
        let arms = self.category_arms();
        let Some(private) = self.private else {
            return arms
                .into_iter()
                .map(|(predicate, binds)| (predicate.unwrap_or_else(every), binds))
                .collect();
        };
        arms.into_iter()
            .map(|(predicate, mut binds)| {
                binds.push(SqlArg::Bool(private));
                let predicate = match predicate {
                    None => "private = {}".to_owned(),
                    Some(asked) => format!("{asked} AND private = {{}}"),
                };
                (predicate, binds)
            })
            .collect()
    }

    // Its category match as `arms` gives it, with no privacy; an arm with no
    // predicate keeps every torrent.
    fn category_arms(&self) -> Vec<(Option<String>, Vec<SqlArg>)> {
        let Some(categories) = &self.categories else {
            return vec![(None, Vec::new())];
        };
        let mut arms: Vec<(Option<String>, Vec<SqlArg>)> = categories
            .asked()
            .map(|(id, also)| {
                (
                    Some(match also {
                        Some(also) => format!("category_id = {{}} AND {also}"),
                        None => "category_id = {}".to_owned(),
                    }),
                    vec![SqlArg::I64(i64::from(id))],
                )
            })
            .collect();
        arms.extend(categories.uncategorised());
        arms
    }

    // The binds its category match and privacy take in each statement.
    fn category_binds(&self) -> usize {
        usize::from(self.private.is_some())
            + self.categories.as_ref().map_or(0, |categories| {
                categories.ids.len()
                    + categories.ordinary.len()
                    + categories.set_apart.len()
                    + if categories.none || categories.none_set_apart {
                        categories.known.len()
                    } else {
                        0
                    }
            })
    }
}

// The most arms one compound statement joins: under SQLite's default
// `SQLITE_MAX_COMPOUND_SELECT` of 500.
const MAX_ARMS: usize = 400;

// `arms` cut into the groups one statement each reads: as many as fit the
// engine's binds, beside the page's two, and `MAX_ARMS`.
fn arm_groups(
    engine: weaver_server_db::persistence::sql_runtime::SqlEngine,
    arms: Vec<(String, Vec<SqlArg>)>,
) -> Vec<Vec<(String, Vec<SqlArg>)>> {
    let limit = max_rows_for_engine(engine, 1).saturating_sub(2);
    let mut groups: Vec<Vec<(String, Vec<SqlArg>)>> = Vec::new();
    let mut taken = 0;
    for arm in arms {
        let full = groups
            .last()
            .is_none_or(|group| group.len() == MAX_ARMS || taken + arm.1.len() > limit);
        if full {
            groups.push(Vec::new());
            taken = 0;
        }
        taken += arm.1.len();
        groups.last_mut().expect("pushed").push(arm);
    }
    groups
}

// The statement that reads `group`'s torrents, `added_at_ms` and `job_id`,
// in the order they were added, then its `LIMIT` and `OFFSET`; their binds
// pushed onto `args`. Each arm walks its own index in that order and the
// compound's `ORDER BY` merges them, so no arm is sorted. A torrent a
// removal left retiring is in no list, as in no other read of the live
// torrents.
fn ordered_arms(group: Vec<(String, Vec<SqlArg>)>, args: &mut Vec<SqlArg>) -> String {
    let selects: Vec<String> = group
        .into_iter()
        .map(|(predicate, binds)| {
            args.extend(binds);
            format!(
                "SELECT added_at_ms, job_id FROM torrents WHERE retiring IS NULL AND ({predicate})"
            )
        })
        .collect();
    format!(
        "{} ORDER BY added_at_ms, job_id LIMIT {{}} OFFSET {{}}",
        selects.join(" UNION ALL ")
    )
}

// The statements that read the page at `offset` of at most `limit` of the
// torrents `filter`'s category match keeps, with no named hashes, each with
// its binds. One statement cuts the page itself; several each read as far
// as the page's end, for the page to be cut from them merged.
pub fn list_statements(
    engine: weaver_server_db::persistence::sql_runtime::SqlEngine,
    filter: &TorrentListFilter,
    offset: usize,
    limit: Option<usize>,
) -> Vec<(String, Vec<SqlArg>)> {
    let bound = |n: usize| SqlArg::I64(i64::try_from(n).unwrap_or(i64::MAX));
    let groups = arm_groups(engine, filter.arms());
    let one = groups.len() == 1;
    groups
        .into_iter()
        .map(|group| {
            let mut args = Vec::new();
            let sql = ordered_arms(group, &mut args);
            if one {
                args.push(limit.map_or(SqlArg::I64(i64::MAX), bound));
                args.push(bound(offset));
            } else {
                args.push(limit.map_or(SqlArg::I64(i64::MAX), |limit| {
                    bound(offset.saturating_add(limit))
                }));
                args.push(bound(0));
            }
            (sql, args)
        })
        .collect()
}

// The statements that count the torrents `filter`'s category match and
// privacy keep, with no named hashes, each with its binds: one per group of
// arms, whose counts add up, since no torrent is in two arms.
pub fn count_statements(
    engine: weaver_server_db::persistence::sql_runtime::SqlEngine,
    filter: &TorrentListFilter,
) -> Vec<(String, Vec<SqlArg>)> {
    arm_groups(engine, filter.arms())
        .into_iter()
        .map(|group| {
            let mut args = Vec::new();
            let predicate = group
                .into_iter()
                .map(|(predicate, binds)| {
                    args.extend(binds);
                    format!("({predicate})")
                })
                .collect::<Vec<_>>()
                .join(" OR ");
            (
                format!(
                    "SELECT COUNT(*) AS kept FROM torrents WHERE retiring IS NULL AND ({predicate})"
                ),
                args,
            )
        })
        .collect()
}

// `n` placeholders, comma-separated.
pub fn binds(n: usize) -> String {
    vec!["{}"; n].join(", ")
}

// A 20-byte hash padded to a v2 hash's 32 bytes with `fill`.
fn padded(hash: &[u8; 20], fill: u8) -> Vec<u8> {
    let mut bytes = hash.to_vec();
    bytes.resize(32, fill);
    bytes
}

// The torrents `filter` keeps among `hashes`, in the order they were added,
// each once: one statement per chunk of hashes that fits the engine's binds
// beside the category's.
pub async fn named_torrents(
    datastore: &weaver_server_db::persistence::sql_runtime::StoreDatastore,
    filter: &TorrentListFilter,
    hashes: &[[u8; 20]],
) -> Result<Vec<JobId>, StateError> {
    let fixed = filter.category_binds().div_ceil(3);
    let per = max_rows_for_engine(datastore.engine(), 3)
        .saturating_sub(fixed)
        .max(1);
    let mut kept: Vec<(i64, u64)> = Vec::new();
    for chunk in hashes.chunks(per) {
        let mut args = Vec::new();
        let predicate = filter.predicate(Some(chunk), &mut args);
        let rows = SqlRuntime::fetch_all(
            datastore.read_exec(),
            &format!(
                "SELECT added_at_ms, job_id FROM torrents WHERE retiring IS NULL AND ({predicate})"
            ),
            &args,
        )
        .await?;
        for row in &rows {
            kept.push((row.i64("added_at_ms")?, count(row, TorrentColumn::JobId)?));
        }
    }
    kept.sort_unstable();
    kept.dedup();
    Ok(kept.into_iter().map(|(_, job_id)| JobId(job_id)).collect())
}

// The job of the torrent kept under one of `infohashes`: its id alone,
// which is all an add that finds one reads.
pub async fn torrent_by_infohash_tx(
    tx: &mut SqlTx<'_>,
    infohashes: &[Infohash],
) -> Result<Option<JobId>, StateError> {
    let (filter, args) = infohash_filter(infohashes);
    tx.fetch_optional(
        &format!("SELECT job_id FROM torrents WHERE {filter}"),
        &args,
    )
    .await?
    .as_ref()
    .map(|row| count(row, TorrentColumn::JobId).map(JobId))
    .transpose()
}

pub fn counters_from_row(row: &SqlRow) -> Result<TorrentCounters, StateError> {
    Ok(TorrentCounters {
        uploaded_bytes: count(row, TorrentColumn::UploadedBytes)?,
        downloaded_bytes: count(row, TorrentColumn::DownloadedBytes)?,
        active_duration_s: count(row, TorrentColumn::ActiveDurationS)?,
        last_seen_complete_ms: row.opt_i64("last_seen_complete_ms")?,
        finished_duration_s: count(row, TorrentColumn::FinishedDurationS)?,
        last_activity_ms: row.opt_i64("last_activity_ms")?,
        consecutive_seeding_s: count(row, TorrentColumn::ConsecutiveSeedingS)?,
        failed_bytes: count(row, TorrentColumn::FailedBytes)?,
        redundant_bytes: count(row, TorrentColumn::RedundantBytes)?,
    })
}

// The operator's level for each file, as far as one was stored.
pub fn file_priorities_from_row(row: &SqlRow) -> Result<Vec<FilePriority>, StateError> {
    let Some(value) = row.opt_text("file_priorities")? else {
        return Ok(Vec::new());
    };
    parse_file_priorities(&value).ok_or_else(|| corrupt(TorrentColumn::FilePriorities, &value))
}

pub trait TorrentDatabase:
    std::borrow::Borrow<weaver_server_db::persistence::connection::Database>
{
    #[cfg(any(test, feature = "test-support"))]
    fn torrent_read_counter(&self) -> Option<&std::sync::Arc<std::sync::atomic::AtomicUsize>> {
        None
    }
}

impl TorrentDatabase for weaver_server_db::persistence::connection::Database {}

pub trait TorrentsInternalQueries {
    fn torrent_read(&self);
    fn torrent_rows(&self) -> Result<(Vec<JobId>, Vec<JobId>), StateError>;
    fn torrent_job_ids_among(
        &self,
        job_ids: &[JobId],
    ) -> Result<std::collections::BTreeSet<JobId>, StateError>;
    fn torrents_in_place(
        &self,
        job_ids: &[JobId],
    ) -> Result<std::collections::BTreeSet<JobId>, StateError>;
    fn torrent_list_ids(
        &self,
        filter: &TorrentListFilter,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<Vec<JobId>, StateError>;
    fn count_torrent_list(&self, filter: &TorrentListFilter) -> Result<usize, StateError>;
    fn torrent_page_sizes(
        &self,
        after: Option<JobId>,
        through: JobId,
        limit: usize,
    ) -> Result<Vec<(JobId, u64)>, StateError>;
    fn torrent_sizes_of(&self, jobs: &[JobId]) -> Result<Vec<(JobId, u64)>, StateError>;
    fn restored_torrents(&self, jobs: &[JobId]) -> Result<Vec<RestoredTorrent>, StateError>;
    fn last_torrent_job(&self) -> Result<Option<JobId>, StateError>;
}

impl<T: TorrentDatabase> TorrentsInternalQueries for T {
    // One read of the rows a torrent's restore or attach reads, counted
    // under test so a test pins how many a boot makes.
    fn torrent_read(&self) {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(reads) = self.torrent_read_counter() {
            reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    // Every torrent row's job, those that come back live and those a
    // removal left retiring, in one read.
    fn torrent_rows(&self) -> Result<(Vec<JobId>, Vec<JobId>), StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT job_id, CASE WHEN retiring IS NULL THEN 0 ELSE 1 END AS retiring \
                 FROM torrents",
                &[],
            )
            .await?;
            let (mut live, mut retiring) = (Vec::new(), Vec::new());
            for row in &rows {
                let job_id = JobId(count(row, TorrentColumn::JobId)?);
                if row.i64("retiring")? == 0 {
                    live.push(job_id);
                } else {
                    retiring.push(job_id);
                }
            }
            Ok((live, retiring))
        })
    }

    // Which of `job_ids` have a torrent row: one statement per bind-sized
    // chunk, each served by the torrents' key.
    fn torrent_job_ids_among(
        &self,
        job_ids: &[JobId],
    ) -> Result<std::collections::BTreeSet<JobId>, StateError> {
        if job_ids.is_empty() {
            return Ok(Default::default());
        }
        let datastore = self.borrow().datastore();
        let ids = job_ids.iter().map(|id| id.0 as i64).collect::<Vec<_>>();
        self.borrow().run_sql_blocking_read(async move {
            let mut torrents = std::collections::BTreeSet::new();
            let rows_per = weaver_server_db::persistence::sql_runtime::max_rows_for_engine(
                datastore.engine(),
                1,
            );
            for chunk in ids.chunks(rows_per) {
                let placeholders = vec!["{}"; chunk.len()].join(", ");
                let args = chunk.iter().copied().map(SqlArg::I64).collect::<Vec<_>>();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!("SELECT job_id FROM torrents WHERE job_id IN ({placeholders})"),
                    &args,
                )
                .await?;
                for row in rows {
                    torrents.insert(JobId(count(&row, TorrentColumn::JobId)?));
                }
            }
            Ok(torrents)
        })
    }

    // Which of `job_ids` have another torrent's files, where they are: one
    // statement per bind-sized chunk, each served by the table's key.
    fn torrents_in_place(
        &self,
        job_ids: &[JobId],
    ) -> Result<std::collections::BTreeSet<JobId>, StateError> {
        let datastore = self.borrow().datastore();
        let ids: Vec<i64> = job_ids.iter().map(|job_id| job_id.0 as i64).collect();
        self.borrow().run_sql_blocking_read(async move {
            let mut in_place = std::collections::BTreeSet::new();
            // One bind of each statement is the kind.
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1) - 1) {
                let mut args = vec![SqlArg::Text(LinkKind::InPlace.code().to_owned())];
                args.extend(chunk.iter().copied().map(SqlArg::I64));
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT job_id FROM torrent_cross_seeds \
                          WHERE link_kind = {{}} AND job_id IN ({})",
                        binds(chunk.len())
                    ),
                    &args,
                )
                .await?;
                for row in &rows {
                    in_place.insert(JobId(count(row, TorrentColumn::JobId)?));
                }
            }
            Ok(in_place)
        })
    }

    /// The torrents `filter` keeps, in the order they were added: the
    /// `limit` after the first `offset`, every one after it with no limit.
    /// Without named hashes the page is cut in the statement, each of whose
    /// arms walks an index in that order; named hashes are read in chunks
    /// that fit the engine's binds, a page of them at most as many torrents
    /// as named.
    fn torrent_list_ids(
        &self,
        filter: &TorrentListFilter,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<Vec<JobId>, StateError> {
        let datastore = self.borrow().datastore();
        let filter = filter.clone();
        self.borrow().run_sql_blocking_read(async move {
            let Some(hashes) = &filter.hashes else {
                let statements = list_statements(datastore.engine(), &filter, offset, limit);
                let one = statements.len() == 1;
                let mut kept: Vec<(i64, u64)> = Vec::new();
                for (sql, args) in statements {
                    let rows = SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await?;
                    for row in &rows {
                        kept.push((row.i64("added_at_ms")?, count(row, TorrentColumn::JobId)?));
                    }
                }
                if !one {
                    kept.sort_unstable();
                    let end = limit.map_or(kept.len(), |limit| offset.saturating_add(limit));
                    kept.truncate(end.min(kept.len()));
                    kept.drain(..offset.min(kept.len()));
                }
                return Ok(kept.into_iter().map(|(_, job_id)| JobId(job_id)).collect());
            };
            let mut kept = named_torrents(&datastore, &filter, hashes).await?;
            let end = limit.map_or(kept.len(), |limit| offset.saturating_add(limit));
            kept.truncate(end.min(kept.len()));
            kept.drain(..offset.min(kept.len()));
            Ok(kept)
        })
    }

    /// How many torrents `filter` keeps, counted in the statement.
    fn count_torrent_list(&self, filter: &TorrentListFilter) -> Result<usize, StateError> {
        let datastore = self.borrow().datastore();
        let filter = filter.clone();
        self.borrow().run_sql_blocking_read(async move {
            if let Some(hashes) = &filter.hashes {
                return Ok(named_torrents(&datastore, &filter, hashes).await?.len());
            }
            // The arms keep no torrent twice, so their counts add up.
            let mut kept = 0;
            for (sql, args) in count_statements(datastore.engine(), &filter) {
                let row = SqlRuntime::fetch_optional(datastore.read_exec(), &sql, &args).await?;
                kept += row
                    .map(|row| count(&row, TorrentColumn::Kept))
                    .transpose()?
                    .unwrap_or(0) as usize;
            }
            Ok(kept)
        })
    }

    // The jobs of the next stored torrents after `after`, none past
    // `through` nor left retiring by a removal, `limit` at most, each with
    // the bytes its stored metainfo takes: what a start reads before a
    // page, by the table's key, to bound the page by its bytes and not its
    // rows alone. No metainfo is read for it.
    fn torrent_page_sizes(
        &self,
        after: Option<JobId>,
        through: JobId,
        limit: usize,
    ) -> Result<Vec<(JobId, u64)>, StateError> {
        self.torrent_read();
        let args = [
            SqlArg::I64(after.map_or(-1, |job_id| job_id.0 as i64)),
            SqlArg::I64(through.0 as i64),
            SqlArg::I64(i64::try_from(limit).unwrap_or(i64::MAX)),
        ];
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                &format!(
                    "{METAINFO_SIZES} AND t.job_id > {{}} AND t.job_id <= {{}} \
                     ORDER BY t.job_id LIMIT {{}}"
                ),
                &args,
            )
            .await?;
            rows.iter().map(sized).collect()
        })
    }

    // `torrent_page_sizes` for the jobs named, by job id.
    fn torrent_sizes_of(&self, jobs: &[JobId]) -> Result<Vec<(JobId, u64)>, StateError> {
        self.torrent_read();
        let named: Vec<i64> = jobs.iter().map(|job_id| job_id.0 as i64).collect();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let mut sizes = Vec::with_capacity(named.len());
            for chunk in named.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "{METAINFO_SIZES} AND t.job_id IN ({}) ORDER BY t.job_id",
                        binds(chunk.len())
                    ),
                    &args,
                )
                .await?;
                for row in &rows {
                    sizes.push(sized(row)?);
                }
            }
            Ok(sizes)
        })
    }

    // The torrents of `jobs` as a start brings them back, never one a
    // removal left retiring, by job id. Each comes with its metainfo, its
    // files' levels, the pieces it checked in seed mode, its trackers, its
    // ledger, saved peers and kept pieces, the names its renamed files go
    // by, and, when its held paths are not its own, the files unpacking
    // placed, and, for a magnet with no metainfo, the web seeds it holds:
    // what a boot reads of a torrent, a set number of statements a page, one
    // more for the page's torrents whose held paths are not their own and one
    // for its magnets with no metainfo, each by its table's key. A row that
    // does not read fails the read; a metainfo that does not open, a level,
    // a seed-mode column, a tracker URL or a part of the ledger that does
    // not read is that torrent's alone.
    fn restored_torrents(&self, jobs: &[JobId]) -> Result<Vec<RestoredTorrent>, StateError> {
        self.torrent_read();
        let key = self.borrow().encryption_key().cloned();
        let datastore = self.borrow().datastore();
        let named: Vec<i64> = jobs.iter().map(|job_id| job_id.0 as i64).collect();
        #[cfg(any(test, feature = "test-support"))]
        let reads = self.torrent_read_counter().cloned();
        self.borrow().run_sql_blocking_read(async move {
            let select = format!(
                "SELECT {TORRENT_COLUMNS}, file_priorities, seed_verified, held_set \
                   FROM torrents WHERE retiring IS NULL"
            );
            let per = max_rows_for_engine(datastore.engine(), 1);
            let mut rows = Vec::new();
            for chunk in named.chunks(per) {
                let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
                rows.extend(
                    SqlRuntime::fetch_all(
                        datastore.read_exec(),
                        &format!(
                            "{select} AND job_id IN ({}) ORDER BY job_id",
                            binds(chunk.len())
                        ),
                        &args,
                    )
                    .await?,
                );
            }
            let mut restored = rows
                .into_iter()
                .map(|row| {
                    Ok(RestoredTorrent {
                        record: torrent_from_row(&row)?,
                        sealed: None,
                        levels: file_priorities_from_row(&row),
                        seed_verified: row.opt_bytes("seed_verified"),
                        held_set: row.bool("held_set")?,
                        unheld_outputs: Vec::new(),
                        trackers: Ok(Vec::new()),
                        counters: None,
                        renamed: crate::torrents::model::Renamed::new(),
                        pending_web_seeds: Ok(Vec::new()),
                        operator_web_seeds: Vec::new(),
                    })
                })
                .collect::<Result<Vec<_>, StateError>>()?;
            if restored.is_empty() {
                return Ok(restored);
            }
            let at: std::collections::HashMap<u64, usize> = restored
                .iter()
                .enumerate()
                .map(|(index, row)| (row.record.job_id.0, index))
                .collect();
            let jobs: Vec<i64> = restored
                .iter()
                .map(|row| row.record.job_id.0 as i64)
                .collect();
            for chunk in jobs.chunks(per) {
                let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
                let among = binds(chunk.len());
                #[cfg(any(test, feature = "test-support"))]
                if let Some(reads) = &reads {
                    reads.fetch_add(10, std::sync::atomic::Ordering::Relaxed);
                }
                // The attributes of the page, its rows and its file names in
                // one read each by key.
                for (job_id, list) in weaver_server_jobs::jobs::attribute_store::load_lists(
                    AttributeReader::Store(&datastore),
                    chunk,
                )
                .await?
                {
                    if let Some(&index) = at.get(&(job_id as u64)) {
                        restored[index].record.metadata = list.into();
                    }
                }
                // The stored metainfo is given up as it is opened: no page
                // holds its torrents' sealed and opened bytes both.
                for (job_id, stored) in metainfo_among(&datastore, &among, &args).await? {
                    if let Some(&index) = at.get(&job_id.0) {
                        let (metainfo, sealed) = opened_metainfo(key.as_ref(), stored);
                        restored[index].record.metainfo = metainfo;
                        restored[index].sealed = sealed;
                    }
                }
                operator_web_seeds_among(
                    &datastore,
                    &among,
                    &args,
                    key.as_ref(),
                    &at,
                    &mut restored,
                )
                .await?;
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT job_id, tier, url, named_by FROM torrent_trackers \
                          WHERE job_id IN ({among})"
                    ),
                    &args,
                )
                .await?;
                for row in &rows {
                    let Some(&index) = at.get(&count(row, TorrentColumn::JobId)?) else {
                        continue;
                    };
                    match (
                        &mut restored[index].trackers,
                        tracker_entry(row, key.as_ref())?,
                    ) {
                        (Ok(list), Ok(entry)) => list.push(entry),
                        (list @ Ok(_), Err(error)) => *list = Err(error),
                        (Err(_), _) => {}
                    }
                }
                for (job_id, row) in
                    crate::torrents::persistence::counters_among(&datastore, &among, &args).await?
                {
                    if let Some(&index) = at.get(&job_id.0) {
                        restored[index].counters = Some(row);
                    }
                }
                for (job_id, placed) in cross_seeds_among(&datastore, &among, &args).await? {
                    if let Some(&index) = at.get(&job_id.0) {
                        restored[index].record.cross_seed = Some(placed);
                    }
                }
                for (job_id, file, name) in names_among(&datastore, &among, &args).await? {
                    if let Some(&index) = at.get(&job_id.0) {
                        restored[index].renamed.insert(file, name);
                    }
                }
                // Each file's time as taken with the pieces, in one read of
                // the page by the table's key; a row that does not read is
                // that file's alone, judged by its size.
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT job_id, file, modified_ns FROM torrent_file_stamps \
                          WHERE job_id IN ({among})"
                    ),
                    &args,
                )
                .await?;
                for row in &rows {
                    let Some(&index) = at.get(&count(row, TorrentColumn::JobId)?) else {
                        continue;
                    };
                    let (Ok(file), Ok(time)) = (row.i64("file"), row.i64("modified_ns")) else {
                        continue;
                    };
                    if let (Ok(file), Some(counters)) =
                        (u32::try_from(file), restored[index].counters.as_mut())
                    {
                        counters.stamps.push((file, time));
                    }
                }
            }
            // What unpacking placed, read only for the torrents whose held
            // paths are not their own, to write them from.
            let unheld: Vec<i64> = restored
                .iter()
                .filter(|row| !row.held_set)
                .map(|row| row.record.job_id.0 as i64)
                .collect();
            for chunk in unheld.chunks(per) {
                let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
                #[cfg(any(test, feature = "test-support"))]
                if let Some(reads) = &reads {
                    reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                for (job_id, name) in outputs_among(&datastore, &binds(chunk.len()), &args).await? {
                    if let Some(&index) = at.get(&job_id.0) {
                        restored[index].unheld_outputs.push(name);
                    }
                }
            }
            // A magnet's web seeds before its metainfo, read only for the
            // torrents with no metainfo, none of which is sealed shut.
            let pending: Vec<i64> = restored
                .iter()
                .filter(|row| row.record.metainfo.is_none() && row.sealed.is_none())
                .map(|row| row.record.job_id.0 as i64)
                .collect();
            for chunk in pending.chunks(per) {
                let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
                #[cfg(any(test, feature = "test-support"))]
                if let Some(reads) = &reads {
                    reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                for (job_id, seed) in
                    pending_web_seeds_among(&datastore, &binds(chunk.len()), &args, key.as_ref())
                        .await?
                {
                    let Some(&index) = at.get(&job_id.0) else {
                        continue;
                    };
                    match (&mut restored[index].pending_web_seeds, seed) {
                        (Ok(list), Ok(seed)) => list.push(seed),
                        (list @ Ok(_), Err(error)) => *list = Err(error),
                        (Err(_), _) => {}
                    }
                }
            }
            for list in restored
                .iter_mut()
                .filter_map(|row| row.trackers.as_mut().ok())
            {
                list.sort_by(|a, b| (a.tier, &a.url).cmp(&(b.tier, &b.url)));
            }
            Ok(restored)
        })
    }

    // The last job a torrent row has: a start reads the torrents as far as
    // it, by the table's key. None with no torrent.
    fn last_torrent_job(&self) -> Result<Option<JobId>, StateError> {
        self.torrent_read();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT MAX(job_id) AS last FROM torrents",
                &[],
            )
            .await?;
            row.map(|row| row.opt_i64("last"))
                .transpose()?
                .flatten()
                .map(|last| {
                    u64::try_from(last)
                        .map(JobId)
                        .map_err(|_| corrupt(TorrentColumn::Job, last))
                })
                .transpose()
        })
    }
}

pub trait TorrentsQueries {
    #[cfg(any(test, feature = "test-support"))]
    fn get_torrent(&self, job_id: JobId) -> Result<Option<TorrentRecord>, StateError>;
    #[cfg(any(test, feature = "test-support"))]
    fn torrent_pending_web_seeds(&self, job_id: JobId) -> Result<Vec<PendingWebSeed>, StateError>;
    #[cfg(any(test, feature = "test-support"))]
    fn torrent_operator_web_seed_rows(&self, job_id: JobId) -> Result<u64, StateError>;
    fn torrent_metadata(&self, job_id: JobId) -> Result<Vec<(String, String)>, StateError>;
    fn torrent_job_by_infohash(&self, infohashes: &[Infohash])
    -> Result<Option<JobId>, StateError>;
    fn torrent_job_ids(&self) -> Result<Vec<JobId>, StateError>;
    #[cfg(any(test, feature = "test-support"))]
    fn list_torrents(&self) -> Result<Vec<TorrentRecord>, StateError>;
    fn torrent_file_priorities(&self, job_id: JobId) -> Result<Vec<FilePriority>, StateError>;
    fn list_torrent_trackers(&self, job_id: JobId) -> Result<Vec<TrackerEntry>, StateError>;
    fn list_tracker_hosts(&self) -> Result<Vec<String>, StateError>;
    fn get_torrent_counters(&self, job_id: JobId) -> Result<Option<TorrentCounters>, StateError>;
}

impl<T: TorrentDatabase> TorrentsQueries for T {
    // The torrent of `job_id` with its metainfo: its row, then its metainfo
    // by key.
    #[cfg(any(test, feature = "test-support"))]
    fn get_torrent(&self, job_id: JobId) -> Result<Option<TorrentRecord>, StateError> {
        let key = self.borrow().encryption_key().cloned();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let Some(row) = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &format!("SELECT {TORRENT_COLUMNS} FROM torrents WHERE job_id = {{}}"),
                &[SqlArg::I64(job_id.0 as i64)],
            )
            .await?
            else {
                return Ok(None);
            };
            let mut record = torrent_from_row(&row)?;
            record.metadata = weaver_server_jobs::jobs::attribute_store::load_one(
                AttributeReader::Store(&datastore),
                job_id.0 as i64,
            )
            .await?
            .list()
            .into();
            record.cross_seed =
                cross_seeds_among(&datastore, "{}", &[SqlArg::I64(job_id.0 as i64)])
                    .await?
                    .pop()
                    .map(|(_, placed)| placed);
            let stored = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT metainfo FROM torrent_metainfo WHERE job_id = {}",
                &[SqlArg::I64(job_id.0 as i64)],
            )
            .await?
            .map(|row| row.bytes("metainfo"))
            .transpose()?;
            Ok(Some(with_metainfo(record, stored, key.as_ref())))
        })
    }

    // The web seeds the magnet of `job_id` holds before its metainfo, in
    // their order: one read by key. A URL that does not open is an error.
    #[cfg(any(test, feature = "test-support"))]
    fn torrent_pending_web_seeds(&self, job_id: JobId) -> Result<Vec<PendingWebSeed>, StateError> {
        let key = self.borrow().encryption_key().cloned();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            pending_web_seeds_among(
                &datastore,
                "{}",
                &[SqlArg::I64(job_id.0 as i64)],
                key.as_ref(),
            )
            .await?
            .into_iter()
            .map(|(_, seed)| seed.map_err(|error| TorrentRowFault::WebSeedUnread(error).into()))
            .collect()
        })
    }

    // How many web seeds of the torrent of `job_id` are kept as the
    // operator's: one count by key.
    #[cfg(any(test, feature = "test-support"))]
    fn torrent_operator_web_seed_rows(&self, job_id: JobId) -> Result<u64, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT COUNT(*) AS n FROM torrent_operator_web_seeds WHERE job_id = {}",
                &[SqlArg::I64(job_id.0 as i64)],
            )
            .await?;
            row.map_or(Ok(0), |row| count(&row, TorrentColumn::RowCount))
        })
    }

    // The metadata the torrent of `job_id` was added with, and nothing else
    // of its row; none for no such torrent. One read of its rows by key.
    fn torrent_metadata(&self, job_id: JobId) -> Result<Vec<(String, String)>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            Ok(weaver_server_jobs::jobs::attribute_store::load_one(
                AttributeReader::Store(&datastore),
                job_id.0 as i64,
            )
            .await?
            .list())
        })
    }

    // The job of the torrent going by any of `infohashes`, read alone.
    fn torrent_job_by_infohash(
        &self,
        infohashes: &[Infohash],
    ) -> Result<Option<JobId>, StateError> {
        let datastore = self.borrow().datastore();
        let (filter, args) = infohash_filter(infohashes);
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &format!("SELECT job_id FROM torrents WHERE {filter}"),
                &args,
            )
            .await?
            .map(|row| Ok(JobId(count(&row, TorrentColumn::JobId)?)))
            .transpose()
        })
    }

    // The job of every torrent a start brings back, read alone: never one a
    // removal left retiring, which goes to history instead.
    fn torrent_job_ids(&self) -> Result<Vec<JobId>, StateError> {
        Ok(self.torrent_rows()?.0)
    }

    // Every torrent, in the order they were added, each with its metainfo
    // read by key in chunks.
    #[cfg(any(test, feature = "test-support"))]
    fn list_torrents(&self) -> Result<Vec<TorrentRecord>, StateError> {
        self.torrent_read();
        let key = self.borrow().encryption_key().cloned();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                &format!(
                    "SELECT {TORRENT_COLUMNS} FROM torrents WHERE retiring IS NULL \
                     ORDER BY added_at_ms, job_id"
                ),
                &[],
            )
            .await?;
            let records = rows
                .iter()
                .map(torrent_from_row)
                .collect::<Result<Vec<_>, _>>()?;
            let mut stored = std::collections::HashMap::new();
            for chunk in records.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let among = vec!["{}"; chunk.len()].join(", ");
                let args: Vec<SqlArg> = chunk
                    .iter()
                    .map(|record| SqlArg::I64(record.job_id.0 as i64))
                    .collect();
                stored.extend(metainfo_among(&datastore, &among, &args).await?);
            }
            let ids: Vec<i64> = records
                .iter()
                .map(|record| record.job_id.0 as i64)
                .collect();
            let mut lists = weaver_server_jobs::jobs::attribute_store::load_lists(
                AttributeReader::Store(&datastore),
                &ids,
            )
            .await?;
            Ok(records
                .into_iter()
                .map(|mut record| {
                    record.metadata = lists
                        .remove(&(record.job_id.0 as i64))
                        .unwrap_or_default()
                        .into();
                    let held = stored.remove(&record.job_id);
                    with_metainfo(record, held, key.as_ref())
                })
                .collect())
        })
    }

    // The operator's level for each file of a torrent, in the metainfo's
    // order, as far as one was stored; a file past them is normal.
    fn torrent_file_priorities(&self, job_id: JobId) -> Result<Vec<FilePriority>, StateError> {
        self.torrent_read();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT file_priorities FROM torrents WHERE job_id = {}",
                &[SqlArg::I64(job_id.0 as i64)],
            )
            .await?;
            row.as_ref()
                .map_or_else(|| Ok(Vec::new()), file_priorities_from_row)
        })
    }

    // Its URLs are sealed, so they are put in order once opened: by tier,
    // then URL. One that does not open fails the read.
    fn list_torrent_trackers(&self, job_id: JobId) -> Result<Vec<TrackerEntry>, StateError> {
        self.torrent_read();
        let key = self.borrow().encryption_key().cloned();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT tier, url, named_by FROM torrent_trackers WHERE job_id = {}",
                &[SqlArg::I64(job_id.0 as i64)],
            )
            .await?;
            let mut trackers = rows
                .iter()
                .map(|row| {
                    tracker_entry(row, key.as_ref())?.map_err(|error| {
                        StateError::from(TorrentRowFault::TrackerUnread { job_id, error })
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            trackers.sort_by(|a, b| (a.tier, &a.url).cmp(&(b.tier, &b.url)));
            Ok(trackers)
        })
    }

    // Every host a torrent has announced to, in order.
    fn list_tracker_hosts(&self) -> Result<Vec<String>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT host FROM tracker_hosts ORDER BY host",
                &[],
            )
            .await?;
            rows.iter().map(|row| row.text("host")).collect()
        })
    }

    fn get_torrent_counters(&self, job_id: JobId) -> Result<Option<TorrentCounters>, StateError> {
        self.torrent_read();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT uploaded_bytes, downloaded_bytes, active_duration_s,
                        last_seen_complete_ms, finished_duration_s, last_activity_ms,
                        consecutive_seeding_s, failed_bytes, redundant_bytes
                   FROM torrent_counters WHERE job_id = {}",
                &[SqlArg::I64(job_id.0 as i64)],
            )
            .await?
            .as_ref()
            .map(counters_from_row)
            .transpose()
        })
    }
}

// The bytes each stored torrent's metainfo takes, read from the value's
// length alone; none for a torrent with no metainfo.
pub const METAINFO_SIZES: &str = "SELECT t.job_id AS job_id, \
                                     CAST(COALESCE(length(m.metainfo), 0) AS BIGINT) AS bytes \
                                FROM torrents t LEFT JOIN torrent_metainfo m ON m.job_id = t.job_id \
                               WHERE t.retiring IS NULL";

fn sized(row: &SqlRow) -> Result<(JobId, u64), StateError> {
    Ok((
        JobId(count(row, TorrentColumn::JobId)?),
        count(row, TorrentColumn::Bytes)?,
    ))
}

// One torrent's rows as a boot reads them.
pub struct RestoredTorrent {
    pub record: TorrentRecord,
    // Why its stored metainfo did not decrypt, when it did not.
    pub sealed: Option<Unopened>,
    pub levels: Result<Vec<FilePriority>, StateError>,
    pub seed_verified: Result<Option<Vec<u8>>, StateError>,
    // Whether its held paths are its own; when not, what unpacking placed
    // beside its files, read only for it, to write them from, in the order
    // they are kept.
    pub held_set: bool,
    pub unheld_outputs: Vec<String>,
    // Its trackers, in the order [`Database::list_torrent_trackers`] gives,
    // or why one of its URLs did not decrypt.
    pub trackers: Result<Vec<TrackerEntry>, Unopened>,
    // Its ledger, saved peers and kept pieces; None with no row of them.
    pub counters: Option<crate::torrents::persistence::CountersRow>,
    // The names its renamed files go by, by file.
    pub renamed: crate::torrents::model::Renamed,
    // A magnet's web seeds before its metainfo, in the order they were
    // named, or why one of their URLs did not decrypt. Read only for a
    // torrent with no metainfo.
    pub pending_web_seeds: Result<Vec<PendingWebSeed>, Unopened>,
    // The web seeds of its metainfo's `url-list` the operator named, as
    // written there, in its order.
    pub operator_web_seeds: Vec<String>,
}
