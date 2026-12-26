// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Tags: free labels on a job, keyed by its id, the same for a Usenet job and
//! a torrent. A job keeps its tags into history. The operator's rules may
//! judge a job by its tags, and a torrent with a tag the operator left out of
//! cross-seeding is no source of one; nothing else in Weaver decides anything
//! by one.
//!
//! The rules follow qBittorrent's (`base/tag.cpp`, `base/tagset.h`):
//!
//! - A tag is trimmed of white space at both ends.
//! - An empty tag, or one with a comma in it, is not a tag. It is left out,
//!   never an error.
//! - Two tags are the same only when they match exactly: "TV" and "tv" are
//!   two tags.
//! - Tags are listed in natural order, case aside first, then by case.
//! - A list of tags is comma separated; empty parts are skipped.
//! - Putting a tag on a job makes the tag too. Deleting a tag takes it off
//!   every job.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use weaver_server_db::persistence::WriteLabel;

use tokio::sync::watch;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRuntime, SqlTx, max_rows_for_engine, max_rows_for_tx,
};
use weaver_server_db::persistence::store_fault::JobStoreFault;

/// A tag as given, trimmed; `None` when it is not a tag: empty, or with a
/// comma in it (qBittorrent `Tag::isValid`).
pub fn clean_tag(raw: &str) -> Option<String> {
    let tag = raw.trim();
    (!tag.is_empty() && !tag.contains(',')).then(|| tag.to_owned())
}

/// The tags a comma-separated list names, each trimmed, in the order given
/// and each once. Empty parts are skipped (qBittorrent splits with
/// `Qt::SkipEmptyParts`), and a part that is not a tag is left out.
pub fn split_tags(list: &str) -> Vec<String> {
    clean_tags(list.split(','))
}

/// The tags among `raw`, each trimmed, in the order given and each once.
pub fn clean_tags<'a>(raw: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let mut seen = HashSet::new();
    raw.into_iter()
        .filter_map(clean_tag)
        .filter(|tag| seen.insert(tag.clone()))
        .collect()
}

/// The order tags are listed in: natural order with case aside, then by
/// case, so "tag2" comes before "tag10" and "TV" before "tv" (qBittorrent
/// `TagLessThan`).
pub fn tag_order(left: &str, right: &str) -> Ordering {
    natural(left, right, true).then_with(|| natural(left, right, false))
}

/// `tags` sorted in [`tag_order`], each once.
pub fn sorted_tags(mut tags: Vec<String>) -> Vec<String> {
    tags.sort_by(|left, right| tag_order(left, right));
    tags.dedup();
    tags
}

// Two strings compared a character at a time, a run of digits against a
// run of digits by its value (qBittorrent `Utils::Compare::naturalCompare`).
// A string that runs out first is the smaller.
fn natural(left: &str, right: &str, fold_case: bool) -> Ordering {
    let left: Vec<char> = left.chars().collect();
    let right: Vec<char> = right.chars().collect();
    let fold = |ch: char| {
        if fold_case {
            ch.to_lowercase().next().unwrap_or(ch)
        } else {
            ch
        }
    };
    let (mut at_left, mut at_right) = (0, 0);
    loop {
        if at_left == left.len() || at_right == right.len() {
            return left.len().cmp(&right.len());
        }
        let (one, other) = (fold(left[at_left]), fold(right[at_right]));
        if one.is_ascii_digit() && other.is_ascii_digit() {
            let number = |chars: &[char], at: &mut usize| {
                let start = *at;
                while *at < chars.len() && chars[*at].is_ascii_digit() {
                    *at += 1;
                }
                chars[start..*at].to_vec()
            };
            let one = number(&left, &mut at_left);
            let other = number(&right, &mut at_right);
            // The longer run is the larger number; runs of one length
            // compare digit by digit.
            let order = one.len().cmp(&other.len()).then_with(|| one.cmp(&other));
            if order != Ordering::Equal {
                return order;
            }
        } else if one == other {
            at_left += 1;
            at_right += 1;
        } else {
            return one.cmp(&other);
        }
    }
}

/// Every tag made, with how many jobs carry it, queued or in history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TagCount {
    pub name: String,
    pub jobs: u64,
}

/// The tags as stored: every tag made, and each job's tags. Read whole
/// once, then kept in step by each change, which patches only the jobs and
/// tags it touched.
#[derive(Debug, Default, Clone)]
pub struct TagSnapshot {
    revision: u64,
    made: Vec<String>,
    by_job: HashMap<u64, Vec<String>>,
    // How many jobs carry each tag.
    carried: HashMap<String, u64>,
}

impl TagSnapshot {
    /// The revision of the tags this snapshot shows. It moves on every
    /// change to them.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// A job's tags, in [`tag_order`].
    pub fn of(&self, job_id: JobId) -> &[String] {
        self.by_job.get(&job_id.0).map_or(&[], Vec::as_slice)
    }

    /// Every tag made, in [`tag_order`].
    pub fn made(&self) -> &[String] {
        &self.made
    }

    /// Every tag made, with how many jobs carry it.
    pub fn counts(&self) -> Vec<TagCount> {
        self.made
            .iter()
            .map(|name| TagCount {
                name: name.clone(),
                jobs: self.carried.get(name).copied().unwrap_or(0),
            })
            .collect()
    }

    fn whole(revision: u64, made: Vec<String>, rows: Vec<(i64, String)>) -> Self {
        let mut by_job: HashMap<u64, Vec<String>> = HashMap::new();
        for (job_id, tag) in rows {
            by_job.entry(job_id as u64).or_default().push(tag);
        }
        let mut carried: HashMap<String, u64> = HashMap::new();
        for tags in by_job.values_mut() {
            *tags = sorted_tags(std::mem::take(tags));
            for tag in tags.iter() {
                *carried.entry(tag.clone()).or_default() += 1;
            }
        }
        Self {
            revision,
            made: sorted_tags(made),
            by_job,
            carried,
        }
    }

    // The tags as `patch` leaves them, touching only what it names.
    fn patch(&mut self, patch: Patch) {
        for tag in patch.made {
            if let Err(at) = self.made.binary_search_by(|made| tag_order(made, &tag)) {
                self.made.insert(at, tag);
            }
        }
        for tag in &patch.unmade {
            if let Ok(at) = self.made.binary_search_by(|made| tag_order(made, tag)) {
                self.made.remove(at);
            }
        }
        for (job_id, tags) in patch.jobs {
            for tag in self.by_job.remove(&job_id).unwrap_or_default() {
                if let Some(count) = self.carried.get_mut(&tag) {
                    *count -= 1;
                    if *count == 0 {
                        self.carried.remove(&tag);
                    }
                }
            }
            if !tags.is_empty() {
                for tag in &tags {
                    *self.carried.entry(tag.clone()).or_default() += 1;
                }
                self.by_job.insert(job_id, tags);
            }
        }
    }

    /// Whether a job passes a tag filter: it carries `tag`, or, for the
    /// empty tag, carries none (qBittorrent `TorrentFilter::matchTag`).
    pub fn passes(&self, job_id: JobId, tag: &str) -> bool {
        let tags = self.of(job_id);
        let tag = tag.trim();
        if tag.is_empty() {
            return tags.is_empty();
        }
        tags.iter().any(|carried| carried == tag)
    }
}

// What one change did to the tags, for the snapshot in memory: the tags it
// made and deleted, and the tags each job it touched carries now, none
// when empty.
#[derive(Default)]
struct Patch {
    made: Vec<String>,
    unmade: Vec<String>,
    jobs: Vec<(u64, Vec<String>)>,
}

// What the database keeps of the tags in memory: the last snapshot read,
// patched by every change, and the revision of the changes. Changes to the
// tags are made one at a time under the writer lock, so each patch lands in
// the order its change was written.
pub struct TagCache {
    state: Mutex<CacheState>,
    writer: Mutex<()>,
    changes: watch::Sender<u64>,
}

#[derive(Default)]
struct CacheState {
    snapshot: Option<Arc<TagSnapshot>>,
    // Moves on every change. A snapshot read across a change is not kept.
    generation: u64,
}

impl Default for TagCache {
    fn default() -> Self {
        Self {
            state: Mutex::new(CacheState::default()),
            writer: Mutex::new(()),
            changes: watch::channel(0).0,
        }
    }
}

impl TagCache {
    fn lock(&self) -> std::sync::MutexGuard<'_, CacheState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Held across a write to the tag tables and the patch that follows
    /// it, so patches land in the order the writes did.
    pub fn lock_writer(&self) -> std::sync::MutexGuard<'_, ()> {
        self.writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn cached(&self) -> bool {
        self.lock().snapshot.is_some()
    }

    // Drops the snapshot and tells every watcher the tags changed.
    pub fn changed(&self) {
        self.patched(None);
    }

    /// The jobs `job_ids` names are gone with every tag they carried: the
    /// snapshot forgets them, and every watcher is told the tags changed.
    /// Called under [`TagCache::lock_writer`], after the delete committed.
    pub fn jobs_deleted(&self, job_ids: &[u64]) {
        self.patched(Some(Patch {
            jobs: job_ids.iter().map(|&job_id| (job_id, Vec::new())).collect(),
            ..Patch::default()
        }));
    }

    // The snapshot patched, or dropped when there is no patch for it, and
    // every watcher told the tags changed. A snapshot a reader still holds
    // is copied first; the reader keeps the one it read.
    fn patched(&self, patch: Option<Patch>) {
        let generation = {
            let mut state = self.lock();
            state.generation += 1;
            let generation = state.generation;
            match (state.snapshot.as_mut(), patch) {
                (Some(snapshot), Some(patch)) => {
                    let snapshot = Arc::make_mut(snapshot);
                    snapshot.patch(patch);
                    snapshot.revision = generation;
                }
                _ => state.snapshot = None,
            }
            generation
        };
        self.changes.send_replace(generation);
    }
}

// One statement's worth of ids at a time, each as a bind.
fn id_args(ids: &[i64]) -> (String, Vec<SqlArg>) {
    (
        vec!["{}"; ids.len()].join(", "),
        ids.iter().copied().map(SqlArg::I64).collect(),
    )
}

fn stored_ids(job_ids: &[JobId]) -> Result<Vec<i64>, StateError> {
    let mut ids = job_ids
        .iter()
        .map(|job_id| i64::try_from(job_id.0).map_err(|_| JobStoreFault::IdTooLarge))
        .collect::<Result<Vec<_>, _>>()?;
    ids.sort_unstable();
    ids.dedup();
    Ok(ids)
}

// The ids among `ids` of a job Weaver has: queued, a torrent, in history,
// or an upload job.
async fn known_jobs_tx(tx: &mut SqlTx<'_>, ids: &[i64]) -> Result<Vec<i64>, StateError> {
    let mut known = BTreeSet::new();
    for chunk in ids.chunks(max_rows_for_tx(tx, 4)) {
        let (placeholders, args) = id_args(chunk);
        let sql = format!(
            "SELECT job_id FROM active_jobs WHERE job_id IN ({placeholders})
             UNION SELECT job_id FROM torrents WHERE job_id IN ({placeholders})
             UNION SELECT job_id FROM job_history WHERE job_id IN ({placeholders})
             UNION SELECT id AS job_id FROM upload_jobs WHERE id IN ({placeholders})"
        );
        let args: Vec<SqlArg> = args.iter().cloned().cycle().take(args.len() * 4).collect();
        for row in tx.fetch_all(&sql, &args).await? {
            known.insert(row.i64("job_id")?);
        }
    }
    Ok(known.into_iter().collect())
}

// One statement's worth of tags at a time, each as a bind.
fn tag_args(tags: &[String]) -> (String, Vec<SqlArg>) {
    (
        vec!["{}"; tags.len()].join(", "),
        tags.iter().cloned().map(SqlArg::Text).collect(),
    )
}

async fn make_tags_tx(tx: &mut SqlTx<'_>, tags: &[String]) -> Result<(), StateError> {
    for chunk in tags.chunks(max_rows_for_tx(tx, 1)) {
        let rows = vec!["({})"; chunk.len()].join(", ");
        let (_, args) = tag_args(chunk);
        tx.execute(
            &format!("INSERT INTO tags (name) VALUES {rows} ON CONFLICT(name) DO NOTHING"),
            &args,
        )
        .await?;
    }
    Ok(())
}

async fn put_tags_tx(tx: &mut SqlTx<'_>, ids: &[i64], tags: &[String]) -> Result<(), StateError> {
    // A tag is made as a job takes it: put on no job, it is not made
    // (qBittorrent `TorrentImpl::addTag`).
    if ids.is_empty() {
        return Ok(());
    }
    make_tags_tx(tx, tags).await?;
    let pairs: Vec<(i64, &str)> = ids
        .iter()
        .flat_map(|&id| tags.iter().map(move |tag| (id, tag.as_str())))
        .collect();
    put_pairs_tx(tx, &pairs).await
}

// One statement's worth of jobs and tags at a time, two binds each.
fn pair_args(pairs: &[(i64, &str)]) -> Vec<SqlArg> {
    pairs
        .iter()
        .flat_map(|(id, tag)| [SqlArg::I64(*id), SqlArg::Text((*tag).to_owned())])
        .collect()
}

// Puts each tag, already made, on its job.
async fn put_pairs_tx(tx: &mut SqlTx<'_>, pairs: &[(i64, &str)]) -> Result<(), StateError> {
    for chunk in pairs.chunks(max_rows_for_tx(tx, 2)) {
        let rows = vec!["({}, {})"; chunk.len()].join(", ");
        tx.execute(
            &format!(
                "INSERT INTO job_tags (job_id, tag) VALUES {rows}
                 ON CONFLICT(job_id, tag) DO NOTHING"
            ),
            &pair_args(chunk),
        )
        .await?;
    }
    Ok(())
}

// Takes each tag off its job.
async fn take_pairs_tx(tx: &mut SqlTx<'_>, pairs: &[(i64, &str)]) -> Result<(), StateError> {
    let row = match tx {
        SqlTx::Sqlite(_) => "({}, {})",
        SqlTx::Postgres(_) => "(CAST({} AS BIGINT), CAST({} AS TEXT))",
    };
    for chunk in pairs.chunks(max_rows_for_tx(tx, 2)) {
        let rows = vec![row; chunk.len()].join(", ");
        tx.execute(
            &format!("DELETE FROM job_tags WHERE (job_id, tag) IN (VALUES {rows})"),
            &pair_args(chunk),
        )
        .await?;
    }
    Ok(())
}

// Takes `tags` off each job, or every tag when `tags` is `None`.
async fn take_tags_tx(
    tx: &mut SqlTx<'_>,
    ids: &[i64],
    tags: Option<&[String]>,
) -> Result<(), StateError> {
    let Some(tags) = tags else {
        for chunk in ids.chunks(max_rows_for_tx(tx, 1)) {
            let (placeholders, args) = id_args(chunk);
            tx.execute(
                &format!("DELETE FROM job_tags WHERE job_id IN ({placeholders})"),
                &args,
            )
            .await?;
        }
        return Ok(());
    };
    // The ids and the tags of one statement share its binds.
    let binds = max_rows_for_tx(tx, 1);
    for tag_chunk in tags.chunks((binds / 2).max(1)) {
        let (tag_placeholders, tag_binds) = tag_args(tag_chunk);
        for chunk in ids.chunks((binds - tag_chunk.len()).max(1)) {
            let (placeholders, mut args) = id_args(chunk);
            args.extend(tag_binds.iter().cloned());
            tx.execute(
                &format!(
                    "DELETE FROM job_tags WHERE job_id IN ({placeholders}) \
                     AND tag IN ({tag_placeholders})"
                ),
                &args,
            )
            .await?;
        }
    }
    Ok(())
}

// One change to the tags, with its tags already cleaned.
#[derive(Clone)]
enum Change {
    // Make these tags.
    Make(Vec<String>),
    // Delete these tags, taking them off every job.
    Delete(Vec<String>),
    // Put these tags on each job Weaver has, making them.
    Add(Vec<String>),
    // Put these tags on each job named, Weaver has it yet or not.
    Put(Vec<String>),
    // Take these tags off each job.
    Remove(Vec<String>),
    // Take every tag off each job.
    Clear,
    // Give each job Weaver has exactly these tags.
    Set(Vec<String>),
    // Put each tag on those of its own jobs Weaver has, making it.
    AddEach(Vec<(String, Vec<i64>)>),
    // Take each tag off its own jobs.
    RemoveEach(Vec<(String, Vec<i64>)>),
}

impl Change {
    // Makes the change, and, when `patching`, what it did for the snapshot
    // in memory: the jobs it touched are read back by id, never every job.
    async fn apply(
        &self,
        tx: &mut SqlTx<'_>,
        ids: Vec<i64>,
        patching: bool,
    ) -> Result<Option<Patch>, StateError> {
        let (touched, made, unmade) = self.write(tx, ids, patching).await?;
        if !patching {
            return Ok(None);
        }
        Ok(Some(Patch {
            made,
            unmade,
            jobs: tags_of_jobs_tx(tx, &touched).await?,
        }))
    }

    // Makes the change: the ids of the jobs it touched, the tags it made
    // and the tags it deleted. The jobs a delete touched are read only
    // when `patching`.
    async fn write(
        &self,
        tx: &mut SqlTx<'_>,
        ids: Vec<i64>,
        patching: bool,
    ) -> Result<(Vec<i64>, Vec<String>, Vec<String>), StateError> {
        match self {
            Self::Make(tags) => {
                make_tags_tx(tx, tags).await?;
                Ok((Vec::new(), tags.clone(), Vec::new()))
            }
            Self::Delete(tags) => {
                let touched = if patching {
                    jobs_carrying_tx(tx, tags).await?
                } else {
                    Vec::new()
                };
                for chunk in tags.chunks(max_rows_for_tx(tx, 1)) {
                    let (placeholders, args) = tag_args(chunk);
                    tx.execute(
                        &format!("DELETE FROM job_tags WHERE tag IN ({placeholders})"),
                        &args,
                    )
                    .await?;
                    tx.execute(
                        &format!("DELETE FROM tags WHERE name IN ({placeholders})"),
                        &args,
                    )
                    .await?;
                }
                Ok((touched, Vec::new(), tags.clone()))
            }
            Self::Add(tags) | Self::Put(tags) => {
                let ids = if matches!(self, Self::Add(_)) {
                    known_jobs_tx(tx, &ids).await?
                } else {
                    ids
                };
                put_tags_tx(tx, &ids, tags).await?;
                // A tag is made only as a job takes it.
                let made = if ids.is_empty() {
                    Vec::new()
                } else {
                    tags.clone()
                };
                Ok((ids, made, Vec::new()))
            }
            Self::Remove(tags) => {
                take_tags_tx(tx, &ids, Some(tags)).await?;
                Ok((ids, Vec::new(), Vec::new()))
            }
            Self::Clear => {
                take_tags_tx(tx, &ids, None).await?;
                Ok((ids, Vec::new(), Vec::new()))
            }
            Self::Set(tags) => {
                let ids = known_jobs_tx(tx, &ids).await?;
                take_tags_tx(tx, &ids, None).await?;
                put_tags_tx(tx, &ids, tags).await?;
                let made = if ids.is_empty() {
                    Vec::new()
                } else {
                    tags.clone()
                };
                Ok((ids, made, Vec::new()))
            }
            Self::AddEach(groups) => {
                let ids = known_jobs_tx(tx, &ids).await?;
                let mut pairs = pairs_of(groups);
                pairs.retain(|(id, _)| ids.binary_search(id).is_ok());
                let made: BTreeSet<&str> = pairs.iter().map(|(_, tag)| *tag).collect();
                let made: Vec<String> = made.into_iter().map(str::to_owned).collect();
                make_tags_tx(tx, &made).await?;
                put_pairs_tx(tx, &pairs).await?;
                Ok((ids, made, Vec::new()))
            }
            Self::RemoveEach(groups) => {
                take_pairs_tx(tx, &pairs_of(groups)).await?;
                Ok((ids, Vec::new(), Vec::new()))
            }
        }
    }
}

// Each job and tag of `groups` once.
fn pairs_of(groups: &[(String, Vec<i64>)]) -> Vec<(i64, &str)> {
    let pairs: BTreeSet<(i64, &str)> = groups
        .iter()
        .flat_map(|(tag, ids)| ids.iter().map(move |&id| (id, tag.as_str())))
        .collect();
    pairs.into_iter().collect()
}

// The ids of the jobs that carry any of `tags`, through the tag index.
async fn jobs_carrying_tx(tx: &mut SqlTx<'_>, tags: &[String]) -> Result<Vec<i64>, StateError> {
    let mut jobs = BTreeSet::new();
    for chunk in tags.chunks(max_rows_for_tx(tx, 1)) {
        let (placeholders, args) = tag_args(chunk);
        for row in tx
            .fetch_all(
                &format!("SELECT DISTINCT job_id FROM job_tags WHERE tag IN ({placeholders})"),
                &args,
            )
            .await?
        {
            jobs.insert(row.i64("job_id")?);
        }
    }
    Ok(jobs.into_iter().collect())
}

// The tags each job of `ids` carries, in [`tag_order`], read by the
// table's key; a job with none carries an empty list.
async fn tags_of_jobs_tx(
    tx: &mut SqlTx<'_>,
    ids: &[i64],
) -> Result<Vec<(u64, Vec<String>)>, StateError> {
    let mut by_job: HashMap<i64, Vec<String>> = ids.iter().map(|&id| (id, Vec::new())).collect();
    for chunk in ids.chunks(max_rows_for_tx(tx, 1)) {
        let (placeholders, args) = id_args(chunk);
        for row in tx
            .fetch_all(
                &format!("SELECT job_id, tag FROM job_tags WHERE job_id IN ({placeholders})"),
                &args,
            )
            .await?
        {
            by_job
                .entry(row.i64("job_id")?)
                .or_default()
                .push(row.text("tag")?);
        }
    }
    Ok(by_job
        .into_iter()
        .map(|(id, tags)| (id as u64, sorted_tags(tags)))
        .collect())
}

// `tags`, cleaned, go on each job `job_ids` names, made as they do, in the
// caller's transaction: for a job written in that same transaction. The
// caller tells the tag cache once it commits.
pub async fn put_job_tags_tx(
    tx: &mut SqlTx<'_>,
    job_ids: &[i64],
    tags: &[String],
) -> Result<(), StateError> {
    let tags = clean_tags(tags.iter().map(String::as_str));
    put_tags_tx(tx, job_ids, &tags).await
}

// Every tag row of the jobs `job_ids` names goes, with their history.
pub async fn delete_job_tags_tx(tx: &mut SqlTx<'_>, job_ids: &[i64]) -> Result<(), StateError> {
    take_tags_tx(tx, job_ids, None).await
}

/// A database handle with the shared tag cache for its instance.
pub trait TagStore: std::ops::Deref<Target = Database> {
    fn tag_cache(&self) -> &TagCache;
}

pub trait TagsQueries {
    fn tag_snapshot(&self) -> Result<Arc<TagSnapshot>, StateError>;
    fn cached_tag_snapshot(&self) -> Option<Arc<TagSnapshot>>;
    fn tag_revision(&self) -> u64;
    fn subscribe_tag_changes(&self) -> watch::Receiver<u64>;
    fn job_tags(&self, job_id: JobId) -> Result<Vec<String>, StateError>;
    fn tags_of_jobs(&self, job_ids: &[JobId]) -> Result<HashMap<u64, Vec<String>>, StateError>;
    fn made_tags(&self) -> Result<Vec<String>, StateError>;
    fn create_tags<'a>(&self, tags: impl IntoIterator<Item = &'a str>) -> Result<(), StateError>;
    fn delete_tags<'a>(&self, tags: impl IntoIterator<Item = &'a str>) -> Result<(), StateError>;
    fn add_job_tags<'a>(
        &self,
        job_ids: &[JobId],
        tags: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), StateError>;
    fn remove_job_tags<'a>(
        &self,
        job_ids: &[JobId],
        tags: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), StateError>;
    fn add_job_tag_groups(&self, groups: &[(String, Vec<JobId>)]) -> Result<(), StateError>;
    fn remove_job_tag_groups(&self, groups: &[(String, Vec<JobId>)]) -> Result<(), StateError>;
    fn set_job_tags<'a>(
        &self,
        job_ids: &[JobId],
        tags: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), StateError>;
    fn tag_new_job<'a>(
        &self,
        job_id: JobId,
        tags: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), StateError>;
    fn untag_job(&self, job_id: JobId) -> Result<(), StateError>;
    fn tag_counts(&self) -> Result<Vec<TagCount>, StateError>;
}

impl<T: TagStore> TagsQueries for T {
    /// Every tag and each job's tags. Read from the database once, then from
    /// memory, kept in step by each change.
    fn tag_snapshot(&self) -> Result<Arc<TagSnapshot>, StateError> {
        let generation = {
            let state = self.tag_cache().lock();
            if let Some(snapshot) = &state.snapshot {
                return Ok(snapshot.clone());
            }
            state.generation
        };
        let datastore = self.datastore();
        let (made, rows) = self.run_sql_blocking_read(async move {
            let made = SqlRuntime::fetch_all(datastore.read_exec(), "SELECT name FROM tags", &[])
                .await?
                .iter()
                .map(|row| row.text("name"))
                .collect::<Result<Vec<_>, _>>()?;
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT job_id, tag FROM job_tags",
                &[],
            )
            .await?
            .iter()
            .map(|row| Ok((row.i64("job_id")?, row.text("tag")?)))
            .collect::<Result<Vec<_>, StateError>>()?;
            Ok((made, rows))
        })?;
        let snapshot = Arc::new(TagSnapshot::whole(generation, made, rows));
        let mut state = self.tag_cache().lock();
        if state.generation == generation {
            state.snapshot = Some(snapshot.clone());
        }
        Ok(snapshot)
    }

    /// The tags as last read and kept in step since: read from memory
    /// alone, never from the database.
    fn cached_tag_snapshot(&self) -> Option<Arc<TagSnapshot>> {
        self.tag_cache().lock().snapshot.clone()
    }

    /// The revision of the tags: it moves on every change to them.
    fn tag_revision(&self) -> u64 {
        *self.tag_cache().changes.borrow()
    }

    /// Wakes on every change to the tags.
    fn subscribe_tag_changes(&self) -> watch::Receiver<u64> {
        self.tag_cache().changes.subscribe()
    }

    /// One job's tags, in [`tag_order`]: what a script for the job is told.
    /// From the tags in memory when nothing changed them since, else read
    /// by the job's id on the table's key, never every job's.
    fn job_tags(&self, job_id: JobId) -> Result<Vec<String>, StateError> {
        if let Some(snapshot) = self.cached_tag_snapshot() {
            return Ok(snapshot.of(job_id).to_vec());
        }
        let Ok(id) = i64::try_from(job_id.0) else {
            return Ok(Vec::new());
        };
        let datastore = self.datastore();
        let tags = self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT tag FROM job_tags WHERE job_id = {}",
                &[SqlArg::I64(id)],
            )
            .await?
            .iter()
            .map(|row| row.text("tag"))
            .collect::<Result<Vec<_>, _>>()
        })?;
        Ok(sorted_tags(tags))
    }

    /// The tags of each job `job_ids` names, in [`tag_order`]; a job with
    /// none is left out. From the tags in memory when nothing changed them
    /// since, else read by the jobs' ids on the table's key, one statement
    /// per bind limit, never every job's.
    fn tags_of_jobs(&self, job_ids: &[JobId]) -> Result<HashMap<u64, Vec<String>>, StateError> {
        if let Some(snapshot) = self.cached_tag_snapshot() {
            return Ok(job_ids
                .iter()
                .filter_map(|&id| {
                    let tags = snapshot.of(id);
                    (!tags.is_empty()).then(|| (id.0, tags.to_vec()))
                })
                .collect());
        }
        let ids: Vec<i64> = job_ids
            .iter()
            .filter_map(|id| i64::try_from(id.0).ok())
            .collect();
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let datastore = self.datastore();
        let rows = self.run_sql_blocking_read(async move {
            let mut rows = Vec::new();
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let (placeholders, args) = id_args(chunk);
                for row in SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!("SELECT job_id, tag FROM job_tags WHERE job_id IN ({placeholders})"),
                    &args,
                )
                .await?
                {
                    rows.push((row.i64("job_id")?, row.text("tag")?));
                }
            }
            Ok(rows)
        })?;
        let mut by_job: HashMap<u64, Vec<String>> = HashMap::new();
        for (id, tag) in rows {
            by_job.entry(id as u64).or_default().push(tag);
        }
        Ok(by_job
            .into_iter()
            .map(|(id, tags)| (id, sorted_tags(tags)))
            .collect())
    }

    /// Every tag made, in [`tag_order`]. From the tags in memory when
    /// nothing changed them since, else read from the made tags alone.
    fn made_tags(&self) -> Result<Vec<String>, StateError> {
        if let Some(snapshot) = self.cached_tag_snapshot() {
            return Ok(snapshot.made().to_vec());
        }
        let datastore = self.datastore();
        let made = self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), "SELECT name FROM tags", &[])
                .await?
                .iter()
                .map(|row| row.text("name"))
                .collect::<Result<Vec<_>, _>>()
        })?;
        Ok(sorted_tags(made))
    }

    /// Makes each tag in `tags` that is a tag (qBittorrent `createTags`).
    fn create_tags<'a>(&self, tags: impl IntoIterator<Item = &'a str>) -> Result<(), StateError> {
        let tags = clean_tags(tags);
        if tags.is_empty() {
            return Ok(());
        }
        self.change_tags(WriteLabel::CreateTags, &[], Change::Make(tags))
    }

    /// Deletes each tag in `tags`, taking it off every job that carries it
    /// (qBittorrent `deleteTags`).
    fn delete_tags<'a>(&self, tags: impl IntoIterator<Item = &'a str>) -> Result<(), StateError> {
        let tags = clean_tags(tags);
        if tags.is_empty() {
            return Ok(());
        }
        self.change_tags(WriteLabel::DeleteTags, &[], Change::Delete(tags))
    }

    /// Puts `tags` on each job Weaver has among `job_ids`, making any tag
    /// not made yet (qBittorrent `addTags`). An id of no job is passed over.
    fn add_job_tags<'a>(
        &self,
        job_ids: &[JobId],
        tags: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), StateError> {
        let tags = clean_tags(tags);
        if tags.is_empty() || job_ids.is_empty() {
            return Ok(());
        }
        self.change_tags(WriteLabel::AddJobTags, job_ids, Change::Add(tags))
    }

    /// Takes `tags` off each job among `job_ids`; with no tag given, takes
    /// every tag off them (qBittorrent `removeTags`). The tags stay made.
    fn remove_job_tags<'a>(
        &self,
        job_ids: &[JobId],
        tags: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), StateError> {
        let tags = clean_tags(tags);
        if job_ids.is_empty() {
            return Ok(());
        }
        let change = if tags.is_empty() {
            Change::Clear
        } else {
            Change::Remove(tags)
        };
        self.change_tags(WriteLabel::RemoveJobTags, job_ids, change)
    }

    /// Puts each group's tag on its jobs, as [`TagsQueries::add_job_tags`]
    /// does, all in one write.
    fn add_job_tag_groups(&self, groups: &[(String, Vec<JobId>)]) -> Result<(), StateError> {
        self.change_groups(WriteLabel::AddJobTags, groups, Change::AddEach)
    }

    /// Takes each group's tag off its jobs, all in one write. One whose tag
    /// is none takes nothing off.
    fn remove_job_tag_groups(&self, groups: &[(String, Vec<JobId>)]) -> Result<(), StateError> {
        self.change_groups(WriteLabel::RemoveJobTags, groups, Change::RemoveEach)
    }

    /// Gives each job Weaver has among `job_ids` exactly `tags`: the tags it
    /// carries and `tags` does not name come off, the rest go on, making any
    /// not made yet (qBittorrent `setTags`).
    fn set_job_tags<'a>(
        &self,
        job_ids: &[JobId],
        tags: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), StateError> {
        let tags = clean_tags(tags);
        if job_ids.is_empty() {
            return Ok(());
        }
        self.change_tags(WriteLabel::SetJobTags, job_ids, Change::Set(tags))
    }

    /// Puts the tags a job is submitted with on it as it is added, before
    /// it is in the queue's tables.
    fn tag_new_job<'a>(
        &self,
        job_id: JobId,
        tags: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), StateError> {
        let tags = clean_tags(tags);
        if tags.is_empty() {
            return Ok(());
        }
        self.change_tags(WriteLabel::TagNewJob, &[job_id], Change::Put(tags))
    }

    /// Takes every tag off a job that was never added after all.
    fn untag_job(&self, job_id: JobId) -> Result<(), StateError> {
        self.change_tags(WriteLabel::UntagJob, &[job_id], Change::Clear)
    }

    /// Every tag made, with how many jobs carry it, in [`tag_order`]. From
    /// the tags in memory when nothing changed them since, else counted in
    /// the database, a row per tag, never a row per job.
    fn tag_counts(&self) -> Result<Vec<TagCount>, StateError> {
        if let Some(snapshot) = self.cached_tag_snapshot() {
            return Ok(snapshot.counts());
        }
        let datastore = self.datastore();
        let (made, counts) = self.run_sql_blocking_read(async move {
            let made = SqlRuntime::fetch_all(datastore.read_exec(), "SELECT name FROM tags", &[])
                .await?
                .iter()
                .map(|row| row.text("name"))
                .collect::<Result<Vec<_>, _>>()?;
            let counts = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT tag, COUNT(*) AS jobs FROM job_tags GROUP BY tag",
                &[],
            )
            .await?
            .iter()
            .map(|row| Ok((row.text("tag")?, row.i64("jobs")?)))
            .collect::<Result<HashMap<String, i64>, StateError>>()?;
            Ok((made, counts))
        })?;
        Ok(sorted_tags(made)
            .into_iter()
            .map(|name| TagCount {
                jobs: counts
                    .get(&name)
                    .map_or(0, |jobs| u64::try_from(*jobs).unwrap_or(0)),
                name,
            })
            .collect())
    }
}

trait TagsLocalQueries {
    fn change_tags(
        &self,
        label: WriteLabel,
        job_ids: &[JobId],
        change: Change,
    ) -> Result<(), StateError>;
    fn change_groups(
        &self,
        label: WriteLabel,
        groups: &[(String, Vec<JobId>)],
        change: fn(Vec<(String, Vec<i64>)>) -> Change,
    ) -> Result<(), StateError>;
}

impl<T: TagStore> TagsLocalQueries for T {
    // Makes one change to the tags in one transaction, patches the tags in
    // memory with what it touched, then tells every watcher the tags
    // changed. A change that failed drops them.
    fn change_tags(
        &self,
        label: WriteLabel,
        job_ids: &[JobId],
        change: Change,
    ) -> Result<(), StateError> {
        let ids = stored_ids(job_ids)?;
        let _writer = self.tag_cache().lock_writer();
        let patching = self.tag_cache().cached();
        let datastore = self.datastore();
        let result = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, label, |tx| {
                let ids = ids.clone();
                let change = change.clone();
                Box::pin(async move { change.apply(tx, ids, patching).await })
            })
            .await
        });
        match result {
            Ok(patch) => {
                self.tag_cache().patched(patch);
                Ok(())
            }
            Err(error) => {
                self.tag_cache().changed();
                Err(error)
            }
        }
    }

    // One change of every group that has a tag and a job; with none, nothing
    // is written.
    fn change_groups(
        &self,
        label: WriteLabel,
        groups: &[(String, Vec<JobId>)],
        change: fn(Vec<(String, Vec<i64>)>) -> Change,
    ) -> Result<(), StateError> {
        let mut kept = Vec::with_capacity(groups.len());
        let mut jobs = Vec::new();
        for (tag, job_ids) in groups {
            if let Some(tag) = clean_tag(tag)
                && !job_ids.is_empty()
            {
                kept.push((tag, stored_ids(job_ids)?));
                jobs.extend_from_slice(job_ids);
            }
        }
        if kept.is_empty() {
            return Ok(());
        }
        // A job named by several groups is looked up and read back once.
        jobs.sort_unstable_by_key(|job| job.0);
        jobs.dedup();
        self.change_tags(label, &jobs, change(kept))
    }
}
