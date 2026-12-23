// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A torrent another client had, brought over with its files where they are.
// It is added stopped: nothing of it is announced or fetched, and its files
// are only read, until it is started. What it sent and fetched there is in
// its totals here and never in an announce. The one change on disk is to the
// names that client gave unfinished and unwanted files, which are taken off.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use weaver_server_torrent_store::torrents::metainfo::tracker;
use weaver_torrent::FilePriority;
use weaver_torrent::core::hash_id::InfoHashes;
use weaver_torrent::core::{Id20, Id32};

use super::intake::{
    AddError, Begins, NotInserted, Origin, Parsed, link_web_seeds, parse_off, session_seeds,
    with_web_seeds,
};
use super::live::Live;
use super::retire::{held_at, held_tops};
use super::{KeptRoots, TorrentService, give_back};
use crate::jobs::JobId;
use crate::persistence::Database;
use crate::settings::{Seeding, SeedingAction, SeedingPolicy};
use crate::torrents::admission::Refusal;
use crate::torrents::files::{Files, valid_name};
use crate::torrents::layout::PieceLayout;
use crate::torrents::metrics::TorrentEvent;
use crate::torrents::model::Renamed;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::protected::Protected;
use crate::torrents::queries::TorrentsInternalQueries;
use crate::torrents::rename::RenameCode;
use crate::torrents::shared::{Shared, shared_paths};
use crate::torrents::{
    ContentLayout, KeptIntent, TorrentCounters, TorrentIntent, TorrentRecord, TorrentSource,
    TrackerEntry, status,
};

/// A torrent to bring over. Its trackers and web seeds may carry a passkey,
/// so it has no `Debug`.
#[derive(Clone)]
pub struct ImportAdd {
    pub content: ImportContent,
    /// The folder the names of its files are under. None when it is not
    /// known where that is here.
    pub files_dir: Option<PathBuf>,
    /// The name it was given, when it was.
    pub name: Option<String>,
    pub category_id: Option<u32>,
    pub tags: Vec<String>,
    /// Its tiers, in order.
    pub trackers: Vec<Vec<String>>,
    pub web_seeds: Vec<String>,
    pub seeding: SeedingPolicy,
    /// Bytes per second.
    pub upload_limit: Option<u64>,
    /// Bytes per second.
    pub download_limit: Option<u64>,
    pub sequential: bool,
    pub first_last_piece_first: bool,
    pub super_seeding: bool,
    /// Kept for when it is started: it is added stopped all the same.
    pub forced: bool,
    /// What it did in the other client: shown and counted toward its goals,
    /// never announced.
    pub totals: TorrentCounters,
    pub added_at_ms: Option<i64>,
    /// When it finished there. Its files are checked, and one short of a file
    /// is unfinished again.
    pub completed_at_ms: Option<i64>,
}

#[derive(Clone)]
pub enum ImportContent {
    Metainfo {
        bytes: Bytes,
        /// Where a file is on disk, by its index in the torrent, padding
        /// counted. One without is where the torrent has it.
        names: Vec<Option<ImportName>>,
        /// By the same index. A file without is a normal one.
        priorities: Vec<ImportPriority>,
    },
    /// Its metadata never arrived.
    Unfetched {
        info_hash_v1: Option<[u8; 20]>,
        info_hash_v2: Option<[u8; 32]>,
    },
}

/// A file's path under [`ImportAdd::files_dir`], parted by `/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportName {
    pub on_disk: String,
    /// The path without what the other client added to an unfinished or
    /// unwanted file's: the name it has here.
    pub clean: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportPriority {
    Ignored,
    Normal,
    High,
    Maximum,
    /// A level Weaver does not know.
    Unknown,
}

/// Why a torrent is not brought over. Nothing of it is left here, and every
/// file has the name it had.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportRefusal {
    AlreadyHere(JobId),
    /// The same torrent is still being removed.
    Removing(JobId),
    NotMapped,
    FolderMissing,
    NotAFolder,
    UnknownFilePriority,
    /// A file's name is not one it can have here.
    InvalidName,
    /// A file's clean name is taken, on disk or in the torrent.
    NameTaken,
    /// A folder on the way to a file to rename is a link.
    LinkedPath,
    /// Another torrent here has a file to rename.
    SharedFile,
    RenameFailed,
    /// The settings refuse executables, and it has one.
    Executable,
    Unnamed,
    /// Its files are being removed with another torrent.
    FilesLeaving(JobId),
    TorrentsOff,
    InvalidTorrent,
    /// The service stops.
    Stopping,
    /// The database or the disk failed.
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportFolder {
    Usable,
    Missing,
    NotAFolder,
    NotMapped,
}

/// What bringing a torrent over would find and do.
#[derive(Debug, Clone, PartialEq)]
pub struct ImportLook {
    pub name: String,
    /// None without metadata.
    pub size_bytes: Option<u64>,
    pub folder: ImportFolder,
    pub files_total: usize,
    pub files_found: usize,
    /// The files that would be renamed.
    pub unfinished_names: usize,
    /// None when no goal would be in force.
    pub goal: Option<ImportGoal>,
    /// Why it would be refused as things are.
    pub refusal: Option<ImportRefusal>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImportGoal {
    /// Its totals meet it already.
    pub met: bool,
    pub action: SeedingAction,
}

/// Whether `totals` meet the goal `terms` set, None when they set none.
/// `held_bytes` is what the torrent holds.
pub fn goal_with(
    terms: &Seeding,
    totals: &TorrentCounters,
    held_bytes: u64,
    now_ms: i64,
) -> Option<ImportGoal> {
    let goals = status::goals(terms, totals, held_bytes, now_ms);
    (!goals.is_empty()).then(|| ImportGoal {
        met: status::goals_met(terms, &goals),
        action: terms.action,
    })
}

// A torrent to bring over, read. By file index, padding with no name.
struct Planned {
    add: ImportAdd,
    content: Content,
    trackers: Vec<TrackerEntry>,
}

enum Content {
    Read {
        bytes: Bytes,
        parsed: Parsed,
        names: Vec<Option<ImportName>>,
        // None when one is unknown.
        levels: Option<Vec<FilePriority>>,
    },
    Unfetched(InfoHashes),
}

impl Planned {
    fn hashes(&self) -> InfoHashes {
        match &self.content {
            Content::Read { parsed, .. } => parsed.hashes,
            Content::Unfetched(hashes) => *hashes,
        }
    }

    fn names(&self) -> &[Option<ImportName>] {
        match &self.content {
            Content::Read { names, .. } => names,
            Content::Unfetched(_) => &[],
        }
    }

    // The torrent's own name, until its metadata has one its hash.
    fn name(&self) -> String {
        match &self.content {
            Content::Read { parsed, .. } => parsed.manifest.name.clone(),
            Content::Unfetched(hashes) => hashes.best().as_string(),
        }
    }

    fn given_name(&self) -> Option<String> {
        let name = self.add.name.as_deref()?.trim();
        (!name.is_empty() && name != self.name()).then(|| name.to_owned())
    }

    // Its row, stopped, with nothing placed yet.
    fn record(&self, job_id: JobId, queue_position: i64, now_ms: i64) -> TorrentRecord {
        let hashes = self.hashes();
        let (source, metainfo, private) = match &self.content {
            Content::Read { bytes, parsed, .. } => {
                (TorrentSource::Metainfo, Some(bytes.clone()), parsed.private)
            }
            Content::Unfetched(_) => (TorrentSource::Magnet, None, false),
        };
        let add = &self.add;
        TorrentRecord {
            job_id,
            infohash_v1: hashes.v1.map(|hash| hash.0),
            infohash_v2: hashes.v2.map(|hash| hash.0),
            name: self.name(),
            custom_name: self.given_name(),
            source,
            metainfo,
            category_id: add.category_id,
            added_at_ms: add.added_at_ms.unwrap_or(now_ms),
            kept: KeptIntent::Intent(TorrentIntent::Paused),
            forced: add.forced,
            completed_at_ms: match &self.content {
                Content::Read { .. } => add.completed_at_ms,
                Content::Unfetched(_) => None,
            },
            storage_dir: None,
            policy_override: SeedingPolicy::kept(Some(add.seeding)),
            // The other client was done with its files.
            unpack: Some(false),
            unpack_in_force: None,
            unpack_over: false,
            unpack_end: None,
            download_ends: 0,
            metadata: Vec::new().into(),
            upload_limit: add.upload_limit,
            download_limit: add.download_limit,
            sequential: add.sequential,
            first_last_piece_first: add.first_last_piece_first,
            super_seeding: add.super_seeding,
            i2p: false,
            save_path: add.files_dir.as_deref().map(shown),
            content_layout: Some(ContentLayout::Original),
            files_dir: None,
            seed_mode: false,
            move_to: None,
            queue_position,
            pool_member: None,
            private,
            cross_seed: None,
        }
    }
}

fn shown(dir: &Path) -> String {
    dir.to_string_lossy().into_owned()
}

// Off the runtime: what is of the torrent under its folder.
struct Found {
    folder: ImportFolder,
    files: usize,
    unfinished: usize,
}

// One metadata read for a file, a second for one that is to be renamed and
// is not there.
fn find(dir: Option<&Path>, layout: Option<&PieceLayout>, names: &[Option<ImportName>]) -> Found {
    let mut found = Found {
        folder: folder(dir),
        files: 0,
        unfinished: 0,
    };
    let (ImportFolder::Usable, Some(dir), Some(layout)) = (found.folder, dir, layout) else {
        return found;
    };
    for (file, name) in layout.files().zip(names) {
        let Some(name) = name else { continue };
        if is_file(dir, &name.on_disk) {
            found.files += 1;
            found.unfinished += usize::from(name.on_disk != name.clean);
        } else if clean_already(dir, name, file.length) {
            found.files += 1;
        }
    }
    found
}

fn folder(dir: Option<&Path>) -> ImportFolder {
    match dir.map(std::fs::metadata) {
        None => ImportFolder::NotMapped,
        Some(Ok(there)) if there.is_dir() => ImportFolder::Usable,
        Some(Ok(_)) => ImportFolder::NotAFolder,
        Some(Err(_)) => ImportFolder::Missing,
    }
}

fn is_file(dir: &Path, name: &str) -> bool {
    valid_name(name)
        .is_ok_and(|name| std::fs::metadata(dir.join(name)).is_ok_and(|there| there.is_file()))
}

// Whether a file to rename has its clean name already, as one an import that
// ended half way renamed has: it is not there under the other, and what is
// under the clean one is no longer than the file.
fn clean_already(dir: &Path, name: &ImportName, length: u64) -> bool {
    if name.on_disk == name.clean {
        return false;
    }
    let (Ok(on_disk), Ok(clean)) = (valid_name(&name.on_disk), valid_name(&name.clean)) else {
        return false;
    };
    std::fs::symlink_metadata(dir.join(on_disk)).is_err()
        && std::fs::symlink_metadata(dir.join(clean))
            .is_ok_and(|there| there.is_file() && there.len() <= length)
}

// The torrent's files under their clean names.
struct Cleaned {
    renamed: Renamed,
    // Each file that was renamed, and the name to give it back.
    back: Vec<(usize, String)>,
}

// Give every unfinished and unwanted file its clean name, all of them or
// none. Off the runtime.
fn clean(
    db: &Database,
    roots: &KeptRoots,
    job_id: JobId,
    dir: &Path,
    layout: &PieceLayout,
    names: &[Option<ImportName>],
) -> Result<Cleaned, ImportRefusal> {
    let mut on_disk = Renamed::new();
    let mut renamed = Renamed::new();
    let (mut changes, mut back) = (Vec::new(), Vec::new());
    for (at, (file, name)) in layout.files().zip(names).enumerate() {
        let Some(name) = name else { continue };
        let index = u32::try_from(at).map_err(|_| ImportRefusal::InvalidTorrent)?;
        if name.clean != file.name {
            renamed.insert(index, name.clean.clone());
        }
        if name.on_disk == name.clean || clean_already(dir, name, file.length) {
            if name.clean != file.name {
                on_disk.insert(index, name.clean.clone());
            }
        } else {
            on_disk.insert(index, name.on_disk.clone());
            changes.push((at, name.clean.clone()));
            back.push((at, name.on_disk.clone()));
        }
    }
    // Checks every name.
    let files =
        Files::new(layout, &on_disk, dir.to_path_buf()).map_err(|_| ImportRefusal::InvalidName)?;
    if !changes.is_empty() {
        let emptied = back
            .iter()
            .filter_map(|(_, name)| Some(dir.join(name).parent()?.to_path_buf()));
        let folders = Protected::read(db, roots.as_ref(), &[job_id], emptied);
        files
            .rename(
                &changes,
                &[],
                |dir, files| shared_paths(db, job_id, dir, files),
                &folders,
                || {},
                |_| Ok(()),
            )
            .map_err(|refused| {
                tracing::warn!(job_id = job_id.0, error = %refused, "a torrent's unfinished files could not be renamed");
                rename_refused(refused.code)
            })?;
    }
    Ok(Cleaned { renamed, back })
}

const fn rename_refused(code: RenameCode) -> ImportRefusal {
    match code {
        RenameCode::InvalidName => ImportRefusal::InvalidName,
        RenameCode::NameTaken => ImportRefusal::NameTaken,
        RenameCode::LinkedPath => ImportRefusal::LinkedPath,
        RenameCode::SharedFile => ImportRefusal::SharedFile,
        RenameCode::NoSuchPath
        | RenameCode::PaddingFile
        | RenameCode::NoRootFolder
        | RenameCode::RenameFailed => ImportRefusal::RenameFailed,
    }
}

// The files `clean` renamed get back the names they had.
async fn give_names_back(job_id: JobId, dir: &Path, layout: &Arc<PieceLayout>, cleaned: Cleaned) {
    let Cleaned { renamed, back } = cleaned;
    if back.is_empty() {
        return;
    }
    let (dir, layout) = (dir.to_path_buf(), Arc::clone(layout));
    let given = tokio::task::spawn_blocking(move || {
        Files::new(&layout, &renamed, dir)
            .map_err(|error| error.to_string())?
            .rename(
                &back,
                &[],
                |_, _| Ok(Shared::default()),
                &Protected::default(),
                || {},
                |_| Ok(()),
            )
            .map_err(|refused| refused.to_string())
    })
    .await
    .unwrap_or_else(|error| Err(error.to_string()));
    if let Err(error) = given {
        tracing::warn!(
            job_id = job_id.0,
            error,
            "the files of a torrent that was not added keep their clean names"
        );
    }
}

// What an add refuses, as an import says it. The text of a failure is told
// here, that of the torrent's own faults is not: it may quote the torrent.
fn refusal(error: AddError) -> ImportRefusal {
    match error {
        AddError::Duplicate(job_id) | AddError::EndedFor(job_id) => {
            ImportRefusal::AlreadyHere(job_id)
        }
        AddError::Refused(Refusal::Executable(_)) => ImportRefusal::Executable,
        AddError::Refused(Refusal::Unnamed) => ImportRefusal::Unnamed,
        AddError::Refused(Refusal::Removing(job_id)) => ImportRefusal::Removing(job_id),
        AddError::Refused(Refusal::FilesLeaving(job_id)) => ImportRefusal::FilesLeaving(job_id),
        AddError::Off => ImportRefusal::TorrentsOff,
        AddError::Invalid(_) => ImportRefusal::InvalidTorrent,
        AddError::State(error) => failed(&error),
        // No import asks for a route or names a caller.
        AddError::NoNetwork(_) | AddError::Forbidden(_) => ImportRefusal::Failed,
    }
}

fn failed(error: &dyn std::fmt::Display) -> ImportRefusal {
    tracing::warn!(%error, "a torrent of another client was not added");
    ImportRefusal::Failed
}

// The torrent read: its metainfo parsed with its web seeds in it, and each
// file's name on disk.
async fn plan(mut add: ImportAdd) -> Result<Planned, ImportRefusal> {
    let content = match add.content {
        ImportContent::Unfetched {
            info_hash_v1,
            info_hash_v2,
        } => {
            let hashes = InfoHashes {
                v1: info_hash_v1.map(Id20::new),
                v2: info_hash_v2.map(Id32::new),
            };
            if hashes.v1.is_none() && hashes.v2.is_none() {
                return Err(ImportRefusal::InvalidTorrent);
            }
            Content::Unfetched(hashes)
        }
        ImportContent::Metainfo {
            bytes,
            names,
            priorities,
        } => {
            // Large ones are read and copied whole.
            let seeds = std::mem::take(&mut add.web_seeds);
            let bytes = tokio::task::spawn_blocking(move || {
                with_web_seeds(bytes, &session_seeds(&link_web_seeds(&seeds)))
            })
            .await
            .map_err(|error| failed(&error))?;
            let parsed = parse_off(&bytes).await.map_err(refusal)?;
            let (names, levels) = tokio::task::spawn_blocking({
                let layout = Arc::clone(&parsed.layout);
                let root = (!parsed.manifest.single_file).then(|| parsed.manifest.name.clone());
                move || {
                    (
                        named(&layout, root.as_deref(), names),
                        leveled(&layout, &priorities),
                    )
                }
            })
            .await
            .map_err(|error| failed(&error))?;
            Content::Read {
                bytes,
                parsed,
                names,
                levels,
            }
        }
    };
    add.content = ImportContent::Unfetched {
        info_hash_v1: None,
        info_hash_v2: None,
    };
    let trackers = add
        .trackers
        .iter()
        .enumerate()
        .flat_map(|(tier, urls)| urls.iter().map(move |url| (tier, url)))
        .filter_map(|(tier, url)| tracker(u32::try_from(tier).ok()?, url.as_bytes()))
        .collect();
    Ok(Planned {
        add,
        content,
        trackers,
    })
}

// Every file's name, that of one without being the torrent's own, which is
// under `root` when the torrent has a folder.
fn named(
    layout: &PieceLayout,
    root: Option<&str>,
    given: Vec<Option<ImportName>>,
) -> Vec<Option<ImportName>> {
    let mut given = given.into_iter();
    layout
        .files()
        .map(|file| {
            let given = given.next().flatten();
            if file.padding {
                return None;
            }
            let own = match root {
                Some(root) => format!("{root}/{}", file.name),
                None => file.name.clone(),
            };
            // A name the torrent itself gives has nothing added to it.
            Some(
                given
                    .filter(|given| given.on_disk != own)
                    .unwrap_or_else(|| ImportName {
                        on_disk: own.clone(),
                        clean: own,
                    }),
            )
        })
        .collect()
}

fn leveled(layout: &PieceLayout, given: &[ImportPriority]) -> Option<Vec<FilePriority>> {
    layout
        .files()
        .enumerate()
        .map(|(at, file)| match given.get(at) {
            _ if file.padding => Some(FilePriority::Normal),
            None | Some(ImportPriority::Normal) => Some(FilePriority::Normal),
            Some(ImportPriority::Ignored) => Some(FilePriority::Ignored),
            Some(ImportPriority::High) => Some(FilePriority::High),
            Some(ImportPriority::Maximum) => Some(FilePriority::Maximum),
            Some(ImportPriority::Unknown) => None,
        })
        .collect()
}

impl TorrentService {
    /// What [`Self::import`] would find and do with `add`. Nothing is
    /// written, on disk or in the database.
    pub async fn import_look(&self, add: ImportAdd) -> Result<ImportLook, ImportRefusal> {
        let planned = Arc::new(plan(add).await?);
        let found = {
            let planned = Arc::clone(&planned);
            tokio::task::spawn_blocking(move || {
                let layout = match &planned.content {
                    Content::Read { parsed, .. } => Some(&*parsed.layout),
                    Content::Unfetched(_) => None,
                };
                find(planned.add.files_dir.as_deref(), layout, planned.names())
            })
            .await
            .map_err(|error| failed(&error))?
        };
        let refusal = match self.admitted_import(&planned).await {
            Ok(()) => match found.folder {
                ImportFolder::Usable => None,
                ImportFolder::Missing => Some(ImportRefusal::FolderMissing),
                ImportFolder::NotAFolder => Some(ImportRefusal::NotAFolder),
                ImportFolder::NotMapped => Some(ImportRefusal::NotMapped),
            },
            Err(refusal) => Some(refusal),
        };
        let size_bytes = match &planned.content {
            Content::Read { parsed, .. } => Some(parsed.total),
            Content::Unfetched(_) => None,
        };
        Ok(ImportLook {
            name: planned.given_name().unwrap_or_else(|| planned.name()),
            size_bytes,
            folder: found.folder,
            files_total: planned.names().iter().flatten().count(),
            files_found: found.files,
            unfinished_names: found.unfinished,
            goal: self.import_goal(&planned, size_bytes),
            refusal,
        })
    }

    // The goal it would be held to, its own or an inherited one. A forced
    // torrent is held to none.
    fn import_goal(&self, planned: &Planned, size_bytes: Option<u64>) -> Option<ImportGoal> {
        let now = self.inner.clock.unix_ms();
        let record = planned.record(JobId(0), 0, now);
        let rules = self.rules();
        let rule = rules.rule_for(planned.trackers.iter().map(|tracker| tracker.url.as_str()));
        if record.forced || rule.is_some_and(|rule| rule.forced) {
            return None;
        }
        let held = record.completed_at_ms.and(size_bytes).unwrap_or_default();
        goal_with(
            &self.settings().policy(&record, rule),
            &planned.add.totals,
            held,
            now,
        )
    }

    // Every refusal of the torrent's own, before its folder is looked at.
    async fn admitted_import(&self, planned: &Planned) -> Result<(), ImportRefusal> {
        self.duplicate(planned.hashes()).await.map_err(refusal)?;
        if !self.takes_new() {
            return Err(ImportRefusal::TorrentsOff);
        }
        match &planned.content {
            Content::Read { levels: None, .. } => Err(ImportRefusal::UnknownFilePriority),
            Content::Read { parsed, names, .. } => {
                // The files the settings leave out of a download are not
                // left out here: the other client was told which to fetch.
                self.admit(&parsed.manifest).await.map_err(refusal)?;
                let valid = names.iter().flatten().all(|name| {
                    valid_name(&name.on_disk).is_ok() && valid_name(&name.clean).is_ok()
                });
                if valid {
                    Ok(())
                } else {
                    Err(ImportRefusal::InvalidName)
                }
            }
            Content::Unfetched(_) => Ok(()),
        }
    }

    /// Bring `add` over, stopped. It goes on to its end when the caller
    /// goes away: no file is left renamed without its torrent.
    pub async fn import(&self, add: ImportAdd) -> Result<JobId, ImportRefusal> {
        let work = self
            .inner
            .file_work
            .begin()
            .map_err(|_| ImportRefusal::Stopping)?;
        let service = self.clone();
        work.run(async move { service.bring_over(add).await })
            .await
            .unwrap_or_else(|error| Err(failed(&error)))
    }

    async fn bring_over(&self, add: ImportAdd) -> Result<JobId, ImportRefusal> {
        let planned = plan(add).await?;
        self.admitted_import(&planned).await?;
        let dir = planned
            .add
            .files_dir
            .clone()
            .ok_or(ImportRefusal::NotMapped)?;
        let looked = dir.clone();
        match tokio::task::spawn_blocking(move || folder(Some(&looked)))
            .await
            .map_err(|error| failed(&error))?
        {
            ImportFolder::Usable => {}
            ImportFolder::Missing => return Err(ImportRefusal::FolderMissing),
            ImportFolder::NotAFolder => return Err(ImportRefusal::NotAFolder),
            ImportFolder::NotMapped => return Err(ImportRefusal::NotMapped),
        }
        let job_id = self.reserve().await.map_err(refusal)?;
        let position = self
            .inner
            .next_queue_position
            .fetch_add(1, Ordering::Relaxed);
        let now = self.inner.clock.unix_ms();
        let record = planned.record(job_id, position, now);
        match &planned.content {
            Content::Unfetched(_) => self.bring_unfetched(&planned, record).await,
            Content::Read { .. } => self.bring_files(&planned, record, &dir).await,
        }?;
        tracing::info!(job_id = job_id.0, "a torrent of another client was added");
        Ok(job_id)
    }

    // One without metadata: it asks for it once it is started.
    async fn bring_unfetched(
        &self,
        planned: &Planned,
        record: TorrentRecord,
    ) -> Result<(), ImportRefusal> {
        let job_id = record.job_id;
        let begins = Begins {
            pending: link_web_seeds(&planned.add.web_seeds),
            origin: Origin::AnotherClient,
            ..Begins::default()
        };
        let mut torrent = match self.insert(record, &planned.trackers, None, begins).await {
            Ok(torrent) => torrent,
            Err(why) => return Err(refusal(self.not_inserted(why).await)),
        };
        self.take_totals(&mut torrent, planned.add.totals).await;
        self.tag_added(job_id, &planned.add.tags).await;
        self.enqueue(torrent).await;
        // Its route is read; stopped, it fetches nothing.
        self.resolve(job_id).await;
        self.inner.counters.event(TorrentEvent::Added);
        self.publish_added(job_id).await;
        Ok(())
    }

    async fn bring_files(
        &self,
        planned: &Planned,
        mut record: TorrentRecord,
        dir: &Path,
    ) -> Result<(), ImportRefusal> {
        let Content::Read {
            parsed,
            names,
            levels: Some(levels),
            ..
        } = &planned.content
        else {
            return Err(ImportRefusal::UnknownFilePriority);
        };
        let job_id = record.job_id;
        let settings = self.settings();
        let category = settings.category(planned.add.category_id);
        // Its files sit in a folder that is not its own: its job has one.
        let own = self
            .claim_dir(&settings, category, &parsed.manifest, job_id)
            .await
            .map_err(refusal)?;
        let cleaned = {
            let (db, roots) = (self.inner.db.clone(), self.roots());
            let (dir, layout) = (dir.to_path_buf(), Arc::clone(&parsed.layout));
            let names = names.clone();
            tokio::task::spawn_blocking(move || clean(&db, &roots, job_id, &dir, &layout, &names))
                .await
                .unwrap_or_else(|error| Err(failed(&error)))
        };
        let cleaned = match cleaned {
            Ok(cleaned) => cleaned,
            Err(refusal) => {
                give_back(&own, job_id).await;
                return Err(refusal);
            }
        };
        record.storage_dir = Some(own.clone());
        record.files_dir = Some(shown(dir));
        let tops = held_tops(names.iter().flatten().map(|name| name.clean.as_str()));
        let held = held_at(&record, tops).await;
        let begins = Begins {
            renamed: cleaned.renamed.clone(),
            origin: Origin::AnotherClient,
            ..Begins::default()
        };
        let inserted = match self
            .insert(record, &planned.trackers, Some(held), begins)
            .await
        {
            Ok(torrent) => self.keep_levels(torrent, levels).await,
            Err(why) => Err(self.not_brought(job_id, why).await),
        };
        let mut torrent = match inserted {
            Ok(torrent) => torrent,
            Err((refusal, Row::Gone)) => {
                give_names_back(job_id, dir, &parsed.layout, cleaned).await;
                give_back(&own, job_id).await;
                return Err(refusal);
            }
            // The names its row has are those its files keep.
            Err((refusal, Row::Doubtful)) => return Err(refusal),
        };
        self.take_totals(&mut torrent, planned.add.totals).await;
        // Finished there, its files are checked here all the same.
        torrent.check_owed = torrent.complete();
        self.begin_added(
            torrent,
            parsed,
            &[],
            &planned.add.tags,
            Origin::AnotherClient,
        )
        .await;
        Ok(())
    }

    // Why a torrent was not written, and whether that is certain.
    async fn not_brought(&self, job_id: JobId, why: NotInserted) -> (ImportRefusal, Row) {
        let row = match self.db(move |db| db.torrent_job_ids_among(&[job_id])).await {
            Ok(there) if !there.contains(&job_id) => Row::Gone,
            Ok(_) | Err(_) => Row::Doubtful,
        };
        (refusal(self.not_inserted(why).await), row)
    }

    // The levels of its files, written before it begins with them. Without
    // them it would want files it was told to leave: it is not added then.
    async fn keep_levels(
        &self,
        torrent: Live,
        levels: &[FilePriority],
    ) -> Result<Live, (ImportRefusal, Row)> {
        if levels.iter().all(|level| *level == FilePriority::Normal) {
            return Ok(torrent);
        }
        let job_id = torrent.record.job_id;
        let levels = levels.to_vec();
        let Err(error) = self
            .db(move |db| db.set_torrent_file_priorities(job_id, &levels))
            .await
        else {
            return Ok(torrent);
        };
        let row = match self.db(move |db| db.delete_torrent(job_id)).await {
            Ok(_) => Row::Gone,
            Err(_) => Row::Doubtful,
        };
        Err((failed(&error), row))
    }

    // Its totals so far. Those of its session, which an announce reads, start
    // at zero. Ones that cannot be written now go with its next reading.
    async fn take_totals(&self, torrent: &mut Live, totals: TorrentCounters) {
        let job_id = torrent.record.job_id;
        torrent.counters = totals;
        torrent.downloaded_at_start = totals.downloaded_bytes;
        if let Err(error) = self
            .db(move |db| db.update_torrent_counters(job_id, &totals))
            .await
        {
            tracing::warn!(job_id = job_id.0, %error, "could not write what a torrent sent and fetched before");
        }
    }
}

// Whether a torrent that was refused has a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Row {
    Gone,
    // It has, or that could not be read.
    Doubtful,
}
