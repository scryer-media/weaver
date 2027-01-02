// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::post_processing::effects::PostProcessingEffectsQueries;
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::settings::PostProcessingSettingsQueries;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::store_fault::StoreTask;

use super::deobfuscate::{self, DeliveryNamingPlan, SrrdbInputs};
use super::fault::{
    ClaimFault, DeliveryRoot, DeliverySourceFault, EntriesUnmoved, EntryFault, MoveFault,
    MoveNoRoom, MoveNotRecorded, MoveNotResumed, MoveNotStarted, NameRefused, ScanFailure,
    SourceUnread, UnmovedEntry, UnsafeDelivery,
};
use crate::jobs::hold::JobFault;
use crate::jobs::job_failure::JobFailure;
use crate::jobs::working_dir::{
    WORKING_DIR_MARKER, mark_weaver_owned_output_dir, release_failed_working_dir,
    release_working_dir_beside_staging,
};
use crate::pipeline::PartDelivered;
use crate::pipeline::full_disk::{Stage, Wants};
use crate::pipeline::graph::status::usable_output;
use crate::pipeline::orchestrator::scripts::told_path;
use crate::post_processing::model::PostProcessingSettings;
use crate::runtime::{file_cache, fs as runtime_fs};
use weaver_server_disk::runtime::fs::{
    PlacedBy, Placement, Placing, Refusal, StepsRefused, place_for_delivery,
};
use weaver_server_disk::store::{Cause, Disk, DiskError, EntryKind, Location, OpenMode, Stat};

// How many entries of a final move each step placed: a folder renamed whole
// is one, and a folder copied is each file in it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MoveTally {
    pub exclusive_rename: u32,
    pub reserved_rename: u32,
    pub link: u32,
    pub folder_rename: u32,
    pub symlink_made: u32,
    pub same_entry: u32,
    pub copied: u32,
    // What the filesystem answered the exclusive rename with, for the first
    // entry a reserved rename placed.
    pub reserved_why: Option<Refusal>,
    // What each step answered, for the first entry copied.
    pub copied_why: Option<StepsRefused>,
}

impl MoveTally {
    fn placed(by: PlacedBy) -> Self {
        let mut tally = Self::default();
        match by {
            PlacedBy::ExclusiveRename => tally.exclusive_rename = 1,
            PlacedBy::ReservedRename { exclusive_rename } => {
                tally.reserved_rename = 1;
                tally.reserved_why = Some(exclusive_rename);
            }
            PlacedBy::Link => tally.link = 1,
            PlacedBy::FolderRename => tally.folder_rename = 1,
            PlacedBy::SymlinkMade => tally.symlink_made = 1,
            PlacedBy::SameEntry => tally.same_entry = 1,
        }
        tally
    }

    fn copied(files: u32, why: StepsRefused) -> Self {
        Self {
            copied: files,
            copied_why: Some(why),
            ..Self::default()
        }
    }

    fn add(&mut self, other: Self) {
        for (count, more) in [
            (&mut self.exclusive_rename, other.exclusive_rename),
            (&mut self.reserved_rename, other.reserved_rename),
            (&mut self.link, other.link),
            (&mut self.folder_rename, other.folder_rename),
            (&mut self.symlink_made, other.symlink_made),
            (&mut self.same_entry, other.same_entry),
            (&mut self.copied, other.copied),
        ] {
            *count = count.saturating_add(more);
        }
        self.reserved_why = self.reserved_why.or(other.reserved_why);
        self.copied_why = self.copied_why.or(other.copied_why);
    }
}

#[derive(Debug, Default)]
pub struct DeliverySourceValidation {
    pub total_bytes: u64,
    root_entry_bytes: HashMap<Location, u64>,
}

// Each delivered file's CRC32 as its object's headers state it, by its path
// in lowercase. A path two members name with different checksums names
// none, since either could be the file there.
pub(in crate::pipeline) fn member_crc32_by_path(
    files: &[crate::pipeline::graph::status::Delivered],
) -> HashMap<String, u32> {
    let mut by_path = HashMap::new();
    let mut ambiguous = HashSet::new();
    for file in files {
        let Some(crc32) = file.crc32 else {
            continue;
        };
        let key = file.name.to_ascii_lowercase();
        if ambiguous.contains(&key) {
            continue;
        }
        match by_path.get(&key).copied() {
            None => {
                by_path.insert(key, crc32);
            }
            Some(existing) if existing == crc32 => {}
            Some(_) => {
                by_path.remove(&key);
                ambiguous.insert(key);
            }
        }
    }
    by_path
}

// What the job's PAR2 and PAR3 sets describe, at every depth the graph holds
// them: each standing set's members once, by the path each is delivered
// under, and whether every name the set describes is strictly obfuscated.
// Read off what the tree holds; nothing is read from disk.
pub(in crate::pipeline) fn recovery_names(
    job: &crate::pipeline::graph::job::GraphJob,
) -> deobfuscate::RecoveryNames {
    use weaver_graph::Kind;
    let tree = job.tree();
    let mut names = deobfuscate::RecoveryNames::default();
    let mut covered = Vec::new();
    for (home, set) in job.writer().sets(tree) {
        if !matches!(tree.kind(set), Some(Kind::Par2 | Kind::Par3)) {
            continue;
        }
        let Some(namespace) = tree.namespace(home) else {
            continue;
        };
        covered.clear();
        tree.covered_members(set, &mut covered);
        let members: Vec<(&str, u64)> = covered
            .iter()
            .filter_map(|member| namespace.get(*member))
            .map(|member| (member.output_name.as_str(), member.length.unwrap_or(0)))
            .collect();
        if members.is_empty() {
            continue;
        }
        let index = names.sets_obfuscated.len();
        names.sets_obfuscated.push(weaver_nzb::set_names_obfuscated(
            members.iter().map(|(path, _)| *path),
        ));
        for (path, length) in members {
            let key = path.to_ascii_lowercase();
            let known = names.length_by_path.entry(key.clone()).or_default();
            *known = (*known).max(length);
            names.sets_by_path.entry(key).or_default().push(index);
        }
    }
    names
}

// The unwanted extension policy a final move scans its delivery under.
pub enum DeliveryPolicySource {
    // The job's own copy, the one its graph read once and judged it by: a
    // job ends by the setting it started with.
    Job(Arc<PostProcessingSettings>),
    // The setting as the database holds it now, for a move with no such
    // copy: one restored from its moving row after a restart.
    Persisted(Box<crate::Database>),
}

// Inspect exactly the entries the final move can publish, without following
// links. This one iterative walk both enforces the extension policy and
// supplies the byte totals used by move progress.
pub fn validate_delivery_sources(
    working_dir: &Location,
    staging_dir: Option<&Location>,
    settings: &PostProcessingSettings,
    left_behind: &HashSet<Location>,
) -> Result<DeliverySourceValidation, ScanFailure> {
    let mut validation = DeliverySourceValidation::default();
    let mut source_exists = false;
    if let Some(staging_dir) = staging_dir {
        source_exists |= scan_delivery_root(
            staging_dir,
            DeliveryRoot::Staging,
            &[".weaver-chunks", WORKING_DIR_MARKER],
            &HashSet::new(),
            settings,
            &mut validation,
        )?;
    }
    source_exists |= scan_delivery_root(
        working_dir,
        DeliveryRoot::Working,
        &[
            ".weaver-chunks",
            weaver_graph::names::CACHE_DIR,
            ".weaver-staging",
            WORKING_DIR_MARKER,
        ],
        left_behind,
        settings,
        &mut validation,
    )?;
    source_exists
        .then_some(validation)
        .ok_or_else(|| DeliverySourceFault::NoSource(working_dir.clone()).into())
}

fn scan_delivery_root(
    root: &Location,
    source_root: DeliveryRoot,
    ignored_entries: &[&str],
    ignored_paths: &HashSet<Location>,
    settings: &PostProcessingSettings,
    validation: &mut DeliverySourceValidation,
) -> Result<bool, ScanFailure> {
    let root_look = match Disk::local().stat_entry_blocking(root) {
        Ok(look) => look,
        Err(error) if error.cause() == Cause::NotFound => return Ok(false),
        Err(error) => return Err(SourceUnread::at(root)(error).into()),
    };
    if root_look.redirects || !root_look.is_folder() {
        return Err(DeliverySourceFault::UnsafeRoot(root.clone()).into());
    }
    for entry in Disk::local()
        .list_blocking(root)
        .map_err(SourceUnread::at(root))?
    {
        let entry = entry.map_err(SourceUnread::at(root))?;
        let entry_name = entry.name().into_owned();
        if entry_name
            .to_str()
            .is_some_and(|name| ignored_entries.contains(&name))
        {
            continue;
        }
        let entry_path = entry.at().into_owned();
        if ignored_paths.contains(&entry_path) {
            continue;
        }
        let mut entry_bytes = 0u64;
        // Under the delete action, the folders of this entry in the order the
        // walk met them, and those a removal emptied of something.
        let mut folders = Vec::new();
        let mut emptied = HashSet::new();
        // What waits holds no entry of a listing: one keeps its folder open.
        let mut stack = vec![(entry_path.clone(), entry.told(), PathBuf::from(entry_name))];
        while let Some((path, told, relative_path)) = stack.pop() {
            let look = told
                .map_or_else(|| Disk::local().stat_entry_blocking(&path), Ok)
                .map_err(SourceUnread::at(&path))?;
            if look.redirects {
                return Err(DeliverySourceFault::Link {
                    root: source_root,
                    path: relative_path,
                }
                .into());
            }
            if look.is_folder() {
                if settings.unwanted_extension_action
                    == crate::post_processing::model::UnwantedExtensionAction::DeleteFiles
                {
                    folders.push((path.clone(), relative_path.clone()));
                }
                for child in Disk::local()
                    .list_blocking(&path)
                    .map_err(SourceUnread::at(&path))?
                {
                    let child = child.map_err(SourceUnread::at(&path))?;
                    let relative_path = relative_path.join(child.name());
                    stack.push((child.at().into_owned(), child.told(), relative_path));
                }
                continue;
            }
            if !look.is_plain_file() {
                return Err(DeliverySourceFault::Unsupported {
                    root: source_root,
                    path: relative_path,
                }
                .into());
            }
            let filename = path.file_name().unwrap_or_default().to_string_lossy();
            // The policy deletes such a file: it is left out of the delivery,
            // which the job's ruling already counts short.
            if settings.removes(&filename) {
                Disk::local()
                    .remove_file_blocking(&path)
                    .map_err(|source| DeliverySourceFault::FileNotRemoved {
                        root: source_root,
                        path: relative_path.clone(),
                        source,
                    })?;
                if let Some(parent) = path.above()
                    && !emptied.contains(parent.key())
                {
                    emptied.insert(parent.to_location());
                }
                continue;
            }
            if settings.unacceptable_extension_match(&filename).is_some() {
                return Err(DeliverySourceFault::UnwantedExtension(
                    relative_path.to_string_lossy().replace('\\', "/"),
                )
                .into());
            }
            entry_bytes = entry_bytes.saturating_add(look.len);
            validation.total_bytes = validation.total_bytes.saturating_add(look.len);
        }
        remove_emptied_folders(&folders, &mut emptied, source_root)?;
        validation.root_entry_bytes.insert(entry_path, entry_bytes);
    }
    Ok(true)
}

// A folder of a delivery entry that the delete action left empty goes too,
// and then its parent may be empty in turn. `folders` are in the order the
// walk met them, each after its parent, so they are judged deepest first. Only
// a folder a removal emptied of something is judged: one that was empty
// before stays. All of them lie inside the delivery root, below it, and the
// walk that met them refused every link, so none is followed here.
fn remove_emptied_folders(
    folders: &[(Location, PathBuf)],
    emptied: &mut HashSet<Location>,
    source_root: DeliveryRoot,
) -> Result<(), ScanFailure> {
    if emptied.is_empty() {
        return Ok(());
    }
    for (folder, relative_path) in folders.iter().rev() {
        if !emptied.contains(folder) {
            continue;
        }
        let first = Disk::local()
            .list_blocking(folder)
            .map_err(SourceUnread::at(folder))?
            .next()
            .transpose()
            .map_err(SourceUnread::at(folder))?;
        if first.is_some() {
            continue;
        }
        Disk::local()
            .remove_dir_blocking(folder)
            .map_err(|source| DeliverySourceFault::FolderNotRemoved {
                root: source_root,
                path: relative_path.clone(),
                source,
            })?;
        if let Some(parent) = folder.above()
            && !emptied.contains(parent.key())
        {
            emptied.insert(parent.to_location());
        }
    }
    Ok(())
}

pub fn move_path_with_copy_fallback(
    src: &Location,
    dst: &Location,
    phase_counters: &PhaseCounters,
) -> std::io::Result<u32> {
    move_path_by_copy(src, dst, &mut |copied| {
        phase_counters
            .completed_bytes
            .fetch_add(copied, Ordering::Relaxed);
        Ok(())
    })
}

// Why a destination could not be copied to.
#[derive(Debug, thiserror::Error)]
enum DestinationFault {
    #[error("destination has no name: {0}")]
    NoName(Location),
    #[error("destination already exists: {0}")]
    Taken(Location),
}

// The name a file is copied under, beside its own name in the destination,
// until it is whole there. Only a move makes such a name, and the same file
// always has the same one, so what a copy stopped by a kill left is found
// again by the file it is of.
fn unfinished_copy(dst: &Location) -> std::io::Result<Location> {
    let (Some(folder), Some(name)) = (dst.parent(), dst.file_name()) else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            DestinationFault::NoName(dst.clone()),
        ));
    };
    let hash = blake3::hash(name.as_encoded_bytes()).to_hex();
    Ok(folder.join(format!(".weaver-copy-{hash}")))
}

// Removes what a copy of the file for `dst`, stopped by a kill, left.
fn clear_unfinished_copy(dst: &Location) -> std::io::Result<()> {
    match Disk::local().remove_file_blocking(&unfinished_copy(dst)?) {
        Err(error) if error.cause() == Cause::NotFound => Ok(()),
        result => Ok(result?),
    }
}

// Why a whole copy was not given its name. What making a file of that name
// was answered says it, where one was tried: a filesystem with no links
// answers a link the same whatever the name.
pub fn name_not_given(why: StepsRefused, error: std::io::Error) -> std::io::Error {
    why.reserved_rename
        .and_then(|refused| refused.errno)
        .map_or(error, std::io::Error::from_raw_os_error)
}

// Copies `src` to `dst`, which takes its name only once it holds every byte
// and they are on the disk, and never over another entry. So a name in a
// destination is a whole file, whenever the copy is stopped.
fn copy_file_whole(
    src: &Location,
    dst: &Location,
    on_copied: &mut dyn FnMut(u64) -> std::io::Result<()>,
) -> std::io::Result<()> {
    match Disk::local().stat_entry_blocking(dst) {
        Err(error) if error.cause() == Cause::NotFound => {}
        // A name the destination does not take, for one: nothing is copied.
        Err(error) => return Err(error.into()),
        Ok(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                DestinationFault::Taken(dst.clone()),
            ));
        }
    }
    clear_unfinished_copy(dst)?;
    let copy = unfinished_copy(dst)?;
    // A copy that fails removes what it wrote.
    file_cache::copy_large_file_with_progress(src, &copy, on_copied)?;
    let placed = runtime_fs::sync_copy(&copy)
        .and_then(|synced| {
            synced.noted(&copy);
            runtime_fs::place_no_overwrite(&copy, dst)
        })
        .and_then(|placement| match placement {
            Placement::Placed(_) => Ok(()),
            Placement::Copy { why, error } => Err(name_not_given(why, error)),
        });
    placed.inspect_err(|_| {
        let _ = Disk::local().remove_file_blocking(&copy);
    })
}

// The copy that stands in for a move, each file told to `on_copied` as it
// lands, which may stop it, and given its name once it is whole. How many
// files it copied.
pub fn move_path_by_copy(
    src: &Location,
    dst: &Location,
    on_copied: &mut dyn FnMut(u64) -> std::io::Result<()>,
) -> std::io::Result<u32> {
    let look = Disk::local().stat_entry_blocking(src)?;
    move_looked_at_by_copy(src, &look, dst, on_copied)
}

// The folder a copy was going into was no longer the one it began with. The
// source is kept.
#[derive(Debug, thiserror::Error)]
#[error("destination parent changed during copy: {0}")]
struct ParentChanged(Location);

// [`move_path_by_copy`] of an entry already looked at.
fn move_looked_at_by_copy(
    src: &Location,
    look: &Stat,
    dst: &Location,
    on_copied: &mut dyn FnMut(u64) -> std::io::Result<()>,
) -> std::io::Result<u32> {
    if look.is_link() {
        runtime_fs::rename_no_overwrite(src, dst)?;
        return Ok(1);
    }

    if look.is_folder() {
        if let Some(parent) = dst.above() {
            Disk::local().create_dir_all_blocking(parent)?;
        }
        Disk::local().create_dir_blocking(dst).map_err(|error| {
            if error.cause() == Cause::Exists {
                std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    DestinationFault::Taken(dst.clone()),
                )
            } else {
                error.into()
            }
        })?;
        let mut files = 0u32;
        for entry in Disk::local().list_blocking(src)? {
            let entry = entry?;
            let look = entry.stat_blocking()?;
            let copied =
                move_looked_at_by_copy(&entry.at(), &look, &dst.join(entry.name()), on_copied)?;
            files = files.saturating_add(copied);
        }
        Disk::local().remove_dir_blocking(src)?;
        return Ok(files);
    }

    let parent_fingerprint = runtime_fs::prepare_destination_parent(dst)?;
    copy_file_whole(src, dst, on_copied)?;
    if !runtime_fs::destination_parent_matches(dst, &parent_fingerprint)? {
        return Err(std::io::Error::other(ParentChanged(dst.clone())));
    }
    Disk::local().remove_file_blocking(src)?;
    Ok(1)
}

pub fn move_path_with_safe_rename_or_copy_fallback(
    src: &Location,
    dst: &Location,
    source_bytes: u64,
    phase_counters: Arc<PhaseCounters>,
) -> Result<MoveTally, EntryNotMoved> {
    move_path_through(None, src, dst, source_bytes, phase_counters)
}

// The writer of the volume a delivery lands on. Each rename into the
// destination runs on that volume's thread, behind whatever else is queued
// for the volume, and its own result comes back to the mover, which waits
// for it on a thread of its own. The volume's thread makes only the
// metadata change: a move that only a copy can make, across devices or on
// a mount without links, comes back to the mover, which copies it on its
// own thread, never the volume's, and gives the whole copy its name there.
// A move that copies across filesystems carries the room it booked on the
// destination's disk with it, and settles it as the copy lands.
#[derive(Clone)]
pub struct Renames {
    to: Arc<weaver_server_disk::operations::disk::writer::Submitter>,
    room: Option<Arc<CopyRoom>>,
}

impl Renames {
    pub fn through(to: Arc<weaver_server_disk::operations::disk::writer::Submitter>) -> Self {
        Self { to, room: None }
    }

    fn copying_into(self, room: Option<Arc<CopyRoom>>) -> Self {
        Self { room, ..self }
    }

    // The writer hears no failure: the mover judges the result, and a
    // volume with no thread is none either.
    fn place(
        &self,
        src: &Location,
        dst: &Location,
        placing: Placing,
    ) -> Result<Placement, DiskError> {
        self.to
            .place(src.clone(), dst.clone(), placing)
            .wait()
            // A volume with no thread drops the rename unrun: it is made here.
            .unwrap_or_else(|| place_for_delivery(Disk::local(), src, dst, placing))
    }
}

// How many copied bytes a move settles on its destination's ledger at once.
const COPY_SLAB_BYTES: u64 = 64 * 1024 * 1024;

// The room a final move's copy across filesystems takes on the disk of the
// destination, a root's: booked on that root's ledger before the first
// byte is written, judged as a start is, and settled as the copy lands.
// What was booked and did not land goes back when the move ends, however
// it ends. A rename across one filesystem takes no room and books nothing.
struct CopyRoom {
    capacity: Arc<crate::operations::StorageCapacity>,
    root: crate::operations::StorageRoot,
    reserve: u64,
    job_id: JobId,
    // Which sources copy: the working directory's entries when it lies on
    // another filesystem, and the staging directory's when it does too.
    working_copies: bool,
    staging_copies: bool,
    // Booked and not yet landed, and copied and not yet settled.
    booked: std::sync::atomic::AtomicU64,
    copied: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    booked_hook: std::sync::Mutex<Option<MoveHook>>,
}

impl CopyRoom {
    // The room a move from `working_dir` and `staging_dir` into a
    // destination made in `landing` copies into: none when every source
    // lies on the destination's filesystem, or one not known to differ, or
    // when the destination lies on no root's disk, whose writes no ledger
    // books. A working directory under the intermediate root is judged by
    // that root's device, and a staging directory made under the
    // destination's folder by that folder's, as the job's staging choice
    // judged them: no look for either. Any other is looked at off the loop.
    async fn of(
        capacity: &Arc<crate::operations::StorageCapacity>,
        (reserve, job_id): (u64, JobId),
        (intermediate_dir, working_dir): (&Location, &Location),
        staging_dir: Option<&Location>,
        landing: &Location,
    ) -> Option<Arc<Self>> {
        let working = if working_dir.lies_in(intermediate_dir) {
            intermediate_dir
        } else {
            working_dir
        };
        let working_copies = !capacity.same_filesystem(working, landing).await;
        let staging_copies = match staging_dir {
            Some(staging) if !staging.lies_in(landing) => {
                !capacity.same_filesystem(staging, landing).await
            }
            _ => false,
        };
        if !working_copies && !staging_copies {
            return None;
        }
        let Some(weaver_server_disk::operations::room_wait::Disk::Root(root)) =
            weaver_server_disk::operations::room_wait::Disk::look_up(capacity, landing).await
        else {
            return None;
        };
        Some(Arc::new(Self {
            capacity: Arc::clone(capacity),
            root,
            reserve,
            job_id,
            working_copies,
            staging_copies,
            booked: std::sync::atomic::AtomicU64::new(0),
            copied: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            booked_hook: std::sync::Mutex::new(None),
        }))
    }

    // What of the delivery the copy writes: the entries of each source
    // that copies.
    fn bytes_to_copy(
        &self,
        validation: &DeliverySourceValidation,
        working_dir: &Location,
        staging_dir: Option<&Location>,
    ) -> u64 {
        let under = |root: &Location| {
            validation
                .root_entry_bytes
                .iter()
                .filter(|(path, _)| path.above().is_some_and(|parent| parent == *root))
                .fold(0u64, |sum, (_, bytes)| sum.saturating_add(*bytes))
        };
        let working = if self.working_copies {
            under(working_dir)
        } else {
            0
        };
        let staging = match staging_dir {
            Some(staging) if self.staging_copies => under(staging),
            _ => 0,
        };
        working.saturating_add(staging)
    }

    // `bytes` are booked on the destination's ledger, judged by a fresh
    // reading above the reserve, less the room promised beside the ledger
    // there, as a start is. The room this job was let go on from a wait is
    // its own: it is not held against it, and once booked it counts on the
    // ledger only, so a start judged there counts it once. `Err` names what
    // the move needs the disk to show free to go on, the reserve with it,
    // when they do not fit. A disk with no fresh reading, or one too small
    // ever to hold them above the reserve, has them promised unjudged and
    // the move goes on, as it did before it booked.
    fn book(&self, bytes: u64) -> Result<(), u64> {
        use weaver_server_disk::operations::disk::{DiskLedger, StartBooking, StartPart};
        use weaver_server_disk::operations::room_wait::{Disk, Waiter};
        if bytes == 0 {
            return Ok(());
        }
        let capacity = &*self.capacity;
        let promises = capacity.promises();
        let own = promises.remove(Waiter::Usenet, self.job_id);
        if let Some(own) = own.clone() {
            promises.insert_ledgered(Waiter::Usenet, self.job_id, own);
        }
        let disk = Disk::Root(self.root);
        let held = promises.off_ledger(&disk, disk.device(capacity).as_ref());
        let ledger = capacity.ledger(self.root);
        let reader = capacity.reader(self.root);
        let part = StartPart {
            judge: ledger,
            reader: &reader,
            fresh: capacity.fresh(self.root),
            held,
            promise: ledger,
            need: bytes,
            // A move books the room its copy writes, as a write does: it
            // takes room a job held for a full disk waits for, as a write
            // may, and a move let go from its own hold waits for nothing.
            waiters: false,
        };
        match DiskLedger::book_start_on(&[part], self.reserve) {
            StartBooking::Booked => {}
            StartBooking::Short { .. } => {
                if let Some(own) = own {
                    promises.insert(Waiter::Usenet, self.job_id, own);
                }
                return Err(bytes.saturating_add(self.reserve));
            }
            StartBooking::TooLarge { .. } | StartBooking::Unread => ledger.promise(bytes),
        }
        self.booked
            .store(bytes, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    // `bytes` more of the copy landed: settled a slab at a time.
    fn copied(&self, bytes: u64) {
        let pending = self
            .copied
            .fetch_add(bytes, std::sync::atomic::Ordering::AcqRel)
            .saturating_add(bytes);
        if pending >= COPY_SLAB_BYTES {
            self.settle(self.copied.swap(0, std::sync::atomic::Ordering::AcqRel));
        }
    }

    // `bytes` copied land on the ledger: what was booked for them as
    // promised, any past the booking as landed unpromised.
    fn settle(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let before = self
            .booked
            .try_update(
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
                |left| Some(left.saturating_sub(bytes)),
            )
            .unwrap_or(0);
        let promised = before.min(bytes);
        self.capacity
            .ledger(self.root)
            .landed(promised, bytes - promised);
    }

    // The move ended: what it copied is settled and what it booked and did
    // not write goes back.
    fn finish(&self) {
        self.settle(self.copied.swap(0, std::sync::atomic::Ordering::AcqRel));
        self.capacity
            .ledger(self.root)
            .release(self.booked.swap(0, std::sync::atomic::Ordering::AcqRel));
    }
}

// The booking a running move holds, finished as the move ends: returned,
// failed, or dropped unfinished.
struct CopyBooking(Arc<CopyRoom>);

impl Drop for CopyBooking {
    fn drop(&mut self) {
        self.0.finish();
    }
}

// A test's devices that differ are filesystems a rename cannot cross.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) static COPY_ACROSS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

fn move_path_through(
    renames: Option<&Renames>,
    src: &Location,
    dst: &Location,
    source_bytes: u64,
    phase_counters: Arc<PhaseCounters>,
) -> Result<MoveTally, EntryNotMoved> {
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    let placing = if COPY_ACROSS.load(Ordering::Acquire) {
        Placing::AcrossTestDevices
    } else {
        Placing::ByName
    };
    #[cfg(not(any(test, feature = "pipeline-test-fixtures")))]
    let placing = Placing::ByName;
    let room = renames.and_then(|renames| renames.room.as_deref());
    move_path_through_using(
        renames,
        src,
        dst,
        source_bytes,
        phase_counters,
        placing,
        |src, dst, counters| match room {
            Some(room) => move_path_by_copy(src, dst, &mut |copied| {
                counters
                    .completed_bytes
                    .fetch_add(copied, Ordering::Relaxed);
                room.copied(copied);
                Ok(())
            }),
            None => move_path_with_copy_fallback(src, dst, counters),
        },
    )
}

pub fn move_path_through_using<C>(
    renames: Option<&Renames>,
    src: &Location,
    dst: &Location,
    source_bytes: u64,
    phase_counters: Arc<PhaseCounters>,
    placing: Placing,
    copy: C,
) -> Result<MoveTally, EntryNotMoved>
where
    C: FnOnce(&Location, &Location, &PhaseCounters) -> std::io::Result<u32>,
{
    move_path_with_safe_rename_or_copy_fallback_using(
        src,
        dst,
        source_bytes,
        phase_counters,
        |src, dst| {
            Ok(match renames {
                Some(renames) => renames.place(src, dst, placing),
                None => place_for_delivery(Disk::local(), src, dst, placing),
            }?)
        },
        copy,
    )
}

// The one place a move's copy is decided: the step by name says whether
// only a copy can place the entry, and the copy then runs here, on the
// mover's thread, reporting each file as it lands and how many it copied.
pub fn move_path_with_safe_rename_or_copy_fallback_using<R, C>(
    src: &Location,
    dst: &Location,
    source_bytes: u64,
    phase_counters: Arc<PhaseCounters>,
    rename: R,
    copy: C,
) -> Result<MoveTally, EntryNotMoved>
where
    R: FnOnce(&Location, &Location) -> std::io::Result<Placement>,
    C: FnOnce(&Location, &Location, &PhaseCounters) -> std::io::Result<u32>,
{
    match rename(src, dst) {
        Ok(Placement::Placed(by)) => {
            if source_bytes > 0 {
                phase_counters
                    .completed_bytes
                    .fetch_add(source_bytes, Ordering::Relaxed);
            }
            Ok(MoveTally::placed(by))
        }
        Ok(Placement::Copy {
            why,
            error: rename_err,
        }) => match copy(src, dst, &phase_counters) {
            Ok(files) => Ok(MoveTally::copied(files, why)),
            Err(copy_err) => Err(EntryNotMoved::Copy {
                step: rename_err,
                copy: copy_err,
            }),
        },
        Err(rename_err) => Err(EntryNotMoved::Step(rename_err)),
    }
}

// Why an entry did not move.
#[derive(Debug)]
pub enum EntryNotMoved {
    // The step by name failed with an error a copy cannot mend, so none was
    // tried.
    Step(std::io::Error),
    // Only a copy could place it, for the error of `step`, and the copy
    // failed.
    Copy {
        step: std::io::Error,
        copy: std::io::Error,
    },
    // Part of it could not be read.
    Unread(SourceUnread),
    // The copy cut short that holds its name could not be cleared.
    NameNotCleared(std::io::Error),
    // Its name in the destination, or one inside it, is held by something
    // that is no copy of it. Both stay where they are.
    NameHeld(NameHeld),
}

// The name another entry holds in the destination.
#[derive(Debug)]
pub struct NameHeld {
    pub name: Location,
    error: std::io::Error,
}

impl NameHeld {
    fn at(name: &Location) -> EntryNotMoved {
        EntryNotMoved::NameHeld(Self {
            name: name.clone(),
            error: std::io::Error::from(std::io::ErrorKind::AlreadyExists),
        })
    }
}

impl EntryNotMoved {
    // The error that stopped it.
    pub fn cause(&self) -> &std::io::Error {
        match self {
            Self::Step(error)
            | Self::Copy { copy: error, .. }
            | Self::Unread(SourceUnread { error, .. })
            | Self::NameHeld(NameHeld { error, .. })
            | Self::NameNotCleared(error) => error,
        }
    }

    fn into_cause(self) -> std::io::Error {
        match self {
            Self::Step(error)
            | Self::Copy { copy: error, .. }
            | Self::Unread(SourceUnread { error, .. })
            | Self::NameHeld(NameHeld { error, .. })
            | Self::NameNotCleared(error) => error,
        }
    }

    // The error of the copy, when one was tried.
    fn copy_error(&self) -> Option<&std::io::Error> {
        match self {
            Self::Copy { copy, .. } => Some(copy),
            Self::Step(_) | Self::Unread(_) | Self::NameNotCleared(_) | Self::NameHeld(_) => None,
        }
    }

    // Whether any error of it, the step's or the copy's, is one `is` names.
    fn any(&self, is: fn(&std::io::Error) -> bool) -> bool {
        match self {
            Self::Copy { step, copy } => is(step) || is(copy),
            Self::Step(error)
            | Self::Unread(SourceUnread { error, .. })
            | Self::NameHeld(NameHeld { error, .. })
            | Self::NameNotCleared(error) => is(error),
        }
    }
}

impl std::fmt::Display for EntryNotMoved {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Step(error) => write!(formatter, "rename failed: {error}"),
            Self::Copy { step, copy } => {
                write!(formatter, "rename failed: {step}; copy failed: {copy}")
            }
            Self::Unread(unread) => unread.fmt(formatter),
            Self::NameNotCleared(error) => write!(
                formatter,
                "the interrupted copy at the destination was not cleared: {error}"
            ),
            Self::NameHeld(held) => write!(
                formatter,
                "another file holds its name at the destination: {}",
                held.name
            ),
        }
    }
}

// Whether a failed job's staged delivery went back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedReturn {
    // Everything is in the working directory, and the staging directory is
    // gone.
    Whole,
    // This many entries stay staged: other files hold their names.
    Left { entries: u32 },
}

// The release of a failed job's working directory. Each step runs whatever
// came of the other.
#[derive(Debug)]
pub struct FailedRelease {
    // The staged delivery's way back. On an error the staging directory
    // keeps what had not moved.
    pub returned: std::io::Result<StagedReturn>,
    // The working directory giving up what is not delivered.
    pub freed: std::io::Result<()>,
}

// A failed job keeps what it delivered in its working directory, as it
// does on one device: what its staging directory holds goes back there,
// joining the directories both hold, and the staging directory goes once it
// is empty. The marker and the chunk directory are the staging directory's
// own.
// The working directory is released whether or not the delivery made it
// back whole: what stays in the staging directory is still the job's, and
// stays there while the job has a record.
pub(crate) fn release_failed_delivery(
    root: &Location,
    working_dir: &Location,
    staging: Option<&Location>,
    job_id: JobId,
) -> FailedRelease {
    release_failed_delivery_using(
        root,
        working_dir,
        staging,
        job_id,
        move_path_with_safe_rename_or_copy_fallback,
    )
}

pub fn release_failed_delivery_using<M>(
    root: &Location,
    working_dir: &Location,
    staging: Option<&Location>,
    job_id: JobId,
    move_entry: M,
) -> FailedRelease
where
    M: Fn(&Location, &Location, u64, Arc<PhaseCounters>) -> Result<MoveTally, EntryNotMoved>,
{
    let returned = staging.map_or(Ok(StagedReturn::Whole), |staging| {
        return_staged_delivery_using(staging, working_dir, move_entry)
    });
    let freed = release_failed_working_dir(root, working_dir, job_id);
    FailedRelease { returned, freed }
}

pub fn return_staged_delivery_using<M>(
    staging: &Location,
    working_dir: &Location,
    move_entry: M,
) -> std::io::Result<StagedReturn>
where
    M: Fn(&Location, &Location, u64, Arc<PhaseCounters>) -> Result<MoveTally, EntryNotMoved>,
{
    let entries = match Disk::local().list_blocking(staging) {
        Err(error) if error.cause() == Cause::NotFound => return Ok(StagedReturn::Whole),
        result => result?,
    };
    let counters = Arc::new(PhaseCounters::default());
    let mut left = 0u32;
    for entry in entries {
        let entry = entry?;
        let name = entry.name();
        if is_staging_own(&name) {
            continue;
        }
        let (from, to) = (&*entry.at(), working_dir.join(&name));
        if Disk::local().stat_entry_blocking(&to).is_ok() {
            let joined = merge_delivered_dir(
                None,
                from,
                &to,
                Arc::clone(&counters),
                &mut CutShort::default(),
                NameTaken::SettleCopy,
            )
            .map_err(EntryNotMoved::into_cause)?;
            if let Some(joined) = joined {
                left = left.saturating_add(joined.left);
                continue;
            }
            match settle_copy(from, &to)? {
                CopySettled::NameFree => {}
                CopySettled::Finished => continue,
                CopySettled::NotACopy => {
                    left = left.saturating_add(1);
                    continue;
                }
            }
        }
        let bytes = entry.stat_blocking().map_or(0, |look| look.len);
        move_entry(from, &to, bytes, Arc::clone(&counters)).map_err(EntryNotMoved::into_cause)?;
    }
    if left == 0 {
        left = remove_emptied_staging(staging)?;
    }
    Ok(match left {
        0 => StagedReturn::Whole,
        entries => StagedReturn::Left { entries },
    })
}

// What a staging directory holds that is its own, not the job's delivery.
fn is_staging_own(name: &std::ffi::OsStr) -> bool {
    name == WORKING_DIR_MARKER || name == ".weaver-chunks"
}

// Removes a staging directory whose delivery has left it. One that still
// holds any of it stays whole; how many such entries there are is the
// answer.
pub fn remove_emptied_staging(staging: &Location) -> std::io::Result<u32> {
    let disk = Disk::local();
    let gone = |result: Result<(), DiskError>| match result {
        Err(error) if error.cause() == Cause::NotFound => Ok(()),
        result => result,
    };
    let entries = match disk.list_blocking(staging) {
        Err(error) if error.cause() == Cause::NotFound => return Ok(0),
        result => result?,
    };
    let mut left = 0u32;
    for entry in entries {
        if !is_staging_own(&entry?.name()) {
            left = left.saturating_add(1);
        }
    }
    if left > 0 {
        return Ok(left);
    }
    gone(disk.remove_dir_all_blocking(&staging.join(".weaver-chunks")))?;
    gone(disk.remove_file_blocking(&staging.join(WORKING_DIR_MARKER)))?;
    // Never with what it holds: an entry that came since stops it.
    gone(disk.remove_dir_blocking(staging))?;
    Ok(0)
}

// What stood under a name that a file was to take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopySettled {
    // A copy of the file cut short, now removed: the name is free.
    NameFree,
    // A copy of the whole file: the file it was copied from is removed.
    Finished,
    // Anything else, which stays, as the file does.
    NotACopy,
}

// Settles what stands at `copy`, the name `whole` is to take. All of `whole`
// there is a move of it stopped before its source was removed. Only its
// start there is a name reserved for a rename that a kill stopped, which is
// empty, or a copy that an earlier version wrote under the file's own name:
// removing the shorter of the two loses nothing. What a stopped copy left
// under its own name goes with it.
fn settle_copy(whole: &Location, copy: &Location) -> std::io::Result<CopySettled> {
    let disk = Disk::local();
    clear_unfinished_copy(copy)?;
    let (whole_look, copy_look) = (
        disk.stat_entry_blocking(whole)?,
        disk.stat_entry_blocking(copy)?,
    );
    let file = |look: &Stat| look.is_plain_file() && !look.redirects;
    if !file(&whole_look)
        || !file(&copy_look)
        || copy_look.len > whole_look.len
        || !starts_with_file(whole, copy)?
    {
        return Ok(CopySettled::NotACopy);
    }
    if copy_look.len == whole_look.len {
        disk.remove_file_blocking(whole)?;
        return Ok(CopySettled::Finished);
    }
    disk.remove_file_blocking(copy)?;
    Ok(CopySettled::NameFree)
}

// Whether the file at `whole` starts with every byte of the one at `start`.
fn starts_with_file(whole: &Location, start: &Location) -> std::io::Result<bool> {
    const READ_BYTES: usize = 256 * 1024;
    let disk = Disk::local();
    let whole = disk.open_blocking(whole, OpenMode::Read)?;
    let start = disk.open_blocking(start, OpenMode::Read)?;
    let (mut expected, mut found) = (vec![0u8; READ_BYTES], vec![0u8; READ_BYTES]);
    let mut offset = 0u64;
    loop {
        let read = match start.read_at(offset, &mut found) {
            Ok(0) => return Ok(true),
            Ok(read) => read,
            Err(error) if error.io().kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        match whole.read_exact_at(offset, &mut expected[..read]) {
            Ok(()) if expected[..read] == found[..read] => {}
            Ok(()) => return Ok(false),
            Err(error) if error.io().kind() == std::io::ErrorKind::UnexpectedEof => {
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        }
        offset = offset.saturating_add(read as u64);
    }
}

// A folder itself, and not a link or, on Windows, any other reparse point.
fn real_folder(look: &Stat) -> bool {
    look.is_folder() && !look.redirects
}

// The first half of a file, as a copy that ran out of room had read it.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
fn read_half(at: &Location) -> Result<Vec<u8>, DiskError> {
    let file = Disk::local().open_blocking(at, OpenMode::Read)?;
    let look = file.stat()?;
    if !look.is_plain_file() {
        return Err(std::io::Error::from(std::io::ErrorKind::IsADirectory).into());
    }
    let mut bytes = vec![0; usize::try_from(look.len / 2).unwrap_or(usize::MAX)];
    file.read_exact_at(0, &mut bytes)?;
    Ok(bytes)
}

// What becomes of an entry whose name another entry holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NameTaken {
    // It stays where it is.
    Stays,
    // It takes the name from a part of itself, and goes when all of it is
    // there already; under anything else it stays.
    SettleCopy,
    // The same, but it is still to be delivered: under anything else the
    // move fails with the name.
    Lands,
}

// Two directories joined.
#[derive(Debug, Default)]
struct Joined {
    tally: MoveTally,
    // How many entries stay in the source: other entries hold their names.
    left: u32,
}

// The names in the destination whose copy found no room, and which no entry
// has taken since.
#[derive(Debug, Default)]
struct CutShort {
    // Before the wait this move goes on from.
    before: HashSet<Location>,
    // In this attempt.
    now: HashSet<Location>,
}

impl CutShort {
    // The copy to `name` found no room.
    fn cut(&mut self, name: &Location) {
        self.before.remove(name);
        self.now.insert(name.clone());
    }

    // An entry stands whole at `name`.
    fn landed(&mut self, name: &Location) {
        self.before.remove(name);
        self.now.remove(name);
    }
}

// Move what `src` holds into `dst` when both are real directories, entry by
// entry, a directory both hold joined the same way. An entry whose name is
// already taken in `dst` goes as `taken` says, but one whose copy found no
// room before the wait: it is still to be delivered, so anything else there
// fails the join. What moved and what stays, or None when they were no
// directories to join.
fn merge_delivered_dir(
    renames: Option<&Renames>,
    src: &Location,
    dst: &Location,
    phase_counters: Arc<PhaseCounters>,
    cut_short: &mut CutShort,
    taken: NameTaken,
) -> Result<Option<Joined>, EntryNotMoved> {
    let real_dir = |path: &Location| match Disk::local().stat_entry_blocking(path) {
        Ok(look) => Ok(real_folder(&look)),
        Err(error) if error.cause() == Cause::NotFound => Ok(false),
        Err(error) => Err(EntryNotMoved::Unread(SourceUnread::at(path)(error))),
    };
    if !real_dir(src)? || !real_dir(dst)? {
        return Ok(None);
    }
    let mut joined = Joined::default();
    let unread = |error| EntryNotMoved::Unread(SourceUnread::at(src)(error));
    for entry in Disk::local().list_blocking(src).map_err(unread)? {
        let entry = entry.map_err(unread)?;
        let (from, to) = (entry.at(), dst.join(entry.name()));
        if Disk::local().stat_entry_blocking(&to).is_ok() {
            if let Some(inner) = merge_delivered_dir(
                renames,
                &from,
                &to,
                Arc::clone(&phase_counters),
                cut_short,
                taken,
            )? {
                joined.tally.add(inner.tally);
                joined.left = joined.left.saturating_add(inner.left);
                continue;
            }
            let fell_short = cut_short.before.contains(&to);
            let settled = match taken {
                NameTaken::Stays if !fell_short => CopySettled::NotACopy,
                NameTaken::Stays | NameTaken::SettleCopy | NameTaken::Lands => {
                    settle_copy(&from, &to).map_err(EntryNotMoved::NameNotCleared)?
                }
            };
            match settled {
                CopySettled::NameFree => {}
                CopySettled::Finished => {
                    cut_short.landed(&to);
                    continue;
                }
                CopySettled::NotACopy if fell_short => return Err(NameHeld::at(&to)),
                CopySettled::NotACopy => {
                    joined.left = joined.left.saturating_add(1);
                    continue;
                }
            }
        }
        let bytes = entry
            .stat_blocking()
            .ok()
            .filter(Stat::is_plain_file)
            .map_or(0, |look| look.len);
        let moved = move_path_through(renames, &from, &to, bytes, Arc::clone(&phase_counters));
        joined.tally.add(moved.inspect_err(|failure| {
            if failure
                .copy_error()
                .is_some_and(crate::operations::is_out_of_space)
            {
                cut_short.cut(&to);
            }
        })?);
        cut_short.landed(&to);
    }
    let _ = Disk::local().remove_dir_blocking(src);
    Ok(Some(joined))
}

// Whether the entry at `src` was not delivered into `dest` because a name in
// it is none the destination takes. A share and Windows say so themselves;
// FAT, exFAT and NTFS mounted elsewhere answer that an argument was wrong,
// which is about the name when what is left of the entry holds one those
// filesystems refuse: what was delivered has left it.
pub async fn name_refused(src: &Location, dest: &Location, copy_err: &std::io::Error) -> bool {
    fn unfit(at: &Location) -> bool {
        at.file_name().is_some_and(|name| {
            !weaver_graph::names::keeps(&name.to_string_lossy(), weaver_graph::NameRules::Windows)
        }) || (Disk::local()
            .stat_entry_blocking(at)
            .is_ok_and(|look| real_folder(&look))
            && Disk::local()
                .list_blocking(at)
                .is_ok_and(|entries| entries.flatten().any(|entry| unfit(&entry.at()))))
    }
    match copy_err.kind() {
        std::io::ErrorKind::InvalidFilename => true,
        std::io::ErrorKind::InvalidInput if copy_err.raw_os_error().is_some() => {
            let (src, dest) = (src.clone(), dest.clone());
            weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
                use weaver_server_disk::operations::disk::{NameRules, name_rules};
                match name_rules(&dest) {
                    NameRules::Portable => false,
                    NameRules::Windows => unfit(&src),
                }
            })
            .await
            .unwrap_or(false)
        }
        _ => false,
    }
}

// What an entry whose copy found no room still has to deliver: the bytes
// left under it, since a copy takes each file out of the source as it
// lands. An entry whose rename was refused for room copied nothing and took
// nothing out, so it adds nothing to what the move waits for. What cannot
// be read cannot be measured, which is never nothing.
pub async fn left_to_copy(src: &Location, copy_err: &std::io::Error) -> Result<u64, SourceUnread> {
    if !crate::operations::is_out_of_space(copy_err) {
        return Ok(0);
    }
    left_under(src).await
}

// The bytes of the files under `src`.
async fn left_under(src: &Location) -> Result<u64, SourceUnread> {
    fn under(
        look: Result<Stat, DiskError>,
        at: &dyn Fn() -> Location,
    ) -> Result<u64, SourceUnread> {
        let look = match look {
            // Gone since it was listed: nothing of it is left.
            Err(error) if error.cause() == Cause::NotFound => return Ok(0),
            Err(error) => return Err(SourceUnread::at(&at())(error)),
            Ok(look) => look,
        };
        if look.is_plain_file() {
            return Ok(look.len);
        }
        if !look.is_folder() {
            return Ok(0);
        }
        let folder = at();
        let mut sum = 0u64;
        for entry in Disk::local()
            .list_blocking(&folder)
            .map_err(SourceUnread::at(&folder))?
        {
            let entry = entry.map_err(SourceUnread::at(&folder))?;
            let left = under(entry.stat_blocking(), &|| entry.at().into_owned())?;
            sum = sum.saturating_add(left);
        }
        Ok(sum)
    }
    let measured = src.clone();
    weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
        under(Disk::local().stat_entry_blocking(&measured), &|| {
            measured.clone()
        })
    })
    .await
    .map_err(|error| SourceUnread::at(src)(std::io::Error::from(error).into()))?
}

// Moves an entry whose name the destination already holds: as a move goes on
// after a wait for room or a restart, or as the working directory meets what
// the staging directory delivered. Two directories are joined. A file goes
// as `taken` says, but one whose own copy found no room before the wait is
// still to be delivered. None when it stays where it is.
fn move_entry_whose_name_is_taken(
    renames: Option<&Renames>,
    src: &Location,
    dst: &Location,
    source_bytes: u64,
    phase_counters: Arc<PhaseCounters>,
    cut_short: &mut CutShort,
    taken: NameTaken,
) -> Result<Option<MoveTally>, EntryNotMoved> {
    let fell_short = cut_short.before.contains(dst);
    let joined = merge_delivered_dir(
        renames,
        src,
        dst,
        Arc::clone(&phase_counters),
        cut_short,
        match taken {
            NameTaken::Stays if fell_short => NameTaken::SettleCopy,
            taken => taken,
        },
    )?;
    if let Some(joined) = joined {
        return if taken == NameTaken::Lands && joined.left > 0 {
            Err(NameHeld::at(dst))
        } else {
            Ok(Some(joined.tally))
        };
    }
    if taken == NameTaken::Stays && !fell_short {
        return Ok(None);
    }
    let tally = match settle_copy(src, dst).map_err(EntryNotMoved::NameNotCleared)? {
        CopySettled::NotACopy if taken == NameTaken::Lands || fell_short => {
            return Err(NameHeld::at(dst));
        }
        CopySettled::NotACopy => return Ok(None),
        CopySettled::Finished => MoveTally::default(),
        CopySettled::NameFree => move_path_through(renames, src, dst, source_bytes, phase_counters)
            .inspect_err(|failure| {
                if failure
                    .copy_error()
                    .is_some_and(crate::operations::is_out_of_space)
                {
                    cut_short.cut(dst);
                }
            })?,
    };
    cut_short.landed(dst);
    Ok(Some(tally))
}

// Moves one entry of the delivered set to a name the destination does not
// hold.
fn move_delivered_entry(
    renames: Option<&Renames>,
    src: &Location,
    dst: &Location,
    source_bytes: u64,
    phase_counters: Arc<PhaseCounters>,
) -> Result<MoveTally, EntryNotMoved> {
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    {
        if SOURCE_UNREADABLE_ONCE.lock().unwrap().remove(src) {
            return Err(EntryNotMoved::Copy {
                step: std::io::Error::from(std::io::ErrorKind::CrossesDevices),
                copy: std::io::Error::from_raw_os_error(5),
            });
        }
        let refused = NO_ROOM_ONCE.lock().unwrap().remove(src);
        let mut room = DESTINATION_ROOM.lock().unwrap();
        match room.as_mut() {
            Some(left) if *left > 0 && !refused => *left -= 1,
            None if !refused => {}
            _ => {
                // The copy writes until the disk is full, then removes what
                // it wrote, as the copy that stands in for a rename does.
                if Disk::local().stat_entry_blocking(dst).is_err()
                    && let Ok(bytes) = read_half(src)
                    && let Ok(copy) = unfinished_copy(dst)
                {
                    let _ = Disk::local()
                        .open_blocking(&copy, OpenMode::CreateNew)
                        .and_then(|file| file.write_all_at(0, &bytes));
                    if !PARTIAL_STAYS.load(Ordering::Acquire) {
                        let _ = Disk::local().remove_file_blocking(&copy);
                    }
                }
                return Err(EntryNotMoved::Copy {
                    step: std::io::Error::from(std::io::ErrorKind::CrossesDevices),
                    copy: std::io::Error::from(std::io::ErrorKind::StorageFull),
                });
            }
        }
    }
    move_path_through(renames, src, dst, source_bytes, phase_counters)
}

pub async fn validate_script_move_destination(
    db: crate::Database,
    context: crate::post_processing::runner::JobExecutionContext,
    expected: &Location,
) -> Result<(), MoveToCompleteFailure> {
    // A missing directory is an operational failure, not unsafe content.
    if let Err(error) = Disk::local().stat_entry(expected.clone()).await
        && error.cause() == Cause::NotFound
    {
        return Err(MoveToCompleteFailure::Operational(
            MoveFault::ScriptDirectoryMissing(expected.clone()),
        ));
    }
    let path = expected.clone();
    let validated = weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
        crate::post_processing::effects::validate_directory(&db, &context, &path)
    })
    .await
    .map_err(|error| MoveToCompleteFailure::Operational(MoveFault::ScriptCheckEnded(error)))?
    .map_err(|fault| MoveToCompleteFailure::Security(UnsafeDelivery::ScriptDirectory(fault)))?;
    if validated != *expected {
        return Err(MoveToCompleteFailure::Security(
            UnsafeDelivery::ScriptDirectoryChanged,
        ));
    }
    Ok(())
}

// Waits for the moving row to commit. A write that failed, or a writer
// lane that closed before running it, fails the move before any file has
// left the working directory, and the still-empty claim is given back.
async fn moving_row_committed(
    durable: tokio::sync::oneshot::Receiver<Result<(), crate::persistence::error::WriteFailed>>,
    dest: Location,
) -> Result<(), MoveToCompleteFailure> {
    let outcome = durable
        .await
        .unwrap_or_else(|_| Err(crate::persistence::error::WriteFailed::WriterClosed));
    if let Err(error) = outcome {
        let _ = Disk::local().remove_dir(dest).await;
        // The database's disk had no room for the row: the job waits for
        // room there and records the move again. Any other failure of the
        // write fails the move.
        let out_of_space = error.out_of_space();
        let not_recorded = MoveNotRecorded(error);
        return Err(if out_of_space {
            MoveToCompleteFailure::RowFull(not_recorded)
        } else {
            MoveToCompleteFailure::Operational(MoveFault::NotRecorded(not_recorded))
        });
    }
    Ok(())
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) type MoveHook = Box<dyn FnOnce(JobId) + Send>;

// Runs once the moving row has committed and before any file moves.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(in crate::pipeline) static FIXTURE_MOVE_HOOKS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<Location, MoveHook>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

// Runs once a move that copies across filesystems has booked its room on
// the destination's disk, before any entry moves.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(in crate::pipeline) static FIXTURE_BOOKED_HOOKS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<Location, MoveHook>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

// A destination that fills: how many more entries it has room for. Each
// entry past that finds no room and leaves nothing of itself there, as the
// copy does, which removes what it wrote.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) static DESTINATION_ROOM: std::sync::Mutex<Option<u32>> = std::sync::Mutex::new(None);

// Sources whose copy finds no room, once each, whatever room the
// destination has: a file too large for what is left where a smaller one
// fits.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) static NO_ROOM_ONCE: std::sync::Mutex<std::collections::BTreeSet<Location>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

// Sources whose copy cannot read them, once each: each stays where it is,
// and nothing of it is left in the destination.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) static SOURCE_UNREADABLE_ONCE: std::sync::Mutex<std::collections::BTreeSet<Location>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

// The copy that finds no room leaves what it wrote in the destination, under
// its own name, as a copy stopped before it could remove it does.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) static PARTIAL_STAYS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

// A disk with no room for the category folder or the job's own: claiming a
// destination finds it full while this is set.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) static CLAIM_FULL: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

// Source folders whose listing fails at the final move: after how many
// entries, and the system's number for the error. Each fails once.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub static SOURCE_LISTING_FAILS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<Location, (usize, i32)>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

// Why a destination could not be claimed.
#[derive(Debug)]
pub enum ClaimFailure {
    // The disk had no room for the folder: the job waits for room on the
    // disk `path` lies on, the nearest folder above it that exists.
    // `quota` says a quota refused it, not the disk.
    Full {
        path: Location,
        why: ClaimFault,
        quota: bool,
    },
    Other(ClaimFault),
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) type SpentHook = Box<dyn FnOnce(&[Location]) + Send>;

// Runs with the consumed inputs once their handles are released and before
// they are removed.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(in crate::pipeline) static FIXTURE_SPENT_HOOKS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<Location, SpentHook>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

// Where a final move delivers: a directory it claimed empty, the one the
// moving row of a job interrupted by a restart names, which already holds
// what moved before the restart, or the one a move that waited for room
// goes on into. A copy takes its name only once it is whole, so what a
// destination holds under an entry's name is that entry whole, the empty
// file a rename reserved it with before a kill, or somebody else's, which
// stays.
enum MoveInto {
    Claimed(Location),
    Resumed(Location),
    // With the names whose copy found no room before the wait.
    Held(Location, HashSet<Location>),
}

// What a delivery folder holds for the move, listed whole before anything
// leaves it, so a folder that cannot be read to its end moves nothing. One
// that is not there holds nothing, unless the scan met entries in it.
fn list_source(
    folder: &Location,
    validation: &DeliverySourceValidation,
) -> Result<Vec<Location>, SourceUnread> {
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    let fails = SOURCE_LISTING_FAILS.lock().unwrap().remove(folder);
    let entries = match Disk::local().list_blocking(folder) {
        Err(error)
            if error.cause() == Cause::NotFound
                && !validation
                    .root_entry_bytes
                    .keys()
                    .any(|entry| entry.above().is_some_and(|parent| parent == *folder)) =>
        {
            return Ok(Vec::new());
        }
        result => result.map_err(SourceUnread::at(folder))?,
    };
    let mut listed = Vec::new();
    for entry in entries {
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        {
            if let Some((after, errno)) = fails
                && after == listed.len()
            {
                return Err(SourceUnread::at(folder)(
                    std::io::Error::from_raw_os_error(errno).into(),
                ));
            }
        }
        listed.push(entry.map_err(SourceUnread::at(folder))?.at().into_owned());
    }
    Ok(listed)
}

// What kept entries of a final move from their destination.
#[derive(Default)]
struct Unmoved {
    // Each entry's, for the log and the job's record.
    failures: Vec<UnmovedEntry>,
    // Which of them is the first that could not be read.
    unread: Option<usize>,
    // Which is the first the destination refused for its name.
    refused: Option<usize>,
    // Whether an entry failed for want of room at the destination, and what
    // those entries hold: what the move needs free to go on.
    full: bool,
    quota: bool,
    needs: u64,
    // What one of those entries holds could not be read, so what the move
    // needs is not known.
    unmeasured: bool,
    // Shared with the worker that joins two directories.
    cut_short: Arc<std::sync::Mutex<CutShort>>,
}

impl Unmoved {
    // `src` failed to move into `dest`. `name` is the name its copy was
    // writing, when that is one name.
    async fn entry(
        &mut self,
        src: &Location,
        dest: &Location,
        name: Option<&Location>,
        failure: EntryNotMoved,
    ) {
        if failure.any(crate::operations::is_out_of_space) {
            self.full = true;
            self.quota |= failure.any(crate::operations::is_quota_exceeded);
            if let Some(copy) = failure.copy_error() {
                if crate::operations::is_out_of_space(copy) {
                    self.needs_room_for(src).await;
                }
                if let Some(name) = name
                    && crate::operations::is_out_of_space(copy)
                {
                    self.cut_short().cut(name);
                }
            }
        }
        let at = self.failures.len();
        if self.refused.is_none()
            && let Some(copy) = failure.copy_error()
            && name_refused(src, dest, copy).await
        {
            self.refused = Some(at);
        }
        if matches!(failure, EntryNotMoved::Unread(_)) {
            self.unread.get_or_insert(at);
        }
        self.failures.push(UnmovedEntry {
            name: entry_name(src).to_string_lossy().into_owned(),
            fault: EntryFault::NotMoved(failure),
        });
    }

    // `src` waits for a staged entry of its name to find room. What it
    // holds is part of what the move needs when the move `copies`.
    async fn waits(&mut self, src: &Location, copies: bool) {
        if copies {
            self.needs_room_for(src).await;
        }
    }

    // The move needs free what `src` still holds.
    async fn needs_room_for(&mut self, src: &Location) {
        match left_under(src).await {
            Ok(bytes) => self.needs = self.needs.saturating_add(bytes),
            Err(unread) => {
                warn!(
                    entry = %src,
                    error = %unread,
                    "could not measure what is left to move"
                );
                self.unmeasured = true;
            }
        }
    }

    fn cut_short(&self) -> std::sync::MutexGuard<'_, CutShort> {
        lock_cut_short(&self.cut_short)
    }

    fn worker(&mut self, src: &Location, error: tokio::task::JoinError) {
        self.failures.push(UnmovedEntry {
            name: entry_name(src).to_string_lossy().into_owned(),
            fault: EntryFault::TaskEnded(error),
        });
    }
}

// The names in the destination that staged entries wait for room to take in
// this attempt, and whether each was being copied there. Kept in one case:
// where the destination tells two cases apart, an entry of the other case
// waits too, and is delivered once the staged one is.
#[derive(Default)]
struct AwaitedNames(HashMap<String, bool>);

impl AwaitedNames {
    fn key(name: &Location) -> String {
        entry_name(name).to_string_lossy().to_lowercase()
    }

    fn note(&mut self, name: &Location, failure: &EntryNotMoved) {
        if failure.any(crate::operations::is_out_of_space) {
            let copies = failure
                .copy_error()
                .is_some_and(crate::operations::is_out_of_space);
            self.0.insert(Self::key(name), copies);
        }
    }

    fn staged_of(&self, name: &Location) -> Option<bool> {
        self.0.get(&Self::key(name)).copied()
    }
}

fn lock_cut_short(names: &std::sync::Mutex<CutShort>) -> std::sync::MutexGuard<'_, CutShort> {
    names
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

// The name of an entry a folder's listing gave, which always has one.
fn entry_name(entry: &Location) -> &std::ffi::OsStr {
    entry.file_name().unwrap_or_default()
}

// What a job hands over, for a final move that fails to tell what of it was
// delivered.
enum Handed {
    // Its graph's: each file it ruled whole, by its name in the delivery.
    Files(Vec<String>),
    // The graph is gone with a restart, and what it ruled was a whole
    // delivery: every file is a whole one.
    Whole,
    // The graph is gone, and which of the files it ruled whole with it.
    Unknown,
}

// Whether a whole file is at `at`, moved there. One of `sources`, the same
// name where the move takes it from, may still hold it: a copy whose source
// was not removed is a whole one when it holds the same bytes, and any other
// file at `at` is not the job's.
fn has_landed(at: &Location, sources: &[Location]) -> bool {
    let disk = Disk::local();
    let file = |look: &Stat| look.is_plain_file() && !look.redirects;
    let Ok(landed) = disk.stat_entry_blocking(at) else {
        return false;
    };
    file(&landed)
        && sources
            .iter()
            .all(|source| match disk.stat_entry_blocking(source) {
                Err(error) => error.cause() == Cause::NotFound,
                Ok(held) => {
                    file(&held)
                        && held.len == landed.len
                        && starts_with_file(source, at).unwrap_or(false)
                }
            })
}

// The file of a delivery's name under `root`.
fn named_under(root: &Location, name: &str) -> Location {
    name.split(['/', '\\'])
        .filter(|part| !part.is_empty())
        .fold(root.clone(), |at, part| at.join(part))
}

// The whole files a failed move from `sources` did not deliver into `dest`,
// by their names in the delivery. `None` when no file someone can use was.
fn not_delivered(handed: Handed, sources: &[Location], dest: &Location) -> Option<HashSet<String>> {
    match handed {
        Handed::Files(names) => {
            let mut usable = false;
            let mut missing = HashSet::new();
            for name in names {
                let held: Vec<Location> = sources
                    .iter()
                    .map(|source| named_under(source, &name))
                    .collect();
                if has_landed(&named_under(dest, &name), &held) {
                    usable |= usable_output(&name);
                } else {
                    missing.insert(name);
                }
            }
            usable.then_some(missing)
        }
        Handed::Whole => usable_file_landed(sources, dest).then(HashSet::new),
        Handed::Unknown => None,
    }
}

// Whether any file under `dest` is one someone can use, moved there from
// `sources`. No link is followed.
fn usable_file_landed(sources: &[Location], dest: &Location) -> bool {
    let mut folders = vec![(dest.clone(), sources.to_vec())];
    while let Some((folder, sources)) = folders.pop() {
        let Ok(entries) = Disk::local().list_blocking(&folder) else {
            continue;
        };
        for entry in entries {
            let Ok(entry) = entry else {
                continue;
            };
            let name = entry.name();
            let held = || sources.iter().map(|source| source.join(&name)).collect();
            match entry.kind_blocking() {
                Ok(EntryKind::Folder) => folders.push((folder.join(&name), held())),
                Ok(EntryKind::File) => {
                    let held: Vec<Location> = held();
                    if usable_output(&name.to_string_lossy())
                        && has_landed(&folder.join(&name), &held)
                    {
                        return true;
                    }
                }
                Ok(EntryKind::Link | EntryKind::Other) | Err(_) => {}
            }
        }
    }
    false
}

// Where a failed move took its files from, and where to.
struct FailedMove {
    job_id: JobId,
    root: Location,
    working_dir: Location,
    staging_dir: Option<Location>,
    dest: Location,
}

impl FailedMove {
    // What the move delivered all the same, which the job ends with when a
    // file of it is one someone can use: the destination is then made the
    // job's output as a finished move's is, and the folders the move took
    // from keep only what did not move. `None` leaves everything as it is.
    fn keep_part(self, handed: Handed) -> Option<PartDelivered> {
        let sources: Vec<Location> = std::iter::once(&self.working_dir)
            .chain(&self.staging_dir)
            .cloned()
            .collect();
        let missing = not_delivered(handed, &sources, &self.dest)?;
        let job_id = self.job_id.0;
        if let Err(error) = runtime_fs::normalize_extracted_tree(&self.dest) {
            warn!(job_id, dir = %self.dest, %error, "could not set the modes of a delivery that is short");
        }
        if let Err(error) = mark_weaver_owned_output_dir(&self.dest, self.job_id) {
            warn!(job_id, dir = %self.dest, %error, "could not mark the output directory of a delivery that is short as Weaver-owned; recursive history cleanup will refuse it");
        }
        let staged = self.staging_dir.filter(|staging| {
            remove_emptied_staging(staging).map_or_else(
                |error| {
                    warn!(job_id, dir = %staging, %error, "failed to remove staging directory after a move that failed");
                    true
                },
                |left| left > 0,
            )
        });
        let chunks = self.working_dir.join(".weaver-chunks");
        if let Err(error) = Disk::local().remove_dir_all_blocking(&chunks)
            && error.cause() != Cause::NotFound
        {
            warn!(job_id, path = %chunks, %error, "failed to remove chunk workspace after a move that failed");
        }
        let release = if staged.is_some() {
            release_working_dir_beside_staging
        } else {
            release_failed_working_dir
        };
        if let Err(error) = release(&self.root, &self.working_dir, self.job_id) {
            warn!(job_id, dir = %self.working_dir, %error, "failed to release the working directory after a move that failed");
        }
        let left_in = Some(self.working_dir)
            .filter(holds_job_files)
            .into_iter()
            .chain(staged)
            .collect();
        Some(PartDelivered { missing, left_in })
    }
}

// Whether a working directory holds anything but its marker. One that cannot
// be read is taken to.
fn holds_job_files(dir: &Location) -> bool {
    match Disk::local().list_blocking(dir) {
        Ok(mut entries) => {
            entries.any(|entry| entry.map_or(true, |entry| *entry.name() != *WORKING_DIR_MARKER))
        }
        Err(error) => error.cause() != Cause::NotFound,
    }
}

// What a final move's task is given.
struct FinalMove {
    job_id: JobId,
    working_dir: Location,
    staging_dir: Option<Location>,
    dest: Location,
    // Answers once the moving row has committed. A resumed move has none:
    // its row was already moving when it was read.
    durable:
        Option<tokio::sync::oneshot::Receiver<Result<(), crate::persistence::error::WriteFailed>>>,
    // The move goes on after a wait for room, not after a restart: the
    // names whose copy found no room before it.
    held: Option<HashSet<Location>>,
    script_validation: Option<(
        crate::Database,
        crate::post_processing::runner::JobExecutionContext,
    )>,
    hold: Option<&'static str>,
    phase_counters: Arc<PhaseCounters>,
    naming: Option<DeliveryNamingPlan>,
    policy_source: DeliveryPolicySource,
    // Consumed inputs whose removal failed: they stay where they are.
    left_behind: HashSet<Location>,
    handed: Handed,
}

#[allow(clippy::too_many_arguments)]
pub async fn run_move_to_complete(
    job_id: JobId,
    working_dir: Location,
    staging_dir: Option<Location>,
    dest: Location,
    phase_counters: Arc<PhaseCounters>,
    naming: Option<DeliveryNamingPlan>,
    policy_source: DeliveryPolicySource,
    left_behind: HashSet<Location>,
    renames: Option<Renames>,
) -> Result<MoveToCompleteResult, MoveToCompleteFailure> {
    let claimed_dest = dest.clone();
    let result = run_move_to_claimed_destination(
        job_id,
        working_dir,
        staging_dir,
        MoveInto::Claimed(dest),
        phase_counters,
        naming,
        policy_source,
        left_behind,
        renames,
    )
    .await;
    // A move that waits for room goes on into its claim, even an empty one.
    if result
        .as_ref()
        .is_err_and(|error| !matches!(error, MoveToCompleteFailure::OutOfSpace { .. }))
    {
        // The actor exclusively created this directory before launching the
        // worker. Remove the abandoned claim only when it is still empty;
        // partial output is deliberately retained for diagnosis and retry.
        let _ = Disk::local().remove_dir(claimed_dest).await;
    }
    result
}

#[allow(clippy::too_many_arguments)]
async fn run_move_to_claimed_destination(
    job_id: JobId,
    working_dir: Location,
    staging_dir: Option<Location>,
    dest: MoveInto,
    phase_counters: Arc<PhaseCounters>,
    naming: Option<DeliveryNamingPlan>,
    policy_source: DeliveryPolicySource,
    // Consumed inputs that could not be removed: they stay in the working
    // directory and are neither scanned nor moved.
    left_behind: HashSet<Location>,
    // The writer of the destination's volume, which makes each rename into
    // it. None for a move made where it is called.
    renames: Option<Renames>,
) -> Result<MoveToCompleteResult, MoveToCompleteFailure> {
    // Whether the destination may already hold entries, and what becomes of
    // an entry of the working directory whose name is taken there. It leaves
    // a name the staging directory filled to what holds it. After a restart
    // nothing says which entries were still to be delivered: with no staging
    // directory each one was, and with one, only its bytes tell an entry's
    // own from the staged one.
    // `again` are the names whose copy found no room before a wait.
    let (dest, resumed, work_taken, again) = match dest {
        MoveInto::Claimed(dest) => (dest, false, NameTaken::Stays, HashSet::new()),
        MoveInto::Resumed(dest) if staging_dir.is_none() => {
            (dest, true, NameTaken::Lands, HashSet::new())
        }
        MoveInto::Resumed(dest) => (dest, true, NameTaken::SettleCopy, HashSet::new()),
        MoveInto::Held(dest, again) => (dest, true, NameTaken::Stays, again),
    };
    let policy = match policy_source {
        DeliveryPolicySource::Job(policy) => policy,
        DeliveryPolicySource::Persisted(database) => Arc::new(
            weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
                database.post_processing_settings()
            })
            .await
            .map_err(|error| MoveToCompleteFailure::Operational(MoveFault::PolicyReadEnded(error)))?
            .map_err(|error| MoveToCompleteFailure::Operational(MoveFault::PolicyUnread(error)))?,
        ),
    };
    let validation = {
        let working_dir = working_dir.clone();
        let staging_dir = staging_dir.clone();
        let policy = Arc::clone(&policy);
        let left_behind = left_behind.clone();
        weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
            validate_delivery_sources(&working_dir, staging_dir.as_ref(), &policy, &left_behind)
        })
        .await
        .map_err(|error| MoveToCompleteFailure::Operational(MoveFault::ScanEnded(error)))?
        .map_err(|failure| match failure {
            ScanFailure::Unread(unread) => MoveToCompleteFailure::Unscanned(unread),
            ScanFailure::Refused(fault) => {
                MoveToCompleteFailure::Security(UnsafeDelivery::Source(fault))
            }
        })?
    };
    phase_counters
        .total_bytes
        .store(validation.total_bytes, Ordering::Relaxed);

    let dest_unread = |source| {
        MoveToCompleteFailure::Operational(MoveFault::DestinationUnread {
            path: dest.clone(),
            source,
        })
    };
    let dest_look = Disk::local()
        .stat_entry(dest.clone())
        .await
        .map_err(dest_unread)?;
    if !real_folder(&dest_look) {
        return Err(MoveToCompleteFailure::Security(
            UnsafeDelivery::DestinationChanged(dest),
        ));
    }
    let mut existing_entries = Disk::local()
        .list(dest.clone())
        .await
        .map_err(dest_unread)?;
    if !resumed
        && existing_entries
            .next()
            .await
            .map_err(dest_unread)?
            .is_some()
    {
        return Err(MoveToCompleteFailure::Security(
            UnsafeDelivery::DestinationFilled(dest),
        ));
    }

    // A move that copies across filesystems books what it copies on the
    // destination's disk before it writes a byte. With no room for it the
    // job waits, as one whose copy found the disk full does, and nothing is
    // written. A resumed move books only what its sources still hold.
    let room = renames.as_ref().and_then(|renames| renames.room.clone());
    let _booking = match room {
        Some(room) => {
            let bytes = room.bytes_to_copy(&validation, &working_dir, staging_dir.as_ref());
            if let Err(needs) = room.book(bytes) {
                return Err(MoveToCompleteFailure::OutOfSpace {
                    why: Box::new(MoveNoRoom::Reserve {
                        dest: dest.clone(),
                        bytes,
                    }),
                    // The folder the destination is made in, whose disk the
                    // booking was judged on: the job waits on that root.
                    path: dest.parent().unwrap_or_else(|| dest.clone()),
                    needs: Some(needs),
                    again: again.into_iter().collect(),
                    quota: false,
                });
            }
            let booking = CopyBooking(Arc::clone(&room));
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            {
                let hook = room.booked_hook.lock().unwrap().take();
                if let Some(hook) = hook {
                    let _ = tokio::task::spawn_blocking(move || hook(job_id)).await;
                }
            }
            Some(booking)
        }
        None => None,
    };

    let mut moved = 0u32;
    // By which step each entry went, but those of an entry that failed.
    let mut tally = MoveTally::default();
    let mut unmoved = Unmoved {
        cut_short: Arc::new(std::sync::Mutex::new(CutShort {
            before: again,
            now: HashSet::new(),
        })),
        ..Unmoved::default()
    };

    // Both folders are listed before anything leaves either.
    let (staged, worked, validation) = {
        let (staging, working) = (staging_dir.clone(), working_dir.clone());
        weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
            let staged = match &staging {
                Some(staging) => list_source(staging, &validation)?,
                None => Vec::new(),
            };
            let worked = list_source(&working, &validation)?;
            Ok((staged, worked, validation))
        })
        .await
        .map_err(|error| MoveToCompleteFailure::Operational(MoveFault::ListingEnded(error)))?
        .map_err(MoveToCompleteFailure::Unread)?
    };

    let mut awaited = AwaitedNames::default();
    for src in staged {
        let file_name = entry_name(&src);
        if file_name == WORKING_DIR_MARKER {
            continue;
        }
        if file_name == ".weaver-chunks" {
            if let Err(error) = Disk::local().remove_dir_all(src.clone()).await
                && error.cause() != Cause::NotFound
            {
                warn!(
                    job_id = job_id.0,
                    path = %src,
                    error = %error,
                    "failed to remove chunk workspace during final move"
                );
            }
            continue;
        }
        let dst = dest.join(file_name);
        let source_bytes = validation.root_entry_bytes.get(&src).copied().unwrap_or(0);
        if resumed
            && Disk::local().stat_entry(dst.clone()).await.is_ok()
            && !runtime_fs::paths_equivalent_for_placement(&src, &dst)
        {
            // Its own move stopped before it was done, or a file that took
            // the name in between.
            let counters = Arc::clone(&phase_counters);
            let (src_fb, dst_fb) = (src.clone(), dst.clone());
            let through = renames.clone();
            let cut_short = Arc::clone(&unmoved.cut_short);
            let placed = weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
                move_entry_whose_name_is_taken(
                    through.as_ref(),
                    &src_fb,
                    &dst_fb,
                    source_bytes,
                    counters,
                    &mut lock_cut_short(&cut_short),
                    NameTaken::Lands,
                )
            })
            .await;
            match placed {
                Ok(Ok(Some(placed))) => {
                    moved += 1;
                    tally.add(placed);
                }
                Ok(Ok(None)) => {}
                Ok(Err(failure)) => {
                    awaited.note(&dst, &failure);
                    unmoved.entry(&src, &dest, None, failure).await;
                }
                Err(join_err) => unmoved.worker(&src, join_err),
            }
            continue;
        }
        let src_fb = src.clone();
        let dst_fb = dst.clone();
        let counters = Arc::clone(&phase_counters);
        let through = renames.clone();
        match weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
            move_delivered_entry(through.as_ref(), &src_fb, &dst_fb, source_bytes, counters)
        })
        .await
        {
            Ok(Ok(placed)) => {
                moved += 1;
                tally.add(placed);
                unmoved.cut_short().landed(&dst);
            }
            Ok(Err(failure)) => {
                awaited.note(&dst, &failure);
                unmoved.entry(&src, &dest, Some(&dst), failure).await;
            }
            Err(join_err) => unmoved.worker(&src, join_err),
        }
    }

    for src in worked {
        let file_name = entry_name(&src);
        if file_name == ".weaver-chunks"
            || file_name == weaver_graph::names::CACHE_DIR
            || file_name == ".weaver-staging"
            || file_name == WORKING_DIR_MARKER
        {
            continue;
        }
        if left_behind.contains(&src) {
            continue;
        }
        let dst = dest.join(file_name);
        let source_bytes = validation.root_entry_bytes.get(&src).copied().unwrap_or(0);
        if let Some(copies) = awaited.staged_of(&dst) {
            // The name is a staged entry's, which waits for room: this one
            // waits with it, and meets it in the destination once it is
            // there.
            unmoved.waits(&src, copies).await;
            continue;
        }
        if Disk::local().stat_entry(dst.clone()).await.is_ok()
            && !runtime_fs::paths_equivalent_for_placement(&src, &dst)
        {
            // A directory the staging directory delivered first, which
            // the working directory also holds delivered files of: they
            // join it, and a name the staging directory already filled
            // keeps what it holds. After a wait or a restart it may also be
            // this entry's own move, stopped before it was done.
            let counters = Arc::clone(&phase_counters);
            let (src_fb, dst_fb) = (src.clone(), dst.clone());
            let through = renames.clone();
            let cut_short = Arc::clone(&unmoved.cut_short);
            let placed = weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
                move_entry_whose_name_is_taken(
                    through.as_ref(),
                    &src_fb,
                    &dst_fb,
                    source_bytes,
                    counters,
                    &mut lock_cut_short(&cut_short),
                    work_taken,
                )
            })
            .await;
            match placed {
                Ok(Ok(Some(placed))) => {
                    moved += 1;
                    tally.add(placed);
                }
                Ok(Ok(None)) => {}
                Ok(Err(failure)) => unmoved.entry(&src, &dest, None, failure).await,
                Err(join_err) => unmoved.worker(&src, join_err),
            }
            continue;
        }
        let src_fb = src.clone();
        let dst_fb = dst.clone();
        let counters = Arc::clone(&phase_counters);
        let through = renames.clone();
        match weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
            move_delivered_entry(through.as_ref(), &src_fb, &dst_fb, source_bytes, counters)
        })
        .await
        {
            Ok(Ok(placed)) => {
                moved += 1;
                tally.add(placed);
                unmoved.cut_short().landed(&dst);
            }
            Ok(Err(failure)) => unmoved.entry(&src, &dest, Some(&dst), failure).await,
            Err(join_err) => unmoved.worker(&src, join_err),
        }
    }

    let Unmoved {
        failures,
        unread,
        refused,
        full,
        quota,
        needs,
        unmeasured,
        cut_short,
    } = unmoved;
    for failure in &failures {
        warn!(job_id = job_id.0, error = %failure, "failed to move entry to complete directory");
    }
    let count = failures.len();
    // The entry whose failure says what became of the move.
    let telling = if full {
        0
    } else {
        unread.or(refused).unwrap_or(0)
    };
    if let Some(first) = failures.into_iter().nth(telling) {
        info!(
            job_id = job_id.0,
            moved,
            ?tally,
            "final move stopped with entries left to move"
        );
        // An entry the destination had no room for: the job waits for room
        // on the destination's disk, and the move goes on from what it left.
        if full {
            // The names cut short before this attempt stay with those cut
            // short in it: one not reached this time is still to replace.
            let CutShort { before, now } = std::mem::take(&mut *lock_cut_short(&cut_short));
            return Err(MoveToCompleteFailure::OutOfSpace {
                path: dest,
                why: Box::new(MoveNoRoom::Entries(EntriesUnmoved { count, first })),
                needs: (!unmeasured && needs > 0).then_some(needs),
                again: before.into_iter().chain(now).collect(),
                quota,
            });
        }
        return Err(match first {
            UnmovedEntry {
                fault: EntryFault::NotMoved(EntryNotMoved::Unread(unread)),
                ..
            } => MoveToCompleteFailure::Unread(unread),
            entry if refused.is_some() => {
                MoveToCompleteFailure::NameRefused(NameRefused { dest, entry })
            }
            first => MoveToCompleteFailure::Operational(MoveFault::Entries(EntriesUnmoved {
                count,
                first,
            })),
        });
    }

    // The delivered tree is the user's Weaver runs as, with the modes its
    // umask gives, whatever the archives it came out of said. Set before any
    // file is renamed, so a move that fails here leaves the names the
    // delivery has.
    let delivered = dest.clone();
    match weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
        runtime_fs::normalize_extracted_tree(&delivered)
    })
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            return Err(MoveToCompleteFailure::Operational(
                MoveFault::OwnershipNotSet {
                    path: dest,
                    source: error,
                },
            ));
        }
        Err(error) => {
            return Err(MoveToCompleteFailure::Operational(
                MoveFault::OwnershipEnded { path: dest, error },
            ));
        }
    }

    // Both delivery routes have landed in `dest` and nothing else will be added
    // to it, so this is the first and only moment the delivered set exists as
    // one directory. Renaming here is still a same-directory rename, and it
    // finishes before the move reports done — everything downstream of the
    // move sees only the final names.
    let renamed_members = match naming {
        Some(naming) => {
            deobfuscate::rename_obfuscated_members(job_id, &dest, &naming, &policy).await
        }
        None => Vec::new(),
    };

    let output_dir = dest.clone();
    match weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
        mark_weaver_owned_output_dir(&output_dir, job_id)
    })
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => warn!(
            job_id = job_id.0,
            dir = %dest,
            error = %error,
            "could not mark complete output directory as Weaver-owned; recursive history cleanup will refuse it"
        ),
        Err(error) => warn!(
            job_id = job_id.0,
            dir = %dest,
            error = %error,
            "output ownership marker worker failed; recursive history cleanup will refuse the directory"
        ),
    }

    if let Some(staging) = staging_dir {
        let emptied = staging.clone();
        match weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
            remove_emptied_staging(&emptied)
        })
        .await
        .unwrap_or_else(|error| Err(std::io::Error::other(error)))
        {
            Ok(0) => {}
            Ok(left) => warn!(
                job_id = job_id.0,
                dir = %staging,
                left,
                "the staging directory keeps what the move did not take; it stays the job's until it can go"
            ),
            Err(error) => warn!(
                job_id = job_id.0,
                dir = %staging,
                error = %error,
                "failed to remove staging directory after move"
            ),
        }
    }

    // The chunk workspace is the job's scratch, and the cache beside it the
    // run's: everything they backed has been published, so they go with the
    // working directory they live in.
    for scratch in [".weaver-chunks", weaver_graph::names::CACHE_DIR] {
        let chunks = working_dir.join(scratch);
        if let Err(error) = Disk::local().remove_dir_all(chunks.clone()).await
            && error.cause() != Cause::NotFound
        {
            warn!(
                job_id = job_id.0,
                path = %chunks,
                error = %error,
                "failed to remove chunk workspace during final move"
            );
        }
    }

    // The marker goes only with the directory. One still holding something
    // the move left, a consumed input that could not be removed, stays the
    // job's: a history delete, or the next start once the job is gone, takes
    // it whole.
    if holds_more_than_marker(working_dir.clone()).await {
        warn!(
            job_id = job_id.0,
            dir = %working_dir,
            "the intermediate directory keeps what could not be removed; it stays the job's until it can go"
        );
    } else {
        let marker_path = working_dir.join(WORKING_DIR_MARKER);
        if let Err(error) = Disk::local().remove_file(marker_path.clone()).await
            && error.cause() != Cause::NotFound
        {
            warn!(
                job_id = job_id.0,
                path = %marker_path,
                error = %error,
                "failed to remove working directory marker during final move"
            );
        }

        if let Err(error) = Disk::local().remove_dir(working_dir.clone()).await
            && error.cause() != Cause::NotFound
        {
            warn!(
                job_id = job_id.0,
                dir = %working_dir,
                error = %error,
                "failed to remove intermediate directory after move"
            );
        }
    }

    Ok(MoveToCompleteResult {
        moved_entries: moved,
        tally,
        renamed_members,
    })
}

// A directory that cannot be read is taken to hold something: its marker
// stays rather than go on a guess.
async fn holds_more_than_marker(dir: Location) -> bool {
    let mut entries = match Disk::local().list(dir).await {
        Ok(entries) => entries,
        Err(error) => return error.cause() != Cause::NotFound,
    };
    loop {
        match entries.next().await {
            Ok(Some(entry)) if *entry.name() == *WORKING_DIR_MARKER => {}
            Ok(None) => return false,
            Ok(Some(_)) | Err(_) => return true,
        }
    }
}

pub fn complete_parent_for_category(
    complete_dir: &Location,
    categories: &[weaver_server_settings::categories::CategoryConfig],
    category: Option<&str>,
) -> Result<Location, weaver_server_settings::categories::CompletionParentError> {
    weaver_server_settings::categories::completion_parent(complete_dir, categories, category)
}

fn complete_destination_candidate(
    parent: &Location,
    dir_name: &str,
    job_id: JobId,
    attempt: u32,
) -> Location {
    parent.join(complete_destination_name(dir_name, job_id, attempt))
}

// The name a delivered folder is claimed under at the given attempt: its own,
// then its own with the job's number, then with a count after that.
pub(crate) fn complete_destination_name(dir_name: &str, job_id: JobId, attempt: u32) -> String {
    let suffix = match attempt {
        0 => return dir_name.to_string(),
        1 => format!(".#{}", job_id.0),
        _ => format!(".#{}.{}", job_id.0, attempt - 1),
    };
    weaver_model::files::path_component_with_suffix(dir_name, &suffix)
}

// Makes the claimed destination of an interrupted move again, in the folder
// it was made in.
async fn make_destination_again(dest: &Location) -> std::io::Result<()> {
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    if CLAIM_FULL.load(Ordering::Acquire) {
        return Err(std::io::Error::from(std::io::ErrorKind::StorageFull));
    }
    Ok(Disk::local().create_dir(dest.clone()).await?)
}

// Every numbered name a destination folder could take is taken. Carried inside
// the i/o error the claim gives, beside what the filesystem refuses.
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("exhausted complete-directory collision suffixes")]
struct NoDestinationNameLeft;

pub async fn claim_complete_destination_path(
    parent: &Location,
    dir_name: &str,
    job_id: JobId,
    reserved: &HashSet<Location>,
) -> std::io::Result<Location> {
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    if CLAIM_FULL.load(Ordering::Acquire) {
        return Err(std::io::Error::from(std::io::ErrorKind::StorageFull));
    }
    Disk::local().create_dir_all(parent.clone()).await?;

    let mut attempt = 0u32;
    loop {
        let candidate = complete_destination_candidate(parent, dir_name, job_id, attempt);
        if !reserved.contains(&candidate) {
            match Disk::local().create_dir(candidate.clone()).await {
                Ok(()) => return Ok(candidate),
                Err(error) if error.cause() == Cause::Exists => {}
                Err(error) => return Err(error.into()),
            }
        }
        attempt = attempt
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other(NoDestinationNameLeft))?;
    }
}

impl Pipeline {
    pub async fn claim_complete_destination(
        &self,
        job_id: JobId,
        dir_name: &str,
        category: Option<&str>,
    ) -> Result<Location, ClaimFailure> {
        let parent = {
            let cfg = self.config.read().await;
            complete_parent_for_category(&self.complete_dir, &cfg.categories, category)
                .map_err(|error| ClaimFailure::Other(ClaimFault::Category(error)))?
        };
        let reserved: HashSet<Location> = self
            .reserved_complete_destinations
            .iter()
            .filter(|(reserved_job_id, _)| **reserved_job_id != job_id)
            .map(|(_, path)| path.clone())
            .collect();
        let error =
            match claim_complete_destination_path(&parent, dir_name, job_id, &reserved).await {
                Ok(dest) => return Ok(dest),
                Err(error) => error,
            };
        if !crate::operations::is_out_of_space(&error) {
            return Err(ClaimFailure::Other(ClaimFault::NotReserved {
                parent,
                source: error,
            }));
        }
        // The folder that could not be made may not exist: the disk to wait
        // on is that of the nearest folder above it that does.
        let mut path = parent.clone();
        while Disk::local().stat_entry(path.clone()).await.is_err() && path.pop() {}
        Err(ClaimFailure::Full {
            path,
            quota: crate::operations::is_quota_exceeded(&error),
            why: ClaimFault::NotReserved {
                parent,
                source: error,
            },
        })
    }

    // Resolves everything the delivery rename pass needs, on this task, before
    // the move worker is spawned.
    //
    // `None` disables the pass. The worker gets an owned plan rather than a
    // handle to pipeline state so the pass cannot reach back into the
    // orchestrator, and so the outbound lookup — the one step that can take
    // seconds — never runs on the orchestrator's own task.
    async fn delivery_naming_plan(
        &self,
        job_id: JobId,
        job_name: &str,
    ) -> Option<DeliveryNamingPlan> {
        let (enabled, srrdb_from_config) = {
            let cfg = self.config.read().await;
            (
                cfg.deobfuscate_delivered_members(),
                cfg.enable_srrdb_lookup(),
            )
        };
        if !enabled {
            return None;
        }
        // The checksum map is only ever read by the lookup, so an operator who
        // never opted in never pays for gathering it.
        let srrdb = srrdb_from_config.then(|| SrrdbInputs {
            base_url: deobfuscate::SRRDB_API_BASE.to_string(),
            crc32_by_member_path: member_crc32_by_path(
                &self.graph_delivery(job_id).unwrap_or_default().files,
            ),
            proxies: self.shared_state.proxy_runtime(),
        });

        Some(DeliveryNamingPlan {
            job_display_name: job_name.to_string(),
            srrdb,
            recovery: self.delivery_recovery_names(job_id),
        })
    }

    // What the job's recovery sets say of its delivered names: read off its
    // graph while it has one, else the one file its row kept by name when
    // its final move began, as `delivered_verdict` falls back.
    fn delivery_recovery_names(&self, job_id: JobId) -> deobfuscate::RecoveryNames {
        match self.graph_jobs.get(&job_id) {
            Some(graph) => recovery_names(graph),
            None => self
                .jobs
                .get(&job_id)
                .and_then(|state| state.delivery_recovery_named.as_deref())
                .map(deobfuscate::RecoveryNames::kept)
                .unwrap_or_default(),
        }
    }

    // Move extracted/completed files from the intermediate working directory
    // to the complete directory, organized by category.
    //
    // Layout: `{complete_dir}/[{category}/]{release title}/`, the title as
    // posted rather than the display name (see
    // [`crate::ingest::completed_folder_name`]).
    // On collision, appends `.#<job_id>` (and a numeric suffix if needed).
    //
    // Uses rename() for same-filesystem moves, falls back to copy+delete for cross-FS.
    pub async fn start_move_to_complete(&mut self, job_id: JobId) -> Result<(), MoveNotStarted> {
        self.start_move_to_complete_held(job_id, None).await
    }

    // [`Self::start_move_to_complete`], the move first holding at the named
    // e2e delay hook. The hold is on the move's own task, so the job stands
    // at `Moving` and nothing else waits on it.
    pub(crate) async fn start_move_to_complete_held(
        &mut self,
        job_id: JobId,
        hold: Option<&'static str>,
    ) -> Result<(), MoveNotStarted> {
        // A job held for room in its move starts it again only when let go.
        if self.inflight_moves.contains(&job_id) || self.held_for_full_disk(job_id) {
            return Ok(());
        }
        if self.shared_state.is_post_processing_paused() {
            if self.jobs.contains_key(&job_id) {
                self.deferred_moves.insert(job_id);
            }
            return Ok(());
        }
        self.deferred_moves.remove(&job_id);

        // The last gate at which every settlement fact is still in hand, and
        // the last at which refusing costs nothing: nothing has moved yet. The
        // census rebuilds the terminal record from what claimed each payload
        // file, and refuses the delivery outright when a file was never
        // delivered and nothing accounts for it.
        self.reconcile_terminal_delivery(job_id)?;
        // Serialize the final-move gate with pause and cancellation acceptance.
        // An intent recorded before this boundary must hold the move.
        self.report_job(job_id);
        let (move_allowed, paused) = self.shared_state.queue.write(|inner| {
            let Some(mut row) = inner.job_mut(job_id) else {
                return crate::pipeline::queue::Change::unchanged((false, false));
            };
            if row.intents.cancelled.is_some() {
                return crate::pipeline::queue::Change::unchanged((false, false));
            }
            if row.intents.paused == Some(true) {
                return crate::pipeline::queue::Change::unchanged((false, true));
            }
            row.report.moving = true;
            crate::pipeline::queue::Change::changed((true, false))
        });
        if !move_allowed {
            if paused {
                self.deferred_moves.insert(job_id);
            }
            return Ok(());
        }
        // Updates accepted while the preceding stage awaited I/O belong to
        // this delivery. Read them after claiming the move boundary and before
        // copying its category, name and naming metadata.
        self.apply_pending_job_update(job_id);

        // The storage adapter relinquishes every handle before completion
        // removes consumed inputs or publishes outputs. Unlinking an open
        // file creates a visible .nfs entry on NFS and can fail on Windows.
        // Paused jobs never reach this ownership boundary.
        let spent = self
            .graph_jobs
            .get_mut(&job_id)
            .map(|graph| graph.release_delivery_files())
            .transpose()?
            .unwrap_or_default();
        // Those closes, and every write before them, go through the volumes'
        // writers. Nothing is removed or moved until the last of them has
        // returned and none failed. The loop does not wait for that here:
        // the delivery steps back, and starts again when the job's mail
        // says the operations returned. One that failed says so in the
        // same mail, after it returned: a refused name skips its member
        // and the delivery is judged again, and anything else fails the
        // job with its own error, once.
        if let Some(barrier) = self
            .graph_jobs
            .get(&job_id)
            .and_then(|graph| graph.disk_barrier())
            && !barrier.passed_or_tell(job_id, &self.graph_runs.written())
        {
            self.moves_awaiting_disk.insert(job_id, barrier);
            self.shared_state
                .queue
                .write(|inner| match inner.job_mut(job_id) {
                    Some(mut row) => {
                        row.report.moving = false;
                        crate::pipeline::queue::Change::changed(())
                    }
                    None => crate::pipeline::queue::Change::unchanged(()),
                });
            return Ok(());
        }
        self.moves_awaiting_disk.remove(&job_id);
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        {
            let hook = FIXTURE_SPENT_HOOKS
                .lock()
                .unwrap()
                .remove(&self.complete_dir);
            if let Some(hook) = hook {
                hook(&spent);
            }
        }
        // A consumed input another process still holds open, or a share that
        // refuses the unlink, is not part of the delivery and costs it
        // nothing: it stays where it is, and the move leaves it there. No
        // retry: the handles Weaver held are already closed, and an outside
        // holder keeps its own for as long as it likes.
        let mut left_behind = HashSet::new();
        for path in spent {
            match Disk::local().remove_file(path.clone()).await {
                Ok(()) => {}
                Err(error) if error.cause() == Cause::NotFound => {}
                Err(error) => {
                    warn!(
                        job_id = job_id.0,
                        path = %path,
                        error = %error,
                        "could not remove a consumed input before delivery; it stays in the working directory"
                    );
                    left_behind.insert(path);
                }
            }
        }
        self.launch_move(job_id, hold, left_behind).await
    }

    // The move's destination is claimed and its task started. A disk with
    // no room for the destination's folder holds the job for room there,
    // and the job comes back here, with the inputs it leaves, once let go.
    pub(in crate::pipeline) async fn launch_move(
        &mut self,
        job_id: JobId,
        hold: Option<&'static str>,
        left_behind: HashSet<Location>,
    ) -> Result<(), MoveNotStarted> {
        // A job let go in its download on the room its step needed has
        // taken that room by the time it moves: it is promised no longer.
        self.end_full_disk_promise(job_id);
        let (working_dir, staging_dir, job_name, folder_name, category) = {
            let Some(state) = self.jobs.get(&job_id) else {
                return Err(MoveNotStarted::JobGone { job_id });
            };
            (
                state.working_dir.clone(),
                state.staging_dir.clone(),
                state.spec.name.clone(),
                crate::ingest::completed_folder_name(&state.spec.name, &state.spec.metadata),
                state.spec.category.clone(),
            )
        };

        let requested = self
            .db
            .job_script_effects(job_id.0)
            .map_err(MoveNotStarted::ScriptEffectsUnread)?
            .final_directory;
        let (dest, script_validation) = if let Some(path) = requested {
            let event = self
                .queue_script_context(
                    job_id,
                    crate::post_processing::model::QueueEvent::NzbDownloaded,
                )
                .ok_or(MoveNotStarted::ScriptJobGone)?;
            let context = crate::post_processing::runner::JobExecutionContext {
                job_id: job_id.0,
                name: job_name.clone(),
                nzb_filename: format!("{job_name}.nzb"),
                category: category.clone(),
                group: None,
                source_url: None,
                working_directory: told_path(&working_dir),
                final_directory: path.clone(),
                pipeline_outcome: crate::post_processing::model::PipelineOutcome::Succeeded,
                par_status: 0,
                unpack_status: 0,
                compatibility: event.facts,
            };
            let dest = Location::local(path);
            if self
                .reserved_complete_destinations
                .iter()
                .any(|(owner, reserved)| *owner != job_id && *reserved == dest)
            {
                return Err(MoveNotStarted::ScriptDirectoryTaken);
            }
            (dest, Some((self.db.clone(), context)))
        } else {
            match self
                .claim_complete_destination(job_id, &folder_name, category.as_deref())
                .await
            {
                Ok(dest) => (dest, None),
                Err(ClaimFailure::Other(fault)) => return Err(MoveNotStarted::NotClaimed(fault)),
                Err(ClaimFailure::Full { path, why, quota }) => {
                    self.hold_move_for_full_disk(
                        job_id,
                        Stage::Claim(left_behind),
                        &path,
                        &why,
                        Wants {
                            quota,
                            ..Wants::default()
                        },
                    );
                    return Ok(());
                }
            }
        };
        self.phase_end(job_id, JobPhase::Extracting);
        self.phase_end(job_id, JobPhase::Repairing);
        let phase_counters = self.phase_begin(job_id, JobPhase::Moving, None);
        self.reserved_complete_destinations
            .insert(job_id, dest.clone());
        let naming = self.delivery_naming_plan(job_id, &job_name).await;
        // The moving row keeps what the move leaves, relative to the working
        // directory, so a restart that finds the job elsewhere leaves the
        // same inputs.
        if let Some(state) = self.jobs.get_mut(&job_id) {
            // And the file the rename pass keeps by its recovery set, so a
            // move resumed without the graph keeps it too.
            state.delivery_recovery_named = naming
                .as_ref()
                .and_then(|plan| plan.recovery.largest_readable())
                .filter(|path| {
                    path.len() <= crate::post_processing::model::MAX_RECOVERY_NAMED_PATH_BYTES
                })
                .map(str::to_string);
            let mut kept: Vec<PathBuf> = left_behind
                .iter()
                .map(|path| {
                    path.strip_prefix(&working_dir)
                        .map_or_else(|| told_path(path), Cow::into_owned)
                })
                .collect();
            kept.sort();
            state.delivery_left_behind = kept;
            // And where the move comes from, so a restart goes on from
            // there whatever the temp folder is by then.
            state.delivery_source = Some(working_dir.clone());
        }
        // The moving row, naming `dest`, must be durable before the first file
        // leaves the working directory: a restart then finds the delivery and
        // never fetches the job again.
        let durable = self
            .transition_postprocessing_status(
                job_id,
                JobStatus::Moving,
                crate::pipeline::RuntimeRow::Written,
            )
            .unwrap_or_else(|| {
                let (failed, durable) = tokio::sync::oneshot::channel();
                let _ = failed.send(Err(crate::persistence::error::WriteFailed::NotQueued));
                durable
            });
        self.inflight_moves.insert(job_id);

        self.emit_job_event(PipelineEvent::MoveToCompleteStarted { job_id });
        self.report_job(job_id);

        self.spawn_final_move(FinalMove {
            job_id,
            working_dir,
            staging_dir,
            dest,
            durable: Some(durable),
            held: None,
            script_validation,
            hold,
            phase_counters,
            naming,
            policy_source: self.delivery_policy(job_id),
            left_behind,
            handed: self.handed_over(job_id),
        });
        Ok(())
    }

    // A job restored from a moving row goes on with its move: what is still
    // in its working directory moves into the destination the row names. A
    // working directory that is gone with the destination in place means
    // the move finished, and the job goes on to its terminal pass.
    pub(crate) async fn resume_restored_move(&mut self, job_id: JobId) {
        let Some(state) = self.jobs.get(&job_id) else {
            return;
        };
        let recorded = state.working_dir.clone();
        let staging_dir = state.staging_dir.clone();
        let job_name = state.spec.name.clone();
        let folder_name =
            crate::ingest::completed_folder_name(&state.spec.name, &state.spec.metadata);
        let category = state.spec.category.clone();
        let root = self.intermediate_dir.clone();
        let named = recorded.clone();
        // Where the moving row says the move comes from. While that
        // directory stands the move had not finished, wherever the temp
        // folder points now and whether or not it carries the job's marker:
        // nothing is looked for. A row from before this was kept has none,
        // and its working directory is looked for by its marker.
        let kept = state.delivery_source.clone();
        let found = tokio::task::spawn_blocking(move || {
            let kept = kept.filter(|dir| {
                Disk::local()
                    .stat_entry_blocking(dir)
                    .is_ok_and(|look| look.is_folder())
            });
            let source = match kept {
                Some(dir) => Some(dir),
                None => crate::jobs::working_dir::find_job_working_dir(&root, job_id)?,
            };
            let own = source.as_ref() == Some(&named)
                || crate::jobs::working_dir::is_job_working_dir(&root, &named, job_id)?;
            Ok::<_, std::io::Error>((source, own))
        })
        .await
        .map_err(std::io::Error::other)
        .and_then(|found| found);
        let (source, names_working_dir) = match found {
            Ok(found) => found,
            Err(error) => {
                self.fail_job(job_id, MoveNotResumed::SourceUnread(error).failure());
                return;
            }
        };
        // A row that names the job's own working directory, not a
        // destination, was written before the destination was recorded; the
        // move claims one. A destination is told from it by the job's
        // ownership marker, never by where it sits: a complete directory may
        // lie inside the intermediate one, and its destination is resumed
        // into, not claimed again beside itself.
        let dest = if names_working_dir {
            match self
                .claim_complete_destination(job_id, &folder_name, category.as_deref())
                .await
            {
                Ok(dest) => dest,
                Err(ClaimFailure::Other(fault)) => {
                    self.fail_job(job_id, fault.failure());
                    return;
                }
                // No room for the destination's folder: the job waits for
                // room there, and comes back here once let go.
                Err(ClaimFailure::Full { path, why, quota }) => {
                    self.hold_move_for_full_disk(
                        job_id,
                        Stage::Restored,
                        &path,
                        &why,
                        Wants {
                            quota,
                            ..Wants::default()
                        },
                    );
                    return;
                }
            }
        } else {
            recorded
        };
        let delivered = Disk::local()
            .stat_entry(dest.clone())
            .await
            .is_ok_and(|look| look.is_folder());
        let Some(working_dir) = source else {
            if delivered {
                if let Some(state) = self.jobs.get_mut(&job_id) {
                    state.working_dir = dest;
                    state.staging_dir = None;
                }
                info!(
                    job_id = job_id.0,
                    "final move had finished before the restart"
                );
                self.start_terminal_post_processing(job_id);
            } else {
                self.fail_job(job_id, MoveNotResumed::BothGone(dest).failure());
            }
            return;
        };
        // A move that failed with nothing delivered removes its empty
        // destination before the failure is recorded, and a restart between
        // the two finds it gone with every file still at its source: it is
        // made again, and the move goes on. The folder it was made in is
        // not: that one gone is a disk that is not there.
        if !delivered && let Err(error) = make_destination_again(&dest).await {
            let room = crate::operations::is_out_of_space(&error).then(|| Wants::of(&error, None));
            let failure = MoveNotResumed::DestinationNotRemade {
                path: dest.clone(),
                source: error,
            }
            .failure();
            if let Some(wants) = room {
                let path = dest.parent().unwrap_or_else(|| dest.clone());
                self.hold_move_for_full_disk(job_id, Stage::Restored, &path, &failure, wants);
            } else {
                self.fail_job(job_id, failure);
            }
            return;
        }
        if let Some(state) = self.jobs.get_mut(&job_id) {
            state.working_dir = working_dir.clone();
        }
        self.resume_move_into(job_id, working_dir, staging_dir, dest, job_name, None)
            .await;
    }

    // A job let go from a wait for room in its final move goes on with it,
    // from the working directory it has into the destination the move had
    // claimed, both as the job knew them when the move stopped: nothing is
    // looked for, and a destination that is there is never taken for a move
    // that finished, since the wait is the proof it had not.
    pub(in crate::pipeline) async fn resume_held_move(
        &mut self,
        job_id: JobId,
        dest: Location,
        again: HashSet<Location>,
    ) {
        let Some(state) = self.jobs.get(&job_id) else {
            return;
        };
        let working_dir = state.working_dir.clone();
        let staging_dir = state.staging_dir.clone();
        let job_name = state.spec.name.clone();
        // A destination removed while the job waited is made again: the
        // move delivers what the job still has.
        if let Err(error) = Disk::local().create_dir_all(dest.clone()).await {
            let error = std::io::Error::from(error);
            let room = crate::operations::is_out_of_space(&error).then(|| Wants::of(&error, None));
            let failure = MoveNotResumed::DestinationNotRemade {
                path: dest.clone(),
                source: error,
            }
            .failure();
            if let Some(wants) = room {
                let path = dest.parent().unwrap_or_else(|| dest.clone());
                self.hold_move_for_full_disk(
                    job_id,
                    Stage::Moving(dest, again),
                    &path,
                    &failure,
                    wants,
                );
            } else {
                self.fail_job(job_id, failure);
            }
            return;
        }
        self.resume_move_into(
            job_id,
            working_dir,
            staging_dir,
            dest,
            job_name,
            Some(again),
        )
        .await;
    }

    // The move of a job whose row already says moving starts again into
    // `dest`: after a restart, or (`held`) after a wait for room.
    async fn resume_move_into(
        &mut self,
        job_id: JobId,
        working_dir: Location,
        staging_dir: Option<Location>,
        dest: Location,
        job_name: String,
        held: Option<HashSet<Location>>,
    ) {
        self.shared_state.queue.write(|inner| {
            let Some(mut row) = inner.job_mut(job_id) else {
                return crate::pipeline::queue::Change::unchanged(());
            };
            row.report.moving = true;
            crate::pipeline::queue::Change::changed(())
        });
        let phase_counters = self.phase_begin(job_id, JobPhase::Moving, None);
        self.reserved_complete_destinations
            .insert(job_id, dest.clone());
        self.inflight_moves.insert(job_id);
        self.emit_job_event(PipelineEvent::MoveToCompleteStarted { job_id });
        self.report_job(job_id);
        info!(
            job_id = job_id.0,
            dest = %dest,
            held = held.is_some(),
            "resuming final move"
        );
        let naming = self.delivery_naming_plan(job_id, &job_name).await;
        // The consumed inputs the move was told to leave before the restart
        // stay where they are.
        let left_behind = self.jobs.get(&job_id).map_or_default(|state| {
            state
                .delivery_left_behind
                .iter()
                .map(|path| working_dir.join(path))
                .collect()
        });
        self.spawn_final_move(FinalMove {
            job_id,
            working_dir,
            staging_dir,
            dest,
            durable: None,
            held,
            script_validation: None,
            hold: None,
            phase_counters,
            naming,
            policy_source: self.delivery_policy(job_id),
            left_behind,
            handed: self.handed_over(job_id),
        });
    }

    // The policy a job's final move scans under: the copy its graph judged
    // it by, so a setting saved while it ran never turns a ruling into a
    // failure at the move. Only a job with no such copy, a moving row
    // restored after a restart, takes the setting as it stands now.
    fn delivery_policy(&self, job_id: JobId) -> DeliveryPolicySource {
        match self
            .graph_jobs
            .get(&job_id)
            .and_then(|graph| graph.writer().policy())
        {
            Some(policy) => DeliveryPolicySource::Job(policy),
            None => DeliveryPolicySource::Persisted(Box::new(self.db.clone())),
        }
    }

    fn spawn_final_move(&self, final_move: FinalMove) {
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        let fixture_root = self.complete_dir.clone();
        let FinalMove {
            job_id,
            working_dir,
            staging_dir,
            dest,
            durable,
            held,
            script_validation,
            hold,
            phase_counters,
            naming,
            policy_source,
            left_behind,
            handed,
        } = final_move;
        let failed = FailedMove {
            job_id,
            root: self.intermediate_dir.clone(),
            working_dir: working_dir.clone(),
            staging_dir: staging_dir.clone(),
            dest: dest.clone(),
        };
        let move_done_tx = self.move_done_tx.clone();
        let reserve = self.extraction_limits.min_free_bytes;
        let intermediate_dir = self.intermediate_dir.clone();
        let (writers, capacity) = (
            Arc::clone(&self.volume_writers),
            Arc::clone(&self.storage_capacity),
        );
        debug!(
            job_id = job_id.0,
            dest = %dest,
            resumed = durable.is_none(),
            "starting final move"
        );
        // The move is the job's work, and so is every blocking thread it
        // hands work to.
        tokio::spawn(weaver_server_base::runtime::panic_trap::in_job(
            job_id,
            async move {
                if let Some(hook) = hold {
                    // The hook sleeps its thread, so it is given one of its own.
                    let _ = weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
                        weaver_server_base::e2e_failpoint::maybe_delay(hook);
                    })
                    .await;
                }
                let move_started = Instant::now();
                let result = async {
                    let into = match durable {
                        Some(durable) => {
                            moving_row_committed(durable, dest.clone()).await?;
                            MoveInto::Claimed(dest.clone())
                        }
                        None => match held {
                            Some(again) => MoveInto::Held(dest.clone(), again),
                            None => MoveInto::Resumed(dest.clone()),
                        },
                    };
                    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                    {
                        let hook = FIXTURE_MOVE_HOOKS.lock().unwrap().remove(&fixture_root);
                        if let Some(hook) = hook {
                            let _ = tokio::task::spawn_blocking(move || hook(job_id)).await;
                        }
                    }
                    if let Some((db, context)) = script_validation {
                        validate_script_move_destination(db, context, &dest).await?;
                    }
                    // The destination's volume is found off the loop, and its
                    // writer makes the renames into it. With none found the
                    // mover makes them itself.
                    // The volume is asked by the directory the destination is
                    // made in, one of a few, so the volumes remember no path
                    // per job.
                    let landing = dest.parent().unwrap_or_else(|| dest.clone());
                    // A move across filesystems copies, and books what it
                    // copies on the destination's disk.
                    let room = CopyRoom::of(
                        &capacity,
                        (reserve, job_id),
                        (&intermediate_dir, &working_dir),
                        staging_dir.as_ref(),
                        &landing,
                    )
                    .await;
                    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                    if let Some(room) = &room {
                        *room.booked_hook.lock().unwrap() =
                            FIXTURE_BOOKED_HOOKS.lock().unwrap().remove(&fixture_root);
                    }
                    let renames =
                        weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
                            let volume = capacity.read_volume(&landing);
                            Renames::through(writers.submitter(&volume, job_id.0))
                        })
                        .await
                        .ok()
                        .map(|renames| renames.copying_into(room));
                    match into {
                        MoveInto::Claimed(dest) => {
                            run_move_to_complete(
                                job_id,
                                working_dir,
                                staging_dir,
                                dest,
                                phase_counters,
                                naming,
                                policy_source,
                                left_behind,
                                renames,
                            )
                            .await
                        }
                        resumed => {
                            run_move_to_claimed_destination(
                                job_id,
                                working_dir,
                                staging_dir,
                                resumed,
                                phase_counters,
                                naming,
                                policy_source,
                                left_behind,
                                renames,
                            )
                            .await
                        }
                    }
                }
                .await;
                match &result {
                    Ok(outcome) => info!(
                        job_id = job_id.0,
                        moved = outcome.moved_entries,
                        tally = ?outcome.tally,
                        dest = %dest,
                        elapsed_ms = move_started.elapsed().as_millis(),
                        "final move finished"
                    ),
                    Err(error) => warn!(
                        job_id = job_id.0,
                        dest = %dest,
                        elapsed_ms = move_started.elapsed().as_millis(),
                        error = %error,
                        "final move failed"
                    ),
                }
                let part = match &result {
                    Err(failure) if failure.may_end_in_part() => {
                        weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
                            failed.keep_part(handed)
                        })
                        .await
                        .unwrap_or_else(|error| {
                            warn!(job_id = job_id.0, %error, "the look at what a failed move delivered ended early");
                            None
                        })
                    }
                    Ok(_) | Err(_) => None,
                };
                let _ = move_done_tx
                    .send(MoveToCompleteDone {
                        job_id,
                        dest,
                        result,
                        part,
                    })
                    .await;
            },
        ));
    }

    pub async fn handle_move_to_complete_done(&mut self, done: MoveToCompleteDone) {
        let MoveToCompleteDone {
            job_id,
            dest,
            result,
            part,
        } = done;
        self.phase_end(job_id, JobPhase::Moving);
        self.inflight_moves.remove(&job_id);
        self.reserved_complete_destinations.remove(&job_id);
        // The move ended: the room it was let go on is promised no longer.
        self.end_full_disk_promise(job_id);

        match result {
            Ok(outcome) => {
                if !outcome.renamed_members.is_empty() {
                    self.metrics
                        .deobfuscated_members_renamed
                        .fetch_add(outcome.renamed_members.len() as u64, Ordering::Relaxed);
                }
                self.record_file_renames(job_id, &outcome.renamed_members);
                if !outcome.renamed_members.is_empty() {
                    self.delivery_renames
                        .entry(job_id)
                        .or_default()
                        .extend(outcome.renamed_members.iter().cloned());
                }
                let Some(state) = self.jobs.get_mut(&job_id) else {
                    warn!(
                        job_id = job_id.0,
                        dest = %dest,
                        "final move finished after job runtime was removed"
                    );
                    return;
                };
                state.working_dir = dest.clone();
                state.staging_dir = None;

                self.emit_job_event(PipelineEvent::MoveToCompleteFinished { job_id });
                debug!(
                    job_id = job_id.0,
                    moved = outcome.moved_entries,
                    dest = %dest,
                    "built-in pipeline completed final move"
                );
                self.start_terminal_post_processing(job_id);
            }
            Err(MoveToCompleteFailure::Security(error)) => {
                self.fail_delivery_security_check(job_id, error.failure());
            }
            // What was not scanned is no more fit for the job's scripts than
            // what the scan refused.
            Err(MoveToCompleteFailure::Unscanned(unread)) => {
                self.fail_delivery_security_check(job_id, unread.failure());
            }
            Err(MoveToCompleteFailure::Unread(unread)) => {
                self.end_failed_move(job_id, dest, unread.failure(), part);
            }
            Err(MoveToCompleteFailure::Operational(fault)) => {
                self.end_failed_move(job_id, dest, fault.failure(), part);
            }
            Err(MoveToCompleteFailure::NameRefused(refused)) => {
                self.end_failed_move(job_id, dest, refused.failure(), part);
            }
            Err(MoveToCompleteFailure::RowFull(not_recorded)) => {
                // Nothing moved and the claim was given back: the job waits
                // on the database's disk, and when let go claims its
                // destination and records the move again, as a move whose
                // claim found no room does. The write names no figure: what
                // the database needs to take a row is its own to know, so
                // the job waits for the free figure to rise by the reserve.
                let left_behind = self.jobs.get(&job_id).map_or_default(|state| {
                    state
                        .delivery_left_behind
                        .iter()
                        .map(|path| state.working_dir.join(path))
                        .collect()
                });
                let data_dir = Location::local(self.database_dir());
                self.hold_move_for_full_disk(
                    job_id,
                    Stage::Claim(left_behind),
                    &data_dir,
                    &not_recorded,
                    Wants::default(),
                );
            }
            Err(MoveToCompleteFailure::OutOfSpace {
                path,
                why,
                needs,
                again,
                quota,
            }) => {
                // What the entries that found no room still hold in the
                // working directory is what the move needs free; an entry
                // refused before it copied anything names no figure, and
                // neither does one that could not be measured.
                self.hold_move_for_full_disk(
                    job_id,
                    Stage::Moving(dest, again.into_iter().collect()),
                    &path,
                    &why,
                    Wants {
                        needs,
                        left: None,
                        quota,
                    },
                );
            }
        }
    }

    // A final move that failed fails the job, unless it delivered a file
    // someone can use (`part`): the job then ends in part, with the folder
    // the move was filling for its output, and says where the rest stays.
    fn end_failed_move(
        &mut self,
        job_id: JobId,
        dest: Location,
        failure: JobFailure,
        part: Option<PartDelivered>,
    ) {
        let Some(PartDelivered { missing, left_in }) = part else {
            self.fail_job(job_id, failure);
            return;
        };
        let before = self.delivered_verdict(job_id);
        let Some(state) = self.jobs.get_mut(&job_id) else {
            warn!(job_id = job_id.0, dest = %dest, "final move failed after job runtime was removed");
            return;
        };
        let lacked = before
            .as_ref()
            .and_then(|verdict| verdict.shortfall.as_ref());
        let failure = lacked.map_or(failure.clone(), |lacked| failure.adding(lacked));
        let failure = left_in.iter().fold(failure, |failure, folder| {
            failure.adding(format_args!("what did not move stays in {folder}"))
        });
        state.working_dir = dest;
        state.staging_dir = None;
        state.delivered = Some(crate::post_processing::model::DeliveredVerdict {
            partial: true,
            shortfall_stage: crate::post_processing::model::PipelineFailureStage::Move,
            shortfall: Some(failure.clone()),
            recovery_verified: before
                .as_ref()
                .is_some_and(|verdict| verdict.recovery_verified),
            unpacked: before.as_ref().is_some_and(|verdict| verdict.unpacked),
        });
        if !missing.is_empty() {
            self.undelivered.insert(job_id, missing);
        }
        self.emit_job_event(PipelineEvent::MoveToCompleteFailed { job_id, failure });
        self.start_terminal_post_processing(job_id);
    }

    // What the job hands its final move, as its graph rules it, or as its
    // row says the graph ruled before a restart.
    fn handed_over(&self, job_id: JobId) -> Handed {
        if let Some(delivery) = self.graph_delivery(job_id) {
            return Handed::Files(delivery.whole);
        }
        match self
            .jobs
            .get(&job_id)
            .and_then(|state| state.delivered.as_ref())
        {
            Some(verdict) if !verdict.partial => Handed::Whole,
            Some(_) | None => Handed::Unknown,
        }
    }

    fn start_terminal_post_processing(&mut self, job_id: JobId) {
        self.start_terminal_post_processing_with_outcome(
            job_id,
            crate::post_processing::model::PipelineOutcome::Succeeded,
            None,
        );
    }

    // Resolve the job's script list and, when it is non-empty, run it.
    //
    // Resolution happens here rather than at submission time: the list a job
    // runs is the one configured when it finishes, which is what both oracles
    // do and what removes the "edited while queued" race entirely.
    pub(crate) fn start_terminal_post_processing_with_outcome(
        &mut self,
        job_id: JobId,
        pipeline_outcome: crate::post_processing::model::PipelineOutcome,
        primary_failure: Option<JobFailure>,
    ) {
        let facts = self.fresh_post_processing_facts(job_id, pipeline_outcome);
        self.start_terminal_post_processing_with_facts(job_id, facts, primary_failure);
    }

    // Resolve and run the job's script list, telling the scripts `facts`
    // about how the download ended.
    //
    // The script settings are read off the actor and the answer comes back
    // as an event: the job is held by its terminal pass from here, so the
    // queue window, slot admission and a rename all leave it alone meanwhile.
    fn start_terminal_post_processing_with_facts(
        &mut self,
        job_id: JobId,
        facts: crate::post_processing::model::PostProcessingFacts,
        primary_failure: Option<JobFailure>,
    ) {
        let Some(state) = self.jobs.get(&job_id) else {
            return;
        };
        if !self.inflight_terminal_post_processing.insert(job_id) {
            return;
        }
        let category = state.spec.category.clone();
        let executor = self.terminal_post_processing_executor.clone();
        let db = self.db.clone();
        let done_tx = self.terminal_post_processing_done_tx.clone();
        tokio::spawn(async move {
            let read = tokio::task::spawn_blocking(move || {
                let admission = executor.admit_job_scripts(category.as_deref());
                let queue_events_may_hold = match &admission {
                    Ok(Some(admission)) => {
                        !admission.has_enabled_entries() && queue_events_may_hold_job(&db, job_id)
                    }
                    _ => false,
                };
                (admission, queue_events_may_hold)
            })
            .await;
            let (admission, queue_events_may_hold) = read.unwrap_or_else(|error| {
                (
                    Err(crate::StateError::task_ended(
                        StoreTask::ScriptSettingsRead,
                        error,
                    )),
                    false,
                )
            });
            let _ = done_tx
                .send(TerminalPostProcessingEvent::ScriptsAdmitted(
                    TerminalScriptsAdmitted {
                        job_id,
                        facts,
                        primary_failure,
                        admission,
                        queue_events_may_hold,
                    },
                ))
                .await;
        });
    }

    // Run the scripts the settings admitted, or finish the job when none
    // can be involved.
    pub(in crate::pipeline) fn handle_terminal_scripts_admitted(
        &mut self,
        admitted: TerminalScriptsAdmitted,
    ) {
        let TerminalScriptsAdmitted {
            job_id,
            facts,
            primary_failure,
            admission,
            queue_events_may_hold,
        } = admitted;
        self.inflight_terminal_post_processing.remove(&job_id);
        // A cancellation archived the job while its settings were read.
        if !self.jobs.contains_key(&job_id) {
            return;
        }
        let admission = match admission {
            Ok(Some(admission)) => admission,
            Ok(None) => {
                self.finish_without_terminal_scripts(job_id, primary_failure);
                return;
            }
            Err(error) => {
                warn!(
                    job_id = job_id.0,
                    error = %error,
                    "could not admit post-processing scripts; skipping scripts"
                );
                self.finish_without_terminal_scripts(job_id, primary_failure);
                return;
            }
        };
        // With no post-processing instance the job may still have queue
        // events of its own queued or running; the terminal pass waits for
        // those before the job leaves the queue, so it is skipped only when
        // no queue script can be involved.
        if !admission.has_enabled_entries() && !queue_events_may_hold {
            self.finish_without_terminal_scripts(job_id, primary_failure);
            return;
        }
        self.inflight_terminal_post_processing.insert(job_id);
        // Low-frequency: at most one terminal post-processing pass per job.
        self.note_stage_started(
            job_id,
            weaver_server_base::operations::instrumentation::JobStageKind::PostProcess,
        );
        self.launch_terminal_post_processing_run(job_id, admission, facts, primary_failure, None);
    }

    fn finish_without_terminal_scripts(
        &mut self,
        job_id: JobId,
        primary_failure: Option<JobFailure>,
    ) {
        match primary_failure {
            Some(failure) => {
                self.finalize_failed_job_after_terminal_post_processing(job_id, failure);
            }
            None => self.complete_job_after_terminal_post_processing(job_id),
        }
    }

    // What the scripts of a pass beginning now are told about how the job's
    // download ended. The PAR and unpack statuses come from what this run of
    // weaver saw, which a restart loses, so they are kept with the outcome.
    pub(crate) fn fresh_post_processing_facts(
        &self,
        job_id: JobId,
        outcome: crate::post_processing::model::PipelineOutcome,
    ) -> crate::post_processing::model::PostProcessingFacts {
        let pipeline_failure_stage = match &outcome {
            crate::post_processing::model::PipelineOutcome::Failed { stage, .. } => Some(*stage),
            crate::post_processing::model::PipelineOutcome::Succeeded => None,
        };
        let verdict = self.delivered_verdict(job_id);
        let par_status = if matches!(
            pipeline_failure_stage,
            Some(
                crate::post_processing::model::PipelineFailureStage::Verify
                    | crate::post_processing::model::PipelineFailureStage::Repair
            )
        ) {
            1
        } else if verdict
            .as_ref()
            .is_some_and(|verdict| verdict.recovery_verified)
        {
            2
        } else {
            0
        };
        let unpack_status = if matches!(
            pipeline_failure_stage,
            Some(crate::post_processing::model::PipelineFailureStage::Extract)
        ) {
            1
        } else if verdict.as_ref().is_some_and(|verdict| verdict.unpacked) {
            2
        } else {
            0
        };
        let delivered = verdict.filter(|_| pipeline_failure_stage.is_none());
        let (left_behind, source, recovery_named) =
            self.jobs.get(&job_id).map_or_default(|state| {
                (
                    state.delivery_left_behind.clone(),
                    state.delivery_source.clone(),
                    state.delivery_recovery_named.clone(),
                )
            });
        crate::post_processing::model::PostProcessingFacts {
            outcome,
            par_status,
            unpack_status,
            delivered,
            left_behind,
            source,
            recovery_named,
        }
    }

    // What the job's delivery came to: what its failed final move left of
    // it, else its graph's ruling while it has one, else the ruling its row
    // kept when its final move began.
    pub(in crate::pipeline) fn delivered_verdict(
        &self,
        job_id: JobId,
    ) -> Option<crate::post_processing::model::DeliveredVerdict> {
        let kept = self
            .jobs
            .get(&job_id)
            .and_then(|state| state.delivered.as_ref());
        if let Some(verdict) = kept.filter(|verdict| verdict.ruled_by_the_move()) {
            return Some(verdict.clone());
        }
        self.graph_delivered_verdict(job_id)
            .or_else(|| kept.cloned())
    }

    // The context a job's scripts are handed, told `facts` about how its
    // download ended.
    pub(crate) fn terminal_post_processing_context(
        &self,
        job_id: JobId,
        facts: &crate::post_processing::model::PostProcessingFacts,
    ) -> Option<crate::post_processing::runner::JobExecutionContext> {
        // Scripts read health to decide whether the download is worth acting
        // on, so they must be handed the settled figure — the one the terminal
        // record will carry — and not the live wire counter the settlement has
        // already answered.
        let settled_health = self
            .jobs
            .get(&job_id)
            .map(|state| state.spec.total_bytes)
            .map(|total_bytes| self.terminal_record_figures(job_id, total_bytes).1);
        let state = self.jobs.get(&job_id)?;
        let (data_dir, intermediate_dir, complete_dir) = self
            .config
            .try_read()
            .ok()
            .map(|config| {
                (
                    std::path::PathBuf::from(&config.data_dir),
                    PathBuf::from(config.intermediate_dir()),
                    PathBuf::from(config.complete_dir()),
                )
            })
            .unwrap_or_else(|| {
                (
                    self.intermediate_dir
                        .parent()
                        .map_or_default(|above| told_path(&above)),
                    told_path(&self.intermediate_dir),
                    told_path(&self.complete_dir),
                )
            });
        let failure_message = match &facts.outcome {
            crate::post_processing::model::PipelineOutcome::Failed { failure, .. } => {
                Some(failure.to_string())
            }
            crate::post_processing::model::PipelineOutcome::Succeeded => None,
        };
        Some(crate::post_processing::runner::JobExecutionContext {
            job_id: job_id.0,
            name: state.spec.name.clone(),
            nzb_filename: format!("{}.nzb", state.spec.name),
            category: state.spec.category.clone(),
            group: None,
            source_url: crate::post_processing::scan::source_url(&state.spec.metadata),
            working_directory: told_path(&state.working_dir),
            final_directory: told_path(&state.working_dir),
            pipeline_outcome: facts.outcome.clone(),
            par_status: facts.par_status,
            unpack_status: facts.unpack_status,
            compatibility: crate::post_processing::runner::CompatibilityFacts {
                total_bytes: state.spec.total_bytes,
                downloaded_bytes: state.downloaded_bytes,
                health_milli: settled_health
                    .unwrap_or_else(|| health_milli(state.spec.total_bytes, state.failed_bytes)),
                critical_health_milli: Self::critical_health_milli(
                    state.spec.total_bytes,
                    state.par2_bytes,
                ),
                password: state.spec.password.clone(),
                failure_message,
                data_dir: Some(data_dir),
                intermediate_dir: Some(intermediate_dir),
                complete_dir: Some(complete_dir),
                temp_dir: Some(std::env::temp_dir()),
                app_dir: std::env::current_exe()
                    .ok()
                    .and_then(|path| path.parent().map(PathBuf::from)),
                previous_script_status: Default::default(),
                tags: Vec::new(),
                parameters: state.spec.metadata.to_vec(),
                marked_bad: false,
                final_directory_override: None,
                directory_kind: crate::post_processing::model::DirectoryKind::of(
                    &state.working_dir,
                ),
            },
        })
    }

    fn launch_terminal_post_processing_run(
        &mut self,
        job_id: JobId,
        admission: crate::post_processing::executor::PostProcessingJobAdmission,
        facts: crate::post_processing::model::PostProcessingFacts,
        primary_failure: Option<JobFailure>,
        resume: Option<crate::post_processing::model::PostProcessingResume>,
    ) {
        let Some(context) = self.terminal_post_processing_context(job_id, &facts) else {
            self.inflight_terminal_post_processing.remove(&job_id);
            return;
        };
        // Kept on the job before anything records it as in post-processing,
        // in the same ordered write lane, so a restart resumes the scripts
        // telling them what the ones before it were told.
        if let Err(error) = self.db.try_queue_job_write(
            job_id,
            WriteLabel::RecordJobPostProcessingFacts,
            move |db| db.record_job_post_processing_facts(job_id.0, &facts),
        ) {
            warn!(
                job_id = job_id.0,
                error = %error,
                "could not queue the post-processing outcome write"
            );
        }
        let delivered_dir = primary_failure
            .is_none()
            .then(|| {
                self.jobs
                    .get(&job_id)
                    .map(|state| state.working_dir.clone())
            })
            .flatten();
        self.transition_postprocessing_status(
            job_id,
            JobStatus::QueuedPostProcessing,
            crate::pipeline::RuntimeRow::Written,
        );
        // A delivered job's output now lives only at its final location, and
        // the scripts may wait on queue events before the executor records
        // that they started. Make that fact durable first, in the job's
        // ordered write lane, so a restart in that window resumes the scripts
        // against the delivered output instead of re-finalizing a working
        // directory the move already emptied. A failed job is recorded too:
        // the outcome written above tells its restored scripts it failed.
        self.persist_active_runtime_at(job_id, delivered_dir);
        self.report_job(job_id);
        let (cancellation_tx, cancellation_rx) = tokio::sync::watch::channel(false);
        self.terminal_post_processing_cancellations
            .insert(job_id, cancellation_tx);
        let executor = self.terminal_post_processing_executor.clone();
        let done_tx = self.terminal_post_processing_done_tx.clone();
        let db = self.db.clone();
        tokio::spawn(async move {
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let execution = async {
                let mut cancellation_wait = cancellation_rx.clone();
                if !*cancellation_wait.borrow() {
                    tokio::select! {
                        result = crate::post_processing::events::wait_for_job_events(&db, job_id.0) => {
                            // A queue event whose scripts could not run is recorded
                            // with that run; it does not fail post-processing.
                            if let Err(error) = result {
                                tracing::warn!(job_id = job_id.0, %error, "queue scripts could not run before post-processing");
                            }
                        }
                        _ = cancellation_wait.changed() => {},
                    }
                }
                match resume {
                    Some(resume) => {
                        executor
                            .resume_admitted_job(
                                job_id.0,
                                admission,
                                context,
                                Some(cancellation_rx),
                                Some(started_tx),
                                resume,
                            )
                            .await
                    }
                    None => {
                        executor
                            .execute_admitted_job(
                                job_id.0,
                                admission,
                                context,
                                Some(cancellation_rx),
                                Some(started_tx),
                            )
                            .await
                    }
                }
            };
            tokio::pin!(execution);
            tokio::pin!(started_rx);
            let result = tokio::select! {
                result = &mut execution => result,
                started = &mut started_rx => {
                    if started.is_ok() {
                        let _ = done_tx
                            .send(TerminalPostProcessingEvent::Started(job_id))
                            .await;
                    }
                    execution.await
                }
            };
            let _ = done_tx
                .send(TerminalPostProcessingEvent::Done(
                    TerminalPostProcessingDone {
                        job_id,
                        primary_failure,
                        result,
                    },
                ))
                .await;
        });
    }

    // Finish a job that was restored while it sat in post-processing.
    //
    // The startup recovery scan already stamped `interrupted` on every such
    // job. No script that had started is rerun: one that was mid-flight when
    // weaver stopped has unknown side effects, and running it again is worse
    // than reporting that it was interrupted. The scripts of the list that
    // had not started still run, after the ones that had.
    pub(crate) fn recover_restored_terminal_post_processing(
        &mut self,
        job_id: JobId,
        read: Option<RestoredPostProcessing>,
    ) -> bool {
        let is_terminal_post_processing = self.jobs.get(&job_id).is_some_and(|state| {
            matches!(
                state.status,
                JobStatus::QueuedPostProcessing | JobStatus::PostProcessing
            )
        });
        if !is_terminal_post_processing {
            return false;
        }
        // The install read these off the pipeline thread; a job whose status
        // turned terminal only as it installed reads them here.
        let read = read.unwrap_or_else(|| {
            let category = self
                .jobs
                .get(&job_id)
                .and_then(|state| state.spec.category.clone());
            RestoredPostProcessing::read(&self.db, job_id, category.as_deref())
        });
        let RestoredPostProcessing {
            facts,
            summary,
            results,
            resume,
            admission,
        } = read;
        self.remove_pending_completion_check(job_id);
        // What the job's scripts were told when its pass began. A job in
        // post-processing does not carry its download's failure in its
        // status, so a failed one's comes back from here.
        let facts = match facts {
            Ok(facts) => facts,
            Err(error) => {
                warn!(
                    job_id = job_id.0,
                    error = %error,
                    "could not read how the restored job's download ended"
                );
                None
            }
        };
        // The failing stage survives the restart here too, so the history row
        // still records why the job failed.
        if let Some(crate::post_processing::model::PipelineOutcome::Failed { stage, .. }) =
            facts.as_ref().map(|facts| &facts.outcome)
        {
            self.pipeline_failure_stages.entry(job_id).or_insert(*stage);
        }
        let summary = summary
            .unwrap_or_default()
            .unwrap_or(crate::post_processing::model::PostProcessingSummary::Interrupted);
        if summary == crate::post_processing::model::PostProcessingSummary::NotRun {
            // Nothing had started yet, so the job is safe to run from the top.
            info!(
                job_id = job_id.0,
                "resuming post-processing for a restored job whose scripts never started"
            );
            match facts {
                Some(facts) => {
                    let primary_failure = facts.primary_failure();
                    self.start_terminal_post_processing_with_facts(job_id, facts, primary_failure);
                }
                None => self.start_terminal_post_processing(job_id),
            }
            return true;
        }
        if self.resume_restored_terminal_post_processing(
            job_id,
            summary,
            facts.clone(),
            resume,
            admission,
        ) {
            return true;
        }
        let results = results.unwrap_or_default();
        let primary_failure = self
            .jobs
            .get(&job_id)
            .and_then(|state| state.failure_error.as_ref())
            .map(JobFault::failure)
            .or_else(|| facts.as_ref().and_then(|facts| facts.primary_failure()));
        info!(
            job_id = job_id.0,
            summary = summary.as_str(),
            "finalizing restored post-processing without rerunning scripts"
        );
        self.handle_terminal_post_processing_done(TerminalPostProcessingDone {
            job_id,
            primary_failure,
            result: Ok(crate::post_processing::executor::JobPostProcessingReport {
                summary,
                results,
                refused: None,
            }),
        });
        true
    }

    // Run the rest of an interrupted pass, or return false to finish the job
    // with what it recorded. Only a pass cut off part way through resumes,
    // and only when the job kept the list of entries that had started: a
    // pass begun under an older weaver did not, and which of its scripts ran
    // is unknown. A failed job resumes like a delivered one, its scripts
    // told the outcome the pass began with; one whose pass began under a
    // weaver that did not keep that outcome is finished as it stands.
    fn resume_restored_terminal_post_processing(
        &mut self,
        job_id: JobId,
        summary: crate::post_processing::model::PostProcessingSummary,
        facts: Option<crate::post_processing::model::PostProcessingFacts>,
        resume: Result<
            Option<crate::post_processing::model::PostProcessingResume>,
            crate::StateError,
        >,
        admission: Result<
            Option<crate::post_processing::executor::PostProcessingJobAdmission>,
            crate::StateError,
        >,
    ) -> bool {
        use crate::post_processing::model::PostProcessingSummary;
        if !matches!(
            summary,
            PostProcessingSummary::Interrupted | PostProcessingSummary::Running
        ) {
            return false;
        }
        let Some(state) = self.jobs.get(&job_id) else {
            return false;
        };
        let facts = match facts {
            Some(facts) => facts,
            None if state.failure_error.is_some() => return false,
            None => self.fresh_post_processing_facts(
                job_id,
                crate::post_processing::model::PipelineOutcome::Succeeded,
            ),
        };
        let primary_failure = facts.primary_failure();
        let resume = match resume {
            Ok(Some(resume)) => resume,
            Ok(None) => return false,
            Err(error) => {
                warn!(
                    job_id = job_id.0,
                    error = %error,
                    "could not read which post-processing scripts had started"
                );
                return false;
            }
        };
        let admission = match admission {
            Ok(Some(admission)) => admission,
            Ok(None) => return false,
            Err(error) => {
                warn!(
                    job_id = job_id.0,
                    error = %error,
                    "could not admit post-processing scripts; finishing without them"
                );
                return false;
            }
        };
        if !self.inflight_terminal_post_processing.insert(job_id) {
            return true;
        }
        info!(
            job_id = job_id.0,
            started = resume.started.len(),
            "resuming post-processing with the scripts that had not started"
        );
        self.note_stage_started(
            job_id,
            weaver_server_base::operations::instrumentation::JobStageKind::PostProcess,
        );
        self.launch_terminal_post_processing_run(
            job_id,
            admission,
            facts,
            primary_failure,
            Some(resume),
        );
        true
    }

    pub(crate) fn handle_terminal_post_processing_started(&mut self, job_id: JobId) {
        if !self.inflight_terminal_post_processing.contains(&job_id)
            || !self.jobs.contains_key(&job_id)
        {
            return;
        }
        self.transition_postprocessing_status(
            job_id,
            JobStatus::PostProcessing,
            crate::pipeline::RuntimeRow::Written,
        );
        self.report_job(job_id);
    }

    pub(crate) fn handle_terminal_post_processing_done(
        &mut self,
        done: TerminalPostProcessingDone,
    ) {
        self.inflight_terminal_post_processing.remove(&done.job_id);
        // Low-frequency: closes the timer armed when the run was launched.
        self.note_stage_finished(
            done.job_id,
            weaver_server_base::operations::instrumentation::JobStageKind::PostProcess,
        );
        self.terminal_post_processing_cancellations
            .remove(&done.job_id);
        // User cancellation archives and removes the runtime state before the
        // interrupted script reports completion. Its delayed result must not
        // recreate or overwrite that cancelled job history.
        if !self.jobs.contains_key(&done.job_id) {
            return;
        }
        match self.db.job_script_effects(done.job_id.0) {
            Ok(effects) => {
                if let Some(state) = self.jobs.get_mut(&done.job_id) {
                    if !effects.parameters.is_empty() {
                        weaver_server_base::ingest::metadata::edit_shared(
                            &mut state.spec.metadata,
                            |list| effects.merge_parameters(list),
                        );
                    }
                    if let Some(directory) = effects.directory {
                        state.working_dir = Location::local(directory);
                    }
                    if let Some(directory) = effects.final_directory {
                        state.working_dir = Location::local(directory);
                    }
                }
                if effects.marked_bad {
                    self.finalize_failed_job_after_terminal_post_processing(
                        done.job_id,
                        JobFailure::ScriptMarkedBad,
                    );
                    return;
                }
            }
            Err(error) => {
                self.finalize_failed_job_after_terminal_post_processing(
                    done.job_id,
                    JobFailure::store_unavailable(format_args!(
                        "could not restore applied script directives: {error}"
                    )),
                );
                return;
            }
        }
        if let Some(primary_failure) = done.primary_failure {
            match &done.result {
                Ok(report) => info!(
                    job_id = done.job_id.0,
                    summary = ?report.summary,
                    "failure post-processing finished; preserving primary pipeline failure"
                ),
                Err(error) => warn!(
                    job_id = done.job_id.0,
                    error = %error,
                    "failure post-processing could not complete; preserving primary pipeline failure"
                ),
            }
            self.finalize_failed_job_after_terminal_post_processing(done.job_id, primary_failure);
            return;
        }
        match done.result {
            Ok(report)
                if matches!(
                    report.summary,
                    crate::post_processing::model::PostProcessingSummary::Succeeded
                        | crate::post_processing::model::PostProcessingSummary::Warning
                        | crate::post_processing::model::PostProcessingSummary::NotRun
                ) =>
            {
                self.complete_job_after_terminal_post_processing(done.job_id);
            }
            Ok(report) => self.finalize_failed_job_after_terminal_post_processing(
                done.job_id,
                JobFailure::scripts_failed(format_args!(
                    "post-processing scripts ended with {}",
                    report.summary.as_str()
                )),
            ),
            Err(error) => self.finalize_failed_job_after_terminal_post_processing(
                done.job_id,
                JobFailure::scripts_failed(format_args!("post-processing scripts failed: {error}")),
            ),
        }
    }

    pub(in crate::pipeline) fn complete_job_after_terminal_post_processing(
        &mut self,
        job_id: JobId,
    ) {
        self.send_or_complete_job(job_id);
    }

    // The job's files are where they stay: it leaves the queue for the
    // history.
    pub(in crate::pipeline) fn complete_delivered_job(&mut self, job_id: JobId) {
        self.transition_completed_runtime(job_id);
        // The job's graph may rule it failed here; it is announced as it
        // ended, as its history row says.
        let terminal_event = match self.jobs.get(&job_id).map(|state| &state.status) {
            Some(JobStatus::Failed { error }) => PipelineEvent::JobFailed {
                job_id,
                failure: error.clone(),
            },
            Some(
                JobStatus::AwaitingQueueScripts
                | JobStatus::Queued
                | JobStatus::Downloading
                | JobStatus::Checking
                | JobStatus::Verifying
                | JobStatus::QueuedRepair
                | JobStatus::Repairing
                | JobStatus::QueuedExtract
                | JobStatus::Extracting
                | JobStatus::Moving
                | JobStatus::QueuedPostProcessing
                | JobStatus::PostProcessing
                | JobStatus::Sending
                | JobStatus::Complete
                | JobStatus::Partial
                | JobStatus::Paused
                | JobStatus::FetchingMetadata
                | JobStatus::CheckingFiles
                | JobStatus::Seeding
                | JobStatus::Stalled,
            )
            | None => PipelineEvent::JobCompleted { job_id },
        };
        self.close_download_pass(job_id);
        self.job_order.retain(|id| *id != job_id);
        info!(
            job_id = job_id.0,
            "job completed after terminal post-processing"
        );
        self.record_job_history(job_id, Some(terminal_event));
        self.report_job(job_id);
    }

    // Nothing more is downloaded for the job, and its finalization is over.
    pub(in crate::pipeline) fn close_download_pass(&mut self, job_id: JobId) {
        if self.active_download_passes.remove(&job_id) {
            self.phase_end(job_id, JobPhase::Downloading);
            self.emit_job_event(PipelineEvent::DownloadFinished {
                job_id,
                finalization_pending: false,
            });
        }
        self.jobs_finalizing_download.remove(&job_id);
    }
}

// Whether a queue script could have an event of this job queued or running.
// The hint is worked out afresh when a settings or instance save dropped it,
// so an unknown hint never sends a job without queue scripts through the
// terminal pass.
fn queue_events_may_hold_job(db: &crate::Database, job_id: JobId) -> bool {
    if let Err(error) = crate::post_processing::events::refresh_admission_hint(db) {
        warn!(job_id = job_id.0, %error, "could not read the queue script settings");
    }
    db.queue_barrier_possible(job_id.0)
}

// What a job restored in post-processing needs from its rows to be finished
// or resumed, read before it installs so the pipeline thread does not wait on
// the database. Each read is taken only where the recovery would use it.
pub(crate) struct RestoredPostProcessing {
    facts: Result<Option<crate::post_processing::model::PostProcessingFacts>, crate::StateError>,
    summary:
        Result<Option<crate::post_processing::model::PostProcessingSummary>, crate::StateError>,
    results: Result<Vec<crate::post_processing::model::ScriptResult>, crate::StateError>,
    resume: Result<Option<crate::post_processing::model::PostProcessingResume>, crate::StateError>,
    admission: Result<
        Option<crate::post_processing::executor::PostProcessingJobAdmission>,
        crate::StateError,
    >,
}

impl RestoredPostProcessing {
    // Blocking: run off the pipeline thread.
    pub(crate) fn read(db: &crate::Database, job_id: JobId, category: Option<&str>) -> Self {
        use crate::post_processing::model::PostProcessingSummary;
        let facts = db.job_post_processing_facts(job_id.0);
        let summary = db.job_post_processing_summary(job_id.0);
        let ruled = summary
            .as_ref()
            .ok()
            .copied()
            .flatten()
            .unwrap_or(PostProcessingSummary::Interrupted);
        let mut read = Self {
            facts,
            summary,
            results: Ok(Vec::new()),
            resume: Ok(None),
            admission: Ok(None),
        };
        if ruled == PostProcessingSummary::NotRun {
            return read;
        }
        read.results = db.job_post_processing_results(job_id.0);
        if !matches!(
            ruled,
            PostProcessingSummary::Interrupted | PostProcessingSummary::Running
        ) {
            return read;
        }
        read.resume = db.job_post_processing_resume(job_id.0);
        if matches!(read.resume, Ok(Some(_))) {
            read.admission =
                crate::post_processing::executor::PostProcessingExecutor::admit_job_scripts_from(
                    db, category,
                );
        }
        read
    }
}
