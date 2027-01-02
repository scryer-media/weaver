// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::cause::{AddInvalid, ForbiddenCause, NoNetworkCause};
use super::live::Live;
use super::retire::{held_at, held_tops};
use super::settings::TorrentSettings;
use super::{
    Asked, FailCause, PeerTerms, StateFault, TorrentService, give_back, hashes_of, held_by,
    identity_of, in_table_order, locked, once_a_tier, queued, state_error, take_turn,
    tidy_trackers, tracker_tiers,
};
use crate::ingest::{TorrentFetchError, fetch_torrent_url};
use crate::jobs::JobId;
use crate::persistence::Database;
use crate::persistence::WriteLabel;
use crate::persistence::sql_runtime::{Commit, is_unique_violation};
use crate::pipeline::claim_complete_destination_path;
use crate::post_processing::model::QueueEvent;
use crate::post_processing::settings::PostProcessingSettingsQueries;
use crate::proxies::{Consumer, TorrentScope, i2p_address_fault};
use crate::settings::model::TrackerRule;
use crate::settings::persistence::SettingsPersistenceQueries;
use crate::settings::{SeedingPolicy, TorrentConfig};
use crate::tags::TagsQueries;
use crate::torrents::admission::{Manifest, Refusal};
use crate::torrents::file_paths::PathsWritten;
use crate::torrents::identity::ClientIdentity;
use crate::torrents::layout::PieceLayout;
use crate::torrents::metrics::{FetchOutcome, TorrentEvent};
use crate::torrents::model::Renamed;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceTorrentHistoryListsInternalQueries;
use crate::torrents::persistence::{
    BeginsWith, TorrentsPersistenceInsertPlacedTorrentInternalQueries,
};
use crate::torrents::queries::TorrentsInternalQueries;
use crate::torrents::queries::TorrentsQueries;
use crate::torrents::sessions::{RouteKey, RoutePlan, SessionError};
use crate::torrents::snatches::SnatchMade;
use crate::torrents::{
    ContentLayout, Infohash, KeptIntent, TorrentCounters, TorrentInsert, TorrentIntent,
    TorrentRecord, TorrentSource, TrackerEntry, admission, files, status,
};
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};
use tokio::sync::oneshot;
use weaver_server_auth::auth::CallerScope;
use weaver_server_disk::operations::disk::name_rules;
use weaver_server_disk::store::{Disk, DiskError, Location, LocationRefused, Stat};
use weaver_server_settings::categories::CategoryConfig;
use weaver_server_settings::categories::model::{
    completion_parent, may_place, resolve_category_config, validate_category_path_component,
};
use weaver_server_torrent_store::torrents::metainfo::{self, tracker};
pub use weaver_server_torrent_store::torrents::metainfo::{About, Parsed, with_web_seeds};
use weaver_server_torrent_store::torrents::metainfo::{names_in, names_under, same_web_seed_url};
use weaver_server_torrent_store::torrents::model::{
    MAX_ADDED_WEB_SEED_URL_BYTES, MAX_ADDED_WEB_SEEDS, PendingWebSeed, current_name,
};
use weaver_torrent::core::InfoHashes;
use weaver_torrent::tracker::Tracker;
use weaver_torrent::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, AfterMetadata, FetchedMetadata,
    FilePriority, Identity, Magnet, NamedBy, ResumePeers, Session, WebSeed, WebSeedKind,
};

// The client a torrent under `rule` claims to be on every surface that
// names one: the client its tracker rule names, else Weaver.
pub(super) fn client_of(rule: Option<&TrackerRule>) -> ClientIdentity {
    rule.and_then(|rule| rule.client).unwrap_or_default().name()
}

/// Where a torrent comes from.
#[derive(Debug, Clone)]
pub enum AddSource {
    Metainfo(Vec<u8>),
    Magnet(String),
}

impl AddSource {
    /// The torrent `bytes` hold, as `kind` classified them, when they are
    /// one; the bytes back otherwise.
    pub fn of(kind: crate::ingest::Kind, bytes: Vec<u8>) -> Result<Self, Vec<u8>> {
        use crate::ingest::Kind;
        match kind {
            Kind::Metainfo => Ok(Self::Metainfo(bytes)),
            Kind::Magnet(uri) => Ok(Self::Magnet(uri)),
            Kind::Nzb | Kind::Url(_) => Err(bytes),
        }
    }

    /// This, with what it says it is: read as an add reads it, and refused
    /// as one is that cannot be read. Nothing is added.
    pub async fn told(self) -> Result<(Self, Told), AddError> {
        let (source, name, total) = match self {
            Self::Metainfo(bytes) => {
                let bytes = Bytes::from(bytes);
                let parsed = parse_off(&bytes).await?;
                let source = Self::Metainfo(bytes.into());
                (source, parsed.manifest.name, Some(parsed.total))
            }
            Self::Magnet(link) => {
                let magnet = linked(&link)?;
                let name = magnet.name.clone();
                let name = name.unwrap_or_else(|| magnet.info_hashes().best().as_string());
                (Self::Magnet(link), name, magnet.exact_length)
            }
        };
        let name = name.chars().take(MAX_TOLD_NAME_CHARS).collect();
        Ok((source, Told { name, total }))
    }
}

/// The most of a torrent's name that [`Told`] has.
pub const MAX_TOLD_NAME_CHARS: usize = 1024;

/// What a torrent not added yet says it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Told {
    pub name: String,
    /// Its files' bytes; a magnet link need not say.
    pub total: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct AddRequest {
    pub source: AddSource,
    pub category: Option<String>,
    pub policy_override: Option<SeedingPolicy>,
    pub paused: bool,
    pub forced: bool,
    // Whether its archives are extracted; `None` inherits.
    pub unpack: Option<bool>,
    // The attributes its job carries.
    pub metadata: Vec<(String, String)>,
    // Its own rate limits in bytes a second, none being no limit.
    pub upload_limit: Option<u64>,
    pub download_limit: Option<u64>,
    // Where its files go.
    pub placement: Placement,
    // The tags its job is added with.
    pub tags: Vec<String>,
}

impl AddRequest {
    /// The add an intake's class-neutral submission asks for: the torrent
    /// it holds, with its own placement and no limits of its own. The one
    /// place a submission becomes a torrent's add.
    pub fn of(submission: crate::jobs::class::Submission) -> Result<Self, AddError> {
        let source = AddSource::of(submission.kind, submission.bytes)
            .map_err(|_| AddError::Invalid(AddInvalid::NotATorrent))?;
        Ok(Self {
            source,
            category: submission.category,
            policy_override: submission.policy_override,
            paused: submission.paused,
            forced: submission.forced,
            unpack: submission.unpack,
            metadata: submission.metadata,
            upload_limit: None,
            download_limit: None,
            placement: Placement::default(),
            tags: submission.tags,
        })
    }
}

/// Where a torrent's files go, as a client adding it asks (qBittorrent
/// `AddTorrentParams`). The default is weaver's own: a folder of the
/// torrent's under its category's directory.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Placement {
    /// The directory its files go under; None for its category's.
    pub save_path: Option<String>,
    /// How they are laid out there; None for a folder of its own, or with
    /// a save path, as the metainfo lists them.
    pub layout: Option<ContentLayout>,
    /// The directory it downloads under, moving under the save path once
    /// complete; None to download where it stays.
    pub download_path: Option<String>,
    /// Its files are complete where they go already: it seeds them at once
    /// unchecked, and checks each piece as a peer first asks for it
    /// (libtorrent `torrent_flags::seed_mode`).
    pub seed_mode: bool,
    /// The add turned a download path off: none from its category or the
    /// settings either (qBittorrent `useDownloadPath` false).
    pub no_download_path: bool,
}

// The folder a torrent's files go to as it is added.
pub(super) enum AddedIn {
    // Its own.
    Own(String),
    // One it shares: it has none of its own.
    Shared(String),
}

impl AddedIn {
    // Sets where its files are on `record`.
    pub(super) fn put_on(&self, record: &mut TorrentRecord) {
        (record.storage_dir, record.files_dir) = match self {
            Self::Own(dir) => (Some(dir.clone()), None),
            Self::Shared(dir) => (None, Some(dir.clone())),
        };
    }

    // Gives back the folder made for a torrent that was not added; one it
    // would have shared stays.
    async fn give_back(&self, job_id: JobId) {
        match self {
            Self::Own(dir) => give_back(dir, job_id).await,
            Self::Shared(_) => {}
        }
    }
}

// `placement` with its paths absolute, as qBittorrent
// `SessionImpl::initLoadTorrentParams` makes them as a torrent is added: a
// relative save path is under the default save path, here `default_save`,
// the torrent's category directory, and a download path with no save path
// moves to the default save path once complete. A relative download path is
// under the default download path, which weaver has none of, so under the
// save path.
pub fn absolute_placement(placement: &Placement, default_save: &Location) -> Placement {
    let under = |base: &Location, path: &str| {
        if is_whole(path) {
            path.to_owned()
        } else {
            base.join(path).to_string()
        }
    };
    let save_path = match (&placement.save_path, &placement.download_path) {
        (Some(path), _) => Some(under(default_save, path)),
        (None, Some(_)) => Some(default_save.to_string()),
        (None, None) => None,
    };
    let download_base = save_path
        .as_deref()
        .map_or_else(|| default_save.clone(), Location::from_text);
    let download_path = placement
        .download_path
        .as_deref()
        .map(|path| under(&download_base, path));
    Placement {
        save_path,
        download_path,
        ..placement.clone()
    }
}

// Whether `path` names a place whole: a location on a share, or an absolute
// path on this machine.
pub(super) fn is_whole(path: &str) -> bool {
    Location::from_text(path).share_key().is_some() || Path::new(path).is_absolute()
}

// The place an operator or a client names as `text`. One that names a share
// may end in a separator, as a folder's name often does. A name on the share
// that no server can hold is refused; a text that names no share is the path
// on this machine it always was.
pub fn named_place(text: &str) -> Result<Location, LocationRefused> {
    let named = Location::parse(text).or_else(|refused| match text.trim_end_matches('/') {
        bare if bare.len() < text.len() => Location::parse(bare),
        _ => Err(refused),
    });
    named.or_else(|refused| match refused {
        LocationRefused::NameInvalid(_) => Err(refused),
        LocationRefused::HostMissing
        | LocationRefused::HostInvalid
        | LocationRefused::PortInvalid
        | LocationRefused::ShareMissing
        | LocationRefused::ShareInvalid(_) => Ok(Location::local(text)),
    })
}

// `path` as a torrent keeps it: a place on a share in its one spelling, and
// a path on this machine exactly as it was given.
fn kept_place(path: Option<String>) -> Result<Option<String>, AddError> {
    let Some(path) = path else {
        return Ok(None);
    };
    let place = named_place(path.trim())
        .map_err(|refused| AddError::Invalid(AddInvalid::Place(refused)))?;
    Ok(Some(match place.share_key() {
        Some(_) => place.to_string(),
        None => path,
    }))
}

// The category an add settled on before its source is read.
enum Admitted {
    // None named, or a name that cannot be a category.
    None,
    // One that is there.
    There(CategoryConfig),
    // One to make, at default settings, once the add goes ahead.
    ToMake(CategoryConfig),
}

impl Admitted {
    fn config(&self) -> Option<&CategoryConfig> {
        match self {
            Self::None => None,
            Self::There(category) | Self::ToMake(category) => Some(category),
        }
    }
}

// The folder `category`'s torrents go under.
fn category_folder(
    settings: &TorrentSettings,
    category: Option<&CategoryConfig>,
) -> Result<Location, AddError> {
    completion_parent(
        &settings.complete_root(),
        &settings.categories,
        category.map(|category| category.name.as_str()),
    )
    .map_err(|why| AddError::Invalid(AddInvalid::SaveFolder(why)))
}

// Where `placement` puts a torrent of `category` added by `caller`: a path
// that is not absolute resolved under the folder the torrent would save in
// (`absolute_placement`), and every path one the caller may save at
// (`may_place`). The one owner of that answer, for the add and for a
// caller that asks before it fetches anything for one.
fn placement_as(
    caller: CallerScope,
    settings: &TorrentSettings,
    category: Option<&CategoryConfig>,
    placement: &Placement,
) -> Result<Placement, AddError> {
    let relative = |path: &Option<String>| path.as_deref().is_some_and(|path| !is_whole(path));
    let placement = if relative(&placement.save_path)
        || relative(&placement.download_path)
        || (placement.download_path.is_some() && placement.save_path.is_none())
    {
        let parent = category_folder(settings, category)?;
        absolute_placement(placement, &parent)
    } else {
        placement.clone()
    };
    let placement = Placement {
        save_path: kept_place(placement.save_path)?,
        download_path: kept_place(placement.download_path)?,
        ..placement
    };
    if [&placement.save_path, &placement.download_path]
        .into_iter()
        .flatten()
        .any(|path| {
            !may_place(
                caller,
                Path::new(path.trim()),
                &settings.complete_dir,
                &settings.categories,
            )
        })
    {
        return Err(AddError::Forbidden(ForbiddenCause::OutsideSaveFolders));
    }
    // The layout the add names, else its category's, else the global one;
    // none of them leaves it as weaver's own.
    let layout = placement
        .layout
        .or_else(|| category.and_then(|category| category.content_layout))
        .or(settings.torrent.content_layout);
    Ok(Placement {
        layout,
        ..placement
    })
}

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum AddError {
    #[error("{0}")]
    Invalid(AddInvalid),
    #[error("{0}")]
    Refused(#[from] Refusal),
    #[error("already added as job {}", .0.0)]
    Duplicate(JobId),
    // A hybrid added once by each of its hashes: this add,
    // by its v1 hash, ends so that the add of `.0`, by its v2 hash, goes on.
    #[error("{}", weaver_torrent::AddEnded::Duplicate)]
    EndedFor(JobId),
    #[error("no network for this torrent: {0}")]
    NoNetwork(NoNetworkCause),
    #[error("{}", status::TORRENTS_OFF)]
    Off,
    #[error("{0}")]
    State(StateFault),
    // The caller may not save there (`may_place`).
    #[error("{0}")]
    Forbidden(ForbiddenCause),
}

// Why a magnet's fetched metainfo does not go into its run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum MetadataUnused {
    #[error("the magnet's fetch was ended")]
    FetchEnded,
    #[error("the magnet was removed")]
    Removed,
    #[error("the magnet's metainfo was refused")]
    Refused,
    #[error("the magnet's add was let go: {0}")]
    LetGo(LetGo),
}

// What lets a magnet's add go once its metainfo is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum LetGo {
    #[error("removed")]
    Removed,
    #[error("paused")]
    Paused,
    #[error("its route changed")]
    RouteChanged,
    #[error("its network changed")]
    NetworkChanged,
}

// What a torrent has from its add, written with it.
#[derive(Default)]
pub(super) struct Begins {
    // The peers it begins with: a magnet's `x.pe` ones, kept from its add
    // (libtorrent `parse_magnet_uri` makes them the add's peers, and
    // `torrent::write_resume_data` saves them).
    pub(super) peers: ResumePeers,
    // A magnet's web seeds until its metainfo is in.
    pub(super) pending: Vec<PendingWebSeed>,
    // The item it is added for.
    pub(super) snatch: Option<SnatchMade>,
    // The names its files have on disk, where the metainfo has others.
    pub(super) renamed: Renamed,
    // The levels of its files, when they are known before its metainfo is
    // read here.
    pub(super) levels: Vec<FilePriority>,
    // What it did before it was added. Its session, and so its announces,
    // counts from zero all the same.
    pub(super) counters: TorrentCounters,
    pub(super) origin: Origin,
}

// Where a torrent that is added comes from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum Origin {
    // Added here: by the operator, an automation or a rule.
    #[default]
    Added,
    // Another client had it, with its files and its history.
    AnotherClient,
}

// Why a torrent was not written.
pub(super) enum NotInserted {
    Refused(AddError),
    // Another torrent of its hashes is there: this one. What an add says of
    // that is `not_inserted`'s, which takes the live torrents: asked for once
    // the caller holds none.
    Duplicate(JobId),
}

// Why a caller that only controls is refused a save location.
pub(super) const OUTSIDE_SAVE_FOLDERS: &str =
    "this key may save only under the default save folder or a category's folder";

// The hashes a duplicate of a torrent going by `hashes` would share.
fn infohashes(hashes: InfoHashes) -> Vec<Infohash> {
    hashes
        .v1
        .map(|hash| Infohash::V1(hash.0))
        .into_iter()
        .chain(hashes.v2.map(|hash| Infohash::V2(hash.0)))
        .collect()
}

pub fn parse(bytes: &[u8]) -> Result<Parsed, AddError> {
    metainfo::parse(bytes).map_err(|fault| AddError::Invalid(AddInvalid::Metainfo(fault)))
}

// `parse` off the runtime: a large metainfo's decode and hashing are work
// for a blocking thread, not for the task that awaits it.
pub(super) async fn parse_off(bytes: &Bytes) -> Result<Parsed, AddError> {
    let bytes = bytes.clone();
    tokio::task::spawn_blocking(move || parse(&bytes))
        .await
        .map_err(|error| AddError::State(error.into()))?
}

// A magnet's add to its route's session: fetching its metadata, ended by a
// pause, which a resume starts again, or with its metadata in. Removing or
// pausing the torrent, or moving it to another route, aborts a running
// fetch, which lets its trackers go with one `stopped`.
pub enum Resolving {
    Fetching(MagnetFetch),
    // The old fetch must release its claim before its I2P replacement
    // asks the same session for the same hash.
    Restarting,
    Paused,
    // Its metadata is in, and the same add goes on to put it in its
    // session (`TorrentService::metadata_in`). Nothing aborts it, and
    // nothing else joins the torrent to a session meanwhile: a pause, a
    // move or a removal ends the add from within.
    Adding,
}

pub struct MagnetFetch {
    task: tokio::task::AbortHandle,
    pub(super) terms: PeerTerms,
    // Closes when the fetch's task has ended, which releases the hash before
    // a replacement fetch asks the same session for it.
    pub(super) ended: tokio::sync::watch::Receiver<()>,
}

impl MagnetFetch {
    pub fn abort(&self) {
        self.task.abort();
    }
}

// Where a magnet's add under way is, for the other add of its hybrid
// (`TorrentService::other_add`): the hashes it named and its route.
enum OtherAdd {
    // On the session of the add that asks: it has its claim there, waits for
    // the asking add's to be over, is about to claim, or has ended there and
    // is about to fail.
    Here {
        named: InfoHashes,
        key: RouteKey,
    },
    // On another session, which runs, and has its claim or is about to.
    Running {
        named: InfoHashes,
        key: RouteKey,
        session: Arc<Session>,
    },
    // Its fetch waits for its route's session, which claims nothing yet.
    Opening {
        named: InfoHashes,
        key: RouteKey,
    },
}

// Where a magnet's add stands once its metadata is in, for the step after
// the add (see `TorrentService::metadata_in`).
enum AddEnd {
    // Its session builds the torrent: the step after the add makes it the
    // torrent's run. Its gate is held until then, so a removal waits for
    // the session to have it, then takes it out.
    Joins(Box<super::restore::Join>, tokio::sync::OwnedMutexGuard<()>),
    // Its add ended short of its session, for a pause, a move or a change
    // of its route's terms: it joins its session as any stored torrent
    // does.
    LetGo,
    // Nothing more: it failed, or is gone.
    Done,
    // Its metainfo was refused: it fails for that.
    Failed(AddError),
}

// Whether a magnet's metainfo was admitted (`TorrentService::prepare`):
// ready to join its session, or gone, removed or failed meanwhile.
// Ready with the web seeds it held until its metainfo, now in it.
enum Prepared {
    Ready(Vec<WebSeed>),
    Gone,
}

// How far one placing of a magnet's files got.
enum Step {
    Done(Prepared),
    // Nothing was written: a file of it is one this job, on its way out, is
    // about to delete.
    FilesLeaving(JobId),
    // Nothing was written: another torrent was stored under one of these
    // hashes, which the magnet's link did not name, since the duplicate
    // check. The write's error.
    HashHeld(InfoHashes, AddError),
}

// What a magnet's metadata step reads of the torrent as it claims it.
struct Taking {
    record: TorrentRecord,
    web_seeds: Vec<WebSeed>,
    trackers: Vec<TrackerEntry>,
    // Its peers to write with the metainfo, none when they are its own.
    peers: Option<ResumePeers>,
    saved: Arc<std::sync::Mutex<crate::torrents::saved_peers::PeersSaved>>,
}

// What a magnet's metadata step got to, for `took` to set on the torrent:
// its record with the metainfo's identity and place, the metainfo itself
// once it is in it, what its write wrote once that landed, and what the
// metainfo made of it.
struct Took {
    record: TorrentRecord,
    // The names its files have on disk, where the metainfo has others.
    renamed: Arc<Renamed>,
    metainfo: bool,
    written: Option<Written>,
    made: Option<super::restore::MetainfoMade>,
}

// What a magnet's metainfo write wrote with it.
struct Written {
    peers: Option<ResumePeers>,
    operator: Vec<String>,
    trackers: Vec<TrackerEntry>,
}

/// The longest magnet link an add takes, in bytes: the bound on any text a
/// submission gives, so every intake takes the same links. The links
/// sites and trackers write run to a few kilobytes.
pub const MAX_MAGNET_LINK_BYTES: usize =
    weaver_server_composition::ingest::classify::SUBMISSION_TEXT_LIMIT_BYTES;

/// The most trackers (`tr=`) an added magnet keeps, the first in its link's
/// order. Sites write a few tens.
pub const MAX_MAGNET_TRACKERS: usize = 1_000;

// The magnet `uri` is. It is measured before it is read: a link past the
// bound costs no parse.
fn linked(uri: &str) -> Result<Magnet, AddError> {
    if uri.len() > MAX_MAGNET_LINK_BYTES {
        return Err(AddError::Invalid(AddInvalid::MagnetTooLong));
    }
    Magnet::parse(uri).map_err(|error| AddError::Invalid(AddInvalid::NotAMagnet(error.into())))
}

// The trackers a magnet's link names (`tr=`), as its add keeps them: the
// first `MAX_MAGNET_TRACKERS`, in the link's order. The add is never refused
// for them: those left out are told in one line, with how many and no URL.
fn link_trackers(urls: &[String]) -> &[String] {
    if urls.len() > MAX_MAGNET_TRACKERS {
        tracing::warn!(
            named = urls.len(),
            kept = MAX_MAGNET_TRACKERS,
            left_out = urls.len() - MAX_MAGNET_TRACKERS,
            "a magnet's trackers past the limit were left out"
        );
    }
    &urls[..urls.len().min(MAX_MAGNET_TRACKERS)]
}

// The web seeds a magnet's link names (`ws=`), or another client saved with
// a torrent, as it holds them until its
// metainfo is in: each that reads as a web seed URL (`web_seed_url`) and is
// within `MAX_ADDED_WEB_SEED_URL_BYTES`, as written, once, the first
// `MAX_ADDED_WEB_SEEDS` of them. The add is never refused for them: those
// left out are told in one line, with how many and why and no URL.
pub(super) fn link_web_seeds(urls: &[String]) -> Vec<PendingWebSeed> {
    let (mut long, mut invalid, mut past) = (0_usize, 0_usize, 0_usize);
    let mut kept: Vec<PendingWebSeed> = Vec::new();
    for url in urls {
        if url.len() > MAX_ADDED_WEB_SEED_URL_BYTES {
            long += 1;
        } else if super::trackers::web_seed_url(url).is_err() {
            invalid += 1;
        } else if kept.iter().any(|seed| same_web_seed_url(&seed.url, url)) {
        } else if kept.len() == MAX_ADDED_WEB_SEEDS {
            past += 1;
        } else {
            kept.push(PendingWebSeed {
                url: url.clone(),
                named_by: NamedBy::Torrent,
            });
        }
    }
    if long + invalid + past > 0 {
        tracing::warn!(
            left_out = long + invalid + past,
            too_long = long,
            not_a_web_seed_url = invalid,
            past_the_limit = past,
            max_url_bytes = MAX_ADDED_WEB_SEED_URL_BYTES,
            max_web_seeds = MAX_ADDED_WEB_SEEDS,
            "a torrent's web seeds were left out"
        );
    }
    kept
}

// A magnet's web seeds until its metainfo, as its session takes them.
pub(super) fn session_seeds(pending: &[PendingWebSeed]) -> Vec<WebSeed> {
    pending
        .iter()
        .map(|seed| WebSeed {
            url: seed.url.clone(),
            kind: WebSeedKind::Url,
            named_by: seed.named_by,
        })
        .collect()
}

struct MagnetLink {
    listed: Arc<[TrackerEntry]>,
    uri: String,
    tiers: Option<Vec<Vec<Tracker>>>,
}

// What a magnet's add began with, for its metadata hook.
struct FetchAdd {
    session: Arc<Session>,
    scope: TorrentScope,
    i2p: bool,
    identity: Identity,
    terms: PeerTerms,
    names: Arc<crate::torrents::naming::TorrentNames>,
    // The peers and bans its add was given.
    saved: ResumePeers,
    end: Arc<std::sync::Mutex<Option<AddEnd>>>,
}

impl TorrentService {
    // Add a torrent. A metainfo becomes a job at once; a magnet needs its
    // route's session to fetch the metainfo, and becomes one when it has.
    /// Whether the route a torrent in `scope` would take carries DHT, so a
    /// magnet with no trackers can find its peers there.
    pub async fn carries_dht(&self, scope: TorrentScope) -> bool {
        let plan = self.inner.sessions.routes().plan(scope);
        let (plan, _) = self.placed(&plan, None).await;
        self.inner.sessions.carries_dht(&plan).await
    }

    /// The same loaded IP filter used when a route opens its session.
    pub async fn ip_filter(
        &self,
        torrent: &TorrentConfig,
    ) -> Result<weaver_torrent::IpFilter, crate::torrents::sessions::BlocklistFault> {
        self.inner.sessions.ip_filter(torrent).await
    }

    /// Add the torrent `request` names, as the server itself adds it: its
    /// save location is not checked against a caller's. An entry point
    /// that takes a save location from a caller adds through `add_as`.
    pub async fn add(&self, request: AddRequest) -> Result<JobId, AddError> {
        self.add_as(CallerScope::Local, request).await
    }

    /// Whether `caller` may add a torrent of `category` at `placement`:
    /// the answer [`Self::add_as`] gives before it looks at the torrent
    /// itself, from the same owner (`admitted`). Asked before anything is
    /// fetched for the add, so an add that would be refused for torrents
    /// being off, for a category that is not there, for a folder that does
    /// not resolve or for a place the caller may not save at reaches no
    /// host.
    pub fn may_add_at(
        &self,
        caller: CallerScope,
        category: Option<&str>,
        placement: &Placement,
    ) -> Result<(), AddError> {
        self.admitted(caller, category, placement).map(|_| ())
    }

    // What every add settles before its source is read: torrents take new
    // ones, its paths, made absolute, are ones `caller` may save at
    // (`placement_as`), and its category is there or is one to make. The
    // one owner of those answers, for the add and for `may_add_at`.
    //
    // A name no category matches (by name in any letter case, then by
    // alias, `resolve_category_config`) is one to make, as qBittorrent's
    // add makes it (`SessionImpl::addTorrent_impl`, sessionimpl.cpp:2853-
    // 2857); a name that cannot be a category adds the torrent with none,
    // as there. A category to make has no folder of its own: it saves
    // under the default save folder, and so grants a key held to the save
    // folders no place it did not have. Nothing is made here.
    fn admitted(
        &self,
        caller: CallerScope,
        category: Option<&str>,
        placement: &Placement,
    ) -> Result<(TorrentSettings, Admitted, Placement), AddError> {
        // Off, a wind-down's sessions open included: no torrent is new.
        let settings = self.settings();
        if !self.takes_new() {
            return Err(AddError::Off);
        }
        let category = match category.filter(|name| !name.trim().is_empty()) {
            Some(name) => match resolve_category_config(&settings.categories, name) {
                Some(category) => Admitted::There(category.clone()),
                None => match validate_category_path_component(name) {
                    Ok(name) if self.inner.categories.get().is_some() => {
                        Admitted::ToMake(CategoryConfig::named(name))
                    }
                    Ok(_) => {
                        // A service with nowhere to make one in refuses
                        // it, a place the caller may not save at first.
                        if let Err(refused @ AddError::Forbidden(_)) =
                            placement_as(caller, &settings, None, placement)
                        {
                            return Err(refused);
                        }
                        return Err(AddError::Invalid(AddInvalid::NoCategory(name.to_owned())));
                    }
                    Err(_) => Admitted::None,
                },
            },
            None => Admitted::None,
        };
        let placement = placement_as(caller, &settings, category.config(), placement)?;
        Ok((settings, category, placement))
    }

    // The category `admitted` found for an add, made now when it is one to
    // make, and the settings that hold it. Two adds that name one new
    // category make one (`categories::make_category`).
    async fn made(
        &self,
        settings: TorrentSettings,
        category: Admitted,
    ) -> Result<(TorrentSettings, Option<CategoryConfig>), AddError> {
        let category = match category {
            Admitted::None => return Ok((settings, None)),
            Admitted::There(category) => return Ok((settings, Some(category))),
            Admitted::ToMake(category) => category,
        };
        let Some(config) = self.inner.categories.get() else {
            return Err(AddError::Invalid(AddInvalid::NoCategory(category.name)));
        };
        let held = weaver_server_settings::categories::category_writes().await;
        let made = weaver_server_settings::categories::make_category(
            &held,
            config,
            &self.inner.db,
            category,
        )
        .await
        .map_err(|error| AddError::State(state_error(error)))?;
        let category = made.category().clone();
        drop(held);
        tracing::info!(id = category.id, name = %category.name, "category made for a torrent added in it");
        // The torrents' settings hold it from now on, as they would after
        // the settings were handed on again.
        let settings = {
            let mut held = self
                .inner
                .settings
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !held.categories.iter().any(|there| there.id == category.id) {
                held.categories.push(category.clone());
            }
            TorrentSettings {
                categories: held.categories.clone(),
                ..settings
            }
        };
        Ok((settings, Some(category)))
    }

    /// Add the torrent `request` names for `caller`, who must be allowed
    /// its save and download paths once they are absolute (`may_place`).
    pub async fn add_as(
        &self,
        caller: CallerScope,
        request: AddRequest,
    ) -> Result<JobId, AddError> {
        let mut request = request;
        let (settings, category, placement) =
            self.admitted(caller, request.category.as_deref(), &request.placement)?;
        request.placement = placement;
        // A category to make is made once the add is past every refusal of
        // the caller's and of the torrent's, as qBittorrent's add makes it
        // past its own (`SessionImpl::addTorrent_impl`).
        match request.source.clone() {
            AddSource::Metainfo(bytes) => {
                let bytes = Bytes::from(bytes);
                let parsed = parse_off(&bytes).await?;
                let left_out = self.admit(&parsed.manifest).await?;
                self.duplicate(parsed.hashes).await?;
                let (settings, category) = self.made(settings, category).await?;
                let job_id = self.reserve().await?;
                let incomplete = self
                    .incomplete_placement(
                        &settings,
                        category.as_ref(),
                        &request.placement,
                        Some((&bytes, &parsed)),
                        job_id,
                    )
                    .await?;
                let download_dir = incomplete
                    .as_ref()
                    .and_then(|placement| placement.download_path.clone());
                if let Some(placement) = incomplete {
                    request.placement = placement;
                }
                let mut record = self.record(
                    job_id,
                    &request,
                    category.as_ref(),
                    parsed.hashes,
                    parsed.manifest.name.clone(),
                    TorrentSource::Metainfo,
                    Some(bytes),
                );
                let placed = self
                    .place(
                        &settings,
                        category.as_ref(),
                        &record,
                        &parsed.manifest,
                        job_id,
                    )
                    .await;
                let folder = match placed {
                    Ok(folder) => folder,
                    Err(error) => {
                        if let Some(download_dir) = &download_dir {
                            give_back(download_dir, job_id).await;
                        }
                        return Err(error);
                    }
                };
                folder.put_on(&mut record);
                let renamed = match names_of(&record, &parsed.layout).await {
                    Ok(renamed) => renamed,
                    Err(error) => {
                        folder.give_back(job_id).await;
                        if let Some(download_dir) = &download_dir {
                            give_back(download_dir, job_id).await;
                        }
                        return Err(error);
                    }
                };
                record.seed_mode = request.placement.seed_mode
                    && whole_there(&record, &parsed.layout, &renamed).await;
                record.private = parsed.private;
                let held =
                    held_at(&record, held_tops(current_names(&parsed.layout, &renamed))).await;
                let begins = Begins {
                    renamed,
                    ..Begins::default()
                };
                let torrent = match self
                    .insert(record, &parsed.trackers, Some(held), begins)
                    .await
                {
                    Ok(torrent) => torrent,
                    Err(why) => {
                        let error = self.not_inserted(why).await;
                        folder.give_back(job_id).await;
                        if let Some(download_dir) = &download_dir {
                            give_back(download_dir, job_id).await;
                        }
                        return Err(error);
                    }
                };
                // On the heap, once an add: it holds the torrent and its first
                // attach, and the caller's future would hold both.
                Box::pin(self.begin_added(
                    torrent,
                    &parsed,
                    &left_out,
                    &request.tags,
                    Origin::Added,
                ))
                .await;
                Ok(job_id)
            }
            AddSource::Magnet(uri) => {
                let magnet = linked(&uri)?;
                let hashes = magnet.info_hashes();
                self.duplicate(hashes).await?;
                let (settings, category) = self.made(settings, category).await?;
                let trackers: Vec<TrackerEntry> = link_trackers(&magnet.trackers)
                    .iter()
                    .enumerate()
                    .filter_map(|(tier, url)| tracker(tier as u32, url.as_bytes()))
                    .collect();
                // A link past the tracker bound fetches from those it kept
                // alone, not from the whole link.
                let tiers = (magnet.trackers.len() > MAX_MAGNET_TRACKERS)
                    .then(|| super::tracker_tiers(&trackers));
                let rules = self.rules();
                let rule = rules.rule_for(trackers.iter().map(|tracker| tracker.url.as_str()));
                let scope = settings.scope(category.as_ref().map(|category| category.id), rule);
                let plan = self.inner.sessions.routes().plan(scope);
                let (plan, pin) = self.placed(&plan, None).await;
                // Answered without waiting on its route (libtorrent
                // `session_impl::add_torrent` starts a magnet at once): the
                // fetch opens the route's session by itself. A magnet with
                // no trackers and no peers is refused here when the route's
                // session runs and carries no DHT; one whose route is not
                // open yet is told so by its fetch, once the route is.
                if magnet.trackers.is_empty()
                    && magnet.peers.is_empty()
                    && let Some(session) = self.inner.sessions.running_session(&plan).await
                    && !self.inner.sessions.runs_dht(&session)
                {
                    return Err(AddError::NoNetwork(NoNetworkCause::NeedsDht));
                }
                let job_id = self.reserve().await?;
                let incomplete = self
                    .incomplete_placement(
                        &settings,
                        category.as_ref(),
                        &request.placement,
                        None,
                        job_id,
                    )
                    .await?;
                let download_dir = incomplete
                    .as_ref()
                    .and_then(|placement| placement.download_path.clone());
                if let Some(placement) = incomplete {
                    request.placement = placement;
                }
                let name = magnet
                    .name
                    .clone()
                    .unwrap_or_else(|| hashes.best().as_string());
                // A magnet has no files to seed until its metainfo is in
                // hand (libtorrent `torrent_flags::seed_mode` needs the
                // metainfo at add): it downloads.
                let mut record = self.record(
                    job_id,
                    &request,
                    category.as_ref(),
                    hashes,
                    name,
                    TorrentSource::Magnet,
                    None,
                );
                record.pool_member = pin;
                // Nothing placed, nothing held, until its metainfo is. Its
                // `x.pe` peers are its own from here: every start of it,
                // its fetch's included, begins with them.
                let peers = ResumePeers {
                    peers: magnet.peers.clone(),
                    ..ResumePeers::default()
                };
                // Its `ws=` seeds are kept with it until its metainfo is in,
                // whichever fetch brings it (libtorrent keeps a magnet's
                // `url_seeds` with the torrent from its add).
                let begins = Begins {
                    peers,
                    pending: link_web_seeds(&magnet.web_seeds),
                    snatch: None,
                    renamed: Renamed::new(),
                    origin: Origin::Added,
                    ..Begins::default()
                };
                let mut torrent = match self.insert(record, &trackers, None, begins).await {
                    Ok(torrent) => torrent,
                    Err(why) => {
                        let error = self.not_inserted(why).await;
                        if let Some(download_dir) = &download_dir {
                            give_back(download_dir, job_id).await;
                        }
                        return Err(error);
                    }
                };
                self.tag_added(job_id, &request.tags).await;
                let listed = Arc::clone(&torrent.trackers);
                torrent
                    .route
                    .set(Some(plan.key.clone()), &self.inner.route_loads);
                self.raise_script_event(&torrent, QueueEvent::TorrentAdded);
                self.enqueue(torrent).await;
                self.resolve_link(job_id, Some(MagnetLink { listed, uri, tiers }))
                    .await;
                self.inner.counters.event(TorrentEvent::Added);
                self.publish_added(job_id).await;
                Ok(job_id)
            }
        }
    }

    // A torrent just written, whose metainfo is `parsed`, begins: tagged,
    // its metainfo given to it but for the files `left_out`, in the queue
    // and on its way to its route's session.
    pub(super) async fn begin_added(
        &self,
        mut torrent: Live,
        parsed: &Parsed,
        left_out: &[usize],
        tags: &[String],
        origin: Origin,
    ) {
        let job_id = torrent.record.job_id;
        self.tag_added(job_id, tags).await;
        let made = self.give_metainfo(&mut torrent, parsed, left_out).await;
        // Raised for an add, never for a restore (qBittorrent emits
        // `torrentAdded` from `addTorrent_impl` alone), nor for one that was
        // added to another client long ago.
        match origin {
            Origin::Added => self.raise_script_event(&torrent, QueueEvent::TorrentAdded),
            Origin::AnotherClient => {}
        }
        self.enqueue(torrent).await;
        // Answered without waiting on its route: it reads as opening
        // until its route's session is open, then goes on by itself.
        match made {
            Ok(whole) => {
                if whole {
                    self.inner.signal.look(job_id);
                }
                self.spawn_attach(job_id).await;
            }
            Err(error) => self.fail(job_id, FailCause::Metainfo(error)).await,
        }
        self.inner.counters.event(TorrentEvent::Added);
        self.publish_added(job_id).await;
    }

    // A torrent just added takes the tags it was added with. It is in the
    // store already, so a tag that cannot be written leaves it untagged
    // rather than undoing the add.
    pub(super) async fn tag_added(&self, job_id: JobId, tags: &[String]) {
        let tags = tags.to_vec();
        if let Err(error) = self
            .db(move |db| db.tag_new_job(job_id, tags.iter().map(String::as_str)))
            .await
        {
            tracing::warn!(job_id = job_id.0, error = %error, "could not tag a torrent");
        }
    }

    // A torrent just added joins the live ones last in the queue. No
    // earlier torrent's turn or rank moves for it, so its own follow from
    // the queue's end as the last pass left it, which it then extends: an
    // add reads no other torrent. Whatever changed since that pass is
    // settled at the next. One that took its place before another added
    // since, and arrives after it, asks for that pass now: the turns given
    // since are out of order.
    pub(super) async fn enqueue(&self, mut torrent: Live) {
        let mut live = self.inner.live.lock().await;
        let settings = self.settings();
        let rules = self.rules();
        let holds = self.holds();
        let now = self.inner.clock.unix_ms();
        let queued = queued(&settings, &rules, &torrent, now);
        let place = (torrent.record.queue_position, torrent.record.job_id);
        {
            let mut end = self
                .inner
                .queue_end
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let mut turn = end.slots.take(&queued, &holds);
            // Added while the stored torrents are still being read, it
            // waits for its turn among all of them: the pass at the load's
            // end gives it, and its place past every one of them.
            // Asked under the lock the load ends under, so its place is
            // given by the load's end or is its own already. A load whose
            // page failed lets the torrents here run meanwhile.
            let partial = {
                let mut marks = locked(&self.inner.load_marks);
                let loading = self.loading();
                if loading {
                    marks.asked.push(Asked::Added(torrent.record.job_id));
                }
                loading && marks.fault.is_none()
            };
            if partial {
                turn.active &= queued.forced || queued.seeding;
            }
            if end.last.is_some_and(|last| place < last) {
                self.inner.signal.want_pass();
            } else {
                end.last = Some(place);
            }
            take_turn(&mut torrent, &queued, turn, &holds, now);
        }
        // There is a torrent from here, not from the next publish.
        self.inner.presence.send_if_modified(|presence| {
            let was = *presence;
            presence.note(&torrent);
            *presence != was
        });
        // The look its store's handover began may have ended, its disk not
        // told, before the torrent was here: a reading looks again only for
        // the torrents it finds here, and found none. So it is looked up as
        // it joins, under the lock a reading's looks wait on, unless a look
        // is out or it is listed to be looked up again.
        if self.inner.env.capacity.is_some()
            && !torrent.complete()
            && let Some(intake) = &torrent.intake
            && intake.room().place().is_none()
        {
            self.look_for_place(torrent.record.job_id, intake, super::files_dir(&torrent));
        }
        live.insert(torrent.record.job_id, torrent);
    }

    // The files of `manifest.paths`, by index, that admission leaves out.
    pub(super) async fn admit(&self, manifest: &Manifest) -> Result<Vec<usize>, AddError> {
        let policy = self
            .db(|db| db.post_processing_settings())
            .await
            .map_err(|error| AddError::State(state_error(error)))?;
        Ok(admission::admit(&policy, manifest)?)
    }

    pub(super) async fn duplicate(&self, hashes: InfoHashes) -> Result<(), AddError> {
        let hashes = infohashes(hashes);
        #[cfg(any(test, feature = "test-support"))]
        if (self.inner.holds.seams.duplicate_unseen)
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Ok(());
        }
        match self.db(move |db| db.torrent_job_by_infohash(&hashes)).await {
            Ok(Some(existing)) => Err(self.already(existing).await),
            Ok(None) => Ok(()),
            Err(error) => Err(AddError::State(state_error(error))),
        }
    }

    // The duplicate check of the metainfo of the magnet of `job_id`, by the
    // hashes its link did not name, `unknown`, beside those it `named`. A
    // hybrid added once by each of its hashes resolves as its session
    // resolves two adds that meet there (`weaver_torrent::Session::end_add`,
    // the operator's ruling of 2026-12-15): when the other is a magnet whose
    // add is under way, on `on` or on another session, that session open or
    // still opening, the add that named the v2 hash goes on and the other
    // ends with the duplicate error. The add by the v2 hash ends the
    // other's add on its session while that add still fetches, before its
    // metadata hook begins, or drops its fetch when it has claimed nothing
    // yet, so it never does; then it fails the other and waits for it to
    // leave (`ended_as_duplicate`). The add by the v1 hash ends itself. One
    // that failed and is on its way to history is waited for, and its hashes
    // are free then: `retired` rings as it leaves. Anything else the
    // duplicate check refuses.
    async fn duplicate_of_magnet(
        &self,
        job_id: JobId,
        unknown: InfoHashes,
        named: InfoHashes,
        on: Option<&Arc<Session>>,
    ) -> Result<(), AddError> {
        let mut retired = self.inner.retired.subscribe();
        // One found stored that is neither live nor on its way to history.
        let mut stays = None;
        let (on, other, add) = loop {
            retired.borrow_and_update();
            let hashes = infohashes(unknown);
            let other = match self.db(move |db| db.torrent_job_by_infohash(&hashes)).await {
                Ok(Some(other)) => other,
                Ok(None) => return Ok(()),
                Err(error) => return Err(AddError::State(state_error(error))),
            };
            let Some(on) = on.filter(|_| other != job_id) else {
                return Err(self.already(other).await);
            };
            if let Some(add) = self.other_add(other, on).await {
                break (on, other, add);
            }
            let leaving = {
                let live = self.inner.live.lock().await;
                (!live.contains_key(&other)).then(|| locked(&self.inner.leaving).contains(&other))
            };
            match (leaving, self.already(other).await) {
                // Its history write was lost, or it left since its row was
                // read: then the next read finds it gone.
                (Some(false), AddError::Duplicate(_)) if stays != Some(other) => {
                    stays = Some(other);
                }
                (Some(true), AddError::Duplicate(_)) => {
                    if retired.changed().await.is_err() {
                        return Err(AddError::Duplicate(other));
                    }
                }
                (_, refused) => return Err(refused),
            }
        };
        if named.v2.is_none() {
            return Err(AddError::EndedFor(other));
        }
        let (OtherAdd::Here {
            named: other_named,
            ref key,
        }
        | OtherAdd::Running {
            named: other_named,
            ref key,
            ..
        }
        | OtherAdd::Opening {
            named: other_named,
            ref key,
        }) = add;
        {
            let live = self.inner.live.lock().await;
            // Under the live lock: its metadata hook, which takes this lock
            // first, has done nothing yet, and is dropped where it waits.
            if let Some(torrent) = live.get(&other)
                && let Some(Resolving::Fetching(fetch)) = &torrent.resolving
                && torrent.route.key() == Some(key)
            {
                let ended = match &add {
                    OtherAdd::Here { .. } => {
                        on.end_add(other_named, weaver_torrent::AddEnded::Duplicate)
                    }
                    OtherAdd::Running { session, .. } => {
                        session.end_add(other_named, weaver_torrent::AddEnded::Duplicate);
                        true
                    }
                    OtherAdd::Opening { .. } => false,
                };
                // It stays marked as fetching, so nothing fetches it
                // again before it is failed below.
                if !ended {
                    fetch.abort();
                    self.inner.counters.fetch(FetchOutcome::Cancelled);
                }
            }
        }
        self.ended_as_duplicate(job_id, other_named).await;
        self.duplicate(unknown).await
    }

    // Where the add of `job_id` is under way, while it is a magnet without
    // its metainfo, for an add on `on`. On `on` itself it counts from its
    // resume until it leaves the live torrents: between two fetches, and
    // once its session ended it and before it is failed for that.
    async fn other_add(&self, job_id: JobId, on: &Arc<Session>) -> Option<OtherAdd> {
        // Whether its add runs, and whether it still fetches.
        let (named, key, adding, fetching) = {
            // Whether it has its metainfo is read once a metadata step of
            // it has set it.
            let live = self.live_for_edit(&[job_id]).await;
            let torrent = live.get(&job_id)?;
            let (adding, fetching) = match &torrent.resolving {
                Some(Resolving::Fetching(_)) => (true, true),
                Some(Resolving::Adding) => (true, false),
                Some(Resolving::Restarting) | None if torrent.resumed() => (false, false),
                Some(Resolving::Restarting | Resolving::Paused) | None => return None,
            };
            if torrent.removing || torrent.record.metainfo.is_some() {
                return None;
            }
            let key = torrent.route.key()?.clone();
            (hashes_of(&torrent.record), key, adding, fetching)
        };
        match self.inner.sessions.running_on(&key).await {
            Some(session) if Arc::ptr_eq(&session, on) => Some(OtherAdd::Here { named, key }),
            Some(session) => adding.then_some(OtherAdd::Running {
                named,
                key,
                session,
            }),
            // One whose metadata is in had its session, which runs no more.
            None => fetching.then_some(OtherAdd::Opening { named, key }),
        }
    }

    /// The magnet whose add its session ended as a duplicate so that the
    /// add of `job_id` goes on, the one going by `ended`, fails with that
    /// error before `job_id` takes the hashes it holds: a hybrid added once
    /// by each of its hashes. Only a magnet still without its metainfo is
    /// one. Its own add's end fails it too, and may have begun to: one that
    /// has left the live torrents and whose job has not reached the
    /// finished jobs is on its way to history, and is waited for, so the
    /// hashes it holds are free before `job_id` takes them. One being
    /// removed is failed too, which its removal keeps for itself: it ends
    /// retired by the removal, or failed with this when the removal's mark
    /// is refused. Every wait ends when `retired` rings for it; one whose
    /// history write was lost leaves its row stored with no ring to come,
    /// and is not waited for: the duplicate check refuses then.
    pub async fn ended_as_duplicate(&self, job_id: JobId, ended: InfoHashes) {
        let mut retired = self.inner.retired.subscribe();
        loop {
            retired.borrow_and_update();
            let hashes = infohashes(ended);
            let Ok(Some(other)) = self.db(move |db| db.torrent_job_by_infohash(&hashes)).await
            else {
                return;
            };
            if other == job_id {
                return;
            }
            // Whether it has its metainfo is read once a metadata step of
            // it has set it.
            let fails = match self.live_for_edit(&[other]).await.get(&other) {
                None if locked(&self.inner.leaving).contains(&other) => false,
                // Stored, and nothing more comes of it in this run.
                None => return,
                // A torrent with its metainfo: the duplicate check refuses.
                Some(torrent) if torrent.record.metainfo.is_some() => return,
                Some(_) => true,
            };
            if fails {
                self.fail(other, FailCause::AddedTwice).await;
            }
            if retired.changed().await.is_err() {
                return;
            }
        }
    }

    // Why an add of a torrent that is already `job_id` is refused: still
    // being removed when a removal has marked it, a duplicate otherwise.
    // The add never waits on that removal.
    async fn already(&self, job_id: JobId) -> AddError {
        match self.db(move |db| db.torrent_is_retiring(job_id)).await {
            Ok(true) => AddError::Refused(Refusal::Removing(job_id)),
            Ok(false) => AddError::Duplicate(job_id),
            Err(error) => AddError::State(state_error(error)),
        }
    }

    // What the add of a torrent that was not written says of it.
    pub(super) async fn not_inserted(&self, why: NotInserted) -> AddError {
        match why {
            NotInserted::Refused(error) => error,
            NotInserted::Duplicate(existing) => self.already(existing).await,
        }
    }

    /// The metadata the torrent of `job_id` was added with, read from its
    /// row alone: what a duplicate add compares its request with.
    pub async fn added_metadata(&self, job_id: JobId) -> Result<Vec<(String, String)>, AddError> {
        self.db(move |db| db.torrent_metadata(job_id))
            .await
            .map_err(|error| AddError::State(state_error(error)))
    }

    pub(super) async fn reserve(&self) -> Result<JobId, AddError> {
        self.db(|db| db.reserve_next_job_id())
            .await
            .map_err(|error| AddError::State(state_error(error)))
    }

    // Where an add downloads when neither it nor anything it names gives a
    // download path: a folder of its own, named for its job, made and
    // marked now under its category's incomplete folder, else the global
    // one unless the category turned it off, moving once complete to where it would have gone without one
    // (qBittorrent's category and session download paths). None for an add
    // with a download path of its own, one that turned the download path
    // off, one that seeds what is there, with no incomplete folder set, or
    // whose files are already where they go: it stays as `placement` asks.
    // With no save path the torrent goes where its category's would; with
    // no layout either, in a folder of its own there, as weaver lays it.
    async fn incomplete_placement(
        &self,
        settings: &TorrentSettings,
        category: Option<&CategoryConfig>,
        placement: &Placement,
        metainfo: Option<(&Bytes, &Parsed)>,
        job_id: JobId,
    ) -> Result<Option<Placement>, AddError> {
        if placement.download_path.is_some() || placement.no_download_path || placement.seed_mode {
            return Ok(None);
        }
        let global = settings.torrent.incomplete_dir.as_deref();
        let incomplete = match category {
            Some(category) => category
                .incomplete
                .resolve(&category.name, global)
                .map_err(|error| AddError::Invalid(AddInvalid::IncompleteFolder(error)))?,
            None => global.map(Path::to_path_buf),
        };
        let Some(incomplete) = incomplete else {
            return Ok(None);
        };
        let incomplete = Location::from_text(&incomplete.to_string_lossy());
        let (save_path, layout) = match (&placement.save_path, placement.layout) {
            (Some(save_path), layout) => (Location::from_text(save_path), layout),
            (None, layout) => (
                category_folder(settings, category)?,
                layout.or(Some(ContentLayout::Subfolder)),
            ),
        };
        // Files already where they go are checked there, not fetched again
        // elsewhere. A folder weaver claims is new, and holds none.
        if let Some((bytes, parsed)) = metainfo {
            let manifest = &parsed.manifest;
            let foldered = layout
                .unwrap_or(ContentLayout::Original)
                .foldered(manifest.single_file);
            let there = match (&placement.save_path, foldered) {
                (Some(_), true) => Some(save_path.join(admission::output_name(manifest))),
                (None, true) => None,
                (_, false) => Some(save_path.clone()),
            };
            if let Some(there) = there {
                let mut names = manifest.paths.clone();
                let (bytes, layout) = (bytes.clone(), Arc::clone(&parsed.layout));
                let any = tokio::task::spawn_blocking(move || {
                    let under = names_under(&bytes, &layout, name_rules(&there))?;
                    names.extend(under.into_values());
                    Ok(files::any_there(&there, &names))
                })
                .await
                .map_err(|error| AddError::State(error.into()))?
                .map_err(|why| AddError::Invalid(AddInvalid::Metainfo(why)))?;
                if any {
                    return Ok(None);
                }
            }
        }
        let dir = claim_complete_destination_path(
            &incomplete,
            &job_id.0.to_string(),
            job_id,
            &HashSet::new(),
        )
        .await
        .map_err(|error| AddError::State(StateFault::DownloadFolder(error.into())))?;
        let db = self.inner.db.clone();
        let marked = dir.clone();
        tokio::task::spawn_blocking(move || mark_storage(&db, &marked, job_id, false))
            .await
            .map_err(|error| AddError::State(error.into()))?;
        Ok(Some(Placement {
            save_path: Some(save_path.to_string()),
            layout,
            download_path: Some(dir.to_string()),
            ..placement.clone()
        }))
    }

    // The torrent's directory under its category's parent, taken on disk
    // now: its output name, suffixed with the job's id when that is taken.
    async fn claim_dir(
        &self,
        settings: &TorrentSettings,
        category: Option<&CategoryConfig>,
        manifest: &Manifest,
        job_id: JobId,
    ) -> Result<String, AddError> {
        let parent = category_folder(settings, category)?;
        let dir = claim_complete_destination_path(
            &parent,
            &admission::output_name(manifest),
            job_id,
            &HashSet::new(),
        )
        .await
        .map_err(|error| AddError::State(StateFault::Directory(error.into())))?;
        let db = self.inner.db.clone();
        let marked = dir.clone();
        tokio::task::spawn_blocking(move || mark_storage(&db, &marked, job_id, false))
            .await
            .map_err(|error| AddError::State(error.into()))?;
        Ok(dir.to_string())
    }

    // Where a torrent's files go, as `record` asks. Without a save path or a
    // layout that strips the folder, they go in a folder of its own claimed
    // under its category's directory, as weaver lays every torrent out. With a save
    // path they go under it as qBittorrent lays them out
    // (`SessionImpl::addTorrent_impl`), the metainfo's layout unless asked
    // otherwise, into whatever is there already. Files with no folder of
    // their own sit straight in the directory they go to, and the torrent
    // has no folder.
    async fn place(
        &self,
        settings: &TorrentSettings,
        category: Option<&CategoryConfig>,
        record: &TorrentRecord,
        manifest: &Manifest,
        job_id: JobId,
    ) -> Result<AddedIn, AddError> {
        let layout = record.content_layout;
        // Absolute: `add` resolved a relative one.
        let parent = record.save_path.as_deref().map(Location::from_text);
        let foldered = layout
            .unwrap_or(ContentLayout::Original)
            .foldered(manifest.single_file);
        // Made off the async runtime: on the blocking pool where the folder
        // is marked with it, by the disk owner's async call where it is made alone.
        let unmade = |error: DiskError| {
            AddError::State(StateFault::Directory(std::io::Error::from(error).into()))
        };
        match parent {
            Some(parent) if foldered => {
                let dir = parent.join(admission::output_name(manifest));
                let db = self.inner.db.clone();
                let at = dir.clone();
                tokio::task::spawn_blocking(move || {
                    let disk = Disk::local();
                    let existed = disk.stat_entry_blocking(&at).is_ok();
                    disk.create_dir_all_blocking(&at).map_err(unmade)?;
                    mark_storage(&db, &at, job_id, existed);
                    Ok::<_, AddError>(())
                })
                .await
                .map_err(|error| AddError::State(error.into()))??;
                Ok(AddedIn::Own(dir.to_string()))
            }
            Some(parent) => {
                Disk::local()
                    .create_dir_all(parent.clone())
                    .await
                    .map_err(unmade)?;
                Ok(AddedIn::Shared(parent.to_string()))
            }
            None if layout.is_none_or(|layout| layout.foldered(manifest.single_file)) => self
                .claim_dir(settings, category, manifest, job_id)
                .await
                .map(AddedIn::Own),
            None => {
                let parent = category_folder(settings, category)?;
                Disk::local()
                    .create_dir_all(parent.clone())
                    .await
                    .map_err(unmade)?;
                Ok(AddedIn::Shared(parent.to_string()))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn record(
        &self,
        job_id: JobId,
        request: &AddRequest,
        category: Option<&CategoryConfig>,
        hashes: InfoHashes,
        name: String,
        source: TorrentSource,
        metainfo: Option<Bytes>,
    ) -> TorrentRecord {
        // qBittorrent `TorrentImpl`: a torrent with a download path in use
        // downloads there and moves under its save path once complete.
        let placement = &request.placement;
        let (save_path, move_to) = match &placement.download_path {
            Some(download) if !placement.seed_mode => {
                (Some(download.clone()), placement.save_path.clone())
            }
            _ => (placement.save_path.clone(), None),
        };
        TorrentRecord {
            job_id,
            infohash_v1: hashes.v1.map(|hash| hash.0),
            infohash_v2: hashes.v2.map(|hash| hash.0),
            name,
            custom_name: None,
            source,
            metainfo,
            category_id: category.map(|category| category.id),
            added_at_ms: self.inner.clock.unix_ms(),
            kept: KeptIntent::Intent(if request.paused {
                TorrentIntent::Paused
            } else {
                TorrentIntent::Resumed
            }),
            forced: request.forced,
            completed_at_ms: None,
            storage_dir: None,
            policy_override: SeedingPolicy::kept(request.policy_override),
            unpack: request.unpack,
            unpack_in_force: None,
            unpack_over: false,
            unpack_end: None,
            download_ends: 0,
            metadata: request.metadata.as_slice().into(),
            upload_limit: request.upload_limit,
            download_limit: request.download_limit,
            sequential: false,
            first_last_piece_first: false,
            super_seeding: false,
            i2p: false,
            save_path,
            content_layout: placement.layout,
            files_dir: None,
            resolved_dir: None,
            seed_mode: false,
            move_to,
            queue_position: self
                .inner
                .next_queue_position
                .fetch_add(1, Ordering::Relaxed),
            pool_member: None,
            private: false,
            cross_seed: None,
        }
    }

    // Keep `record` with its trackers: a torrent new to the database, under
    // the rule its trackers match, and forced when that rule admits its
    // torrents so.
    pub(super) async fn insert(
        &self,
        mut record: TorrentRecord,
        trackers: &[TrackerEntry],
        // What it holds where its files go; None for a magnet, which holds
        // its whole folder until its metainfo arrives.
        held: Option<Vec<String>>,
        begins: Begins,
    ) -> Result<Live, NotInserted> {
        let Begins {
            peers,
            pending,
            snatch,
            renamed,
            levels,
            counters,
            origin,
        } = begins;
        let job_id = record.job_id;
        let renamed = Arc::new(renamed);
        let named = Arc::clone(&renamed);
        // The table keeps a URL once in a tier, the first that names it:
        // the same list is written and held, so the two never differ.
        let trackers = once_a_tier(trackers);
        // On I2P from its add when a tracker it is added with is, written
        // with the rest of its row.
        record.i2p |= super::on_i2p(&trackers);
        let rules = self.rules();
        let rule = rules.rule_for(trackers.iter().map(|tracker| tracker.url.as_str()));
        record.forced |= rule.is_some_and(|rule| rule.forced);
        let rule_id = rule.map(|rule| rule.id);
        let saved = peers.clone();
        #[cfg(any(test, feature = "test-support"))]
        let seams = self.inner.holds.seams.clone();
        let inserted = self
            .db(move |db| {
                let with = BeginsWith {
                    peers: Some(&saved).filter(|peers| **peers != ResumePeers::default()),
                    pending: &pending,
                    renamed: Some(&named),
                    snatch,
                    levels: &levels,
                    counters: Some(&counters)
                        .filter(|counters| **counters != TorrentCounters::default()),
                };
                let insert =
                    || db.insert_placed_torrent(&record, &trackers, held.as_deref(), with);
                #[cfg(any(test, feature = "test-support"))]
                let insert = || seams.inserted(insert);
                let stored = || {
                    #[cfg(any(test, feature = "test-support"))]
                    seams.insert_read()?;
                    db.torrent_job_ids_among(&[job_id])
                };
                let inserted = match insert()? {
                    Commit::Confirmed(inserted) => inserted,
                    // Told before the commit, which had nothing to write.
                    Commit::Unknown(
                        refused @ (TorrentInsert::Duplicate(_) | TorrentInsert::FilesLeaving(_)),
                        _,
                    ) => refused,
                    // The files of a cross-seed, or of a torrent another
                    // client had, are there already, and stay as they are
                    // only for a row that is: it is looked for, once.
                    Commit::Unknown(TorrentInsert::Inserted, error)
                        if (record.cross_seed.is_some() || origin == Origin::AnotherClient)
                            && stored().is_ok_and(|ids| ids.contains(&job_id)) =>
                    {
                        tracing::warn!(job_id = job_id.0, %error, "a torrent was stored though its write was answered with an error");
                        TorrentInsert::Inserted
                    }
                    Commit::Unknown(TorrentInsert::Inserted, error) => return Err(error),
                };
                Ok((inserted, record, trackers, pending))
            })
            .await;
        let (inserted, record, trackers, pending) =
            inserted.map_err(|error| NotInserted::Refused(AddError::State(state_error(error))))?;
        match inserted {
            TorrentInsert::Inserted => {
                let now = self.inner.clock.unix_ms();
                let mut torrent = Live::new(record, counters, peers, now);
                torrent.rule_id = rule_id;
                torrent.trackers = in_table_order(trackers.to_vec());
                torrent.pending_web_seeds = pending;
                torrent.renamed = renamed;
                Ok(torrent)
            }
            TorrentInsert::Duplicate(existing) => Err(NotInserted::Duplicate(existing)),
            TorrentInsert::FilesLeaving(other) => Err(NotInserted::Refused(AddError::Refused(
                Refusal::FilesLeaving(other),
            ))),
        }
    }

    // Add a magnet to its route's session once the route has one: the add
    // fetches its metainfo, and once it is in, admits it as any other
    // (`metadata_in`) and goes on to run it. A route that gives no session
    // holds the magnet, which resolves again at a later tick. Until the
    // fetch ends, removing or pausing the torrent ends it (see
    // `Resolving`). A magnet already being added goes on with that add; a
    // paused one waits for its resume to fetch.
    fn spawn_resolve(
        &self,
        torrent: &mut Live,
        plan: RoutePlan,
        uri: String,
        tracker_tiers: Option<Vec<Vec<Tracker>>>,
        identity: Identity,
        terms: PeerTerms,
    ) {
        let job_id = torrent.record.job_id;
        #[cfg(any(test, feature = "test-support"))]
        super::locked(&self.inner.holds.seams.resolve_tiers).push((
            job_id,
            tracker_tiers.as_ref().map(|tiers| {
                tiers
                    .iter()
                    .map(|tier| tier.iter().map(|tracker| tracker.url.to_string()).collect())
                    .collect()
            }),
        ));
        let service = self.clone();
        match torrent.resolving {
            Some(Resolving::Fetching(_) | Resolving::Adding | Resolving::Restarting) => return,
            _ if !torrent.resumed() => {
                torrent.resolving = Some(Resolving::Paused);
                return;
            }
            _ => {}
        }
        let (end, ended) = tokio::sync::watch::channel(());
        let task = tokio::spawn(async move {
            // Dropping the task releases the hash before a replacement fetch starts.
            let _end = end;
            service
                .resolve_on(job_id, plan, uri, tracker_tiers, identity, terms)
                .await;
            // The fetch's announce table is the torrent's until it runs,
            // which reads the same table, or the add lets its trackers go.
            service.fetching(job_id, None).await;
        });
        torrent.resolving = Some(Resolving::Fetching(MagnetFetch {
            task: task.abort_handle(),
            terms,
            ended,
        }));
        self.keep(task);
    }

    // A fetch has fixed peer sources. Drop its old tracker task and IP
    // peers before re-reading the torrent's route, identity and trackers.
    pub(super) fn restart_fetch(&self, torrent: &mut Live) {
        let Some(Resolving::Fetching(fetch)) = torrent
            .resolving
            .take_if(|state| matches!(state, Resolving::Fetching(_)))
        else {
            return;
        };
        fetch.abort();
        self.inner.counters.fetch(FetchOutcome::Cancelled);
        torrent.fetching = None;
        torrent.resolving = Some(Resolving::Restarting);
        let job_id = torrent.record.job_id;
        let gate = Arc::clone(&torrent.gate);
        let service = self.clone();
        self.keep(tokio::spawn(async move {
            let mut ended = fetch.ended;
            let _ = ended.changed().await;
            {
                let _gated = gate.lock().await;
                let mut live = service.inner.live.lock().await;
                let Some(torrent) = live.get_mut(&job_id) else {
                    return;
                };
                if !matches!(torrent.resolving, Some(Resolving::Restarting)) || torrent.removing {
                    return;
                }
                torrent.resolving = None;
            }
            service.resolve(job_id).await;
        }));
    }

    async fn resolve_on(
        &self,
        job_id: JobId,
        plan: RoutePlan,
        uri: String,
        tracker_tiers: Option<Vec<Vec<Tracker>>>,
        identity: Identity,
        terms: PeerTerms,
    ) {
        // Another scope may still have a live session on this exit.
        let opened = match &plan.down {
            Some(reason) => Err(SessionError::RouteDown(reason.clone())),
            None => self.open_session(&plan, &identity).await,
        };
        let session = match opened {
            Ok(session) => session,
            Err(error) => {
                self.fetch_ended(job_id).await;
                self.inner.counters.fetch(FetchOutcome::NoSession);
                return self.held(job_id, Some(plan.key), held_by(error)).await;
            }
        };
        // Its saved peers and bans: its `x.pe` peers, and those a fetch or
        // run of it before knew (libtorrent `torrent::read_resume_data`).
        let Some((saved, i2p)) = self
            .inner
            .live
            .lock()
            .await
            .get(&job_id)
            .map(|torrent| (torrent.resume.clone(), torrent.record.i2p))
        else {
            return;
        };
        // A magnet with no trackers and no peers of its own finds its peers
        // on the DHT alone: on a route that carries none it can never fetch.
        let trackerless = tracker_tiers
            .as_ref()
            .is_none_or(|tiers| tiers.iter().all(Vec::is_empty))
            && saved.peers.is_empty()
            && Magnet::parse(&uri)
                .is_ok_and(|magnet| magnet.trackers.is_empty() && magnet.peers.is_empty());
        if trackerless && !self.inner.sessions.runs_dht(&session) {
            if self.fetch_ended(job_id).await {
                self.inner.counters.fetch(FetchOutcome::Failed);
                self.fail(job_id, FailCause::NeedsDht).await;
            }
            return;
        }
        // Its trackers name by its route's profile, on whichever session,
        // for the fetch and the run alike.
        let names = self.inner.sessions.torrent_names(&plan, &session).await;
        let mut options = AddTorrentOptions {
            tracker_tiers,
            // The last I2P tracker may have been removed while paused.
            i2p,
            identity: Some(identity.clone()),
            naming: Some(names.naming()),
            initial_peers: (!saved.peers.is_empty()).then(|| saved.peers.clone()),
            banned_peers: saved.banned.clone(),
            found_peers: saved.found.clone(),
            ..Default::default()
        };
        terms.apply(&mut options);
        let (fetch_tx, fetch_rx) = oneshot::channel();
        options.metadata_fetch = Some(fetch_tx);
        let end = Arc::new(std::sync::Mutex::new(None));
        let fetch = FetchAdd {
            session: Arc::clone(&session),
            scope: plan.scope,
            i2p,
            identity,
            terms,
            names,
            saved,
            end: Arc::clone(&end),
        };
        let service = self.clone();
        options.metadata_hook = Some(Box::new(move |fetched| {
            Box::pin(async move { service.metadata_in(job_id, fetched, fetch).await })
        }));
        #[cfg(any(test, feature = "test-support"))]
        self.inner.holds.resolve_claim.wait().await;
        let add = session.add_torrent(AddTorrent::from_url(uri), Some(options));
        let fetching = async {
            if let Ok(fetch) = fetch_rx.await {
                self.fetching(job_id, Some(fetch)).await;
            }
        };
        let (added, ()) = tokio::join!(add, fetching);
        let end = end.lock().unwrap_or_else(PoisonError::into_inner).take();
        // A fetch ended first was counted where it was ended.
        if !self.fetch_ended(job_id).await {
            if let Some(AddEnd::Joins(join, _gate)) = end {
                self.joined(job_id, added, *join).await;
            }
            return;
        }
        match end {
            Some(AddEnd::Joins(join, _gate)) => {
                let outcome = if added.is_ok() {
                    FetchOutcome::Resolved
                } else {
                    FetchOutcome::Failed
                };
                self.joined(job_id, added, *join).await;
                self.inner.counters.fetch(outcome);
            }
            Some(AddEnd::LetGo) => {
                self.inner.counters.fetch(FetchOutcome::Resolved);
                self.spawn_attach(job_id).await;
            }
            Some(AddEnd::Done) => self.inner.counters.fetch(FetchOutcome::Resolved),
            Some(AddEnd::Failed(error)) => {
                self.inner.counters.fetch(FetchOutcome::Failed);
                self.fail(job_id, FailCause::Refused(error)).await;
            }
            None => {
                self.inner.counters.fetch(FetchOutcome::Failed);
                let cause = match added {
                    // A torrent its session has already answers to its hash.
                    Ok(AddTorrentResponse::AlreadyManaged(..)) => FailCause::AddedTwice,
                    Ok(AddTorrentResponse::Added(..) | AddTorrentResponse::ListOnly(_)) => {
                        FailCause::NoMetainfo
                    }
                    Err(error) => FailCause::Session(error),
                };
                self.fail(job_id, cause).await;
            }
        }
    }

    // A magnet's metadata is in, on the add `fetch` began: admit it as any
    // other (`prepare`), then, once its disk is known, judge its start as a
    // join does, and answer what its session builds it with. The fetch's
    // trackers and connections go on with the run: they hear one torrent.
    // A torrent a hold keeps back is built paused, which stops it at its
    // trackers. One paused, removed or moved meanwhile, or whose route's
    // terms changed with its metainfo's trackers, ends the add here: its
    // trackers hear `stopped`, and it joins its session as any stored
    // torrent does.
    async fn metadata_in(
        &self,
        job_id: JobId,
        fetched: FetchedMetadata,
        fetch: FetchAdd,
    ) -> anyhow::Result<AfterMetadata> {
        let ended = |end: AddEnd| {
            *fetch.end.lock().unwrap_or_else(PoisonError::into_inner) = Some(end);
        };
        {
            let mut live = self.inner.live.lock().await;
            let Some(torrent) = live.get_mut(&job_id) else {
                return Err(MetadataUnused::FetchEnded.into());
            };
            let Some(Resolving::Fetching(task)) = &torrent.resolving else {
                return Err(MetadataUnused::FetchEnded.into());
            };
            torrent.adding_done = Some(task.ended.clone());
            torrent.resolving = Some(Resolving::Adding);
        }
        // The levels its `so=` gave its files go with its metainfo, and the
        // web seeds it held until now, its link's and the operator's, are
        // written into it (`prepare`). Those are the seeds its run is built
        // with: they stand for the link's `ws=`, whichever fetch this is.
        let web_seeds = match self
            .prepare(
                job_id,
                fetched.torrent_bytes,
                &fetched.file_priorities,
                fetched.peers,
                fetched.ended_add,
                Some(&fetch.session),
            )
            .await
        {
            Ok(Prepared::Ready(web_seeds)) => web_seeds,
            Ok(Prepared::Gone) => {
                ended(AddEnd::Done);
                return Err(MetadataUnused::Removed.into());
            }
            Err(error) => {
                ended(AddEnd::Failed(error));
                return Err(MetadataUnused::Refused.into());
            }
        };
        // Its start is judged with its disk known, so a look still out does
        // not build it paused and send its trackers `stopped` and `started`
        // again.
        self.placed_before_joining(job_id).await;
        let let_go = |why: LetGo| {
            ended(AddEnd::LetGo);
            anyhow::Error::from(MetadataUnused::LetGo(why))
        };
        let Some(gate) = self
            .inner
            .live
            .lock()
            .await
            .get(&job_id)
            .map(|torrent| Arc::clone(&torrent.gate))
        else {
            return Err(let_go(LetGo::Removed));
        };
        let gate = gate.lock_owned().await;
        if !self
            .inner
            .live
            .lock()
            .await
            .get(&job_id)
            .is_some_and(Live::resumed)
        {
            return Err(let_go(LetGo::Paused));
        }
        let Some(joining) = self.joining(job_id, true).await else {
            return Err(let_go(LetGo::Removed));
        };
        let same = joining.plan.down.is_none()
            && self
                .inner
                .sessions
                .running_session(&joining.plan)
                .await
                .is_some_and(|running| Arc::ptr_eq(&running, &fetch.session))
            && joining.identity == fetch.identity
            && joining.terms == fetch.terms;
        if !same {
            return Err(let_go(LetGo::RouteChanged));
        }
        // The fetch's live clients follow the torrent into its run. The
        // new metadata can select different naming on the same exit.
        if fetch.scope != joining.plan.scope {
            let naming = self
                .inner
                .sessions
                .scope_naming(&joining.plan, &fetch.session)
                .await;
            fetch.names.follow(naming);
        }
        let (_, options, mut join) = self
            .add_options(job_id, joining, Arc::clone(&fetch.session), fetch.names)
            .await;
        // The engine can switch a metadata handover by its new tracker
        // tiers. If the triggering tracker is already gone, use a fresh
        // add with the saved mark instead of carrying over IP connections.
        if options.i2p
            && !fetch.i2p
            && !options
                .tracker_tiers
                .as_deref()
                .is_some_and(AddTorrentOptions::on_i2p)
        {
            return Err(let_go(LetGo::NetworkChanged));
        }
        join.saved = fetch.saved;
        let after = AfterMetadata {
            output_folder: options.output_folder.map(PathBuf::from).unwrap_or_default(),
            storage_factory: options.storage_factory,
            file_priorities: options.file_priorities,
            sequential: options.sequential,
            first_last_piece_first: options.first_last_piece_first,
            paused: options.paused,
            ratelimits: options.ratelimits,
            ssl_identity: options.ssl_identity,
            totals: options.totals,
            tracker_tiers: options.tracker_tiers,
            web_seeds,
            overwrite: options.overwrite,
            owner_wakes_full_disk: options.owner_wakes_full_disk,
            super_seeding: options.super_seeding,
            checkpoint: options.checkpoint,
            seed_mode: options.seed_mode,
            seed_verified: options.seed_verified,
        };
        ended(AddEnd::Joins(Box::new(join), gate));
        Ok(after)
    }

    // A magnet's add has ended: false when the torrent is gone, or a pause
    // ended its fetch first.
    async fn fetch_ended(&self, job_id: JobId) -> bool {
        let mut live = self.inner.live.lock().await;
        let Some(torrent) = live.get_mut(&job_id) else {
            return false;
        };
        match torrent.resolving.take() {
            Some(Resolving::Fetching(_) | Resolving::Adding) => true,
            paused => {
                torrent.resolving = paused;
                false
            }
        }
    }

    // A magnet's metadata fetch becomes `fetch`. A fetch is the torrent's
    // only while it runs: one the pause ended still gives is not shown.
    // Published either way: a fetch begun shows its phase, and one ended
    // what it ended in, the metainfo it gave among it. Only this torrent
    // changed, so only its row is published, as a settle publishes the
    // torrents that spoke: every magnet a start resumes ends a fetch, and a
    // publish of every torrent for each would cost the square of them.
    pub async fn fetching(&self, job_id: JobId, fetch: Option<weaver_torrent::MetadataFetch>) {
        #[cfg(any(test, feature = "test-support"))]
        let ended = fetch.is_none();
        if let Some(torrent) = self.inner.live.lock().await.get_mut(&job_id)
            && (fetch.is_none() || matches!(torrent.resolving, Some(Resolving::Fetching(_))))
        {
            if fetch.is_none() {
                torrent.adding_done = None;
            }
            torrent.fetching = fetch;
        }
        self.publish_fetch(job_id).await;
        #[cfg(any(test, feature = "test-support"))]
        if ended {
            self.inner.fetches_ended.send_modify(|ended| *ended += 1);
        }
    }

    // A magnet's metainfo is in hand without an add that fetched it: admit
    // it (`prepare`), then join its route's session as a stored torrent.
    pub async fn resolved(
        &self,
        job_id: JobId,
        bytes: Bytes,
        selected: &[FilePriority],
        peers: ResumePeers,
    ) -> Result<(), AddError> {
        if matches!(
            self.prepare(job_id, bytes, selected, peers, None, None)
                .await?,
            Prepared::Ready(_)
        ) {
            self.attach(job_id).await;
        }
        Ok(())
    }

    // A magnet's metainfo is in hand: admit it, place its folder, and keep
    // it with its trackers, peers and file levels, then make its store.
    // `selected` is each file's level as the link's `so=` gave it, by the
    // metainfo's file index (libtorrent `parse_magnet_uri` keeps it as the
    // add's file priorities). `peers` are those its fetch knew, as a run's
    // are saved: they are written with the metainfo, and its runs begin
    // with them as with any saved list, so a run after a pause or a restart
    // still knows them (libtorrent keeps the peer list across
    // `torrent::set_metadata` and a pause, and `torrent::write_resume_data`
    // saves it). `ended` names the hashes of another magnet's add its
    // session ended so this one goes on: a hybrid added once by each of its
    // hashes. `on` is the session whose add fetched the metainfo.
    async fn prepare(
        &self,
        job_id: JobId,
        bytes: Bytes,
        selected: &[FilePriority],
        peers: ResumePeers,
        ended: Option<InfoHashes>,
        on: Option<&Arc<Session>>,
    ) -> Result<Prepared, AddError> {
        let mut ended = ended;
        // Whether a write met a hash whose holder was gone when looked for.
        let mut met = false;
        loop {
            let prepared = self
                .prepare_once(
                    job_id,
                    bytes.clone(),
                    selected,
                    peers.clone(),
                    ended.take(),
                    on,
                )
                .await?;
            let other = match prepared {
                Step::Done(prepared) => return Ok(prepared),
                Step::FilesLeaving(other) => other,
                // The duplicate check, made again, tells the two apart. With
                // no holder left the write is tried once more, so one refused
                // for anything else ends here.
                Step::HashHeld(hashes, error) => {
                    let hashes = infohashes(hashes);
                    let holder = self
                        .db(move |db| db.torrent_job_by_infohash(&hashes))
                        .await
                        .map_err(|error| AddError::State(state_error(error)))?;
                    if holder.is_none() && std::mem::replace(&mut met, true) {
                        return Err(error);
                    }
                    continue;
                }
            };
            // Its files would be ones a torrent on its way out is about to
            // delete: it is placed anew once they are gone.
            match self.gone_before(job_id, other).await? {
                true => {}
                false => return Ok(Prepared::Gone),
            }
        }
    }

    // Until `other`, being removed with its files, is gone: true then, and
    // false once `job_id`, which waits on it, is itself gone or being
    // removed. One marked that no removal of this run is on, as after a
    // history write that was lost, is not waited for: the next start ends
    // it.
    async fn gone_before(&self, job_id: JobId, other: JobId) -> Result<bool, AddError> {
        let mut retired = self.inner.retired.subscribe();
        loop {
            let left = self.inner.left_running.notified();
            tokio::pin!(left);
            left.as_mut().enable();
            retired.borrow_and_update();
            let leaving = {
                let live = self.inner.live.lock().await;
                if live.get(&job_id).is_none_or(|torrent| torrent.removing) {
                    return Ok(false);
                }
                live.get(&other).is_some_and(|torrent| torrent.removing)
                    || locked(&self.inner.leaving).contains(&other)
            };
            // Read after the look above: a removal that ended before it has
            // no row by now.
            let marked = self
                .db(move |db| db.torrent_is_retiring(other))
                .await
                .map_err(|error| AddError::State(state_error(error)))?;
            if !marked {
                return Ok(true);
            }
            if !leaving {
                return Err(AddError::Refused(Refusal::FilesLeaving(other)));
            }
            #[cfg(any(test, feature = "test-support"))]
            self.inner.holds.leaving.wait().await;
            tokio::select! {
                changed = retired.changed() => if changed.is_err() {
                    return Ok(false);
                },
                () = &mut left => {}
            }
        }
    }

    // `prepare`, for the place its files would go to now.
    async fn prepare_once(
        &self,
        job_id: JobId,
        bytes: Bytes,
        selected: &[FilePriority],
        peers: ResumePeers,
        ended: Option<InfoHashes>,
        on: Option<&Arc<Session>>,
    ) -> Result<Step, AddError> {
        let parsed = parse_off(&bytes).await?;
        if let Some(ended) = ended {
            self.ended_as_duplicate(job_id, ended).await;
        }
        let left_out = self.admit(&parsed.manifest).await?;
        let settings = self.settings();
        let Some(record) = self
            .inner
            .live
            .lock()
            .await
            .get(&job_id)
            .map(|torrent| torrent.record.clone())
        else {
            return Ok(Step::Done(Prepared::Gone));
        };
        let known = hashes_of(&record);
        // A hash only the metainfo names may be another torrent's: a hybrid
        // added once by each of its hashes.
        let unknown = InfoHashes {
            v1: parsed.hashes.v1.filter(|_| known.v1.is_none()),
            v2: parsed.hashes.v2.filter(|_| known.v2.is_none()),
        };
        self.duplicate_of_magnet(job_id, unknown, known, on).await?;
        let category = settings.category(record.category_id).cloned();
        let folder = self
            .place(
                &settings,
                category.as_ref(),
                &record,
                &parsed.manifest,
                job_id,
            )
            .await?;
        let (held, renamed) = {
            let mut placed = record.clone();
            folder.put_on(&mut placed);
            placed.metainfo = Some(bytes.clone());
            let renamed = match names_of(&placed, &parsed.layout).await {
                Ok(renamed) => renamed,
                Err(error) => {
                    folder.give_back(job_id).await;
                    return Err(error);
                }
            };
            let tops = held_tops(current_names(&parsed.layout, &renamed));
            (held_at(&placed, tops).await, Arc::new(renamed))
        };
        #[cfg(any(test, feature = "test-support"))]
        self.inner.holds.prepare.wait().await;
        // What goes with the metainfo is read, and the torrent claimed for
        // its metadata, in one turn of the lock: an edit of the torrent
        // from here waits for the metadata to land, and nothing of it is
        // set on the torrent before then. The writes run with no lock held,
        // so every other torrent goes on meanwhile.
        // One being removed is gone already: its row is retiring, and
        // nothing of the metainfo is written onto it.
        let (taking, step) = {
            let mut live = self.inner.live.lock().await;
            let Some(torrent) = live.get_mut(&job_id).filter(|torrent| !torrent.removing) else {
                drop(live);
                folder.give_back(job_id).await;
                return Ok(Step::Done(Prepared::Gone));
            };
            // A ban made while it fetched holds over the fetch's list.
            let peers = {
                let mut peers = peers;
                peers.ban_all(torrent.resume.banned.iter().copied());
                (peers != torrent.resume).then_some(peers)
            };
            let taking = Taking {
                record: torrent.record.clone(),
                // The web seeds it held until now go into the metainfo's
                // `url-list`, in their order, each once, and their rows go
                // in the metainfo's transaction.
                web_seeds: session_seeds(&torrent.pending_web_seeds),
                trackers: torrent.trackers.to_vec(),
                peers,
                saved: torrent.peers_saved(),
            };
            (taking, torrent.unlocked.begin())
        };
        #[cfg(any(test, feature = "test-support"))]
        self.inner.holds.claimed.wait().await;
        let mut record = taking.record;
        record.infohash_v1 = parsed.hashes.v1.map(|hash| hash.0);
        record.infohash_v2 = parsed.hashes.v2.map(|hash| hash.0);
        record.name = parsed.manifest.name.clone();
        folder.put_on(&mut record);
        let mut took = Took {
            record,
            renamed: Arc::clone(&renamed),
            metainfo: false,
            written: None,
            made: None,
        };
        // The rewrite runs off the runtime. The operator's seeds among them
        // are kept as theirs, those the rewrite listed.
        let web_seeds = taking.web_seeds;
        let rewritten = if web_seeds.is_empty() {
            Ok((bytes, Vec::new()))
        } else {
            let added = web_seeds.clone();
            tokio::task::spawn_blocking(move || {
                let bytes = with_web_seeds(bytes, &added);
                let operator = super::trackers::listed_of(&bytes, |url| {
                    added.iter().any(|seed| {
                        seed.named_by == weaver_torrent::NamedBy::Operator && seed.url == url
                    })
                });
                (bytes, operator)
            })
            .await
            .map_err(|error| AddError::State(error.into()))
        };
        let (bytes, operator) = match rewritten {
            Ok(rewritten) => rewritten,
            Err(error) => {
                return self
                    .took(job_id, step, took, Err(error))
                    .await
                    .map(Step::Done);
            }
        };
        took.record.metainfo = Some(bytes.clone());
        took.record.private = parsed.private;
        took.metainfo = true;
        // The trackers the magnet listed stay, edits included, each as
        // whoever named it; the metainfo's own join after them as the
        // torrent's.
        let mut trackers = taking.trackers;
        trackers.extend(parsed.trackers.iter().cloned());
        let trackers = tidy_trackers(trackers);
        // A tracker on I2P its metainfo lists puts it on I2P, marked in the
        // same save as its metainfo, once.
        took.record.i2p |= super::on_i2p(&trackers);
        let peers = taking.peers;
        let written = {
            let (v1, v2) = (took.record.infohash_v1, took.record.infohash_v2);
            let (name, bytes, private) =
                (parsed.manifest.name.clone(), bytes.clone(), parsed.private);
            let (storage_dir, files_dir) = (
                took.record.storage_dir.clone(),
                took.record.files_dir.clone(),
            );
            let peers = peers.clone();
            let operator = operator.clone();
            let named = Arc::clone(&renamed);
            // On the torrent's lane, as each save of its peers is.
            let saved = taking.saved;
            self.queue_save(job_id, WriteLabel::TorrentMetainfo, move |db| {
                let mut paths = PathsWritten::NoTorrent;
                super::checkpoints::save_peers_whole(&saved, peers.as_ref(), || {
                    paths = db.set_torrent_metainfo(
                        job_id,
                        v1,
                        v2,
                        &name,
                        &bytes,
                        private,
                        storage_dir.as_deref(),
                        files_dir.as_deref(),
                        &trackers,
                        &held,
                        peers.as_ref(),
                        &operator,
                        &named,
                    )?;
                    Ok(paths == PathsWritten::Written)
                })
                .map(|_| (paths, trackers))
            })
            .await
        };
        let written = match written {
            // Nothing was written, and nothing of it is set on the torrent.
            Ok(Ok((PathsWritten::Leaving(other), _))) => {
                drop(step);
                folder.give_back(job_id).await;
                return Ok(Step::FilesLeaving(other));
            }
            Ok(Ok((PathsWritten::Written | PathsWritten::NoTorrent, trackers))) => Ok(trackers),
            // Another add was stored under one of its hashes since the
            // duplicate check. Nothing was written here either.
            Ok(Err(error)) if is_unique_violation(&error) => {
                drop(step);
                folder.give_back(job_id).await;
                return Ok(Step::HashHeld(unknown, AddError::State(state_error(error))));
            }
            Ok(Err(error)) => Err(AddError::State(state_error(error))),
            Err(error) => Err(AddError::State(error.into())),
        };
        let trackers = match written {
            Ok(trackers) => trackers,
            Err(error) => {
                return self
                    .took(job_id, step, took, Err(error))
                    .await
                    .map(Step::Done);
            }
        };
        // The table holds the merged list now, whatever the next write does.
        let rule_id = self.rule_id(&trackers);
        took.written = Some(Written {
            peers,
            operator,
            trackers,
        });
        // The files the link left out are Ignored before the store is made
        // over them, as the operator's own levels would be. Padding is no
        // one's choice: it is stored as Normal.
        let files = parsed.layout.files().map(|file| file.padding);
        let levels: Vec<FilePriority> = files
            .zip(
                selected
                    .iter()
                    .copied()
                    .chain(std::iter::repeat(FilePriority::Normal)),
            )
            .map(|(padding, level)| if padding { FilePriority::Normal } else { level })
            .collect();
        if levels.iter().any(|level| *level != FilePriority::Normal) {
            let stored = levels.clone();
            if let Err(error) = self
                .db(move |db| db.set_torrent_file_priorities(job_id, &stored))
                .await
            {
                let error = AddError::State(state_error(error));
                return self
                    .took(job_id, step, took, Err(error))
                    .await
                    .map(Step::Done);
            }
        }
        took.made = Some(
            self.metainfo_made(&took.record, rule_id, &renamed, &parsed, &left_out)
                .await,
        );
        self.took(job_id, step, took, Ok(web_seeds))
            .await
            .map(Step::Done)
    }

    // What a metadata step got to is set on the torrent at once, under the
    // lock, and the step ends: the edits that waited for it go on, in the
    // order they came. On an error, what was set before it as the step
    // went is set, and the error given.
    async fn took(
        &self,
        job_id: JobId,
        step: super::live::UnlockedStep,
        took: Took,
        ended: Result<Vec<WebSeed>, AddError>,
    ) -> Result<Prepared, AddError> {
        #[cfg(any(test, feature = "test-support"))]
        self.inner.holds.took.wait().await;
        let made = {
            let mut live = self.inner.live.lock().await;
            let made = live.get_mut(&job_id).map(|torrent| {
                let record = took.record;
                torrent.record.infohash_v1 = record.infohash_v1;
                torrent.record.infohash_v2 = record.infohash_v2;
                torrent.record.name = record.name.clone();
                torrent.record.storage_dir = record.storage_dir.clone();
                torrent.record.files_dir = record.files_dir.clone();
                if took.metainfo {
                    torrent.record.metainfo = record.metainfo;
                    torrent.record.private = record.private;
                    torrent.renamed = took.renamed;
                }
                if let Some(written) = took.written {
                    torrent.record.i2p |= record.i2p;
                    if let Some(peers) = written.peers {
                        torrent.peers_written(peers);
                    }
                    torrent.pending_web_seeds = Vec::new();
                    torrent.operator_web_seeds = Arc::from(written.operator);
                    // Matched under the lock, against the rules as they
                    // stand now: a reload during the step is not undone.
                    torrent.rule_id = self.rule_id(&written.trackers);
                    torrent.trackers = in_table_order(written.trackers);
                }
                took.made.map(|made| self.give_made(torrent, made))
            });
            drop(step);
            made
        };
        let web_seeds = ended?;
        match made {
            None => return Ok(Prepared::Gone),
            Some(None | Some(Ok(false))) => {}
            Some(Some(Ok(true))) => self.inner.signal.look(job_id),
            Some(Some(Err(error))) => {
                self.fail(job_id, FailCause::Metainfo(error)).await;
                return Ok(Prepared::Gone);
            }
        }
        Ok(Prepared::Ready(web_seeds))
    }

    // Until the look for the disk of `job_id`'s folder, which handing it its
    // store began, has ended, or the torrent is gone or no longer resumed.
    // The look rings `disk_waits_moved` as it ends, a pause or a removal
    // rings `left_running`. The look waits on its device look's deadline at
    // the longest, so this wait is as long as one look.
    async fn placed_before_joining(&self, job_id: JobId) {
        let mut moved = self.inner.disk_waits_moved.subscribe();
        loop {
            let left = self.inner.left_running.notified();
            tokio::pin!(left);
            left.as_mut().enable();
            moved.borrow_and_update();
            {
                let live = self.inner.live.lock().await;
                let Some(torrent) = live.get(&job_id) else {
                    return;
                };
                if !torrent.resumed()
                    || torrent
                        .intake
                        .as_ref()
                        .is_none_or(|intake| !intake.room().placing())
                {
                    return;
                }
            }
            tokio::select! {
                _ = moved.changed() => {}
                () = &mut left => {}
            }
        }
    }

    // Fetch a stored magnet's metainfo again, on its route's session once
    // the route is up.
    pub(super) async fn resolve(&self, job_id: JobId) {
        self.resolve_link(job_id, None).await;
    }

    // Read the tracker rule, pin and tiers together with installing the
    // task. An edit then either precedes this snapshot or sees a fetch. A
    // step in flight for it (an intent, a pin write) goes first.
    async fn resolve_link(&self, job_id: JobId, initial: Option<MagnetLink>) {
        let mut live = self.live_for_edit(&[job_id]).await;
        let Some(torrent) = live.get_mut(&job_id) else {
            return;
        };
        if torrent.sealed.is_some() || torrent.removing || torrent.record.metainfo.is_some() {
            return;
        }
        let rules = self.rules();
        let settings = self.settings();
        let rule = torrent.rule(&rules);
        let scope = settings.scope(torrent.record.category_id, rule);
        let (plan, pin) = self.pinned_live(torrent, self.inner.sessions.routes().plan(scope));
        torrent
            .route
            .set(Some(plan.key.clone()), &self.inner.route_loads);
        torrent.held = None;
        // A stored magnet uses its current list, even if an edit raced
        // the original add. Its x.pe peers are already in its resume data.
        let (uri, tiers) = match initial {
            Some(link) if Arc::ptr_eq(&torrent.trackers, &link.listed) => (link.uri, link.tiers),
            _ => (
                Magnet::of(hashes_of(&torrent.record), None, Vec::new()).to_string(),
                Some(tracker_tiers(&torrent.trackers)),
            ),
        };
        let identity = identity_of(rule, &torrent.identity);
        self.spawn_resolve(
            torrent,
            plan,
            uri,
            tiers,
            identity,
            PeerTerms::of(&settings, rule),
        );
        // Its pin is saved with the live list unlocked; an edit of it waits.
        if torrent.record.pool_member != pin {
            let _step = torrent.unlocked.begin();
            drop(live);
            self.save_route_pins(vec![(job_id, pin)], Vec::new()).await;
        }
    }

    /// The bytes at `url` for a torrent added in `category`, fetched over
    /// the route of its matched tracker rule, else its category's, else the
    /// default (see [`TorrentSettings::scope`]), as that rule's client. A leg
    /// that is down fetches nothing: the add fails for the route being down.
    /// Nor is an I2P host asked for on a route that does not end at an I2P
    /// proxy, or any other host on one that does.
    pub async fn fetch_url(
        &self,
        proxies: &crate::proxies::ProxyRuntime,
        category: Option<&str>,
        url: &reqwest::Url,
        cookie: Option<&str>,
    ) -> Result<Vec<u8>, TorrentFetchError> {
        let rules = self.rules();
        let rule = rules.rule_for([url.as_str()]);
        let scope = self.scope_of(category, rule);
        // Before the route's state: an I2P name is never handed to a route
        // that would name it outside I2P, up or down.
        let policy = proxies.policy(Consumer::Torrent(scope));
        let on_i2p = proxies.network.policy_ends_in_i2p(&policy);
        if let Some(fault) = i2p_address_fault(url, on_i2p) {
            return Err(TorrentFetchError::Address(fault));
        }
        let plan = self.inner.sessions.routes().plan(scope);
        if let Some(reason) = plan.down {
            return Err(TorrentFetchError::RouteDown(reason));
        }
        let client = client_of(rule);
        fetch_torrent_url(proxies, scope, url, cookie, client).await
    }
}

// The marker of the folder a torrent's files go in, `dir`, naming its job:
// the one job whose removal from history may take the folder itself, once
// its files are gone. A
// folder Weaver made for the torrent (`existed` false) takes it; one that
// was there takes it only from a torrent's job that is in history and no
// longer a torrent, as when a torrent removed with its files kept is added
// again over them. An unmarked folder that was there, an NZB job's, or one
// a live torrent's marker holds, stays as it is. A read that fails takes
// nothing.
fn mark_storage(db: &Database, dir: &Location, job_id: JobId, existed: bool) {
    use crate::jobs::working_dir::{OutputDirOwner, output_dir_owner};
    let take = !existed
        || match output_dir_owner(dir) {
            Some(OutputDirOwner::Job(owner)) if owner != job_id => {
                let in_history = db.history_job_is_torrent(owner).unwrap_or(false);
                let live = !db
                    .torrent_job_ids_among(&[owner])
                    .is_ok_and(|live| live.is_empty());
                in_history && !live
            }
            _ => false,
        };
    if take && let Err(error) = crate::jobs::working_dir::mark_weaver_owned_output_dir(dir, job_id)
    {
        tracing::warn!(job_id = job_id.0, dir = %dir, error = %error, "could not mark a torrent's folder; the folder may stay when its files go");
    }
}

// The names the files of `record`'s metainfo, read as `layout`, are given
// where it places them, and where they go once complete.
async fn names_of(record: &TorrentRecord, layout: &Arc<PieceLayout>) -> Result<Renamed, AddError> {
    let base = record.files_dir.as_ref().or(record.storage_dir.as_ref());
    let (Some(base), Some(metainfo)) = (base, record.metainfo.clone()) else {
        return Ok(Renamed::new());
    };
    let base = Location::from_text(base);
    let then = record.move_to.as_deref().map(Location::from_text);
    let layout = Arc::clone(layout);
    tokio::task::spawn_blocking(move || names_in(&metainfo, &layout, &base, then.as_ref()))
        .await
        .map_err(|error| AddError::State(error.into()))?
        .map_err(|why| AddError::Invalid(AddInvalid::Metainfo(why)))
}

// The name each file of `layout` but padding has on disk.
pub(super) fn current_names<'a>(
    layout: &'a PieceLayout,
    renamed: &'a Renamed,
) -> impl Iterator<Item = &'a str> {
    layout
        .files()
        .enumerate()
        .filter(|(_, file)| !file.padding)
        .map(|(index, file)| current_name(renamed, index, &file.name))
}

// Whether every file of `layout` is there at its length or longer, where
// `record` places them: one short or missing ends the seed mode it was added
// in, and its files are checked instead (libtorrent
// `aux::verify_resume_data`).
async fn whole_there(record: &TorrentRecord, layout: &Arc<PieceLayout>, renamed: &Renamed) -> bool {
    let base = record.files_dir.as_ref().or(record.storage_dir.as_ref());
    let Some(base) = base.map(|base| Location::from_text(base)) else {
        return false;
    };
    let (layout, renamed) = (Arc::clone(layout), renamed.clone());
    tokio::task::spawn_blocking(move || {
        // Each file's length by the folder it is in: a folder's listing on a
        // share says them all in one trip.
        let mut folders: HashMap<Location, HashMap<OsString, u64>> = HashMap::new();
        for (index, file) in layout.files().enumerate() {
            if file.padding {
                continue;
            }
            let at = base.join(current_name(&renamed, index, &file.name));
            let (Some(folder), Some(name)) = (at.parent(), at.file_name()) else {
                return false;
            };
            let files = folders.entry(folder).or_default();
            let length = files.entry(name.to_owned()).or_default();
            *length = file.length.max(*length);
        }
        folders
            .into_iter()
            .all(|(folder, files)| all_whole(&folder, files))
    })
    .await
    .unwrap_or(false)
}

// Whether each of `files` is a file in `folder` of its length or longer,
// through a link too. One the listing says nothing of is looked at itself.
fn all_whole(folder: &Location, mut files: HashMap<OsString, u64>) -> bool {
    let disk = Disk::local();
    let whole = |stat: &Stat, length: u64| stat.is_plain_file() && stat.len >= length;
    if folder.share_key().is_some() {
        let Ok(listing) = disk.list_blocking(folder) else {
            return false;
        };
        for entry in listing.flatten() {
            let Some(told) = entry.told().filter(|told| !told.is_link()) else {
                continue;
            };
            if let Some(length) = files.remove(&*entry.name())
                && !whole(&told, length)
            {
                return false;
            }
        }
    }
    files.into_iter().all(|(name, length)| {
        disk.stat_blocking(&folder.join(name))
            .is_ok_and(|there| whole(&there, length))
    })
}
