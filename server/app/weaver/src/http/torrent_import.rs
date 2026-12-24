// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The torrents of a qBittorrent, brought over one at a time from the files
// it saved: `<id>.fastresume`, `<id>.torrent` and `queue`. A tracker URL may
// be a secret and goes no further than the torrent: no answer, error or log
// here has one.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use axum::Json;
use axum::extract::multipart::{Field, MultipartError};
use axum::extract::{ConnectInfo, Extension, FromRequest, Multipart, Request};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use weaver_server_core::categories::model::resolve_category_config;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::settings::{Leaf, SeedingAction, SeedingGoalMode, SeedingPolicy};
use weaver_server_core::torrents::TorrentCounters;
use weaver_server_core::torrents::service::TorrentService;
use weaver_server_core::torrents::service::import::{
    ImportAdd, ImportContent, ImportFinal, ImportFolder, ImportLook, ImportName, ImportPriority,
    ImportRefusal,
};
use weaver_server_import_torrents::{
    FilePriority, ImportedTorrent, MAX_QUEUE_BYTES, MAX_RESUME_BYTES, MAX_TORRENT_BYTES, Metadata,
    Ratio, ShareLimit, ShareLimitAction, ShareLimitsMode, TorrentImportError, TorrentState, parse,
    parse_queue, read_disk_name, torrent_file,
};

// The most categories, each with a long path, fit.
const MAX_REQUEST_BYTES: usize = 256 * 1024;
const MAX_PATH_PAIRS: usize = 64;
// As many as are read from qBittorrent's config.
const MAX_SAVED_CATEGORIES: usize = 512;
// The longest category name, and the longest path of `savePaths`.
const MAX_SAVED_TEXT_BYTES: usize = 4096;
// The lines between the parts of a body.
const ENVELOPE_BYTES: usize = 64 * 1024;
pub(super) const IMPORT_BODY_LIMIT_BYTES: usize =
    MAX_REQUEST_BYTES + MAX_RESUME_BYTES + MAX_TORRENT_BYTES + ENVELOPE_BYTES;
pub(super) const QUEUE_BODY_LIMIT_BYTES: usize = MAX_QUEUE_BYTES + ENVELOPE_BYTES;
// Each holds its files in memory until it is answered.
const MAX_AT_ONCE: usize = 2;

#[derive(Clone)]
pub(super) struct TorrentImports {
    // None in a server that runs no torrents.
    service: Option<TorrentService>,
    slots: Arc<Semaphore>,
}

impl TorrentImports {
    pub(super) fn new(service: Option<TorrentService>) -> Self {
        Self {
            service,
            slots: Arc::new(Semaphore::new(MAX_AT_ONCE)),
        }
    }
}

// Why a request has no torrent to answer for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ImportError {
    TooLarge,
    // The files are not ones qBittorrent saved.
    Invalid(TorrentImportError),
    BadRequest,
    Disabled,
    Failed,
}

impl ImportError {
    const fn code(self) -> &'static str {
        match self {
            Self::TooLarge => "TORRENT_IMPORT_TOO_LARGE",
            Self::Invalid(_) => "TORRENT_IMPORT_INVALID",
            Self::BadRequest => "TORRENT_IMPORT_BAD_REQUEST",
            Self::Disabled => "TORRENTS_DISABLED",
            Self::Failed => "TORRENT_IMPORT_FAILED",
        }
    }

    const fn status(self) -> StatusCode {
        match self {
            Self::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Invalid(_) | Self::BadRequest => StatusCode::BAD_REQUEST,
            Self::Disabled => StatusCode::SERVICE_UNAVAILABLE,
            Self::Failed => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    const fn reason(self) -> Option<&'static str> {
        match self {
            Self::Invalid(error) => Some(invalid_reason(error)),
            Self::TooLarge | Self::BadRequest | Self::Disabled | Self::Failed => None,
        }
    }
}

const fn invalid_reason(error: TorrentImportError) -> &'static str {
    match error {
        TorrentImportError::TooLarge { .. } => "TOO_LARGE",
        TorrentImportError::NotBencode { .. } => "NOT_BENCODE",
        TorrentImportError::NotADictionary { .. } => "NOT_A_DICTIONARY",
        TorrentImportError::TooDeep { .. } => "TOO_DEEP",
        TorrentImportError::TooMany(_) => "TOO_MANY",
        TorrentImportError::MissingKey(_) => "MISSING_KEY",
        TorrentImportError::WrongType(_) => "WRONG_TYPE",
        TorrentImportError::NotUtf8(_) => "NOT_UTF8",
        TorrentImportError::InvalidValue(_) => "INVALID_VALUE",
        TorrentImportError::InfoHashMismatch => "INFO_HASH_MISMATCH",
    }
}

impl From<TorrentImportError> for ImportError {
    fn from(error: TorrentImportError) -> Self {
        match error {
            TorrentImportError::TooLarge { .. } => Self::TooLarge,
            TorrentImportError::NotBencode { .. }
            | TorrentImportError::NotADictionary { .. }
            | TorrentImportError::TooDeep { .. }
            | TorrentImportError::TooMany(_)
            | TorrentImportError::MissingKey(_)
            | TorrentImportError::WrongType(_)
            | TorrentImportError::NotUtf8(_)
            | TorrentImportError::InvalidValue(_)
            | TorrentImportError::InfoHashMismatch => Self::Invalid(error),
        }
    }
}

impl From<MultipartError> for ImportError {
    fn from(error: MultipartError) -> Self {
        if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
            Self::TooLarge
        } else {
            Self::BadRequest
        }
    }
}

impl IntoResponse for ImportError {
    fn into_response(self) -> Response {
        #[derive(Serialize)]
        struct Body {
            code: &'static str,
            #[serde(skip_serializing_if = "Option::is_none")]
            reason: Option<&'static str>,
        }
        let body = Body {
            code: self.code(),
            reason: self.reason(),
        };
        (self.status(), Json(body)).into_response()
    }
}

// Why a torrent is not brought over. One that is here already is answered
// for, not refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefusalCode {
    StillRemoving,
    NotMapped,
    FinalNotMapped,
    FolderMissing,
    NotAFolder,
    UnknownFilePriority,
    InvalidName,
    NameTaken,
    LinkedPath,
    SharedFile,
    RenameFailed,
    ExecutableFile,
    Unnamed,
    FilesLeaving,
    TorrentsDisabled,
    InvalidTorrent,
    Stopping,
    Failed,
}

impl RefusalCode {
    const fn as_str(self) -> &'static str {
        match self {
            Self::StillRemoving => "STILL_REMOVING",
            Self::NotMapped => "NOT_MAPPED",
            Self::FinalNotMapped => "FINAL_NOT_MAPPED",
            Self::FolderMissing => "FOLDER_MISSING",
            Self::NotAFolder => "NOT_A_FOLDER",
            Self::UnknownFilePriority => "UNKNOWN_FILE_PRIORITY",
            Self::InvalidName => "INVALID_NAME",
            Self::NameTaken => "NAME_TAKEN",
            Self::LinkedPath => "LINKED_PATH",
            Self::SharedFile => "SHARED_FILE",
            Self::RenameFailed => "RENAME_FAILED",
            Self::ExecutableFile => "EXECUTABLE_FILE",
            Self::Unnamed => "UNNAMED",
            Self::FilesLeaving => "FILES_LEAVING",
            Self::TorrentsDisabled => "TORRENTS_DISABLED",
            Self::InvalidTorrent => "INVALID_TORRENT",
            Self::Stopping => "STOPPING",
            Self::Failed => "FAILED",
        }
    }
}

// What an import, or a look before one, comes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Clear,
    Added(JobId),
    AlreadyHere(JobId),
    Refused(RefusalCode),
}

impl From<ImportRefusal> for Verdict {
    fn from(refusal: ImportRefusal) -> Self {
        Self::Refused(match refusal {
            ImportRefusal::AlreadyHere(job_id) => return Self::AlreadyHere(job_id),
            ImportRefusal::Removing(_) => RefusalCode::StillRemoving,
            ImportRefusal::NotMapped => RefusalCode::NotMapped,
            ImportRefusal::FinalNotMapped => RefusalCode::FinalNotMapped,
            ImportRefusal::FolderMissing => RefusalCode::FolderMissing,
            ImportRefusal::NotAFolder => RefusalCode::NotAFolder,
            ImportRefusal::UnknownFilePriority => RefusalCode::UnknownFilePriority,
            ImportRefusal::InvalidName => RefusalCode::InvalidName,
            ImportRefusal::NameTaken => RefusalCode::NameTaken,
            ImportRefusal::LinkedPath => RefusalCode::LinkedPath,
            ImportRefusal::SharedFile => RefusalCode::SharedFile,
            ImportRefusal::RenameFailed => RefusalCode::RenameFailed,
            ImportRefusal::Executable => RefusalCode::ExecutableFile,
            ImportRefusal::Unnamed => RefusalCode::Unnamed,
            ImportRefusal::FilesLeaving(_) => RefusalCode::FilesLeaving,
            ImportRefusal::TorrentsOff => RefusalCode::TorrentsDisabled,
            ImportRefusal::InvalidTorrent => RefusalCode::InvalidTorrent,
            ImportRefusal::Stopping => RefusalCode::Stopping,
            ImportRefusal::Failed => RefusalCode::Failed,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Preview,
    Apply,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImportRequest {
    mode: Mode,
    #[serde(default)]
    path_map: Vec<PathPair>,
    #[serde(default)]
    save_paths: Option<SavePathsAsked>,
}

// Where qBittorrent's settings put finished torrents.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SavePathsAsked {
    #[serde(default)]
    default_save_path: Option<String>,
    #[serde(default)]
    categories: Vec<CategoryAsked>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CategoryAsked {
    name: String,
    #[serde(default)]
    save_path: Option<String>,
}

#[derive(Deserialize)]
struct PathPair {
    from: String,
    to: String,
}

const fn outcome(mode: Mode, verdict: Verdict) -> Option<&'static str> {
    match (mode, verdict) {
        (Mode::Preview, _) | (Mode::Apply, Verdict::Clear) => None,
        (Mode::Apply, Verdict::Added(_)) => Some("ADDED"),
        (Mode::Apply, Verdict::AlreadyHere(_)) => Some("ALREADY_HERE"),
        (Mode::Apply, Verdict::Refused(_)) => Some("REFUSED"),
    }
}

const fn path_state(folder: ImportFolder) -> &'static str {
    match folder {
        ImportFolder::Usable => "USABLE",
        ImportFolder::Missing => "MISSING",
        ImportFolder::NotAFolder => "NOT_A_FOLDER",
        ImportFolder::NotMapped => "NOT_MAPPED",
    }
}

// Where a torrent's files go once it is finished.
#[derive(Debug, Clone, PartialEq, Eq)]
enum FinalFolder {
    // Nowhere: they are there, or the torrent is finished.
    Stays,
    // To this path of the other client's.
    Moves(String),
    // The request does not say where the other client moves them.
    NotKnown,
}

const fn final_state(folder: &FinalFolder) -> &'static str {
    match folder {
        FinalFolder::Stays => "STAYS",
        FinalFolder::Moves(_) => "MOVES",
        FinalFolder::NotKnown => "NOT_KNOWN",
    }
}

const fn action(action: SeedingAction) -> &'static str {
    match action {
        SeedingAction::Stop => "STOP",
        SeedingAction::Remove => "REMOVE",
        SeedingAction::RemoveWithData => "REMOVE_WITH_DATA",
        SeedingAction::SuperSeed => "SUPER_SEED",
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ImportAnswer {
    id: String,
    name: String,
    info_hash_v1: Option<String>,
    info_hash_v2: Option<String>,
    size_bytes: Option<u64>,
    source_path: Option<String>,
    mapped_path: Option<String>,
    path_state: &'static str,
    // Whether its save path is its category's, not its own.
    auto_managed: bool,
    final_state: &'static str,
    // Where its files go once it is finished, when that is elsewhere.
    final_source_path: Option<String>,
    final_mapped_path: Option<String>,
    files_total: usize,
    files_found: usize,
    unfinished_names: usize,
    category: Option<String>,
    category_known: bool,
    tags: Vec<String>,
    was_running: bool,
    private: bool,
    has_metadata: bool,
    already_here: bool,
    goal: Option<GoalAnswer>,
    outcome: Option<&'static str>,
    refusal: Option<&'static str>,
    job_id: Option<u64>,
}

#[derive(Serialize)]
struct GoalAnswer {
    met: bool,
    action: &'static str,
}

#[derive(Serialize)]
struct QueueAnswer {
    ids: Vec<String>,
}

pub(super) async fn torrent_import_handler(
    Extension(imports): Extension<TorrentImports>,
    Extension(auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    request: Request,
) -> Response {
    if let Err(refused) = require_admin(&auth, peer, &headers).await {
        return super::refusal_response(refused, &headers);
    }
    match import_one(imports, request).await {
        Ok(answer) => Json(answer).into_response(),
        Err(error) => error.into_response(),
    }
}

pub(super) async fn queue_import_handler(
    Extension(auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    request: Request,
) -> Response {
    if let Err(refused) = require_admin(&auth, peer, &headers).await {
        return super::refusal_response(refused, &headers);
    }
    match queue_order(request).await {
        Ok(answer) => Json(answer).into_response(),
        Err(error) => error.into_response(),
    }
}

async fn require_admin(
    auth: &super::RequestAuthContext,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: &HeaderMap,
) -> Result<(), super::Refused> {
    let peer = peer.map(|Extension(ConnectInfo(peer))| peer);
    let scope = super::auth::resolve_scope(
        &auth.db,
        &auth.auth_cache,
        &auth.api_key_cache,
        auth.session_token.0.as_str(),
        &auth.security,
        super::auth::BrowserSessionPolicy::TrustedPeer(peer),
        headers,
    )
    .await
    .map_err(super::Refused::Caller)?;
    if scope.is_admin() {
        Ok(())
    } else {
        Err(super::Refused::Scope)
    }
}

async fn queue_order(request: Request) -> Result<QueueAnswer, ImportError> {
    let mut parts = parts_of(request).await?;
    let mut queue = None;
    while let Some(part) = parts.next_field().await? {
        match part.name() {
            Some("queue") if queue.is_none() => queue = Some(read(part, MAX_QUEUE_BYTES).await?),
            Some(_) | None => return Err(ImportError::BadRequest),
        }
    }
    let queue = queue.ok_or(ImportError::BadRequest)?;
    let ids = tokio::task::spawn_blocking(move || {
        parse_queue(&queue).map(|ids| ids.iter().map(ToString::to_string).collect())
    })
    .await
    .map_err(|_| ImportError::Failed)??;
    Ok(QueueAnswer { ids })
}

async fn parts_of(request: Request) -> Result<Multipart, ImportError> {
    Multipart::from_request(request, &())
        .await
        .map_err(|_| ImportError::BadRequest)
}

// The part, at most `limit` bytes of it.
async fn read(mut part: Field<'_>, limit: usize) -> Result<Vec<u8>, ImportError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = part.chunk().await? {
        if chunk.len() > limit - bytes.len() {
            return Err(ImportError::TooLarge);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn import_one(
    imports: TorrentImports,
    request: Request,
) -> Result<ImportAnswer, ImportError> {
    let service = imports.service.ok_or(ImportError::Disabled)?;
    // Before the body is read: a waiting one holds no memory.
    let slot = imports
        .slots
        .acquire_owned()
        .await
        .map_err(|_| ImportError::Failed)?;
    let mut parts = parts_of(request).await?;
    let (mut asked, mut resume, mut torrent) = (None, None, None);
    while let Some(part) = parts.next_field().await? {
        let (kept, limit) = match part.name() {
            Some("request") => (&mut asked, MAX_REQUEST_BYTES),
            Some("resume") => (&mut resume, MAX_RESUME_BYTES),
            Some("torrent") => (&mut torrent, MAX_TORRENT_BYTES),
            Some(_) | None => return Err(ImportError::BadRequest),
        };
        if kept.is_some() {
            return Err(ImportError::BadRequest);
        }
        *kept = Some(read(part, limit).await?);
    }
    let asked = asked.ok_or(ImportError::BadRequest)?;
    let resume = resume.ok_or(ImportError::BadRequest)?;
    let asked: ImportRequest =
        serde_json::from_slice(&asked).map_err(|_| ImportError::BadRequest)?;
    let map = PathMap::read(asked.path_map)?;
    let save_paths = asked.save_paths.map(SavePaths::read).transpose()?;
    // A caller that goes away does not free the slot of work still under way.
    tokio::spawn(async move {
        let _slot = slot;
        let read = tokio::task::spawn_blocking(move || read_saved(&resume, torrent.as_deref()))
            .await
            .map_err(|_| ImportError::Failed)??;
        Ok(brought(&service, asked.mode, &map, save_paths.as_ref(), read).await)
    })
    .await
    .map_err(|_| ImportError::Failed)?
}

// A saved torrent, and the torrent file to add it with.
struct Saved {
    torrent: ImportedTorrent,
    file: Option<Vec<u8>>,
}

fn read_saved(resume: &[u8], torrent: Option<&[u8]>) -> Result<Saved, TorrentImportError> {
    let read = parse(resume, torrent)?;
    let file = torrent_file(resume, torrent, &read.file_hashes)?;
    Ok(Saved {
        torrent: read,
        file,
    })
}

async fn brought(
    service: &TorrentService,
    mode: Mode,
    map: &PathMap,
    save_paths: Option<&SavePaths>,
    saved: Saved,
) -> ImportAnswer {
    let source = SourcePath::read(&saved.torrent.current_path);
    let mapped = source.as_ref().and_then(|source| map.of(source));
    let settings = service.settings();
    let category = saved
        .torrent
        .category
        .as_deref()
        .and_then(|name| resolve_category_config(&settings.categories, name))
        .map(|category| category.id);
    let final_folder = final_folder(&saved.torrent, source.as_ref(), save_paths);
    let final_dir = match &final_folder {
        FinalFolder::Stays | FinalFolder::NotKnown => ImportFinal::InPlace,
        FinalFolder::Moves(path) => SourcePath::read(path)
            .and_then(|path| map.of(&path))
            .map_or(ImportFinal::NotMapped, ImportFinal::MovesTo),
    };
    let mut answer = described(&saved.torrent, mapped.as_deref(), category);
    answer.final_state = final_state(&final_folder);
    answer.final_source_path = match final_folder {
        FinalFolder::Moves(path) => Some(path),
        FinalFolder::Stays | FinalFolder::NotKnown => None,
    };
    answer.final_mapped_path = match &final_dir {
        ImportFinal::MovesTo(dir) => Some(dir.to_string_lossy().into_owned()),
        ImportFinal::InPlace | ImportFinal::NotMapped => None,
    };
    let windows = source.is_some_and(|source| source.root.windows());
    let add = to_add(saved, mapped, final_dir, category, windows);
    let verdict = match service.import_look(add.clone()).await {
        Ok(look) => {
            let refusal = look.refusal;
            looked(&mut answer, look);
            match (refusal, mode) {
                (Some(refusal), _) => refusal.into(),
                (None, Mode::Preview) => Verdict::Clear,
                (None, Mode::Apply) => match service.import(add).await {
                    Ok(job_id) => Verdict::Added(job_id),
                    Err(refusal) => refusal.into(),
                },
            }
        }
        Err(refusal) => refusal.into(),
    };
    answer.outcome = outcome(mode, verdict);
    match verdict {
        Verdict::Clear => {}
        Verdict::Added(job_id) => answer.job_id = Some(job_id.0),
        Verdict::AlreadyHere(job_id) => {
            answer.already_here = true;
            answer.job_id = Some(job_id.0);
        }
        Verdict::Refused(code) => answer.refusal = Some(code.as_str()),
    }
    answer
}

// Where the files of the torrent, which are `at`, go: its save path, wherever
// they are (qBittorrent `TorrentImpl::adjustStorageLocation`,
// torrentimpl.cpp:2577). It is the torrent's own, or its category's for one
// that is managed automatically (torrentimpl.cpp:506).
//
// The owed move is made as a download ends (`TorrentService::completed`). One
// that is finished already has no such end, so it stays where it is.
fn final_folder(
    torrent: &ImportedTorrent,
    at: Option<&SourcePath>,
    save_paths: Option<&SavePaths>,
) -> FinalFolder {
    if torrent.completed_time.is_some() {
        return FinalFolder::Stays;
    }
    let path = match &torrent.save_path {
        Some(path) => Some(path.clone()),
        None => save_paths
            .and_then(|paths| paths.of_category(torrent.category.as_deref().unwrap_or_default())),
    };
    let Some(path) = path else {
        return FinalFolder::NotKnown;
    };
    let there = SourcePath::read(&path)
        .zip(at)
        .is_some_and(|(path, at)| path.same(at));
    if there {
        FinalFolder::Stays
    } else {
        FinalFolder::Moves(path)
    }
}

// What the saved files alone say of it.
fn described(
    torrent: &ImportedTorrent,
    mapped: Option<&Path>,
    category: Option<u32>,
) -> ImportAnswer {
    let id = torrent.id().map(|id| id.to_string()).unwrap_or_default();
    ImportAnswer {
        name: torrent.name.clone().unwrap_or_else(|| id.clone()),
        id,
        info_hash_v1: torrent.info_hash_v1.map(|hash| hex(&hash)),
        info_hash_v2: torrent.info_hash_v2.map(|hash| hex(&hash)),
        size_bytes: None,
        source_path: (!torrent.current_path.is_empty()).then(|| torrent.current_path.clone()),
        mapped_path: mapped.map(|path| path.to_string_lossy().into_owned()),
        path_state: path_state(ImportFolder::NotMapped),
        auto_managed: torrent.auto_managed,
        final_state: final_state(&FinalFolder::Stays),
        final_source_path: None,
        final_mapped_path: None,
        files_total: 0,
        files_found: 0,
        unfinished_names: 0,
        category: torrent.category.clone(),
        category_known: category.is_some(),
        tags: torrent.tags.clone(),
        was_running: match torrent.state {
            TorrentState::Stopped => false,
            TorrentState::Running | TorrentState::ForcedRunning => true,
        },
        private: torrent.private.unwrap_or_default(),
        has_metadata: match torrent.metadata {
            Metadata::Present => true,
            Metadata::Missing => false,
        },
        already_here: false,
        goal: None,
        outcome: None,
        refusal: None,
        job_id: None,
    }
}

fn looked(answer: &mut ImportAnswer, look: ImportLook) {
    answer.name = look.name;
    answer.size_bytes = look.size_bytes;
    answer.path_state = path_state(look.folder);
    answer.files_total = look.files_total;
    answer.files_found = look.files_found;
    answer.unfinished_names = look.unfinished_names;
    answer.goal = look.goal.map(|goal| GoalAnswer {
        met: goal.met,
        action: action(goal.action),
    });
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut text, byte| {
        // Writing to a string does not fail.
        let _ = write!(text, "{byte:02x}");
        text
    })
}

fn to_add(
    saved: Saved,
    files_dir: Option<PathBuf>,
    final_dir: ImportFinal,
    category_id: Option<u32>,
    windows: bool,
) -> ImportAdd {
    let Saved { torrent, file } = saved;
    let content = match file {
        Some(bytes) => ImportContent::Metainfo {
            bytes: bytes.into(),
            names: torrent
                .renamed_files
                .into_iter()
                .map(|name| name.map(|name| disk_name(name, windows)))
                .collect(),
            priorities: torrent.file_priorities.into_iter().map(priority).collect(),
        },
        None => ImportContent::Unfetched {
            info_hash_v1: torrent.info_hash_v1,
            info_hash_v2: torrent.info_hash_v2,
        },
    };
    let urls = |urls: Vec<weaver_server_import_torrents::TrackerUrl>| -> Vec<String> {
        urls.iter().map(|url| url.full_url().to_owned()).collect()
    };
    let millis = |seconds: i64| seconds.checked_mul(1000);
    ImportAdd {
        content,
        files_dir,
        final_dir,
        name: torrent.name,
        category_id,
        tags: torrent.tags,
        trackers: torrent.trackers.into_iter().map(urls).collect(),
        web_seeds: urls(torrent.url_seeds),
        seeding: SeedingPolicy {
            ratio_goal: leaf(torrent.ratio_limit, |Ratio { thousandths }| {
                thousandths as f64 / 1000.0
            }),
            seed_time_goal_minutes: leaf(torrent.seeding_time_limit, minutes),
            inactive_goal_minutes: leaf(torrent.inactive_seeding_time_limit, minutes),
            mode: match torrent.share_limits_mode {
                ShareLimitsMode::UseGlobal | ShareLimitsMode::Unknown => Leaf::Inherit,
                ShareLimitsMode::Any => Leaf::Set(SeedingGoalMode::Any),
                ShareLimitsMode::All => Leaf::Set(SeedingGoalMode::All),
            },
            action: match torrent.share_limit_action {
                ShareLimitAction::UseGlobal | ShareLimitAction::Unknown => Leaf::Inherit,
                ShareLimitAction::Stop => Leaf::Set(SeedingAction::Stop),
                ShareLimitAction::Remove => Leaf::Set(SeedingAction::Remove),
                ShareLimitAction::RemoveWithContent => Leaf::Set(SeedingAction::RemoveWithData),
                ShareLimitAction::EnableSuperSeeding => Leaf::Set(SeedingAction::SuperSeed),
            },
            seed_time_counting: Leaf::Inherit,
        },
        upload_limit: torrent.upload_limit,
        download_limit: torrent.download_limit,
        sequential: torrent.sequential,
        first_last_piece_first: torrent.first_last_piece_priority,
        super_seeding: torrent.super_seeding,
        forced: match torrent.state {
            TorrentState::ForcedRunning => true,
            TorrentState::Stopped | TorrentState::Running => false,
        },
        totals: TorrentCounters {
            uploaded_bytes: torrent.total_uploaded,
            downloaded_bytes: torrent.total_downloaded,
            active_duration_s: torrent.active_time,
            finished_duration_s: torrent.seeding_time,
            ..TorrentCounters::default()
        },
        added_at_ms: torrent.added_time.and_then(millis),
        completed_at_ms: torrent.completed_time.and_then(millis),
    }
}

fn leaf<T, U>(limit: ShareLimit<T>, value: impl FnOnce(T) -> U) -> Leaf<U> {
    match limit {
        ShareLimit::UseGlobal => Leaf::Inherit,
        ShareLimit::Unlimited => Leaf::Off,
        ShareLimit::Value(limit) => Leaf::Set(value(limit)),
    }
}

fn minutes(minutes: u64) -> u32 {
    u32::try_from(minutes).unwrap_or(u32::MAX)
}

const fn priority(level: FilePriority) -> ImportPriority {
    match level {
        FilePriority::DoNotDownload => ImportPriority::Ignored,
        FilePriority::Normal => ImportPriority::Normal,
        FilePriority::High => ImportPriority::High,
        FilePriority::Maximum => ImportPriority::Maximum,
        FilePriority::Unknown(_) => ImportPriority::Unknown,
    }
}

fn disk_name(name: String, windows: bool) -> ImportName {
    let on_disk = if windows {
        name.replace('\\', "/")
    } else {
        name
    };
    ImportName {
        clean: read_disk_name(&on_disk).path,
        on_disk,
    }
}

// What a path starts at, on the system it was saved on.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Root {
    Slash,
    // A drive, by its letter in lower case.
    Drive(char),
    // A Windows share: its server and name are the first parts.
    Share,
}

impl Root {
    const fn windows(&self) -> bool {
        match self {
            Self::Slash => false,
            Self::Drive(_) | Self::Share => true,
        }
    }
}

// An absolute path of the system qBittorrent ran on, which may be another
// than this one's.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SourcePath {
    root: Root,
    parts: Vec<String>,
}

impl SourcePath {
    // A path as it was saved. On a system with `/` alone, `\` is a character
    // of a name.
    fn read(path: &str) -> Option<Self> {
        let (root, rest) = root_of(path)?;
        let both = root.windows();
        Self::parted(root, rest, both)
    }

    // One the operator wrote, with either separator.
    fn written(path: &str) -> Option<Self> {
        let (root, rest) = root_of(path)?;
        Self::parted(root, rest, true)
    }

    // None for one that climbs.
    fn parted(root: Root, rest: &str, both: bool) -> Option<Self> {
        let parts: Vec<String> = rest
            .split(|at| at == '/' || (both && at == '\\'))
            .filter(|part| !part.is_empty() && *part != ".")
            .map(str::to_owned)
            .collect();
        (!parts.iter().any(|part| part == "..")).then_some(Self { root, parts })
    }

    // Whether both name one folder.
    fn same(&self, other: &Self) -> bool {
        self.below(other).is_some_and(<[String]>::is_empty)
    }

    // What is left of the path below `from`.
    fn below(&self, from: &Self) -> Option<&[String]> {
        let same = |a: &String, b: &String| {
            if self.root.windows() {
                a.to_lowercase() == b.to_lowercase()
            } else {
                a == b
            }
        };
        let (above, below) = self.parts.split_at_checked(from.parts.len())?;
        (self.root == from.root && above.iter().zip(&from.parts).all(|(a, b)| same(a, b)))
            .then_some(below)
    }
}

fn root_of(path: &str) -> Option<(Root, &str)> {
    let mut chars = path.chars();
    match (chars.next()?, chars.next()) {
        ('/', Some('/')) | ('\\', Some('\\')) => Some((Root::Share, &path[2..])),
        ('/' | '\\', _) => Some((Root::Slash, &path[1..])),
        (drive, Some(':')) if drive.is_ascii_alphabetic() => {
            let rest = &path[2..];
            (rest.is_empty() || rest.starts_with(['/', '\\']))
                .then_some((Root::Drive(drive.to_ascii_lowercase()), rest))
        }
        (_, _) => None,
    }
}

// Where the folders of the other system are here.
struct PathMap(Vec<(SourcePath, PathBuf)>);

impl PathMap {
    fn read(pairs: Vec<PathPair>) -> Result<Self, ImportError> {
        if pairs.len() > MAX_PATH_PAIRS {
            return Err(ImportError::BadRequest);
        }
        pairs
            .into_iter()
            .map(|pair| {
                let from = SourcePath::written(&pair.from)?;
                let to = PathBuf::from(pair.to);
                let climbs = to
                    .components()
                    .any(|part| matches!(part, Component::ParentDir));
                (to.is_absolute() && !climbs).then_some((from, to))
            })
            .collect::<Option<Vec<_>>>()
            .map(Self)
            .ok_or(ImportError::BadRequest)
    }

    // By the pair that names the most of it.
    fn of(&self, path: &SourcePath) -> Option<PathBuf> {
        self.0
            .iter()
            .filter_map(|(from, to)| Some((from.parts.len(), to, path.below(from)?)))
            .max_by_key(|(named, _, _)| *named)
            .and_then(|(_, to, below)| {
                // A name of the other system may be more than a name here.
                below
                    .iter()
                    .all(|part| {
                        let mut parts = Path::new(part).components();
                        matches!(parts.next(), Some(Component::Normal(_))) && parts.next().is_none()
                    })
                    .then(|| {
                        to.components()
                            .chain(below.iter().map(|part| Component::Normal(part.as_ref())))
                            .collect()
                    })
            })
    }
}

// qBittorrent's default save path and its categories, each with its save path
// when it has one.
struct SavePaths {
    default: Option<String>,
    categories: HashMap<String, Option<String>>,
}

impl SavePaths {
    fn read(asked: SavePathsAsked) -> Result<Self, ImportError> {
        let SavePathsAsked {
            default_save_path,
            categories,
        } = asked;
        let texts = categories
            .iter()
            .flat_map(|category| [Some(&category.name), category.save_path.as_ref()])
            .chain([default_save_path.as_ref()]);
        if categories.len() > MAX_SAVED_CATEGORIES
            || texts
                .flatten()
                .any(|text| text.len() > MAX_SAVED_TEXT_BYTES)
        {
            return Err(ImportError::BadRequest);
        }
        let filled = |path: Option<String>| path.filter(|path| !path.is_empty());
        Ok(Self {
            default: filled(default_save_path),
            categories: categories
                .into_iter()
                .map(|category| (category.name, filled(category.save_path)))
                .collect(),
        })
    }

    // The save path of the torrents in a category, or in none when `name` is
    // empty (qBittorrent `SessionImpl::categorySavePath`,
    // sessionimpl.cpp:1058): its own, under the default one when it is
    // relative. One without is under its parent's, by its name. None when
    // what it needs was not given.
    fn of_category(&self, name: &str) -> Option<String> {
        if !name.is_empty() && !self.categories.contains_key(name) {
            return None;
        }
        let mut names = Vec::new();
        let mut at = name;
        let mut path = loop {
            if at.is_empty() {
                break self.default.clone()?;
            }
            match self.categories.get(at).and_then(Option::as_deref) {
                Some(own) if root_of(own).is_some() => break own.to_owned(),
                Some(own) => break format!("{}/{own}", self.default.as_deref()?),
                None => {
                    // sessionimpl.cpp:449-465.
                    let (parent, last) = at.rsplit_once('/').unwrap_or(("", at));
                    if !last.is_empty() {
                        names.push(last);
                    }
                    at = parent;
                }
            }
        };
        let windows = root_of(&path)?.0.windows();
        for name in names.into_iter().rev() {
            path.push('/');
            path.push_str(&folder_name(name, windows)?);
        }
        Some(path)
    }
}

// The folder qBittorrent makes for a name (`Utils::Fs::toValidFileName`,
// utils/fs.cpp:269). None for one that is made otherwise by a system the path
// does not tell apart (`:` on macOS), or that is a device's on Windows.
fn folder_name(name: &str, windows: bool) -> Option<String> {
    let name = name.trim();
    if matches!(name, "" | "." | "..") {
        return Some("_".to_owned());
    }
    if !windows && name.contains(':') {
        return None;
    }
    let mut folder = String::with_capacity(name.len());
    for part in name.chars() {
        let reserved = part.is_ascii_control()
            || (windows && matches!(part, '\\' | '<' | '>' | ':' | '"' | '|' | '?' | '*'));
        if !reserved {
            folder.push(part);
        } else if !folder.ends_with('_') {
            folder.push('_');
        }
    }
    if windows {
        folder.truncate(folder.trim_end_matches(['.', ' ']).len());
        if is_device(&folder) {
            return None;
        }
    }
    Some(folder.trim().to_owned())
}

// Whether Windows keeps the name, with any extension, for a device.
fn is_device(name: &str) -> bool {
    let base = name.rsplit_once('.').map_or(name, |(base, _)| base);
    let base = base.to_ascii_uppercase();
    matches!(base.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || ["COM", "LPT"].iter().any(|port| {
            base.strip_prefix(port).is_some_and(|number| {
                let mut number = number.chars();
                matches!(
                    (number.next(), number.next()),
                    (Some('1'..='9' | '¹' | '²' | '³'), None)
                )
            })
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapped(pairs: &[(&str, &str)], path: &str) -> Option<PathBuf> {
        let pairs = pairs
            .iter()
            .map(|(from, to)| PathPair {
                from: (*from).to_owned(),
                to: (*to).to_owned(),
            })
            .collect();
        PathMap::read(pairs)
            .unwrap()
            .of(&SourcePath::read(path).unwrap())
    }

    // An absolute path of the system the test runs on.
    fn here(path: &str) -> String {
        if cfg!(windows) {
            format!("C:{path}")
        } else {
            path.to_owned()
        }
    }

    #[test]
    fn the_pair_that_names_the_most_of_a_path_maps_it() {
        let (all, tv) = (here("/data"), here("/tv"));
        let pairs = [
            ("/downloads", all.as_str()),
            ("/downloads/tv/", tv.as_str()),
        ];
        let map = |path| mapped(&pairs, path);
        assert_eq!(map("/downloads/tv/show"), Some(Path::new(&tv).join("show")));
        assert_eq!(map("/downloads/tvs"), Some(Path::new(&all).join("tvs")));
        assert_eq!(map("/downloads"), Some(PathBuf::from(&all)));
        assert_eq!(map("/Downloads/tv"), None);
        assert_eq!(map("/other"), None);
    }

    #[test]
    fn a_windows_path_maps_in_any_case_and_with_either_separator() {
        let data = here("/data");
        let to = data.as_str();
        let want = Some(Path::new(to).join("Show"));
        assert_eq!(mapped(&[("d:\\Torrents", to)], "D:/torrents/Show"), want);
        assert_eq!(mapped(&[("D:/torrents", to)], "d:\\Torrents\\Show"), want);
        assert_eq!(mapped(&[("//nas/media", to)], "\\\\NAS\\media\\Show"), want);
        assert_eq!(mapped(&[("/torrents", to)], "D:/torrents/Show"), None);
    }

    fn save_paths(
        default: Option<&str>,
        categories: &[(&str, &str)],
    ) -> Result<SavePaths, ImportError> {
        SavePaths::read(SavePathsAsked {
            default_save_path: default.map(str::to_owned),
            categories: categories
                .iter()
                .map(|(name, path)| CategoryAsked {
                    name: (*name).to_owned(),
                    save_path: Some((*path).to_owned()),
                })
                .collect(),
        })
    }

    #[test]
    fn a_category_saves_where_qbittorrent_puts_it() {
        let categories = [
            ("tv", "/media/tv"),
            ("films", "films/all"),
            ("linux", ""),
            ("tv/hd/old", ""),
            ("films/new", ""),
            ("a:b", ""),
            ("..", ""),
        ];
        let paths = save_paths(Some("/dl"), &categories).unwrap();
        for (category, path) in [
            ("", Some("/dl")),
            ("tv", Some("/media/tv")),
            ("films", Some("/dl/films/all")),
            ("linux", Some("/dl/linux")),
            ("tv/hd/old", Some("/media/tv/hd/old")),
            ("films/new", Some("/dl/films/all/new")),
            ("..", Some("/dl/_")),
            ("a:b", None),
            ("other", None),
        ] {
            assert_eq!(paths.of_category(category).as_deref(), path, "{category}");
        }

        let paths = save_paths(None, &categories).unwrap();
        for (category, path) in [
            ("", None),
            ("tv", Some("/media/tv")),
            ("tv/hd/old", Some("/media/tv/hd/old")),
            ("films", None),
            ("linux", None),
        ] {
            assert_eq!(paths.of_category(category).as_deref(), path, "{category}");
        }

        let categories = [("a?*b. ", ""), ("Con.old", ""), ("com10", "")];
        let paths = save_paths(Some("D:\\dl"), &categories).unwrap();
        for (category, path) in [
            ("a?*b. ", Some("D:\\dl/a_b")),
            ("Con.old", None),
            ("com10", Some("D:\\dl/com10")),
        ] {
            assert_eq!(paths.of_category(category).as_deref(), path, "{category}");
        }
    }

    #[test]
    fn save_paths_past_a_limit_are_refused() {
        let names: Vec<String> = (0..=MAX_SAVED_CATEGORIES).map(|n| n.to_string()).collect();
        let all: Vec<_> = names.iter().map(|name| (name.as_str(), "")).collect();
        assert!(save_paths(None, &all[1..]).is_ok());
        let most = "a".repeat(MAX_SAVED_TEXT_BYTES);
        let over = "a".repeat(MAX_SAVED_TEXT_BYTES + 1);
        assert!(save_paths(Some(&most), &[(&most, &most)]).is_ok());
        for refused in [
            save_paths(None, &all),
            save_paths(Some(&over), &[]),
            save_paths(None, &[(&over, "")]),
            save_paths(None, &[("tv", &over)]),
        ] {
            assert_eq!(refused.err(), Some(ImportError::BadRequest));
        }
    }

    #[test]
    fn a_pair_that_is_no_pair_of_folders_is_refused() {
        let data = here("/data");
        let climbs = here("/data/../etc");
        for (from, to) in [
            ("", data.as_str()),
            ("downloads", data.as_str()),
            ("/downloads/../etc", data.as_str()),
            ("/downloads", "data"),
            ("/downloads", ""),
            ("/downloads", climbs.as_str()),
        ] {
            let pair = PathPair {
                from: from.to_owned(),
                to: to.to_owned(),
            };
            assert_eq!(
                PathMap::read(vec![pair]).err(),
                Some(ImportError::BadRequest),
                "{from} to {to}"
            );
        }
    }
}
