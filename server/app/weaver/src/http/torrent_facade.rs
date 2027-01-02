// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The torrent client compatibility facade: the WebUI API v2 shape that
//! torrent automation drives, served beside the first-party GraphQL API.

use std::borrow::Cow;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroU32;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use weaver_server_core::categories::persistence::CategoriesPersistenceQueries;
use weaver_server_core::rss::RssPersistenceQueries;
use weaver_server_core::rss::RssQueries;
use weaver_server_core::settings::service::{
    SETTINGS_MUTATION_GUARD, SettingsEdit, SettingsServiceQueries,
};
use weaver_server_core::tags::TagsQueries;

use axum::Router;
use axum::extract::{ConnectInfo, Extension, FromRequest, Multipart, Query, Request};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use jiff::Timestamp;
use weaver_json::{Map, Value, json};
use weaver_server_core::date_text::rfc2822;

use weaver_server_core::auth::{
    ApiKeyCache, CallerScope, LoginAuthCache, generate_api_key, hash_api_key,
};
use weaver_server_core::categories::{
    CategoryConfig, IncompleteFolder, Made, category_writes, completion_parent, make_category,
    remove_categories as remove_categories_by_id, validate_category_path_component,
};
use weaver_server_core::ingest::TorrentFetchError;
use weaver_server_core::ingest::classify::{magnet_too_long, oversized_magnet};
use weaver_server_core::ingest::{Kind, classify};
use weaver_server_core::jobs::handle::QueueAction;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::jobs::model::{FieldUpdate, JobUpdate};
use weaver_server_core::jobs::{HoldOrigin, HoldOwner, QueueMoveTarget};
use weaver_server_core::operations::{OnDemandSpace, Reach, StorageCapacity};
use weaver_server_core::proxies::{Bandwidth, ResolvedBy, TorrentScope};
use weaver_server_core::proxies::{DiscoveredInterface, InterfaceSource, SystemInterfaceSource};
use weaver_server_core::rss::RssService;
use weaver_server_core::secrets::PostProcessingSecretsQueries;
use weaver_server_core::secrets::address::{self, LinkedAddress, Parts};
use weaver_server_core::security::RuntimeSecurityConfig;
use weaver_server_core::settings::faults::TorrentSettingsFault;
use weaver_server_core::settings::folders::{FolderRefused, take_folder_here, take_job_folder};
use weaver_server_core::settings::model::{Config, SharedConfig};
use weaver_server_core::settings::{
    BlocklistSource, Leaf, Level, SeedTimeCounting, SeedingAction, SeedingGoalMode, SeedingPolicy,
    SeedingPolicyFault, TorrentConfig, TorrentEncryption, TorrentLimit,
};
use weaver_server_core::tags::split_tags;
use weaver_server_core::torrent_create::TorrentCreateService;
use weaver_server_core::torrents::metrics::{Published, SessionSeries};
use weaver_server_core::torrents::model::{
    file_priority_number, file_priority_of, reported_category,
};
use weaver_server_core::torrents::service::listing::{
    CategoryPick, FileTotals, Pick, RowPick, Shown, Window,
};
use weaver_server_core::torrents::service::snapshot::{
    RowSums, Snapshot, TorrentRow, TrackerSummary,
};
use weaver_server_core::torrents::service::trackers::web_seed_url;
use weaver_server_core::torrents::service::{
    ActionError, AddError, AddRequest, AddSource, ClockFields, ListError, NotReady, Placement,
    RowParts, TorrentService, TorrentSetting, TorrentSettings, TorrentView,
};
use weaver_server_core::torrents::status::StopCause;
use weaver_server_core::torrents::web_seed_without_secrets;
use weaver_server_core::torrents::{
    ContentLayout, Encryption, FilePriority, NamedBy, PeerInfo, PeerSourceFlag, TorrentState,
    TorrentTracker, UnpackedFile, redacted_tracker_url, status, valid_name,
};
use weaver_server_core::watch_folder::WatchFolderService;
use weaver_server_core::{Database, RssFeedRow, SchedulerHandle};
use weaver_server_disk::operations::disk::Unanswered;
use weaver_server_disk::store::{Disk, Location};
// The tests build peers of each kind; the facade reads a kind's names only.
#[cfg(test)]
use weaver_server_core::torrents::{ConnectionKind, TrackerStatus};

use super::auth::{LoginRateLimiter, login_client_id, same_origin_request};
use crate::http::json_response::JsonResponse;

use self::answer::{Answer, Feature, Refused};

mod answer;
mod api;
mod creator;
mod sync;
#[cfg(test)]
mod tests;

pub(super) use api::Api;
use sync::{CLOCK_KEYS, ClientSync, Fields, Others, Row, Start, SyncClient, SyncTable};

const BODY_LIMIT_BYTES: usize = 32 * 1024 * 1024;
const SESSION_CAP: usize = 1024;
// The client's "unknown" ETA: 100 days.
const ETA_UNKNOWN: u64 = 8_640_000;
// `app/version`: qBittorrent 5.3.0's own string, whose WebAPI is 2.16.2.
const QBT_VERSION: &str = "v5.3.0";

// A feed article's date as qBittorrent writes it; empty for a second no date is for.
fn article_date(seconds: i64) -> String {
    Timestamp::from_second(seconds)
        .ok()
        .and_then(rfc2822)
        .unwrap_or_default()
}

#[derive(Clone)]
pub(super) struct TorrentFacadeContext {
    inner: Arc<Inner>,
}

struct Inner {
    db: Database,
    handle: SchedulerHandle,
    // Every torrent's pause goes through it, so a stop or start here ends a
    // timed pause set elsewhere.
    scheduled_resume: weaver_server_api::ScheduledResumeCoordinator,
    config: SharedConfig,
    auth_cache: LoginAuthCache,
    api_key_cache: ApiKeyCache,
    session_token: super::SessionToken,
    security: RuntimeSecurityConfig,
    watch_folder: WatchFolderService,
    torrents: Option<TorrentService>,
    // The torrent creation service, which `torrentcreator` answers from.
    torrent_create: Option<TorrentCreateService>,
    // The one owner of disk looks; `None` makes each look its own.
    disk_space: Option<Arc<StorageCapacity>>,
    // Login cookie -> the hash of the API key it was issued for, looked up
    // again on every request so a revoked key ends its sessions.
    sessions: Mutex<SessionTable>,
    // Each client's `sync/maindata` ids and the state they stand for.
    sync: Mutex<SyncTable>,
    // The torrent rows `sync/maindata` built, counted under test so a test
    // pins that a poll builds only the rows whose view moved.
    #[cfg(test)]
    maindata_rows: AtomicU64,
    // `sync/torrentPeers` ids.
    rid: AtomicU64,
    rss: RssService,
    // The API version the facade answers as.
    api: Api,
    // When this listener started, in seconds since the epoch.
    launched: i64,
}

#[derive(Default)]
struct SessionTable {
    keys: HashMap<String, (u64, [u8; 32])>,
    issued: u64,
}

impl SessionTable {
    fn issue(&mut self, key: [u8; 32]) -> String {
        if self.keys.len() >= SESSION_CAP
            && let Some(oldest) = self
                .keys
                .iter()
                .min_by_key(|(_, (issued, _))| *issued)
                .map(|(sid, _)| sid.clone())
        {
            self.keys.remove(&oldest);
        }
        self.issued += 1;
        let sid = generate_api_key();
        self.keys.insert(sid.clone(), (self.issued, key));
        sid
    }
}

impl TorrentFacadeContext {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        db: Database,
        handle: SchedulerHandle,
        scheduled_resume: weaver_server_api::ScheduledResumeCoordinator,
        config: SharedConfig,
        auth_cache: LoginAuthCache,
        api_key_cache: ApiKeyCache,
        session_token: super::SessionToken,
        security: RuntimeSecurityConfig,
        watch_folder: WatchFolderService,
        torrents: Option<TorrentService>,
        torrent_create: Option<TorrentCreateService>,
        rss: RssService,
        api: Api,
        disk_space: Option<Arc<StorageCapacity>>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                db,
                handle,
                scheduled_resume,
                config,
                auth_cache,
                api_key_cache,
                session_token,
                security,
                watch_folder,
                torrents,
                torrent_create,
                disk_space,
                rss,
                api,
                sessions: Mutex::new(SessionTable::default()),
                sync: Mutex::new(SyncTable::default()),
                #[cfg(test)]
                maindata_rows: AtomicU64::new(0),
                rid: AtomicU64::new(0),
                launched: now_secs(),
            }),
        }
    }

    fn api(&self) -> Api {
        self.inner.api
    }

    // The bytes free on the filesystem holding `path`, -1 where that cannot
    // be read, as the disk owner answers it.
    async fn free_bytes(&self, path: Location) -> i64 {
        let asks = [(path, Reach::Exact)];
        match StorageCapacity::spaces(self.inner.disk_space.as_deref(), &asks)
            .await
            .pop()
        {
            Some(OnDemandSpace::Read(space)) => {
                i64::try_from(space.available_bytes).unwrap_or(i64::MAX)
            }
            _ => -1,
        }
    }

    // How many torrents there are: every one of them, or not ready.
    async fn count(&self) -> Result<usize, Box<Response>> {
        match &self.inner.torrents {
            Some(torrents) => {
                torrents.whole().map_err(not_ready)?;
                Ok(torrents.count().await)
            }
            None => Ok(0),
        }
    }

    fn sessions(&self) -> std::sync::MutexGuard<'_, SessionTable> {
        self.inner
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn sync(&self) -> std::sync::MutexGuard<'_, SyncTable> {
        self.inner
            .sync
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    // Ends a login session, and the `sync/maindata` state kept for it.
    fn end_session(&self, sid: &str) {
        self.sessions().keys.remove(sid);
        self.sync().forget(&SyncClient::Session(sid.to_owned()));
    }

    // The download limit torrents are held to this tick.
    fn torrent_download_limit(&self) -> Option<u64> {
        self.inner.handle.state().bandwidth_split().rates.torrent
    }

    // Every torrent with its files, which its paths follow.
    async fn views(&self) -> Result<Vec<TorrentView>, Box<Response>> {
        let Some(torrents) = &self.inner.torrents else {
            return Ok(Vec::new());
        };
        torrents.whole().map_err(not_ready)?;
        Ok(torrents.torrents_with_files().await)
    }

    // What every torrent adds up to, as the service last published them:
    // not ready until every stored torrent is read.
    fn sums(&self) -> Result<RowSums, NotReady> {
        let Some(torrents) = &self.inner.torrents else {
            return Ok(RowSums::default());
        };
        torrents.listing_ready()?;
        Ok(torrents.snapshot().sums())
    }

    // The torrent of `hash`; a failure to read the table is the answer to
    // give, never none.
    async fn by_hash(&self, hash: &str) -> Result<Option<TorrentView>, Box<Response>> {
        let Some(torrents) = &self.inner.torrents else {
            return Ok(None);
        };
        torrents
            .torrent_by_hash(hash)
            .await
            .map_err(|error| internal(error).into())
    }

    // The torrents a `hashes` parameter names: `|`-separated, or `all`.
    async fn targets(&self, params: &Params) -> Result<Vec<TorrentView>, Box<Response>> {
        self.named(params.get("hashes").unwrap_or_default()).await
    }

    // The torrents `wanted` names: `|`-separated hashes, or `all`
    // (qBittorrent `applyToTorrents`). Their rows' views, with no files or
    // trackers, once the rows are every torrent's; until then, as the
    // table and the torrents read them.
    async fn named(&self, wanted: &str) -> Result<Vec<TorrentView>, Box<Response>> {
        let all = wanted.trim() == "all";
        let hashes: Vec<&str> = wanted.split('|').map(str::trim).collect();
        let pick = Pick {
            hashes: (!all).then_some(hashes.as_slice()),
            ..Pick::default()
        };
        if let Some(rows) = self.published(pick, Window::Every) {
            return Ok(kept_views(&rows, &pick.of_rows()));
        }
        if all {
            return self.views().await;
        }
        self.picked(pick).await
    }

    // The rows `pick` keeps at `window`'s places, in the order the
    // torrents were added, as the service last published them: the page
    // walked in place, and only its rows taken. None until the rows are
    // every stored torrent's.
    fn published(&self, pick: Pick<'_>, window: Window) -> Option<Vec<Arc<TorrentRow>>> {
        let Some(torrents) = &self.inner.torrents else {
            return Some(Vec::new());
        };
        torrents.listing_ready().ok()?;
        Some(torrents.snapshot().kept(&pick.of_rows(), window))
    }

    // Every torrent `pick` keeps, with its files, which its paths follow.
    async fn picked(&self, pick: Pick<'_>) -> Result<Vec<TorrentView>, Box<Response>> {
        let Some(torrents) = &self.inner.torrents else {
            return Ok(Vec::new());
        };
        torrents
            .picked(pick, Window::Every, Shown::WHOLE)
            .await
            .map_err(unlisted)
    }

    // The torrents `pick` keeps at `window`'s places, as a list's rows read
    // them: with their trackers and tags, and their files' totals in place
    // of their files unless `files` asks for those too.
    async fn rows(
        &self,
        pick: Pick<'_>,
        window: Window,
        files: bool,
    ) -> Result<Vec<(TorrentView, FileTotals)>, Box<Response>> {
        let Some(torrents) = &self.inner.torrents else {
            return Ok(Vec::new());
        };
        let shown = if files { Shown::WHOLE } else { Shown::LISTED };
        torrents
            .picked_rows(pick, window, shown)
            .await
            .map_err(unlisted)
    }

    // The route sessions as the service last published them: a read of
    // what the tick took, which waits on no session.
    fn published_sessions(&self) -> Arc<Published> {
        self.inner
            .torrents
            .as_ref()
            .map_or_default(|torrents| torrents.metrics().published)
    }

    // Every torrent `pick` keeps, its own fields alone: its row's view once
    // the rows are every torrent's, else one built without files, trackers
    // or tags.
    async fn bare(&self, pick: Pick<'_>) -> Result<Vec<TorrentView>, Box<Response>> {
        let Some(torrents) = &self.inner.torrents else {
            return Ok(Vec::new());
        };
        if let Some(rows) = self.published(pick, Window::Every) {
            return Ok(kept_views(&rows, &pick.of_rows()));
        }
        torrents
            .picked(pick, Window::Every, Shown::BARE)
            .await
            .map_err(unlisted)
    }

    async fn resolve(&self, key: &str) -> Result<CallerScope, StatusCode> {
        let mut headers = HeaderMap::new();
        let value =
            HeaderValue::from_str(&format!("Bearer {key}")).map_err(|_| StatusCode::FORBIDDEN)?;
        headers.insert(header::AUTHORIZATION, value);
        self.resolve_headers(&headers).await
    }

    async fn resolve_headers(&self, headers: &HeaderMap) -> Result<CallerScope, StatusCode> {
        let inner = &self.inner;
        super::auth::resolve_caller(
            &inner.db,
            &inner.auth_cache,
            &inner.api_key_cache,
            &inner.session_token.0,
            &inner.security,
            super::auth::BrowserSessionPolicy::Denied,
            headers,
        )
        .await
        .map(|caller| caller.scope)
    }

    // A session's key, by its hash, as the API key check finds it.
    async fn resolve_key_hash(
        &self,
        key_hash: [u8; 32],
    ) -> Result<Option<CallerScope>, StatusCode> {
        let inner = &self.inner;
        let row =
            super::auth::lookup_api_key_auth(&inner.db, &inner.api_key_cache, key_hash).await?;
        Ok(row.map(|row| {
            super::auth::queue_touch_api_key_last_used(&inner.db, row.id);
            row.scope
        }))
    }

    // The caller: the login cookie, else an API key sent with the request
    // (bearer, `X-Api-Key`, or the password of basic auth). A cookie this
    // facade does not know leaves the request to its other credentials.
    async fn caller(&self, headers: &HeaderMap) -> Result<Caller, StatusCode> {
        let session = cookie(headers, "SID").and_then(|sid| {
            let key_hash = self
                .sessions()
                .keys
                .get(&sid)
                .map(|(_, key_hash)| *key_hash)?;
            Some((sid, key_hash))
        });
        if let Some((sid, key_hash)) = session {
            match self.resolve_key_hash(key_hash).await? {
                Some(scope) => {
                    return Ok(Caller {
                        scope,
                        by_cookie: true,
                        client: SyncClient::Session(sid),
                    });
                }
                None => self.end_session(&sid),
            }
        }
        let (scope, key) = match basic_password(headers) {
            Some(password) => (self.resolve(&password).await?, Some(password)),
            None => {
                let mut headers = headers.clone();
                headers.remove(header::COOKIE);
                (self.resolve_headers(&headers).await?, sent_key(&headers))
            }
        };
        Ok(Caller {
            scope,
            by_cookie: false,
            client: key.map_or(SyncClient::Anonymous, |key| {
                SyncClient::Key(hash_api_key(&key))
            }),
        })
    }
}

// Who a request is from, and whether the login cookie said so.
struct Caller {
    scope: CallerScope,
    by_cookie: bool,
    // Whose `sync/maindata` ids the request carries.
    client: SyncClient,
}

impl Caller {
    // Whether the request may change anything: its key's scope allows it,
    // and a request the browser sent with the login cookie came from a page
    // of this listener, whatever its method.
    fn may_change(&self, headers: &HeaderMap) -> bool {
        self.scope.can_control() && (!self.by_cookie || same_origin_request(headers))
    }
}

// The qBittorrent facade's routes: none at all on a server without torrents,
// where a request to `/api/v2` is answered as one to any unknown path. No
// client then logs in, passes a connection test, or changes a setting, a
// hold or a category through it.
pub(super) fn build_torrent_facade_routes(
    availability: weaver_server_core::torrents::TorrentAvailability,
    context: TorrentFacadeContext,
) -> Router {
    if !availability.available() {
        return Router::new();
    }
    Router::new()
        .route("/api/v2/{group}/{action}", any(handle))
        .route_layer(axum::extract::DefaultBodyLimit::max(BODY_LIMIT_BYTES))
        .layer(Extension(context))
}

fn cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value.to_owned())
        .filter(|value| !value.is_empty())
}

// The API key a request sends as a bearer token or in `X-Api-Key`.
fn sent_key(headers: &HeaderMap) -> Option<String> {
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    bearer
        .or_else(|| {
            headers
                .get("x-api-key")
                .and_then(|value| value.to_str().ok())
        })
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .map(str::to_owned)
}

fn basic_password(headers: &HeaderMap) -> Option<String> {
    let login = super::auth::basic_login(headers.get(header::AUTHORIZATION)?).ok()??;
    Some(login.password.trim().to_owned()).filter(|password| !password.is_empty())
}

// A request's parameters: the query string, then the form body over it,
// and each file the body uploads with its name.
#[derive(Default)]
struct Params {
    fields: HashMap<String, String>,
    files: Vec<(String, Vec<u8>)>,
}

// How a request's body carries its parameters.
enum BodyKind {
    Multipart,
    Form,
    Other,
}

impl BodyKind {
    fn of(headers: &HeaderMap) -> Self {
        let content_type = headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_ascii_lowercase();
        if content_type.starts_with("multipart/form-data") {
            Self::Multipart
        } else if content_type.starts_with("application/x-www-form-urlencoded") {
            Self::Form
        } else {
            Self::Other
        }
    }
}

impl Params {
    fn get(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }

    fn flag(&self, name: &str) -> Option<bool> {
        self.get(name)
            .map(|value| value.trim().eq_ignore_ascii_case("true"))
    }

    // A flag that is only read when it is `true` or `false`
    // (qBittorrent `parseBool`).
    fn flag_value(&self, name: &str) -> Option<bool> {
        match self.get(name)?.trim() {
            value if value.eq_ignore_ascii_case("true") => Some(true),
            value if value.eq_ignore_ascii_case("false") => Some(false),
            _ => None,
        }
    }

    async fn read(request: Request) -> Result<Self, Box<Response>> {
        let mut params = Params::default();
        if let Ok(Query(query)) = Query::<HashMap<String, String>>::try_from_uri(request.uri()) {
            params.fields.extend(query);
        }
        if request.method() == Method::GET {
            return Ok(params);
        }
        match BodyKind::of(request.headers()) {
            BodyKind::Multipart => {
                let mut multipart = Multipart::from_request(request, &())
                    .await
                    .map_err(IntoResponse::into_response)?;
                while let Some(field) = multipart
                    .next_field()
                    .await
                    .map_err(IntoResponse::into_response)?
                {
                    let name = field.name().unwrap_or_default().to_owned();
                    let file_name = field.file_name().map(str::to_owned);
                    let bytes = field.bytes().await.map_err(IntoResponse::into_response)?;
                    if let Some(file_name) = file_name {
                        params.files.push((file_name, bytes.to_vec()));
                    } else {
                        params
                            .fields
                            .insert(name, String::from_utf8_lossy(&bytes).into_owned());
                    }
                }
            }
            BodyKind::Form => {
                let axum::Form(form) =
                    axum::Form::<HashMap<String, String>>::from_request(request, &())
                        .await
                        .map_err(IntoResponse::into_response)?;
                params.fields.extend(form);
            }
            // Nothing of it is read.
            BodyKind::Other => {}
        }
        Ok(params)
    }
}

fn text(status: StatusCode, body: impl Into<String>) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "text/plain; charset=UTF-8")],
        body.into(),
    )
        .into_response()
}

fn ok() -> Response {
    text(StatusCode::OK, "")
}

// A feature of the client Weaver does not have.
fn unavailable(feature: Feature) -> Response {
    Refused::Unavailable(feature).response()
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
        })
}

fn forbidden() -> Response {
    Answer::Forbidden.response()
}

// Whether a `hashes` parameter names every torrent.
fn names_all(params: &Params) -> bool {
    params.get("hashes").unwrap_or_default().trim() == "all"
}

fn held(result: Result<(), weaver_server_api::ScheduledResumeError>) -> Response {
    match result {
        Ok(()) => ok(),
        Err(error) => internal(error),
    }
}

// A failure inside weaver: logged, never shown to the caller.
fn internal(error: impl std::fmt::Display) -> Response {
    tracing::warn!(%error, "torrent client compatibility request failed");
    Answer::Internal.response()
}

// A read of storage that did not answer: 503, which says nothing of what is
// there, never an empty listing or a missing folder.
fn not_answered(why: Unanswered) -> Response {
    text(StatusCode::SERVICE_UNAVAILABLE, why.to_string())
}

// An answer or an action over every torrent, asked for while the stored
// torrents are still being read at start: 503, never some of them as all.
// Why a read of them failed is in the log, not in the answer.
fn not_ready(why: NotReady) -> Response {
    let said = match why {
        NotReady::Loading => "the torrents are still loading; ask again shortly",
        NotReady::Faulted(_) => "the torrents did not all load and are being read again",
    };
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [
            (header::CONTENT_TYPE, "text/plain; charset=UTF-8"),
            (header::RETRY_AFTER, "1"),
        ],
        said,
    )
        .into_response()
}

// A list of torrents not given.
fn unlisted(error: ListError) -> Box<Response> {
    Box::new(match error {
        ListError::NotReady(why) => not_ready(why),
        ListError::State(error) => internal(error),
    })
}

// What a read of the torrents found, or, when the table could not be read,
// the failure answered at once in place of an empty list.
macro_rules! found {
    ($read:expr) => {
        match $read {
            Ok(found) => found,
            Err(failed) => return failed.into_response(),
        }
    };
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Need {
    Read,
    Control,
    // What the GraphQL API keeps to administrators: the RSS feeds and rules,
    // and the server's directories.
    Admin,
}

// The actions of one group of the WebUI API, read once from the request's
// path.
macro_rules! actions {
    ($(#[$about:meta])* $kind:ident { $($action:ident $($text:literal)|+,)+ }) => {
        $(#[$about])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum $kind {
            $($action,)+
        }

        impl $kind {
            fn named(name: &str) -> Option<Self> {
                match name {
                    $($($text)|+ => Some(Self::$action),)+
                    _ => None,
                }
            }
        }
    };
}

// Every group and action qBittorrent 5.3.0 registers
// (`WebApplication::sessionStart`).
actions! { AuthAction {
    Login "login",
    Logout "logout",
} }

actions! { AppAction {
    WebapiVersion "webapiVersion",
    Version "version",
    BuildInfo "buildInfo",
    ProcessInfo "processInfo",
    Preferences "preferences",
    DefaultSavePath "defaultSavePath",
    GetFreeSpaceAtPath "getFreeSpaceAtPath",
    Cookies "cookies",
    NetworkInterfaceList "networkInterfaceList",
    NetworkInterfaceAddressList "networkInterfaceAddressList",
    GetDirectoryContent "getDirectoryContent",
    Shutdown "shutdown",
    SetPreferences "setPreferences",
    SendTestEmail "sendTestEmail",
    SetCookies "setCookies",
    RotateApiKey "rotateAPIKey",
    DeleteApiKey "deleteAPIKey",
} }

actions! { ClientDataAction {
    Load "load",
    Store "store",
} }

actions! { LogAction {
    Main "main",
    Peers "peers",
} }

actions! { RssAction {
    Items "items",
    Rules "rules",
    MatchingArticles "matchingArticles",
    ExportRules "exportRules",
    AddFolder "addFolder",
    AddFeed "addFeed",
    SetFeedUrl "setFeedURL",
    SetFeedRefreshInterval "setFeedRefreshInterval",
    RemoveItem "removeItem",
    MoveItem "moveItem",
    MarkAsRead "markAsRead",
    RefreshItem "refreshItem",
    SetRule "setRule",
    ImportRules "importRules",
    RenameRule "renameRule",
    CloneRule "cloneRule",
    RemoveRule "removeRule",
} }

actions! { SearchAction {
    Status "status",
    Results "results",
    Plugins "plugins",
    Start "start",
    Stop "stop",
    Delete "delete",
    DownloadTorrent "downloadTorrent",
    InstallPlugin "installPlugin",
    UninstallPlugin "uninstallPlugin",
    EnablePlugin "enablePlugin",
    UpdatePlugins "updatePlugins",
} }

actions! { SyncAction {
    Maindata "maindata",
    TorrentPeers "torrentPeers",
} }

actions! { TorrentCreatorAction {
    Status "status",
    AddTask "addTask",
    DeleteTask "deleteTask",
    TorrentFile "torrentFile",
} }

// `pause` and `resume` are `stop` and `start` as clients written for 4.x still
// send them.
actions! { TorrentsAction {
    Count "count",
    Info "info",
    Properties "properties",
    Trackers "trackers",
    Webseeds "webseeds",
    Files "files",
    PieceHashes "pieceHashes",
    PieceStates "pieceStates",
    PieceAvailability "pieceAvailability",
    UploadLimit "uploadLimit",
    DownloadLimit "downloadLimit",
    Categories "categories",
    Tags "tags",
    SslParameters "SSLParameters",
    DownloadFile "downloadFile",
    Export "export",
    Add "add",
    AddWebSeeds "addWebSeeds",
    EditWebSeed "editWebSeed",
    RemoveWebSeeds "removeWebSeeds",
    AddTrackers "addTrackers",
    EditTracker "editTracker",
    RemoveTrackers "removeTrackers",
    AddPeers "addPeers",
    Stop "stop" | "pause",
    Start "start" | "resume",
    FilePrio "filePrio",
    SetUploadLimit "setUploadLimit",
    SetDownloadLimit "setDownloadLimit",
    SetShareLimits "setShareLimits",
    ToggleSequentialDownload "toggleSequentialDownload",
    ToggleFirstLastPiecePrio "toggleFirstLastPiecePrio",
    SetSuperSeeding "setSuperSeeding",
    SetForceStart "setForceStart",
    Delete "delete",
    IncreasePrio "increasePrio",
    DecreasePrio "decreasePrio",
    TopPrio "topPrio",
    BottomPrio "bottomPrio",
    SetLocation "setLocation",
    SetSavePath "setSavePath",
    SetDownloadPath "setDownloadPath",
    Rename "rename",
    SetComment "setComment",
    SetAutoManagement "setAutoManagement",
    Recheck "recheck",
    Reannounce "reannounce",
    SetCategory "setCategory",
    CreateCategory "createCategory",
    EditCategory "editCategory",
    RemoveCategories "removeCategories",
    AddTags "addTags",
    SetTags "setTags",
    RemoveTags "removeTags",
    CreateTags "createTags",
    DeleteTags "deleteTags",
    RenameFile "renameFile",
    RenameFolder "renameFolder",
    SetSslParameters "setSSLParameters",
    FetchMetadata "fetchMetadata",
    ParseMetadata "parseMetadata",
    SaveMetadata "saveMetadata",
} }

actions! { TransferAction {
    Info "info",
    UploadLimit "uploadLimit",
    DownloadLimit "downloadLimit",
    GetSpeedLimits "getSpeedLimits",
    SpeedLimitsMode "speedLimitsMode",
    SetUploadLimit "setUploadLimit",
    SetDownloadLimit "setDownloadLimit",
    SetSpeedLimits "setSpeedLimits",
    ToggleSpeedLimitsMode "toggleSpeedLimitsMode",
    SetSpeedLimitsMode "setSpeedLimitsMode",
    BanPeers "banPeers",
    PauseSession "pauseSession",
    ResumeSession "resumeSession",
} }

// An action outside `auth`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ApiAction {
    App(AppAction),
    ClientData(ClientDataAction),
    Log(LogAction),
    Rss(RssAction),
    Search(SearchAction),
    Sync(SyncAction),
    TorrentCreator(TorrentCreatorAction),
    Torrents(TorrentsAction),
    Transfer(TransferAction),
}

actions! {
/// A group of actions.
Group {
    Auth "auth",
    App "app",
    ClientData "clientdata",
    Log "log",
    Rss "rss",
    Search "search",
    Sync "sync",
    TorrentCreator "torrentcreator",
    Torrents "torrents",
    Transfer "transfer",
} }

// What qBittorrent does not have: the group, or the action in a group it has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NoEndpoint {
    Group,
    Action,
}

impl NoEndpoint {
    // An unknown group is the server's 404, an unknown action in a known
    // group the API's.
    fn answer(self, api: Api) -> Response {
        match self {
            Self::Group => Answer::NotFound.response(),
            Self::Action => api.no_action(),
        }
    }
}

// What a request asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Asked {
    Auth(Result<AuthAction, NoEndpoint>),
    Api(Result<ApiAction, NoEndpoint>),
}

impl Asked {
    fn of(group: &str, action: &str) -> Self {
        let Some(group) = Group::named(group) else {
            return Self::Api(Err(NoEndpoint::Group));
        };
        let found = match group {
            Group::Auth => {
                return Self::Auth(AuthAction::named(action).ok_or(NoEndpoint::Action));
            }
            Group::App => AppAction::named(action).map(ApiAction::App),
            Group::ClientData => ClientDataAction::named(action).map(ApiAction::ClientData),
            Group::Log => LogAction::named(action).map(ApiAction::Log),
            Group::Rss => RssAction::named(action).map(ApiAction::Rss),
            Group::Search => SearchAction::named(action).map(ApiAction::Search),
            Group::Sync => SyncAction::named(action).map(ApiAction::Sync),
            Group::TorrentCreator => {
                TorrentCreatorAction::named(action).map(ApiAction::TorrentCreator)
            }
            Group::Torrents => TorrentsAction::named(action).map(ApiAction::Torrents),
            Group::Transfer => TransferAction::named(action).map(ApiAction::Transfer),
        };
        Self::Api(found.ok_or(NoEndpoint::Action))
    }

    // Whether qBittorrent 5.3.0 takes it only as a POST
    // (`WebApplication::m_allowedMethod`, src/webui/webapplication.h:153-238).
    fn post_only(self) -> bool {
        match self {
            Self::Auth(Ok(AuthAction::Login | AuthAction::Logout)) => true,
            Self::Api(Ok(action)) => action.changes(),
            Self::Auth(Err(_)) | Self::Api(Err(_)) => false,
        }
    }
}

impl ApiAction {
    fn need(self) -> Need {
        use Need::{Admin, Control, Read};
        match self {
            Self::App(action) => match action {
                AppAction::WebapiVersion
                | AppAction::Version
                | AppAction::BuildInfo
                | AppAction::ProcessInfo
                | AppAction::Preferences
                | AppAction::DefaultSavePath
                | AppAction::GetFreeSpaceAtPath
                | AppAction::Cookies
                | AppAction::NetworkInterfaceList
                | AppAction::NetworkInterfaceAddressList => Read,
                AppAction::GetDirectoryContent => Admin,
                AppAction::Shutdown
                | AppAction::SetPreferences
                | AppAction::SendTestEmail
                | AppAction::SetCookies
                | AppAction::RotateApiKey
                | AppAction::DeleteApiKey => Control,
            },
            Self::ClientData(action) => match action {
                ClientDataAction::Load => Read,
                ClientDataAction::Store => Control,
            },
            Self::Log(action) => match action {
                LogAction::Main | LogAction::Peers => Read,
            },
            Self::Rss(action) => match action {
                RssAction::Items
                | RssAction::Rules
                | RssAction::MatchingArticles
                | RssAction::ExportRules => Read,
                RssAction::AddFolder
                | RssAction::AddFeed
                | RssAction::SetFeedUrl
                | RssAction::SetFeedRefreshInterval
                | RssAction::RemoveItem
                | RssAction::MoveItem
                | RssAction::MarkAsRead
                | RssAction::RefreshItem
                | RssAction::SetRule
                | RssAction::ImportRules
                | RssAction::RenameRule
                | RssAction::CloneRule
                | RssAction::RemoveRule => Admin,
            },
            Self::Search(action) => match action {
                SearchAction::Status | SearchAction::Results | SearchAction::Plugins => Read,
                SearchAction::Start
                | SearchAction::Stop
                | SearchAction::Delete
                | SearchAction::DownloadTorrent
                | SearchAction::InstallPlugin
                | SearchAction::UninstallPlugin
                | SearchAction::EnablePlugin
                | SearchAction::UpdatePlugins => Control,
            },
            Self::Sync(action) => match action {
                SyncAction::Maindata | SyncAction::TorrentPeers => Read,
            },
            Self::TorrentCreator(action) => match action {
                TorrentCreatorAction::Status => Read,
                // The made .torrent names its trackers and any passkey in
                // them.
                TorrentCreatorAction::AddTask
                | TorrentCreatorAction::DeleteTask
                | TorrentCreatorAction::TorrentFile => Control,
            },
            Self::Torrents(action) => match action {
                TorrentsAction::Count
                | TorrentsAction::Info
                | TorrentsAction::Properties
                | TorrentsAction::Trackers
                | TorrentsAction::Webseeds
                | TorrentsAction::Files
                | TorrentsAction::PieceHashes
                | TorrentsAction::PieceStates
                | TorrentsAction::PieceAvailability
                | TorrentsAction::UploadLimit
                | TorrentsAction::DownloadLimit
                | TorrentsAction::Categories
                | TorrentsAction::Tags
                | TorrentsAction::SslParameters
                | TorrentsAction::DownloadFile => Read,
                // `export` is the metainfo as added, with its trackers' URLs
                // and any passkey in them.
                TorrentsAction::Export
                | TorrentsAction::Add
                | TorrentsAction::AddWebSeeds
                | TorrentsAction::EditWebSeed
                | TorrentsAction::RemoveWebSeeds
                | TorrentsAction::AddTrackers
                | TorrentsAction::EditTracker
                | TorrentsAction::RemoveTrackers
                | TorrentsAction::AddPeers
                | TorrentsAction::Stop
                | TorrentsAction::Start
                | TorrentsAction::FilePrio
                | TorrentsAction::SetUploadLimit
                | TorrentsAction::SetDownloadLimit
                | TorrentsAction::SetShareLimits
                | TorrentsAction::ToggleSequentialDownload
                | TorrentsAction::ToggleFirstLastPiecePrio
                | TorrentsAction::SetSuperSeeding
                | TorrentsAction::SetForceStart
                | TorrentsAction::Delete
                | TorrentsAction::IncreasePrio
                | TorrentsAction::DecreasePrio
                | TorrentsAction::TopPrio
                | TorrentsAction::BottomPrio
                | TorrentsAction::SetLocation
                | TorrentsAction::SetSavePath
                | TorrentsAction::SetDownloadPath
                | TorrentsAction::Rename
                | TorrentsAction::SetComment
                | TorrentsAction::SetAutoManagement
                | TorrentsAction::Recheck
                | TorrentsAction::Reannounce
                | TorrentsAction::SetCategory
                | TorrentsAction::CreateCategory
                | TorrentsAction::EditCategory
                | TorrentsAction::RemoveCategories
                | TorrentsAction::AddTags
                | TorrentsAction::SetTags
                | TorrentsAction::RemoveTags
                | TorrentsAction::CreateTags
                | TorrentsAction::DeleteTags
                | TorrentsAction::RenameFile
                | TorrentsAction::RenameFolder
                | TorrentsAction::SetSslParameters
                | TorrentsAction::FetchMetadata
                | TorrentsAction::ParseMetadata
                | TorrentsAction::SaveMetadata => Control,
            },
            Self::Transfer(action) => match action {
                TransferAction::Info
                | TransferAction::UploadLimit
                | TransferAction::DownloadLimit
                | TransferAction::GetSpeedLimits
                | TransferAction::SpeedLimitsMode => Read,
                TransferAction::SetUploadLimit
                | TransferAction::SetDownloadLimit
                | TransferAction::SetSpeedLimits
                | TransferAction::ToggleSpeedLimitsMode
                | TransferAction::SetSpeedLimitsMode
                | TransferAction::BanPeers
                | TransferAction::PauseSession
                | TransferAction::ResumeSession => Control,
            },
        }
    }

    // Whether it changes something.
    fn changes(self) -> bool {
        match self {
            Self::App(action) => match action {
                AppAction::Shutdown
                | AppAction::SetPreferences
                | AppAction::SendTestEmail
                | AppAction::SetCookies
                | AppAction::RotateApiKey
                | AppAction::DeleteApiKey => true,
                AppAction::WebapiVersion
                | AppAction::Version
                | AppAction::BuildInfo
                | AppAction::ProcessInfo
                | AppAction::Preferences
                | AppAction::DefaultSavePath
                | AppAction::GetFreeSpaceAtPath
                | AppAction::Cookies
                | AppAction::NetworkInterfaceList
                | AppAction::NetworkInterfaceAddressList
                | AppAction::GetDirectoryContent => false,
            },
            Self::ClientData(action) => match action {
                ClientDataAction::Store => true,
                ClientDataAction::Load => false,
            },
            Self::Log(action) => match action {
                LogAction::Main | LogAction::Peers => false,
            },
            Self::Rss(action) => match action {
                RssAction::AddFolder
                | RssAction::AddFeed
                | RssAction::SetFeedUrl
                | RssAction::SetFeedRefreshInterval
                | RssAction::RemoveItem
                | RssAction::MoveItem
                | RssAction::MarkAsRead
                | RssAction::RefreshItem
                | RssAction::SetRule
                | RssAction::ImportRules
                | RssAction::RenameRule
                | RssAction::CloneRule
                | RssAction::RemoveRule => true,
                RssAction::Items
                | RssAction::Rules
                | RssAction::MatchingArticles
                | RssAction::ExportRules => false,
            },
            Self::Search(action) => match action {
                SearchAction::Start
                | SearchAction::Stop
                | SearchAction::Delete
                | SearchAction::DownloadTorrent
                | SearchAction::InstallPlugin
                | SearchAction::UninstallPlugin
                | SearchAction::EnablePlugin
                | SearchAction::UpdatePlugins => true,
                SearchAction::Status | SearchAction::Results | SearchAction::Plugins => false,
            },
            Self::Sync(action) => match action {
                SyncAction::Maindata | SyncAction::TorrentPeers => false,
            },
            Self::TorrentCreator(action) => match action {
                TorrentCreatorAction::AddTask | TorrentCreatorAction::DeleteTask => true,
                TorrentCreatorAction::Status | TorrentCreatorAction::TorrentFile => false,
            },
            Self::Torrents(action) => match action {
                TorrentsAction::Add
                | TorrentsAction::AddWebSeeds
                | TorrentsAction::EditWebSeed
                | TorrentsAction::RemoveWebSeeds
                | TorrentsAction::AddTrackers
                | TorrentsAction::EditTracker
                | TorrentsAction::RemoveTrackers
                | TorrentsAction::AddPeers
                | TorrentsAction::Stop
                | TorrentsAction::Start
                | TorrentsAction::FilePrio
                | TorrentsAction::SetUploadLimit
                | TorrentsAction::SetDownloadLimit
                | TorrentsAction::SetShareLimits
                | TorrentsAction::ToggleSequentialDownload
                | TorrentsAction::ToggleFirstLastPiecePrio
                | TorrentsAction::SetSuperSeeding
                | TorrentsAction::SetForceStart
                | TorrentsAction::Delete
                | TorrentsAction::IncreasePrio
                | TorrentsAction::DecreasePrio
                | TorrentsAction::TopPrio
                | TorrentsAction::BottomPrio
                | TorrentsAction::SetLocation
                | TorrentsAction::SetSavePath
                | TorrentsAction::SetDownloadPath
                | TorrentsAction::Rename
                | TorrentsAction::SetComment
                | TorrentsAction::SetAutoManagement
                | TorrentsAction::Recheck
                | TorrentsAction::Reannounce
                | TorrentsAction::SetCategory
                | TorrentsAction::CreateCategory
                | TorrentsAction::EditCategory
                | TorrentsAction::RemoveCategories
                | TorrentsAction::AddTags
                | TorrentsAction::SetTags
                | TorrentsAction::RemoveTags
                | TorrentsAction::CreateTags
                | TorrentsAction::DeleteTags
                | TorrentsAction::RenameFile
                | TorrentsAction::RenameFolder
                | TorrentsAction::SetSslParameters
                | TorrentsAction::FetchMetadata
                | TorrentsAction::ParseMetadata => true,
                TorrentsAction::Count
                | TorrentsAction::Info
                | TorrentsAction::Properties
                | TorrentsAction::Trackers
                | TorrentsAction::Webseeds
                | TorrentsAction::Files
                | TorrentsAction::PieceHashes
                | TorrentsAction::PieceStates
                | TorrentsAction::PieceAvailability
                | TorrentsAction::UploadLimit
                | TorrentsAction::DownloadLimit
                | TorrentsAction::Categories
                | TorrentsAction::Tags
                | TorrentsAction::SslParameters
                | TorrentsAction::DownloadFile
                | TorrentsAction::Export
                | TorrentsAction::SaveMetadata => false,
            },
            Self::Transfer(action) => match action {
                TransferAction::SetUploadLimit
                | TransferAction::SetDownloadLimit
                | TransferAction::SetSpeedLimits
                | TransferAction::ToggleSpeedLimitsMode
                | TransferAction::SetSpeedLimitsMode
                | TransferAction::BanPeers
                | TransferAction::PauseSession
                | TransferAction::ResumeSession => true,
                TransferAction::Info
                | TransferAction::UploadLimit
                | TransferAction::DownloadLimit
                | TransferAction::GetSpeedLimits
                | TransferAction::SpeedLimitsMode => false,
            },
        }
    }
}

// Whether `method` may ask for the action: a POST for one that changes
// something, and a GET, a POST or a HEAD for any other (qBittorrent
// `WebApplication::processRequest`, src/webui/webapplication.cpp:344-359).
// A change by GET could come from a page's image or link, which carries no
// header that shows where it came from.
fn method_allowed(method: &Method, asked: Asked) -> bool {
    if asked.post_only() {
        return method == Method::POST;
    }
    matches!(*method, Method::GET | Method::POST | Method::HEAD)
}

async fn handle(
    Extension(ctx): Extension<TorrentFacadeContext>,
    Extension(login_limiter): Extension<LoginRateLimiter>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    axum::extract::Path((group, action)): axum::extract::Path<(String, String)>,
    request: Request,
) -> Response {
    let asked = Asked::of(&group, &action);
    if !method_allowed(request.method(), asked) {
        return Answer::MethodNotAllowed.response();
    }
    let asked = match asked {
        Asked::Api(asked) => asked,
        Asked::Auth(asked) => {
            // A request sent with an API key may not log in or out (qBittorrent
            // `WebApplication::processRequest`).
            if bearer(request.headers()) {
                return forbidden();
            }
            return match asked {
                Ok(AuthAction::Login) => {
                    let peer = peer.map(|Extension(ConnectInfo(peer))| peer);
                    let client_id = login_client_id(&ctx.inner.security, request.headers(), peer);
                    match Params::read(request).await {
                        Ok(params) => login(&ctx, &login_limiter, &client_id, &params).await,
                        Err(response) => *response,
                    }
                }
                Ok(AuthAction::Logout) => {
                    if let Some(sid) = cookie(request.headers(), "SID") {
                        if !same_origin_request(request.headers()) {
                            return forbidden();
                        }
                        ctx.end_session(&sid);
                    }
                    ok()
                }
                Err(missing) => missing.answer(ctx.api()),
            };
        }
    };
    // The caller is known before any of the body is read.
    let Ok(caller) = ctx.caller(request.headers()).await else {
        return forbidden();
    };
    let asked = match asked {
        Ok(asked) => asked,
        Err(missing) => return missing.answer(ctx.api()),
    };
    let may_change = caller.may_change(request.headers());
    let Caller { scope, client, .. } = caller;
    let allowed = match asked.need() {
        Need::Read => scope.can_read(),
        Need::Control => may_change,
        Need::Admin => scope.is_admin() && may_change,
    };
    if !allowed {
        return forbidden();
    }
    let params = match Params::read(request).await {
        Ok(params) => params,
        Err(response) => return *response,
    };
    match asked {
        ApiAction::App(action) => app(&ctx, action, &params, scope).await,
        ApiAction::Torrents(action) => torrents(&ctx, action, params, scope).await,
        ApiAction::Transfer(action) => transfer_action(&ctx, action, &params).await,
        ApiAction::Sync(SyncAction::Maindata) => maindata(&ctx, scope, client, &params).await,
        ApiAction::Sync(SyncAction::TorrentPeers) => torrent_peers(&ctx, &params).await,
        ApiAction::Rss(action) => rss(&ctx, action, &params, scope).await,
        // Weaver keeps no log the client's shape fits.
        ApiAction::Log(LogAction::Main | LogAction::Peers) => {
            JsonResponse(json!([])).into_response()
        }
        // Nothing of the client's WebUI is kept.
        ApiAction::ClientData(ClientDataAction::Load) => JsonResponse(json!({})).into_response(),
        ApiAction::ClientData(ClientDataAction::Store) => unavailable(Feature::ClientData),
        ApiAction::Search(_) => unavailable(Feature::Search),
        ApiAction::TorrentCreator(action) => {
            creator::torrent_creator(&ctx, action, &params, scope).await
        }
    }
}

// Whether the request carries an API key as a bearer token.
fn bearer(headers: &HeaderMap) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_whitespace().next())
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("bearer"))
}

// The parameters an action cannot do without (qBittorrent
// `APIController::requireParams`).
fn require(params: &Params, names: &[&str]) -> Result<(), Box<Response>> {
    let missing: Vec<&str> = names
        .iter()
        .copied()
        .filter(|name| params.get(name).is_none())
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(Box::new(Refused::MissingParams(missing).response()))
}

// qBittorrent `AuthController::loginAction`: a session for the key the
// password holds, with its cookie.
async fn login(
    ctx: &TorrentFacadeContext,
    login_limiter: &LoginRateLimiter,
    client_id: &str,
    params: &Params,
) -> Response {
    let username = params.get("username").unwrap_or_default();
    if login_limiter.too_many_failures(username, client_id) {
        return Answer::Banned.response();
    }
    let password = params.get("password").unwrap_or_default().trim();
    if password.is_empty() || ctx.resolve(password).await.is_err() {
        login_limiter.record_failure(username, client_id);
        return ctx.api().login_refused();
    }
    login_limiter.record_success(username, client_id);
    let sid = ctx.sessions().issue(hash_api_key(password));
    let mut response = ctx.api().logged_in();
    let secure = if ctx.inner.security.secure_cookies {
        "; Secure"
    } else {
        ""
    };
    if let Ok(value) = HeaderValue::from_str(&format!(
        "SID={sid}; HttpOnly; SameSite=Strict; path=/{secure}"
    )) {
        response.headers_mut().insert(header::SET_COOKIE, value);
    }
    response
}

// The `app` group (qBittorrent `AppController`).
async fn app(
    ctx: &TorrentFacadeContext,
    action: AppAction,
    params: &Params,
    scope: CallerScope,
) -> Response {
    match action {
        AppAction::Version => text(StatusCode::OK, QBT_VERSION),
        AppAction::WebapiVersion => text(StatusCode::OK, ctx.api().version()),
        AppAction::BuildInfo => JsonResponse(json!({
            "qt": "", "libtorrent": "", "boost": "", "openssl": "", "zlib": "",
            "bitness": 64,
            "platform": platform(),
        }))
        .into_response(),
        AppAction::ProcessInfo => {
            JsonResponse(json!({ "launch_time": ctx.inner.launched })).into_response()
        }
        AppAction::Preferences => {
            let config = ctx.inner.config.read().await;
            let mut dht = false;
            if let Some(torrents) = ctx.inner.torrents.as_ref() {
                for scope in std::iter::once(TorrentScope::Default).chain(
                    config
                        .categories
                        .iter()
                        .map(|c| TorrentScope::Category(c.id)),
                ) {
                    if torrents.carries_dht(scope).await {
                        dht = true;
                        break;
                    }
                }
            }
            let mut preferences = preferences(&config, dht);
            drop(config);
            if let Some(Value::String(path)) = preferences.get_mut("ip_filter_path") {
                *path = match shown_blocklist(ctx, path, scope).await {
                    Ok(shown) => shown,
                    Err(response) => return response,
                };
            }
            JsonResponse(preferences).into_response()
        }
        AppAction::SetPreferences => set_preferences(ctx, params, scope).await,
        AppAction::DefaultSavePath => {
            text(StatusCode::OK, ctx.inner.config.read().await.complete_dir())
        }
        AppAction::GetFreeSpaceAtPath => free_space(ctx, params).await,
        AppAction::GetDirectoryContent => directory_content(ctx, params).await,
        // Weaver keeps no cookies: a url is fetched with the cookie its add
        // names.
        AppAction::Cookies => JsonResponse(json!([])).into_response(),
        AppAction::SetCookies => set_cookies(params),
        AppAction::NetworkInterfaceList => interface_list().await,
        AppAction::NetworkInterfaceAddressList => interface_addresses(params).await,
        // Weaver's process and its API keys are its own to manage.
        AppAction::Shutdown => unavailable(Feature::Shutdown),
        AppAction::SendTestEmail => unavailable(Feature::Email),
        AppAction::RotateApiKey | AppAction::DeleteApiKey => unavailable(Feature::ApiKey),
    }
}

fn platform() -> &'static str {
    match std::env::consts::OS {
        os @ ("linux" | "macos" | "windows") => os,
        _ => "unknown",
    }
}

// The parameters each `torrents` action requires (qBittorrent
// `TorrentsController`). `setShareLimits` takes mode and action as
// optional, as the clients that predate them send none.
fn torrents_required(action: TorrentsAction) -> &'static [&'static str] {
    match action {
        TorrentsAction::Properties
        | TorrentsAction::Trackers
        | TorrentsAction::Webseeds
        | TorrentsAction::Files
        | TorrentsAction::Export => &["hash"],
        TorrentsAction::AddTrackers | TorrentsAction::RemoveTrackers => &["hash", "urls"],
        TorrentsAction::AddWebSeeds | TorrentsAction::RemoveWebSeeds => &["hash", "urls"],
        TorrentsAction::EditWebSeed => &["hash", "origUrl", "newUrl"],
        TorrentsAction::FilePrio => &["hash", "id", "priority"],
        TorrentsAction::Stop
        | TorrentsAction::Start
        | TorrentsAction::UploadLimit
        | TorrentsAction::DownloadLimit
        | TorrentsAction::ToggleSequentialDownload
        | TorrentsAction::ToggleFirstLastPiecePrio
        | TorrentsAction::IncreasePrio
        | TorrentsAction::DecreasePrio
        | TorrentsAction::TopPrio
        | TorrentsAction::BottomPrio
        | TorrentsAction::Recheck
        | TorrentsAction::Reannounce
        | TorrentsAction::RemoveTags => &["hashes"],
        TorrentsAction::SetUploadLimit | TorrentsAction::SetDownloadLimit => &["hashes", "limit"],
        // Sonarr and Radarr send no inactive limit, which predates 4.6;
        // without it the limit is left as it is.
        TorrentsAction::SetShareLimits => &["hashes", "ratioLimit", "seedingTimeLimit"],
        TorrentsAction::SetSuperSeeding | TorrentsAction::SetForceStart => &["hashes", "value"],
        TorrentsAction::AddPeers => &["hashes", "peers"],
        // Sonarr and Radarr send `deleteFiles` only to delete the data;
        // without it the files are kept, as `delete` reads it.
        TorrentsAction::Delete => &["hashes"],
        TorrentsAction::SetLocation => &["hashes", "location"],
        TorrentsAction::SetSavePath | TorrentsAction::SetDownloadPath => &["id", "path"],
        TorrentsAction::SetAutoManagement => &["hashes", "enable"],
        TorrentsAction::SetCategory => &["hashes", "category"],
        TorrentsAction::CreateCategory | TorrentsAction::EditCategory => &["category"],
        TorrentsAction::RemoveCategories => &["categories"],
        TorrentsAction::AddTags | TorrentsAction::SetTags => &["hashes", "tags"],
        TorrentsAction::CreateTags | TorrentsAction::DeleteTags => &["tags"],
        TorrentsAction::Rename => &["hash", "name"],
        TorrentsAction::RenameFile | TorrentsAction::RenameFolder => {
            &["hash", "oldPath", "newPath"]
        }
        TorrentsAction::Count
        | TorrentsAction::Info
        | TorrentsAction::PieceHashes
        | TorrentsAction::PieceStates
        | TorrentsAction::PieceAvailability
        | TorrentsAction::Categories
        | TorrentsAction::Tags
        | TorrentsAction::SslParameters
        | TorrentsAction::DownloadFile
        | TorrentsAction::Add
        | TorrentsAction::EditTracker
        | TorrentsAction::SetComment
        | TorrentsAction::SetSslParameters
        | TorrentsAction::FetchMetadata
        | TorrentsAction::ParseMetadata
        | TorrentsAction::SaveMetadata => &[],
    }
}

// The `torrents` group (qBittorrent `TorrentsController`).
async fn torrents(
    ctx: &TorrentFacadeContext,
    action: TorrentsAction,
    sent: Params,
    scope: CallerScope,
) -> Response {
    let params = &sent;
    if let Err(response) = require(params, torrents_required(action)) {
        return *response;
    }
    match action {
        TorrentsAction::Add => add(ctx, sent, scope).await,
        TorrentsAction::Count => text(StatusCode::OK, found!(ctx.count().await).to_string()),
        TorrentsAction::Info => torrents_info(ctx, params, scope).await,
        TorrentsAction::Properties => properties(ctx, params).await,
        TorrentsAction::Trackers => trackers(ctx, params, scope).await,
        TorrentsAction::Webseeds => web_seeds(ctx, params, scope).await,
        TorrentsAction::Files => files(ctx, params).await,
        TorrentsAction::Export => export(ctx, params, scope).await,
        TorrentsAction::Delete => delete(ctx, params).await,
        // Every torrent at once is one hold, which leaves each torrent's
        // own stop or start standing; named torrents are each stopped.
        TorrentsAction::Stop if names_all(params) => held(
            ctx.inner
                .scheduled_resume
                .pause_class(weaver_server_core::torrents::CLASS)
                .await,
        ),
        TorrentsAction::Start if names_all(params) => held(
            ctx.inner
                .scheduled_resume
                .resume_class(weaver_server_core::torrents::CLASS)
                .await,
        ),
        TorrentsAction::Stop => act_each(ctx, params, |_| QueueAction::Pause).await,
        TorrentsAction::Start => act_each(ctx, params, |_| QueueAction::Resume).await,
        TorrentsAction::SetForceStart => {
            let forced = params.flag("value").unwrap_or(false);
            set_each(ctx, params, |_| TorrentSetting::Forced(forced)).await
        }
        TorrentsAction::FilePrio => file_prio(ctx, params).await,
        TorrentsAction::ToggleSequentialDownload => {
            set_each(ctx, params, |view| {
                TorrentSetting::Sequential(!view.sequential)
            })
            .await
        }
        TorrentsAction::ToggleFirstLastPiecePrio => {
            set_each(ctx, params, |view| {
                TorrentSetting::FirstLastPieceFirst(!view.first_last_piece_first)
            })
            .await
        }
        TorrentsAction::SetCategory => {
            let category = match params.get("category").map(str::trim) {
                Some(name) if !name.is_empty() => FieldUpdate::Set(name.to_owned()),
                _ => FieldUpdate::Clear,
            };
            act_each(ctx, params, |_| {
                QueueAction::Update(JobUpdate {
                    category: category.clone(),
                    ..JobUpdate::default()
                })
            })
            .await
        }
        TorrentsAction::Recheck => recheck(ctx, params).await,
        TorrentsAction::Reannounce => reannounce(ctx, params).await,
        TorrentsAction::Categories => {
            JsonResponse(categories(&*ctx.inner.config.read().await)).into_response()
        }
        TorrentsAction::CreateCategory => create_category(ctx, params, scope).await,
        TorrentsAction::EditCategory => edit_category(ctx, params, scope).await,
        TorrentsAction::RemoveCategories => remove_categories(ctx, params).await,
        TorrentsAction::SetShareLimits => set_share_limits(ctx, params).await,
        TorrentsAction::UploadLimit => rate_limits(ctx, params, |view| view.upload_limit).await,
        TorrentsAction::DownloadLimit => rate_limits(ctx, params, |view| view.download_limit).await,
        TorrentsAction::SetUploadLimit => set_rate_limit(ctx, params, Direction::Upload).await,
        TorrentsAction::SetDownloadLimit => set_rate_limit(ctx, params, Direction::Download).await,
        // qBittorrent `increasePrioAction` and the others: up is toward the
        // front of the download queue.
        TorrentsAction::IncreasePrio => {
            move_in_queue(ctx, params, QueueMoveTarget::Offset(-1)).await
        }
        TorrentsAction::DecreasePrio => {
            move_in_queue(ctx, params, QueueMoveTarget::Offset(1)).await
        }
        TorrentsAction::TopPrio => move_in_queue(ctx, params, QueueMoveTarget::Top).await,
        TorrentsAction::BottomPrio => move_in_queue(ctx, params, QueueMoveTarget::Bottom).await,
        TorrentsAction::SetLocation => set_location(ctx, params, "hashes", "location", scope).await,
        TorrentsAction::SetSavePath => set_location(ctx, params, "id", "path", scope).await,
        // A torrent is written where it is saved: no download path is
        // all a client can ask.
        TorrentsAction::SetDownloadPath if params.get("path").unwrap_or_default().is_empty() => {
            ok()
        }
        TorrentsAction::SetDownloadPath => unavailable(Feature::DownloadPath),
        TorrentsAction::SetAutoManagement if params.flag("enable") == Some(true) => {
            unavailable(Feature::AutoManagement)
        }
        TorrentsAction::SetSuperSeeding => {
            let on = params.flag("value").unwrap_or(false);
            set_each(ctx, params, |_| TorrentSetting::SuperSeeding(on)).await
        }
        TorrentsAction::SetAutoManagement => ok(),
        TorrentsAction::AddTrackers => ctx.api().without_result(add_trackers(ctx, params).await),
        TorrentsAction::EditTracker => ctx.api().edited_tracker(edit_tracker(ctx, params).await),
        TorrentsAction::RemoveTrackers => {
            ctx.api().without_result(remove_trackers(ctx, params).await)
        }
        TorrentsAction::AddTags => tag_torrents(ctx, TagChange::Add, params).await,
        TorrentsAction::SetTags => tag_torrents(ctx, TagChange::Set, params).await,
        TorrentsAction::RemoveTags => tag_torrents(ctx, TagChange::Remove, params).await,

        TorrentsAction::CreateTags => make_tags(ctx, TagListChange::Create, params).await,
        TorrentsAction::DeleteTags => make_tags(ctx, TagListChange::Delete, params).await,

        TorrentsAction::Tags => match made_tags(ctx).await {
            Ok(tags) => JsonResponse(json!(tags)).into_response(),
            Err(error) => internal(error),
        },
        TorrentsAction::AddWebSeeds => ctx
            .api()
            .without_result(edit_web_seeds(ctx, params, true).await),
        TorrentsAction::EditWebSeed => ctx.api().without_result(edit_web_seed(ctx, params).await),
        TorrentsAction::RemoveWebSeeds => ctx
            .api()
            .without_result(edit_web_seeds(ctx, params, false).await),
        TorrentsAction::AddPeers => add_peers(ctx, params).await,
        TorrentsAction::PieceHashes
        | TorrentsAction::PieceStates
        | TorrentsAction::PieceAvailability => unavailable(Feature::PieceDetail),
        TorrentsAction::Rename => rename(ctx, params).await,
        TorrentsAction::RenameFile => rename_file(ctx, params).await,
        TorrentsAction::RenameFolder => rename_folder(ctx, params, scope).await,
        TorrentsAction::SetComment => unavailable(Feature::Comment),
        TorrentsAction::SslParameters | TorrentsAction::SetSslParameters => {
            unavailable(Feature::Ssl)
        }
        TorrentsAction::FetchMetadata
        | TorrentsAction::ParseMetadata
        | TorrentsAction::SaveMetadata => unavailable(Feature::MetadataFirst),
        TorrentsAction::DownloadFile => unavailable(Feature::OneFile),
    }
}

// The `transfer` group (qBittorrent `TransferController`). Weaver has one
// set of global limits: the alternative limits are 0, none, and stay off.
async fn transfer_action(
    ctx: &TorrentFacadeContext,
    action: TransferAction,
    params: &Params,
) -> Response {
    let required: &[&str] = match action {
        TransferAction::SetUploadLimit | TransferAction::SetDownloadLimit => &["limit"],
        TransferAction::SetSpeedLimits => &["up_limit", "dl_limit", "alt_up_limit", "alt_dl_limit"],
        TransferAction::SetSpeedLimitsMode => &["mode"],
        TransferAction::BanPeers => &["peers"],
        TransferAction::Info
        | TransferAction::UploadLimit
        | TransferAction::DownloadLimit
        | TransferAction::GetSpeedLimits
        | TransferAction::SpeedLimitsMode
        | TransferAction::ToggleSpeedLimitsMode
        | TransferAction::PauseSession
        | TransferAction::ResumeSession => &[],
    };
    if let Err(response) = require(params, required) {
        return *response;
    }
    let bandwidth = ctx.inner.config.read().await.bandwidth;
    // A global limit as qBittorrent reads one: 0 is none.
    let reading = |bps: Option<u64>| bps.unwrap_or(0);
    // A limit as qBittorrent takes one: 0 or less is none.
    let taken = |name: &str| {
        let limit = params
            .get(name)
            .unwrap_or_default()
            .trim()
            .parse::<i64>()
            .unwrap_or(0);
        u64::try_from(limit).ok().filter(|limit| *limit > 0)
    };
    match action {
        TransferAction::Info => {
            let sums = match ctx.sums() {
                Ok(sums) => sums,
                Err(why) => return not_ready(why),
            };
            JsonResponse(transfer(
                &sums,
                &ctx.published_sessions().sessions,
                ctx.torrent_download_limit(),
                bandwidth.upload_bps,
            ))
            .into_response()
        }
        TransferAction::UploadLimit => {
            text(StatusCode::OK, reading(bandwidth.upload_bps).to_string())
        }
        TransferAction::DownloadLimit => {
            text(StatusCode::OK, reading(bandwidth.download_bps).to_string())
        }
        TransferAction::SetUploadLimit => save_rates(ctx, None, Some(taken("limit"))).await,
        TransferAction::SetDownloadLimit => save_rates(ctx, Some(taken("limit")), None).await,
        TransferAction::GetSpeedLimits => JsonResponse(json!({
            "up_limit": reading(bandwidth.upload_bps),
            "dl_limit": reading(bandwidth.download_bps),
            "alt_up_limit": 0,
            "alt_dl_limit": 0,
        }))
        .into_response(),
        TransferAction::SetSpeedLimits
            if taken("alt_up_limit").is_some() || taken("alt_dl_limit").is_some() =>
        {
            unavailable(Feature::AltLimits)
        }
        TransferAction::SetSpeedLimits => ctx.api().without_result(
            save_rates(ctx, Some(taken("dl_limit")), Some(taken("up_limit"))).await,
        ),
        TransferAction::SpeedLimitsMode => text(StatusCode::OK, "0"),
        TransferAction::SetSpeedLimitsMode => {
            match params.get("mode").unwrap_or_default().trim().parse::<i64>() {
                Ok(0) => ok(),
                Ok(_) => unavailable(Feature::AltLimits),
                Err(_) => Answer::ModeInvalid.response(),
            }
        }
        TransferAction::ToggleSpeedLimitsMode => unavailable(Feature::AltLimits),
        TransferAction::BanPeers => ban_peers(ctx, params).await,
        TransferAction::PauseSession => ctx.api().without_result(held(
            ctx.inner
                .scheduled_resume
                .pause_class(weaver_server_core::torrents::CLASS)
                .await,
        )),
        TransferAction::ResumeSession => ctx.api().without_result(held(
            ctx.inner
                .scheduled_resume
                .resume_class(weaver_server_core::torrents::CLASS)
                .await,
        )),
    }
}

/// A torrent's state as the client names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientState {
    StoppedDownload,
    StoppedUpload,
    QueuedDownload,
    QueuedUpload,
    FetchingMetadata,
    CheckingResumeData,
    CheckingDownload,
    CheckingUpload,
    ForcedDownload,
    Downloading,
    StalledDownload,
    StalledUpload,
    ForcedUpload,
    Uploading,
    Moving,
    MissingFiles,
    Error,
}

impl ClientState {
    fn wire(self) -> &'static str {
        match self {
            Self::StoppedDownload => "stoppedDL",
            Self::StoppedUpload => "stoppedUP",
            Self::QueuedDownload => "queuedDL",
            Self::QueuedUpload => "queuedUP",
            Self::FetchingMetadata => "metaDL",
            // qBittorrent serialize_torrent.cpp:80-81.
            Self::CheckingResumeData => "checkingResumeData",
            Self::CheckingDownload => "checkingDL",
            Self::CheckingUpload => "checkingUP",
            Self::ForcedDownload => "forcedDL",
            Self::Downloading => "downloading",
            Self::StalledDownload => "stalledDL",
            Self::StalledUpload => "stalledUP",
            Self::ForcedUpload => "forcedUP",
            Self::Uploading => "uploading",
            Self::Moving => "moving",
            // qBittorrent serialize_torrent.cpp:50.
            Self::MissingFiles => "missingFiles",
            Self::Error => "error",
        }
    }
}

/// The state string a torrent's row carries.
fn state(view: &TorrentView) -> &'static str {
    client_state(view).wire()
}

/// The client state a torrent's weaver state reads as.
fn client_state(view: &TorrentView) -> ClientState {
    let complete = view.completed_at_ms.is_some();
    let side = |download, upload| if complete { upload } else { download };
    let stopped = || side(ClientState::StoppedDownload, ClientState::StoppedUpload);
    let queued = || side(ClientState::QueuedDownload, ClientState::QueuedUpload);
    // qBittorrent stops a torrent only when the user stops it or its share
    // limit is met (an Arr removes a `stoppedUP` seed past its limit). Any
    // hold of Weaver's own, the schedule's, a speed test's, a wind-down's
    // or torrents being off, reads as queued.
    match view.state {
        TorrentState::Queued if view.paused_by == Some(HoldOrigin::Manual) => stopped(),
        TorrentState::Queued => queued(),
        TorrentState::FetchingMetadata => ClientState::FetchingMetadata,
        TorrentState::CheckingResumeData => ClientState::CheckingResumeData,
        TorrentState::CheckingFiles => {
            side(ClientState::CheckingDownload, ClientState::CheckingUpload)
        }
        TorrentState::Downloading if view.forced => ClientState::ForcedDownload,
        TorrentState::Downloading => ClientState::Downloading,
        TorrentState::Stalled | TorrentState::NeedsCertificate => {
            side(ClientState::StalledDownload, ClientState::StalledUpload)
        }
        TorrentState::Seeding if view.forced => ClientState::ForcedUpload,
        TorrentState::Seeding if view.upload_bps > 0 => ClientState::Uploading,
        TorrentState::Seeding => ClientState::StalledUpload,
        TorrentState::Paused => stopped(),
        TorrentState::Moving => ClientState::Moving,
        TorrentState::FilesMissing => ClientState::MissingFiles,
        // A stop for a fault is a failure. A stop for neither a fault nor a
        // met goal is Weaver's own hold.
        TorrentState::Stopped => match view.stop_cause {
            Some(
                StopCause::CopyFailed
                | StopCause::RestoreHeld
                | StopCause::Error
                | StopCause::Linked
                | StopCause::FolderChanged,
            ) => ClientState::Error,
            Some(StopCause::GoalMet) => stopped(),
            Some(StopCause::Asked | StopCause::TorrentsOff | StopCause::WoundDown) | None => {
                queued()
            }
        },
    }
}

// A category's folder, from the category in hand, with no search of the
// others for its name.
fn category_dir(config: &Config, category: &CategoryConfig) -> Location {
    let complete = Location::from_text(&config.complete_dir());
    completion_parent(
        &complete,
        std::slice::from_ref(category),
        Some(&category.name),
    )
    .unwrap_or(complete)
}

fn secs(ms: i64) -> i64 {
    ms.div_euclid(1000)
}

// Seconds to go (qBittorrent `TorrentImpl::eta`, torrentimpl.cpp:1403-1456):
// none for a stopped torrent; while downloading, the wanted bytes left at
// the download speed; once complete, the time to its seeding goal, the
// soonest goal under `MatchAny` and the last under `MatchAll`, each goal
// counted as Weaver meets it. Unknown is `ETA_UNKNOWN` (`MAX_ETA`).
fn eta(view: &TorrentView, clock: ClockFields, now: i64) -> u64 {
    let stopped = view.paused_by.is_some()
        || matches!(view.state, TorrentState::Paused | TorrentState::Stopped);
    if stopped {
        return ETA_UNKNOWN;
    }
    if view.completed_at_ms.is_none() {
        let left = view.wanted_bytes.saturating_sub(view.wanted_have_bytes);
        return left.checked_div(view.download_bps).unwrap_or(ETA_UNKNOWN);
    }
    let policy = &view.seeding_policy;
    let mut etas = Vec::with_capacity(3);
    if let Some(goal) = policy.ratio_goal {
        let over = status::ratio_base(view.downloaded_bytes, view.have_bytes);
        let to_upload = over as f64 * goal - view.uploaded_bytes as f64;
        etas.push(if to_upload <= 0.0 {
            0
        } else if view.upload_bps > 0 {
            (to_upload / view.upload_bps as f64) as u64
        } else {
            ETA_UNKNOWN
        });
    }
    if let Some(minutes) = policy.seed_time_goal_minutes {
        etas.push((u64::from(minutes) * 60).saturating_sub(seeding_time(view, clock)));
    }
    if let Some(minutes) = policy.inactive_goal_minutes {
        // Weaver counts no idle time for a torrent that never moved data.
        etas.push(view.last_activity_ms.map_or(ETA_UNKNOWN, |at| {
            let idle = u64::try_from(now - secs(at)).unwrap_or(0);
            (u64::from(minutes) * 60).saturating_sub(idle)
        }));
    }
    let eta = match policy.mode {
        SeedingGoalMode::Any => etas.into_iter().min(),
        SeedingGoalMode::All => etas.into_iter().max(),
    };
    eta.unwrap_or(ETA_UNKNOWN).min(ETA_UNKNOWN)
}

// The torrent's share limits: its own goal, `-1` where it has none of its
// own; where it inherits, `-2` only while the global settings alone decide,
// so `-2` and the global preference are always the limit in force, else
// the limit a tracker rule or category puts in force (`-1` for none). Then
// the limits in force, `-1` for no goal. Mode and action read `Default`
// while the torrent inherits them.
fn share_limits(view: &TorrentView) -> [(&'static str, Value); 8] {
    let policy = &view.seeding_policy;
    let levels = &view.seeding_levels;
    let own = view.seeding_override.unwrap_or_default();
    let minutes = |value: Option<u32>| json!(value.map_or(-1, i64::from));
    let ratio = |value: Option<f64>| value.map_or(json!(-1), |ratio| json!(ratio));
    let limit = |leaf: Leaf<Value>, level: Level, in_force: Value| match leaf {
        Leaf::Inherit if level == Level::Global => json!(-2),
        Leaf::Inherit => in_force,
        Leaf::Off => json!(-1),
        Leaf::Set(value) => value,
    };
    [
        (
            "ratio_limit",
            limit(
                own.ratio_goal.map(|value| ratio(Some(value))),
                levels.ratio_goal,
                ratio(policy.ratio_goal),
            ),
        ),
        (
            "seeding_time_limit",
            limit(
                own.seed_time_goal_minutes.map(|value| minutes(Some(value))),
                levels.seed_time_goal_minutes,
                minutes(policy.seed_time_goal_minutes),
            ),
        ),
        (
            "inactive_seeding_time_limit",
            limit(
                own.inactive_goal_minutes.map(|value| minutes(Some(value))),
                levels.inactive_goal_minutes,
                minutes(policy.inactive_goal_minutes),
            ),
        ),
        (
            "share_limits_mode",
            json!(own.mode.set().map_or("Default", limits_mode_name)),
        ),
        (
            "share_limit_action",
            json!(own.action.set().map_or("Default", limit_action_name)),
        ),
        ("max_ratio", ratio(policy.ratio_goal)),
        ("max_seeding_time", minutes(policy.seed_time_goal_minutes)),
        (
            "max_inactive_seeding_time",
            minutes(policy.inactive_goal_minutes),
        ),
    ]
}

// qBittorrent's `ShareLimitsMode` and `ShareLimitAction` names
// (`Utils::String::fromEnum`).
fn limits_mode_name(mode: SeedingGoalMode) -> &'static str {
    match mode {
        SeedingGoalMode::Any => "MatchAny",
        SeedingGoalMode::All => "MatchAll",
    }
}

fn limit_action_name(action: SeedingAction) -> &'static str {
    match action {
        SeedingAction::Stop => "Stop",
        SeedingAction::Remove => "Remove",
        SeedingAction::RemoveWithData => "RemoveWithContent",
        SeedingAction::SuperSeed => "EnableSuperSeeding",
    }
}

// The views of the rows `pick` keeps, in the rows' order.
fn kept_views(rows: &[Arc<TorrentRow>], pick: &RowPick<'_>) -> Vec<TorrentView> {
    rows.iter()
        .filter(|row| pick.keeps(&row.view))
        .map(|row| row.view.clone())
        .collect()
}

// A time the torrent may not have, in seconds since the epoch, -1 without
// one (qBittorrent `Utils::DateTime::toSecsSinceEpoch`).
fn when(ms: Option<i64>) -> i64 {
    ms.map_or(-1, secs)
}

// qBittorrent's `progress`: while the torrent is checked, how far the check
// has read; otherwise the wanted bytes in hand (qBittorrent
// `TorrentImpl::progress`, torrentimpl.cpp:927-947, with `isChecking` at
// :1181-1185; served in torrents/info, serialize_torrent.cpp:130, and in
// torrents/properties, torrentscontroller.cpp:873). One departure: a
// torrent that wants no file reads as the view has it, 1, all it wants in
// hand, where qBittorrent sends 0 (torrentimpl.cpp:932-933).
fn progress(view: &TorrentView) -> f64 {
    view.check_progress.unwrap_or(view.progress).clamp(0.0, 1.0)
}

// The bytes of the files it fetches, and of those the bytes it lacks
// (qBittorrent `wantedSize`, `remainingSize`).
fn wanted_and_left(view: &TorrentView, totals: FileTotals) -> (u64, u64) {
    if !totals.any {
        return (
            view.total_bytes,
            view.total_bytes.saturating_sub(view.have_bytes),
        );
    }
    (totals.selected_bytes, totals.selected_left_bytes)
}

// The ratio per month active (qBittorrent `TorrentImpl::popularity`).
fn popularity(view: &TorrentView, clock: ClockFields) -> f64 {
    const MONTH_SECS: f64 = 2_629_746.0;
    let months = clock.active_seconds as f64 / MONTH_SECS;
    if months > 0.0 {
        view.ratio / months
    } else {
        0.0
    }
}

// Seconds seeding, as its seed-time goal counts them: every second seeded,
// or those of the current unbroken run. qBittorrent sends libtorrent's
// `finished_duration`, the time spent complete and not paused
// (serialize_torrent.cpp:181, torrentimpl.cpp:1030-1033).
fn seeding_time(view: &TorrentView, clock: ClockFields) -> u64 {
    match view.seeding_policy.seed_time_counting {
        SeedTimeCounting::Cumulative => clock.seeding_seconds,
        SeedTimeCounting::Consecutive => clock.consecutive_seeding_seconds,
    }
}

// A view's clock fields as it was read, run on to no later time: what a
// view built for the request gives.
fn own_clock(view: &TorrentView) -> ClockFields {
    ClockFields {
        active_seconds: view.active_seconds,
        seeding_seconds: view.seeding_seconds,
        consecutive_seeding_seconds: view.consecutive_seeding_seconds,
        reannounce_seconds: view.reannounce_seconds,
    }
}

// When it last sent or received payload, in seconds since the epoch, else
// when it was added (qBittorrent serialize_torrent.cpp:102-108).
fn last_activity(view: &TorrentView) -> i64 {
    secs(view.last_activity_ms.unwrap_or(view.added_at_ms))
}

// The folder holding a torrent of many files, empty for one file
// (qBittorrent `TorrentImpl::rootPath`).
fn root_path(content: &str, totals: FileTotals) -> &str {
    if totals.one_file { "" } else { content }
}

// A torrent as `torrents/info` lists it (qBittorrent `serialize`).
#[cfg(test)]
fn info(view: &TorrentView, scope: CallerScope) -> Value {
    info_row(view, FileTotals::of(view), scope, now_secs())
}

// `info` of a view read without its files, from their totals, its clock
// fields read at `now`, in seconds.
fn info_row(view: &TorrentView, totals: FileTotals, scope: CallerScope, now: i64) -> Value {
    Value::Object(
        steady_row(view, totals, &TrackerSummary::of(view), scope)
            .into_iter()
            .chain(clock_fields(view, now))
            .map(|(name, value)| (name.to_owned(), value))
            .collect(),
    )
}

// The fields of a torrent's row that move with the clock alone, read from
// the view's fields that do (`ViewParts`): the time active and seeding, when
// it last moved data, the countdowns, the ratio per month active, and when
// it was last seen complete.
fn clock_fields(view: &TorrentView, now: i64) -> [(&'static str, Value); CLOCK_KEYS] {
    clock_fields_at(view, own_clock(view), now)
}

// `clock_fields` with the time active and seeding and the countdown to the
// next announce as `clock` gives them: a published row's run on to the
// time it is read (`TorrentView::clock_at`).
fn clock_fields_at(
    view: &TorrentView,
    clock: ClockFields,
    now: i64,
) -> [(&'static str, Value); CLOCK_KEYS] {
    [
        ("eta", json!(eta(view, clock, now))),
        ("popularity", json!(popularity(view, clock))),
        ("seen_complete", json!(when(view.last_seen_complete_ms))),
        ("time_active", json!(clock.active_seconds)),
        ("seeding_time", json!(seeding_time(view, clock))),
        ("last_activity", json!(last_activity(view))),
        ("reannounce", json!(clock.reannounce_seconds.unwrap_or(0))),
    ]
}

// Every other field of a torrent's row, which moves only when the view does.
#[cfg(test)]
fn steady_fields(view: &TorrentView, scope: CallerScope) -> Vec<(&'static str, Value)> {
    steady_row(view, FileTotals::of(view), &TrackerSummary::of(view), scope)
}

// `steady_fields` of a view read without its files or trackers, from their
// totals and what its trackers come to.
fn steady_row(
    view: &TorrentView,
    totals: FileTotals,
    trackers: &TrackerSummary,
    scope: CallerScope,
) -> Vec<(&'static str, Value)> {
    let (save_path, content_path) = view.paths_as(totals.one_file);
    let (wanted, left) = wanted_and_left(view, totals);
    let has_metadata = view.pieces.is_some();
    let mut fields = Vec::from([
        ("hash", json!(view.infohash.to_ascii_lowercase())),
        (
            "infohash_v1",
            json!(view.infohash_v1.clone().unwrap_or_default()),
        ),
        (
            "infohash_v2",
            json!(view.infohash_v2.clone().unwrap_or_default()),
        ),
        ("name", json!(view.name)),
        ("has_metadata", json!(has_metadata)),
        (
            "created_by",
            json!(view.created_by.clone().unwrap_or_default()),
        ),
        ("creation_date", json!(when(view.created_at_ms))),
        (
            "private",
            if has_metadata {
                json!(view.private)
            } else {
                Value::Null
            },
        ),
        ("total_size", json!(view.total_bytes)),
        (
            "pieces_num",
            json!(view.pieces.map_or(-1, |pieces| i64::from(pieces.count))),
        ),
        (
            "piece_size",
            json!(view.pieces.map_or(-1, |pieces| pieces.size as i64)),
        ),
        ("magnet_uri", json!(view.magnet)),
        ("size", json!(wanted)),
        ("progress", json!(progress(view))),
        ("total_wasted", json!(view.wasted_bytes)),
        (
            "pieces_have",
            json!(view.pieces.map_or(0, |pieces| pieces.have)),
        ),
        ("dlspeed", json!(view.download_bps)),
        ("upspeed", json!(view.upload_bps)),
        // Its place in the download queue from 1, and 0 for a seed, which
        // has none (qBittorrent `serialize_torrent.cpp`, `adjustQueuePosition`).
        ("priority", json!(view.queue_position.unwrap_or(0))),
        ("num_seeds", json!(view.seeds)),
        (
            "num_complete",
            json!(view.swarm_seeds.unwrap_or(view.seeds)),
        ),
        ("num_leechs", json!(view.leechers)),
        (
            "num_incomplete",
            json!(view.swarm_leechers.unwrap_or(view.leechers)),
        ),
        ("state", json!(state(view))),
        ("seq_dl", json!(view.sequential)),
        ("f_l_piece_prio", json!(view.first_last_piece_first)),
        (
            "category",
            json!(
                reported_category(
                    view.category.as_deref().map(Cow::Borrowed),
                    view.cross_seed.as_ref()
                )
                .unwrap_or_default()
            ),
        ),
        // qBittorrent `serialize_torrent.cpp` joins them with ", ".
        ("tags", json!(view.tags.join(", "))),
        ("super_seeding", json!(view.super_seeding)),
        ("force_start", json!(view.forced)),
        ("save_path", json!(save_path)),
        ("download_path", json!("")),
        ("content_path", json!(content_path)),
        ("root_path", json!(root_path(&content_path, totals))),
        ("added_on", json!(secs(view.added_at_ms))),
        ("completion_on", json!(when(view.completed_at_ms))),
        (
            "tracker",
            json!(current_tracker(trackers.current.as_ref(), scope)),
        ),
        ("trackers_count", json!(trackers.count)),
        // All time, and this run alone, which a pause resets (qBittorrent
        // `serialize_torrent.cpp`: `all_time_download` and
        // `total_payload_download`).
        ("downloaded", json!(view.downloaded_bytes)),
        ("uploaded", json!(view.uploaded_bytes)),
        ("downloaded_session", json!(view.run_downloaded_bytes)),
        ("uploaded_session", json!(view.run_uploaded_bytes)),
        ("amount_left", json!(left)),
        ("completed", json!(view.have_bytes)),
        ("connections_count", json!(view.peers)),
        ("connections_limit", json!(view.max_peers)),
        ("ratio", json!(view.ratio)),
        ("auto_tmm", json!(false)),
        // Weaver does not count the copies the swarm holds.
        ("availability", json!(-1)),
        ("comment", json!(view.comment.clone().unwrap_or_default())),
    ]);
    // The limits as the client keeps them, 0 for none; a closed one has no
    // reading.
    for (name, bps) in [
        ("dl_limit", view.download_limit),
        ("up_limit", view.upload_limit),
    ] {
        if let Some(limit) = client_limit(bps, 0) {
            fields.push((name, limit));
        }
    }
    fields.extend(share_limits(view));
    fields
}

// What `sync/maindata` adds to a torrent's row: whether a tracker answered
// with a warning, failed, or could not be reached (qBittorrent
// `addAnnounceStats`).
fn announce_stats(trackers: &TrackerSummary) -> [(&'static str, Value); 3] {
    [
        ("has_tracker_warning", json!(trackers.warning)),
        ("has_tracker_error", json!(trackers.error)),
        ("has_other_announce_error", json!(trackers.other_error)),
    ]
}

/// A `torrents/info` status filter of the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatusFilter {
    Downloading,
    Seeding,
    Completed,
    Stopped,
    Running,
    Active,
    Inactive,
    Stalled,
    StalledUploading,
    StalledDownloading,
    Checking,
    Moving,
    Errored,
}

impl StatusFilter {
    /// The filter of this name; none, which passes every torrent, for `all`
    /// and any name the client does not define.
    fn named(name: &str) -> Option<Self> {
        Some(match name {
            "downloading" => Self::Downloading,
            "seeding" => Self::Seeding,
            "completed" => Self::Completed,
            "stopped" => Self::Stopped,
            "running" => Self::Running,
            "active" => Self::Active,
            "inactive" => Self::Inactive,
            "stalled" => Self::Stalled,
            "stalled_uploading" => Self::StalledUploading,
            "stalled_downloading" => Self::StalledDownloading,
            "checking" => Self::Checking,
            "moving" => Self::Moving,
            "errored" => Self::Errored,
            _ => return None,
        })
    }
}

// Whether a torrent passes a `torrents/info` status filter (qBittorrent
// `TorrentFilter::matchStatus`); no filter passes them all.
fn wanted(view: &TorrentView, filter: Option<StatusFilter>) -> bool {
    use ClientState as S;
    let Some(filter) = filter else {
        return true;
    };
    let state = client_state(view);
    let active = view.download_bps > 0 || view.upload_bps > 0;
    let stopped = matches!(state, S::StoppedDownload | S::StoppedUpload);
    match filter {
        StatusFilter::Downloading => matches!(
            state,
            S::Downloading
                | S::FetchingMetadata
                | S::StalledDownload
                | S::CheckingDownload
                | S::StoppedDownload
                | S::QueuedDownload
                | S::ForcedDownload
        ),
        StatusFilter::Seeding => matches!(
            state,
            S::Uploading | S::StalledUpload | S::CheckingUpload | S::QueuedUpload | S::ForcedUpload
        ),
        StatusFilter::Completed => matches!(
            state,
            S::Uploading
                | S::StalledUpload
                | S::CheckingUpload
                | S::StoppedUpload
                | S::QueuedUpload
                | S::ForcedUpload
        ),
        StatusFilter::Stopped => stopped,
        StatusFilter::Running => !stopped,
        StatusFilter::Active => active,
        StatusFilter::Inactive => !active,
        StatusFilter::Stalled => matches!(state, S::StalledDownload | S::StalledUpload),
        StatusFilter::StalledUploading => state == S::StalledUpload,
        StatusFilter::StalledDownloading => state == S::StalledDownload,
        StatusFilter::Checking => matches!(
            state,
            S::CheckingDownload | S::CheckingUpload | S::CheckingResumeData
        ),
        StatusFilter::Moving => state == S::Moving,
        StatusFilter::Errored => matches!(state, S::Error | S::MissingFiles),
    }
}

// qBittorrent's order of two values of a column: by number, text or flag,
// and none between values of different kinds.
fn less(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(left), Value::Number(right)) => left.as_f64() < right.as_f64(),
        (Value::String(left), Value::String(right)) => left < right,
        (Value::Bool(left), Value::Bool(right)) => left < right,
        _ => false,
    }
}

// qBittorrent `infoAction` (torrentscontroller.cpp:666-760): the torrents
// the filters pass, sorted by a column and paged when asked. Read from the
// rows the service publishes, with no torrent's view built: a row's files
// and trackers are read only for the page that lists them. Until the rows
// are every torrent's, the table and the torrents answer as they did
// before there were rows (`info_list`).
async fn torrents_info(
    ctx: &TorrentFacadeContext,
    params: &Params,
    scope: CallerScope,
) -> Response {
    let hashes = info_hashes(params);
    let ask = InfoAsk::of(params);
    let pick = info_pick(params, &hashes);
    // The page is taken first when nothing but the table's fields picks
    // the rows and they keep the order they were added in; otherwise every
    // row the pick keeps is read, to filter or sort it in full.
    let (window, page_ask) = if ask.windowed() {
        (info_window(ask.limit, ask.offset), ask.whole())
    } else {
        (Window::Every, ask)
    };
    let (Some(torrents), Some(rows)) = (&ctx.inner.torrents, ctx.published(pick, window)) else {
        // A row's files are read only when the answer lists them.
        let window = if ask.paged_first() {
            info_window(ask.limit, ask.offset)
        } else {
            Window::Every
        };
        let rows = found!(ctx.rows(pick, window, ask.with_files).await);
        return info_list(rows, &ask, scope, ctx.api(), now_secs());
    };
    let mut page = match info_rows(&rows, &pick.of_rows(), &page_ask, scope, torrents.now_ms()) {
        Ok(page) => page,
        Err(response) => return *response,
    };
    if ask.with_files || ask.with_trackers {
        let ids: Vec<JobId> = page.iter().map(|(row, _)| row.view.job_id).collect();
        let mut parts = torrents
            .row_parts(&ids, ask.with_files, ask.with_trackers)
            .await;
        for (row, fields) in &mut page {
            // A torrent removed since the rows were read has none.
            let parts = parts.remove(&row.view.job_id).unwrap_or_default();
            with_parts(fields, &row.view, parts, &ask, scope, ctx.api());
        }
    }
    info_answer(page)
}

// The hashes a `torrents/info` request names, blank ones left out.
fn info_hashes(params: &Params) -> Vec<&str> {
    params
        .get("hashes")
        .unwrap_or_default()
        .split('|')
        .map(str::trim)
        .filter(|hash| !hash.is_empty())
        .collect()
}

// The torrents a `torrents/info` request keeps by their hashes, category
// and privacy.
fn info_pick<'a>(params: &'a Params, hashes: &'a [&'a str]) -> Pick<'a> {
    Pick {
        hashes: (!hashes.is_empty()).then_some(hashes),
        category: params.get("category").map(CategoryPick::WithSubcategories),
        private: params.flag_value("private"),
    }
}

// The `torrents/info` answer of a page of rows' fields.
fn info_answer(page: InfoPage<'_>) -> Response {
    let list: Vec<Value> = page
        .into_iter()
        .map(|(_, fields)| Value::Object(fields))
        .collect();
    JsonResponse(list).into_response()
}

// A page of published rows with their `torrents/info` fields.
type InfoPage<'r> = Vec<(&'r TorrentRow, Map)>;

// The `torrents/info` answer from the published rows, each with its fields
// but its files and trackers: the rows `pick` and `ask` keep, in the order
// the torrents were added or `ask` sorts them, of those the page `ask`
// takes. Clock fields are run on to `now_ms` from the reading each row came
// from. A sort reads each row's one column; only the page is written out.
fn info_rows<'r>(
    rows: &'r [Arc<TorrentRow>],
    pick: &RowPick<'_>,
    ask: &InfoAsk<'_>,
    scope: CallerScope,
    now_ms: i64,
) -> Result<InfoPage<'r>, Box<Response>> {
    let kept: Vec<&TorrentRow> = rows
        .iter()
        .map(Arc::as_ref)
        .filter(|row| pick.keeps(&row.view) && ask.passes(&row.view))
        .collect();
    let written = |row: &'r TorrentRow| (row, info_fields(row, scope, now_ms));
    let Some(column) = ask.sort else {
        let page = info_page(ask.limit, ask.offset, kept.len()).unwrap_or(0..kept.len());
        return Ok(kept[page].iter().map(|row| written(row)).collect());
    };
    let mut list = kept;
    // The files and trackers a row lists are columns too: every row's are
    // lists, which order none before another.
    let listed = match column {
        "files" => list
            .first()
            .is_some_and(|row| ask.with_files && row.view.pieces.is_some()),
        "trackers" => ask.with_trackers,
        _ => false,
    };
    if !listed {
        let mut sorted: Vec<(&'r TorrentRow, Option<Value>)> = list
            .into_iter()
            .map(|row| (row, info_field(row, scope, now_ms, column)))
            .collect();
        if sorted.first().is_some_and(|(_, value)| value.is_none()) {
            return Err(Box::new(Answer::SortInvalid.response()));
        }
        sorted.sort_by(|(_, left), (_, right)| {
            info_order(
                left.as_ref().unwrap_or(&Value::Null),
                right.as_ref().unwrap_or(&Value::Null),
                ask.reverse,
            )
        });
        list = sorted.into_iter().map(|(row, _)| row).collect();
    }
    let page = info_page(ask.limit, ask.offset, list.len()).unwrap_or(0..list.len());
    Ok(list[page].iter().map(|row| written(row)).collect())
}

// A published row's `torrents/info` fields, its files and trackers aside,
// its clock fields run on to `now_ms`.
fn info_fields(row: &TorrentRow, scope: CallerScope, now_ms: i64) -> Map {
    info_field_list(row, scope, now_ms)
        .map(|(name, value)| (name.to_owned(), value))
        .collect()
}

// One of `info_fields`, its value as they give it: the last of that name.
fn info_field(row: &TorrentRow, scope: CallerScope, now_ms: i64, column: &str) -> Option<Value> {
    info_field_list(row, scope, now_ms)
        .filter(|(name, _)| *name == column)
        .last()
        .map(|(_, value)| value)
}

// `info_fields` as named values, in order.
fn info_field_list(
    row: &TorrentRow,
    scope: CallerScope,
    now_ms: i64,
) -> impl Iterator<Item = (&'static str, Value)> {
    let view = &row.view;
    steady_row(view, row.totals, &row.trackers, scope)
        .into_iter()
        .chain(clock_fields_at(
            view,
            view.clock_at(now_ms),
            now_ms.div_euclid(1000),
        ))
}

// A row's files and trackers, as `ask` lists them: a torrent's files only
// once it has its metadata.
fn with_parts(
    fields: &mut Map,
    row: &TorrentView,
    parts: RowParts,
    ask: &InfoAsk<'_>,
    scope: CallerScope,
    api: Api,
) {
    if ask.with_files && row.pieces.is_some() {
        let view = TorrentView {
            files: parts.files,
            file_have: parts.file_have,
            ..row.clone()
        };
        fields.insert(
            "files".to_owned(),
            json!(file_list(&view, 0..view.files.len())),
        );
    }
    if ask.with_trackers {
        fields.insert(
            "trackers".to_owned(),
            json!(
                parts
                    .trackers
                    .iter()
                    .map(|tracker| tracker_json(tracker, scope, api))
                    .collect::<Vec<_>>()
            ),
        );
    }
}

// The order of two rows' values of a sorted column, reversed when asked.
fn info_order(left: &Value, right: &Value, reverse: bool) -> std::cmp::Ordering {
    let (left, right) = if reverse {
        (right, left)
    } else {
        (left, right)
    };
    if less(left, right) {
        std::cmp::Ordering::Less
    } else if less(right, left) {
        std::cmp::Ordering::Greater
    } else {
        std::cmp::Ordering::Equal
    }
}

// What a `torrents/info` request asks for beyond the torrents' records.
#[derive(Clone, Copy)]
struct InfoAsk<'a> {
    filter: Option<StatusFilter>,
    // A tag the torrent carries; the empty tag passes the untagged ones
    // (qBittorrent `TorrentFilter::matchTag`).
    tag: Option<&'a str>,
    with_files: bool,
    with_trackers: bool,
    limit: i64,
    offset: i64,
    sort: Option<&'a str>,
    reverse: bool,
}

impl<'a> InfoAsk<'a> {
    fn of(params: &'a Params) -> Self {
        let number = |name: &str| {
            params
                .get(name)
                .and_then(|value| value.trim().parse::<i64>().ok())
                .unwrap_or(0)
        };
        Self {
            filter: params.get("filter").and_then(StatusFilter::named),
            tag: params.get("tag").map(str::trim),
            with_files: params.flag("includeFiles").unwrap_or(false),
            with_trackers: params.flag("includeTrackers").unwrap_or(false),
            limit: number("limit"),
            offset: number("offset"),
            sort: params.get("sort").filter(|column| !column.is_empty()),
            reverse: params.flag("reverse").unwrap_or(false),
        }
    }

    // Whether the published rows' page can be taken before any row is
    // read: nothing but the table's fields picks them, and they are listed
    // in the order the torrents were added, unsorted or sorted by when
    // they were added, which a stable sort leaves as it is. A reversed sort
    // by it keeps the order of torrents added in one second, so it reads
    // every row, as does every other sort, a status filter and a tag.
    fn windowed(&self) -> bool {
        self.tag.is_none()
            && self.filter.is_none()
            && match self.sort {
                None => true,
                Some(column) => column == "added_on" && !self.reverse,
            }
    }

    // The ask with its page already taken.
    fn whole(self) -> Self {
        Self {
            limit: 0,
            offset: 0,
            ..self
        }
    }

    // The hashes, the category and privacy are read from the torrents'
    // records. When nothing else filters or sorts, the page is taken there
    // too, and only its views are built.
    fn paged_first(&self) -> bool {
        self.sort.is_none() && self.tag.is_none() && self.filter.is_none()
    }

    // Whether its tag and status filter pass the torrent `view` shows.
    fn passes(&self, view: &TorrentView) -> bool {
        self.tag.is_none_or(|tag| {
            if tag.is_empty() {
                view.tags.is_empty()
            } else {
                view.tags.iter().any(|carried| carried == tag)
            }
        }) && wanted(view, self.filter)
    }
}

// The `torrents/info` answer from the rows the torrents' records kept: the
// page alone when `ask` let the records take it. Each row's view is built
// for the request, its clock fields read at `now`, in seconds.
fn info_list(
    rows: Vec<(TorrentView, FileTotals)>,
    ask: &InfoAsk<'_>,
    scope: CallerScope,
    api: Api,
    now: i64,
) -> Response {
    let InfoAsk {
        filter: _,
        tag: _,
        with_files,
        with_trackers,
        limit,
        offset,
        sort,
        reverse,
    } = *ask;
    let paged_first = ask.paged_first();
    let mut list: Vec<Value> = Vec::new();
    for (view, totals) in rows {
        if !ask.passes(&view) {
            continue;
        }
        let mut row = info_row(&view, totals, scope, now);
        if let Some(row) = row.as_object_mut() {
            if with_files && view.pieces.is_some() {
                row.insert("files", file_list(&view, 0..view.files.len()));
            }
            if with_trackers {
                let trackers = view
                    .trackers
                    .iter()
                    .map(|tracker| tracker_json(tracker, scope, api));
                row.insert("trackers", trackers.collect::<Vec<_>>());
            }
        }
        list.push(row);
    }
    if let Some(column) = sort {
        if list.first().is_some_and(|row| row.get(column).is_none()) {
            return Answer::SortInvalid.response();
        }
        list.sort_by(|left, right| info_order(&left[column], &right[column], reverse));
    }
    if !paged_first && let Some(page) = info_page(limit, offset, list.len()) {
        list = list.drain(page).collect();
    }
    JsonResponse(list).into_response()
}

// The places `info_page` takes, as a window the table can read without a
// count: only an offset from the end needs how many torrents there are.
fn info_window(limit: i64, offset: i64) -> Window {
    if offset < 0 {
        return Window::Counted(Box::new(move |size| {
            info_page(limit, offset, size).unwrap_or(0..size)
        }));
    }
    match (usize::try_from(offset), usize::try_from(limit)) {
        (Ok(0), _) if limit <= 0 => Window::Every,
        (Ok(offset), Ok(first)) if first > 0 => Window::Page { offset, first },
        (Ok(offset), _) => Window::Page {
            offset,
            first: usize::MAX,
        },
        (Err(_), _) => Window::Every,
    }
}

// The rows of `size` a `torrents/info` page of `limit` after `offset`
// keeps; `None` keeps them all. A negative offset counts back from the
// end; a limit of 0 or less is none.
fn info_page(limit: i64, mut offset: i64, size: usize) -> Option<std::ops::Range<usize>> {
    let size = i64::try_from(size).unwrap_or(i64::MAX);
    if offset < 0 {
        offset += size;
    }
    if limit <= 0 && offset <= 0 {
        return None;
    }
    let start = offset.clamp(0, size);
    let end = if limit > 0 {
        start.saturating_add(limit).min(size)
    } else {
        size
    };
    Some(usize::try_from(start).unwrap_or(0)..usize::try_from(end).unwrap_or(0))
}

fn object<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Object(
        fields
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value))
            .collect(),
    )
}

fn not_found() -> Response {
    Answer::NotFound.response()
}

// A ratio as qBittorrent reports one: -1 from its cap up
// (`Torrent::MAX_RATIO`).
fn capped(ratio: f64) -> f64 {
    const MAX_RATIO: f64 = 9999.0;
    if ratio >= MAX_RATIO { -1.0 } else { ratio }
}

// qBittorrent `propertiesAction`.
async fn properties(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let Some(view) = found!(ctx.by_hash(params.get("hash").unwrap_or_default()).await) else {
        return not_found();
    };
    let now = now_secs();
    let (save_path, _) = view.paths();
    let has_metadata = view.pieces.is_some();
    // The average rates over the time spent downloading, the time active
    // less every second complete, and over the time active
    // (torrentscontroller.cpp:819-820).
    let average = |bytes: u64, secs: u64| {
        bytes
            .checked_div(secs)
            .map_or(json!(-1), |rate| json!(rate))
    };
    let fields = object([
        (
            "infohash_v1",
            json!(view.infohash_v1.clone().unwrap_or_default()),
        ),
        (
            "infohash_v2",
            json!(view.infohash_v2.clone().unwrap_or_default()),
        ),
        ("name", json!(view.name)),
        ("hash", json!(view.infohash.to_ascii_lowercase())),
        ("time_elapsed", json!(view.active_seconds)),
        ("seeding_time", json!(seeding_time(&view, own_clock(&view)))),
        ("eta", json!(eta(&view, own_clock(&view), now))),
        ("nb_connections", json!(view.peers)),
        ("nb_connections_limit", json!(view.max_peers)),
        ("total_downloaded", json!(view.downloaded_bytes)),
        ("total_downloaded_session", json!(view.run_downloaded_bytes)),
        ("total_uploaded", json!(view.uploaded_bytes)),
        ("total_uploaded_session", json!(view.run_uploaded_bytes)),
        ("dl_speed", json!(view.download_bps)),
        (
            "dl_speed_avg",
            average(
                view.downloaded_bytes,
                view.active_seconds.saturating_sub(view.seeding_seconds),
            ),
        ),
        ("up_speed", json!(view.upload_bps)),
        (
            "up_speed_avg",
            average(view.uploaded_bytes, view.active_seconds),
        ),
        ("total_wasted", json!(view.wasted_bytes)),
        ("seeds", json!(view.seeds)),
        ("seeds_total", json!(view.swarm_seeds.unwrap_or(view.seeds))),
        ("peers", json!(view.leechers)),
        (
            "peers_total",
            json!(view.swarm_leechers.unwrap_or(view.leechers)),
        ),
        ("share_ratio", json!(capped(view.ratio))),
        (
            "popularity",
            json!(capped(popularity(&view, own_clock(&view)))),
        ),
        // Weaver does not count the copies the swarm holds.
        ("availability", json!(-1)),
        ("reannounce", json!(view.reannounce_seconds.unwrap_or(0))),
        ("total_size", json!(view.total_bytes)),
        (
            "pieces_num",
            json!(view.pieces.map_or(-1, |pieces| i64::from(pieces.count))),
        ),
        (
            "piece_size",
            json!(view.pieces.map_or(-1, |pieces| pieces.size as i64)),
        ),
        (
            "pieces_have",
            json!(view.pieces.map_or(-1, |pieces| i64::from(pieces.have))),
        ),
        (
            "created_by",
            json!(view.created_by.clone().unwrap_or_default()),
        ),
        ("is_private", json!(view.private)),
        (
            "private",
            if has_metadata {
                json!(view.private)
            } else {
                Value::Null
            },
        ),
        ("addition_date", json!(secs(view.added_at_ms))),
        ("last_seen", json!(when(view.last_seen_complete_ms))),
        ("completion_date", json!(when(view.completed_at_ms))),
        ("creation_date", json!(when(view.created_at_ms))),
        ("save_path", json!(save_path)),
        ("download_path", json!("")),
        ("comment", json!(view.comment.clone().unwrap_or_default())),
        ("has_metadata", json!(has_metadata)),
        ("progress", json!(progress(&view))),
    ]);
    // The properties read no limit as -1, where the list reads it as 0.
    let fields = with_limits(
        fields,
        -1,
        [
            ("dl_limit", view.download_limit),
            ("up_limit", view.upload_limit),
        ],
    );
    JsonResponse(fields).into_response()
}

// qBittorrent `filesAction`: the torrent's files, or those `indexes`
// names, `|`-separated.
async fn files(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let Some(view) = found!(ctx.by_hash(params.get("hash").unwrap_or_default()).await) else {
        return not_found();
    };
    if view.pieces.is_none() {
        return JsonResponse(json!([])).into_response();
    }
    // What its unpacking placed beside its files, listed after them.
    let unpacked = match &ctx.inner.torrents {
        Some(torrents) => match torrents.unpacked_files(view.job_id).await {
            Ok(unpacked) => unpacked,
            Err(ActionError::NotFound(_)) => return not_found(),
            Err(ActionError::Unanswered(why)) => return not_answered(why),
            Err(error) => return internal(error),
        },
        None => Vec::new(),
    };
    let listed = view.files.len() + unpacked.len();
    let Some(wanted) = params.get("indexes") else {
        return JsonResponse(listing(&view, &unpacked, 0..listed)).into_response();
    };
    let mut indexes = Vec::new();
    for index in wanted.split('|') {
        match index.trim().parse::<usize>() {
            Ok(index) if index < listed => indexes.push(index),
            Ok(_) => {
                return Refused::IndexOutOfBounds(index).response();
            }
            Err(_) => {
                return Refused::NotAnIndex(index).response();
            }
        }
    }
    JsonResponse(listing(&view, &unpacked, indexes)).into_response()
}

// The files at `indexes` of a listing of the torrent's own files, then
// what its unpacking placed beside them, `unpacked`, numbered on after the
// last of its own. An unpacked file is no file of the torrent's: it has its
// name under the folder the torrent's files are in, its length on disk and
// all of it in hand, and no piece range, level or availability, which only
// the torrent's own files have. A level asked for its index is refused as
// for an index the torrent has no file at (`file_prio`).
fn listing(
    view: &TorrentView,
    unpacked: &[UnpackedFile],
    indexes: impl IntoIterator<Item = usize>,
) -> Vec<Value> {
    let own = view.files.len();
    let root = root_folder(view);
    let indexes: Vec<usize> = indexes.into_iter().collect();
    // Its own files in one pass over them, in the order asked.
    let mut mine = file_list(view, indexes.iter().copied().filter(|index| *index < own))
        .into_iter()
        .map(|mut file| {
            if let Some(file) = file.as_object_mut() {
                file.remove("is_seed");
            }
            file
        });
    let mut list: Vec<Value> = indexes
        .iter()
        .filter_map(|&index| match index.checked_sub(own) {
            None => mine.next(),
            Some(at) => unpacked.get(at).map(|file| {
                json!({
                    "index": index,
                    "name": rooted(root.as_deref(), &file.name),
                    "size": file.length,
                    "progress": 1,
                })
            }),
        })
        .collect();
    if let Some(first) = list.first_mut().and_then(Value::as_object_mut) {
        first.insert("is_seed", view.completed_at_ms.is_some());
    }
    list
}

// The folder of a torrent's own that each of its files is listed under,
// as qBittorrent lists a file by `TorrentImpl::filePath`: libtorrent's
// `file_storage::file_path`, which puts the torrent's folder before each
// file of a torrent of many and nothing before the one file of a torrent
// of one, and which `Path::stripRootFolder` empties for files placed with
// no folder of their own. It is the name the torrent's folder has on disk,
// so a renamed folder lists by its new name. None for a torrent of one
// file, for files placed in a folder they share, and before the torrent
// has a place.
fn root_folder(view: &TorrentView) -> Option<String> {
    if view.is_one_file() || view.files_dir.is_some() {
        return None;
    }
    Location::from_text(view.storage_dir.as_deref()?)
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
}

// `path` under the torrent as the facade lists it: under `root`, its own
// folder, when it has one.
fn rooted(root: Option<&str>, path: &str) -> String {
    match root {
        Some(root) => format!("{root}/{path}"),
        None => path.to_owned(),
    }
}

// The files at `indexes` (qBittorrent `getFiles`), the first saying
// whether the torrent is done, each named as `root_folder` says.
fn file_list(view: &TorrentView, indexes: impl IntoIterator<Item = usize>) -> Vec<Value> {
    let root = root_folder(view);
    // The pieces each file spans, from where it starts in the torrent.
    let piece_size = view.pieces.map_or(1, |pieces| pieces.size.max(1));
    let mut start = 0u64;
    let ranges: Vec<[u64; 2]> = view
        .files
        .iter()
        .map(|file| {
            let first = start / piece_size;
            let last = (start + file.length.max(1) - 1) / piece_size;
            start += file.length;
            [first, last]
        })
        .collect();
    let mut list: Vec<Value> = indexes
        .into_iter()
        .map(|index| {
            let file = &view.files[index];
            json!({
                "index": file.index,
                "name": rooted(root.as_deref(), &file.path),
                "size": file.length,
                "progress": view.file_progress(file),
                "priority": qbt_priority(file.priority),
                "piece_range": ranges[index],
                // Weaver does not count the copies the swarm holds.
                "availability": -1,
            })
        })
        .collect();
    if let Some(first) = list.first_mut().and_then(Value::as_object_mut) {
        first.insert("is_seed", view.completed_at_ms.is_some());
    }
    list
}

// qBittorrent `renameAction`: the name the torrent `hash` names is shown
// by. An empty name is 409 before the torrent is looked for, as there.
async fn rename(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let name = params.get("name").unwrap_or_default();
    if name.trim().is_empty() {
        return Answer::TorrentName.response();
    }
    let Some(view) = found!(ctx.by_hash(params.get("hash").unwrap_or_default()).await) else {
        return not_found();
    };
    let Some(torrents) = &ctx.inner.torrents else {
        return not_found();
    };
    renamed(torrents.rename_torrent(view.job_id, name).await)
}

// A rename's answer as qBittorrent gives one: a refusal is 409 with its
// message, which names paths only under the torrent. A rename that failed
// on disk is 409 too, where qBittorrent's would fail later, in libtorrent's
// alert: Weaver renames on disk before it answers and puts every file back
// when it cannot.
fn renamed(result: Result<(), ActionError>) -> Response {
    match result {
        Ok(()) => ok(),
        Err(ActionError::NotFound(_)) => not_found(),
        Err(ActionError::Forbidden(_)) => forbidden(),
        Err(error @ (ActionError::Rename(_) | ActionError::Invalid(_) | ActionError::Moving)) => {
            text(StatusCode::CONFLICT, error.to_string())
        }
        Err(error) => internal(error),
    }
}

// Whether the last part of `path`, the name a file or folder takes, is one
// (qBittorrent `QFileInfo(newPath).fileName()` and
// `Utils::Fs::isValidFileName`), by the one check of every name given.
fn valid_last_part(path: &str) -> bool {
    valid_name(path.rsplit('/').next().unwrap_or_default()).is_ok()
}

// `path` as the facade lists it, under the torrent's own folder `root`
// when it has one, as a path under that folder: None when it is not under
// it.
fn under_root<'a>(root: Option<&str>, path: &'a str) -> Option<&'a str> {
    match root {
        Some(root) => path.strip_prefix(root)?.strip_prefix('/'),
        None => Some(path),
    }
}

// qBittorrent `renameFileAction`: the file listed at `oldPath` renamed to
// `newPath`, both as `torrents/files` lists them, under the torrent's own
// folder when it has one (`root_folder`). A new path under another folder
// than that one is refused, as Weaver moves the torrent's folder only by
// its own name.
async fn rename_file(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let (old, new) = (
        params.get("oldPath").unwrap_or_default(),
        params.get("newPath").unwrap_or_default(),
    );
    if !valid_last_part(new) {
        return Answer::FileName.response();
    }
    let Some(view) = found!(ctx.by_hash(params.get("hash").unwrap_or_default()).await) else {
        return not_found();
    };
    let Some(torrents) = &ctx.inner.torrents else {
        return not_found();
    };
    let root = root_folder(&view);
    let Some(new_name) = under_root(root.as_deref(), new) else {
        return Refused::NewPath(new).response();
    };
    let file = under_root(root.as_deref(), old)
        .and_then(|old| view.files.iter().find(|file| file.path == old));
    let Some(file) = file else {
        return Refused::NoFile(old).response();
    };
    renamed(
        torrents
            .rename_file(view.job_id, file.index, new_name)
            .await,
    )
}

// qBittorrent `renameFolderAction`: every file under the folder `oldPath`
// moved under `newPath`, both as `torrents/files` lists them. The
// torrent's own folder, named alone, is renamed where it is, as qBittorrent
// renames it by renaming the first part of every file's path; its new name
// is one part, and the caller must be allowed the folder it is in, as for
// `setLocation`.
async fn rename_folder(
    ctx: &TorrentFacadeContext,
    params: &Params,
    scope: CallerScope,
) -> Response {
    let (old, new) = (
        params.get("oldPath").unwrap_or_default(),
        params.get("newPath").unwrap_or_default(),
    );
    if !valid_last_part(new) {
        return Answer::FolderName.response();
    }
    let Some(view) = found!(ctx.by_hash(params.get("hash").unwrap_or_default()).await) else {
        return not_found();
    };
    let Some(torrents) = &ctx.inner.torrents else {
        return not_found();
    };
    let root = root_folder(&view);
    if root.as_deref() == Some(old.trim_end_matches('/')) {
        let name = new.trim_end_matches('/');
        if name.contains('/') {
            return Refused::NewPath(new).response();
        }
        return renamed(
            torrents
                .rename_root_folder_as(scope, view.job_id, name)
                .await,
        );
    }
    let Some(old_name) = under_root(root.as_deref(), old) else {
        return Refused::NoFolder(old).response();
    };
    let Some(new_name) = under_root(root.as_deref(), new) else {
        return Refused::NewPath(new).response();
    };
    renamed(
        torrents
            .rename_folder(view.job_id, old_name, new_name)
            .await,
    )
}

// A file's level as the client numbers it.
fn qbt_priority(priority: FilePriority) -> u8 {
    file_priority_number(priority)
}

// The client's number as a level; the four it defines and nothing else.
fn level_of(priority: &str) -> Option<FilePriority> {
    file_priority_of(priority.trim().parse().ok()?)
}

// Set the level of the files `id` names, `|`-separated, on the torrent
// `hash` names (qBittorrent `TorrentsController::filePrioAction`): a missing
// parameter, a level the client does not define or an id that is no integer
// is 400, an unknown torrent 404, and an id the torrent has no file at,
// negative or past its last, 409.
async fn file_prio(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let (Some(hash), Some(ids), Some(priority)) =
        (params.get("hash"), params.get("id"), params.get("priority"))
    else {
        return Answer::PriorityParams.response();
    };
    let Some(level) = level_of(priority) else {
        return Answer::PriorityInvalid.response();
    };
    let Ok(ids) = ids
        .split('|')
        .map(|id| id.trim().parse::<i64>())
        .collect::<Result<Vec<_>, _>>()
    else {
        return Answer::FileIdNotANumber.response();
    };
    let Some(view) = found!(ctx.by_hash(hash).await) else {
        return not_found();
    };
    let Some(torrents) = &ctx.inner.torrents else {
        return not_found();
    };
    let Ok(priorities) = ids
        .into_iter()
        .map(|id| u32::try_from(id).map(|id| (id, level)))
        .collect::<Result<Vec<_>, _>>()
    else {
        return Answer::FileIdInvalid.response();
    };
    match torrents.set_file_priorities(view.job_id, &priorities).await {
        Ok(()) => ok(),
        Err(ActionError::NotFound(_)) => not_found(),
        Err(error @ ActionError::Invalid(_)) => text(StatusCode::CONFLICT, error.to_string()),
        Err(error) => internal(error),
    }
}

// qBittorrent `TorrentImpl::currentTracker`, as `TorrentView::current_tracker`
// says it. The URL is redacted for a caller that only reads, as in
// `torrents/trackers`.
fn current_tracker(current: Option<&TorrentTracker>, scope: CallerScope) -> String {
    match current {
        None => String::new(),
        Some(tracker) if scope.can_control() => tracker.url.clone(),
        Some(tracker) => redacted_tracker_url(&tracker.url),
    }
}

// `torrents/trackers` (qBittorrent `TorrentsController::trackersAction`):
// the DHT, PeX and LSD rows, then the torrent's trackers.
async fn trackers(ctx: &TorrentFacadeContext, params: &Params, scope: CallerScope) -> Response {
    let Some(torrents) = &ctx.inner.torrents else {
        return not_found();
    };
    let Some(view) = found!(ctx.by_hash(params.get("hash").unwrap_or_default()).await) else {
        return not_found();
    };
    let peers = match torrents.peers(view.job_id).await {
        Ok(peers) => peers,
        Err(ActionError::NotFound(_)) => return not_found(),
        Err(error) => return internal(error),
    };
    // Each source is on for the torrent while the global switch is on and
    // its tracker rule does not turn it off; the DHT also needs its route
    // to carry one.
    let sources = match torrents.peer_sources(view.job_id).await {
        Ok(sources) => sources,
        Err(ActionError::NotFound(_)) => return not_found(),
        Err(error) => return internal(error),
    };
    let dht = sources.dht && torrents.carries_dht(view.scope).await;
    let mut list = sticky_trackers(
        view.private,
        &peers,
        [
            ("** [DHT] **", PeerSourceFlag::Dht, dht),
            ("** [PeX] **", PeerSourceFlag::Pex, sources.pex),
            ("** [LSD] **", PeerSourceFlag::Lsd, sources.lsd),
        ],
    );
    list.extend(
        view.trackers
            .iter()
            .map(|tracker| tracker_json(tracker, scope, ctx.api())),
    );
    JsonResponse(list).into_response()
}

// qBittorrent `getStickyTrackers`: a row for each source of peers, working
// while it is on and the torrent is not private, with the seeds and leeches
// it brought among the connected peers.
fn sticky_trackers(
    private: bool,
    peers: &[PeerInfo],
    sources: [(&str, PeerSourceFlag, bool); 3],
) -> Vec<Value> {
    sources
        .into_iter()
        .map(|(url, source, on)| {
            let (seeds, leeches) = peers
                .iter()
                .filter(|peer| peer.sources.contains(source))
                .fold((0, 0), |(seeds, leeches), peer| {
                    if peer.flags.seed {
                        (seeds + 1, leeches)
                    } else {
                        (seeds, leeches + 1)
                    }
                });
            json!({
                "url": url,
                "tier": -1,
                "msg": if private { "This torrent is private" } else { "" },
                "status": if on && !private { 2 } else { 0 },
                "num_peers": 0,
                "num_downloaded": 0,
                "num_seeds": seeds,
                "num_leeches": leeches,
            })
        })
        .collect()
}

// qBittorrent `getTrackers`, each time in seconds since the epoch and -1
// for a count the tracker has not given. A caller that may change trackers
// sees the whole URL; one that only reads, its scheme, host and port.
fn tracker_json(tracker: &TorrentTracker, scope: CallerScope, api: Api) -> Value {
    let count = |value: Option<u32>| value.map_or(-1, i64::from);
    let seconds = |ms: Option<i64>| ms.map_or(0, |ms| ms / 1000);
    let url = if scope.can_control() {
        tracker.url.clone()
    } else {
        redacted_tracker_url(&tracker.url)
    };
    json!({
        "url": url,
        "tier": tracker.tier,
        "source": match tracker.named_by {
            NamedBy::Torrent => "TORRENT",
            NamedBy::Operator => "OPERATOR",
        },
        "updating": tracker.updating,
        "status": api.tracker_status(tracker.status),
        "msg": tracker.message.clone().unwrap_or_default(),
        "num_peers": count(tracker.peers),
        "num_seeds": count(tracker.seeders),
        "num_leeches": count(tracker.leechers),
        "num_downloaded": count(tracker.downloaded),
        "next_announce": seconds(tracker.next_announce_ms),
        "min_announce": seconds(tracker.min_announce_ms),
        "endpoints": [],
        "resolved_by": tracker.resolved_by.map(resolved_by_name),
    })
}

// Who resolves a tracker's host, as Weaver names it.
fn resolved_by_name(by: ResolvedBy) -> &'static str {
    match by {
        ResolvedBy::Literal => "LITERAL",
        ResolvedBy::Host => "HOST",
        ResolvedBy::Servers => "SERVERS",
        ResolvedBy::Proxy => "PROXY",
        ResolvedBy::ProxyServers => "PROXY_SERVERS",
    }
}

// A `|`-separated list whose parts a client may percent-encode, as
// qBittorrent reads `urls` (`QUrl::fromPercentEncoding`).
fn url_list(list: &str) -> Vec<String> {
    list.split('|')
        .filter(|part| !part.is_empty())
        .map(percent_decoded)
        .collect()
}

fn percent_decoded(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let hex = bytes
            .get(at + 1..at + 3)
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match (bytes[at], hex) {
            (b'%', Some(byte)) => {
                out.push(byte);
                at += 3;
            }
            (byte, _) => {
                out.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8_lossy_owned(out)
}

// `torrents/webseeds` (qBittorrent `webseedsAction`): each BEP 19 web seed
// the torrent lists, whole to an Admin key and without its user name,
// password, query and fragment to any other.
async fn web_seeds(ctx: &TorrentFacadeContext, params: &Params, scope: CallerScope) -> Response {
    let Some(view) = found!(ctx.by_hash(params.get("hash").unwrap_or_default()).await) else {
        return not_found();
    };
    let Some(torrents) = &ctx.inner.torrents else {
        return JsonResponse(json!([])).into_response();
    };
    let urls = torrents
        .web_seeds_of(&[view.job_id])
        .await
        .remove(&view.job_id)
        .unwrap_or_default();
    let listed: Vec<Value> = urls
        .into_iter()
        .filter_map(|url| {
            if scope.is_admin() {
                Some(url)
            } else {
                web_seed_without_secrets(&url)
            }
        })
        .map(|url| json!({ "url": url }))
        .collect();
    JsonResponse(Value::Array(listed)).into_response()
}

// Each web seed URL of `urls`, split on `|` with the empty ones left out,
// as qBittorrent reads it (`validateWebSeedUrl`); the first refused one's
// refusal, 400, otherwise.
fn web_seed_urls(urls: &str) -> Result<Vec<String>, Box<Response>> {
    urls.split('|')
        .filter(|url| !url.is_empty())
        .map(|url| {
            web_seed_url(url)
                .map_err(|refusal| Box::new(text(StatusCode::BAD_REQUEST, refusal.to_string())))
        })
        .collect()
}

// A web seed change's answer: as qBittorrent's, an empty body once it is
// made.
fn web_seeds_changed(result: Result<(), ActionError>) -> Response {
    match result {
        Ok(()) => ok(),
        Err(ActionError::NotFound(_)) => not_found(),
        Err(error @ ActionError::Conflict(_)) => text(StatusCode::CONFLICT, error.to_string()),
        // A change past a bound is the caller's, answered as an invalid
        // URL is.
        Err(error @ ActionError::Invalid(_)) => text(StatusCode::BAD_REQUEST, error.to_string()),
        Err(error) => internal(error),
    }
}

// `torrents/addWebSeeds` and `torrents/removeWebSeeds` (qBittorrent
// `addWebSeedsAction`, `removeWebSeedsAction`): `urls` added to the
// torrent's web seeds, or taken out of them.
async fn edit_web_seeds(ctx: &TorrentFacadeContext, params: &Params, add: bool) -> Response {
    let (Some(hash), Some(urls)) = (params.get("hash"), params.get("urls")) else {
        return Answer::NoHashUrls.response();
    };
    let Some(view) = found!(ctx.by_hash(hash).await) else {
        return not_found();
    };
    let urls = match web_seed_urls(urls) {
        Ok(urls) => urls,
        Err(response) => return *response,
    };
    let Some(torrents) = &ctx.inner.torrents else {
        return not_found();
    };
    web_seeds_changed(if add {
        torrents.add_web_seeds(view.job_id, urls).await
    } else {
        torrents.remove_web_seeds(view.job_id, urls).await
    })
}

// `torrents/editWebSeed` (qBittorrent `editWebSeedAction`): `newUrl` in
// place of `origUrl`; 409 when they differ and the torrent does not list
// `origUrl`.
async fn edit_web_seed(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let (Some(hash), Some(orig), Some(new)) = (
        params.get("hash"),
        params.get("origUrl"),
        params.get("newUrl"),
    ) else {
        return Answer::NoHashOrigUrlNewUrl.response();
    };
    let Some(view) = found!(ctx.by_hash(hash).await) else {
        return not_found();
    };
    let (orig, new) = match (web_seed_url(orig), web_seed_url(new)) {
        (Ok(orig), Ok(new)) => (orig, new),
        (Err(refusal), _) | (_, Err(refusal)) => {
            return text(StatusCode::BAD_REQUEST, refusal.to_string());
        }
    };
    let Some(torrents) = &ctx.inner.torrents else {
        return not_found();
    };
    web_seeds_changed(torrents.edit_web_seed(view.job_id, orig, new).await)
}

// `torrents/addTrackers` (qBittorrent `addTrackersAction`): one tracker a
// line, each blank line starting the next tier (`parseTrackerEntries`).
// The tiers go after each torrent's last.
async fn add_trackers(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let (Some(hash), Some(urls)) = (params.get("hash"), params.get("urls")) else {
        return Answer::NoHashUrls.response();
    };
    let mut tiers: Vec<Vec<String>> = vec![Vec::new()];
    for line in urls.split('\n').map(str::trim) {
        match tiers.last_mut() {
            Some(tier) if !line.is_empty() => tier.push(line.to_owned()),
            _ => tiers.push(Vec::new()),
        }
    }
    let views = found!(ctx.named(hash).await);
    let Some(torrents) = &ctx.inner.torrents else {
        return ok();
    };
    let job_ids: Vec<JobId> = views.iter().map(|view| view.job_id).collect();
    answered(&views, torrents.add_trackers_many(&job_ids, &tiers).await)
}

// Why `torrents/editTracker` changes no tracker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TrackerEditRefusal {
    NothingAsked,
    TierOutOfRange,
    TierNotANumber,
    UrlTaken,
    NotFound,
    UrlInvalid,
}

impl TrackerEditRefusal {
    // Each as qBittorrent words it, with its status.
    fn answer(self) -> Response {
        let (status, why) = match self {
            Self::NothingAsked => (
                StatusCode::BAD_REQUEST,
                "Must specify at least one of [newUrl, tier]",
            ),
            Self::TierOutOfRange => (StatusCode::BAD_REQUEST, "tier must be between 0 and 255"),
            Self::TierNotANumber => (StatusCode::BAD_REQUEST, "tier must be an integer"),
            Self::UrlTaken => (StatusCode::CONFLICT, "New tracker URL already exists"),
            Self::NotFound => (StatusCode::CONFLICT, "Tracker not found"),
            Self::UrlInvalid => (StatusCode::BAD_REQUEST, "New tracker URL is invalid"),
        };
        text(status, why)
    }
}

// `torrents/editTracker` (qBittorrent `editTrackerAction`): a new URL or
// tier for one tracker, then an announce to every tracker.
async fn edit_tracker(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    // The tracker is `url` from 2.13.0, `origUrl` before it.
    let url = params.get("url").or_else(|| params.get("origUrl"));
    let (Some(hash), Some(url)) = (params.get("hash"), url) else {
        return Answer::NoHashUrl.response();
    };
    let url = url.trim();
    let Some(torrents) = &ctx.inner.torrents else {
        return not_found();
    };
    let Some(view) = found!(ctx.by_hash(hash).await) else {
        return not_found();
    };
    let (new_url, new_tier) = (params.get("newUrl"), params.get("tier"));
    if new_url.is_none() && new_tier.is_none() {
        return TrackerEditRefusal::NothingAsked.answer();
    }
    let new_tier = match new_tier.map(|tier| tier.trim().parse::<i64>()) {
        None => None,
        Some(Ok(tier @ 0..=255)) => Some(tier as u32),
        Some(Ok(_)) => return TrackerEditRefusal::TierOutOfRange.answer(),
        Some(Err(_)) => return TrackerEditRefusal::TierNotANumber.answer(),
    };
    let new_url = new_url
        .map(str::trim)
        .filter(|new| *new != url)
        .map(str::to_owned);
    if new_url.is_none() && new_tier.is_none() {
        return ok();
    }
    let mut found = false;
    let mut entries = Vec::with_capacity(view.trackers.len());
    for tracker in &view.trackers {
        if new_url.as_deref() == Some(tracker.url.as_str()) {
            return TrackerEditRefusal::UrlTaken.answer();
        }
        let mut entry = (tracker.tier, tracker.url.clone());
        if tracker.url == url {
            if new_url.is_none() && new_tier == Some(tracker.tier) {
                return ok();
            }
            found = true;
            entry.1 = new_url.clone().unwrap_or(entry.1);
            entry.0 = new_tier.unwrap_or(entry.0);
        }
        entries.push(entry);
    }
    if !found {
        return TrackerEditRefusal::NotFound.answer();
    }
    let edited = match torrents.replace_trackers(view.job_id, entries).await {
        Ok(()) => torrents.reannounce(view.job_id).await,
        Err(error) => Err(error),
    };
    // The trackers kept are the torrent's own: only the new URL can be one
    // the service refuses.
    match edited {
        Ok(()) => ok(),
        Err(ActionError::NotFound(_)) => not_found(),
        Err(ActionError::Invalid(_)) => TrackerEditRefusal::UrlInvalid.answer(),
        Err(error) => internal(error),
    }
}

// `torrents/removeTrackers` (qBittorrent `removeTrackersAction`): `*`
// names every torrent.
async fn remove_trackers(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let (Some(hash), Some(urls)) = (params.get("hash"), params.get("urls")) else {
        return Answer::NoHashUrls.response();
    };
    let hash = if hash.trim() == "*" { "all" } else { hash };
    let urls = url_list(urls);
    let views = found!(ctx.named(hash).await);
    let Some(torrents) = &ctx.inner.torrents else {
        return ok();
    };
    let job_ids: Vec<JobId> = views.iter().map(|view| view.job_id).collect();
    answered(&views, torrents.remove_trackers_many(&job_ids, &urls).await)
}

// `torrents/reannounce` (qBittorrent `reannounceAction`): the trackers
// `urls` names, else every tracker and the DHT.
async fn reannounce(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let urls = url_list(params.get("urls").unwrap_or_default());
    let views = found!(ctx.targets(params).await);
    // Of each torrent's trackers, in its order, those `urls` names: read for
    // these torrents alone, as they stand now.
    let mut named: HashMap<JobId, Vec<String>> = HashMap::new();
    if !urls.is_empty()
        && let Some(torrents) = &ctx.inner.torrents
    {
        let ids: Vec<JobId> = views.iter().map(|view| view.job_id).collect();
        let asked: HashSet<&String> = urls.iter().collect();
        named = torrents
            .row_parts(&ids, false, true)
            .await
            .into_iter()
            .map(|(job_id, parts)| {
                let kept = parts
                    .trackers
                    .into_iter()
                    .map(|tracker| tracker.url)
                    .filter(|url| asked.contains(url))
                    .collect();
                (job_id, kept)
            })
            .collect();
    }
    let named = Arc::new(named);
    each_of(ctx, views, move |torrents, view| {
        let every = urls.is_empty();
        let named = named.clone();
        async move {
            if every {
                torrents.reannounce(view.job_id).await?;
                return torrents.dht_announce(view.job_id).await;
            }
            match named.get(&view.job_id) {
                Some(urls) if !urls.is_empty() => {
                    torrents.reannounce_trackers(view.job_id, urls).await
                }
                _ => Ok(()),
            }
        }
    })
    .await
}

// qBittorrent `addAction`: every file and url added with the same terms.
// A url is fetched when it is added, over the one leg of the route its
// torrent takes, with the client's cookie; one that cannot be fetched, or
// a torrent already added, is a failure.
async fn add(ctx: &TorrentFacadeContext, params: Params, scope: CallerScope) -> Response {
    let Some(torrents) = &ctx.inner.torrents else {
        return Answer::TorrentsOff.response();
    };
    let urls: Vec<&str> = params
        .get("urls")
        .unwrap_or_default()
        .split('\n')
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    // Weaver reads no metadata before a torrent is added, so no file has a
    // level before it is.
    if !params
        .get("filePriorities")
        .unwrap_or_default()
        .trim()
        .is_empty()
    {
        let refusal = if urls.len() > 1 {
            Answer::PrioritiesOnMany
        } else if !params.files.is_empty() {
            Answer::PrioritiesOnFile
        } else {
            Answer::PrioritiesUnread
        };
        return refusal.response();
    }
    // The name each torrent added is shown by, trimmed (qBittorrent
    // `addAction`: `params()[u"rename"_s].trimmed()`, line breaks kept).
    let shown_as = params
        .get("rename")
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned);
    let category = params
        .get("category")
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned);
    let policy_override = match share_policy(&params, None, false) {
        Ok(policy) => policy,
        Err(response) => return *response,
    };
    let (upload_limit, download_limit) =
        match (add_limit(&params, "upLimit"), add_limit(&params, "dlLimit")) {
            (Ok(upload), Ok(download)) => (upload, download),
            (Err(response), _) | (_, Err(response)) => return *response,
        };
    let mut sources = Vec::with_capacity(params.files.len());
    for (name, body) in &params.files {
        // A magnet link past the text bound fails as the add would fail it,
        // not as a file that is no torrent.
        if oversized_magnet(body) {
            sources.push(Err(SourceRefused::MagnetTooLong));
            continue;
        }
        match AddSource::of(classify(body), body.clone()) {
            Ok(source) => sources.push(Ok(source)),
            Err(_) => {
                return Refused::NotATorrentFile(name).response();
            }
        }
    }
    // An add the service would refuse before it reads the torrent is
    // refused before any URL is fetched, by the owner the add itself asks
    // (`TorrentService::may_add_at`): a refused add reaches no host. It is
    // answered as the add answers it: a place the caller may not save at is
    // forbidden, and any other refusal fails every torrent of the request.
    let placement = placement(&params);
    match torrents.may_add_at(scope, category.as_deref(), &placement) {
        Ok(()) => {}
        Err(AddError::Forbidden(_)) => return forbidden(),
        Err(AddError::State(error)) => return internal(error),
        Err(refused) => {
            let failed = sources.len() + urls.len();
            if failed > 0 {
                return ctx.api().added(&[], failed, Some(refused.to_string()));
            }
        }
    }
    let stopped = params
        .flag("stopped")
        .or_else(|| params.flag("paused"))
        .unwrap_or(false);
    let sequential = params.flag("sequentialDownload").unwrap_or(false);
    let first_last = params.flag("firstLastPiecePrio").unwrap_or(false);
    // Off unless asked, as qBittorrent's `isAddTorrentToQueueTop` is.
    let to_top = params.flag_value("addToTopOfQueue").unwrap_or(false);
    // A comma list; empty parts are skipped (qBittorrent `torrents/add`).
    let tags = params.get("tags").map_or_default(split_tags);
    let mut ids = Vec::new();
    let mut failed = 0usize;
    let mut refusal: Option<SourceRefused> = None;
    // Each url is fetched once the source before it is added, so one
    // fetched body at a time is held, whatever the number of urls.
    let mut files = sources.into_iter();
    let mut urls = urls.into_iter();
    loop {
        let source = match files.next() {
            Some(source) => source,
            None => match urls.next() {
                Some(line) => {
                    fetched_source(ctx, torrents, category.as_deref(), &params, line).await
                }
                None => break,
            },
        };
        let added = match source {
            Ok(source) => match torrents
                .add_as(
                    scope,
                    AddRequest {
                        source,
                        category: category.clone(),
                        policy_override,
                        paused: stopped,
                        forced: params.flag("forced").unwrap_or(false),
                        unpack: None,
                        metadata: Vec::new(),
                        upload_limit,
                        download_limit,
                        placement: placement.clone(),
                        tags: tags.clone(),
                    },
                )
                .await
            {
                // Every source shares the one placement, so the first one
                // refused is the first tried: nothing was added.
                Err(AddError::Forbidden(_)) => return forbidden(),
                Err(AddError::State(error)) => return internal(error),
                added => added.map_err(SourceRefused::Add),
            },
            Err(refused) => Err(refused),
        };
        match added {
            Ok(job_id) => {
                if sequential && let Err(error) = torrents.set_sequential(job_id, true).await {
                    tracing::warn!(%error, "added torrent did not take sequential download");
                }
                if first_last
                    && let Err(error) = torrents.set_first_last_piece_first(job_id, true).await
                {
                    tracing::warn!(%error, "added torrent did not take first and last pieces first");
                }
                // Once it is in the queue, as qBittorrent calls
                // `queue_position_top` once the torrent is added.
                if to_top
                    && let Err(error) = torrents.reorder(&[job_id], QueueMoveTarget::Top).await
                {
                    tracing::warn!(%error, "added torrent did not take the top of the queue");
                }
                if let Some(name) = &shown_as
                    && let Err(error) = torrents.show_torrent_as(job_id, name).await
                {
                    tracing::warn!(%error, "added torrent did not take the name it was given");
                }
                if let Some(view) = torrents.torrent(job_id).await {
                    ids.push(view.infohash.to_ascii_lowercase());
                }
            }
            Err(why) => {
                failed += 1;
                refusal.get_or_insert(why);
            }
        }
    }
    if ids.is_empty() && failed == 0 {
        return Answer::NothingToAdd.response();
    }
    ctx.api()
        .added(&ids, failed, refusal.map(|why| why.to_string()))
}

// Why one source of `torrents/add` was not added.
#[derive(Debug)]
enum SourceRefused {
    MagnetTooLong,
    Fetch(TorrentFetchError),
    NoRoute,
    // The line as a caller below Admin may read it.
    NotATorrent { shown: String },
    Add(AddError),
}

impl std::fmt::Display for SourceRefused {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MagnetTooLong => formatter.write_str(&magnet_too_long()),
            Self::Fetch(error) => error.fmt(formatter),
            Self::NoRoute => formatter.write_str("torrent request has no route"),
            Self::NotATorrent { shown } => write!(formatter, "{shown} is not a torrent"),
            Self::Add(error) => error.fmt(formatter),
        }
    }
}

// One line of `torrents/add`'s urls as a source: a url fetched over the
// torrent's route, else the line itself, as a magnet. A refusal names the
// line as a caller below Admin may read it, without a key or passkey.
async fn fetched_source(
    ctx: &TorrentFacadeContext,
    torrents: &TorrentService,
    category: Option<&str>,
    params: &Params,
    line: &str,
) -> Result<AddSource, SourceRefused> {
    // A magnet link past the text bound fails as the add would fail it.
    if oversized_magnet(line.as_bytes()) {
        return Err(SourceRefused::MagnetTooLong);
    }
    let body = match classify(line.as_bytes()) {
        Kind::Url(url) => match ctx.inner.handle.proxy_runtime() {
            Some(runtime) => torrents
                .fetch_url(&runtime, category, &url, params.get("cookie"))
                .await
                .map_err(SourceRefused::Fetch),
            None => Err(SourceRefused::NoRoute),
        },
        _ => Ok(line.as_bytes().to_vec()),
    }?;
    if oversized_magnet(&body) {
        return Err(SourceRefused::MagnetTooLong);
    }
    AddSource::of(classify(&body), body).map_err(|_| SourceRefused::NotATorrent {
        shown: redacted_article_link(line),
    })
}

// Where an added torrent's files go, as qBittorrent `addAction` and
// `SessionImpl::addTorrent` read it. A save path is taken unless `autoTMM`
// asks for the category's; with no `autoTMM` qBittorrent manages a torrent
// by hand. A download path is taken unless `useDownloadPath` turns it off.
// `seedMode` seeds the files as they are; `skip_checking`, the name the
// qBittorrent API documents for it and many clients send, means the same. A layout
// qBittorrent does not name is its default, `Original`, and with no
// `contentLayout` the older `root_folder` picks one.
fn placement(params: &Params) -> Placement {
    let managed = params.flag_value("autoTMM").unwrap_or(false);
    let path = |name: &str| {
        params
            .get(name)
            .map(str::trim)
            .filter(|path| !path.is_empty() && !managed)
            .map(str::to_owned)
    };
    let layout = match params
        .get("contentLayout")
        .filter(|value| !value.is_empty())
    {
        Some(value) => Some(ContentLayout::parse(value).unwrap_or(ContentLayout::Original)),
        None => params.flag_value("root_folder").map(|folder| {
            if folder {
                ContentLayout::Subfolder
            } else {
                ContentLayout::NoSubfolder
            }
        }),
    };
    let use_download_path = params.flag_value("useDownloadPath");
    Placement {
        save_path: path("savepath"),
        layout,
        download_path: path("downloadPath").filter(|_| use_download_path.unwrap_or(true)),
        seed_mode: params.flag("seedMode").unwrap_or(false)
            || params.flag("skip_checking").unwrap_or(false),
        no_download_path: use_download_path == Some(false),
    }
}

// One share limit over the level's current one: absent leaves it as it
// is, `-2` inherits, `-1` is no goal at this level whatever the levels
// above set, and a value from 0 up is the goal.
fn share_limit(
    params: &Params,
    name: &str,
    current: Leaf<f64>,
    strict: bool,
) -> Result<Leaf<f64>, Box<Response>> {
    let Some(value) = params.get(name) else {
        return Ok(current);
    };
    match value.trim().parse::<f64>() {
        Ok(value) if value >= 0.0 => Ok(Leaf::Set(value)),
        Ok(-2.0) => Ok(Leaf::Inherit),
        Ok(-1.0) => Ok(Leaf::Off),
        // Outside a category, any other negative limit is none
        // (`TorrentImpl::setShareLimits`), and a value that is not a number
        // leaves the limit as it is (`addAction` reads it as the default).
        Ok(value) if !strict && value < 0.0 => Ok(Leaf::Off),
        Err(_) if !strict => Ok(current),
        _ => Err(Box::new(Refused::NotALimit(name).response())),
    }
}

// A share-limit mode or action by its qBittorrent name: absent leaves it as
// it is, and `Default` takes the one inherited. A name the client does not
// define is refused where `strict` (`applyShareLimitsParams`), else read
// as `Default` (`setShareLimitsAction`).
fn share_named<T>(
    params: &Params,
    name: &str,
    of: fn(&str) -> Option<Option<T>>,
    strict: bool,
) -> Result<Option<Option<T>>, Box<Response>> {
    let Some(value) = params.get(name) else {
        return Ok(None);
    };
    match of(value.trim()) {
        Some(named) => Ok(Some(named)),
        None if strict => Err(Box::new(Refused::ParamInvalid(name).response())),
        None => Ok(Some(None)),
    }
}

fn limits_mode_of(name: &str) -> Option<Option<SeedingGoalMode>> {
    match name {
        "Default" => Some(None),
        "MatchAny" => Some(Some(SeedingGoalMode::Any)),
        "MatchAll" => Some(Some(SeedingGoalMode::All)),
        _ => None,
    }
}

fn limit_action_of(name: &str) -> Option<Option<SeedingAction>> {
    match name {
        "Default" => Some(None),
        "Stop" => Some(Some(SeedingAction::Stop)),
        "Remove" => Some(Some(SeedingAction::Remove)),
        "RemoveWithContent" => Some(Some(SeedingAction::RemoveWithData)),
        "EnableSuperSeeding" => Some(Some(SeedingAction::SuperSeed)),
        _ => None,
    }
}

// A level's seeding terms from the client's share limits, over its current
// ones: a torrent's, or a category's. Terms that set nothing are none.
fn share_policy(
    params: &Params,
    current: Option<SeedingPolicy>,
    strict: bool,
) -> Result<Option<SeedingPolicy>, Box<Response>> {
    let current = current.unwrap_or_default();
    fn named<T>(named: Option<Option<T>>, current: Leaf<T>) -> Leaf<T> {
        match named {
            None => current,
            Some(None) => Leaf::Inherit,
            Some(Some(value)) => Leaf::Set(value),
        }
    }
    let mode = named(
        share_named(params, "shareLimitsMode", limits_mode_of, strict)?,
        current.mode,
    );
    let action = named(
        share_named(params, "shareLimitAction", limit_action_of, strict)?,
        current.action,
    );
    let minutes = |value: f64| value.round().min(f64::from(u32::MAX)) as u32;
    let ratio = share_limit(params, "ratioLimit", current.ratio_goal, strict)?;
    let seeding = share_limit(
        params,
        "seedingTimeLimit",
        current.seed_time_goal_minutes.map(f64::from),
        strict,
    )?;
    let inactive = share_limit(
        params,
        "inactiveSeedingTimeLimit",
        current.inactive_goal_minutes.map(f64::from),
        strict,
    )?;
    Ok(SeedingPolicy::kept(Some(SeedingPolicy {
        ratio_goal: ratio,
        seed_time_goal_minutes: seeding.map(minutes),
        inactive_goal_minutes: inactive.map(minutes),
        mode,
        action,
        seed_time_counting: current.seed_time_counting,
    })))
}

async fn set_share_limits(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let Some(torrents) = &ctx.inner.torrents else {
        return ok();
    };
    let views = found!(ctx.targets(params).await);
    // Each torrent's goals read from the request and its own; one the
    // request cannot set ends the request there, after those before it.
    let mut changes = Vec::with_capacity(views.len());
    let mut refused = None;
    for view in &views {
        match share_policy(params, view.seeding_override, false) {
            Ok(policy) => changes.push((view.job_id, TorrentSetting::Policy(policy))),
            Err(response) => {
                refused = Some(*response);
                break;
            }
        }
    }
    let answer = answered(&views, torrents.set_many(changes).await);
    match refused {
        Some(response) if answer.status() == StatusCode::OK => response,
        _ => answer,
    }
}

async fn delete(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let Some(torrents) = &ctx.inner.torrents else {
        return ok();
    };
    let delete_files = params.flag("deleteFiles").unwrap_or(false);
    // qBittorrent's `torrents/delete` removes what it is asked to, a private
    // torrent short of its seeding goal too (torrentscontroller.cpp
    // `deleteAction`): the client that asks decided. The torrents go as one
    // unit of work, and the first that failed, in the request's order,
    // answers.
    let views = found!(ctx.targets(params).await);
    let removals: Vec<(JobId, bool)> = views
        .iter()
        .map(|view| (view.job_id, delete_files))
        .collect();
    let mut outcome = torrents.remove_many(&removals, true).await;
    for view in &views {
        match outcome.remove(&view.job_id) {
            None | Some(Ok(()) | Err(ActionError::NotFound(_))) => {}
            Some(Err(error)) => return internal(error),
        }
    }
    ok()
}

// Every tag made: from memory when nothing changed the tags since the last
// read, else read from the made tags alone, off the async workers.
async fn made_tags(
    ctx: &TorrentFacadeContext,
) -> Result<Vec<String>, weaver_server_core::StateError> {
    if let Some(tags) = ctx.inner.db.cached_tag_snapshot() {
        return Ok(tags.made().to_vec());
    }
    let db = ctx.inner.db.clone();
    tokio::task::spawn_blocking(move || db.made_tags())
        .await
        .map_err(weaver_server_core::StateError::TaskEnded)?
}

// One change to the tags, run off the async workers. The torrents' rows
// take it before the answer, so the next list reads it.
async fn change_tags(
    ctx: &TorrentFacadeContext,
    change: impl FnOnce(&Database) -> Result<(), weaver_server_core::StateError> + Send + 'static,
) -> Result<(), Box<Response>> {
    let db = ctx.inner.db.clone();
    let torrents = ctx.inner.torrents.clone();
    let changed = move || -> Result<(), weaver_server_core::StateError> {
        change(&db)?;
        if let Some(torrents) = torrents {
            torrents.retag();
        }
        Ok(())
    };
    match tokio::task::spawn_blocking(changed).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(internal(error).into()),
        Err(error) => Err(internal(error).into()),
    }
}

// What a request does with the tags of torrents.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TagChange {
    Add,
    Set,
    Remove,
}

// What a request does with the tags there are.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TagListChange {
    Create,
    Delete,
}

// qBittorrent `addTagsAction`, `setTagsAction` and `removeTagsAction` on the
// torrents `hashes` names, unknown ones skipped. Adding or setting a tag
// makes it; removing no tag takes every tag off.
async fn tag_torrents(ctx: &TorrentFacadeContext, change: TagChange, params: &Params) -> Response {
    let named = params.get("tags").unwrap_or_default();
    let tags = split_tags(named);
    let any_named = named.split(',').any(|part| !part.is_empty());
    let jobs: Vec<JobId> = found!(ctx.targets(params).await)
        .iter()
        .map(|view| view.job_id)
        .collect();
    let changed = match change {
        TagChange::Add => {
            change_tags(ctx, move |db| {
                db.add_job_tags(&jobs, tags.iter().map(String::as_str))
            })
            .await
        }
        TagChange::Set => {
            change_tags(ctx, move |db| {
                db.set_job_tags(&jobs, tags.iter().map(String::as_str))
            })
            .await
        }
        // A list that names only tags that are not tags removes nothing.
        TagChange::Remove if any_named && tags.is_empty() => Ok(()),
        TagChange::Remove => {
            change_tags(ctx, move |db| {
                db.remove_job_tags(&jobs, tags.iter().map(String::as_str))
            })
            .await
        }
    };
    match changed {
        Ok(()) if change == TagChange::Set => ctx.api().no_result(),
        Ok(()) => ok(),
        Err(response) => *response,
    }
}

// qBittorrent `createTagsAction` and `deleteTagsAction`.
async fn make_tags(ctx: &TorrentFacadeContext, change: TagListChange, params: &Params) -> Response {
    let tags = split_tags(params.get("tags").unwrap_or_default());
    let changed = match change {
        TagListChange::Create => {
            change_tags(ctx, move |db| {
                db.create_tags(tags.iter().map(String::as_str))
            })
            .await
        }
        TagListChange::Delete => {
            change_tags(ctx, move |db| {
                db.delete_tags(tags.iter().map(String::as_str))
            })
            .await
        }
    };
    match changed {
        Ok(()) => ok(),
        Err(response) => *response,
    }
}

// qBittorrent `recheckAction` on every torrent `hashes` names, unknown
// hashes skipped, as one unit of work: one pass and one publish.
async fn recheck(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let views = found!(ctx.targets(params).await);
    let Some(torrents) = &ctx.inner.torrents else {
        return ok();
    };
    let job_ids: Vec<JobId> = views.iter().map(|view| view.job_id).collect();
    answered(&views, torrents.recheck_many(&job_ids).await)
}

// The torrents `hashes` names moved in the download queue together, as
// qBittorrent moves them (see `TorrentService::reorder`).
async fn move_in_queue(
    ctx: &TorrentFacadeContext,
    params: &Params,
    target: QueueMoveTarget,
) -> Response {
    let Some(torrents) = &ctx.inner.torrents else {
        return ok();
    };
    let job_ids: Vec<JobId> = found!(ctx.targets(params).await)
        .iter()
        .map(|view| view.job_id)
        .collect();
    match torrents.reorder(&job_ids, target).await {
        Ok(()) | Err(ActionError::NotFound(_)) => ok(),
        Err(error @ ActionError::Invalid(_)) => text(StatusCode::CONFLICT, error.to_string()),
        Err(error) => internal(error),
    }
}

// A queue action on each torrent `hashes` names, all of them one unit of
// work: one write, one pass and one publish, not one of each a torrent.
async fn act_each(
    ctx: &TorrentFacadeContext,
    params: &Params,
    action: impl Fn(&TorrentView) -> QueueAction,
) -> Response {
    let views = found!(ctx.targets(params).await);
    let Some(torrents) = &ctx.inner.torrents else {
        return ok();
    };
    let actions = views
        .iter()
        .map(|view| (view.job_id, action(view)))
        .collect();
    answered(&views, torrents.act_many(actions).await)
}

// A change to its own settings on each torrent `hashes` names, as one unit
// of work as `act_each` makes its actions.
async fn set_each(
    ctx: &TorrentFacadeContext,
    params: &Params,
    change: impl Fn(&TorrentView) -> TorrentSetting,
) -> Response {
    let views = found!(ctx.targets(params).await);
    let Some(torrents) = &ctx.inner.torrents else {
        return ok();
    };
    let changes = views
        .iter()
        .map(|view| (view.job_id, change(view)))
        .collect();
    answered(&views, torrents.set_many(changes).await)
}

// The answer to a request on `views` made as one unit: the first torrent in
// their order that failed answers it, as it did when each was made alone.
// A torrent gone since it was named is skipped.
fn answered(views: &[TorrentView], outcome: BTreeMap<JobId, Result<(), ActionError>>) -> Response {
    for view in views {
        match outcome.get(&view.job_id) {
            None | Some(Ok(()) | Err(ActionError::NotFound(_))) => {}
            Some(Err(
                error @ (ActionError::Invalid(_) | ActionError::Rename(_) | ActionError::Moving),
            )) => {
                return text(StatusCode::CONFLICT, error.to_string());
            }
            Some(Err(ActionError::Forbidden(_))) => return forbidden(),
            Some(Err(error)) => return internal(error),
        }
    }
    ok()
}

// `action` on each of `views`, as `each` does it.
async fn each_of<F, Fut>(ctx: &TorrentFacadeContext, views: Vec<TorrentView>, action: F) -> Response
where
    F: Fn(TorrentService, TorrentView) -> Fut,
    Fut: std::future::Future<Output = Result<(), ActionError>>,
{
    let Some(torrents) = &ctx.inner.torrents else {
        return ok();
    };
    for view in views {
        match action(torrents.clone(), view).await {
            Ok(()) | Err(ActionError::NotFound(_)) => {}
            Err(
                error @ (ActionError::Invalid(_) | ActionError::Rename(_) | ActionError::Moving),
            ) => {
                return text(StatusCode::CONFLICT, error.to_string());
            }
            Err(ActionError::Forbidden(_)) => return forbidden(),
            Err(error) => return internal(error),
        }
    }
    ok()
}

// The limits as the client reads them, where `unlimited` is no limit. A cap
// that lets nothing through has no such number, so its field is left out.
fn with_limits(mut fields: Value, unlimited: i64, limits: [(&str, Option<u64>); 2]) -> Value {
    if let Some(fields) = fields.as_object_mut() {
        for (name, bps) in limits {
            if let Some(limit) = client_limit(bps, unlimited) {
                fields.insert(name.to_owned(), limit);
            }
        }
    }
    fields
}

// A limit as the client reads it: `None` is `unlimited`, and a closed limit
// has no reading.
fn client_limit(bps: Option<u64>, unlimited: i64) -> Option<Value> {
    match bps {
        None => Some(json!(unlimited)),
        Some(0) => None,
        Some(bps) => Some(json!(bps)),
    }
}

// One limit of each torrent `hashes` names, keyed by the hash as it was
// sent: 0 is no limit and -1 a hash no torrent has. A closed limit has no reading and is
// left out, as in the rows.
async fn rate_limits(
    ctx: &TorrentFacadeContext,
    params: &Params,
    limit: impl Fn(&TorrentView) -> Option<u64>,
) -> Response {
    let all = names_all(params);
    let named: Vec<&str> = params
        .get("hashes")
        .unwrap_or_default()
        .split('|')
        .map(str::trim)
        .collect();
    let views = found!(
        ctx.bare(Pick {
            hashes: (!all).then_some(named.as_slice()),
            ..Pick::default()
        })
        .await
    );
    let reading = |view: &TorrentView| client_limit(limit(view), 0);
    let map: Map = if all {
        views
            .iter()
            .filter_map(|view| Some((view.infohash.to_ascii_lowercase(), reading(view)?)))
            .collect()
    } else {
        limits_by_sent_hash(params.get("hashes").unwrap_or_default(), &views, reading)
    };
    JsonResponse(map).into_response()
}

// The reading of each hash in `sent` (`|`-separated), keyed by the hash as
// it was sent: -1 for a hash no view has, and no entry for a closed limit.
// The views are indexed once by lowercase infohash; the first view of an
// infohash answers for it.
fn limits_by_sent_hash(
    sent: &str,
    views: &[TorrentView],
    reading: impl Fn(&TorrentView) -> Option<Value>,
) -> Map {
    let mut by_hash: HashMap<String, &TorrentView> = HashMap::with_capacity(views.len());
    for view in views {
        by_hash
            .entry(view.infohash.to_ascii_lowercase())
            .or_insert(view);
    }
    sent.split('|')
        .filter_map(|hash| {
            let reading = match by_hash.get(&hash.trim().to_ascii_lowercase()) {
                Some(view) => reading(view)?,
                None => json!(-1),
            };
            Some((hash.to_owned(), reading))
        })
        .collect()
}

#[derive(Clone, Copy)]
enum Direction {
    Upload,
    Download,
}

// A limit in bytes a second as the client names it under `key`: its 0 and
// any negative number are no limit.
fn rate_limit_of(params: &Params, key: &str) -> Option<Result<Option<u64>, Box<Response>>> {
    params
        .get(key)
        .map(|limit| match limit.trim().parse::<i64>() {
            Ok(limit) => Ok(u64::try_from(limit).ok().filter(|limit| *limit > 0)),
            Err(_) => Err(Box::new(Refused::NotANumber(key).response())),
        })
}

// A limit an added torrent takes, none when the client names none.
fn add_limit(params: &Params, key: &str) -> Result<Option<u64>, Box<Response>> {
    rate_limit_of(params, key).unwrap_or(Ok(None))
}

// Sets one limit on each torrent `hashes` names; the other is left as it
// is.
async fn set_rate_limit(
    ctx: &TorrentFacadeContext,
    params: &Params,
    direction: Direction,
) -> Response {
    let limit = match rate_limit_of(params, "limit") {
        Some(Ok(limit)) => Some(limit),
        Some(Err(response)) => return *response,
        None => return Answer::LimitNotANumber.response(),
    };
    let (upload, download) = match direction {
        Direction::Upload => (limit, None),
        Direction::Download => (None, limit),
    };
    set_each(ctx, params, |_| TorrentSetting::RateLimits {
        upload,
        download,
    })
    .await
}

// `dht` is whether any torrent route carries it now, which none does while
// the global switch is off: a client reads it before handing over a
// magnet with no trackers, and the route refuses one it cannot serve. `pex`
// and `lsd` are the global switches as saved.
pub(super) fn preferences(config: &Config, dht: bool) -> Value {
    let torrent = &config.torrent;
    let seeding = config.seeding.as_ref();
    let minutes = |value: Option<u32>| value.map_or(-1, i64::from);
    let bandwidth = config.bandwidth;
    let fields = json!({
        "dht": dht,
        "save_path": config.complete_dir(),
        "temp_path_enabled": torrent.incomplete_dir.is_some(),
        "temp_path": torrent
            .incomplete_dir
            .as_ref()
            .map(|dir| dir.to_string_lossy().into_owned())
            .unwrap_or_default(),
        "auto_tmm_enabled": false,
        "torrent_content_layout": content_layout_name(torrent.content_layout),
        "queueing_enabled": true,
        // An add without `addToTopOfQueue` goes to the bottom.
        "add_to_top_of_queue": false,
        "max_active_downloads": limit(torrent.max_active_downloads),
        "dont_count_slow_torrents": torrent.dont_count_slow_torrents,
        "slow_torrent_dl_rate_threshold": torrent.slow_download_rate_kib,
        // Weaver keeps no seed queue, so no upload threshold: qBittorrent's
        // default.
        "slow_torrent_ul_rate_threshold": 2,
        "slow_torrent_inactive_timer": torrent.slow_inactive_secs,
        "max_active_uploads": -1,
        "max_active_torrents": -1,
        "listen_port": torrent.base_port,
        "upnp": torrent.upnp,
        "pex": torrent.pex,
        "lsd": torrent.lsd,
        // qBittorrent's three modes: 0 enabled, 1 forced, 2 disabled. It has
        // no mode that dials encrypted first, so preferred reads as enabled.
        "encryption": match torrent.encryption {
            TorrentEncryption::Allowed | TorrentEncryption::Preferred => 0,
            TorrentEncryption::Require => 1,
            TorrentEncryption::Disabled => 2,
        },
        "max_connec_per_torrent": torrent.max_peers_total,
        "max_connec": limit(torrent.connections_limit),
        "max_uploads": limit(torrent.unchoke_slots_limit),
        "connection_speed": torrent.connection_speed.get(),
        "socket_send_buffer_size": torrent.tcp_send_buffer_bytes,
        "enable_multi_connections_from_same_ip": torrent.allow_multiple_connections_per_ip,
        // qBittorrent's `BTProtocol`: 0 both, 1 TCP alone, 2 uTP alone.
        "bittorrent_protocol": match (torrent.transports.tcp, torrent.transports.utp) {
            (true, false) => 1,
            (false, true) => 2,
            _ => 0,
        },
        "dht_bootstrap_nodes": torrent.dht_bootstrap_nodes,
        "webtorrent_stun_server": torrent.stun_server,
        "ip_filter_enabled": torrent.blocklist_enabled,
        "ip_filter_path": torrent.blocklist.as_deref().unwrap_or_default(),
        "ip_filter_trackers": torrent.filter_trackers,
        "banned_IPs": torrent.banned_ips.join("\n"),
        "block_peers_on_privileged_ports": torrent.block_privileged_ports,
        "stop_tracker_timeout": torrent.stop_tracker_timeout_secs,
        "max_ratio_enabled": seeding.is_some_and(|policy| policy.ratio_goal.set().is_some()),
        "max_ratio": seeding.and_then(|policy| policy.ratio_goal.set()).unwrap_or(-1.0),
        "max_seeding_time_enabled": seeding.is_some_and(|policy| policy.seed_time_goal_minutes.set().is_some()),
        "max_seeding_time": minutes(seeding.and_then(|policy| policy.seed_time_goal_minutes.set())),
        "max_inactive_seeding_time_enabled": seeding.is_some_and(|policy| policy.inactive_goal_minutes.set().is_some()),
        "max_inactive_seeding_time": minutes(seeding.and_then(|policy| policy.inactive_goal_minutes.set())),
        "share_limits_mode": limits_mode_name(seeding.and_then(|policy| policy.mode.set()).unwrap_or_default()),
        "max_ratio_act": match seeding.and_then(|policy| policy.action.set()).unwrap_or_default() {
            SeedingAction::Stop => 0,
            SeedingAction::Remove => 1,
            SeedingAction::RemoveWithData => 3,
            SeedingAction::SuperSeed => 2,
        },
    });
    with_limits(
        fields,
        0,
        [
            ("dl_limit", bandwidth.download_bps),
            ("up_limit", bandwidth.upload_bps),
        ],
    )
}

// The global content layout as qBittorrent names it. Unset, each torrent
// goes in a folder of its own, which is `Subfolder` for an add with no save
// path, so it reads as that.
fn content_layout_name(layout: Option<ContentLayout>) -> &'static str {
    layout.unwrap_or(ContentLayout::Subfolder).as_str()
}

// A limit as qBittorrent reports one, -1 for none.
fn limit(limit: TorrentLimit) -> i64 {
    limit.count().map_or(-1, |count| i64::from(count.get()))
}

// The torrent settings `changes` asks for over `current`, the keys as
// qBittorrent's `AppController::setPreferencesAction` reads them. Every
// count is one at least; for the active download, connection and upload
// slot limits, zero or less is no limit (qBittorrent's
// `SessionImpl::setMaxConnections`, `setMaxUploads`), and a negative stop tracker timeout is none, as
// libtorrent takes it (`torrent::announce_with_tracker`). Any other value is
// refused, and with it the whole request.
fn torrent_preferences(
    current: &TorrentConfig,
    changes: &Map,
) -> Result<TorrentConfig, PreferenceRefused> {
    let mut torrent = current.clone();
    let number = |name: &'static str| -> Result<Option<i64>, PreferenceRefused> {
        changes
            .get(name)
            .map(|value| value.as_i64().ok_or(PreferenceRefused::OutOfRange(name)))
            .transpose()
    };
    let positive = |name: &'static str, value: i64| {
        u32::try_from(value)
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or(PreferenceRefused::OutOfRange(name))
    };
    let count = |name: &'static str| -> Result<Option<NonZeroU32>, PreferenceRefused> {
        number(name)?.map(|value| positive(name, value)).transpose()
    };
    let limit = |name: &'static str| -> Result<Option<TorrentLimit>, PreferenceRefused> {
        number(name)?
            .map(|value| match value {
                ..=0 => Ok(TorrentLimit::Unlimited),
                value => positive(name, value).map(TorrentLimit::Count),
            })
            .transpose()
    };
    let flag = |name: &str| changes.get(name).and_then(Value::as_bool);
    // Weaver has no seed queue, so only the download limit has a home.
    if let Some(downloads) = limit("max_active_downloads")? {
        torrent.max_active_downloads = downloads;
    }
    // Slow torrents (qBittorrent `IgnoreSlowTorrentsForQueueing`): the
    // download rate in KiB/s and the timer in seconds. The upload
    // threshold has no home and is taken and kept nowhere.
    let unsigned = |name: &'static str| -> Result<Option<u32>, PreferenceRefused> {
        number(name)?
            .map(|value| u32::try_from(value).map_err(|_| PreferenceRefused::OutOfRange(name)))
            .transpose()
    };
    if let Some(ignore) = flag("dont_count_slow_torrents") {
        torrent.dont_count_slow_torrents = ignore;
    }
    if let Some(kib) = unsigned("slow_torrent_dl_rate_threshold")? {
        torrent.slow_download_rate_kib = kib;
    }
    unsigned("slow_torrent_ul_rate_threshold")?;
    if let Some(secs) = unsigned("slow_torrent_inactive_timer")? {
        torrent.slow_inactive_secs = secs;
    }
    if let Some(peers) = count("max_connec_per_torrent")? {
        torrent.max_peers_total = peers.get();
    }
    if let Some(limit) = limit("max_connec")? {
        torrent.connections_limit = limit;
    }
    if let Some(slots) = limit("max_uploads")? {
        torrent.unchoke_slots_limit = slots;
    }
    if let Some(speed) = count("connection_speed")? {
        torrent.connection_speed = speed;
    }
    // In bytes, 0 for the host's own (qBittorrent
    // `SessionImpl::setSocketSendBufferSize`).
    if let Some(bytes) = unsigned("socket_send_buffer_size")? {
        torrent.tcp_send_buffer_bytes = bytes;
    }
    if let Some(secs) = number("stop_tracker_timeout")? {
        torrent.stop_tracker_timeout_secs = u32::try_from(secs.max(0))
            .map_err(|_| PreferenceRefused::OutOfRange("stop_tracker_timeout"))?;
    }
    if let Some(allow) = flag("enable_multi_connections_from_same_ip") {
        torrent.allow_multiple_connections_per_ip = allow;
    }
    if let Some(protocol) = changes.get("bittorrent_protocol") {
        // qBittorrent's `BTProtocol` sets the two switches; the preferred
        // transports have no field there and are kept as set; while one
        // transport is off, dials use the one left on.
        (torrent.transports.tcp, torrent.transports.utp) = match protocol.as_i64() {
            Some(0) => (true, true),
            Some(1) => (true, false),
            Some(2) => (false, true),
            _ => return Err(PreferenceRefused::OutOfRange("bittorrent_protocol")),
        };
    }
    // qBittorrent's `encryption`: 0 enabled keeps allowed or preferred as
    // set, and sets allowed over the other two; 1 forced, 2 disabled.
    if let Some(mode) = changes.get("encryption") {
        torrent.encryption = match (mode.as_i64(), torrent.encryption) {
            (Some(0), kept @ (TorrentEncryption::Allowed | TorrentEncryption::Preferred)) => kept,
            (Some(0), TorrentEncryption::Require | TorrentEncryption::Disabled) => {
                TorrentEncryption::Allowed
            }
            (Some(1), _) => TorrentEncryption::Require,
            (Some(2), _) => TorrentEncryption::Disabled,
            _ => return Err(PreferenceRefused::OutOfRange("encryption")),
        };
    }
    // The peer sources' global switches (qBittorrent `DHTEnabled`,
    // `PeXEnabled`, `LSDEnabled`).
    if let Some(dht) = flag("dht") {
        torrent.dht = dht;
    }
    if let Some(pex) = flag("pex") {
        torrent.pex = pex;
    }
    if let Some(lsd) = flag("lsd") {
        torrent.lsd = lsd;
    }
    if let Some(server) = changes.get("webtorrent_stun_server") {
        server
            .as_str()
            .ok_or(PreferenceRefused::OutOfRange("webtorrent_stun_server"))?
            .clone_into(&mut torrent.stun_server);
    }
    if let Some(nodes) = changes.get("dht_bootstrap_nodes").and_then(Value::as_str) {
        nodes.clone_into(&mut torrent.dht_bootstrap_nodes);
    }
    // The switch and the list are two settings, as qBittorrent keeps them
    // (`SessionImpl::setIPFilteringEnabled`, `setIPFilterFile`).
    if let Some(enabled) = flag("ip_filter_enabled") {
        torrent.blocklist_enabled = enabled;
    }
    if let Some(path) = changes.get("ip_filter_path").and_then(Value::as_str) {
        torrent.blocklist = Some(path.to_owned());
    }
    if let Some(filter) = flag("ip_filter_trackers") {
        torrent.filter_trackers = filter;
    }
    // One entry a line, blank lines skipped (`SessionImpl::setBannedIPs`).
    if let Some(banned) = changes.get("banned_IPs").and_then(Value::as_str) {
        torrent.banned_ips = banned
            .split('\n')
            .filter(|entry| !entry.is_empty())
            .map(str::to_owned)
            .collect();
    }
    if let Some(block) = flag("block_peers_on_privileged_ports") {
        torrent.block_privileged_ports = block;
    }
    // qBittorrent's `torrent_content_layout`. The name read back for an
    // unset layout leaves it unset, so a client that writes back what it
    // read changes nothing.
    if let Some(layout) = changes.get("torrent_content_layout") {
        let layout = layout
            .as_str()
            .and_then(ContentLayout::parse)
            .ok_or(PreferenceRefused::OutOfRange("torrent_content_layout"))?;
        if layout.as_str() != content_layout_name(torrent.content_layout) {
            torrent.content_layout = Some(layout);
        }
    }
    // qBittorrent's `temp_path_enabled` and `temp_path`: the folder an
    // added torrent downloads in. Turned off it is none; a path written
    // while it stays off is not kept, and one turned on needs a path.
    let enabled = match changes.get("temp_path_enabled") {
        None => None,
        Some(value) => Some(
            value
                .as_bool()
                .ok_or(PreferenceRefused::OutOfRange("temp_path_enabled"))?,
        ),
    };
    let path = match changes.get("temp_path") {
        None => None,
        Some(value) => Some(
            value
                .as_str()
                .map(str::trim)
                .ok_or(PreferenceRefused::OutOfRange("temp_path"))?,
        ),
    };
    if let Some(path) = path {
        let saved = torrent.incomplete_dir.as_deref().and_then(Path::to_str);
        take_folder_here(path, saved).map_err(PreferenceRefused::Folder)?;
    }
    match (enabled, path) {
        (Some(false), _) => torrent.incomplete_dir = None,
        (Some(true), Some(path)) if !path.is_empty() => {
            torrent.incomplete_dir = Some(path.into());
        }
        (Some(true), _) if torrent.incomplete_dir.is_none() => {
            return Err(PreferenceRefused::OutOfRange("temp_path"));
        }
        (None, Some(path)) if !path.is_empty() && torrent.incomplete_dir.is_some() => {
            torrent.incomplete_dir = Some(path.into());
        }
        _ => {}
    }
    torrent.checked().map_err(PreferenceRefused::Torrent)
}

// Each fault of the torrent settings on its own line.
fn one_per_line(faults: &[TorrentSettingsFault]) -> String {
    faults
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n")
}

// Why a preferences change is refused, and with it the whole request.
#[derive(Debug)]
enum PreferenceRefused {
    // By the name of its field.
    OutOfRange(&'static str),
    // What the settings say is wrong with the torrent settings.
    Torrent(Vec<TorrentSettingsFault>),
    // What the settings say is wrong with the seeding terms.
    Seeding(SeedingPolicyFault),
    // The folder an added torrent downloads in cannot be the one asked for.
    Folder(FolderRefused),
    LimitTooLarge,
}

impl std::fmt::Display for PreferenceRefused {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OutOfRange(name) => write!(formatter, "{name} is out of range"),
            Self::Torrent(errors) => formatter.write_str(&one_per_line(errors)),
            Self::Seeding(fault) => write!(formatter, "{fault}"),
            Self::Folder(refused) => write!(formatter, "{refused}"),
            Self::LimitTooLarge => formatter.write_str("limit too large"),
        }
    }
}

// The global seeding terms `changes` asks for over `current`, the keys as
// qBittorrent's `AppController::setPreferencesAction` reads them and
// `SessionImpl::setShareLimits` keeps them; `None` when it names none of
// them. A goal switched off is none; a negative ratio or time is none; a
// mode other than `MatchAll` is any goal; an action other than 1, 2 or 3 is
// stop. The seed-time counting has no key and is kept. A value that is not a
// number refuses the request.
// The keys of the global seeding terms, which only an admin key may write.
const SHARE_KEYS: [&str; 8] = [
    "max_ratio_enabled",
    "max_ratio",
    "max_seeding_time_enabled",
    "max_seeding_time",
    "max_inactive_seeding_time_enabled",
    "max_inactive_seeding_time",
    "share_limits_mode",
    "max_ratio_act",
];

// Whether `changes` names any of the global seeding terms' keys.
fn names_share_limits(changes: &Map) -> bool {
    SHARE_KEYS.iter().any(|key| changes.contains_key(*key))
}

fn share_preferences(
    current: Option<SeedingPolicy>,
    changes: &Map,
) -> Result<Option<SeedingPolicy>, PreferenceRefused> {
    if !names_share_limits(changes) {
        return Ok(None);
    }
    let switched_off = |name: &str| changes.get(name).and_then(Value::as_bool) == Some(false);
    let mut policy = current.unwrap_or_default().at_global();
    if switched_off("max_ratio_enabled") {
        policy.ratio_goal = Leaf::Off;
    } else if let Some(ratio) = changes.get("max_ratio") {
        let ratio = ratio
            .as_f64()
            .ok_or(PreferenceRefused::OutOfRange("max_ratio"))?;
        policy.ratio_goal = if ratio < 0.0 {
            Leaf::Off
        } else {
            Leaf::Set(ratio)
        };
    }
    let minutes = |enabled: &str,
                   name: &'static str,
                   current: Leaf<u32>|
     -> Result<Leaf<u32>, PreferenceRefused> {
        if switched_off(enabled) {
            return Ok(Leaf::Off);
        }
        let Some(value) = changes.get(name) else {
            return Ok(current);
        };
        let value = value.as_i64().ok_or(PreferenceRefused::OutOfRange(name))?;
        Ok(match u32::try_from(value) {
            Ok(minutes) => Leaf::Set(minutes),
            Err(_) if value < 0 => Leaf::Off,
            Err(_) => Leaf::Set(u32::MAX),
        })
    };
    policy.seed_time_goal_minutes = minutes(
        "max_seeding_time_enabled",
        "max_seeding_time",
        policy.seed_time_goal_minutes,
    )?;
    policy.inactive_goal_minutes = minutes(
        "max_inactive_seeding_time_enabled",
        "max_inactive_seeding_time",
        policy.inactive_goal_minutes,
    )?;
    if let Some(mode) = changes.get("share_limits_mode") {
        policy.mode = Leaf::Set(match mode.as_str() {
            Some("MatchAll") => SeedingGoalMode::All,
            _ => SeedingGoalMode::Any,
        });
    }
    if let Some(action) = changes.get("max_ratio_act") {
        policy.action = Leaf::Set(match action.as_i64() {
            Some(1) => SeedingAction::Remove,
            Some(2) => SeedingAction::SuperSeed,
            Some(3) => SeedingAction::RemoveWithData,
            _ => SeedingAction::Stop,
        });
    }
    policy.validate().map_err(PreferenceRefused::Seeding)?;
    Ok(Some(policy))
}

// The IP filter's address or path as a caller of `scope` reads it. A blocklist
// URL can carry a token, or link a named secret: every caller but an admin
// reads only its scheme, host and port. An admin reads it whole, with the name
// of each secret it links.
async fn shown_blocklist(
    ctx: &TorrentFacadeContext,
    stored: &str,
    scope: CallerScope,
) -> Result<String, Response> {
    let whole = match BlocklistSource::of(stored) {
        BlocklistSource::Http(_) | BlocklistSource::Linked(_) => scope.is_admin(),
        BlocklistSource::File(_) => true,
    };
    if !whole {
        return Ok(redacted_tracker_url(stored));
    }
    let secrets = BlocklistSource::secrets(stored);
    if secrets.is_empty() {
        return Ok(stored.to_owned());
    }
    let db = ctx.inner.db.clone();
    match tokio::task::spawn_blocking(move || db.secret_names(&secrets)).await {
        Ok(Ok(names)) => Ok(address::shown(stored, &names)),
        Ok(Err(error)) => Err(internal(error)),
        Err(error) => Err(internal(error)),
    }
}

// The IP filter's address or path `asked` for, as it is stored. It is an
// admin's to change, as the setting is everywhere else: this API takes API
// keys alone, and an admin's passes the check the web asks a recent password
// for. What a lesser key read of it, written back, changes nothing, so a
// client that sends every preference back is not refused.
async fn stored_blocklist(
    ctx: &TorrentFacadeContext,
    saved: Option<&str>,
    asked: String,
    scope: CallerScope,
) -> Result<String, Response> {
    if !scope.is_admin() {
        let read = saved.map(|saved| match BlocklistSource::of(saved) {
            BlocklistSource::Http(_) | BlocklistSource::Linked(_) => redacted_tracker_url(saved),
            BlocklistSource::File(_) => saved.to_owned(),
        });
        return match saved {
            Some(saved) if read.as_deref() == Some(asked.as_str()) => Ok(saved.to_owned()),
            Some(_) | None => Err(forbidden()),
        };
    }
    if !BlocklistSource::links_secret(&asked) {
        return Ok(asked);
    }
    let db = ctx.inner.db.clone();
    let read =
        tokio::task::spawn_blocking(move || LinkedAddress::read(&db, &asked, Parts::PathAndQuery));
    match read.await {
        Ok(Ok(Ok(linked))) => Ok(linked.stored),
        Ok(Ok(Err(fault))) => Err(text(StatusCode::BAD_REQUEST, fault.to_string())),
        Ok(Err(error)) => Err(internal(error)),
        Err(error) => Err(internal(error)),
    }
}

async fn set_preferences(
    ctx: &TorrentFacadeContext,
    params: &Params,
    scope: CallerScope,
) -> Response {
    #[cfg_attr(
        dylint_lib = "direct_json",
        allow(direct_json, reason = "a negative zero is kept")
    )]
    let Some(Ok(Value::Object(changes))) = params.get("json").map(serde_json::from_str::<Value>)
    else {
        return Answer::JsonNotAnObject.response();
    };
    // The global seeding terms are an admin's: a request naming any of them
    // from a lesser key is refused whole, before anything is saved.
    if names_share_limits(&changes) && !scope.is_admin() {
        return forbidden();
    }
    let rate = |name: &str| {
        changes
            .get(name)
            .and_then(Value::as_i64)
            .map(|value| u64::try_from(value).ok().filter(|value| *value > 0))
    };
    let inner = &ctx.inner;
    let _guard = SETTINGS_MUTATION_GUARD.lock().await;
    let asked = changes
        .get("ip_filter_path")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|asked| !asked.is_empty());
    let blocklist = match asked {
        Some(asked) => {
            let saved = inner.config.read().await.torrent.blocklist.clone();
            match stored_blocklist(ctx, saved.as_deref(), asked.to_owned(), scope).await {
                Ok(stored) => Some(stored),
                Err(response) => return response,
            }
        }
        None => None,
    };
    let config = inner.config.read().await;
    let bandwidth = match requested_bandwidth(config.bandwidth, rate("dl_limit"), rate("up_limit"))
    {
        Ok(limits) => limits,
        Err(refused) => return text(StatusCode::BAD_REQUEST, refused.to_string()),
    };
    let (mut torrent, seeding) = match torrent_preferences(&config.torrent, &changes)
        .and_then(|torrent| Ok((torrent, share_preferences(config.seeding, &changes)?)))
    {
        Ok(changed) => changed,
        Err(refused) => return text(StatusCode::BAD_REQUEST, refused.to_string()),
    };
    if let Some(stored) = blocklist {
        torrent.blocklist = Some(stored);
    }
    // The folder torrents download in is an admin's, as a category's
    // folder is: a lesser key may write back only what it read.
    if torrent.incomplete_dir != config.torrent.incomplete_dir && !scope.is_admin() {
        return forbidden();
    }
    // The global seeding terms are saved as the web's settings save them.
    let torrent = (torrent != config.torrent).then_some(torrent);
    let seeding = seeding.filter(|policy| config.seeding != Some(*policy));
    drop(config);
    let refresh = torrent.is_some() || seeding.is_some();
    if !refresh && bandwidth.is_none() {
        return ok();
    }
    let db = inner.db.clone();
    let (saved_torrent, saved_seeding) = (torrent.clone(), seeding);
    let saved = tokio::task::spawn_blocking(move || {
        let mut edit = SettingsEdit::default();
        if let Some(torrent) = &saved_torrent {
            edit.torrent(torrent);
        }
        if let Some(policy) = &saved_seeding {
            edit.seeding(Some(policy));
        }
        if let Some(limits) = bandwidth {
            edit.bandwidth(limits);
        }
        edit.commit(&db)
    })
    .await;
    match saved {
        Ok(Ok(())) => {}
        Ok(Err(error)) => return internal(error),
        Err(error) => return internal(error),
    }
    let mut config = inner.config.write().await;
    if let Some(torrent) = torrent {
        config.torrent = torrent;
    }
    if let Some(policy) = seeding {
        config.seeding = Some(policy);
    }
    if let Some(limits) = bandwidth {
        config.bandwidth = limits;
    }
    drop(config);
    if refresh {
        ctx.refresh_settings().await;
    }
    if let Some(limits) = bandwidth
        && let Err(error) = inner.handle.set_bandwidth(limits).await
    {
        return internal(error);
    }
    ok()
}

// Why a ban did not reach the settings.
#[derive(Debug)]
enum BanNotSaved {
    // What the settings say is wrong with them.
    Settings(Vec<TorrentSettingsFault>),
    Task(tokio::task::JoinError),
    Store(weaver_server_core::StateError),
}

impl std::fmt::Display for BanNotSaved {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Settings(errors) => formatter.write_str(&one_per_line(errors)),
            Self::Task(error) => error.fmt(formatter),
            Self::Store(error) => error.fmt(formatter),
        }
    }
}

// A ban shares the settings writer with both preferences and GraphQL.
async fn ban_session_wide(ctx: &TorrentFacadeContext, ips: &[IpAddr]) -> Result<(), BanNotSaved> {
    let inner = &ctx.inner;
    let _guard = SETTINGS_MUTATION_GUARD.lock().await;
    let config = inner.config.read().await;
    let mut torrent = config.torrent.clone();
    torrent
        .banned_ips
        .extend(ips.iter().map(ToString::to_string));
    let torrent = torrent.checked().map_err(BanNotSaved::Settings)?;
    if torrent == config.torrent {
        return Ok(());
    }
    drop(config);
    let db = inner.db.clone();
    let saved = torrent.clone();
    tokio::task::spawn_blocking(move || db.save_torrent_config(&saved))
        .await
        .map_err(BanNotSaved::Task)?
        .map_err(BanNotSaved::Store)?;
    inner.config.write().await.torrent = torrent;
    ctx.refresh_settings().await;
    Ok(())
}

impl TorrentFacadeContext {
    async fn refresh_settings(&self) {
        if let Some(torrents) = &self.inner.torrents {
            let settings = TorrentSettings::of(&*self.inner.config.read().await);
            torrents.set_settings(settings).await;
        }
    }

    // What follows a category added or changed here.
    async fn categories_changed(&self) {
        self.refresh_settings().await;
        if let Err(error) = self.inner.watch_folder.reconcile_from_config().await {
            tracing::warn!(%error, "watch folder did not take the category");
        }
    }
}

// Each category with its folder and share limits (qBittorrent
// `categoriesAction`, `CategoryOptions::toJSON`): `-2` where a limit is
// inherited, `-1` where the category sets no goal, and `Default` for a mode
// and action the category does not set.
pub(super) fn categories(config: &Config) -> Value {
    let map: Map = config
        .categories
        .iter()
        .map(|category| {
            let seeding = category.seeding.unwrap_or_default();
            let leaf = |leaf: Leaf<Value>| match leaf {
                Leaf::Inherit => json!(-2),
                Leaf::Off => json!(-1),
                Leaf::Set(value) => value,
            };
            let ratio = leaf(seeding.ratio_goal.map(|ratio| json!(ratio)));
            let minutes = |value: Leaf<u32>| leaf(value.map(|value| json!(i64::from(value))));
            (
                category.name.clone(),
                json!({
                    "name": category.name,
                    "savePath": category_dir(config, category).to_string(),
                    "download_path": match &category.incomplete {
                        IncompleteFolder::Inherit => Value::Null,
                        IncompleteFolder::Off => json!(false),
                        IncompleteFolder::Named => json!(""),
                        IncompleteFolder::Folder(dir) => json!(dir),
                    },
                    "ratio_limit": ratio,
                    "seeding_time_limit": minutes(seeding.seed_time_goal_minutes),
                    "inactive_seeding_time_limit": minutes(seeding.inactive_goal_minutes),
                    "share_limit_action": seeding.action.set().map_or("Default", limit_action_name),
                    "share_limits_mode": seeding.mode.set().map_or("Default", limits_mode_name),
                }),
            )
        })
        .collect();
    Value::Object(map)
}

// The parameters of `createCategory` and `editCategory` past the name. In
// Weaver a category's folder and goals are an administrator's to set.
const CATEGORY_OPTIONS: [&str; 8] = [
    "savePath",
    "downloadPathEnabled",
    "downloadPath",
    "ratioLimit",
    "seedingTimeLimit",
    "inactiveSeedingTimeLimit",
    "shareLimitsMode",
    "shareLimitAction",
];

// What `category_options` reads of a category.
struct CategoryOptions {
    dest_dir: Option<String>,
    seeding: Option<SeedingPolicy>,
    incomplete: IncompleteFolder,
}

// A category's folder, download folder and seeding goals with the options
// the request sets applied: an empty `savePath` is the category's default
// folder, a relative one is under the complete folder. `downloadPathEnabled`
// false turns the download folder off for the category, true with a
// `downloadPath` gives it that one (an absolute path as it is, a relative one
// under the global download folder), true with none or an empty one a folder
// named for the category under the global one, and an empty value has it take
// the global one (qBittorrent `editCategoryAction`, `categoryDownloadPath`).
// Left out keeps it, a value that is not `true` or `false` is refused, as
// qBittorrent's are, and so is a path that would leave the global folder.
fn category_options(
    config: &Config,
    name: &str,
    params: &Params,
    scope: CallerScope,
    current: Option<&CategoryConfig>,
) -> Result<CategoryOptions, Box<Response>> {
    if CATEGORY_OPTIONS
        .iter()
        .any(|name| params.get(name).is_some())
        && !scope.is_admin()
    {
        return Err(Box::new(forbidden()));
    }
    let enabled = match params.get("downloadPathEnabled").map(str::trim) {
        None => None,
        Some("") => Some(None),
        Some(_) => match params.flag_value("downloadPathEnabled") {
            Some(enabled) => Some(Some(enabled)),
            None => {
                return Err(Box::new(Answer::DownloadPathEnabled.response()));
            }
        },
    };
    let incomplete = match enabled {
        None => current.map_or_else(Default::default, |category| category.incomplete.clone()),
        Some(None) => IncompleteFolder::Inherit,
        Some(Some(false)) => IncompleteFolder::Off,
        Some(Some(true)) => IncompleteFolder::stored(
            Some(
                params
                    .get("downloadPath")
                    .map(str::trim)
                    .unwrap_or_default()
                    .to_owned(),
            ),
            false,
        ),
    };
    if let Err(error) = incomplete.check(name) {
        return Err(Box::new(text(StatusCode::BAD_REQUEST, error.to_string())));
    }
    if let Some(dir) = incomplete.dir()
        && let Err(refused) =
            take_folder_here(dir, current.and_then(|category| category.incomplete.dir()))
    {
        return Err(Box::new(text(StatusCode::BAD_REQUEST, refused.to_string())));
    }
    let dest_dir = match params.get("savePath").map(str::trim) {
        None => current.and_then(|category| category.dest_dir.clone()),
        Some("") => None,
        Some(path) if Path::new(path).is_absolute() => Some(path.to_owned()),
        Some(path) => match Location::from_text(path).share_key() {
            Some(_) => Some(path.to_owned()),
            None => Some(
                Location::from_text(&config.complete_dir())
                    .join(path)
                    .to_string(),
            ),
        },
    };
    let seeding = share_policy(params, current.and_then(|category| category.seeding), true)?;
    Ok(CategoryOptions {
        dest_dir,
        seeding,
        incomplete,
    })
}

// qBittorrent `createCategoryAction`.
async fn create_category(
    ctx: &TorrentFacadeContext,
    params: &Params,
    scope: CallerScope,
) -> Response {
    let name = params.get("category").unwrap_or_default();
    if name.is_empty() {
        return Answer::CategoryEmpty.response();
    }
    let Ok(name) = validate_category_path_component(name) else {
        return Answer::CategoryName.response();
    };
    let inner = &ctx.inner;
    let held = category_writes().await;
    let options = {
        let config = inner.config.read().await;
        if config
            .categories
            .iter()
            .any(|category| category.name.eq_ignore_ascii_case(&name))
        {
            return Answer::CategoryTaken.response();
        }
        match category_options(&config, &name, params, scope, None) {
            Ok(options) => options,
            Err(response) => return *response,
        }
    };
    if let Some(dir) = &options.dest_dir
        && let Err(refused) = take_job_folder(dir, None).await
    {
        return text(StatusCode::BAD_REQUEST, refused.to_string());
    }
    let category = CategoryConfig {
        dest_dir: options.dest_dir,
        seeding: options.seeding,
        incomplete: options.incomplete,
        ..CategoryConfig::named(name)
    };
    match make_category(&held, &inner.config, &inner.db, category).await {
        Ok(Made::New(_)) => {}
        Ok(Made::There(_)) => return Answer::CategoryTaken.response(),
        Err(error) => return internal(error),
    }
    drop(held);
    ctx.categories_changed().await;
    ok()
}

// qBittorrent `editCategoryAction`: the category's folder and goals.
async fn edit_category(
    ctx: &TorrentFacadeContext,
    params: &Params,
    scope: CallerScope,
) -> Response {
    let name = params.get("category").unwrap_or_default();
    if name.is_empty() {
        return Answer::CategoryEmpty.response();
    }
    let inner = &ctx.inner;
    let _held = category_writes().await;
    let (edited, saved_dir) = {
        let config = inner.config.read().await;
        let Some(current) = config
            .categories
            .iter()
            .find(|category| category.name == name)
        else {
            return Answer::NoCategory.response();
        };
        let saved_dir = current.dest_dir.clone();
        match category_options(&config, &current.name, params, scope, Some(current)) {
            Ok(options) => {
                let edited = CategoryConfig {
                    dest_dir: options.dest_dir,
                    seeding: options.seeding,
                    incomplete: options.incomplete,
                    ..current.clone()
                };
                (edited, saved_dir)
            }
            Err(response) => return *response,
        }
    };
    if let Some(dir) = &edited.dest_dir
        && let Err(refused) = take_job_folder(dir, saved_dir.as_deref()).await
    {
        return text(StatusCode::BAD_REQUEST, refused.to_string());
    }
    let db = inner.db.clone();
    let persisted = edited.clone();
    match tokio::task::spawn_blocking(move || db.update_category(&persisted)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => return internal(error),
        Err(error) => return internal(error),
    }
    if let Some(category) = inner
        .config
        .write()
        .await
        .categories
        .iter_mut()
        .find(|category| category.id == edited.id)
    {
        *category = edited;
    }
    ctx.categories_changed().await;
    ok()
}

// qBittorrent `removeCategoriesAction`: the categories named, one a line,
// each removed with its torrent route; a name Weaver does not have is
// skipped. The names are matched in one read of the settings.
async fn remove_categories(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let wanted: HashSet<&str> = params
        .get("categories")
        .unwrap_or_default()
        .split('\n')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .collect();
    if wanted.is_empty() {
        return ok();
    }
    let inner = &ctx.inner;
    let held = category_writes().await;
    let ids: Vec<u32> = inner
        .config
        .read()
        .await
        .categories
        .iter()
        .filter(|category| wanted.contains(category.name.as_str()))
        .map(|category| category.id)
        .collect();
    let removed = match remove_categories_by_id(&held, &inner.config, &inner.db, &ids).await {
        Ok(removed) => removed,
        Err(error) => return internal(error),
    };
    drop(held);
    if removed.is_empty() {
        return ok();
    }
    ctx.categories_changed().await;
    // A category is a torrent route's consumer.
    if let Some(runtime) = inner.handle.proxy_runtime()
        && let Err(error) = runtime.reload().await
    {
        return internal(error);
    }
    ok()
}

// qBittorrent `addPeersAction`: `|`-separated peers, each an IP socket
// address (an IPv6 one in brackets), handed to each torrent `hashes`
// names. A host name is not a peer: none is looked up. Each torrent's
// answer counts the peers it took and the rest of those named as failed:
// a private torrent, or one that does not run, takes none.
async fn add_peers(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    use weaver_server_core::torrents::service::trackers::MAX_OPERATOR_PEERS;
    let named: Vec<&str> = params.get("peers").unwrap_or_default().split('|').collect();
    if named.len() > MAX_OPERATOR_PEERS {
        return Refused::TooManyPeers(MAX_OPERATOR_PEERS).response();
    }
    let peers: Vec<SocketAddr> = named
        .iter()
        .filter_map(|peer| peer.trim().parse::<SocketAddr>().ok())
        .collect();
    if peers.is_empty() {
        return Answer::PeersInvalid.response();
    }
    let Some(torrents) = &ctx.inner.torrents else {
        return JsonResponse(json!({})).into_response();
    };
    let views = match ctx.targets(params).await {
        Ok(views) => views,
        Err(response) => return *response,
    };
    let job_ids: Vec<_> = views.iter().map(|view| view.job_id).collect();
    let handed = torrents.add_peers_many(&job_ids, &peers).await;
    let results: Map = views
        .iter()
        .filter_map(|view| {
            let added = *handed.get(&view.job_id)?;
            Some((
                view.infohash.clone(),
                json!({ "added": added, "failed": named.len() - added }),
            ))
        })
        .collect();
    JsonResponse(Value::Object(results)).into_response()
}

// The download limit is what torrents are held to this tick: their share of
// the global limit, not the limit itself. The network fields read the route
// sessions as last published: the DHT nodes are those of every open
// session's routing tables (libtorrent `add_dht_counters` adds each DHT
// node's, dht_tracker.cpp:68-74, v2.0.15, which qBittorrent reports as
// `dht_nodes`), and each external address is the first an open session's
// vote settled on for that family, in route order, "" for none
// (qBittorrent `SessionImpl::lastExternalIPv4Address`).
fn transfer(
    sums: &RowSums,
    sessions: &[SessionSeries],
    download: Option<u64>,
    upload: Option<u64>,
) -> Value {
    let open = || sessions.iter().filter(|session| session.open);
    let dht_nodes: usize = open()
        .filter_map(|session| session.dht)
        .map(|(v4, v6, _)| v4 + v6)
        .sum();
    let external = |v4: bool| {
        open()
            .flat_map(|session| &session.external_ips)
            .find(|ip| ip.is_ipv4() == v4)
            .map_or_else(String::new, ToString::to_string)
    };
    let fields = json!({
        "dl_info_speed": sums.download_bps,
        "dl_info_data": sums.downloaded_bytes,
        "up_info_speed": sums.upload_bps,
        "up_info_data": sums.uploaded_bytes,
        "last_external_address_v4": external(true),
        "last_external_address_v6": external(false),
        "dht_nodes": dht_nodes,
        // Weaver keeps no record of whether a peer reached it from outside,
        // which qBittorrent's "firewalled" reads.
        "connection_status": "connected",
    });
    with_limits(
        fields,
        0,
        [("dl_rate_limit", download), ("up_rate_limit", upload)],
    )
}

// A torrent's row as a `sync/maindata` poll reads it. Its fingerprint
// leaves out the fields that move with the clock alone, which
// `clock_fields` reads, and takes in its files' totals, which its row reads
// in place of its files; whether the caller may control torrents shapes the
// row too (`current_tracker`).
fn maindata_row(row: &Arc<TorrentRow>, scope: CallerScope) -> Row<'_, Arc<TorrentRow>> {
    let view = &row.view;
    Row {
        hash: view.infohash.to_ascii_lowercase(),
        fingerprint: {
            let mut hasher = DefaultHasher::new();
            (row.print(), scope.can_control()).hash(&mut hasher);
            hasher.finish()
        },
        closed: u8::from(view.download_limit == Some(0))
            | u8::from(view.upload_limit == Some(0)) << 1,
        place: (view.added_at_ms, view.job_id.0),
        view: row,
    }
}

// `torrents/info`'s row with the announce flags, keyed by its hash.
fn maindata_steady(row: &TorrentRow, scope: CallerScope) -> Vec<(&'static str, Value)> {
    let mut fields = steady_row(&row.view, row.totals, &row.trackers, scope);
    fields.retain(|(name, _)| *name != "hash");
    fields.extend(announce_stats(&row.trackers));
    fields
}

// `sync/maindata`: the whole state, or what changed since the response
// `rid` names (qBittorrent `SyncController::maindataAction`). The torrents
// are read from the service's snapshot: a full update reads every row, and
// changes read only the rows that moved since the client's last response.
async fn maindata(
    ctx: &TorrentFacadeContext,
    scope: CallerScope,
    client: SyncClient,
    params: &Params,
) -> Response {
    // qBittorrent reads an id it cannot parse as 0.
    let rid = params
        .get("rid")
        .and_then(|rid| rid.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let sums = found!(ctx.sums().map_err(not_ready));
    let tags = match made_tags(ctx).await {
        Ok(tags) => tags,
        Err(error) => return internal(error),
    };
    let config = ctx.inner.config.read().await;
    let (download, upload) = (ctx.torrent_download_limit(), config.bandwidth.upload_bps);
    let server_closed = u8::from(download == Some(0)) | u8::from(upload == Some(0)) << 1;
    let mut server_state = transfer(&sums, &ctx.published_sessions().sessions, download, upload);
    let save_path = Location::from_text(&config.complete_dir());
    let free = ctx.free_bytes(save_path).await;
    // Weaver keeps no totals past its torrents: the all-time figures are
    // those of the torrents it has.
    let (downloaded, uploaded) = (sums.downloaded_bytes, sums.uploaded_bytes);
    let ratio = if downloaded > 0 && uploaded > 0 {
        format!("{:.2}", uploaded as f64 / downloaded as f64)
    } else {
        "-".to_owned()
    };
    let holds = ctx.inner.handle.state().holds();
    let session_paused = [HoldOrigin::Manual, HoldOrigin::Scheduled]
        .into_iter()
        .any(|origin| {
            holds.held_by(
                origin,
                HoldOwner::Class(weaver_server_core::torrents::CLASS),
            )
        });
    if let Some(state) = server_state.as_object_mut() {
        state.extend(
            [
                ("free_space_on_disk", json!(free)),
                ("alltime_dl", json!(downloaded)),
                ("alltime_ul", json!(uploaded)),
                ("total_wasted_session", json!(sums.wasted_bytes)),
                ("global_ratio", json!(ratio)),
                ("total_peer_connections", json!(sums.peers)),
                // Weaver has no disk cache or announce queue to report.
                ("read_cache_hits", json!("0")),
                ("read_cache_overload", json!("0")),
                ("write_cache_overload", json!("0")),
                ("total_buffers_size", json!(0)),
                ("queued_io_jobs", json!(0)),
                ("average_time_queue", json!(0)),
                ("total_queued_size", json!(0)),
                ("request_latency", json!(0)),
                ("queued_tracker_announces", json!(0)),
                ("queueing", json!(false)),
                ("use_alt_speed_limits", json!(false)),
                // Gone from 2.15.0; a category name holds no `/`.
                ("use_subcategories", json!(false)),
                ("refresh_interval", json!(1500)),
                ("session_state", json!(session_paused)),
            ]
            .map(|(key, value)| (key.to_owned(), value)),
        );
    }
    let others = Others {
        categories: match categories(&config) {
            Value::Object(categories) => categories
                .into_iter()
                .filter_map(|(name, category)| match category {
                    Value::Object(category) => Some((name, category)),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        },
        tags,
        server_state: match server_state {
            Value::Object(state) => state,
            _ => Map::new(),
        },
        server_closed,
    };
    drop(config);
    let at = now_secs();
    let fields = Fields {
        steady: |row: &Arc<TorrentRow>| {
            #[cfg(test)]
            ctx.inner.maindata_rows.fetch_add(1, Ordering::Relaxed);
            maindata_steady(row, scope)
        },
        clock: |row: &Arc<TorrentRow>| clock_fields(&row.view, at),
    };
    let snapshot = ctx.inner.torrents.as_ref().map(TorrentService::snapshot);
    // The client's requests are answered one at a time, under its own lock;
    // the table's lock is held to find it alone.
    let sync = ctx.sync().client(&client);
    let mut sync = sync.lock().unwrap_or_else(PoisonError::into_inner);
    let start = sync.begin(rid, u8::from(scope.can_control()));
    let body = maindata_answer(&mut sync, &start, snapshot, scope, others, &fields);
    drop(sync);
    JsonResponse(body).into_response()
}

// The response `start` begins, from the snapshot's rows: the changes, from
// the rows that moved or went since the revision the client's state stands
// at, else a full update from every row.
fn maindata_answer<Steady, Clock>(
    sync: &mut ClientSync,
    start: &Start,
    snapshot: Option<&Snapshot>,
    scope: CallerScope,
    others: Others,
    fields: &Fields<Steady, Clock>,
) -> Value
where
    Steady: Fn(&Arc<TorrentRow>) -> Vec<(&'static str, Value)>,
    Clock: Fn(&Arc<TorrentRow>) -> [(&'static str, Value); CLOCK_KEYS],
{
    let since = start.since().and_then(|since| {
        let since = snapshot.map_or_else(Default::default, |snapshot| snapshot.since(since));
        since
            .removed
            .map(|removed| (since.revision, since.moved, removed))
    });
    let answer = match &since {
        Some((revision, moved, removed)) => sync.changes(
            start,
            *revision,
            moved.iter().map(|row| maindata_row(row, scope)).collect(),
            removed.iter().map(|(_, hash)| hash.clone()).collect(),
            others,
            fields,
        ),
        None => Err(Box::new(others)),
    };
    answer.unwrap_or_else(|others| {
        let (revision, rows) = snapshot.map_or_default(Snapshot::every);
        let rows = rows.iter().map(|row| maindata_row(row, scope)).collect();
        sync.whole(start, revision, rows, *others, fields)
    })
}

// The client's name for a peer from the first eight bytes of its peer id
// (qBittorrent `PeerInfo::peerIdClient`): empty while the id is all zeros,
// "Unknown" when those bytes are not printable.
fn peer_id_client(peer_id: &[u8; 20]) -> String {
    if peer_id.iter().all(|byte| *byte == 0) {
        return String::new();
    }
    let head = &peer_id[..8];
    if head.iter().all(|byte| (32..=126).contains(byte)) {
        head.iter().map(|byte| char::from(*byte)).collect()
    } else {
        "Unknown".to_owned()
    }
}

// A peer's flags as the client's letters, each with what it stands for
// (qBittorrent `PeerInfo::determineFlags`).
fn peer_flags(peer: &PeerInfo) -> (String, String) {
    let flags = peer.flags;
    let transport = peer.connection.names();
    let letters = [
        (
            flags.interesting && flags.remote_choked,
            'd',
            "interested, choked by the peer",
        ),
        (
            flags.interesting && !flags.remote_choked,
            'D',
            "interested, unchoked by the peer",
        ),
        (
            flags.remote_interested && flags.choked,
            'u',
            "peer interested, choked by us",
        ),
        (
            flags.remote_interested && !flags.choked,
            'U',
            "peer interested, unchoked by us",
        ),
        (
            !flags.remote_choked && !flags.interesting,
            'K',
            "not interested, unchoked by the peer",
        ),
        (
            !flags.choked && !flags.remote_interested,
            '?',
            "peer not interested, unchoked by us",
        ),
        (flags.optimistic_unchoke, 'O', "optimistic unchoke"),
        (flags.snubbed, 'S', "snubbed"),
        (!peer.outgoing, 'I', "incoming"),
        (peer.sources.contains(PeerSourceFlag::Dht), 'H', "from DHT"),
        (peer.sources.contains(PeerSourceFlag::Pex), 'X', "from PEX"),
        (peer.sources.contains(PeerSourceFlag::Lsd), 'L', "from LSD"),
        (
            peer.connection.capabilities().encrypted || peer.encryption == Encryption::Rc4,
            'E',
            "encrypted",
        ),
        (
            peer.encryption == Encryption::HeaderOnly,
            'e',
            "encrypted handshake",
        ),
        (
            transport.qbit_flag.is_some(),
            transport.qbit_flag.unwrap_or_default(),
            transport.qbit_connection,
        ),
        (flags.holepunched, 'h', "holepunched"),
    ];
    let set: Vec<_> = letters.iter().filter(|(on, ..)| *on).collect();
    let letters = set
        .iter()
        .map(|(_, letter, _)| letter.to_string())
        .collect::<Vec<_>>()
        .join(" ");
    let described = set
        .iter()
        .map(|(_, letter, meaning)| format!("{letter} = {meaning}"))
        .collect::<Vec<_>>()
        .join("\n");
    (letters, described)
}

// One peer as `sync/torrentPeers` lists it (qBittorrent
// `SyncController::torrentPeersAction`).
fn peer_json(peer: &PeerInfo, total_bytes: u64) -> Value {
    let (flags, flags_desc) = peer_flags(peer);
    // The share of what the peer has that came from us.
    let contribution = if peer.uploaded == 0 {
        0.0
    } else {
        let total = if total_bytes == 0 {
            peer.uploaded
        } else {
            total_bytes
        } as f64;
        let have = peer.progress * total;
        peer.uploaded as f64 / if have <= 0.0 { total } else { have }
    };
    let mut row: Map = [
        ("client", json!(peer.client)),
        ("peer_id_client", json!(peer_id_client(&peer.peer_id.0))),
        ("progress", json!(peer.progress)),
        ("dl_speed", json!(peer.download_rate)),
        ("up_speed", json!(peer.upload_rate)),
        ("downloaded", json!(peer.downloaded)),
        ("uploaded", json!(peer.uploaded)),
        ("connection", json!(peer.connection.names().qbit_connection)),
        ("flags", json!(flags)),
        ("flags_desc", json!(flags_desc)),
        ("contribution", json!(contribution)),
        ("country_code", Value::Null),
        ("country", Value::Null),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value))
    .collect();
    // A peer on I2P has no address: qBittorrent names its destination
    // under `i2p_dest` and leaves `ip`, `port` and `host_name` out.
    match peer.addr.socket() {
        Some(addr) => {
            row.insert("ip", json!(addr.ip().to_string()));
            row.insert("port", json!(addr.port()));
            row.insert("host_name", json!(""));
        }
        None => {
            row.insert("i2p_dest", json!(peer.addr.to_string()));
        }
    }
    Value::Object(row)
}

async fn torrent_peers(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let Some(torrents) = &ctx.inner.torrents else {
        return not_found();
    };
    let Some(view) = found!(ctx.by_hash(params.get("hash").unwrap_or_default()).await) else {
        return not_found();
    };
    let peers = match torrents.peers(view.job_id).await {
        Ok(peers) => peers,
        Err(ActionError::NotFound(_)) => return not_found(),
        Err(error) => return internal(error),
    };
    let rid = ctx.inner.rid.fetch_add(1, Ordering::Relaxed) + 1;
    let peers: Map = peers
        .iter()
        .map(|peer| (peer.addr.to_string(), peer_json(peer, view.total_bytes)))
        .collect();
    JsonResponse(json!({
        "rid": rid,
        "full_update": true,
        "show_flags": false,
        "peers": peers,
    }))
    .into_response()
}

// `transfer/banPeers` (qBittorrent `TransferController::banPeersAction`):
// `|`-separated `ip:port`s, each IP banned from every torrent. Each joins
// the banned addresses every session filters, as qBittorrent's
// `SessionImpl::banIP` adds it to `BannedIPs`, and goes on each torrent's
// own peer list too (libtorrent `torrent::ban_peer`), saved once per
// torrent. A torrent that fails to save does not stop the others.
async fn ban_peers(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    let Some(peers) = params.get("peers") else {
        return Answer::NoPeers.response();
    };
    let ips: Vec<_> = peers
        .split('|')
        .filter_map(|peer| peer.trim().parse::<SocketAddr>().ok())
        .map(|addr| addr.ip())
        .collect();
    if ips.is_empty() {
        return ok();
    }
    // A ban reaches every torrent: none is made while only some are here.
    if let Some(torrents) = &ctx.inner.torrents
        && let Err(why) = torrents.whole()
    {
        return not_ready(why);
    }
    // Every torrent under one hold, their writes queued together. A torrent
    // that would hold more addresses the operator banned than it may
    // refuses the call before anything is banned, as refused input.
    let banned = match &ctx.inner.torrents {
        Some(torrents) => {
            let job_ids = torrents.job_ids().await;
            match torrents.ban_peers_many(&job_ids, &ips).await {
                Err(ActionError::Invalid(why)) => {
                    return text(StatusCode::BAD_REQUEST, why.to_string());
                }
                banned => banned,
            }
        }
        None => Ok(()),
    };
    if let Err(error) = ban_session_wide(ctx, &ips).await {
        return internal(error);
    }
    match banned {
        Ok(()) => ok(),
        Err(error) => internal(error),
    }
}

// qBittorrent `getFreeSpaceAtPathAction`: the bytes free on the filesystem
// holding `path`, -1 where that cannot be read.
async fn free_space(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    if let Err(response) = require(params, &["path"]) {
        return *response;
    }
    let path = Location::from_text(params.get("path").unwrap_or_default());
    let free = ctx.free_bytes(path).await;
    text(StatusCode::OK, free.to_string())
}

// qBittorrent `getDirectoryContentAction`: what an absolute directory
// holds, hidden entries left out, as paths or, with `withMetadata`, as
// entries.
async fn directory_content(ctx: &TorrentFacadeContext, params: &Params) -> Response {
    if let Err(response) = require(params, &["dirPath"]) {
        return *response;
    }
    let dir = params.get("dirPath").unwrap_or_default();
    let at = Location::from_text(dir);
    let is_whole = at.local_path().is_none_or(Path::is_absolute);
    if dir.is_empty() || dir.starts_with(':') || !is_whole {
        return Answer::DirectoryInvalid.response();
    }
    let dir = at;
    let mode = params
        .get("mode")
        .map_or(Some(ListMode::All), ListMode::from_param);
    let with_metadata = params.flag("withMetadata").unwrap_or(false);
    let storage = ctx.inner.disk_space.as_deref();
    StorageCapacity::request_read(storage, dir.clone(), move || {
        list_directory(&dir, mode, with_metadata)
    })
    .await
    .unwrap_or_else(not_answered)
}

// Which entries of a directory are listed, as qBittorrent's `mode` names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListMode {
    All,
    Dirs,
    Files,
}

impl ListMode {
    fn from_param(word: &str) -> Option<Self> {
        match word {
            "all" => Some(Self::All),
            "dirs" => Some(Self::Dirs),
            "files" => Some(Self::Files),
            _ => None,
        }
    }
}

// No `mode` is one qBittorrent does not name: refused, once the directory is
// known to be there.
fn list_directory(dir: &Location, mode: Option<ListMode>, with_metadata: bool) -> Response {
    let disk = Disk::local();
    if !disk.stat_blocking(dir).is_ok_and(|stat| stat.is_folder()) {
        return Answer::NoDirectory.response();
    }
    let (dirs, files) = match mode {
        Some(ListMode::All) => (true, true),
        Some(ListMode::Dirs) => (true, false),
        Some(ListMode::Files) => (false, true),
        None => return Answer::DirectoryMode.response(),
    };
    let since_epoch = |at: Option<std::time::SystemTime>| {
        at.and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(-1, |since| {
                i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
            })
    };
    let mut listed: Vec<(String, Value)> = Vec::new();
    for entry in disk.list_blocking(dir).into_iter().flatten().flatten() {
        let name = entry.name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        // A link is listed as what it leads to; one that leads nowhere is
        // left out, and so is one on a share, whose listing said the rest.
        let stat = match entry.told() {
            Some(told) => told,
            None => match disk.stat_blocking(&entry.at()) {
                Ok(found) => found,
                Err(_) => continue,
            },
        };
        let is_dir = stat.is_folder();
        if !((is_dir && dirs) || (stat.is_plain_file() && files)) {
            continue;
        }
        let value = if with_metadata {
            let mut fields = object([
                ("name", json!(name)),
                ("type", json!(if is_dir { "dir" } else { "file" })),
                ("creation_date", json!(since_epoch(stat.created))),
                ("last_access_date", json!(since_epoch(stat.accessed))),
                ("last_modification_date", json!(since_epoch(stat.modified))),
            ]);
            if !is_dir && let Some(fields) = fields.as_object_mut() {
                fields.insert("size", stat.len);
            }
            fields
        } else {
            json!(entry.at().to_string())
        };
        listed.push((name, value));
    }
    listed.sort_by(|(left, _), (right, _)| left.cmp(right));
    let listed: Vec<Value> = listed.into_iter().map(|(_, value)| value).collect();
    JsonResponse(listed).into_response()
}

// qBittorrent `setCookiesAction`. Weaver keeps no cookies of its own, so
// an empty jar is all a client can set.
#[cfg_attr(
    dylint_lib = "direct_json",
    allow(direct_json, reason = "the caller is told serde_json's error")
)]
fn set_cookies(params: &Params) -> Response {
    if let Err(response) = require(params, &["cookies"]) {
        return *response;
    }
    match serde_json::from_str::<Value>(params.get("cookies").unwrap_or_default().trim()) {
        Err(error) => text(StatusCode::BAD_REQUEST, error.to_string()),
        Ok(Value::Array(cookies)) if cookies.is_empty() => ok(),
        Ok(Value::Array(_)) => unavailable(Feature::CookieJar),
        Ok(_) => Answer::CookiesNotAnArray.response(),
    }
}

async fn interfaces() -> Result<Vec<DiscoveredInterface>, Box<Response>> {
    tokio::task::spawn_blocking(|| SystemInterfaceSource.interfaces())
        .await
        .map_err(internal)?
        .map_err(|error| internal(error).into())
}

// qBittorrent `networkInterfaceListAction`: each interface with an address.
async fn interface_list() -> Response {
    match interfaces().await {
        Ok(found) => {
            let list: Vec<Value> = found
                .iter()
                .filter(|iface| !iface.addresses.is_empty())
                .map(|iface| json!({ "name": iface.name, "value": iface.name }))
                .collect();
            JsonResponse(list).into_response()
        }
        Err(response) => *response,
    }
}

// qBittorrent `networkInterfaceAddressListAction`: the addresses of the
// interface `iface` names, of every interface where it names none.
async fn interface_addresses(params: &Params) -> Response {
    if let Err(response) = require(params, &["iface"]) {
        return *response;
    }
    let wanted = params.get("iface").unwrap_or_default();
    match interfaces().await {
        Ok(found) => {
            let list: Vec<String> = found
                .iter()
                .filter(|iface| wanted.is_empty() || iface.name == wanted)
                .flat_map(|iface| iface.addresses.iter())
                .map(|address| address.address.to_string())
                .collect();
            JsonResponse(list).into_response()
        }
        Err(response) => *response,
    }
}

// Move each torrent the `ids` parameter names to the folder `path` names,
// one still downloading in its incomplete folder once it is complete
// (qBittorrent `setLocationAction`, `setSavePathAction`).
async fn set_location(
    ctx: &TorrentFacadeContext,
    params: &Params,
    ids: &str,
    path: &str,
    scope: CallerScope,
) -> Response {
    let Some(location) = params
        .get(path)
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(str::to_owned)
    else {
        return Answer::SavePathEmpty.response();
    };
    // Refused before any torrent moves (`TorrentService::may_place`).
    if let Some(torrents) = &ctx.inner.torrents
        && !torrents.may_place(scope, Path::new(&location))
    {
        return forbidden();
    }
    let views = found!(ctx.named(params.get(ids).unwrap_or_default()).await);
    let Some(torrents) = &ctx.inner.torrents else {
        return ok();
    };
    // Moved one after another, then one pass and one publish for them all.
    let job_ids: Vec<JobId> = views.iter().map(|view| view.job_id).collect();
    answered(
        &views,
        torrents
            .set_location_many_as(scope, &job_ids, &location)
            .await,
    )
}

// qBittorrent `exportAction`: the torrent's metainfo as it was added. A
// torrent added by magnet whose metadata has not come has none. A web
// seed's URL can carry a secret only an Admin may read: any other key has
// the metainfo without it.
async fn export(ctx: &TorrentFacadeContext, params: &Params, scope: CallerScope) -> Response {
    let Some(torrents) = &ctx.inner.torrents else {
        return Answer::NotFound.response();
    };
    let hash = params.get("hash").unwrap_or_default();
    let Some(view) = found!(ctx.by_hash(hash).await) else {
        return Answer::NotFound.response();
    };
    let Some(metainfo) = torrents
        .support(view.job_id)
        .await
        .and_then(|support| support.metainfo)
    else {
        return Answer::ExportNoMetadata.response();
    };
    let name: String = view
        .name
        .chars()
        .filter(|c| {
            !matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') && !c.is_control()
        })
        .collect();
    let name = if name.trim().is_empty() {
        view.infohash.to_ascii_lowercase()
    } else {
        name
    };
    let metainfo = if scope.is_admin() {
        metainfo
    } else {
        // A metainfo may be large: it is read off the async threads. A task
        // that did not finish answers as a metainfo that does not parse.
        let read = tokio::task::spawn_blocking(move || {
            weaver_server_core::torrents::without_web_seed_secrets(&metainfo)
        });
        match read.await.ok().flatten() {
            Some(metainfo) => bytes::Bytes::from(metainfo),
            None => {
                return Answer::ExportUnread.response();
            }
        }
    };
    let disposition = format!("attachment; filename=\"{}.torrent\"", name.replace('"', ""));
    let mut response = (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-bittorrent")],
        metainfo,
    )
        .into_response();
    if let Ok(value) = HeaderValue::from_str(&disposition) {
        response
            .headers_mut()
            .insert(header::CONTENT_DISPOSITION, value);
    }
    response
}

// Save the global limits: `None` leaves one as it is, `Some(None)` lifts
// it.
fn requested_bandwidth(
    current: Bandwidth,
    download: Option<Option<u64>>,
    upload: Option<Option<u64>>,
) -> Result<Option<Bandwidth>, PreferenceRefused> {
    if download.is_none() && upload.is_none() {
        return Ok(None);
    }
    let limits = Bandwidth {
        download_bps: download.unwrap_or(current.download_bps),
        upload_bps: upload.unwrap_or(current.upload_bps),
        ..current
    };
    limits
        .validate()
        .map_err(|_| PreferenceRefused::LimitTooLarge)?;
    Ok(Some(limits))
}

async fn save_rates(
    ctx: &TorrentFacadeContext,
    download: Option<Option<u64>>,
    upload: Option<Option<u64>>,
) -> Response {
    let inner = &ctx.inner;
    let _guard = SETTINGS_MUTATION_GUARD.lock().await;
    let bandwidth = match requested_bandwidth(inner.config.read().await.bandwidth, download, upload)
    {
        Ok(Some(limits)) => limits,
        Ok(None) => return ok(),
        Err(refused) => return text(StatusCode::BAD_REQUEST, refused.to_string()),
    };
    match inner
        .handle
        .save_bandwidth(&inner.db, &inner.config, bandwidth)
        .await
    {
        Ok(_) => ok(),
        Err(error) => internal(error),
    }
}

// The articles of a feed the client is shown, as many as qBittorrent keeps
// by default (`RSS::Session::maxArticlesPerFeed`).
const RSS_ARTICLES: u32 = 50;
// The refresh interval of a feed added without one.
const RSS_REFRESH_SECS: u32 = 900;

// The `rss` group (qBittorrent `RSSController`). Weaver's feeds are one
// flat list: a feed's path is its name, and there are no folders. A feed's
// articles are the items Weaver has seen, each already acted on, so each
// reads as read.
async fn rss(
    ctx: &TorrentFacadeContext,
    action: RssAction,
    params: &Params,
    scope: CallerScope,
) -> Response {
    let required: &[&str] = match action {
        RssAction::AddFolder | RssAction::RemoveItem => &["path"],
        RssAction::AddFeed | RssAction::SetFeedUrl => &["url", "path"],
        RssAction::SetFeedRefreshInterval => &["path", "refreshInterval"],
        RssAction::MoveItem => &["itemPath", "destPath"],
        RssAction::MarkAsRead | RssAction::RefreshItem => &["itemPath"],
        RssAction::Items
        | RssAction::Rules
        | RssAction::MatchingArticles
        | RssAction::ExportRules
        | RssAction::SetRule
        | RssAction::ImportRules
        | RssAction::RenameRule
        | RssAction::CloneRule
        | RssAction::RemoveRule => &[],
    };
    if let Err(response) = require(params, required) {
        return *response;
    }
    // What a build without RSS feeds does not do; those stored are listed.
    let asks_a_feed = match action {
        RssAction::AddFeed
        | RssAction::SetFeedUrl
        | RssAction::SetFeedRefreshInterval
        | RssAction::RemoveItem
        | RssAction::MoveItem
        | RssAction::RefreshItem => true,
        RssAction::Items
        | RssAction::MarkAsRead
        | RssAction::AddFolder
        | RssAction::Rules
        | RssAction::MatchingArticles
        | RssAction::ExportRules
        | RssAction::SetRule
        | RssAction::ImportRules
        | RssAction::RenameRule
        | RssAction::CloneRule
        | RssAction::RemoveRule => false,
    };
    if asks_a_feed && ctx.inner.db.rss_feeds().required().is_err() {
        return unavailable(Feature::RssFeeds);
    }
    let get = |name: &str| params.get(name).unwrap_or_default();
    match action {
        RssAction::Items => rss_items(ctx, params.flag("withData").unwrap_or(false), scope).await,
        RssAction::AddFolder => unavailable(Feature::RssFolders),
        RssAction::AddFeed => add_feed(ctx, get("url"), get("path"), get("refreshInterval")).await,
        RssAction::SetFeedUrl => {
            let url = get("url").trim().to_owned();
            edit_feed(ctx, get("path"), move |feed, feeds| {
                feed_url(&url)?;
                if feeds
                    .iter()
                    .any(|other| other.id != feed.id && other.url == url)
                {
                    return Err(FeedRefusal::UrlTaken {
                        shown: redacted_tracker_url(&url),
                    });
                }
                feed.url = url;
                Ok(())
            })
            .await
        }
        RssAction::SetFeedRefreshInterval => match get("refreshInterval").trim().parse::<i64>() {
            Ok(secs) if secs >= 0 => {
                let secs = refresh_secs(secs);
                ctx.api().without_result(
                    edit_feed(ctx, get("path"), move |feed, _| {
                        feed.poll_interval_secs = secs;
                        Ok(())
                    })
                    .await,
                )
            }
            _ => Answer::RefreshInterval.response(),
        },
        RssAction::RemoveItem => remove_feed(ctx, get("path")).await,
        RssAction::MoveItem => move_feed(ctx, get("itemPath"), get("destPath")).await,
        RssAction::MarkAsRead => ok(),
        RssAction::RefreshItem => {
            let path = get("itemPath");
            if path.is_empty() {
                if ctx.inner.rss.request_background_sync().is_err() {
                    return unavailable(Feature::RssFeeds);
                }
            } else if let Ok(Some(feed)) = feed_by_name(ctx, path).await {
                let rss = ctx.inner.rss.clone();
                tokio::spawn(async move {
                    if let Err(error) = rss.run_feed_sync(feed.id).await {
                        tracing::warn!(%error, feed = feed.id, "RSS feed refresh failed");
                    }
                });
            }
            ok()
        }
        // Weaver's rules belong to one feed each and match by pattern; the
        // client's are named and span feeds.
        RssAction::Rules
        | RssAction::SetRule
        | RssAction::RenameRule
        | RssAction::CloneRule
        | RssAction::RemoveRule
        | RssAction::MatchingArticles
        | RssAction::ExportRules
        | RssAction::ImportRules => unavailable(Feature::RssRules),
    }
}

// A refresh interval as the client gives one: 0 is the default.
fn refresh_secs(secs: i64) -> u32 {
    match u32::try_from(secs) {
        Ok(0) => RSS_REFRESH_SECS,
        Ok(secs) => secs,
        Err(_) => u32::MAX,
    }
}

// Why the feeds were left as they are. A url is held as it may be shown.
#[derive(Clone, Debug, PartialEq)]
enum FeedRefusal {
    InvalidUrl { shown: String },
    UrlTaken { shown: String },
    PathTaken { path: String },
    // No feed to edit.
    NoFeed { path: String },
    // No item to move or to remove.
    NoItem { path: String },
    // The store's own, as for a feed a webhook is sent on the route of.
    Store(weaver_server_core::Refusal),
}

impl FeedRefusal {
    // Each as qBittorrent words it, with its 409.
    fn answer(self) -> Response {
        let why = match self {
            Self::InvalidUrl { shown } => format!("Invalid RSS feed URL: {shown}."),
            Self::UrlTaken { shown } => {
                format!("RSS feed with given URL already exists: {shown}.")
            }
            Self::PathTaken { path } => {
                format!("RSS item with given path already exists: {path}.")
            }
            Self::NoFeed { path } => format!("Feed doesn't exist: {path}."),
            Self::NoItem { path } => format!("Item doesn't exist: {path}."),
            Self::Store(refusal) => refusal.message,
        };
        text(StatusCode::CONFLICT, why)
    }
}

// A feed's url, which Weaver fetches over http or https.
fn feed_url(url: &str) -> Result<(), FeedRefusal> {
    match reqwest::Url::parse(url) {
        Ok(parsed) if weaver_server_core::UrlScheme::of(parsed.scheme()).is_http() => Ok(()),
        _ => Err(FeedRefusal::InvalidUrl {
            shown: redacted_tracker_url(url),
        }),
    }
}

// A feed's id as the client's item uid.
fn feed_uid(id: u32) -> String {
    format!("{{00000000-0000-0000-0000-{id:012x}}}")
}

async fn feeds(ctx: &TorrentFacadeContext) -> Result<Vec<RssFeedRow>, Box<Response>> {
    let db = ctx.inner.db.clone();
    match tokio::task::spawn_blocking(move || db.list_rss_feeds()).await {
        Ok(Ok(feeds)) => Ok(feeds),
        Ok(Err(error)) => Err(internal(error).into()),
        Err(error) => Err(internal(error).into()),
    }
}

async fn feed_by_name(
    ctx: &TorrentFacadeContext,
    name: &str,
) -> Result<Option<RssFeedRow>, Box<Response>> {
    Ok(feeds(ctx).await?.into_iter().find(|feed| feed.name == name))
}

// An article's link as a caller that is not an Admin reads it: the scheme,
// host and port of a link to a host, and only the scheme of one without a
// host, such as a magnet, whose trackers can carry a passkey.
pub(super) fn redacted_article_link(link: &str) -> String {
    match reqwest::Url::parse(link) {
        Ok(url) if url.host_str().is_none() => format!("{}:…", url.scheme()),
        _ => redacted_tracker_url(link),
    }
}

// qBittorrent `itemsAction`: the root folder, each feed by its name.
// A feed's URL, and each article's link, which is its download link, can
// carry the feed's key or a tracker's passkey; a caller that is not an
// Admin reads only their scheme, host and port.
async fn rss_items(ctx: &TorrentFacadeContext, with_data: bool, scope: CallerScope) -> Response {
    let feeds = match feeds(ctx).await {
        Ok(feeds) => feeds,
        Err(response) => return *response,
    };
    // Every feed's last articles, read at once.
    let mut seen_by_feed = HashMap::<u32, Vec<_>>::new();
    if with_data {
        let db = ctx.inner.db.clone();
        let seen = match tokio::task::spawn_blocking(move || {
            db.list_rss_seen_items_per_feed(RSS_ARTICLES)
        })
        .await
        {
            Ok(Ok(seen)) => seen,
            Ok(Err(error)) => return internal(error),
            Err(error) => return internal(error),
        };
        for article in seen {
            seen_by_feed
                .entry(article.feed_id)
                .or_default()
                .push(article);
        }
    }
    let mut root = Map::new();
    for feed in feeds {
        let mut item = Map::new();
        item.insert("uid", json!(feed_uid(feed.id)));
        let url = if scope.is_admin() {
            feed.url.clone()
        } else {
            redacted_tracker_url(&feed.url)
        };
        item.insert("url", json!(url));
        item.insert("refreshInterval", json!(feed.poll_interval_secs));
        if with_data {
            let seen = seen_by_feed.remove(&feed.id).unwrap_or_default();
            let articles: Vec<Value> = seen
                .iter()
                .map(|article| {
                    let date = article_date(article.published_at.unwrap_or(article.seen_at));
                    let url = match &article.item_url {
                        Some(url) if scope.is_admin() => url.clone(),
                        Some(url) => redacted_article_link(url),
                        None => String::new(),
                    };
                    json!({
                        "id": article.item_id,
                        "date": date,
                        "title": article.item_title,
                        "author": "",
                        "description": "",
                        "torrentURL": url,
                        "link": url,
                        "isRead": true,
                    })
                })
                .collect();
            item.insert("title", json!(feed.name));
            item.insert("lastBuildDate", json!(""));
            item.insert("isLoading", json!(false));
            item.insert("hasError", json!(feed.last_error.is_some()));
            item.insert("articles", json!(articles));
        }
        root.insert(feed.name, Value::Object(item));
    }
    JsonResponse(Value::Object(root)).into_response()
}

// Change the feeds under the network runtime's lock, which a feed's route
// is read through, and have the runtime read them again.
async fn feeds_changed<T>(
    ctx: &TorrentFacadeContext,
    change: impl FnOnce(&Database) -> Result<Result<T, FeedRefusal>, weaver_server_core::StateError>
    + Send
    + 'static,
) -> Result<T, Box<Response>>
where
    T: Send + 'static,
{
    let runtime = ctx.inner.handle.proxy_runtime();
    let _guard = match &runtime {
        Some(runtime) => Some(runtime.mutations.lock().await),
        None => None,
    };
    let db = ctx.inner.db.clone();
    let changed = match tokio::task::spawn_blocking(move || change(&db)).await {
        Ok(Ok(Ok(changed))) => changed,
        Ok(Ok(Err(refusal))) => return Err(refusal.answer().into()),
        Ok(Err(error)) => return Err(internal(error).into()),
        Err(error) => return Err(internal(error).into()),
    };
    if let Some(runtime) = &runtime
        && let Err(error) = runtime.reload().await
    {
        tracing::warn!(%error, "network runtime did not take the RSS feed change");
    }
    Ok(changed)
}

// qBittorrent `addFeedAction`: a feed named by its path, else by its url's
// scheme, host and port, as a caller below Admin may read the name and the
// url can carry the feed's key. A second feed of that host takes its id.
async fn add_feed(ctx: &TorrentFacadeContext, url: &str, path: &str, every: &str) -> Response {
    let url = url.trim().to_owned();
    let path = path.to_owned();
    if path.contains('\\') {
        return unavailable(Feature::RssFolders);
    }
    let every = refresh_secs(every.trim().parse::<i64>().unwrap_or(0).max(0));
    let added = feeds_changed(ctx, move |db| {
        if let Err(refusal) = feed_url(&url) {
            return Ok(Err(refusal));
        }
        let feeds = db.list_rss_feeds()?;
        if feeds.iter().any(|feed| feed.url == url) {
            return Ok(Err(FeedRefusal::UrlTaken {
                shown: redacted_tracker_url(&url),
            }));
        }
        let id = db.next_rss_feed_id()?;
        let name = if path.is_empty() {
            let shown = redacted_tracker_url(&url);
            match feeds.iter().any(|feed| feed.name == shown) {
                true => format!("{shown} ({id})"),
                false => shown,
            }
        } else {
            if feeds.iter().any(|feed| feed.name == path) {
                return Ok(Err(FeedRefusal::PathTaken { path }));
            }
            path
        };
        let row = RssFeedRow {
            scripts: Vec::new(),
            id,
            name,
            url,
            enabled: true,
            poll_interval_secs: every,
            username: None,
            password: None,
            default_category: None,
            default_metadata: Vec::new(),
            etag: None,
            last_modified: None,
            last_polled_at: None,
            last_success_at: None,
            last_error: None,
            last_fault: None,
            consecutive_failures: 0,
        };
        db.insert_rss_feed_with_routing(&row, None).map(Ok)
    })
    .await;
    match added {
        Ok(()) => ok(),
        Err(response) => *response,
    }
}

// Change the feed `path` names; the change sees every feed.
async fn edit_feed(
    ctx: &TorrentFacadeContext,
    path: &str,
    edit: impl FnOnce(&mut RssFeedRow, &[RssFeedRow]) -> Result<(), FeedRefusal> + Send + 'static,
) -> Response {
    let path = path.to_owned();
    let edited = feeds_changed(ctx, move |db| {
        let feeds = db.list_rss_feeds()?;
        let Some(mut feed) = feeds.iter().find(|feed| feed.name == path).cloned() else {
            return Ok(Err(FeedRefusal::NoFeed { path }));
        };
        if let Err(refusal) = edit(&mut feed, &feeds) {
            return Ok(Err(refusal));
        }
        db.update_rss_feed_with_routing(&feed, None).map(Ok)
    })
    .await;
    match edited {
        Ok(()) => ok(),
        Err(response) => *response,
    }
}

// qBittorrent `removeItemAction`.
async fn remove_feed(ctx: &TorrentFacadeContext, path: &str) -> Response {
    if path.is_empty() {
        return Answer::RssRootDeleted.response();
    }
    let path = path.to_owned();
    let removed = feeds_changed(ctx, move |db| {
        let Some(feed) = db
            .list_rss_feeds()?
            .into_iter()
            .find(|feed| feed.name == path)
        else {
            return Ok(Err(FeedRefusal::NoItem { path }));
        };
        match db.delete_rss_feed(feed.id) {
            Ok(_) => Ok(Ok(())),
            // A webhook is sent on its route.
            Err(weaver_server_core::StateError::Refused(refusal)) => {
                Ok(Err(FeedRefusal::Store(refusal)))
            }
            Err(error) => Err(error),
        }
    })
    .await;
    match removed {
        Ok(()) => ok(),
        Err(response) => *response,
    }
}

// qBittorrent `moveItemAction`: with no folders, a move is a rename.
async fn move_feed(ctx: &TorrentFacadeContext, from: &str, to: &str) -> Response {
    if from.is_empty() {
        return Answer::RssRootMoved.response();
    }
    if to.contains('\\') {
        return unavailable(Feature::RssFolders);
    }
    if to.is_empty() {
        return Refused::RssPath(to).response();
    }
    let (from, to) = (from.to_owned(), to.to_owned());
    let moved = feeds_changed(ctx, move |db| {
        let feeds = db.list_rss_feeds()?;
        let Some(mut feed) = feeds.iter().find(|feed| feed.name == from).cloned() else {
            return Ok(Err(FeedRefusal::NoItem { path: from }));
        };
        if feeds
            .iter()
            .any(|other| other.id != feed.id && other.name == to)
        {
            return Ok(Err(FeedRefusal::PathTaken { path: to }));
        }
        feed.name = to;
        db.update_rss_feed_with_routing(&feed, None).map(Ok)
    })
    .await;
    match moved {
        Ok(()) => ok(),
        Err(response) => *response,
    }
}
