// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod mutation;
mod query;
pub mod servers;
pub mod types;

pub use mutation::PostingMutation;
pub use query::PostingQuery;

use std::borrow::Cow;
use std::path::{Component, Path, PathBuf};

use graphql_turbo::{Context, ErrorExtensions, Result};
use weaver_server_core::UrlScheme;
use weaver_server_core::categories::model::CategoryConfig;
use weaver_server_core::posting::{CreateRequest, MAX_JOB_FILES, PostingError, PostingService};
use weaver_server_core::posting::{PostingRefusalCode, store::PostingCode};
use weaver_server_core::settings::SharedConfig;
use weaver_server_disk::store::{self, Disk, Location};

use types::{PostingJobInputGql, TorrentJobInputGql};
use weaver_server_api_core::auth::{graphql_error, invalid_input};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_core::posting::store::{JobPassword, PasswordPlace, UploadKind};
use weaver_server_core::torrent_create::{
    TorrentCode, TorrentCreateError, TorrentCreateService, TorrentRequest,
};

// The posting service, on or off; none when it was not built. Jobs that
// exist are read, paused, cancelled and removed while posting is off.
fn built<'a>(ctx: &'a Context<'_>) -> Option<&'a PostingService> {
    ctx.data_opt::<PostingService>()
}

// The posting service for a change only an enabled service makes (a new
// job, a resume, a plan, saved settings), refused under its code while
// posting is off or the server has no uploads.
fn required<'a>(ctx: &'a Context<'_>) -> Result<&'a PostingService> {
    let service = existing(ctx)?;
    service.check_enabled().map_err(posting_error)?;
    Ok(service)
}

// The posting service while posting is on: saved settings read empty
// while it is off.
fn on<'a>(ctx: &'a Context<'_>) -> Option<&'a PostingService> {
    built(ctx).filter(|service| service.enabled())
}

// The posting service for a change to a job that exists, refused under
// `POSTING_DISABLED` only when it was not built.
fn existing<'a>(ctx: &'a Context<'_>) -> Result<&'a PostingService> {
    built(ctx).ok_or_else(|| {
        graphql_error(
            RefusalCode::Posting(PostingRefusalCode::Job(PostingCode::Disabled)),
            "posting is switched off",
        )
    })
}

fn posting_error(error: PostingError) -> graphql_turbo::Error {
    let refused = error.servers_refused();
    let graphql = match error.code() {
        Some(code) => graphql_error(RefusalCode::Posting(code), error.to_string()),
        None => graphql_error(RefusalCode::Internal, error.to_string()),
    };
    // A refused archive password says why in `reason`.
    if let Some(refusal) = error.password_refused() {
        return graphql.extend_with(|_, extensions| extensions.set("reason", refusal.reason()));
    }
    // A refused server choice says why in `reason`, and names the server in
    // `serverId` when it names one.
    match refused {
        Some(refused) => graphql.extend_with(|_, extensions| {
            extensions.set("reason", refused.reason());
            if let Some(id) = refused.server_id() {
                extensions.set("serverId", id);
            }
        }),
        None => graphql,
    }
}

// `path` absolute with no `..`.
fn plain(path: &Path) -> bool {
    path.is_absolute()
        && !path
            .components()
            .any(|component| matches!(component, Component::ParentDir))
}

// `path` with its links resolved, as this machine names it: what is checked
// against the folders a caller may use is what is stored. Blocking.
pub(crate) fn canonical(path: &Path) -> store::Result<PathBuf> {
    let at = Disk::local().canonicalize_blocking(&Location::local(path))?;
    Ok(at.into_local()?)
}

// Whether `path` leads to a folder. Blocking.
pub(crate) fn is_folder(path: &Path) -> bool {
    Disk::local()
        .stat_blocking(&Location::local(path))
        .is_ok_and(|stat| stat.is_folder())
}

// The complete folder and the categories' folders, each canonical when it
// exists, for `may_place` over canonical paths. Blocking.
pub(crate) fn canonical_folders(
    complete_dir: PathBuf,
    categories: Vec<CategoryConfig>,
) -> (PathBuf, Vec<CategoryConfig>) {
    let complete = canonical(&complete_dir).unwrap_or(complete_dir);
    let categories = categories
        .into_iter()
        .map(|mut category| {
            if let Some(dest) = category.dest_dir.as_deref().filter(|dir| !dir.is_empty())
                && let Ok(canon) = canonical(Path::new(dest))
                && let Some(canon) = canon.to_str()
            {
                category.dest_dir = Some(canon.to_owned());
            }
            category
        })
        .collect();
    (complete, categories)
}

// Why a job's base folder or an input is refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
enum PlacementRefusal {
    #[error("baseDir must be an absolute path with no '..'")]
    BaseDirNotPlain,
    #[error("baseDir does not exist or is not a directory")]
    NoBaseDir,
    #[error("an input's folder does not exist")]
    NoInputFolder,
    // By the input as it was named.
    #[error("input {0:?} is not inside baseDir with no '..'")]
    OutsideAsNamed(String),
    // Once links are followed.
    #[error("an input is not inside baseDir")]
    OutsideBaseDir,
    #[error("baseDir is outside the allowed download folders")]
    NotAllowed,
}

impl PlacementRefusal {
    fn error(&self) -> graphql_turbo::Error {
        match self {
            Self::NotAllowed => graphql_error(RefusalCode::Forbidden, self.to_string()),
            Self::BaseDirNotPlain
            | Self::NoBaseDir
            | Self::NoInputFolder
            | Self::OutsideAsNamed(_)
            | Self::OutsideBaseDir => invalid_input(self.to_string()),
        }
    }
}

// The base folder and inputs of a job whose folder `base` is on a share,
// the folder checked as a local one is. A share names a place one way, so
// the locations are compared as they are; a link below the base folder is
// refused when the job is planned.
async fn on_a_share(
    base: Location,
    inputs: &[String],
    caller: weaver_server_core::auth::CallerScope,
    complete_dir: &str,
    categories: &[CategoryConfig],
) -> Result<(PathBuf, Vec<PathBuf>)> {
    let mut placed = Vec::with_capacity(inputs.len());
    for raw in inputs {
        let named = Location::from_text(raw);
        let below = if named.share_key().is_some() {
            named.strip_prefix(&base)
        } else {
            let named = Path::new(raw);
            named
                .components()
                .all(|part| matches!(part, Component::Normal(_) | Component::CurDir))
                .then_some(Cow::Borrowed(named))
        };
        // A name that is all `.` parts is the base folder.
        placed.push(
            below
                .ok_or_else(|| PlacementRefusal::OutsideAsNamed(raw.clone()).error())?
                .components()
                .filter(|part| !matches!(part, Component::CurDir))
                .collect(),
        );
    }
    let allowed = caller.is_admin()
        || caller.can_control()
            && std::iter::once(complete_dir)
                .chain(
                    categories
                        .iter()
                        .filter_map(|category| category.dest_dir.as_deref())
                        .filter(|folder| !folder.is_empty()),
                )
                .any(|folder| base.lies_in(&Location::from_text(folder)));
    let shown = PathBuf::from(base.to_string());
    let found = Disk::local().stat(base).await;
    if !found.is_ok_and(|stat| stat.is_folder()) {
        return Err(PlacementRefusal::NoBaseDir.error());
    }
    if !allowed {
        return Err(PlacementRefusal::NotAllowed.error());
    }
    Ok((shown, placed))
}

// The job `input` asks for, its folders checked the way an existing-folder
// download is: the base folder must lie inside a folder the caller may
// place downloads in (`may_place`, over the canonical folders), and every
// input inside the base folder. Paths are handed on canonical.
async fn request_of(ctx: &Context<'_>, input: PostingJobInputGql) -> Result<CreateRequest> {
    if input.inputs.len() > MAX_JOB_FILES {
        return Err(invalid_input(format!(
            "a posting job takes at most {MAX_JOB_FILES} inputs"
        )));
    }
    let caller = *ctx.data::<weaver_server_core::auth::CallerScope>()?;
    let (complete_dir, categories) = {
        let config = ctx.data::<SharedConfig>()?.read().await;
        (config.complete_dir(), config.categories.clone())
    };
    let base = Location::from_text(input.base_dir.trim());
    let (base, inputs) = if base.share_key().is_some() {
        on_a_share(base, &input.inputs, caller, &complete_dir, &categories).await?
    } else {
        on_this_machine(
            input.base_dir.trim(),
            &input.inputs,
            caller,
            PathBuf::from(complete_dir),
            categories,
        )
        .await?
    };
    Ok(CreateRequest {
        name: input.name,
        base_dir: base,
        inputs,
        profile: input.profile,
        overrides: input.overrides.map(Into::into).unwrap_or_default(),
        tags: input.tags,
        servers: input.servers,
        password: input.archive_password.map(|text| JobPassword {
            text,
            place: match input.password_in_nzb {
                true => PasswordPlace::InNzb,
                false => PasswordPlace::Apart,
            },
        }),
    })
}

// The canonical base folder and inputs of a job whose folder is on this
// machine, checked for `request_of`.
async fn on_this_machine(
    base: &str,
    named: &[String],
    caller: weaver_server_core::auth::CallerScope,
    complete_dir: PathBuf,
    categories: Vec<CategoryConfig>,
) -> Result<(PathBuf, Vec<PathBuf>)> {
    let base = PathBuf::from(base);
    if !plain(&base) {
        return Err(PlacementRefusal::BaseDirNotPlain.error());
    }
    let mut inputs = Vec::with_capacity(named.len());
    for raw in named {
        let path = PathBuf::from(raw);
        let path = if path.is_absolute() {
            path
        } else {
            base.join(path)
        };
        if !plain(&path) || !path.starts_with(&base) {
            return Err(PlacementRefusal::OutsideAsNamed(raw.clone()).error());
        }
        inputs.push(path);
    }
    let checked = tokio::task::spawn_blocking(move || {
        let folder = canonical(&base)
            .ok()
            .filter(|path| is_folder(path))
            .ok_or(PlacementRefusal::NoBaseDir)?;
        let (complete, categories) = canonical_folders(complete_dir, categories);
        // Each input by its canonical folder and its own name: a link named
        // as an input is left for the walk, which refuses it.
        let mut placed = Vec::with_capacity(inputs.len());
        for path in inputs {
            let path = match (path.parent(), path.file_name()) {
                (Some(parent), Some(name)) if path != base => canonical(parent)
                    .map(|parent| parent.join(name))
                    .map_err(|_| PlacementRefusal::NoInputFolder)?,
                _ => folder.clone(),
            };
            if !path.starts_with(&folder) {
                return Err(PlacementRefusal::OutsideBaseDir);
            }
            placed.push(path);
        }
        Ok((folder, complete, categories, placed))
    })
    .await
    .map_err(|error| {
        graphql_error(
            RefusalCode::Internal,
            format!("posting folder check failed: {error}"),
        )
    })?;
    let (base, complete, categories, inputs) = checked.map_err(|refusal| refusal.error())?;
    if !weaver_server_core::categories::model::may_place(caller, &base, &complete, &categories) {
        return Err(PlacementRefusal::NotAllowed.error());
    }
    Ok((base, inputs))
}

// The torrent creation service, on or off; none when it was not built.
fn creator<'a>(ctx: &'a Context<'_>) -> Option<&'a TorrentCreateService> {
    ctx.data_opt::<TorrentCreateService>()
}

// The torrent creation service for a change to a torrent job that exists,
// refused under `TORRENTS_DISABLED` only when it was not built.
fn existing_creator<'a>(ctx: &'a Context<'_>) -> Result<&'a TorrentCreateService> {
    creator(ctx).ok_or_else(|| {
        graphql_error(
            RefusalCode::Torrent(TorrentCode::TorrentsDisabled),
            "torrents are switched off",
        )
    })
}

fn torrent_error(error: TorrentCreateError) -> graphql_turbo::Error {
    match error.code() {
        Some(code) => graphql_error(RefusalCode::Torrent(code), error.to_string()),
        None => graphql_error(RefusalCode::Internal, error.to_string()),
    }
}

// Whether job `id` is a torrent job; false for a usenet job and for one
// that does not exist, which the posting path answers.
async fn is_torrent_job(service: &PostingService, id: u64) -> Result<bool> {
    Ok(service
        .job(id)
        .await
        .map_err(posting_error)?
        .is_some_and(|row| row.kind == UploadKind::Torrent))
}

// Why a torrent job's source is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceRefusal {
    // Not absolute, or with a `..`.
    NotPlain,
    // Nothing the path lies in.
    NoFolder,
    // Missing or unreadable, inside the folders the caller may use.
    Missing,
    // Missing or unreadable anywhere else.
    MissingOutside,
    Outside,
    // One of the allowed folders itself.
    AllowedFolder,
    // The check itself did not finish.
    CheckFailed,
}

impl SourceRefusal {
    pub const fn code(self) -> RefusalCode {
        match self {
            Self::NotPlain | Self::NoFolder | Self::Missing | Self::MissingOutside => {
                RefusalCode::InvalidInput
            }
            Self::Outside | Self::AllowedFolder => RefusalCode::Forbidden,
            Self::CheckFailed => RefusalCode::Internal,
        }
    }

    pub const fn message(self) -> &'static str {
        match self {
            Self::NotPlain => "sourcePath must be an absolute path with no '..'",
            Self::NoFolder => "sourcePath must name a file or folder inside a folder",
            Self::Missing | Self::MissingOutside => "sourcePath does not exist or cannot be read",
            Self::Outside => "sourcePath is outside the allowed download folders",
            Self::AllowedFolder => {
                "sourcePath is an allowed download folder itself; name a file or folder inside one"
            }
            Self::CheckFailed => "the torrent source check failed",
        }
    }
}

impl From<SourceRefusal> for graphql_turbo::Error {
    fn from(refusal: SourceRefusal) -> Self {
        graphql_error(refusal.code(), refusal.message())
    }
}

// `path`, which does not open, under its nearest folder that does, made
// canonical, the rest of its names after it. None when no folder above it
// opens. Blocking.
fn missing_placed(path: &Path) -> Option<PathBuf> {
    let mut rest = Vec::new();
    let mut at = path;
    loop {
        rest.push(at.file_name()?.to_owned());
        at = at.parent()?;
        if let Ok(mut placed) = canonical(at) {
            placed.extend(rest.iter().rev());
            return Some(placed);
        }
    }
}

// A torrent source as the disk places it: canonical, or under its nearest
// folder that is when it does not open (`found` false), with the folders
// downloads go in, canonical too.
struct LocatedSource {
    source: PathBuf,
    parent: PathBuf,
    found: bool,
    complete: PathBuf,
    categories: Vec<CategoryConfig>,
}

impl LocatedSource {
    async fn of(
        config: &SharedConfig,
        source: PathBuf,
    ) -> std::result::Result<Self, SourceRefusal> {
        let (complete_dir, categories) = {
            let config = config.read().await;
            (
                PathBuf::from(config.complete_dir()),
                config.categories.clone(),
            )
        };
        tokio::task::spawn_blocking(move || {
            let (complete, categories) = canonical_folders(complete_dir, categories);
            let (source, found) = match canonical(&source) {
                Ok(source) => (source, true),
                // Missing or unreadable: placed where its nearest existing
                // folder is, so the allowed folders are checked all the same.
                Err(_) => (
                    missing_placed(&source).ok_or(SourceRefusal::MissingOutside)?,
                    false,
                ),
            };
            let parent = source
                .parent()
                .ok_or(SourceRefusal::NoFolder)?
                .to_path_buf();
            Ok(Self {
                source,
                parent,
                found,
                complete,
                categories,
            })
        })
        .await
        .map_err(|_| SourceRefusal::CheckFailed)?
    }

    // Whether `caller` may place downloads at `path` (`may_place`).
    fn allowed(&self, caller: weaver_server_core::auth::CallerScope, path: &Path) -> bool {
        weaver_server_core::categories::model::may_place(
            caller,
            path,
            &self.complete,
            &self.categories,
        )
    }
}

// A torrent job's source as `raw` names it, checked the way an
// existing-folder download is: absolute with no `..`, made canonical, and it
// and the folder it lies in (the save path a seed of it is added at) inside
// a folder `caller` may place downloads in (`may_place`, over the canonical
// folders). A source that is one of those folders itself is refused for a
// caller that is not an admin, as its save path lies outside them. A source
// that does not exist, or cannot be read, inside those folders is
// `Missing`; elsewhere it is `MissingOutside`.
pub async fn placed_torrent_source(
    caller: weaver_server_core::auth::CallerScope,
    config: &SharedConfig,
    raw: &str,
) -> std::result::Result<PathBuf, SourceRefusal> {
    let source = PathBuf::from(raw.trim());
    if !plain(&source) {
        return Err(SourceRefusal::NotPlain);
    }
    let located = LocatedSource::of(config, source).await?;
    let source_allowed = located.allowed(caller, &located.source);
    let parent_allowed = located.allowed(caller, &located.parent);
    if !located.found {
        // Inside the allowed folders it is missing; outside them, or an
        // allowed folder itself, it is refused as it always was.
        return Err(match source_allowed && parent_allowed {
            true => SourceRefusal::Missing,
            false => SourceRefusal::MissingOutside,
        });
    }
    if !source_allowed {
        return Err(SourceRefusal::Outside);
    }
    if !parent_allowed {
        return Err(SourceRefusal::AllowedFolder);
    }
    Ok(located.source)
}

// Refuse `caller` a seeding of the torrent job whose source is `source`
// unless it could have made the job itself: the rule of
// `placed_torrent_source`, over a source the job already holds, there or
// not. An admin may seed from anywhere.
async fn may_seed_source(ctx: &Context<'_>, source: String) -> Result<()> {
    let caller = *ctx.data::<weaver_server_core::auth::CallerScope>()?;
    if caller.is_admin() {
        return Ok(());
    }
    let located = LocatedSource::of(ctx.data::<SharedConfig>()?, PathBuf::from(source)).await?;
    if located.allowed(caller, &located.source) && located.allowed(caller, &located.parent) {
        return Ok(());
    }
    Err(graphql_error(
        RefusalCode::Forbidden,
        "the job's source is outside the allowed download folders",
    ))
}

// A created torrent is added with no category, so it seeds on the route
// its add resolves: that of the tracker rule its trackers fall under when
// the rule routes its torrents, else the default torrent route
// (`TorrentSettings::scope`). I2P-only creation needs that route to end in
// an I2P profile. With no trackers yet, the creator offers I2P when any
// route a created torrent can take ends in one.
async fn i2p_available(ctx: &Context<'_>, trackers: Option<&[Vec<String>]>) -> Result<bool> {
    Ok(i2p_reach(ctx, trackers).await?.0)
}

// Whether the route a created torrent announcing to `trackers` seeds on
// ends in an I2P profile, and whether one it ends in carries datagrams
// (the built-in router's), as UDP trackers on I2P need.
async fn i2p_reach(ctx: &Context<'_>, trackers: Option<&[Vec<String>]>) -> Result<(bool, bool)> {
    use weaver_server_core::settings::model::TrackerRules;
    use weaver_server_core::settings::repository::SettingsRepositoryQueries;
    use weaver_server_core::torrents::service::TorrentSettings;

    let runtime = weaver_server_api_shared::routes::runtime(ctx)?;
    let settings = TorrentSettings::of(&*ctx.data::<SharedConfig>()?.read().await);
    let db = ctx.data::<weaver_server_core::Database>()?.clone();
    let rules = weaver_server_api_core::observability::spawn_blocking_with(
        move || db.list_tracker_rules(),
        weaver_server_api_core::observability::state_error,
    )
    .await?;
    let scopes = created_scopes(&settings, &TrackerRules::new(rules), trackers);
    let network = &runtime.network;
    Ok((
        scopes
            .iter()
            .any(|scope| network.torrent_route_reaches_i2p(*scope)),
        scopes
            .iter()
            .any(|scope| network.torrent_route_carries_i2p_datagrams(*scope)),
    ))
}

/// Why an I2P-only torrent was refused with `INVALID_INPUT`, given under
/// `reason`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum I2pOnlyRefusal {
    /// No tracker, too many, a web seed, or a tracker that is not an I2P
    /// tracker over HTTP or UDP.
    Trackers,
    /// An HTTPS tracker on I2P, which no I2P route announces to.
    Https,
    /// The route the torrent seeds on ends in no I2P proxy.
    NoI2p,
    /// A UDP tracker on I2P, and the route's I2P is an external router,
    /// which carries no datagrams.
    NoDatagrams,
}

impl I2pOnlyRefusal {
    // The stable reason a caller decides on, beside the error's code.
    const fn reason(self) -> &'static str {
        match self {
            Self::Trackers => "I2P_ONLY_TRACKERS",
            Self::Https => "I2P_HTTPS_TRACKER",
            Self::NoI2p => "I2P_UNAVAILABLE",
            Self::NoDatagrams => "I2P_UDP_UNSUPPORTED",
        }
    }

    fn into_graphql(self) -> graphql_turbo::Error {
        use graphql_turbo::ErrorExtensions;
        let message = match self {
            Self::Trackers => "Specify only I2P trackers over HTTP or UDP, with no web seeds.",
            Self::Https => "HTTPS trackers on I2P are not supported; use HTTP or UDP.",
            Self::NoI2p => "Enable an I2P proxy on the route this torrent seeds on.",
            Self::NoDatagrams => {
                "UDP trackers on I2P need the built-in I2P router on the route this torrent seeds on."
            }
        };
        graphql_error(RefusalCode::InvalidInput, message)
            .extend_with(|_, extensions| extensions.set("reason", self.reason()))
    }
}

/// What the trackers of an I2P-only torrent need of the route's I2P.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct I2pNeeds {
    /// One is a UDP tracker, announced to over datagrams.
    datagrams: bool,
}

// The scopes a created torrent announcing to `trackers` may seed under:
// the one its add resolves, or with no trackers every one it can.
fn created_scopes(
    settings: &weaver_server_core::torrents::service::TorrentSettings,
    rules: &weaver_server_core::settings::model::TrackerRules,
    trackers: Option<&[Vec<String>]>,
) -> Vec<weaver_server_core::proxies::TorrentScope> {
    match trackers {
        Some(trackers) => vec![settings.scope(
            None,
            rules.rule_for(trackers.iter().flatten().map(String::as_str)),
        )],
        None => std::iter::once(weaver_server_core::proxies::TorrentScope::Default)
            .chain(rules.iter().map(|rule| settings.scope(None, Some(rule))))
            .collect(),
    }
}

// Whether `trackers` and `web_seeds` make an I2P-only torrent: I2P
// trackers over HTTP or UDP, as the torrent engine announces to them, and
// no web seed. An HTTPS tracker on I2P is refused: the engine announces to
// none on any route.
fn i2p_only(trackers: &[Vec<String>], web_seeds: &[String]) -> Result<I2pNeeds, I2pOnlyRefusal> {
    use I2pOnlyRefusal::{Https, Trackers};
    if trackers.is_empty() || trackers.len() > 256 || !web_seeds.is_empty() {
        return Err(Trackers);
    }
    let mut count = 0;
    let mut needs = I2pNeeds { datagrams: false };
    for tracker in trackers.iter().flatten() {
        count += 1;
        if count > 256 || tracker.len() > 8192 {
            return Err(Trackers);
        }
        let Ok(url) = reqwest::Url::parse(tracker) else {
            return Err(Trackers);
        };
        if !url.username().is_empty() || url.password().is_some() {
            return Err(Trackers);
        }
        let Some(host) = url.host_str() else {
            return Err(Trackers);
        };
        if let Some(hash) = host.strip_suffix(".b32.i2p") {
            if hash.len() != 52
                || !hash
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || (b'2'..=b'7').contains(&c))
                || !hash.ends_with(['a', 'q'])
            {
                return Err(Trackers);
            }
        } else if weaver_i2p_router::names::normalize(host).is_err() {
            return Err(Trackers);
        }
        match UrlScheme::of(url.scheme()) {
            UrlScheme::Http => {}
            UrlScheme::Udp => needs.datagrams = true,
            UrlScheme::Https => return Err(Https),
            UrlScheme::Ftp
            | UrlScheme::File
            | UrlScheme::Magnet
            | UrlScheme::Ws
            | UrlScheme::Wss
            | UrlScheme::Other => return Err(Trackers),
        }
    }
    match count {
        0 => Err(Trackers),
        _ => Ok(needs),
    }
}

// Whether the route the torrent seeds on carries what its I2P trackers
// need.
fn i2p_carried(needs: I2pNeeds, (reaches, datagrams): (bool, bool)) -> Result<(), I2pOnlyRefusal> {
    match (reaches, needs.datagrams && !datagrams) {
        (false, _) => Err(I2pOnlyRefusal::NoI2p),
        (true, true) => Err(I2pOnlyRefusal::NoDatagrams),
        (true, false) => Ok(()),
    }
}

// The torrent job `input` asks for, its source placed
// (`placed_torrent_source`).
async fn torrent_request_of(
    ctx: &Context<'_>,
    input: TorrentJobInputGql,
) -> Result<TorrentRequest> {
    let caller = *ctx.data::<weaver_server_core::auth::CallerScope>()?;
    // A missing source is refused here, early, as any other bad input.
    let source =
        placed_torrent_source(caller, ctx.data::<SharedConfig>()?, &input.source_path).await?;
    let mut request = TorrentRequest::new(source);
    request.name = input.name.filter(|name| !name.trim().is_empty());
    if let Some(format) = input.format {
        request.format = format.into();
    }
    request.piece_length = input.piece_length;
    request.private = input.private;
    request.ignore_dotfiles = input.ignore_dotfiles;
    if let Some(start_seeding) = input.start_seeding {
        request.start_seeding = start_seeding;
    }
    request.trackers = input
        .trackers
        .into_iter()
        .map(|tier| {
            tier.into_iter()
                .map(|url| url.trim().to_owned())
                .filter(|url| !url.is_empty())
                .collect::<Vec<_>>()
        })
        .filter(|tier| !tier.is_empty())
        .collect();
    request.web_seeds = input
        .web_seeds
        .into_iter()
        .map(|url| url.trim().to_owned())
        .filter(|url| !url.is_empty())
        .collect();
    if input.i2p_only {
        let needs = i2p_only(&request.trackers, &request.web_seeds)
            .map_err(I2pOnlyRefusal::into_graphql)?;
        i2p_carried(needs, i2p_reach(ctx, Some(&request.trackers)).await?)
            .map_err(I2pOnlyRefusal::into_graphql)?;
    }
    request.comment = input.comment.filter(|text| !text.is_empty());
    request.source = input.source.filter(|text| !text.is_empty());
    request.tags = input.tags;
    Ok(request)
}

#[test]
fn i2p_creation_requires_exclusively_i2p_trackers() {
    use I2pOnlyRefusal::{Https, Trackers};
    let valid = "http://tracker.i2p/announce";
    let address = format!("http://{}.b32.i2p/announce", "a".repeat(52));
    let trackers = vec![vec![valid.into()], vec![address]];
    let streams = I2pNeeds { datagrams: false };
    assert_eq!(i2p_only(&trackers, &[]), Ok(streams));
    assert_eq!(i2p_only(&[], &[]), Err(Trackers));
    assert_eq!(
        i2p_only(&trackers, &["http://example.org/".into()]),
        Err(Trackers)
    );
    // A UDP tracker on I2P is one, announced to over datagrams.
    for url in ["udp://tracker.i2p/", "udp://tracker.i2p:6969/announce"] {
        assert_eq!(
            i2p_only(&[vec![valid.into()], vec![url.into()]], &[]),
            Ok(I2pNeeds { datagrams: true })
        );
    }
    for (url, refused) in [
        ("http://tracker.i2p.example/", Trackers),
        ("http://tracker.i2p@example.org/", Trackers),
        ("udp://tracker.example.org:6969/", Trackers),
        ("wss://tracker.i2p/", Trackers),
        ("http://bad.b32.i2p/", Trackers),
        ("https://tracker.i2p/announce", Https),
        ("https://example.org/announce", Trackers),
    ] {
        assert_eq!(
            i2p_only(&[vec![valid.into()], vec![url.into()]], &[]),
            Err(refused),
            "{url}"
        );
    }
}

// A route with no I2P carries no I2P tracker; one whose I2P is an external
// router carries HTTP trackers on I2P and no UDP one.
#[test]
fn i2p_creation_needs_datagrams_for_a_udp_tracker() {
    use I2pOnlyRefusal::{NoDatagrams, NoI2p};
    let (http, udp) = (I2pNeeds { datagrams: false }, I2pNeeds { datagrams: true });
    assert_eq!(i2p_carried(http, (false, false)), Err(NoI2p));
    assert_eq!(i2p_carried(udp, (false, false)), Err(NoI2p));
    assert_eq!(i2p_carried(http, (true, false)), Ok(()));
    assert_eq!(i2p_carried(udp, (true, false)), Err(NoDatagrams));
    assert_eq!(i2p_carried(udp, (true, true)), Ok(()));
    let refused = I2pOnlyRefusal::NoDatagrams.into_graphql();
    let extensions = refused.extensions();
    assert_eq!(
        extensions.get("code"),
        Some(&graphql_turbo::Value::from("INVALID_INPUT"))
    );
    assert_eq!(
        extensions.get("reason"),
        Some(&graphql_turbo::Value::from("I2P_UDP_UNSUPPORTED"))
    );
}

#[tokio::test]
async fn i2p_creation_needs_the_torrent_route_to_end_in_i2p() {
    use graphql_turbo::{EmptyMutation, EmptySubscription, Schema};
    use weaver_server_core::settings::model::{TrackerRule, TrackerRules};
    use weaver_server_core::settings::repository::SettingsRepositoryQueries;
    use weaver_server_core::settings::service::SettingsServiceQueries;
    use weaver_server_core::torrents::service::TorrentSettings;
    use weaver_server_core::{
        Database, SchedulerHandle,
        auth::CallerScope,
        jobs::handle::SharedPipelineState,
        operations::metrics::PipelineMetrics,
        proxies::{
            Consumer, LegPath, ProxyProfile, ProxyRuntime, RouteLeg, RoutingPolicy, Rung,
            SYSTEM_EGRESS_ID, TorrentScope,
        },
    };
    use weaver_server_db::persistence::encryption::EncryptionKey;

    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(EncryptionKey::generate());
    let settings = db.load_config().unwrap();
    let shared: SharedConfig = std::sync::Arc::new(tokio::sync::RwLock::new(settings.clone()));
    let runtime = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let handle = SchedulerHandle::new(
        tokio::sync::broadcast::channel(1).0,
        SharedPipelineState::new(PipelineMetrics::new(), Vec::new()),
    );
    handle.set_proxy_runtime(runtime.clone());
    let schema = Schema::build(query::PostingQuery, EmptyMutation, EmptySubscription)
        .data(handle)
        .data(CallerScope::Admin)
        .data(shared)
        .data(db.clone())
        .finish()
        .unwrap();
    let available = || async {
        let answer = schema.execute("{i2pTorrentAvailable}").await;
        assert!(answer.errors.is_empty(), "{:?}", answer.errors);
        serde_json::to_value(&answer.data).unwrap()["i2pTorrentAvailable"]
            .as_bool()
            .unwrap()
    };
    let network = &runtime.network;
    let mut config = network.configuration.read().unwrap().clone();
    let profile: ProxyProfile = weaver_json::from_value(weaver_json::json!({
        "id": 5, "name": "i2p", "kind": "I2p", "enabled": true,
        "host": "127.0.0.1", "port": 7656, "tunnel_addresses": [],
        "peer_public_key": null, "mtu": 1420, "keepalive_seconds": null,
        "timeout_seconds": 30, "host_key_fingerprint": null, "revision": 1
    }))
    .unwrap();
    config.profiles.insert(5, profile);
    network.apply_configuration(config.clone()).unwrap();
    // An enabled I2P profile that no torrent route uses offers nothing.
    assert!(!available().await);
    assert!(!network.torrent_route_reaches_i2p(TorrentScope::Default));

    let through_i2p = || RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: SYSTEM_EGRESS_ID,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![Rung::Proxy { id: 5 }],
                direct_fallback: false,
            },
        }],
        ..Default::default()
    };
    // A tracker rule that routes its torrents through I2P: a created torrent
    // announcing to its tracker seeds there, though the default route does
    // not reach I2P.
    let rule = db
        .insert_tracker_rule(
            &TrackerRule {
                name: "postman".into(),
                host_patterns: vec!["tracker.i2p".into()],
                torrent_route: true,
                ..Default::default()
            },
            0,
        )
        .unwrap();
    let consumer = Consumer::Torrent(TorrentScope::TrackerRule(rule.id));
    config.consumers.insert(consumer);
    config.policies.insert(consumer, through_i2p());
    network.apply_configuration(config.clone()).unwrap();
    assert!(!network.torrent_route_reaches_i2p(TorrentScope::Default));
    assert!(available().await);
    let rules = TrackerRules::new(db.list_tracker_rules().unwrap());
    let reaches = |trackers: &[Vec<String>]| {
        created_scopes(&TorrentSettings::of(&settings), &rules, Some(trackers))
            .into_iter()
            .any(|scope| network.torrent_route_reaches_i2p(scope))
    };
    assert!(reaches(&[vec!["http://tracker.i2p/a".into()]]));
    assert!(!reaches(&[vec!["http://other.i2p/a".into()]]));
    // The profile's router is an external one: its leg carries no
    // datagrams, the built-in router's does.
    let rule_scope = TorrentScope::TrackerRule(rule.id);
    assert!(!network.torrent_route_carries_i2p_datagrams(rule_scope));
    config.profiles.get_mut(&5).unwrap().i2p_mode = weaver_server_core::proxies::I2pMode::BuiltIn;
    network.apply_configuration(config.clone()).unwrap();
    assert!(network.torrent_route_carries_i2p_datagrams(rule_scope));
    assert!(!network.torrent_route_carries_i2p_datagrams(TorrentScope::Default));
    config.profiles.get_mut(&5).unwrap().i2p_mode = weaver_server_core::proxies::I2pMode::External;
    network.apply_configuration(config.clone()).unwrap();
    config
        .policies
        .remove(&Consumer::Torrent(TorrentScope::TrackerRule(rule.id)));
    network.apply_configuration(config.clone()).unwrap();
    assert!(!available().await);
    assert!(!reaches(&[vec!["http://tracker.i2p/a".into()]]));

    let consumer = Consumer::Torrent(TorrentScope::Default);
    config.consumers.insert(consumer);
    config.policies.insert(consumer, through_i2p());
    network.apply_configuration(config.clone()).unwrap();
    assert!(available().await);
    config.profiles.get_mut(&5).unwrap().enabled = false;
    network.apply_configuration(config).unwrap();
    assert!(!available().await);
    runtime.stop_all().await;
}
