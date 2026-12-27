// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use chrono::{DateTime, Utc};
use graphql_turbo::{
    ComplexObject, Context, Enum, InputObject, OneofObject, Result, SimpleObject, Upload,
};
use weaver_server_core::auth::CallerScope;
use weaver_server_core::jobs::handle::HoldOrigin;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::proxies::{TorrentRouteFault, TorrentScope};
use weaver_server_core::settings::Seeding;
use weaver_server_core::torrents::net::Exposure;
use weaver_server_core::torrents::service::{
    FilesPage, ScheduleSeeding, SeedingLevels, TorrentRoute, TorrentView, updates::TorrentChanges,
};
use weaver_server_core::torrents::sessions::TorrentRouteReason;
use weaver_server_core::torrents::sessions::{PortMapped, PortmapProtocol, PortmapTransport};
use weaver_server_core::torrents::status::{self, Stated};
use weaver_server_core::torrents::store::LinkedFault;
use weaver_server_core::torrents::{
    ConnectionKind, Encryption, FetchPhase, FilePriority, NamedBy, PeerInfo, PeerSourceFlag,
    TorrentState, TorrentTracker, TorrentVersion, TrackerI2pCause, TrackerStatus, UnpackCause,
    UnpackEnd, UnpackResult, UnpackedFile, redacted_tracker_url,
};

use super::cross_seed::{
    CrossSeedLinkGql, CrossSeedOriginGql, CrossSeedPageGql, CrossSeedSourceKindGql,
};
use crate::auth::{AdminGuard, graphql_error};
use crate::jobs::types::{decode_offset_cursor, encode_offset_cursor, ms_to_datetime};
use crate::networking::ResolvedBy;
use crate::observability::with_timed_config_read;
use crate::refusal_code::RefusalCode;
use crate::settings::types::{
    SeedTimeCountingGql, SeedingActionGql, SeedingGoalModeGql, SeedingPolicyInput,
    SeedingPolicySettings, SettingLevelGql,
};
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::torrents::model::CrossSeedSourceKind;

/// What a torrent is doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentState")]
pub enum TorrentStateGql {
    /// Waiting in the queue.
    Queued,
    /// Fetching its metadata.
    FetchingMetadata,
    /// Checking the pieces on disk.
    CheckingFiles,
    /// Downloading.
    Downloading,
    /// Downloading, with nothing arriving.
    Stalled,
    /// Complete and seeding.
    Seeding,
    /// Paused.
    Paused,
    /// Stopped, its seeding over.
    Stopped,
    /// Moving its files.
    Moving,
    /// Waiting for the certificate its SSL torrent needs.
    NeedsCertificate,
    /// Checking its saved resume data.
    CheckingResumeData,
    /// Held: its files are missing from disk.
    FilesMissing,
}

impl From<TorrentState> for TorrentStateGql {
    fn from(state: TorrentState) -> Self {
        match state {
            TorrentState::Queued => Self::Queued,
            TorrentState::FetchingMetadata => Self::FetchingMetadata,
            TorrentState::CheckingFiles => Self::CheckingFiles,
            TorrentState::Downloading => Self::Downloading,
            TorrentState::Stalled => Self::Stalled,
            TorrentState::Seeding => Self::Seeding,
            TorrentState::Paused => Self::Paused,
            TorrentState::Stopped => Self::Stopped,
            TorrentState::Moving => Self::Moving,
            TorrentState::NeedsCertificate => Self::NeedsCertificate,
            TorrentState::CheckingResumeData => Self::CheckingResumeData,
            TorrentState::FilesMissing => Self::FilesMissing,
        }
    }
}

/// Which hashes verify a torrent's pieces.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentVersion")]
pub enum TorrentVersionGql {
    /// SHA-1 piece hashes.
    V1,
    /// SHA-256 merkle trees.
    V2,
    /// Both.
    Hybrid,
}

impl From<TorrentVersion> for TorrentVersionGql {
    fn from(version: TorrentVersion) -> Self {
        match version {
            TorrentVersion::V1 => Self::V1,
            TorrentVersion::V2 => Self::V2,
            TorrentVersion::Hybrid => Self::Hybrid,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
/// How announcing to a tracker went.
#[graphql(name = "TorrentTrackerStatus")]
pub enum TrackerStatusGql {
    /// Not announced to yet.
    NotContacted,
    /// Its last announce was answered.
    Working,
    /// Its last announce failed.
    NotWorking,
    /// It answered its last announce with an error.
    TrackerError,
    /// It could not be reached.
    Unreachable,
    /// It is not announced to.
    Disabled,
    /// It is listed and never announced to: the torrent's route speaks no
    /// protocol for its URL, such as HTTPS to a tracker on I2P, or UDP to
    /// one over an external I2P router.
    Unsupported,
}

/// Why the last announce to a tracker on I2P failed, as the torrent's I2P
/// router answered it: one value per thing to do about it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentTrackerI2pCause")]
pub enum TrackerI2pCauseGql {
    /// The tracker was not found on I2P, or did not answer: it is offline,
    /// or not yet published.
    TrackerUnreached,
    /// The tracker's lease set is of a type, or has keys, the router does
    /// not use, or failed verification.
    TrackerIncompatible,
    /// The router has no tunnels to look the tracker up through.
    NoTunnels,
    /// The router knows no destination by the tracker's name.
    NameUnknown,
    /// The tracker's host is not an I2P name.
    NameInvalid,
    /// The route's I2P session is still opening.
    SessionStarting,
    /// No I2P session is up on the route.
    NoSession,
    /// The I2P router is not running, stopped, or is stopping.
    RouterStopped,
    /// The I2P router failed to start, or to take new settings.
    RouterFailed,
    /// The I2P router cannot start: it has no bootstrap sources.
    RouterNeedsSources,
    RouterNeedsDns,
    /// The I2P router cannot start: its bootstrap sources are invalid.
    RouterInvalidSources,
    /// The I2P router cannot start: bootstrapping failed.
    RouterBootstrapFailed,
    /// The I2P router cannot start: its identity cannot be read.
    RouterUnreadableIdentity,
    /// The I2P router cannot start: it has no transport to use.
    RouterNoTransport,
    /// The I2P router cannot start: its storage is unavailable.
    RouterStorage,
    /// The I2P router has no room for another stream, lookup, garlic
    /// session or peer record.
    RouterFull,
    /// The I2P router's name table is full.
    NamesFull,
    /// The datagram port the tracker's requests use is bound already.
    PortInUse,
    /// The I2P router does not take the session's settings.
    SessionSettings,
    /// The random source failed.
    RandomUnavailable,
    /// The route's I2P router does not do UDP to a tracker.
    UdpUnsupported,
    /// HTTPS to a tracker on I2P is not supported.
    HttpsUnsupported,
    /// A request was past the largest datagram the session sends.
    DatagramTooLarge,
    /// The external router's SAM bridge could not be reached, or its
    /// connection failed.
    SamUnreachable,
    /// The external router's SAM bridge refused, or broke its protocol.
    SamError,
}

impl From<TrackerI2pCause> for TrackerI2pCauseGql {
    fn from(cause: TrackerI2pCause) -> Self {
        match cause {
            TrackerI2pCause::TrackerUnreached => Self::TrackerUnreached,
            TrackerI2pCause::TrackerIncompatible => Self::TrackerIncompatible,
            TrackerI2pCause::NoTunnels => Self::NoTunnels,
            TrackerI2pCause::NameUnknown => Self::NameUnknown,
            TrackerI2pCause::NameInvalid => Self::NameInvalid,
            TrackerI2pCause::SessionStarting => Self::SessionStarting,
            TrackerI2pCause::NoSession => Self::NoSession,
            TrackerI2pCause::RouterStopped => Self::RouterStopped,
            TrackerI2pCause::RouterFailed => Self::RouterFailed,
            TrackerI2pCause::RouterNeedsSources => Self::RouterNeedsSources,
            TrackerI2pCause::RouterNeedsDns => Self::RouterNeedsDns,
            TrackerI2pCause::RouterInvalidSources => Self::RouterInvalidSources,
            TrackerI2pCause::RouterBootstrapFailed => Self::RouterBootstrapFailed,
            TrackerI2pCause::RouterUnreadableIdentity => Self::RouterUnreadableIdentity,
            TrackerI2pCause::RouterNoTransport => Self::RouterNoTransport,
            TrackerI2pCause::RouterStorage => Self::RouterStorage,
            TrackerI2pCause::RouterFull => Self::RouterFull,
            TrackerI2pCause::NamesFull => Self::NamesFull,
            TrackerI2pCause::PortInUse => Self::PortInUse,
            TrackerI2pCause::SessionSettings => Self::SessionSettings,
            TrackerI2pCause::RandomUnavailable => Self::RandomUnavailable,
            TrackerI2pCause::UdpUnsupported => Self::UdpUnsupported,
            TrackerI2pCause::HttpsUnsupported => Self::HttpsUnsupported,
            TrackerI2pCause::DatagramTooLarge => Self::DatagramTooLarge,
            TrackerI2pCause::SamUnreachable => Self::SamUnreachable,
            TrackerI2pCause::SamError => Self::SamError,
        }
    }
}

impl From<TrackerStatus> for TrackerStatusGql {
    fn from(status: TrackerStatus) -> Self {
        match status {
            TrackerStatus::NotContacted => Self::NotContacted,
            TrackerStatus::Working => Self::Working,
            TrackerStatus::NotWorking => Self::NotWorking,
            TrackerStatus::TrackerError => Self::TrackerError,
            TrackerStatus::Unreachable => Self::Unreachable,
            TrackerStatus::Disabled => Self::Disabled,
            TrackerStatus::Unsupported => Self::Unsupported,
        }
    }
}

/// The level each of a torrent's seeding terms comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject)]
#[graphql(name = "TorrentSeedingLevels")]
pub struct SeedingLevelsGql {
    /// The level the ratio goal comes from.
    pub ratio_goal: SettingLevelGql,
    /// The level the seeding time goal comes from.
    pub seed_time_goal_minutes: SettingLevelGql,
    /// The level the inactive time goal comes from.
    pub inactive_goal_minutes: SettingLevelGql,
    /// The level the goal mode comes from.
    pub mode: SettingLevelGql,
    /// The level the action at the goal comes from.
    pub action: SettingLevelGql,
    /// The level the way seeding time is counted comes from.
    pub seed_time_counting: SettingLevelGql,
    /// The level the upload cap comes from.
    pub upload_cap: SettingLevelGql,
}

impl From<SeedingLevels> for SeedingLevelsGql {
    fn from(levels: SeedingLevels) -> Self {
        Self {
            ratio_goal: levels.ratio_goal.into(),
            seed_time_goal_minutes: levels.seed_time_goal_minutes.into(),
            inactive_goal_minutes: levels.inactive_goal_minutes.into(),
            mode: levels.mode.into(),
            action: levels.action.into(),
            seed_time_counting: levels.seed_time_counting.into(),
            upload_cap: levels.upload_cap.into(),
        }
    }
}

/// The seeding terms a torrent is held to, each resolved over its levels.
#[derive(Clone, Copy, Debug, PartialEq, SimpleObject)]
#[graphql(name = "TorrentSeedingTerms")]
pub struct SeedingTermsGql {
    /// The share ratio to reach; absent is none.
    pub ratio_goal: Option<f64>,
    /// The minutes to seed; absent is none.
    pub seed_time_goal_minutes: Option<u32>,
    /// The minutes without upload after which the goal is met; absent is
    /// none.
    pub inactive_goal_minutes: Option<u32>,
    /// Whether any goal or every goal must be met.
    pub mode: SeedingGoalModeGql,
    /// What is done once the goal is met.
    pub action: SeedingActionGql,
    /// How seeding time is counted.
    pub seed_time_counting: SeedTimeCountingGql,
    /// The upload cap in bytes per second; absent is none.
    pub upload_cap: Option<u64>,
    /// The level each term comes from.
    pub levels: SeedingLevelsGql,
}

impl SeedingTermsGql {
    fn of(seeding: Seeding, upload_cap: Option<u64>, levels: SeedingLevels) -> Self {
        Self {
            ratio_goal: seeding.ratio_goal,
            seed_time_goal_minutes: seeding.seed_time_goal_minutes,
            inactive_goal_minutes: seeding.inactive_goal_minutes,
            mode: seeding.mode.into(),
            action: seeding.action.into(),
            seed_time_counting: seeding.seed_time_counting.into(),
            upload_cap,
            levels: levels.into(),
        }
    }
}

/// The torrents the schedule's pause leaves seeding under one tracker rule.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentScheduleSeeding")]
pub struct ScheduleSeedingGql {
    /// The tracker rule's id.
    pub rule_id: u32,
    /// The rule's name.
    pub name: String,
    /// How many torrents the rule keeps seeding.
    pub torrents: u32,
}

impl From<ScheduleSeeding> for ScheduleSeedingGql {
    fn from(seeding: ScheduleSeeding) -> Self {
        Self {
            rule_id: seeding.rule_id,
            name: seeding.name,
            torrents: seeding.torrents,
        }
    }
}

/// What runs on a torrent route.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentRouteScope")]
pub enum TorrentRouteScopeGql {
    /// The route torrents take when nothing else names one.
    Default,
    /// A category's route.
    Category,
    /// A tracker rule's route.
    TrackerRule,
}

/// A scope that runs on a torrent route: the default, or a category or
/// tracker rule.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentRouteUse", complex)]
pub struct TorrentRouteUseGql {
    /// What kind of scope it is.
    pub scope: TorrentRouteScopeGql,
    /// The category's or tracker rule's name; null for the default.
    pub name: Option<String>,
    #[graphql(skip)]
    pub of: TorrentScope,
}

#[ComplexObject]
impl TorrentRouteUseGql {
    /// The category, when the scope is a category's: read from the settings
    /// in memory, only when selected.
    #[graphql(guard = "AdminGuard")]
    async fn category(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Option<crate::categories::types::Category>> {
        let TorrentScope::Category(id) = self.of else {
            return Ok(None);
        };
        let config = ctx.data::<SharedConfig>()?;
        Ok(
            with_timed_config_read(config, "torrents.route_use.category", |cfg| {
                cfg.categories
                    .iter()
                    .find(|category| category.id == id)
                    .map(crate::categories::types::Category::from)
            })
            .await,
        )
    }

    /// The tracker rule, when the scope is a tracker rule's: read from the
    /// rules the torrent service holds in memory, only when selected.
    #[graphql(guard = "AdminGuard")]
    async fn tracker_rule(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Option<crate::settings::types::TrackerRule>> {
        let TorrentScope::TrackerRule(id) = self.of else {
            return Ok(None);
        };
        Ok(super::service(ctx)?.tracker_rule(id).map(Into::into))
    }
}

impl From<(TorrentScope, Option<String>)> for TorrentRouteUseGql {
    fn from((of, name): (TorrentScope, Option<String>)) -> Self {
        let scope = match of {
            TorrentScope::Default => TorrentRouteScopeGql::Default,
            TorrentScope::Category(_) => TorrentRouteScopeGql::Category,
            TorrentScope::TrackerRule(_) => TorrentRouteScopeGql::TrackerRule,
        };
        Self { scope, name, of }
    }
}

/// What asked a gateway for a port mapping.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentPortMapper")]
pub enum PortMapperGql {
    /// UPnP.
    Upnp,
    /// NAT-PMP.
    NatPmp,
    /// PCP from a global IPv6 address.
    #[graphql(name = "PCP_IPV_6")]
    PcpIpv6,
}

/// The protocol a port mapping forwards.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentPortMapProtocol")]
pub enum PortMapProtocolGql {
    /// TCP.
    Tcp,
    /// UDP.
    Udp,
}

/// Where a port mapping stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentPortMappingState")]
pub enum TorrentPortMappingStateGql {
    /// The gateway forwards the external port.
    Mapped,
    /// The last request to the gateway for it failed, whether to map or to
    /// remove; `error` says which.
    Failed,
    /// Not mapped: removed on close, or closed by the gateway.
    Removed,
}

impl TorrentPortMappingStateGql {
    /// The state a gateway's last word on a mapping gives it.
    pub fn of(external_port: Option<u16>, error: Option<&str>) -> Self {
        match (external_port, error) {
            (Some(_), _) => Self::Mapped,
            (None, Some(_)) => Self::Failed,
            (None, None) => Self::Removed,
        }
    }
}

/// A gateway's last word on one port mapping.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentPortMapping")]
pub struct TorrentPortMappingGql {
    /// Where the mapping stands.
    pub state: TorrentPortMappingStateGql,
    /// What asked for the mapping.
    pub mapper: PortMapperGql,
    /// The protocol it forwards.
    pub protocol: PortMapProtocolGql,
    /// The port it forwards to.
    pub local_port: u16,
    /// The port the gateway forwards; none once the mapping failed or was
    /// removed.
    pub external_port: Option<u16>,
    /// The gateway's external address, when it told a public one. A gateway
    /// inside a tunnel may tell the tunnel's own private address: not shown.
    pub gateway_address: Option<String>,
    /// The gateway's error, when the mapping failed.
    pub error: Option<String>,
}

impl From<PortMapped> for TorrentPortMappingGql {
    fn from(mapped: PortMapped) -> Self {
        let error = mapped.error.as_ref().map(ToString::to_string);
        Self {
            state: TorrentPortMappingStateGql::of(mapped.external_port, error.as_deref()),
            mapper: match mapped.transport {
                PortmapTransport::Upnp => PortMapperGql::Upnp,
                PortmapTransport::NatPmp => PortMapperGql::NatPmp,
                PortmapTransport::PcpIpv6 => PortMapperGql::PcpIpv6,
            },
            protocol: match mapped.protocol {
                PortmapProtocol::Tcp => PortMapProtocolGql::Tcp,
                PortmapProtocol::Udp => PortMapProtocolGql::Udp,
            },
            local_port: mapped.local_port,
            external_port: mapped.external_port,
            gateway_address: mapped.public_ip().map(|ip| ip.to_string()),
            error,
        }
    }
}

/// What a torrent session shows the trackers and peers it reaches.
#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
#[graphql(name = "TorrentExposure")]
pub struct TorrentExposureGql {
    /// Who resolves the names the session looks up.
    pub resolved_by: Option<ResolvedBy>,
    /// The address a tracker sees; none until one is known.
    pub address: Option<String>,
    /// The port announced; null when none is.
    pub announced_port: Option<u16>,
    /// Whether peers can connect in.
    pub inbound: bool,
    /// Whether UDP trackers are announced to.
    pub udp_trackers: bool,
    /// Whether the DHT runs.
    pub dht: bool,
    /// Whether uTP runs.
    pub utp: bool,
}

impl From<Exposure> for TorrentExposureGql {
    fn from(exposure: Exposure) -> Self {
        Self {
            resolved_by: exposure.resolved_by.map(Into::into),
            address: exposure.address.map(|ip| ip.to_string()),
            announced_port: (exposure.announced_port != 0).then_some(exposure.announced_port),
            inbound: exposure.inbound,
            udp_trackers: exposure.udp_trackers,
            dht: exposure.dht,
            utp: exposure.utp,
        }
    }
}

/// A torrent route and whether peers can reach its session.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentRoute")]
pub struct TorrentRouteGql {
    /// The route's key.
    pub key: String,
    /// The scopes that run on it.
    pub scopes: Vec<TorrentRouteUseGql>,
    /// Whether its session is open.
    pub open: bool,
    /// The address its session listens on, TCP's, and uTP's when `utp`.
    pub listen_address: Option<String>,
    /// Whether its session runs uTP.
    pub utp: bool,
    /// Its session's port mappings.
    pub mappings: Vec<TorrentPortMappingGql>,
    /// Its address as the internet sees it.
    pub external_addresses: Vec<String>,
    /// Why its session is closed: held closed, its leg down, or not opened
    /// as nothing has asked it to open. None while open.
    pub reason: Option<TorrentRouteReasonGql>,
    /// The cause behind `reason`, as the server logged it, when there is one.
    pub detail: Option<String>,
    /// Who resolves the names its sessions look up.
    pub resolved_by: Option<ResolvedBy>,
    /// What its session shows trackers and peers, while open.
    pub exposure: Option<TorrentExposureGql>,
}

/// Why a torrent is in its state, as the server states it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentStateReason")]
pub enum TorrentStateReasonGql {
    /// Kept from starting for room on its disk, as a usenet job waits.
    DiskSpace,
    /// Kept from starting by a disk that never holds what it has left to
    /// fetch, as a usenet job is.
    DiskTooSmall,
    /// A write found no room: it fetches nothing and keeps seeding.
    DiskFull,
    /// Stopped once its seeding goal was met.
    GoalMet,
    /// Held in the queue by the operator's pause.
    HeldManual,
    /// Held in the queue by the schedule.
    HeldScheduled,
    /// Held in the queue while a speed test runs.
    HeldSpeedTest,
    /// Held in the queue while the device is off Wi-Fi.
    HeldWifi,
    /// Fetching its metadata from its trackers.
    FetchTrackers,
    /// Fetching its metadata from its trackers, the DHT and local discovery.
    FetchDiscovery,
    /// Fetching its metadata, with no peers named that may serve it.
    FetchWaiting,
    /// Stopped, as the bytes of a file it wants could not be copied to that
    /// file. `stateDetail` says why.
    CopyFailed,
    /// Stopped, as its files are another torrent's too, which it never
    /// writes: one no longer matches it, or a piece would have to be
    /// written. `stateDetail` says which.
    LinkedFiles,
    /// Stopped, as another torrent has a file this one has to write, with
    /// what may be other content: nothing is written to it. `stateDetail`
    /// names the other torrent.
    ListedFiles,
    /// Writing nothing until it is known whether another torrent has its
    /// files: it fetches nothing and keeps seeding.
    ListersUnknown,
}

impl From<Stated> for TorrentStateReasonGql {
    fn from(stated: Stated) -> Self {
        match stated {
            Stated::DiskSpace => Self::DiskSpace,
            Stated::DiskTooSmall => Self::DiskTooSmall,
            Stated::DiskFull => Self::DiskFull,
            Stated::GoalMet => Self::GoalMet,
            Stated::Held(HoldOrigin::Manual) => Self::HeldManual,
            Stated::Held(HoldOrigin::Scheduled) => Self::HeldScheduled,
            Stated::Held(HoldOrigin::SpeedTest) => Self::HeldSpeedTest,
            Stated::Held(HoldOrigin::Wifi) => Self::HeldWifi,
            Stated::Fetching(FetchPhase::Trackers) => Self::FetchTrackers,
            Stated::Fetching(FetchPhase::Discovery) => Self::FetchDiscovery,
            Stated::Fetching(FetchPhase::Waiting) => Self::FetchWaiting,
            Stated::CopyFailed => Self::CopyFailed,
            Stated::Linked(LinkedFault::ListedByAnother { .. }) => Self::ListedFiles,
            Stated::Linked(LinkedFault::Write | LinkedFault::Changed { .. }) => Self::LinkedFiles,
            Stated::ListersUnknown => Self::ListersUnknown,
        }
    }
}

/// Why a torrent route's session is unavailable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentRouteReason")]
pub enum TorrentRouteReasonGql {
    /// Nothing has asked its session to open.
    NotAskedToOpen,
    /// Its leg is down.
    LegDown,
    /// Its leg is not configured.
    LegMissing,
    /// Its leg was taken away.
    LegRevoked,
    /// Its egress quota is spent.
    QuotaSilenced,
    /// Torrents are turned off.
    TorrentsDisabled,
    /// Its route's legs cannot carry it.
    TorrentRouteLegs,
    /// Its route has more exits than a torrent route may.
    TorrentRouteExits,
    /// Its leg failed to open.
    LegOpenFailed,
    /// Its session's state directory could not be made.
    StateDirectoryFailed,
    /// Its listen port is not free.
    ListenPortUnavailable,
    /// Its listen port could not be bound.
    ListenPortBindFailed,
    /// Its session's saved state could not be read.
    SessionStateUnreadable,
    /// Its session could not be built.
    SessionBuildFailed,
    /// uTP could not start on it.
    UtpUnavailable,
    /// Its blocklist could not be loaded.
    BlocklistFailed,
    /// The most sessions are open.
    SessionLimit,
    /// Its session is opening.
    Opening,
}

impl From<TorrentRouteReason> for TorrentRouteReasonGql {
    fn from(reason: TorrentRouteReason) -> Self {
        match reason {
            TorrentRouteReason::NotAskedToOpen => Self::NotAskedToOpen,
            TorrentRouteReason::LegDown => Self::LegDown,
            TorrentRouteReason::LegMissing => Self::LegMissing,
            TorrentRouteReason::LegRevoked => Self::LegRevoked,
            TorrentRouteReason::QuotaSilenced => Self::QuotaSilenced,
            TorrentRouteReason::TorrentsDisabled => Self::TorrentsDisabled,
            TorrentRouteReason::RouteBroken(fault) => match fault {
                TorrentRouteFault::Legs => Self::TorrentRouteLegs,
                TorrentRouteFault::Exits => Self::TorrentRouteExits,
            },
            TorrentRouteReason::LegOpenFailed => Self::LegOpenFailed,
            TorrentRouteReason::StateDirectoryFailed => Self::StateDirectoryFailed,
            TorrentRouteReason::ListenPortUnavailable => Self::ListenPortUnavailable,
            TorrentRouteReason::ListenPortBindFailed => Self::ListenPortBindFailed,
            TorrentRouteReason::SessionStateUnreadable => Self::SessionStateUnreadable,
            TorrentRouteReason::SessionBuildFailed => Self::SessionBuildFailed,
            TorrentRouteReason::UtpUnavailable => Self::UtpUnavailable,
            TorrentRouteReason::BlocklistFailed => Self::BlocklistFailed,
            TorrentRouteReason::SessionLimit => Self::SessionLimit,
            TorrentRouteReason::Opening => Self::Opening,
        }
    }
}

impl From<TorrentRoute> for TorrentRouteGql {
    fn from(route: TorrentRoute) -> Self {
        let reason = route.down.or_else(|| match &route.session {
            Some(session) => session.held.clone(),
            None => Some(TorrentRouteReason::NotAskedToOpen.into()),
        });
        // A previous session can outlive the route becoming unavailable.
        let session = route.session.filter(|_| reason.is_none());
        let detail = reason
            .as_ref()
            .and_then(|failure| failure.detail.as_ref().map(ToString::to_string))
            .filter(|detail| !detail.is_empty());
        let reason = reason.map(|failure| failure.reason.into());
        Self {
            key: route.key.as_str().to_owned(),
            scopes: route.scopes.into_iter().map(Into::into).collect(),
            open: session.is_some(),
            listen_address: session
                .as_ref()
                .and_then(|session| session.listen)
                .map(|addr| addr.to_string()),
            utp: session.as_ref().is_some_and(|session| session.utp),
            mappings: session.as_ref().map_or_default(|session| {
                session.mappings.iter().cloned().map(Into::into).collect()
            }),
            exposure: session
                .as_ref()
                .and_then(|session| session.exposure)
                .map(Into::into),
            external_addresses: session.map_or_default(|session| {
                session.external.iter().map(ToString::to_string).collect()
            }),
            reason,
            detail,
            resolved_by: route.names.map(Into::into),
        }
    }
}

/// How eagerly a torrent file is fetched: qBittorrent's four levels. An
/// ignored file is not fetched; padding is always ignored.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentFilePriority")]
pub enum TorrentFilePriorityGql {
    /// Not fetched.
    Ignored,
    /// Fetched at the normal level.
    Normal,
    /// Fetched before normal files.
    High,
    /// Fetched before every other file.
    Maximum,
}

impl From<FilePriority> for TorrentFilePriorityGql {
    fn from(priority: FilePriority) -> Self {
        match priority {
            FilePriority::Ignored => Self::Ignored,
            FilePriority::Normal => Self::Normal,
            FilePriority::High => Self::High,
            FilePriority::Maximum => Self::Maximum,
        }
    }
}

impl From<TorrentFilePriorityGql> for FilePriority {
    fn from(priority: TorrentFilePriorityGql) -> Self {
        match priority {
            TorrentFilePriorityGql::Ignored => Self::Ignored,
            TorrentFilePriorityGql::Normal => Self::Normal,
            TorrentFilePriorityGql::High => Self::High,
            TorrentFilePriorityGql::Maximum => Self::Maximum,
        }
    }
}

/// A file's level, by its index in the torrent.
#[derive(Debug, InputObject)]
#[graphql(name = "TorrentFilePriorityInput")]
pub struct TorrentFilePriorityInputGql {
    /// The file's index in the torrent.
    pub index: u32,
    /// The level to give it.
    pub priority: TorrentFilePriorityGql,
}

/// One file of a torrent.
#[derive(Clone, Debug, PartialEq, SimpleObject)]
#[graphql(name = "TorrentFile")]
pub struct TorrentFileGql {
    /// Its index in the torrent.
    pub index: u32,
    /// Its path inside the torrent: the one an operator gave it, else its
    /// metainfo's.
    pub path: String,
    /// Its path inside the torrent as its metainfo gives it.
    pub original_path: String,
    /// Its length in bytes.
    pub length: u64,
    /// Whether the file is fetched at all: its level is above ignored.
    pub selected: bool,
    /// Its level.
    pub priority: TorrentFilePriorityGql,
    /// The share of the file in hand, from 0 to 1.
    pub progress: f64,
}

/// One tracker of a torrent, with how announcing to it went.
#[derive(Clone, SimpleObject)]
#[graphql(name = "TorrentTracker", complex)]
pub struct TorrentTrackerGql {
    /// Its tier: trackers of a lower tier are tried first.
    pub tier: u32,
    #[graphql(skip)]
    pub url: String,
    /// Who named it.
    pub source: TrackerSourceGql,
    /// How announcing to it went.
    pub status: TrackerStatusGql,
    /// An announce to it is in flight.
    pub updating: bool,
    /// What it said in its last answer, when it said anything.
    pub message: Option<String>,
    #[graphql(skip)]
    pub i2p_cause: Option<TrackerI2pCause>,
    /// The seeds it last counted.
    pub seeders: Option<u32>,
    /// The leechers it last counted.
    pub leechers: Option<u32>,
    /// The completed downloads it last counted.
    pub completed_downloads: Option<u32>,
    /// The peers its last answer named.
    pub announced_peers: Option<u32>,
    /// Announces to it that failed in a row.
    pub fails: u32,
    /// When it was last announced to.
    pub last_announce_at: Option<DateTime<Utc>>,
    /// When it is next announced to.
    pub next_announce_at: Option<DateTime<Utc>>,
    /// The earliest the tracker takes the next announce.
    pub min_announce_at: Option<DateTime<Utc>>,
    /// Who resolves its host; none for an address.
    pub resolved_by: Option<ResolvedBy>,
}

impl std::fmt::Debug for TorrentTrackerGql {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TorrentTracker")
            .field("url", &format_args!("{}", redacted_tracker_url(&self.url)))
            .field("i2p_cause", &self.i2p_cause)
            .finish_non_exhaustive()
    }
}

impl From<TorrentTracker> for TorrentTrackerGql {
    fn from(tracker: TorrentTracker) -> Self {
        Self {
            tier: tracker.tier,
            url: tracker.url,
            source: tracker.named_by.into(),
            status: tracker.status.into(),
            updating: tracker.updating,
            message: tracker.message,
            i2p_cause: tracker.i2p_cause,
            seeders: tracker.seeders,
            leechers: tracker.leechers,
            completed_downloads: tracker.downloaded,
            announced_peers: tracker.peers,
            fails: tracker.fails,
            last_announce_at: tracker.last_announce_ms.map(ms_to_datetime),
            next_announce_at: tracker.next_announce_ms.map(ms_to_datetime),
            min_announce_at: tracker.min_announce_ms.map(ms_to_datetime),
            resolved_by: tracker.resolved_by.map(Into::into),
        }
    }
}

#[ComplexObject]
impl TorrentTrackerGql {
    /// The tracker's whole URL to a caller that may change trackers;
    /// its scheme, host and port to one that only reads.
    async fn url(&self, ctx: &Context<'_>) -> Result<String> {
        Ok(if ctx.data::<CallerScope>()?.can_control() {
            self.url.clone()
        } else {
            redacted_tracker_url(&self.url)
        })
    }
    /// Why its last announce failed, when the torrent's I2P router
    /// answered the failure; null for any other outcome.
    #[graphql(name = "i2pCause")]
    async fn i2p_cause(&self) -> Option<TrackerI2pCauseGql> {
        self.i2p_cause.map(Into::into)
    }
}

/// Who named a tracker.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentTrackerSource")]
pub enum TrackerSourceGql {
    /// The torrent's metainfo or magnet link.
    Torrent,
    /// The operator.
    Operator,
}

impl From<NamedBy> for TrackerSourceGql {
    fn from(named_by: NamedBy) -> Self {
        match named_by {
            NamedBy::Torrent => Self::Torrent,
            NamedBy::Operator => Self::Operator,
        }
    }
}

/// A tracker in a torrent's list, by tier.
#[derive(Clone, InputObject)]
#[graphql(name = "TorrentTrackerInput")]
pub struct TorrentTrackerInput {
    /// Its tier: trackers of a lower tier are tried first.
    pub tier: u32,
    /// Its announce URL.
    pub url: String,
}

impl std::fmt::Debug for TorrentTrackerInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&redacted_tracker_url(&self.url))
    }
}

/// How a torrent's unpacking came out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentUnpackResult")]
pub enum TorrentUnpackResultGql {
    /// Everything it would deliver is beside the torrent's files.
    Whole,
    /// Some of it is; the reason says what is short.
    Part,
    /// Nothing usable was delivered.
    Failed,
    /// The unpacking refused the torrent's files.
    Refused,
}

impl From<UnpackResult> for TorrentUnpackResultGql {
    fn from(result: UnpackResult) -> Self {
        match result {
            UnpackResult::Whole => Self::Whole,
            UnpackResult::Part => Self::Part,
            UnpackResult::Failed => Self::Failed,
            UnpackResult::Refused => Self::Refused,
        }
    }
}

/// Why a torrent's unpacking came out short, as a code.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentUnpackReason")]
pub enum TorrentUnpackReasonGql {
    /// The unpacking refused the torrent's files before it ended.
    Refused,
    /// It delivered no usable file whole.
    NothingDelivered,
    /// What it made was not all placed beside the torrent's files.
    NotPlaced,
    /// It delivered in part.
    DeliveredInPart,
    /// Files it made were removed for an unwanted extension.
    UnwantedRemoved,
    /// A file it made with an unwanted extension could not be removed.
    UnwantedNotRemoved,
}

impl From<UnpackCause> for TorrentUnpackReasonGql {
    fn from(cause: UnpackCause) -> Self {
        match cause {
            UnpackCause::Refused => Self::Refused,
            UnpackCause::NothingDelivered => Self::NothingDelivered,
            UnpackCause::NotPlaced => Self::NotPlaced,
            UnpackCause::DeliveredInPart => Self::DeliveredInPart,
            UnpackCause::UnwantedRemoved => Self::UnwantedRemoved,
            UnpackCause::UnwantedNotRemoved => Self::UnwantedNotRemoved,
        }
    }
}

/// The unpacked files a page holds when `first` is not given.
pub const DEFAULT_UNPACKED_FILE_PAGE: usize = 100;
/// The most unpacked files a page holds.
pub const MAX_UNPACKED_FILE_PAGE: usize = 1000;
/// The files a torrent's file page holds when `first` is not given.
pub const DEFAULT_FILE_PAGE: usize = 200;
/// The most files a torrent's file page holds.
pub const MAX_FILE_PAGE: usize = 1000;

/// A torrent's unpacking, once over. It is the unpacking's own: the
/// torrent's state, history and counters never read it.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentUnpacking", complex)]
pub struct TorrentUnpackingGql {
    #[graphql(skip)]
    pub id: u64,
    /// How it came out.
    pub result: TorrentUnpackResultGql,
    /// Why it is short of whole.
    pub reason: Option<String>,
    /// Why it is short of whole, as a code; absent for a whole unpacking,
    /// and for one that ended before the code was kept.
    pub reason_code: Option<TorrentUnpackReasonGql>,
}

#[ComplexObject]
impl TorrentUnpackingGql {
    /// One page of the files it placed beside the torrent's own, in the
    /// order it placed them: the `first` after the offset cursor `after`,
    /// 100 when not given and at most 1000. Read on `torrent(id)` only; a
    /// file no longer on disk is left out of its page.
    async fn files(
        &self,
        ctx: &Context<'_>,
        first: Option<u32>,
        after: Option<String>,
    ) -> Result<TorrentUnpackedFilePageGql> {
        let (offset, limit) = page_args(
            first,
            after.as_deref(),
            DEFAULT_UNPACKED_FILE_PAGE,
            MAX_UNPACKED_FILE_PAGE,
        )?;
        let (files, more) = super::service(ctx)?
            .unpacked_files_page(JobId(self.id), offset, limit)
            .await
            .map_err(super::mutation::action_error)?;
        Ok(TorrentUnpackedFilePageGql {
            items: files.into_iter().map(Into::into).collect(),
            next_cursor: (limit > 0 && more).then(|| encode_offset_cursor(offset + limit)),
        })
    }
}

/// One page of the files a torrent's unpacking placed.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentUnpackedFilePage")]
pub struct TorrentUnpackedFilePageGql {
    /// The page's files.
    pub items: Vec<TorrentUnpackedFileGql>,
    /// The `after` that asks for the next page; null on the last page.
    pub next_cursor: Option<String>,
}

/// A file a torrent's unpacking placed beside the torrent's own: no piece
/// of the torrent, so it has no index, level or progress of its own.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentUnpackedFile")]
pub struct TorrentUnpackedFileGql {
    /// Its path beside the torrent's files.
    pub path: String,
    /// Its length in bytes.
    pub length: u64,
}

impl From<UnpackedFile> for TorrentUnpackedFileGql {
    fn from(file: UnpackedFile) -> Self {
        Self {
            path: file.name,
            length: file.length,
        }
    }
}

/// One page of a torrent's files, in file-index order.
#[derive(Clone, Debug, PartialEq, SimpleObject)]
#[graphql(name = "TorrentFilePage")]
pub struct TorrentFilePageGql {
    /// The page's files.
    pub items: Vec<TorrentFileGql>,
    /// How many files the torrent has.
    pub total_count: u64,
    /// The `after` that asks for the next page; null on the last page.
    pub next_cursor: Option<String>,
}

impl TorrentFilePageGql {
    /// The page of `page`'s files after `offset`, at most `limit` of them.
    pub fn of(page: FilesPage, offset: usize, limit: usize) -> Self {
        let items = page
            .files
            .into_iter()
            .map(|(file, progress)| TorrentFileGql {
                index: file.index,
                selected: file.selected(),
                original_path: file.original.unwrap_or_else(|| file.path.clone()),
                path: file.path,
                length: file.length,
                priority: file.priority.into(),
                progress,
            })
            .collect();
        Self {
            items,
            total_count: page.total as u64,
            next_cursor: (limit > 0 && offset.saturating_add(limit) < page.total)
                .then(|| encode_offset_cursor(offset + limit)),
        }
    }
}

// A page's offset and size from its arguments: `first` defaults to
// `default` and is at most `max`.
pub(crate) fn page_args(
    first: Option<u32>,
    after: Option<&str>,
    default: usize,
    max: usize,
) -> Result<(usize, usize)> {
    let offset = decode_offset_cursor(after)
        .map_err(|refused| graphql_error(RefusalCode::CursorInvalid, refused.to_string()))?;
    Ok((
        offset,
        first.map_or(default, |first| first as usize).min(max),
    ))
}

/// Which seeding goal a `TorrentSeedingGoal` measures.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentSeedingGoalKind")]
pub enum TorrentSeedingGoalKindGql {
    /// Its share ratio.
    Ratio,
    /// Its time seeding, in minutes.
    SeedTime,
    /// Its time with no payload sent or received, in minutes.
    InactiveTime,
}

/// One seeding goal in force and how far the torrent is toward it.
#[derive(Clone, Debug, PartialEq, SimpleObject)]
#[graphql(name = "TorrentSeedingGoal")]
pub struct TorrentSeedingGoalGql {
    /// What it measures.
    pub kind: TorrentSeedingGoalKindGql,
    /// Whether it is met.
    pub met: bool,
    /// Where the torrent is: a ratio, or whole minutes. The inactive time is
    /// 0 while there has been no activity.
    pub current: f64,
    /// The goal: a ratio, or minutes.
    pub target: f64,
}

impl From<status::GoalProgress> for TorrentSeedingGoalGql {
    fn from(goal: status::GoalProgress) -> Self {
        Self {
            kind: match goal.kind {
                status::GoalKind::Ratio => TorrentSeedingGoalKindGql::Ratio,
                status::GoalKind::SeedTime => TorrentSeedingGoalKindGql::SeedTime,
                status::GoalKind::InactiveTime => TorrentSeedingGoalKindGql::InactiveTime,
            },
            met: goal.met,
            current: goal.current,
            target: goal.target,
        }
    }
}

/// One page of `torrents`.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentPage")]
pub struct TorrentPageGql {
    /// The page's torrents.
    pub items: Vec<TorrentGql>,
    /// The `after` that asks for the next page; null on the last page.
    pub next_cursor: Option<String>,
}

/// A torrent.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "Torrent", complex)]
pub struct TorrentGql {
    /// Its job's id.
    pub id: u64,
    /// The name it is shown by: the one an operator gave it, else its
    /// metainfo's.
    pub name: String,
    /// The name its metainfo gives it, or its magnet link before the
    /// metainfo is in hand.
    pub original_name: String,
    /// Its v1 hash, hex; null when it has none.
    pub infohash_v1: Option<String>,
    /// Its v2 hash, hex; null when it has none.
    pub infohash_v2: Option<String>,
    /// Which hashes verify its pieces, once its metainfo is in hand.
    pub version: Option<TorrentVersionGql>,
    /// What it is doing.
    pub state: TorrentStateGql,
    /// Why the torrent is in its state, when the server states the reason
    /// itself.
    pub state_reason: Option<TorrentStateReasonGql>,
    /// Why the torrent is in its state, in free words (an error, an
    /// unpacking refusal), when that is the reason. While its route holds
    /// it, the cause behind `routeReason`, when one is known.
    pub state_detail: Option<String>,
    /// Why its route holds it, while its state comes from that hold.
    pub route_reason: Option<TorrentRouteReasonGql>,
    /// Its category's name, when it has one.
    pub category: Option<String>,
    /// Its job's tags, in tag order.
    pub tags: Vec<String>,
    /// Whether it is private: it uses its trackers only.
    pub private: bool,
    /// Whether it runs outside the queue's limits.
    pub forced: bool,
    /// The share of its wanted bytes in hand, from 0 to 1.
    pub progress: f64,
    /// The bytes it wants.
    pub total_bytes: u64,
    /// The wanted bytes in hand, verified.
    pub have_bytes: u64,
    /// Bytes uploaded since it was added.
    pub uploaded_bytes: u64,
    /// Bytes downloaded since it was added.
    pub downloaded_bytes: u64,
    /// Its share ratio: uploaded over downloaded.
    pub ratio: f64,
    /// Its download rate in bytes per second.
    pub download_bps: u64,
    /// Its upload rate in bytes per second.
    pub upload_bps: u64,
    /// The torrent's own upload limit in bytes per second; null is
    /// unlimited and 0 closed.
    pub upload_limit_bps: Option<u64>,
    /// The torrent's own download limit in bytes per second; null is
    /// unlimited and 0 closed.
    pub download_limit_bps: Option<u64>,
    /// Seconds until it is complete, when that can be told.
    pub eta_seconds: Option<u64>,
    /// The peers it is connected to.
    pub connected_peers: u32,
    /// The seeds among its connected peers.
    pub connected_seeds: u32,
    /// The leechers among its connected peers.
    pub connected_leechers: u32,
    /// The most peers a torrent connects to.
    pub max_peers: u32,
    /// The swarm's seeds as its trackers last counted them.
    pub swarm_seeds: Option<u32>,
    /// The swarm's leechers as its trackers last counted them.
    pub swarm_leechers: Option<u32>,
    /// Seconds until the next tracker announce.
    pub reannounce_seconds: Option<u64>,
    /// Seconds spent running in a session.
    pub active_seconds: u64,
    /// Seconds spent complete and seeding, in all.
    pub seeding_seconds: u64,
    /// Seconds of the current unbroken seeding run.
    pub consecutive_seeding_seconds: u64,
    /// Its average download rate in bytes per second while running.
    pub download_avg_bps: u64,
    /// Its average upload rate in bytes per second while running.
    pub upload_avg_bps: u64,
    /// Bytes received and thrown away this run: pieces that failed their
    /// check, and blocks that arrived when already in hand. Counts from zero
    /// each time the torrent starts.
    pub wasted_bytes: u64,
    /// The last time a complete copy was in reach.
    pub last_seen_complete_at: Option<DateTime<Utc>>,
    /// How many pieces it has, once its metainfo is in hand.
    pub piece_count: Option<u32>,
    /// Its piece size in bytes, once its metainfo is in hand.
    pub piece_size: Option<u64>,
    /// The pieces in hand, verified.
    pub pieces_have: Option<u32>,
    /// The program its metainfo says made it.
    pub created_by: Option<String>,
    /// When its metainfo says it was made.
    pub metainfo_created_at: Option<DateTime<Utc>>,
    /// Its metainfo's comment.
    pub comment: Option<String>,
    /// When it was added.
    pub added_at: DateTime<Utc>,
    /// When it completed.
    pub completed_at: Option<DateTime<Utc>>,
    /// The folder its files are written in.
    pub storage_dir: Option<String>,
    /// The name of its own folder, the one its files sit in and
    /// `renameTorrentRootFolder` renames; null for a torrent of one file,
    /// one placed in a folder it shares, and one with no place yet.
    pub root_folder: Option<String>,
    /// The folder that holds the torrent's output, or the one it moves under
    /// once complete while it is elsewhere.
    pub save_path: Option<String>,
    #[graphql(skip)]
    pub seeding_left: Option<String>,
    /// Each seeding goal in force, in the order ratio, seed time, inactive
    /// time; empty for a torrent with no goal.
    pub seeding_goals: Vec<TorrentSeedingGoalGql>,
    /// Whether its seeding goals are met by the terms' mode, any or all;
    /// false for a torrent with no goal.
    pub seeding_goal_met: bool,
    /// The torrent's own seeding terms; absent when it inherits every one.
    pub seeding_override: Option<SeedingPolicySettings>,
    /// The seeding terms in effect.
    pub seeding_policy: SeedingTermsGql,
    /// The name of the tracker rule the torrent is under, when it is.
    pub tracker_rule_name: Option<String>,
    #[graphql(skip)]
    pub tracker_rule_id: Option<u32>,
    /// Whether its archives are extracted.
    pub unpack: bool,
    /// The torrent's own unpack; absent inherits.
    pub unpack_override: Option<bool>,
    /// Whether its download is complete and its unpacking, where one
    /// applies, is over, whatever its result. False while a check runs or
    /// its files are missing, and once it downloads again.
    pub content_ready: bool,
    /// The networking route it takes, by its key (`TorrentRoute.key`), when
    /// one is resolved.
    pub route_key: Option<String>,
    /// The networking route the torrent takes, by its consumer key:
    /// `torrent:default`, `torrent:category:<id>` or `torrent:tracker:<id>`.
    pub route_consumer: String,
    /// Whether its pieces are fetched in order.
    pub sequential: bool,
    /// Whether each file's first and last pieces are fetched first.
    pub first_last_piece_first: bool,
    /// Whether it is set to super-seed: it tells each peer of a few pieces
    /// at a time, and does so only while it holds every piece.
    pub super_seeding: bool,
    /// Its trackers, each with how announcing to it went: read only when
    /// selected.
    pub trackers: Vec<TorrentTrackerGql>,
    #[graphql(skip)]
    pub unpack_end: Option<UnpackEnd>,
    /// What asked for it to be made from files that are here; null for a
    /// torrent that is not a cross-seed.
    pub cross_seed_origin: Option<CrossSeedOriginGql>,
    /// Whether those files are another torrent's or a finished Usenet job's,
    /// whether or not that is still here; null for a torrent that is not a
    /// cross-seed.
    pub cross_seed_source_kind: Option<CrossSeedSourceKindGql>,
    /// How its files were made from those; null for a torrent that is not a
    /// cross-seed.
    pub cross_seed_link: Option<CrossSeedLinkGql>,
    /// Whether what its files were made from was here when it was read.
    #[graphql(skip)]
    pub has_source: bool,
    #[graphql(skip)]
    pub magnets: super::MagnetShare,
}

#[ComplexObject]
impl TorrentGql {
    /// Its magnet link, as qBittorrent's Copy > Magnet link writes it: its
    /// hashes, its name, its size once its metadata is known, each tracker
    /// by tier and each BEP 19 web seed. Tracker URLs are written for an
    /// Admin or Control key, web seeds for an Admin key only; a URL the
    /// caller may not read whole is left out, never written redacted. A
    /// private torrent's link, and one whose metadata is not known yet,
    /// names no tracker for any caller. Read only when selected; the
    /// torrents of one list share one load. Refused under
    /// `torrentRowUpdates`.
    async fn magnet_link(&self, ctx: &Context<'_>) -> Result<String> {
        self.magnets.link(ctx, self.id).await
    }

    /// Its BEP 19 web seeds: those its metainfo named, those its magnet
    /// link named and the operator's, each once. Whole to an Admin key,
    /// without user names, passwords, queries and fragments to any other.
    /// A seed its session banned for bad data is still listed. Read only
    /// when selected; the torrents of one list share one load. Refused
    /// under `torrentRowUpdates`.
    async fn web_seeds(&self, ctx: &Context<'_>) -> Result<Vec<String>> {
        let urls = self.magnets.web_seeds(ctx, self.id).await?;
        if ctx.data::<CallerScope>()?.is_admin() {
            return Ok(urls);
        }
        Ok(urls
            .iter()
            .filter_map(|url| weaver_server_core::torrents::web_seed_without_secrets(url))
            .collect())
    }

    /// The job id of the torrent whose files it was made from; null for one
    /// that is not a cross-seed, and once that torrent is gone. Read only
    /// when selected; the torrents of one list share one load. Refused
    /// under `torrentRowUpdates`.
    async fn cross_seed_of(&self, ctx: &Context<'_>) -> Result<Option<u64>> {
        if !self.has_source {
            return Ok(None);
        }
        self.magnets
            .source(ctx, self.id, CrossSeedSourceKind::Torrent)
            .await
    }

    /// The job id of the finished Usenet job whose files it was made from;
    /// null for one made from a torrent's, for one that is not a cross-seed,
    /// and once that job is gone from the history. Read only when selected;
    /// the torrents of one list share one load. Refused under
    /// `torrentRowUpdates`.
    async fn cross_seed_usenet_job_id(&self, ctx: &Context<'_>) -> Result<Option<u64>> {
        if !self.has_source {
            return Ok(None);
        }
        self.magnets
            .source(ctx, self.id, CrossSeedSourceKind::Usenet)
            .await
    }

    /// The cross-seeds made from its files, by job id: the `first` after
    /// the cursor `after`, 100 when not given and at most 500. Read on
    /// `torrent(id)` and `torrentUpdates(id)` only.
    async fn cross_seeds(
        &self,
        ctx: &Context<'_>,
        first: Option<u32>,
        after: Option<String>,
    ) -> Result<CrossSeedPageGql> {
        CrossSeedPageGql::of(ctx, self.id, first, after.as_deref())
    }

    /// The seeding goal still to meet; absent once it is met and for a
    /// torrent with no goal.
    async fn seeding_goal_left(&self) -> Option<&str> {
        let terms = &self.seeding_policy;
        let has_goal = terms.ratio_goal.is_some()
            || terms.seed_time_goal_minutes.is_some()
            || terms.inactive_goal_minutes.is_some();
        self.seeding_left.as_deref().filter(|_| has_goal)
    }

    /// The tracker rule the torrent is under; null when no rule matches.
    /// Read from the rules the torrent service holds in memory, only when
    /// selected.
    #[graphql(guard = "AdminGuard")]
    async fn tracker_rule(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Option<crate::settings::types::TrackerRule>> {
        let Some(id) = self.tracker_rule_id else {
            return Ok(None);
        };
        Ok(super::service(ctx)?.tracker_rule(id).map(Into::into))
    }

    /// How its unpacking came out, once over; absent while it runs, and for
    /// a torrent with nothing to unpack.
    async fn unpacking(&self) -> Option<TorrentUnpackingGql> {
        self.unpack_end.as_ref().map(|end| TorrentUnpackingGql {
            id: self.id,
            result: end.result.into(),
            reason: end.why.clone(),
            reason_code: end.cause.map(Into::into),
        })
    }

    /// One page of its files in file-index order: the `first` after the
    /// offset cursor `after`, 200 when not given and at most 1000. Read on
    /// `torrent(id)` and `torrentUpdates(id)` only, each time from the
    /// torrent as it is then. A push of `torrentUpdates` comes when the
    /// torrent moves, not when its files alone do: `torrentFileUpdates`
    /// follows a page of the files.
    async fn files(
        &self,
        ctx: &Context<'_>,
        first: Option<u32>,
        after: Option<String>,
    ) -> Result<TorrentFilePageGql> {
        let (offset, limit) = page_args(first, after.as_deref(), DEFAULT_FILE_PAGE, MAX_FILE_PAGE)?;
        let page = super::service(ctx)?
            .torrent_files(JobId(self.id), offset, limit)
            .await
            .unwrap_or(FilesPage {
                files: Vec::new(),
                total: 0,
            });
        Ok(TorrentFilePageGql::of(page, offset, limit))
    }

    /// Its live peer connections, by address; empty while it is in no
    /// session. Read on `torrent(id)` only.
    async fn peer_connections(&self, ctx: &Context<'_>) -> Result<Vec<TorrentPeerGql>> {
        Ok(super::service(ctx)?
            .peers(JobId(self.id))
            .await
            .map_err(super::mutation::action_error)?
            .into_iter()
            .map(Into::into)
            .collect())
    }
}

/// What a `torrentRowUpdates` push carries.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentChanges")]
pub struct TorrentChangesGql {
    /// The first push: `torrents` is every followed torrent.
    pub full_update: bool,
    /// The torrents that changed or came.
    pub torrents: Vec<TorrentGql>,
    /// The ids of the torrents gone since the last push.
    pub removed_ids: Vec<u64>,
}

impl From<TorrentChanges> for TorrentChangesGql {
    fn from(changes: TorrentChanges) -> Self {
        Self {
            full_update: changes.full_update,
            torrents: changes
                .torrents
                .into_iter()
                .zip(changes.one_file)
                .map(|(view, one_file)| TorrentGql::of(view, one_file))
                .collect(),
            removed_ids: changes.removed.into_iter().map(|job_id| job_id.0).collect(),
        }
    }
}

impl From<TorrentView> for TorrentGql {
    fn from(view: TorrentView) -> Self {
        let one_file = view.is_one_file();
        Self::of(view, one_file)
    }
}

impl TorrentGql {
    /// `view`, its save path read as one file with no folder when
    /// `one_file`: for a view read without its files. Its files are not
    /// held: `files` reads its page.
    pub(crate) fn of(view: TorrentView, one_file: bool) -> Self {
        let (save_path, _) = view.paths_as(one_file);
        let root_folder = if one_file || view.files_dir.is_some() {
            None
        } else {
            view.storage_dir
                .as_deref()
                .and_then(|dir| std::path::Path::new(dir).file_name())
                .map(|name| name.to_string_lossy().into_owned())
        };
        Self {
            id: view.job_id.0,
            name: view.name,
            original_name: view.original_name,
            infohash_v1: view.infohash_v1.clone().filter(|hash| !hash.is_empty()),
            infohash_v2: view.infohash_v2.clone(),
            version: view.version.map(Into::into),
            state: view.state.into(),
            state_reason: view.stated.map(Into::into),
            state_detail: view.detail.map(|detail| detail.to_string()),
            route_reason: view.route_reason.map(Into::into),
            category: view.category,
            tags: view.tags,
            private: view.private,
            forced: view.forced,
            progress: view.progress,
            total_bytes: view.total_bytes,
            have_bytes: view.have_bytes,
            uploaded_bytes: view.uploaded_bytes,
            downloaded_bytes: view.downloaded_bytes,
            ratio: view.ratio,
            download_bps: view.download_bps,
            upload_bps: view.upload_bps,
            upload_limit_bps: view.upload_limit,
            download_limit_bps: view.download_limit,
            eta_seconds: view.eta_seconds,
            connected_peers: view.peers,
            connected_seeds: view.seeds,
            connected_leechers: view.leechers,
            max_peers: view.max_peers,
            swarm_seeds: view.swarm_seeds,
            swarm_leechers: view.swarm_leechers,
            reannounce_seconds: view.reannounce_seconds,
            active_seconds: view.active_seconds,
            seeding_seconds: view.seeding_seconds,
            consecutive_seeding_seconds: view.consecutive_seeding_seconds,
            download_avg_bps: view.download_avg_bps,
            upload_avg_bps: view.upload_avg_bps,
            wasted_bytes: view.wasted_bytes,
            last_seen_complete_at: view.last_seen_complete_ms.map(ms_to_datetime),
            piece_count: view.pieces.map(|pieces| pieces.count),
            piece_size: view.pieces.map(|pieces| pieces.size),
            pieces_have: view.pieces.map(|pieces| pieces.have),
            created_by: view.created_by,
            metainfo_created_at: view.created_at_ms.map(ms_to_datetime),
            comment: view.comment,
            added_at: ms_to_datetime(view.added_at_ms),
            completed_at: view.completed_at_ms.map(ms_to_datetime),
            storage_dir: view.storage_dir,
            root_folder,
            save_path: (!save_path.is_empty()).then_some(save_path),
            seeding_left: view.seeding_left,
            seeding_goals: view.seeding_goals.into_iter().map(Into::into).collect(),
            seeding_goal_met: view.seeding_goal_met,
            seeding_override: view.seeding_override.map(Into::into),
            seeding_policy: SeedingTermsGql::of(
                view.seeding_policy,
                view.upload_cap,
                view.seeding_levels,
            ),
            tracker_rule_name: view.tracker_rule,
            tracker_rule_id: view.tracker_rule_id,
            unpack: view.unpack,
            unpack_override: view.unpack_override,
            content_ready: view.content_ready,
            route_key: view.route,
            route_consumer: weaver_server_core::proxies::Consumer::Torrent(view.scope).key(),
            sequential: view.sequential,
            first_last_piece_first: view.first_last_piece_first,
            super_seeding: view.super_seeding,
            trackers: view.trackers.into_iter().map(Into::into).collect(),
            unpack_end: view.unpack_end,
            cross_seed_origin: view
                .cross_seed
                .as_ref()
                .and_then(|placed| placed.origin)
                .map(Into::into),
            cross_seed_source_kind: view
                .cross_seed
                .as_ref()
                .and_then(|placed| placed.source_kind)
                .map(Into::into),
            cross_seed_link: view
                .cross_seed
                .as_ref()
                .and_then(|placed| placed.link)
                .map(Into::into),
            has_source: view
                .cross_seed
                .is_some_and(|placed| placed.source.or(placed.usenet_source).is_some()),
            magnets: Default::default(),
        }
    }
}

/// The transport a peer connection runs over.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentPeerConnection")]
pub enum PeerConnectionGql {
    /// TCP.
    Tcp,
    /// uTP.
    Utp,
    /// A stream of the I2P router's session.
    #[graphql(name = "I2P")]
    I2p,
    /// A WebRTC data channel.
    Rtc,
}

impl From<ConnectionKind> for PeerConnectionGql {
    fn from(kind: ConnectionKind) -> Self {
        match kind {
            ConnectionKind::Tcp => Self::Tcp,
            ConnectionKind::Utp => Self::Utp,
            ConnectionKind::I2p => Self::I2p,
            ConnectionKind::Rtc => Self::Rtc,
        }
    }
}

/// What of a peer connection is encrypted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentPeerEncryption")]
pub enum PeerEncryptionGql {
    /// Nothing.
    None,
    /// The handshake only.
    HeaderOnly,
    /// All of it.
    #[graphql(name = "RC4")]
    Rc4,
}

/// A source that named a peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentPeerSource")]
pub enum PeerSourceGql {
    /// A tracker.
    Tracker,
    /// The DHT.
    Dht,
    /// Peer exchange.
    Pex,
    /// Local discovery.
    Lsd,
    /// The torrent's own list.
    ResumeData,
    /// The peer connected to us.
    Incoming,
    /// The operator, by hand.
    Operator,
}

impl From<PeerSourceFlag> for PeerSourceGql {
    fn from(source: PeerSourceFlag) -> Self {
        match source {
            PeerSourceFlag::Tracker => Self::Tracker,
            PeerSourceFlag::Dht => Self::Dht,
            PeerSourceFlag::Pex => Self::Pex,
            PeerSourceFlag::Lsd => Self::Lsd,
            PeerSourceFlag::ResumeData => Self::ResumeData,
            PeerSourceFlag::Incoming => Self::Incoming,
            PeerSourceFlag::Operator => Self::Operator,
        }
    }
}

/// What a connection shows of a peer and of us.
#[derive(Clone, Copy, Debug, SimpleObject)]
#[graphql(name = "TorrentPeerFlags")]
pub struct TorrentPeerFlagsGql {
    /// We want pieces the peer has.
    pub interesting: bool,
    /// We choke the peer.
    pub choked: bool,
    /// The peer wants pieces we have.
    pub remote_interested: bool,
    /// The peer chokes us.
    pub remote_choked: bool,
    /// The peer has sent nothing asked of it for a while.
    pub snubbed: bool,
    /// The peer is unchoked by the optimistic turn.
    pub optimistic_unchoke: bool,
    /// The peer has every piece.
    pub seed: bool,
    /// The peer only uploads.
    pub upload_only: bool,
    /// The peer sent a piece that failed its check and is watched.
    pub on_parole: bool,
    /// The connection was made through a hole punch.
    pub holepunched: bool,
}

/// One connection to a peer of a torrent.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentPeer")]
pub struct TorrentPeerGql {
    /// The peer's address and port; for a peer on I2P, the `.b32.i2p`
    /// name of its destination.
    pub address: String,
    /// The client the peer says it is.
    pub client: String,
    /// The peer id, hex.
    pub peer_id: String,
    /// The transport it runs over.
    pub connection: PeerConnectionGql,
    /// We made the connection.
    pub outgoing: bool,
    /// What of it is encrypted.
    pub encryption: PeerEncryptionGql,
    /// What it shows of the peer and of us.
    pub flags: TorrentPeerFlagsGql,
    /// Every source that named the peer.
    pub sources: Vec<PeerSourceGql>,
    /// How many of the torrent's pieces the peer has.
    pub pieces: u32,
    /// The share of the torrent the peer has, from 0 to 1.
    pub progress: f64,
    /// The rate it sends to us in bytes per second.
    pub download_bps: u64,
    /// The rate we send to it in bytes per second.
    pub upload_bps: u64,
    /// Bytes received over this connection.
    pub downloaded_bytes: u64,
    /// Bytes sent over this connection.
    pub uploaded_bytes: u64,
}

impl From<PeerInfo> for TorrentPeerGql {
    fn from(peer: PeerInfo) -> Self {
        let flags = peer.flags;
        Self {
            address: peer.addr.to_string(),
            client: peer.client,
            peer_id: peer.peer_id.as_string(),
            connection: peer.connection.into(),
            outgoing: peer.outgoing,
            encryption: match peer.encryption {
                Encryption::None => PeerEncryptionGql::None,
                Encryption::HeaderOnly => PeerEncryptionGql::HeaderOnly,
                Encryption::Rc4 => PeerEncryptionGql::Rc4,
            },
            flags: TorrentPeerFlagsGql {
                interesting: flags.interesting,
                choked: flags.choked,
                remote_interested: flags.remote_interested,
                remote_choked: flags.remote_choked,
                snubbed: flags.snubbed,
                optimistic_unchoke: flags.optimistic_unchoke,
                seed: flags.seed,
                upload_only: flags.upload_only,
                on_parole: flags.on_parole,
                holepunched: flags.holepunched,
            },
            sources: peer.sources.iter().map(PeerSourceGql::from).collect(),
            pieces: peer.pieces,
            progress: peer.progress,
            download_bps: peer.download_rate,
            upload_bps: peer.upload_rate,
            downloaded_bytes: peer.downloaded,
            uploaded_bytes: peer.uploaded,
        }
    }
}

/// Where a torrent comes from: exactly one of its metainfo, base64 or as
/// an upload, or a magnet link.
#[derive(Debug, OneofObject)]
#[graphql(name = "TorrentSourceInput")]
pub enum TorrentSourceInput {
    /// Its metainfo file, base64.
    MetainfoBase64(String),
    /// Its metainfo file, uploaded.
    MetainfoUpload(Upload),
    /// A magnet link.
    Magnet(String),
}

/// A torrent to add.
#[derive(InputObject)]
#[graphql(name = "SubmitTorrentInput")]
pub struct SubmitTorrentInputGql {
    /// Where it comes from.
    pub source: TorrentSourceInput,
    /// Its category's name; absent is none.
    pub category: Option<String>,
    /// Whether it is added paused.
    #[graphql(default)]
    pub paused: bool,
    /// Whether it runs outside the queue's limits.
    #[graphql(default)]
    pub forced: bool,
    /// Its own seeding terms; absent inherits.
    pub seeding: Option<SeedingPolicyInput>,
    /// Whether its archives are extracted; absent inherits.
    pub unpack: Option<bool>,
    /// The tags its job is added with.
    #[graphql(default)]
    pub tags: Vec<String>,
    /// Its own upload limit in bytes per second; absent is no limit and 0
    /// lets nothing through.
    pub upload_limit_bps: Option<u64>,
    /// Its own download limit in bytes per second; absent is no limit and 0
    /// lets nothing through.
    pub download_limit_bps: Option<u64>,
    /// The caller's id for this request, kept with the job as `submitNzb`
    /// keeps it. A duplicate add with the same id is answered as a replay.
    pub client_request_id: Option<String>,
    /// The attributes its job is added with, as `submitNzb` takes them.
    pub attributes: Option<Vec<crate::jobs::types::AttributeInput>>,
}

/// How an add of a torrent came out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "SubmitTorrentStatus")]
pub enum SubmitTorrentStatusGql {
    /// The torrent was added.
    Accepted,
    /// The torrent was already added with the same client request id; it
    /// is answered as it is, and nothing of it changes.
    IdempotentReplay,
    /// The torrent was already added, with another client request id or
    /// none; nothing was added or changed.
    Duplicate,
}

/// What an add of a torrent answers.
#[derive(SimpleObject)]
#[graphql(name = "SubmitTorrentResult")]
pub struct SubmitTorrentResultGql {
    /// Whether the add stands: true when added, and for a replay of the
    /// same request.
    pub accepted: bool,
    /// How the add came out.
    pub status: SubmitTorrentStatusGql,
    /// The torrent added, or the one already added under it.
    pub torrent: TorrentGql,
    /// The client request id the add carried.
    pub client_request_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    // A connected peer on I2P is listed by its destination's `.b32.i2p`
    // name, as qBittorrent lists one (`PeerInfo::I2PAddress`), with its
    // client and flags as for any peer.
    #[test]
    fn a_peer_on_i2p_is_listed_by_its_b32_name() {
        let peer = PeerInfo {
            addr: weaver_server_core::torrents::PeerAddress::I2p(
                weaver_server_core::torrents::DestHash::new([0; 32]),
            ),
            client: "i2psnark".to_owned(),
            peer_id: "00".repeat(20).parse().unwrap(),
            connection: ConnectionKind::I2p,
            outgoing: false,
            encryption: Encryption::None,
            flags: weaver_server_core::torrents::PeerFlags {
                seed: true,
                remote_choked: true,
                ..Default::default()
            },
            sources: PeerSourceFlag::Tracker.into(),
            pieces: 4,
            progress: 1.0,
            download_rate: 0,
            upload_rate: 0,
            downloaded: 0,
            uploaded: 0,
        };
        let listed = TorrentPeerGql::from(peer);
        assert_eq!(listed.address, format!("{}.b32.i2p", "a".repeat(52)));
        assert_eq!(listed.connection, PeerConnectionGql::I2p);
        assert_eq!(listed.client, "i2psnark");
        assert!(listed.flags.seed && listed.flags.remote_choked);
        assert_eq!(listed.sources, [PeerSourceGql::Tracker]);
    }

    #[test]
    fn tracker_privacy_debug_omits_graphql_secrets() {
        let input = TorrentTrackerInput {
            tier: 1,
            url: "wss://tracker.example/private?key=token".into(),
        };
        let row = TorrentTrackerGql::from(TorrentTracker {
            tier: input.tier,
            url: input.url.clone(),
            named_by: NamedBy::Torrent,
            status: TrackerStatus::TrackerError,
            updating: false,
            last_announce_ms: None,
            next_announce_ms: None,
            min_announce_ms: None,
            message: Some("private refusal".into()),
            i2p_cause: Some(TrackerI2pCause::TrackerUnreached),
            seeders: None,
            leechers: None,
            downloaded: None,
            peers: None,
            fails: 1,
            resolved_by: None,
        });
        let tracker = TorrentTracker {
            tier: row.tier,
            url: row.url.clone(),
            named_by: NamedBy::Torrent,
            status: TrackerStatus::TrackerError,
            updating: false,
            last_announce_ms: None,
            next_announce_ms: None,
            min_announce_ms: None,
            message: Some("private refusal".into()),
            i2p_cause: row.i2p_cause,
            seeders: None,
            leechers: None,
            downloaded: None,
            peers: None,
            fails: 1,
            resolved_by: None,
        };
        let entry = weaver_server_core::torrents::TrackerEntry {
            tier: input.tier,
            url: input.url.clone(),
            named_by: NamedBy::Torrent,
        };
        for shown in [
            format!("{input:?}"),
            format!("{row:#?}"),
            format!("{tracker:?}"),
            format!("{entry:?}"),
        ] {
            assert!(shown.contains("wss://tracker.example:443/…"));
            assert!(!shown.contains("private") && !shown.contains("token"));
        }
    }

    // A torrent held for its files missing reads as FILES_MISSING.
    #[test]
    fn a_torrent_missing_its_files_reads_as_files_missing() {
        let state = TorrentStateGql::from(TorrentState::FilesMissing);
        assert_eq!(state, TorrentStateGql::FilesMissing);
        assert_eq!(
            graphql_turbo::resolver_utils::enum_value(state),
            graphql_turbo::Value::Enum(graphql_turbo::Name::new("FILES_MISSING"))
        );
    }

    // Each unpack cause the row keeps reads in GraphQL as its own reason
    // code, the two removal causes included.
    #[test]
    fn an_unpack_cause_reads_as_its_reason_code() {
        let codes = UnpackCause::ALL.map(|cause| {
            match graphql_turbo::InputType::to_value(&TorrentUnpackReasonGql::from(cause)).unwrap()
            {
                graphql_turbo::Value::Enum(name) => name.to_string(),
                other => panic!("{other:?}"),
            }
        });
        assert_eq!(
            codes,
            [
                "REFUSED",
                "NOTHING_DELIVERED",
                "NOT_PLACED",
                "DELIVERED_IN_PART",
                "UNWANTED_REMOVED",
                "UNWANTED_NOT_REMOVED",
            ]
        );
    }

    // A mapping with an external port is mapped; without one, it failed
    // when the gateway's last word was an error, and is removed otherwise.
    #[test]
    fn a_port_mapping_state_follows_its_port_and_error() {
        assert_eq!(
            TorrentPortMappingStateGql::of(Some(51413), None),
            TorrentPortMappingStateGql::Mapped
        );
        assert_eq!(
            TorrentPortMappingStateGql::of(Some(51413), Some("renewal refused")),
            TorrentPortMappingStateGql::Mapped
        );
        assert_eq!(
            TorrentPortMappingStateGql::of(None, Some("no such entry in array")),
            TorrentPortMappingStateGql::Failed
        );
        assert_eq!(
            TorrentPortMappingStateGql::of(None, None),
            TorrentPortMappingStateGql::Removed
        );
    }

    // Each connection kind reads in GraphQL as its key in the kinds' name
    // table, upper case: TCP, UTP, I2P, RTC.
    #[test]
    fn a_connection_kind_reads_as_its_key_upper_case() {
        for kind in ConnectionKind::EVERY {
            assert_eq!(
                graphql_turbo::InputType::to_value(&PeerConnectionGql::from(kind)).unwrap(),
                graphql_turbo::Value::Enum(graphql_turbo::Name::new(
                    kind.names().key.to_ascii_uppercase()
                )),
                "{kind:?}"
            );
        }
    }

    // Each reason the server states reads in GraphQL as its own name, one
    // per reason.
    #[test]
    fn a_stated_reason_reads_as_its_name() {
        let names = Stated::ALL.map(|stated| {
            match graphql_turbo::InputType::to_value(&TorrentStateReasonGql::from(stated)).unwrap()
            {
                graphql_turbo::Value::Enum(name) => name.to_string(),
                other => panic!("{other:?}"),
            }
        });
        assert_eq!(
            names,
            [
                "DISK_SPACE",
                "DISK_TOO_SMALL",
                "DISK_FULL",
                "GOAL_MET",
                "HELD_MANUAL",
                "HELD_SCHEDULED",
                "HELD_SPEED_TEST",
                "HELD_WIFI",
                "FETCH_TRACKERS",
                "FETCH_DISCOVERY",
                "FETCH_WAITING",
                "LISTERS_UNKNOWN",
                "COPY_FAILED",
                "LINKED_FILES",
                "LISTED_FILES",
            ]
        );
    }

    // An I2P failure reaches a tracker's row as its leg raised it: a client
    // reading the torrent's trackers gets the cause's code in `i2pCause`,
    // one code per cause, and the cause in its message, each apart. A
    // failure the router did not answer has no code.
    #[tokio::test]
    async fn an_i2p_failure_reaches_the_tracker_row_as_raised() {
        use graphql_turbo::{EmptyMutation, EmptySubscription, Object, Schema};
        use weaver_i2p_router::driver::Reason;
        use weaver_torrent::{AnnounceError, AnnounceErrorKind, LastAnnounce, TrackerAnnounce};
        use weaver_tunnel::i2p::RouterUnavailable;
        use weaver_tunnel::i2p::session::{
            DatagramKind, Fault, Lost, NameFault, NoSessionCause, Refusal, RouterDownCause,
            RouterFault, SamResult, Table, Unreached, Unsupported,
        };

        struct Torrent(Vec<TorrentTrackerGql>);
        #[Object]
        impl Torrent {
            async fn trackers(&self) -> Vec<TorrentTrackerGql> {
                self.0.clone()
            }
        }

        let blocked = |reason| RouterUnavailable::Blocked(reason).fault();
        let raised = [
            // A router that is not up, with why.
            (blocked(Reason::NeedsSources), "ROUTER_NEEDS_SOURCES"),
            (blocked(Reason::NeedsDns), "ROUTER_NEEDS_DNS"),
            (blocked(Reason::InvalidSources), "ROUTER_INVALID_SOURCES"),
            (blocked(Reason::BootstrapFailed), "ROUTER_BOOTSTRAP_FAILED"),
            (
                blocked(Reason::UnreadableIdentity),
                "ROUTER_UNREADABLE_IDENTITY",
            ),
            (blocked(Reason::NoTransport), "ROUTER_NO_TRANSPORT"),
            (blocked(Reason::Storage), "ROUTER_STORAGE"),
            (blocked(Reason::RandomUnavailable), "RANDOM_UNAVAILABLE"),
            (RouterUnavailable::NotRunning.fault(), "ROUTER_STOPPED"),
            (RouterUnavailable::Stopped.fault(), "ROUTER_STOPPED"),
            (
                Fault::Lost(Lost::RouterDown(RouterDownCause::Ended)),
                "ROUTER_STOPPED",
            ),
            (RouterUnavailable::Failed.fault(), "ROUTER_FAILED"),
            (RouterUnavailable::Starting.fault(), "SESSION_STARTING"),
            // No session, with why.
            (RouterUnavailable::Closed.fault(), "NO_SESSION"),
            (Fault::NoSession(NoSessionCause::NotOpened), "NO_SESSION"),
            (Fault::NoSession(NoSessionCause::Ended), "NO_SESSION"),
            (Fault::Lost(Lost::Revoked), "NO_SESSION"),
            // A full table, by name; a datagram port bound already.
            (Fault::Busy(Table::Address), "ROUTER_FULL"),
            (Fault::Busy(Table::Records), "ROUTER_FULL"),
            (Fault::Busy(Table::Names), "NAMES_FULL"),
            (Fault::Busy(Table::Ports), "PORT_IN_USE"),
            // The tracker, or its name.
            (Fault::Unreached(Unreached::NotFound), "TRACKER_UNREACHED"),
            (
                Fault::Unreached(Unreached::Refused(Refusal::Keys)),
                "TRACKER_INCOMPATIBLE",
            ),
            (Fault::Unreached(Unreached::NoTunnels), "NO_TUNNELS"),
            (Fault::Name(NameFault::Unknown), "NAME_UNKNOWN"),
            (Fault::Name(NameFault::Invalid), "NAME_INVALID"),
            // What the session or the route's router does not take.
            (Fault::Settings, "SESSION_SETTINGS"),
            (
                Fault::Unsupported(Unsupported::Datagrams(DatagramKind::Raw)),
                "UDP_UNSUPPORTED",
            ),
            (Fault::Unsupported(Unsupported::Https), "HTTPS_UNSUPPORTED"),
            (Fault::DatagramTooLarge { max: 1024 }, "DATAGRAM_TOO_LARGE"),
            // An external router.
            (Fault::Router(RouterFault::Unreachable), "SAM_UNREACHABLE"),
            (
                Fault::Router(RouterFault::Sam(SamResult::I2pError)),
                "SAM_ERROR",
            ),
        ];
        let row = |kind, message: String| {
            TorrentTrackerGql::from(status::tracker_view(
                0,
                &TrackerAnnounce {
                    url: "http://tracker.i2p/announce".into(),
                    last: Some(LastAnnounce {
                        at: std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000),
                        result: Err(AnnounceError::new(kind, std::io::Error::other(message))),
                    }),
                    fails: 1,
                    ..TrackerAnnounce::default()
                },
            ))
        };
        let mut rows: Vec<_> = raised
            .iter()
            .map(|(fault, _)| row(AnnounceErrorKind::I2p(*fault), fault.to_string()))
            .collect();
        // A failure the router did not answer.
        rows.push(row(AnnounceErrorKind::Failed, "no answer".into()));

        let answer = Schema::new(Torrent(rows), EmptyMutation, EmptySubscription)
            .unwrap()
            .execute("{ trackers { status message i2pCause } }")
            .await;
        assert!(answer.errors.is_empty(), "{:?}", answer.errors);
        let answer = serde_json::to_value(&answer.data).unwrap();
        let trackers = answer["trackers"].as_array().unwrap();
        assert_eq!(trackers.len(), raised.len() + 1);
        let mut messages = std::collections::HashSet::new();
        for ((fault, code), tracker) in raised.iter().zip(trackers) {
            let unsupported = matches!(fault, Fault::Unsupported(_));
            assert_eq!(
                tracker["status"],
                if unsupported {
                    "UNSUPPORTED"
                } else {
                    "NOT_WORKING"
                },
                "{fault:?}"
            );
            assert_eq!(tracker["i2pCause"], *code, "{fault:?}");
            assert_eq!(tracker["message"], fault.to_string(), "{fault:?}");
            messages.insert(fault.to_string());
        }
        assert_eq!(messages.len(), raised.len(), "{messages:?}");
        // Every code the schema has is answered for a cause raised.
        let codes: std::collections::HashSet<_> = raised.iter().map(|(_, code)| *code).collect();
        assert_eq!(
            codes.len(),
            <TrackerI2pCauseGql as graphql_turbo::resolver_utils::EnumType>::NAMES.len()
        );
        let unanswered = &trackers[raised.len()];
        assert_eq!(unanswered["status"], "NOT_WORKING");
        assert_eq!(unanswered["i2pCause"], serde_json::Value::Null);
        assert_eq!(unanswered["message"], "no answer");
    }
}
