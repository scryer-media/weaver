// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_base::jobs::ids::JobId;

use super::encryption::SealFault;
use super::refusal_code::RefusalCode;

// An operator's input that was refused. `code` is stable and part of the API;
// `message` is the plain sentence; `params` holds the values the sentence
// names, for a client that words the refusal itself.
#[derive(Debug, Clone, PartialEq)]
pub struct Refusal {
    pub code: RefusalCode,
    // Which bound or rule refused it, when one code covers several.
    pub reason: Option<RefusalReason>,
    pub message: String,
    pub params: weaver_json::Map,
}

// What a refusal's code leaves open. Stable, and part of the API, which gives
// it under `reason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalReason {
    AttributeCount,
    AttributeKeyBytes,
    AttributeBytes,
    // A named secret the input links is not there.
    SecretUnknown,
}

impl RefusalReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AttributeCount => "ATTRIBUTE_COUNT",
            Self::AttributeKeyBytes => "ATTRIBUTE_KEY_BYTES",
            Self::AttributeBytes => "ATTRIBUTE_BYTES",
            Self::SecretUnknown => "SECRET_UNKNOWN",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StateError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("database error: {0}")]
    Database(super::store_fault::StoreFault),

    // The task that ran the call did not finish.
    #[error("database error: {0}")]
    TaskEnded(tokio::task::JoinError),

    // The database's disk, or the quota on it, had no room for the write:
    // nothing is wrong with the statement or the rows.
    #[error("database error: {0}")]
    OutOfSpace(super::store_fault::NoRoom),

    #[error("state conflict: {0}")]
    Conflict(super::store_fault::ConflictFault),

    // The input was refused; nothing is wrong with storage.
    #[error("{}", .0.message)]
    Refused(Refusal),

    // An I2P list, name or settings call's cause, carried out of a
    // transaction to the call that answers with it.
    #[error("{0}")]
    I2p(super::i2p::I2pFault),

    // Stored routes, proxies, egresses or DNS settings that do not hold
    // together.
    #[error("{0}")]
    Network(NetworkStoreFault),

    // A torrent's row that cannot be written as asked.
    #[error("{0}")]
    Torrent(TorrentStoreFault),

    // A torrent's stored rows, which cannot be read or written.
    #[error("database error: {0}")]
    TorrentRow(TorrentRowStoreFault),

    // An API key's row that cannot be read or written.
    #[error("{0}")]
    ApiKey(ApiKeyStoreFault),

    // A news server's row that cannot be written.
    #[error("{0}")]
    Server(ServerStoreFault),

    // The saved schedules, which cannot be read or changed as asked.
    #[error("{0}")]
    Schedule(ScheduleStoreFault),

    // The dismissed confirmations, which cannot be saved.
    #[error("{0}")]
    Confirmation(ConfirmationStoreFault),

    // Stored routes, proxies, egresses or DNS settings that cannot be read or
    // written.
    #[error("{0}")]
    Routing(RoutingStoreFault),

    // The stored VPN accounts, which cannot be read or written.
    #[error("{0}")]
    Vpn(VpnStoreFault),

    // The stored SMB shares, which cannot be read or written.
    #[error("{0}")]
    Share(ShareStoreFault),

    // A stored setting that is not one of its key's values.
    #[error("{0}")]
    Setting(SettingStoreFault),

    // A secret that was not sealed, so it was not stored.
    #[error("database error: {0}")]
    Seal(#[from] SealFault),

    // A job's kept health verdict, which cannot be read or written.
    #[error("database error: {0}")]
    FeedVerdict(FeedVerdictFault),

    // What a script asked for or did, which cannot be kept or was not done.
    #[error("database error: {0}")]
    Script(ScriptStoreFault),

    // The system's random source gave nothing, so what was to be drawn from
    // it was not made.
    #[error("the system's random source failed: {0}")]
    NoRandomBytes(getrandom::Error),
}

// Why a job's kept health verdict cannot be read or written, by cause.
#[derive(Debug, thiserror::Error)]
pub enum FeedVerdictFault {
    #[error("feed verdict could not be encoded: {0}")]
    Unwritable(weaver_json::JsonError),
    #[error("feed verdict could not be decoded: {0}")]
    Unreadable(serde_json::Error),
    #[error("unsupported feed verdict version {0}")]
    UnknownVersion(u8),
}

impl From<FeedVerdictFault> for StateError {
    fn from(fault: FeedVerdictFault) -> Self {
        Self::FeedVerdict(fault)
    }
}

// Why what a script asked for or did is not kept or was not done, by cause.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScriptStoreFault {
    #[error("script parameters exceed the 4096-entry or 1 MiB limit")]
    ParametersTooLarge,
    #[error("script job is no longer active")]
    JobInactive,
    #[error("only queue events are durable")]
    NotDurable,
    #[error("script sequence is missing")]
    NoSequence,
    #[error("a job end's occurrence is too large")]
    OccurrenceRange,
    #[error("script job '{0}' does not exist")]
    JobMissing(String),
    #[error("'{0}' does not run on feeds")]
    NotOnFeeds(String),
    #[error("'{0}' is attached more than once")]
    AttachedTwice(String),
    #[error("the secret linked to input {0} is gone")]
    SecretGone(String),
    #[error("a secret in input {0} does not open with this instance's key")]
    SecretSealed(String),
    #[error("a secret in input {0} is too long or holds a control character")]
    SecretUnusable(String),
    #[error("encryption key is required to load secrets")]
    NoKey,
    #[error("post-processing scripts directory is not initialized")]
    NoDirectory,
    #[error("a script folder is not UTF-8")]
    FolderNotText,
    #[error("post-processing settings disappeared during update")]
    SettingsGone,
    #[error("script output exceeds its decode ceiling")]
    OutputTooLarge,
    #[error("script output state is missing")]
    NoOutputState,
    #[error("a recorded delivery has no known cause")]
    DeliveryCause,
    #[error("a recorded delivery names no known event")]
    DeliveryEvent,
    #[error("a recorded delivery has no known outcome")]
    DeliveryOutcome,
    // The run ended in an error, in the words kept with its event. They are
    // for the operator and nothing decides on them.
    #[error("{0}")]
    RunFailed(String),
}

impl From<ScriptStoreFault> for StateError {
    fn from(fault: ScriptStoreFault) -> Self {
        Self::Script(fault)
    }
}

// Why a torrent's row cannot be written as asked, by cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TorrentStoreFault {
    #[error("a torrent's files have no folder to go to")]
    NoFolder,
}

impl From<TorrentStoreFault> for StateError {
    fn from(fault: TorrentStoreFault) -> Self {
        Self::Torrent(fault)
    }
}

// A torrent's stored value, by the name its fault gives it: the column it is
// read from, or what the value is.
macro_rules! torrent_columns {
    ($($name:ident => $word:literal,)+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum TorrentColumn {
            $($name,)+
        }

        impl TorrentColumn {
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$name => $word,)+
                }
            }
        }
    };
}

torrent_columns! {
    ActiveDurationS => "active_duration_s",
    Attempts => "attempts",
    Bytes => "bytes",
    CategoryId => "category_id",
    ConsecutiveSeedingS => "consecutive_seeding_s",
    LastSearchSourceIdSetting => "cross_seed_last_search_source_id",
    DownloadEnds => "download_ends",
    DownloadLimit => "download_limit",
    DownloadedBytes => "downloaded_bytes",
    FailedBytes => "failed_bytes",
    FileIndex => "file index",
    FilePriorities => "file priorities",
    FinishedDurationS => "finished_duration_s",
    GuidHash => "guid_hash",
    Id => "id",
    NewSearchSourceId => "search source id",
    SearchMethod => "method",
    SearchSubject => "subject",
    SourceKind => "source_kind",
    UsenetJobId => "usenet_job_id",
    UsenetFileLength => "length",
    SearchSourceId => "search_source_id",
    InfoHashV1 => "info_hash_v1",
    InfoHashV2 => "info_hash_v2",
    InfohashV1 => "infohash_v1",
    InfohashV2 => "infohash_v2",
    Intent => "intent",
    Job => "job",
    JobId => "job_id",
    Kept => "kept",
    Layout => "layout",
    Made => "made",
    MadeJobId => "made_job_id",
    RowCount => "n",
    OriginId => "origin_id",
    Policy => "policy",
    PoolMember => "pool_member",
    RedundantBytes => "redundant_bytes",
    Source => "source",
    SourceJobId => "source_job_id",
    TotalLength => "total_length",
    TrackerNaming => "tracker naming",
    TrackerTier => "tracker tier",
    UnpackResult => "unpack result",
    UploadLimit => "upload_limit",
    UploadedBytes => "uploaded_bytes",
    WebSeedNaming => "web seed naming",
}

impl std::fmt::Display for TorrentColumn {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

// Why a torrent's stored rows are not read or written, by cause. The bounds a
// row broke are the torrent store's, and come with the fault.
#[derive(Debug, thiserror::Error)]
pub enum TorrentRowStoreFault {
    // A column holds a value this build does not take.
    #[error("stored torrent {what} is not valid: {value}")]
    NotValid { what: TorrentColumn, value: String },
    #[error("{0}")]
    JobId(std::num::TryFromIntError),
    #[error("{0} exceeds the database range")]
    PastRange(u64),
    #[error("{0}")]
    PolicyUnwritable(weaver_json::JsonError),
    #[error("a magnet holds at most {most} web seeds before its metainfo")]
    TooManyPendingWebSeeds { most: usize },
    #[error("a web seed URL is at most {most} bytes")]
    WebSeedTooLong { most: usize },
    #[error("a torrent placed from another's files needs its link and its origin")]
    CrossSeedUnplaced,
    #[error("a torrent needs a v1 or a v2 infohash")]
    NoInfohash,
    #[error("the torrent has no row to record its move on")]
    NoRowForMove,
    #[error("a path digest is not 16 bytes")]
    PathDigest,
    #[error("file {0} is out of range")]
    FileOutOfRange(i64),
    #[error("a torrent saves at most {most} peers, not {given}")]
    TooManyPeers { most: usize, given: usize },
    #[error("a .torrent over {most} bytes is not kept")]
    MetainfoTooLarge { most: usize },
    #[error("a tracker URL of torrent {} does not decrypt: {error}", .job_id.0)]
    TrackerUnread {
        job_id: JobId,
        error: SecretUnopened,
    },
    #[error("{0}")]
    WebSeedUnread(SecretUnopened),
    #[error("encryption key is required to store secrets")]
    NoKey,
    #[error(
        "torrents are not stored while the encryption key is held in memory only: \
         configure a key store or set WEAVER_ENCRYPTION_KEY"
    )]
    KeyInMemory,
}

impl From<TorrentRowStoreFault> for StateError {
    fn from(fault: TorrentRowStoreFault) -> Self {
        Self::TorrentRow(fault)
    }
}

// Why a stored secret of a torrent's did not open.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum SecretUnopened {
    #[error("no instance key to decrypt a tracker URL")]
    NoUrlKey,
    #[error("no instance key to decrypt a search source's secret")]
    NoSearchSecretKey,
    #[error("no instance key to decrypt a metainfo")]
    NoMetainfoKey,
    #[error("{0}")]
    Undecrypted(SealFault),
    #[error("a sealed metainfo is not text: {0}")]
    NotText(std::str::Utf8Error),
    #[error("a sealed metainfo does not decode: {0}")]
    NotDecoded(base64::DecodeError),
}

// Why an API key's row cannot be read or written, by cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ApiKeyStoreFault {
    #[error("a stored API key's scope is not a known one")]
    UnknownScope,
    #[error("an API key cannot be given this scope")]
    ScopeNotForKeys,
    #[error("database error: api key insert returned no id")]
    NoId,
    #[error("database error: api key hash cannot be NULL")]
    HashMissing,
    #[error("database error: api key hash must be 32 bytes")]
    HashLength,
}

impl From<ApiKeyStoreFault> for StateError {
    fn from(fault: ApiKeyStoreFault) -> Self {
        Self::ApiKey(fault)
    }
}

// Why a news server's row cannot be written, by cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ServerStoreFault {
    #[error("database error: server max download speed exceeds database range")]
    SpeedRange,
    #[error("database error: server download quota limit exceeds database range")]
    QuotaRange,
    #[error("database error: speed limit is out of range")]
    SpeedLimitRange,
    #[error("database error: server {0} not found")]
    NotFound(u32),
    #[error("database error: server id is outside the supported range")]
    IdRange,
    #[error("database error: {0}")]
    StoredId(std::num::TryFromIntError),
    #[error("database error: {owner} {id} has no transfer policy")]
    NoTransferPolicy { owner: PolicyOwner, id: u32 },
    #[error("database error: server download usage reset did not create state for server {0}")]
    UsageNotReset(u32),
    #[error("database error: server download usage {0} is too large")]
    UsageTooLarge(UsageField),
    #[error("database error: server download usage {0} must not be negative")]
    UsageNegative(UsageField),
    #[error("database error: server download usage {0} is invalid")]
    UsageInvalid(UsageField),
    #[error("database error: {0} must not be negative")]
    ColumnNegative(ServerColumn),
    #[error("database error: {0} is outside the supported range")]
    ColumnRange(ServerColumn),
    #[error("database error: no server IDs remain in the database range")]
    IdsExhausted,
    #[error("database error: server id {0} is out of range")]
    ProbedId(i64),
    #[error("database error: invalid probe timestamp {0}")]
    ProbeTime(i64),
}

// A stored number of a news server's row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerColumn {
    Id,
    Port,
    Connections,
    Priority,
    RetentionDays,
    MaxDownloadSpeed,
    QuotaLimit,
    QuotaResetTime,
    QuotaMonthlyResetDay,
    PipeliningDepth,
}

impl std::fmt::Display for ServerColumn {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Id => "server id",
            Self::Port => "server port",
            Self::Connections => "server connections",
            Self::Priority => "server priority",
            Self::RetentionDays => "server retention days",
            Self::MaxDownloadSpeed => "server max download speed",
            Self::QuotaLimit => "server download quota limit",
            Self::QuotaResetTime => "server download quota reset time",
            Self::QuotaMonthlyResetDay => "server download quota monthly reset day",
            Self::PipeliningDepth => "server pipelining depth",
        })
    }
}

// A stored choice of a news server's row that is none of its values.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ServerChoiceFault {
    #[error("invalid server download quota period '{0}'")]
    QuotaPeriod(String),
    #[error("invalid server download quota weekday '{0}'")]
    QuotaWeekday(String),
}

// Whose bytes a transfer policy holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyOwner {
    Server,
    Egress,
}

impl std::fmt::Display for PolicyOwner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Server => "server",
            Self::Egress => "egress",
        })
    }
}

// A value of a stored usage row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsageField {
    ServerId,
    LifetimeBytes,
    QuotaBaselineBytes,
    UploadLifetimeBytes,
    UploadQuotaBaselineBytes,
    WindowStart,
    WindowEnd,
    UpdatedAt,
}

impl std::fmt::Display for UsageField {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::ServerId => "server id",
            Self::LifetimeBytes => "lifetime bytes",
            Self::QuotaBaselineBytes => "quota baseline bytes",
            Self::UploadLifetimeBytes => "upload lifetime bytes",
            Self::UploadQuotaBaselineBytes => "upload quota baseline bytes",
            Self::WindowStart => "window start",
            Self::WindowEnd => "window end",
            Self::UpdatedAt => "updated at",
        })
    }
}

impl From<ServerStoreFault> for StateError {
    fn from(fault: ServerStoreFault) -> Self {
        Self::Server(fault)
    }
}

// Why the saved schedules cannot be read or changed as asked, by cause.
#[derive(Debug, thiserror::Error)]
pub enum ScheduleStoreFault {
    #[error("database error: id {0} is out of range")]
    IdRange(i64),
    #[error("database error: missing schedule lock row")]
    NoLockRow,
    #[error("database error: {0}")]
    Unreadable(weaver_json::JsonError),
    #[error("database error: {0}")]
    Unwritable(weaver_json::JsonError),
    #[error("database error: server {0} not found")]
    NoServer(u32),
    #[error("database error: egress {0} not found")]
    NoEgress(u32),
    #[error("database error: only the global speed limit has an upload limit")]
    UploadLimitNotGlobal,
    #[error("database error: a provider's speed limit cannot be zero")]
    ServerLimitZero,
    #[error("database error: a bandwidth split gives usenet {min}% to {max}%")]
    SplitRange { min: u8, max: u8 },
}

impl From<ScheduleStoreFault> for StateError {
    fn from(fault: ScheduleStoreFault) -> Self {
        Self::Schedule(fault)
    }
}

// Why the dismissed confirmations cannot be saved, by cause.
#[derive(Debug, thiserror::Error)]
pub enum ConfirmationStoreFault {
    #[error("database error: confirmations writer unavailable")]
    WriterGone,
    #[error("database error: {0}")]
    Unwritable(weaver_json::JsonError),
}

impl From<ConfirmationStoreFault> for StateError {
    fn from(fault: ConfirmationStoreFault) -> Self {
        Self::Confirmation(fault)
    }
}

// Why stored network settings do not hold together, by cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum NetworkStoreFault {
    #[error("a DNS profile names a server list that does not exist")]
    MissingServerList,
    #[error("a restored DNS server list cannot be read")]
    UnreadableServerList,
    #[error("a restored DNS profile is not in the form a save stores")]
    UnsavedProfileForm,
    #[error("proxy IDs exhausted")]
    ProxyIdsExhausted,
    #[error("the egress is gone")]
    EgressGone,
}

impl From<weaver_server_disk::store::DiskError> for StateError {
    fn from(error: weaver_server_disk::store::DiskError) -> Self {
        Self::Io(error.into())
    }
}

impl From<NetworkStoreFault> for StateError {
    fn from(fault: NetworkStoreFault) -> Self {
        Self::Network(fault)
    }
}

// Why the stored routes, proxies, egresses and DNS settings cannot be read or
// written, by cause.
#[derive(Debug, thiserror::Error)]
pub enum RoutingStoreFault {
    #[error("database error: {0}")]
    Number(#[from] std::num::TryFromIntError),
    #[error("database error: {0}")]
    Json(#[from] weaver_json::JsonError),
    #[error("database error: {0}")]
    Address(#[from] std::net::AddrParseError),
    #[error("database error: {0}")]
    Seal(#[from] SealFault),
    #[error("database error: encryption key required for proxy credentials")]
    NoKey,
    #[error("database error: cannot decrypt proxy credentials")]
    CredentialsUnreadable,
    #[error("database error: invalid stored proxy credentials")]
    CredentialsInvalid,
    #[error("database error: proxy no longer exists")]
    ProxyGone,
    #[error("database error: proxy revision changed")]
    ProxyRevisionChanged,
    #[error("database error: SSH host key does not match persisted trust")]
    HostKeyMismatch,
    #[error("database error: proxy save returned no profile")]
    NoProfileSaved,
    #[error("database error: one save names a proxy twice")]
    ProxyNamedTwice,
    #[error("database error: missing interface binding")]
    InterfaceMissing,
    #[error("database error: missing source address")]
    SourceAddressMissing,
    #[error("database error: unknown stored egress binding")]
    UnknownBinding,
    #[error("database error: {}", .0.message)]
    EgressInvalid(Refusal),
    #[error("database error: invalid egress quota period '{0}'")]
    UnknownQuotaPeriod(String),
    #[error("database error: invalid egress quota weekday '{0}'")]
    UnknownQuotaWeekday(String),
    #[error("database error: unknown stored route consumer {0}")]
    UnknownConsumer(String),
    #[error("database error: cannot allocate egress id")]
    NoEgressId,
    #[error("database error: egress ids are exhausted")]
    EgressIdsExhausted,
    #[error("database error: cannot allocate pool id")]
    NoPoolId,
    #[error("database error: unknown stored DNS profile kind")]
    UnknownDnsProfileKind,
    #[error("database error: unknown stored DNS answerer")]
    UnknownDnsAnswerer,
    #[error("database error: unknown stored DNS trust")]
    UnknownDnsTrust,
    #[error("database error: unknown stored DNS transit")]
    UnknownDnsTransit,
    #[error("database error: cannot allocate an id")]
    NoDnsId,
    #[error("database error: cannot count rows")]
    NoDnsCount,
    #[error("database error: DNS server list is too large to store")]
    DnsServersTooLarge,
}

impl From<RoutingStoreFault> for StateError {
    fn from(fault: RoutingStoreFault) -> Self {
        Self::Routing(fault)
    }
}

// Why the stored VPN accounts cannot be read or written, by cause.
#[derive(Debug, thiserror::Error)]
pub enum VpnStoreFault {
    #[error("database error: {0}")]
    Number(#[from] std::num::TryFromIntError),
    #[error("database error: {0}")]
    Json(#[from] weaver_json::JsonError),
    #[error("database error: {0}")]
    Address(#[from] std::net::AddrParseError),
    #[error("database error: {0}")]
    Seal(#[from] SealFault),
    #[error("database error: unknown VPN account state")]
    UnknownState,
    #[error("database error: encryption key required for VPN account secrets")]
    NoKey,
    #[error("database error: account count missing")]
    NoCount,
    #[error("database error: VPN account ids exhausted")]
    IdsExhausted,
    #[error("database error: VPN account tunnel unreadable")]
    TunnelUnreadable,
}

impl From<VpnStoreFault> for StateError {
    fn from(fault: VpnStoreFault) -> Self {
        Self::Vpn(fault)
    }
}

// Why the stored SMB shares cannot be read or written, by cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ShareStoreFault {
    #[error("database error: SMB share port is outside the supported range")]
    PortRange,
    #[error("database error: SMB share id is outside the supported range")]
    IdRange,
    #[error("database error: no SMB share ids remain")]
    IdsExhausted,
}

impl From<ShareStoreFault> for StateError {
    fn from(fault: ShareStoreFault) -> Self {
        Self::Share(fault)
    }
}

// Why a stored setting is not one of its key's values, by cause.
#[derive(Debug, thiserror::Error)]
pub enum SettingStoreFault {
    #[error("database error: {key} is not a port: {stored}")]
    NotAPort { key: &'static str, stored: String },
}

impl From<SettingStoreFault> for StateError {
    fn from(fault: SettingStoreFault) -> Self {
        Self::Setting(fault)
    }
}

// Why stored state did not load. `Read`: the database did not return it, or
// what it returned did not decrypt, and a later try may read it. `Rows`: it
// returned it, and a value in it is not one this build takes.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    #[error("{0}")]
    Read(StateError),
    #[error("{0}")]
    Rows(StateError),
}

impl From<LoadError> for StateError {
    fn from(error: LoadError) -> Self {
        match error {
            LoadError::Read(error) | LoadError::Rows(error) => error,
        }
    }
}

impl StateError {
    pub fn refusal(&self) -> Option<&Refusal> {
        match self {
            Self::Refused(refusal) => Some(refusal),
            Self::Io(_)
            | Self::Database(_)
            | Self::OutOfSpace(_)
            | Self::Conflict(_)
            | Self::I2p(_)
            | Self::Network(_)
            | Self::Torrent(_)
            | Self::TorrentRow(_)
            | Self::ApiKey(_)
            | Self::Server(_)
            | Self::Schedule(_)
            | Self::Confirmation(_)
            | Self::Routing(_)
            | Self::Vpn(_)
            | Self::Share(_)
            | Self::Setting(_)
            | Self::Seal(_)
            | Self::TaskEnded(_)
            | Self::FeedVerdict(_)
            | Self::Script(_)
            | Self::NoRandomBytes(_) => None,
        }
    }
}

// Why an ordered write did not commit, as its waiter is told.
#[derive(Debug, Clone, thiserror::Error)]
pub enum WriteFailed {
    // The write ran and the store refused it.
    #[error("{0}")]
    Refused(std::sync::Arc<StateError>),
    #[error("the write could not be queued")]
    NotQueued,
    #[error("the database writer closed before it ran")]
    WriterClosed,
}

impl WriteFailed {
    // Whether the database's disk had no room for the write.
    pub fn out_of_space(&self) -> bool {
        match self {
            Self::Refused(error) => match &**error {
                StateError::OutOfSpace(_) => true,
                StateError::Io(error) => weaver_server_disk::operations::is_out_of_space(error),
                StateError::Database(_)
                | StateError::Conflict(_)
                | StateError::Refused(_)
                | StateError::I2p(_)
                | StateError::Network(_)
                | StateError::Torrent(_)
                | StateError::TorrentRow(_)
                | StateError::ApiKey(_)
                | StateError::Server(_)
                | StateError::Schedule(_)
                | StateError::Confirmation(_)
                | StateError::Routing(_)
                | StateError::Vpn(_)
                | StateError::Share(_)
                | StateError::Setting(_)
                | StateError::Seal(_)
                | StateError::TaskEnded(_)
                | StateError::FeedVerdict(_)
                | StateError::Script(_)
                | StateError::NoRandomBytes(_) => false,
            },
            Self::NotQueued | Self::WriterClosed => false,
        }
    }
}

impl From<StateError> for WriteFailed {
    fn from(error: StateError) -> Self {
        Self::Refused(std::sync::Arc::new(error))
    }
}
