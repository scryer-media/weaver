// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An operator's input that was refused. `code` is stable and part of the API;
// `message` is the plain sentence; `params` holds the values the sentence
// names, for a client that words the refusal itself.
#[derive(Debug, Clone, PartialEq)]
pub struct Refusal {
    pub code: &'static str,
    // Which bound or rule refused it, when one code covers several.
    pub reason: Option<RefusalReason>,
    pub message: String,
    pub params: serde_json::Map<String, serde_json::Value>,
}

// What a refusal's code leaves open. Stable, and part of the API, which gives
// it under `reason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalReason {
    AttributeCount,
    AttributeKeyBytes,
    AttributeBytes,
}

impl RefusalReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AttributeCount => "ATTRIBUTE_COUNT",
            Self::AttributeKeyBytes => "ATTRIBUTE_KEY_BYTES",
            Self::AttributeBytes => "ATTRIBUTE_BYTES",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StateError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("database error: {0}")]
    Database(String),

    // The task that ran the call did not finish.
    #[error("database error: {0}")]
    TaskEnded(tokio::task::JoinError),

    // The database's disk, or the quota on it, had no room for the write:
    // nothing is wrong with the statement or the rows.
    #[error("database error: {0}")]
    OutOfSpace(String),

    #[error("state conflict: {0}")]
    Conflict(String),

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

    // The system's random source gave nothing, so what was to be drawn from
    // it was not made.
    #[error("the system's random source failed: {0}")]
    NoRandomBytes(getrandom::Error),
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
    Unreadable(serde_json::Error),
    #[error("database error: {0}")]
    Unwritable(serde_json::Error),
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
    Unwritable(serde_json::Error),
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

impl From<NetworkStoreFault> for StateError {
    fn from(fault: NetworkStoreFault) -> Self {
        Self::Network(fault)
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
            | Self::ApiKey(_)
            | Self::Server(_)
            | Self::Schedule(_)
            | Self::Confirmation(_)
            | Self::TaskEnded(_)
            | Self::NoRandomBytes(_) => None,
        }
    }
}

// Why an ordered write did not commit, as its waiter is told: the message,
// and whether the database's disk had no room for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteFailed {
    pub message: String,
    pub out_of_space: bool,
}

impl WriteFailed {
    // A write that failed for a reason other than room.
    pub fn other(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            out_of_space: false,
        }
    }
}

impl From<&StateError> for WriteFailed {
    fn from(error: &StateError) -> Self {
        Self {
            message: error.to_string(),
            out_of_space: match error {
                StateError::OutOfSpace(_) => true,
                StateError::Io(error) => weaver_server_disk::operations::is_out_of_space(error),
                StateError::Database(_)
                | StateError::Conflict(_)
                | StateError::Refused(_)
                | StateError::I2p(_)
                | StateError::Network(_)
                | StateError::Torrent(_)
                | StateError::ApiKey(_)
                | StateError::Server(_)
                | StateError::Schedule(_)
                | StateError::Confirmation(_)
                | StateError::TaskEnded(_)
                | StateError::NoRandomBytes(_) => false,
            },
        }
    }
}

impl std::fmt::Display for WriteFailed {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}
