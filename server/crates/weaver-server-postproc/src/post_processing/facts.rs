// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a queue event says, typed where it is raised. A field here is a fact:
// its name is what a message template calls it and the key the default
// message gives it. Nothing here is a secret: an address is its scheme, host
// and port alone.

use std::borrow::Cow;

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use weaver_server_base::date_text::{Fraction, UtcMark, rfc3339};
use weaver_server_history::history::cross_seed_sources::{CrossSeedOrigin, CrossSeedSourceKind};
use weaver_server_history::history::nzbget_state::NzbgetMarkStatus;
use weaver_server_jobs::jobs::model::{HistoryStatus, Protocol};
use weaver_server_net::bandwidth::QuotaState;
use weaver_server_net::proxies::route_health::RouteKind;
use weaver_server_settings::settings::model::SeedingAction;

use super::model::{PipelineFailureStage, QueueEvent};

// The version of the default message. A field may be added under the same
// number; one renamed, removed or given another meaning raises it.
pub const MESSAGE_VERSION: u32 = 1;
// How many of a finished job's files are named, and in how many bytes.
pub const FILES_NAMED: usize = 200;
pub const FILE_NAMES_BYTES: usize = 16 * 1024;
// How much of a failure's words is told.
pub const FAILURE_WORDS_BYTES: usize = 4 * 1024;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub enum FactKind {
    Text,
    List,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum FactValue<'a> {
    Text(Cow<'a, str>),
    List(Vec<Cow<'a, str>>),
}

// The type of a fact's field, which says its kind.
trait FactField {
    const KIND: FactKind = FactKind::Text;
}

impl<T: FactField> FactField for Option<T> {
    const KIND: FactKind = T::KIND;
}

impl FactField for Vec<String> {
    const KIND: FactKind = FactKind::List;
}

macro_rules! text_facts {
    ($($field:ty),+ $(,)?) => { $(impl FactField for $field {})+ };
}

text_facts!(
    String,
    u32,
    u64,
    f64,
    Protocol,
    HistoryStatus,
    PipelineFailureStage,
    DeletionReason,
    NzbgetMarkStatus,
    UrlStatus,
    SeedingAction,
    StoppedSeeding,
    QuotaDirection,
    QuotaState,
    RouteKind,
    CrossSeedOrigin,
    CrossSeedSourceKind,
    CrossSeedStarted,
    CrossSeedFault,
);

// A family of facts: the struct, and the name and kind of each field.
macro_rules! facts {
    (
        $(#[$meta:meta])*
        pub struct $family:ident {
            $($(#[$attr:meta])* pub $field:ident: $of:ty),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        pub struct $family {
            $($(#[$attr])* pub $field: $of),+
        }

        impl $family {
            const NAMES: &'static [(&'static str, FactKind)] =
                &[$((stringify!($field), <$of as FactField>::KIND)),+];
        }
    };
}

facts! {
    // The job an event is about.
    pub struct JobFacts {
        pub job_id: u64,
        pub name: String,
        pub category: Option<String>,
        #[serde(with = "protocol_word")]
        pub protocol: Protocol,
        pub size: u64,
        pub downloaded: u64,
        // Read as the event is admitted: a raising site leaves them empty.
        pub tags: Vec<String>,
    }
}

facts! {
    // What only a torrent's job has.
    pub struct TorrentFacts {
        pub info_hash: String,
        // The tracker it goes by.
        pub tracker: Option<String>,
        pub ratio: f64,
    }
}

facts! {
    pub struct JobDeletedFacts {
        pub reason: DeletionReason,
    }
}

facts! {
    pub struct JobMarkedFacts {
        #[serde(with = "mark_word")]
        pub mark: NzbgetMarkStatus,
    }
}

facts! {
    pub struct JobFinishedFacts {
        #[serde(with = "status_word")]
        pub status: HistoryStatus,
        // The stage that failed, or left the job short, where one is known.
        pub stage: Option<PipelineFailureStage>,
        // The failure in words, to be shown and never decided on.
        pub message: Option<String>,
        // Seconds from the job's arrival to its end.
        pub duration: u64,
        pub output_folder: Option<String>,
        // How many files it delivered whole, where that is known.
        pub file_count: Option<u64>,
    }
}

facts! {
    pub struct UrlFacts {
        pub url: Option<String>,
        pub status: UrlStatus,
        pub category: Option<String>,
    }
}

facts! {
    pub struct SeedingFinishedFacts {
        pub action: SeedingAction,
    }
}

facts! {
    pub struct SeedingStoppedFacts {
        pub reason: StoppedSeeding,
    }
}

facts! {
    pub struct QuotaFacts {
        pub egress_id: u32,
        pub direction: QuotaDirection,
        pub state: QuotaState,
    }
}

facts! {
    pub struct RouteUpFacts {
        pub egress_id: u32,
        #[serde(with = "route_word")]
        pub route_kind: RouteKind,
        pub route_name: String,
    }
}

facts! {
    pub struct RouteDownFacts {
        pub egress_id: u32,
        #[serde(with = "route_word")]
        pub route_kind: RouteKind,
        pub route_name: String,
        // Why it is down, in words.
        pub reason: String,
    }
}

facts! {
    // The job the torrent is a cross-seed of, a torrent or a finished one.
    pub struct CrossSeedAddedFacts {
        pub source_job_id: u64,
        #[serde(with = "source_word")]
        pub source_kind: CrossSeedSourceKind,
        #[serde(with = "asker_word")]
        pub origin: CrossSeedOrigin,
        pub outcome: CrossSeedStarted,
    }
}

facts! {
    pub struct CrossSeedFailedFacts {
        // The torrent's that was asked for, once its .torrent was read.
        pub info_hash: Option<String>,
        // The job it was to be made of, where one was matched.
        pub source_job_id: Option<u64>,
        #[serde(with = "some_source_word")]
        pub source_kind: Option<CrossSeedSourceKind>,
        #[serde(with = "asker_word")]
        pub origin: CrossSeedOrigin,
        pub outcome: CrossSeedFault,
    }
}

// How a type another part of Weaver owns is written among the facts, each
// value by one word, and read back.
macro_rules! words {
    ($($module:ident: $of:ty, $write:expr, $read:expr;)+) => {
        $(mod $module {
            use super::*;
            use serde::de::Error;

            pub fn serialize<S: serde::Serializer>(
                value: &$of,
                serializer: S,
            ) -> Result<S::Ok, S::Error> {
                let write: fn($of) -> &'static str = $write;
                serializer.serialize_str(write(*value))
            }

            pub fn deserialize<'de, D: serde::Deserializer<'de>>(
                deserializer: D,
            ) -> Result<$of, D::Error> {
                let read: fn(&str) -> Option<$of> = $read;
                let word = String::deserialize(deserializer)?;
                read(&word).ok_or_else(|| D::Error::custom("an unknown word"))
            }
        })+
    };
}

words! {
    protocol_word: Protocol, |value| value.as_str(), Protocol::parse;
    status_word: HistoryStatus, |value| value.as_str(), HistoryStatus::parse;
    route_word: RouteKind, |value| value.as_str(), RouteKind::parse;
    source_word: CrossSeedSourceKind, |value| value.code(), CrossSeedSourceKind::of_code;
    asker_word: CrossSeedOrigin, |value| value.code(), CrossSeedOrigin::of_code;
    mark_word: NzbgetMarkStatus, mark_told, |word| {
        [NzbgetMarkStatus::Bad, NzbgetMarkStatus::Good, NzbgetMarkStatus::Success]
            .into_iter()
            .find(|mark| mark_told(*mark) == word)
    };
}

mod some_source_word {
    use super::{CrossSeedSourceKind, source_word};
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    #[serde(transparent)]
    struct Word(#[serde(with = "source_word")] CrossSeedSourceKind);

    pub fn serialize<S: serde::Serializer>(
        value: &Option<CrossSeedSourceKind>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        value.map(Word).serialize(serializer)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<CrossSeedSourceKind>, D::Error> {
        Ok(Option::<Word>::deserialize(deserializer)?.map(|word| word.0))
    }
}

fn mark_told(mark: NzbgetMarkStatus) -> &'static str {
    match mark {
        NzbgetMarkStatus::Bad => "bad",
        NzbgetMarkStatus::Good => "good",
        NzbgetMarkStatus::Success => "success",
    }
}

impl JobFinishedFacts {
    // With no more of the failure's words than are told.
    pub(super) fn bounded(mut self) -> Self {
        if let Some(message) = &mut self.message {
            message.truncate(message.floor_char_boundary(FAILURE_WORDS_BYTES));
        }
        self
    }
}

// Why a job was deleted.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeletionReason {
    // As a duplicate of another job.
    Duplicate,
    // By hand.
    Manual,
    // Weaver failed it for want of articles.
    Health,
}

impl DeletionReason {
    // As `NZBNA_DELETESTATUS` says it.
    pub const fn script_word(self) -> &'static str {
        match self {
            Self::Duplicate => "DUPE",
            Self::Manual => "MANUAL",
            Self::Health => "HEALTH",
        }
    }
}

// How the add of a URL ended.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UrlStatus {
    // The NZB was fetched and accepted into the queue.
    Success,
    // The NZB could not be fetched.
    Failure,
    // The NZB was fetched but rejected on submission.
    ScanFailure,
}

impl UrlStatus {
    // As `NZBNA_URLSTATUS` says it.
    pub const fn script_word(self) -> &'static str {
        match self {
            Self::Success => "SUCCESS",
            Self::Failure => "FAILURE",
            Self::ScanFailure => "SCAN_FAILURE",
        }
    }
}

// Why a seed stopped seeding before its goals were met.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoppedSeeding {
    // It failed, or unpacking refused its output.
    Failed,
    Paused,
    Removed,
}

impl StoppedSeeding {
    #[cfg(any(test, feature = "test-support"))]
    pub const ALL: [Self; 3] = [Self::Failed, Self::Paused, Self::Removed];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Failed => "failed",
            Self::Paused => "paused",
            Self::Removed => "removed",
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|reason| reason.as_str() == value)
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaDirection {
    Download,
    Upload,
}

impl QuotaDirection {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Download => "download",
            Self::Upload => "upload",
        }
    }
}

// What a cross-seed does once it is added.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CrossSeedStarted {
    // It lacks nothing.
    Added,
    // It fetches the little it lacks.
    AddedPartly,
    // It lacks more, and waits to be started.
    AddedWaiting,
}

impl CrossSeedStarted {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Added => "added",
            Self::AddedPartly => "added_partly",
            Self::AddedWaiting => "added_waiting",
        }
    }
}

// Why a torrent asked for as a cross-seed was not added as one.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CrossSeedFault {
    // Files were paired with its own, and not proven to be them.
    NotProven,
    // Its files could not be linked.
    NotPlaced,
    // Two of its files have one path on the disk.
    PathTaken,
    // A file that would be linked shares a piece with one not here.
    SharedPiece,
    // Refused as an ordinary add of it would be.
    NotAdmitted,
    // Its .torrent could not be fetched.
    FetchFailed,
    // What was given is no .torrent.
    #[serde(rename = "not_a_torrent")]
    NotATorrent,
    // Its .torrent is larger than one may be.
    TooLarge,
    // Its .torrent is kept, and does not open with this instance's key.
    Unreadable,
}

impl CrossSeedFault {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotProven => "not_proven",
            Self::NotPlaced => "not_placed",
            Self::PathTaken => "path_taken",
            Self::SharedPiece => "shared_piece",
            Self::NotAdmitted => "not_admitted",
            Self::FetchFailed => "fetch_failed",
            Self::NotATorrent => "not_a_torrent",
            Self::TooLarge => "too_large",
            Self::Unreadable => "unreadable",
        }
    }
}

// The scheme, host and port of an address, or none for what is no address
// with a host.
pub fn origin(address: &str) -> Option<String> {
    let address = url::Url::parse(address.trim()).ok()?;
    let host = address.host_str()?;
    Some(match address.port_or_known_default() {
        Some(port) => format!("{}://{host}:{port}", address.scheme()),
        None => format!("{}://{host}", address.scheme()),
    })
}

// The files a job delivered whole, named up to the bounds.
#[derive(Debug, Clone, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct DeliveredFiles {
    named: Vec<String>,
    count: u64,
}

impl DeliveredFiles {
    pub fn of(names: impl IntoIterator<Item = String>) -> Self {
        let mut files = Self::default();
        let mut room = Some(FILE_NAMES_BYTES);
        for name in names {
            files.count += 1;
            room = room
                .filter(|_| files.named.len() < FILES_NAMED)
                .and_then(|left| left.checked_sub(name.len()));
            if room.is_some() {
                files.named.push(name);
            }
        }
        files
    }
}

// What an event says beside the job it is about.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum OwnFacts {
    // Nothing more.
    None,
    Deleted(JobDeletedFacts),
    Marked(JobMarkedFacts),
    Finished(JobFinishedFacts, Option<DeliveredFiles>),
    Url(UrlFacts),
    SeedingFinished(SeedingFinishedFacts),
    SeedingStopped(SeedingStoppedFacts),
    Quota(QuotaFacts),
    RouteDown(RouteDownFacts),
    RouteUp(RouteUpFacts),
    CrossSeedAdded(CrossSeedAddedFacts),
    CrossSeedFailed(CrossSeedFailedFacts),
}

// Everything one event says.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventFacts {
    pub(super) job: Option<JobFacts>,
    torrent: Option<TorrentFacts>,
    own: OwnFacts,
}

macro_rules! own_facts {
    ($($maker:ident: $variant:ident($facts:ty)),+ $(,)?) => {
        $(pub fn $maker(self, facts: $facts) -> Self {
            Self { own: OwnFacts::$variant(facts), ..self }
        })+
    };
}

impl EventFacts {
    // An event of a job, `torrent` for one that is a torrent's.
    pub fn of_job(job: JobFacts, torrent: Option<TorrentFacts>) -> Self {
        Self {
            job: Some(job),
            torrent,
            own: OwnFacts::None,
        }
    }

    // An event of no job.
    pub fn jobless() -> Self {
        Self {
            job: None,
            torrent: None,
            own: OwnFacts::None,
        }
    }

    own_facts! {
        deleted: Deleted(JobDeletedFacts),
        marked: Marked(JobMarkedFacts),
        url: Url(UrlFacts),
        seeding_finished: SeedingFinished(SeedingFinishedFacts),
        seeding_stopped: SeedingStopped(SeedingStoppedFacts),
        quota: Quota(QuotaFacts),
        route_down: RouteDown(RouteDownFacts),
        route_up: RouteUp(RouteUpFacts),
        cross_seed_added: CrossSeedAdded(CrossSeedAddedFacts),
        cross_seed_failed: CrossSeedFailed(CrossSeedFailedFacts),
    }

    // `files` is none where the job has no delivery to list.
    pub fn finished(self, facts: JobFinishedFacts, files: Option<DeliveredFiles>) -> Self {
        let facts = JobFinishedFacts {
            file_count: files.as_ref().map(|files| files.count),
            ..facts
        };
        Self {
            own: OwnFacts::Finished(facts, files),
            ..self
        }
    }

    // The facts by name, as a message is written from them.
    pub fn told(&self) -> Result<ToldFacts, serde_json::Error> {
        let mut told = Map::new();
        if let Some(job) = &self.job {
            add(&mut told, job)?;
        }
        if let Some(torrent) = &self.torrent {
            add(&mut told, torrent)?;
        }
        match &self.own {
            OwnFacts::None => {}
            OwnFacts::Deleted(facts) => add(&mut told, facts)?,
            OwnFacts::Marked(facts) => add(&mut told, facts)?,
            OwnFacts::Finished(facts, files) => {
                add(&mut told, facts)?;
                let named = files.as_ref().map_or(&[][..], |files| &files.named);
                told.insert(FILES.into(), serde_json::to_value(named)?);
            }
            OwnFacts::Url(facts) => add(&mut told, facts)?,
            OwnFacts::SeedingFinished(facts) => add(&mut told, facts)?,
            OwnFacts::SeedingStopped(facts) => add(&mut told, facts)?,
            OwnFacts::Quota(facts) => add(&mut told, facts)?,
            OwnFacts::RouteDown(facts) => add(&mut told, facts)?,
            OwnFacts::RouteUp(facts) => add(&mut told, facts)?,
            OwnFacts::CrossSeedAdded(facts) => add(&mut told, facts)?,
            OwnFacts::CrossSeedFailed(facts) => add(&mut told, facts)?,
        }
        Ok(ToldFacts(told))
    }
}

// A waiting call's facts are stored as a format byte, then one zstd frame of
// the MessagePack of the typed facts, each family's fields in their order: a
// field added, moved or removed is another format.
const STORED_FORMAT: u8 = 1;
const STORED_ZSTD_LEVEL: i32 = 3;
// The most the facts of one event may come to, before they are packed.
pub const STORED_FACTS_BYTES: usize = 64 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum StoredFactsError {
    #[error("the facts come to {0} bytes, more than an event may say")]
    TooLarge(usize),
    #[error("the facts could not be written")]
    Unwritten,
    #[error("the stored facts are of format {0:?}, which this version does not read")]
    Format(Option<u8>),
    #[error("the stored facts are damaged")]
    Damaged,
}

impl From<StoredFactsError> for weaver_server_db::persistence::StoreFault {
    fn from(error: StoredFactsError) -> Self {
        Self::Scripts(Box::new(error))
    }
}

impl EventFacts {
    // The facts as a call that waits keeps them.
    pub fn stored(&self) -> Result<Vec<u8>, StoredFactsError> {
        let body = rmp_serde::to_vec(self).map_err(|_| StoredFactsError::Unwritten)?;
        if body.len() > STORED_FACTS_BYTES {
            return Err(StoredFactsError::TooLarge(body.len()));
        }
        let packed = zstd::bulk::compress(&body, STORED_ZSTD_LEVEL)
            .map_err(|_| StoredFactsError::Unwritten)?;
        let mut stored = Vec::with_capacity(1 + packed.len());
        stored.push(STORED_FORMAT);
        stored.extend_from_slice(&packed);
        Ok(stored)
    }

    pub fn read_stored(stored: &[u8]) -> Result<Self, StoredFactsError> {
        let packed = match stored.split_first() {
            Some((&STORED_FORMAT, packed)) => packed,
            other => return Err(StoredFactsError::Format(other.map(|(format, _)| *format))),
        };
        let body = zstd::bulk::decompress(packed, STORED_FACTS_BYTES)
            .map_err(|_| StoredFactsError::Damaged)?;
        rmp_serde::from_slice(&body).map_err(|_| StoredFactsError::Damaged)
    }
}

fn add(told: &mut Map<String, Value>, facts: &impl Serialize) -> Result<(), serde_json::Error> {
    if let Value::Object(fields) = serde_json::to_value(facts)? {
        told.extend(fields);
    }
    Ok(())
}

const EVENT: &str = "event";
const TIME: &str = "time";
const DELIVERY_ID: &str = "delivery_id";
const FILES: &str = "files";

const EVERY_EVENT: &[(&str, FactKind)] = &[
    (EVENT, FactKind::Text),
    (TIME, FactKind::Text),
    (DELIVERY_ID, FactKind::Text),
];
const DELIVERY: &[(&str, FactKind)] = &[(FILES, FactKind::List)];

// Every fact `event` can say. One an event of a torrent alone has is among
// those of an event every kind of job raises, and is empty for a job that is
// no torrent.
pub fn fact_names(event: QueueEvent) -> Vec<(&'static str, FactKind)> {
    let (job, torrent) = (JobFacts::NAMES, TorrentFacts::NAMES);
    let of_event: &[&[(&'static str, FactKind)]] = match event {
        QueueEvent::NzbAdded | QueueEvent::NzbNamed | QueueEvent::NzbDownloaded => &[job],
        QueueEvent::FileDownloaded
        | QueueEvent::TorrentAdded
        | QueueEvent::TorrentDownloaded
        | QueueEvent::JobAdded
        | QueueEvent::JobDownloaded => &[job, torrent],
        QueueEvent::NzbDeleted => &[job, JobDeletedFacts::NAMES],
        QueueEvent::TorrentDeleted | QueueEvent::JobDeleted => {
            &[job, torrent, JobDeletedFacts::NAMES]
        }
        QueueEvent::NzbMarked | QueueEvent::TorrentMarked => &[job, JobMarkedFacts::NAMES],
        QueueEvent::JobFinished => &[job, torrent, JobFinishedFacts::NAMES, DELIVERY],
        QueueEvent::UrlCompleted => &[UrlFacts::NAMES],
        QueueEvent::SeedingFinished => &[job, torrent, SeedingFinishedFacts::NAMES],
        QueueEvent::SeedingStopped => &[job, torrent, SeedingStoppedFacts::NAMES],
        QueueEvent::QuotaNormal | QueueEvent::QuotaTrickle | QueueEvent::QuotaStopped => {
            &[QuotaFacts::NAMES]
        }
        QueueEvent::RouteDown => &[RouteDownFacts::NAMES],
        QueueEvent::RouteUp => &[RouteUpFacts::NAMES],
        QueueEvent::CrossSeedAdded => &[job, torrent, CrossSeedAddedFacts::NAMES],
        QueueEvent::CrossSeedFailed => &[CrossSeedFailedFacts::NAMES],
    };
    std::iter::once(&EVERY_EVENT)
        .chain(of_event)
        .flat_map(|names| names.iter().copied())
        .collect()
}

// An event's facts by name.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ToldFacts(Map<String, Value>);

// One event as one receiver is told it.
pub struct EventMessage<'a> {
    pub event: QueueEvent,
    pub raised_at_ms: i64,
    pub delivery_id: &'a str,
    pub facts: &'a ToldFacts,
}

#[derive(Serialize)]
struct DefaultBody<'a> {
    version: u32,
    event: &'static str,
    time: String,
    delivery_id: &'a str,
    #[serde(flatten)]
    facts: Map<String, Value>,
}

impl EventMessage<'_> {
    // The fact `name`: empty when the event can say it and this one does
    // not, none when the event has no such fact.
    pub fn fact(&self, name: &str) -> Option<FactValue<'_>> {
        let (_, kind) = fact_names(self.event)
            .into_iter()
            .find(|(known, _)| *known == name)?;
        let own = match name {
            EVENT => Some(Cow::Borrowed(self.event.as_str())),
            TIME => Some(Cow::Owned(self.time())),
            DELIVERY_ID => Some(Cow::Borrowed(self.delivery_id)),
            _ => None,
        };
        if let Some(own) = own {
            return Some(FactValue::Text(own));
        }
        let value = self.facts.0.get(name);
        Some(match kind {
            FactKind::Text => FactValue::Text(value.map(text).unwrap_or_default()),
            FactKind::List => FactValue::List(
                value
                    .and_then(Value::as_array)
                    .map(|items| items.iter().map(text).collect())
                    .unwrap_or_default(),
            ),
        })
    }

    // The message sent where no template is saved: every fact but the
    // names of the files.
    #[cfg_attr(
        dylint_lib = "direct_json",
        allow(direct_json, reason = "a negative zero is kept")
    )]
    pub fn default_body(&self) -> Result<String, serde_json::Error> {
        let mut facts = self.facts.0.clone();
        facts.remove(FILES);
        serde_json::to_string(&DefaultBody {
            version: MESSAGE_VERSION,
            event: self.event.as_str(),
            time: self.time(),
            delivery_id: self.delivery_id,
            facts,
        })
    }

    // When the event was raised, in UTC to the second.
    fn time(&self) -> String {
        let raised_at = Timestamp::from_millisecond(self.raised_at_ms).unwrap_or_default();
        rfc3339(raised_at, Fraction::Seconds, UtcMark::Z)
    }
}

fn text(value: &Value) -> Cow<'_, str> {
    match value {
        Value::Null => Cow::Borrowed(""),
        Value::String(text) => Cow::Borrowed(text),
        Value::Bool(_) | Value::Number(_) | Value::Array(_) | Value::Object(_) => {
            Cow::Owned(value.to_string())
        }
    }
}
