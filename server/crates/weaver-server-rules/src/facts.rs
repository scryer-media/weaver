// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What is known of one job, a slot for each entry of the catalog, and the
// short print by which a change of it is seen.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::ops::{BitAnd, BitOr};

use weaver_rules::job::{Job, JobFact, JobField, Unmeasured};
use weaver_rules::{Family, Input, Name, Observation, Reads, Scalar, ScalarKind};
use weaver_server_rules_store::JobId;

/// Entries in the catalog: the fields, then the facts.
pub const CATALOG: usize = Job::FIELDS.len() + Job::FACTS.len();
const _: () = assert!(CATALOG <= u128::BITS as usize);

type Value = Observation<Scalar, Unmeasured>;

// Each enum lists its part of the catalog in order.
const fn field_slot(field: JobField) -> usize {
    field as usize
}

const fn fact_slot(fact: JobFact) -> usize {
    Job::FIELDS.len() + fact as usize
}

const fn fact_bit(fact: JobFact) -> u128 {
    1 << fact_slot(fact)
}

/// A set of catalog entries, one bit for each in catalog order.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FactMask(u128);

impl FactMask {
    pub const EMPTY: Self = Self(0);
    pub const ALL: Self = Self(u128::MAX >> (u128::BITS as usize - CATALOG));

    /// The entries that count hours, which move while the job is still.
    pub const HOURS: Self = Self(
        (1 << field_slot(JobField::AgeHours))
            | fact_bit(JobFact::ActiveHours)
            | fact_bit(JobFact::SeedingHours)
            | fact_bit(JobFact::ConsecutiveSeedingHours)
            | fact_bit(JobFact::IdleHours)
            | fact_bit(JobFact::CompletedHours)
            | fact_bit(JobFact::LastSeenCompleteHours),
    );

    fn slot(slot: usize) -> Self {
        Self(1 << slot)
    }

    /// What a rule reads.
    pub fn of(reads: &Reads<Job>) -> Self {
        let fields = reads.fields.iter().map(|field| field_slot(*field));
        let facts = reads.facts.iter().map(|fact| fact_slot(*fact));
        fields
            .chain(facts)
            .fold(Self::EMPTY, |mask, slot| mask | Self::slot(slot))
    }

    pub fn has_field(self, field: JobField) -> bool {
        self.has(field_slot(field))
    }

    pub fn has_fact(self, fact: JobFact) -> bool {
        self.has(fact_slot(fact))
    }

    fn has(self, slot: usize) -> bool {
        self.0 & (1 << slot) != 0
    }

    pub fn is_empty(self) -> bool {
        self == Self::EMPTY
    }

    /// The entries whose print differs.
    pub(crate) fn moved(before: &[u32], now: &[u32]) -> Self {
        before
            .iter()
            .zip(now)
            .enumerate()
            .filter(|(_, (before, now))| before != now)
            .fold(Self::EMPTY, |mask, (slot, _)| mask | Self::slot(slot))
    }

    /// What the count of jobs to act on asks of each.
    pub(crate) fn enable_counts() -> Self {
        Self::slot(field_slot(JobField::Private)) | Self::slot(fact_slot(JobFact::SeedingGoalMet))
    }
}

impl BitOr for FactMask {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

impl BitAnd for FactMask {
    type Output = Self;

    fn bitand(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }
}

/// How far a value must move before the job counts as changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Bucket {
    Exact,
    /// To the nearest hundredth.
    Ratio,
    /// To 16 MiB, rounded up, so nothing stays apart from a little.
    Bytes,
    /// To 64 KiB a second, rounded up.
    Speed,
    /// To a minute, rounded up.
    Eta,
}

const BYTES_STEP: u64 = 16 * 1024 * 1024;
const SPEED_STEP: u64 = 64 * 1024;
const ETA_STEP: u64 = 60;

impl Bucket {
    pub(crate) fn of_field(field: JobField) -> Self {
        match field {
            JobField::Kind
            | JobField::Name
            | JobField::Category
            | JobField::Tags
            | JobField::State
            | JobField::Private
            | JobField::SizeBytes
            | JobField::ProgressPercent
            | JobField::AgeHours => Self::Exact,
        }
    }

    pub(crate) fn of_fact(fact: JobFact) -> Self {
        match fact {
            JobFact::Ratio => Self::Ratio,
            JobFact::UploadedBytes
            | JobFact::DownloadedBytes
            | JobFact::RunUploadedBytes
            | JobFact::RunDownloadedBytes
            | JobFact::WastedBytes
            | JobFact::HaveBytes
            | JobFact::WantedBytes
            | JobFact::RemainingBytes
            | JobFact::DiskFreeBytes
            | JobFact::FailedBytes => Self::Bytes,
            JobFact::UploadBps
            | JobFact::DownloadBps
            | JobFact::UploadAvgBps
            | JobFact::DownloadAvgBps => Self::Speed,
            JobFact::EtaSeconds => Self::Eta,
            JobFact::UploadLimit
            | JobFact::DownloadLimit
            | JobFact::Peers
            | JobFact::PeersSeeding
            | JobFact::PeersLeeching
            | JobFact::MaxPeers
            | JobFact::SwarmSeeds
            | JobFact::SwarmLeechers
            | JobFact::ActiveHours
            | JobFact::SeedingHours
            | JobFact::ConsecutiveSeedingHours
            | JobFact::IdleHours
            | JobFact::CompletedHours
            | JobFact::LastSeenCompleteHours
            | JobFact::SeedingGoalMet
            | JobFact::Forced
            | JobFact::CrossSeed
            | JobFact::Source
            | JobFact::Version
            | JobFact::Infohash
            | JobFact::OriginalName
            | JobFact::Comment
            | JobFact::CreatedBy
            | JobFact::TrackerHosts
            | JobFact::TrackerStatuses
            | JobFact::TrackerRule
            | JobFact::QueuePosition
            | JobFact::PausedBy
            | JobFact::StorageDir
            | JobFact::Health
            | JobFact::TotalFiles
            | JobFact::CompletedFiles
            | JobFact::RemainingParFiles
            | JobFact::HasPassword
            | JobFact::TotalArticles
            | JobFact::PostedArticles
            | JobFact::AcceptedArticles
            | JobFact::FailedTries
            | JobFact::Reposts
            | JobFact::Profile
            | JobFact::ErrorCode
            | JobFact::CrossSeedSource
            | JobFact::CrossSeedOrigin
            | JobFact::CrossSeedPartial => Self::Exact,
        }
    }

    /// The bucket of each catalog entry, in order.
    fn all() -> impl Iterator<Item = Self> {
        let fields = JobField::ALL.into_iter().map(Self::of_field);
        fields.chain(JobFact::ALL.into_iter().map(Self::of_fact))
    }

    /// What of a value its print is taken over. A value of a kind the bucket
    /// is not for is taken as it is.
    fn reduce(self, value: &Scalar) -> Reduced<'_> {
        let step = match self {
            Self::Exact => None,
            Self::Ratio => {
                return match value {
                    // Past what an `i64` holds it stays at the end.
                    Scalar::Float(ratio) => Reduced::Int((ratio * 100.0).round() as i64),
                    Scalar::Bool(_)
                    | Scalar::Int(_)
                    | Scalar::Uint(_)
                    | Scalar::Text(_)
                    | Scalar::TextList(_) => Reduced::Whole(value),
                };
            }
            Self::Bytes => Some(BYTES_STEP),
            Self::Speed => Some(SPEED_STEP),
            Self::Eta => Some(ETA_STEP),
        };
        match (step, value) {
            (Some(step), Scalar::Uint(number)) => Reduced::Uint(number.div_ceil(step)),
            (
                Some(_),
                Scalar::Bool(_)
                | Scalar::Int(_)
                | Scalar::Float(_)
                | Scalar::Text(_)
                | Scalar::TextList(_),
            )
            | (None, _) => Reduced::Whole(value),
        }
    }
}

enum Reduced<'v> {
    Int(i64),
    Uint(u64),
    Whole(&'v Scalar),
}

impl Hash for Reduced<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Int(number) => number.hash(state),
            Self::Uint(number) => number.hash(state),
            Self::Whole(value) => match value {
                Scalar::Bool(value) => value.hash(state),
                Scalar::Int(value) => value.hash(state),
                Scalar::Uint(value) => value.hash(state),
                Scalar::Float(value) => value.to_bits().hash(state),
                Scalar::Text(value) => value.hash(state),
                Scalar::TextList(value) => value.hash(state),
            },
        }
    }
}

// Never 0, which stands for an entry nobody asked for.
fn print(bucket: Bucket, value: &Value) -> u32 {
    let mut hasher = DefaultHasher::new();
    match value {
        Observation::Known(value) => (0_u8, bucket.reduce(value)).hash(&mut hasher),
        Observation::Absent => 1_u8.hash(&mut hasher),
        Observation::Unknown(reason) => (2_u8, reason).hash(&mut hasher),
    }
    (hasher.finish() as u32).max(1)
}

/// What is known of one job. Every entry starts out absent.
#[derive(Debug, Clone)]
pub struct JobFacts {
    pub id: JobId,
    // One slot for each catalog entry, in order.
    values: Vec<Value>,
}

impl JobFacts {
    pub fn new(id: JobId) -> Self {
        Self {
            id,
            values: vec![Observation::Absent; CATALOG],
        }
    }

    /// Sets a field. A kind other than the catalog's is a programmer error; a
    /// release build drops the value.
    pub fn field(&mut self, field: JobField, value: Scalar) {
        let kind = Job::FIELDS.get(field as usize).map(|spec| spec.kind);
        self.set(field_slot(field), kind, field, Observation::Known(value));
    }

    /// Sets a fact, under the same rule as [`Self::field`].
    pub fn fact(&mut self, fact: JobFact, value: Observation<Scalar, Unmeasured>) {
        let kind = Job::FACTS.get(fact as usize).map(|spec| spec.kind);
        self.set(fact_slot(fact), kind, fact, value);
    }

    fn set(&mut self, slot: usize, kind: Option<ScalarKind>, entry: impl Name, value: Value) {
        let fits = match &value {
            Observation::Known(value) => kind == Some(value.kind()),
            Observation::Absent | Observation::Unknown(_) => true,
        };
        debug_assert!(fits, "{} is not of that kind in the catalog", entry.name());
        if let (Some(held), true) = (self.values.get_mut(slot), fits) {
            *held = value;
        }
    }

    pub fn to_input(&self) -> Input<Job> {
        let mut input = Input::new();
        let (fields, facts) = self.values.split_at(Job::FIELDS.len());
        for (field, value) in JobField::ALL.into_iter().zip(fields) {
            match value {
                Observation::Known(value) => input.field(field, value.clone()),
                Observation::Absent | Observation::Unknown(_) => {}
            }
        }
        for (fact, value) in JobFact::ALL.into_iter().zip(facts) {
            input.fact(fact, value.clone());
        }
        input
    }

    /// One print for each catalog entry, 0 for those outside `wanted`. Two
    /// prints of an entry are the same while its value stays in one bucket.
    pub fn prints(&self, wanted: FactMask) -> Vec<u32> {
        self.values
            .iter()
            .zip(Bucket::all())
            .enumerate()
            .map(|(slot, (value, bucket))| {
                if wanted.has(slot) {
                    print(bucket, value)
                } else {
                    0
                }
            })
            .collect()
    }

    fn known_bool(&self, slot: usize) -> Option<bool> {
        match self.values.get(slot)? {
            Observation::Known(Scalar::Bool(value)) => Some(*value),
            Observation::Known(
                Scalar::Int(_)
                | Scalar::Uint(_)
                | Scalar::Float(_)
                | Scalar::Text(_)
                | Scalar::TextList(_),
            )
            | Observation::Absent
            | Observation::Unknown(_) => None,
        }
    }

    pub(crate) fn is_private(&self) -> bool {
        self.known_bool(field_slot(JobField::Private)) == Some(true)
    }

    /// Whether the job is known to be short of its seeding goal.
    pub(crate) fn short_of_goal(&self) -> bool {
        self.known_bool(fact_slot(JobFact::SeedingGoalMet)) == Some(false)
    }
}
