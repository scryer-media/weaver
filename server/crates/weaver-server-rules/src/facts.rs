// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What is known of one job, a slot for each entry of the catalog, and the
// short print by which a change of it is seen.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::ops::{BitAnd, BitOr};
use std::sync::LazyLock;

use weaver_rules::job::{Job, Unmeasured};
use weaver_rules::{Family, Field, Input, Observation, Reads, Scalar};
use weaver_server_rules_store::JobId;

/// Entries in the catalog: the fields, then the facts.
pub const CATALOG: usize = Job::FIELDS.len() + Job::FACTS.len();
const _: () = assert!(CATALOG <= u128::BITS as usize);

type Value = Observation<Scalar, Unmeasured>;

fn slot_in(catalog: &[Field], name: &str) -> Option<usize> {
    catalog.iter().position(|field| field.name == name)
}

// `slot_in` for a constant. A name that is no entry does not compile.
const fn const_slot(catalog: &[Field], name: &str) -> usize {
    let name = name.as_bytes();
    let mut slot = 0;
    while slot < catalog.len() {
        let entry = catalog[slot].name.as_bytes();
        let mut at = 0;
        while at < name.len() && at < entry.len() && name[at] == entry[at] {
            at += 1;
        }
        if at == name.len() && at == entry.len() {
            return slot;
        }
        slot += 1;
    }
    panic!("not an entry of the catalog")
}

const fn fact_bit(name: &str) -> u128 {
    1 << (const_slot(Job::FACTS, name) + Job::FIELDS.len())
}

fn field_slot(name: &str) -> Option<usize> {
    slot_in(Job::FIELDS, name)
}

fn fact_slot(name: &str) -> Option<usize> {
    slot_in(Job::FACTS, name).map(|slot| slot + Job::FIELDS.len())
}

pub(crate) fn catalog() -> impl Iterator<Item = &'static Field> {
    Job::FIELDS.iter().chain(Job::FACTS)
}

/// A set of catalog entries, one bit for each in catalog order.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FactMask(u128);

impl FactMask {
    pub const EMPTY: Self = Self(0);
    pub const ALL: Self = Self(u128::MAX >> (u128::BITS as usize - CATALOG));

    /// The entries that count hours, which move while the job is still.
    pub const HOURS: Self = Self(
        (1 << const_slot(Job::FIELDS, "age_hours"))
            | fact_bit("active_hours")
            | fact_bit("seeding_hours")
            | fact_bit("consecutive_seeding_hours")
            | fact_bit("idle_hours")
            | fact_bit("completed_hours")
            | fact_bit("last_seen_complete_hours"),
    );

    fn slot(slot: usize) -> Self {
        Self(1 << slot)
    }

    /// What a rule reads.
    pub fn of(reads: &Reads) -> Self {
        let fields = reads.fields.iter().filter_map(|name| field_slot(name));
        let facts = reads.facts.iter().filter_map(|name| fact_slot(name));
        fields
            .chain(facts)
            .fold(Self::EMPTY, |mask, slot| mask | Self::slot(slot))
    }

    /// Whether the field `name` is in the set.
    pub fn has_field(self, name: &str) -> bool {
        field_slot(name).is_some_and(|slot| self.has(slot))
    }

    /// Whether the fact `name` is in the set.
    pub fn has_fact(self, name: &str) -> bool {
        fact_slot(name).is_some_and(|slot| self.has(slot))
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
        [field_slot(PRIVATE), fact_slot(GOAL_MET)]
            .into_iter()
            .flatten()
            .fold(Self::EMPTY, |mask, slot| mask | Self::slot(slot))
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

const PRIVATE: &str = "private";
const GOAL_MET: &str = "seeding_goal_met";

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

pub(crate) const BUCKETS: [(&str, Bucket); CATALOG] = [
    ("kind", Bucket::Exact),
    ("name", Bucket::Exact),
    ("category", Bucket::Exact),
    ("tags", Bucket::Exact),
    ("state", Bucket::Exact),
    ("private", Bucket::Exact),
    ("size_bytes", Bucket::Exact),
    ("progress_percent", Bucket::Exact),
    ("age_hours", Bucket::Exact),
    ("ratio", Bucket::Ratio),
    ("uploaded_bytes", Bucket::Bytes),
    ("downloaded_bytes", Bucket::Bytes),
    ("run_uploaded_bytes", Bucket::Bytes),
    ("run_downloaded_bytes", Bucket::Bytes),
    ("wasted_bytes", Bucket::Bytes),
    ("have_bytes", Bucket::Bytes),
    ("wanted_bytes", Bucket::Bytes),
    ("remaining_bytes", Bucket::Bytes),
    ("upload_bps", Bucket::Speed),
    ("download_bps", Bucket::Speed),
    ("upload_avg_bps", Bucket::Speed),
    ("download_avg_bps", Bucket::Speed),
    ("eta_seconds", Bucket::Eta),
    ("upload_limit", Bucket::Exact),
    ("download_limit", Bucket::Exact),
    ("peers", Bucket::Exact),
    ("peers_seeding", Bucket::Exact),
    ("peers_leeching", Bucket::Exact),
    ("max_peers", Bucket::Exact),
    ("swarm_seeds", Bucket::Exact),
    ("swarm_leechers", Bucket::Exact),
    ("active_hours", Bucket::Exact),
    ("seeding_hours", Bucket::Exact),
    ("consecutive_seeding_hours", Bucket::Exact),
    ("idle_hours", Bucket::Exact),
    ("completed_hours", Bucket::Exact),
    ("last_seen_complete_hours", Bucket::Exact),
    ("seeding_goal_met", Bucket::Exact),
    ("forced", Bucket::Exact),
    ("cross_seed", Bucket::Exact),
    ("source", Bucket::Exact),
    ("version", Bucket::Exact),
    ("infohash", Bucket::Exact),
    ("original_name", Bucket::Exact),
    ("comment", Bucket::Exact),
    ("created_by", Bucket::Exact),
    ("tracker_hosts", Bucket::Exact),
    ("tracker_statuses", Bucket::Exact),
    ("tracker_rule", Bucket::Exact),
    ("queue_position", Bucket::Exact),
    ("paused_by", Bucket::Exact),
    ("storage_dir", Bucket::Exact),
    ("disk_free_bytes", Bucket::Bytes),
    ("health", Bucket::Exact),
    ("failed_bytes", Bucket::Bytes),
    ("total_files", Bucket::Exact),
    ("completed_files", Bucket::Exact),
    ("remaining_par_files", Bucket::Exact),
    ("has_password", Bucket::Exact),
    ("total_articles", Bucket::Exact),
    ("posted_articles", Bucket::Exact),
    ("accepted_articles", Bucket::Exact),
    ("failed_tries", Bucket::Exact),
    ("reposts", Bucket::Exact),
    ("profile", Bucket::Exact),
    ("error_code", Bucket::Exact),
];

// The buckets in catalog order. An entry with no row would be exact; a test
// holds that each has one.
static BY_SLOT: LazyLock<Vec<Bucket>> = LazyLock::new(|| {
    catalog()
        .map(|field| {
            BUCKETS
                .iter()
                .find(|(name, _)| *name == field.name)
                .map_or(Bucket::Exact, |(_, bucket)| *bucket)
        })
        .collect()
});

impl Bucket {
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

    /// Sets the field `name`. A name or kind outside the catalog is a
    /// programmer error; a release build drops the value.
    pub fn field(&mut self, name: &str, value: Scalar) {
        self.set(field_slot(name), name, Observation::Known(value));
    }

    /// Sets the fact `name`, under the same rule as [`Self::field`].
    pub fn fact(&mut self, name: &str, value: Observation<Scalar, Unmeasured>) {
        self.set(fact_slot(name), name, value);
    }

    fn set(&mut self, slot: Option<usize>, name: &str, value: Value) {
        let kind = slot
            .and_then(|slot| catalog().nth(slot))
            .map(|field| field.kind);
        let fits = match &value {
            Observation::Known(value) => kind == Some(value.kind()),
            Observation::Absent | Observation::Unknown(_) => kind.is_some(),
        };
        debug_assert!(fits, "{name} is not an entry of the catalog in that kind");
        if let (Some(slot), true) = (slot, fits) {
            self.values[slot] = value;
        }
    }

    pub fn to_input(&self) -> Input<Job> {
        let mut input = Input::new();
        let (fields, facts) = self.values.split_at(Job::FIELDS.len());
        for (field, value) in Job::FIELDS.iter().zip(fields) {
            match value {
                Observation::Known(value) => input.field(field.name, value.clone()),
                Observation::Absent | Observation::Unknown(_) => {}
            }
        }
        for (fact, value) in Job::FACTS.iter().zip(facts) {
            input.fact(fact.name, value.clone());
        }
        input
    }

    /// One print for each catalog entry, 0 for those outside `wanted`. Two
    /// prints of an entry are the same while its value stays in one bucket.
    pub fn prints(&self, wanted: FactMask) -> Vec<u32> {
        self.values
            .iter()
            .zip(BY_SLOT.iter())
            .enumerate()
            .map(|(slot, (value, bucket))| {
                if wanted.has(slot) {
                    print(*bucket, value)
                } else {
                    0
                }
            })
            .collect()
    }

    fn known_bool(&self, slot: Option<usize>) -> Option<bool> {
        match self.values.get(slot?)? {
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
        self.known_bool(field_slot(PRIVATE)) == Some(true)
    }

    /// Whether the job is known to be short of its seeding goal.
    pub(crate) fn short_of_goal(&self) -> bool {
        self.known_bool(fact_slot(GOAL_MET)) == Some(false)
    }
}
