// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tracing::info;

use crate::operations::StorageCapacity;
use crate::store::Location;
use weaver_server_base::operations::metrics::ExtractionRejectionClass;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;
const TIB: u64 = 1024 * GIB;
const MIN_MEMORY_LIMIT: u64 = 64 * MIB;
const MAX_MEMORY_LIMIT: u64 = 64 * GIB;
const MAX_MEMORY_ENV: &str = "WEAVER_EXTRACTION_MAX_MEMORY_BYTES";
// The records a job's archives may hold, the most the 7z reader parses from
// one end header: a header the reader takes whole is never refused for its
// count. The memory limit bounds what many records cost.
const DEFAULT_MAX_ENTRIES: u64 = 1_000_000;

#[derive(Debug, Clone)]
pub struct ExtractionLimits {
    pub max_job_bytes: u64,
    pub max_member_bytes: u64,
    pub max_entries: u64,
    pub max_ratio: u64,
    // The output a job may always write, however little its archives
    // declared: the ratio limit never falls under it.
    pub ratio_floor_bytes: u64,
    pub max_seconds: u64,
    pub min_free_bytes: u64,
    pub max_memory_bytes: u64,
}

// Why an extraction limit set in the environment was not taken.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LimitFault {
    #[error("invalid {name} value '{raw}': {source}")]
    NotANumber {
        name: &'static str,
        raw: String,
        source: std::num::ParseIntError,
    },
    #[error("invalid {name} value '{raw}': must be greater than zero")]
    Zero { name: &'static str, raw: String },
    #[error("failed to read {name}: {source}")]
    Unreadable {
        name: &'static str,
        source: std::env::VarError,
    },
}

// The most archives may write for what they measure: the ratio over it,
// never under the ratio floor, unless the byte cap is tighter.
#[derive(Debug, Clone, Copy)]
pub struct OutputRule {
    max_bytes: u64,
    max_ratio: u64,
    ratio_floor_bytes: u64,
}

// Which limit sets the most a job may write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputBound {
    Ratio,
    JobBytes,
}

impl OutputRule {
    // As the environment sets it, which a job's limits are resolved with.
    pub fn from_env() -> Result<Self, LimitFault> {
        Ok(Self {
            max_bytes: parse_positive_u64("WEAVER_EXTRACTION_MAX_JOB_BYTES", 2 * TIB)?,
            max_ratio: parse_positive_u64("WEAVER_EXTRACTION_MAX_RATIO", 100)?,
            ratio_floor_bytes: parse_positive_u64("WEAVER_EXTRACTION_RATIO_FLOOR_BYTES", GIB)?,
        })
    }

    // The limit for archives of `archive_bytes`, and which of the two it is.
    pub fn limit(&self, archive_bytes: u64) -> (u64, OutputBound) {
        let ratio_limit_bytes = archive_bytes
            .saturating_mul(self.max_ratio)
            .max(self.ratio_floor_bytes);
        if ratio_limit_bytes <= self.max_bytes {
            (ratio_limit_bytes, OutputBound::Ratio)
        } else {
            (self.max_bytes, OutputBound::JobBytes)
        }
    }
}

impl ExtractionLimits {
    // No limit at all: a writer standing alone, outside a job.
    pub fn unbounded() -> Self {
        Self {
            max_job_bytes: u64::MAX,
            max_member_bytes: u64::MAX,
            max_entries: u64::MAX,
            max_ratio: u64::MAX,
            ratio_floor_bytes: u64::MAX,
            max_seconds: u64::MAX,
            min_free_bytes: 0,
            max_memory_bytes: u64::MAX,
        }
    }

    // The same limits with the memory ceiling the chosen hardware profile
    // decides. An explicit `WEAVER_EXTRACTION_MAX_MEMORY_BYTES` still wins,
    // and says so once, so an operator who pinned the ceiling is not left
    // wondering why the profile did nothing.
    pub fn from_env_with_profile_ceiling(
        complete_dir: &Location,
        ceiling_bytes: u64,
    ) -> Result<Self, LimitFault> {
        if std::env::var(MAX_MEMORY_ENV).is_ok() {
            info!(
                variable = MAX_MEMORY_ENV,
                "extraction memory ceiling is pinned by the environment; the hardware profile's ceiling is not used"
            );
        }
        Self::resolve(complete_dir, Some(ceiling_bytes))
    }

    // These limits under another hardware profile's memory ceiling. Nothing
    // else here depends on the profile, and a ceiling pinned by the
    // environment stays pinned.
    pub fn with_profile_ceiling(&self, ceiling_bytes: u64) -> Self {
        self.with_memory_ceiling(ceiling_bytes, std::env::var_os(MAX_MEMORY_ENV).is_some())
    }

    // [`Self::with_profile_ceiling`] with the environment's answer given:
    // the ceiling clamped as at startup, or left alone when it is pinned.
    fn with_memory_ceiling(&self, ceiling_bytes: u64, pinned: bool) -> Self {
        let mut limits = self.clone();
        if !pinned {
            limits.max_memory_bytes = ceiling_bytes.clamp(MIN_MEMORY_LIMIT, MAX_MEMORY_LIMIT);
        }
        limits
    }

    fn resolve(
        complete_dir: &Location,
        profile_ceiling_bytes: Option<u64>,
    ) -> Result<Self, LimitFault> {
        // The completed-download directory may not exist yet at startup; its
        // nearest existing ancestor answers for the filesystem the reserve is
        // derived from.
        let total_filesystem_bytes = StorageCapacity::read_nearest_now(complete_dir)
            .ok()
            .map(|space| space.total_bytes);
        let default_min_free = default_disk_reserve_bytes(total_filesystem_bytes);
        // Without a profile — the fallback path, which builds its own limits
        // without the runtime's — half the machine's memory stands in.
        let default_memory = profile_ceiling_bytes
            .unwrap_or_else(|| {
                crate::runtime::system_probe::detect_total_memory_bytes()
                    .unwrap_or(2 * MAX_MEMORY_LIMIT)
                    / 2
            })
            .clamp(MIN_MEMORY_LIMIT, MAX_MEMORY_LIMIT);

        let output = OutputRule::from_env()?;
        Ok(Self {
            max_job_bytes: output.max_bytes,
            max_member_bytes: parse_positive_u64("WEAVER_EXTRACTION_MAX_MEMBER_BYTES", TIB)?,
            max_entries: parse_positive_u64("WEAVER_EXTRACTION_MAX_ENTRIES", DEFAULT_MAX_ENTRIES)?,
            max_ratio: output.max_ratio,
            ratio_floor_bytes: output.ratio_floor_bytes,
            max_seconds: parse_positive_u64("WEAVER_EXTRACTION_MAX_SECONDS", 43_200)?,
            min_free_bytes: parse_positive_u64(
                "WEAVER_EXTRACTION_MIN_FREE_BYTES",
                default_min_free,
            )?,
            max_memory_bytes: parse_positive_u64(MAX_MEMORY_ENV, default_memory)?,
        })
    }

    // The most a job may write whose archives declared
    // `declared_archive_bytes`, and the limit that sets it: the ratio over
    // what was declared, never under the ratio floor, unless the job byte cap is
    // tighter. A breach names whichever of the two it is.
    pub fn job_output_limit(&self, declared_archive_bytes: u64) -> (u64, OutputBound) {
        OutputRule {
            max_bytes: self.max_job_bytes,
            max_ratio: self.max_ratio,
            ratio_floor_bytes: self.ratio_floor_bytes,
        }
        .limit(declared_archive_bytes)
    }
}

// The free space a filesystem of `total_filesystem_bytes` should keep: a
// twentieth of it, between 512 MiB and 5 GiB, and 512 MiB when the size is
// unknown. The extractor's default output reserve, and the same rule the
// direct-store holds scratch keeps for the working directory.
pub fn default_disk_reserve_bytes(total_filesystem_bytes: Option<u64>) -> u64 {
    total_filesystem_bytes
        .map(|total| (total / 20).clamp(512 * MIB, 5 * GIB))
        .unwrap_or(512 * MIB)
}

fn parse_positive_u64(name: &'static str, default: u64) -> Result<u64, LimitFault> {
    match std::env::var(name) {
        Ok(raw) => match raw.parse::<u64>() {
            Ok(0) => Err(LimitFault::Zero { name, raw }),
            Ok(value) => Ok(value),
            Err(source) => Err(LimitFault::NotANumber { name, raw, source }),
        },
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(source) => Err(LimitFault::Unreadable { name, source }),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExtractionRejectionReason {
    MemberBytes,
    JobBytes,
    Ratio,
    Entries,
    Deadline,
    Memory,
    ContentPolicy,
}

impl ExtractionRejectionReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MemberBytes => "member_bytes",
            Self::JobBytes => "job_bytes",
            Self::Ratio => "ratio",
            Self::Entries => "entries",
            Self::Deadline => "deadline",
            Self::Memory => "memory",
            Self::ContentPolicy => "content_policy",
        }
    }

    // The class the rejection counter counts it under.
    pub const fn counted_as(self) -> ExtractionRejectionClass {
        match self {
            Self::MemberBytes => ExtractionRejectionClass::MemberBytes,
            Self::JobBytes => ExtractionRejectionClass::JobBytes,
            Self::Ratio => ExtractionRejectionClass::Ratio,
            Self::Entries => ExtractionRejectionClass::Entries,
            Self::Deadline => ExtractionRejectionClass::Deadline,
            Self::Memory => ExtractionRejectionClass::Memory,
            Self::ContentPolicy => ExtractionRejectionClass::ContentPolicy,
        }
    }
}

// A refusal by the job's extraction budget: which limit or policy, and what
// it refused. Carried typed by `ExtractionError` so a consumer never has to
// recognise it from its rendering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtractionFailure {
    // One member would reach `reach` bytes.
    Member {
        reach: u64,
        limit: u64,
    },
    // The job's archives would reach `written` bytes.
    Output {
        bound: OutputBound,
        written: u64,
        limit: u64,
    },
    Entries {
        entries: u64,
        limit: u64,
    },
    Deadline {
        seconds: u64,
    },
    // What the job's members keep in memory.
    Resident {
        bytes: u64,
        limit: u64,
    },
    // A name whose extension the unwanted extension policy lists.
    UnwantedExtension {
        name: String,
    },
}

impl ExtractionFailure {
    pub const fn reason(&self) -> ExtractionRejectionReason {
        match self {
            Self::Member { .. } => ExtractionRejectionReason::MemberBytes,
            Self::Output {
                bound: OutputBound::JobBytes,
                ..
            } => ExtractionRejectionReason::JobBytes,
            Self::Output {
                bound: OutputBound::Ratio,
                ..
            } => ExtractionRejectionReason::Ratio,
            Self::Entries { .. } => ExtractionRejectionReason::Entries,
            Self::Deadline { .. } => ExtractionRejectionReason::Deadline,
            Self::Resident { .. } => ExtractionRejectionReason::Memory,
            Self::UnwantedExtension { .. } => ExtractionRejectionReason::ContentPolicy,
        }
    }

    // What was refused, as the log and a failed job's reason word it.
    pub fn detail(&self) -> String {
        match self {
            Self::Member { reach, limit } => {
                format!("member output would reach {reach} bytes, limit is {limit}")
            }
            Self::Output { written, limit, .. } => format!(
                "archive output would reach {written} bytes, effective job limit is {limit}"
            ),
            Self::Entries { entries, limit } => {
                format!("archive contains {entries} entries, limit is {limit}")
            }
            Self::Deadline { seconds } => {
                format!("extraction exceeded the {seconds} second deadline")
            }
            Self::Resident { bytes, limit } => {
                format!("members hold {bytes} bytes resident, limit is {limit}")
            }
            Self::UnwantedExtension { name } => unwanted_extension_reason(name),
        }
    }

    // The reason a job keeps when it fails on this refusal. A content-policy
    // refusal is kept as its own sentence, without the marker, because the
    // consumer app and the Jobs screen show it as it stands. Every other
    // refusal keeps the whole rendering.
    pub fn job_failure_reason(&self) -> String {
        match self {
            Self::UnwantedExtension { .. } => self.detail(),
            Self::Member { .. }
            | Self::Output { .. }
            | Self::Entries { .. }
            | Self::Deadline { .. }
            | Self::Resident { .. } => self.to_string(),
        }
    }
}

// The reason a job fails with when the unwanted extension policy refuses
// `relative_path`: the file's extension and the file that carried it, as
// the consumer app and the Jobs screen show it.
pub fn unwanted_extension_reason(relative_path: &str) -> String {
    let relative_path = relative_path.replace('\\', "/");
    let extension = relative_path
        .rsplit('/')
        .next()
        .and_then(|name| name.rsplit_once('.'))
        .map_or_default(|(_, extension)| extension.to_ascii_lowercase());
    format!("unwanted extension '.{extension}' in '{relative_path}'")
}

impl std::error::Error for ExtractionFailure {}

impl From<ExtractionFailure> for String {
    fn from(failure: ExtractionFailure) -> Self {
        failure.to_string()
    }
}

impl std::fmt::Display for ExtractionFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "WEAVER_EXTRACTION_REJECTED[{}]: {}",
            self.reason().as_str(),
            self.detail()
        )
    }
}

// The process-wide ledger of the memory that jobs' article lists and
// repeated-article indexes hold. Those are recorded as charges and nothing
// admits a job against the ledger (see
// [`ProcessMemoryBudget::charge_retained`]). The repeated-article cache is
// the only thing that refuses: a cache reservation that would pass the limit
// fails outright and the cache does without it.
#[derive(Debug)]
pub struct ProcessMemoryBudget {
    limit: u64,
    reserved: Arc<AtomicU64>,
    // The limit a lowered one replaced, while the charges recorded under it
    // still exceed the new one; zero otherwise. Without this a lowered limit
    // would refuse every repeated-article cache reservation until the work
    // charged under the wider limit had finished.
    lowered_from: Arc<AtomicU64>,
    admission: Arc<Mutex<()>>,
}

impl ProcessMemoryBudget {
    pub fn new(limit: u64) -> Self {
        Self {
            limit,
            reserved: Arc::new(AtomicU64::new(0)),
            lowered_from: Arc::new(AtomicU64::new(0)),
            admission: Arc::new(Mutex::new(())),
        }
    }

    // The same ledger under another limit, for the reservations made from
    // now on.
    //
    // Charges and reservations are shared with the budget this one
    // replaces. A view already handed to running work keeps the limit it was
    // given.
    pub fn with_limit(&self, limit: u64) -> Self {
        let _guard = self
            .admission
            .lock()
            .expect("process memory state poisoned");
        if limit < self.limit {
            self.lowered_from.fetch_max(self.limit, Ordering::AcqRel);
        }
        Self {
            limit,
            reserved: Arc::clone(&self.reserved),
            lowered_from: Arc::clone(&self.lowered_from),
            admission: Arc::clone(&self.admission),
        }
    }

    // The limit a reservation is judged against: this budget's own, or the
    // wider one it replaced for as long as the charges recorded under that one
    // are still above this one. Called with `admission` held.
    fn admission_limit(&self) -> u64 {
        let lowered_from = self.lowered_from.load(Ordering::Acquire);
        if lowered_from <= self.limit {
            return self.limit;
        }
        if self.reserved.load(Ordering::Acquire) <= self.limit {
            self.lowered_from.store(0, Ordering::Release);
            return self.limit;
        }
        lowered_from
    }

    // Reserve `bytes` until the returned permit drops, or fail at once when
    // they do not fit.
    pub fn try_reserve_retained(
        self: &Arc<Self>,
        bytes: u64,
    ) -> Result<ProcessMemoryPermit, MemoryLimitReached> {
        let _guard = self
            .admission
            .lock()
            .expect("process memory state poisoned");
        let limit = self.admission_limit();
        self.reserved
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                let requested = current.saturating_add(bytes);
                (requested <= limit).then_some(requested)
            })
            .map_err(|current| MemoryLimitReached {
                requested: current.saturating_add(bytes),
                limit,
            })?;
        Ok(ProcessMemoryPermit {
            budget: Arc::clone(self),
            bytes,
        })
    }

    // Record `bytes` the process already holds, or is about to hold, until
    // the returned permit drops. Never refuses: the charge is recorded as it
    // is, even past the limit, and only counts against the reservations the
    // repeated-article cache asks for afterwards.
    pub fn charge_retained(self: &Arc<Self>, bytes: u64) -> ProcessMemoryPermit {
        let _guard = self
            .admission
            .lock()
            .expect("process memory state poisoned");
        self.reserved.fetch_add(bytes, Ordering::AcqRel);
        ProcessMemoryPermit {
            budget: Arc::clone(self),
            bytes,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn reserved_bytes(&self) -> u64 {
        self.reserved.load(Ordering::Acquire)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn limit(&self) -> u64 {
        self.limit
    }
}

// A reservation the process's memory limit has no room for: what it would
// bring the total to, and the limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "WEAVER_RESOURCE_LIMIT[memory]: reservation would reach {requested} bytes; process limit is {limit}"
)]
pub struct MemoryLimitReached {
    pub requested: u64,
    pub limit: u64,
}

#[derive(Debug)]
pub struct ProcessMemoryPermit {
    budget: Arc<ProcessMemoryBudget>,
    bytes: u64,
}

impl Drop for ProcessMemoryPermit {
    fn drop(&mut self) {
        let _guard = self
            .budget
            .admission
            .lock()
            .expect("process memory state poisoned");
        self.budget.reserved.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> ExtractionLimits {
        ExtractionLimits {
            max_job_bytes: 32,
            max_member_bytes: 24,
            max_entries: 8,
            max_ratio: 1,
            ratio_floor_bytes: 1 << 30,
            max_seconds: 60,
            min_free_bytes: 1,
            max_memory_bytes: 64 * MIB,
        }
    }

    // The default reserve is a twentieth of the filesystem, never under
    // 512 MiB and never over 5 GiB, and 512 MiB when the size is unknown.
    #[test]
    fn a_refusal_words_what_it_refused() {
        let (reach, limit) = (20, 10);
        let output = |bound| ExtractionFailure::Output {
            bound,
            written: reach,
            limit,
        };
        for (failure, reason, rendered) in [
            (
                ExtractionFailure::Member { reach, limit },
                ExtractionRejectionReason::MemberBytes,
                "WEAVER_EXTRACTION_REJECTED[member_bytes]: member output would reach 20 bytes, limit is 10",
            ),
            (
                output(OutputBound::JobBytes),
                ExtractionRejectionReason::JobBytes,
                "WEAVER_EXTRACTION_REJECTED[job_bytes]: archive output would reach 20 bytes, effective job limit is 10",
            ),
            (
                output(OutputBound::Ratio),
                ExtractionRejectionReason::Ratio,
                "WEAVER_EXTRACTION_REJECTED[ratio]: archive output would reach 20 bytes, effective job limit is 10",
            ),
            (
                ExtractionFailure::Entries { entries: 20, limit },
                ExtractionRejectionReason::Entries,
                "WEAVER_EXTRACTION_REJECTED[entries]: archive contains 20 entries, limit is 10",
            ),
            (
                ExtractionFailure::Deadline { seconds: 30 },
                ExtractionRejectionReason::Deadline,
                "WEAVER_EXTRACTION_REJECTED[deadline]: extraction exceeded the 30 second deadline",
            ),
            (
                ExtractionFailure::Resident { bytes: 20, limit },
                ExtractionRejectionReason::Memory,
                "WEAVER_EXTRACTION_REJECTED[memory]: members hold 20 bytes resident, limit is 10",
            ),
        ] {
            assert_eq!(failure.reason(), reason);
            assert_eq!(failure.to_string(), rendered);
            assert_eq!(failure.job_failure_reason(), rendered);
        }
        let unwanted = ExtractionFailure::UnwantedExtension {
            name: "extras\\Payload.EXE".to_owned(),
        };
        assert_eq!(unwanted.reason(), ExtractionRejectionReason::ContentPolicy);
        assert_eq!(
            unwanted.to_string(),
            "WEAVER_EXTRACTION_REJECTED[content_policy]: unwanted extension '.exe' in 'extras/Payload.EXE'"
        );
        // A job keeps this one as its own sentence, without the marker.
        assert_eq!(
            unwanted.job_failure_reason(),
            "unwanted extension '.exe' in 'extras/Payload.EXE'"
        );
    }

    #[test]
    fn the_default_disk_reserve_is_a_twentieth_between_512_mib_and_5_gib() {
        assert_eq!(default_disk_reserve_bytes(None), 512 * MIB);
        assert_eq!(default_disk_reserve_bytes(Some(0)), 512 * MIB);
        assert_eq!(
            default_disk_reserve_bytes(Some(20 * 512 * MIB - 1)),
            512 * MIB
        );
        assert_eq!(default_disk_reserve_bytes(Some(20 * 512 * MIB)), 512 * MIB);
        assert_eq!(default_disk_reserve_bytes(Some(20 * GIB)), GIB);
        assert_eq!(default_disk_reserve_bytes(Some(100 * GIB)), 5 * GIB);
        assert_eq!(default_disk_reserve_bytes(Some(100 * GIB + 20)), 5 * GIB);
        assert_eq!(default_disk_reserve_bytes(Some(4 * TIB)), 5 * GIB);
        assert_eq!(default_disk_reserve_bytes(Some(u64::MAX)), 5 * GIB);
    }

    // The default entry cap is the 7z reader's own: every end header it
    // parses is under the cap.
    #[test]
    fn the_default_entry_cap_is_the_7z_readers_own() {
        assert_eq!(DEFAULT_MAX_ENTRIES, 1_000_000);
        assert_eq!(
            DEFAULT_MAX_ENTRIES,
            sevenz_turbo::ArchiveLimits::default().max_entries
        );
    }

    #[test]
    fn a_budget_view_taken_before_the_limit_changes_keeps_its_limit() {
        let wide = Arc::new(ProcessMemoryBudget::new(1024));
        let narrow = Arc::new(wide.with_limit(512));

        assert_eq!(wide.limit(), 1024);
        assert_eq!(narrow.limit(), 512);
        assert!(narrow.try_reserve_retained(900).is_err());
        let held = wide
            .try_reserve_retained(900)
            .expect("the earlier view keeps its limit");
        assert_eq!(narrow.reserved_bytes(), 900, "the views share one pool");
        drop(held);
        assert_eq!(wide.reserved_bytes(), 0);
    }

    #[test]
    fn a_lowered_limit_admits_retained_state_up_to_the_old_one_until_reservations_drain() {
        let wide = Arc::new(ProcessMemoryBudget::new(1024));
        let held = wide.try_reserve_retained(700).unwrap();
        let narrow = Arc::new(wide.with_limit(512));

        // Reservations made under the wider limit are still above the new
        // one: a submission is judged against the old limit, not refused.
        let submitted = narrow.try_reserve_retained(200).unwrap();
        assert_eq!(narrow.reserved_bytes(), 900);
        assert!(
            narrow.try_reserve_retained(200).is_err(),
            "the old limit still bounds the pool"
        );

        // Once the pool is back within the new limit, the new limit applies.
        drop(held);
        assert_eq!(narrow.reserved_bytes(), 200);
        let error = narrow
            .try_reserve_retained(400)
            .expect_err("the new limit applies once reservations fit it");
        assert_eq!(
            error,
            MemoryLimitReached {
                requested: 600,
                limit: 512
            }
        );
        assert_eq!(
            error.to_string(),
            "WEAVER_RESOURCE_LIMIT[memory]: reservation would reach 600 bytes; process limit is 512"
        );
        let fits = narrow.try_reserve_retained(312).unwrap();
        assert_eq!(narrow.reserved_bytes(), 512);
        drop(fits);
        drop(submitted);
        assert_eq!(narrow.reserved_bytes(), 0);
    }

    #[test]
    fn a_raised_limit_admits_more_at_once() {
        let narrow = Arc::new(ProcessMemoryBudget::new(512));
        let held = narrow.try_reserve_retained(500).unwrap();
        assert!(narrow.try_reserve_retained(100).is_err());

        let wide = Arc::new(narrow.with_limit(1024));
        assert_eq!(wide.limit(), 1024);
        let more = wide.try_reserve_retained(500).unwrap();
        assert_eq!(wide.reserved_bytes(), 1000);
        drop(more);
        drop(held);
        assert_eq!(narrow.reserved_bytes(), 0);
    }

    #[test]
    fn a_profile_ceiling_is_clamped_unless_the_environment_pins_it() {
        let base = ExtractionLimits {
            max_memory_bytes: 3 * GIB,
            ..limits()
        };
        assert_eq!(
            base.with_memory_ceiling(2 * GIB, false).max_memory_bytes,
            2 * GIB
        );
        assert_eq!(
            base.with_memory_ceiling(MIB, false).max_memory_bytes,
            MIN_MEMORY_LIMIT
        );
        assert_eq!(
            base.with_memory_ceiling(512 * GIB, false).max_memory_bytes,
            MAX_MEMORY_LIMIT
        );
        assert_eq!(
            base.with_memory_ceiling(2 * GIB, true).max_memory_bytes,
            3 * GIB
        );

        // Only the memory ceiling depends on the profile.
        let other = base.with_memory_ceiling(2 * GIB, false);
        assert_eq!(other.max_job_bytes, base.max_job_bytes);
        assert_eq!(other.max_member_bytes, base.max_member_bytes);
        assert_eq!(other.max_entries, base.max_entries);
        assert_eq!(other.min_free_bytes, base.min_free_bytes);
    }
}
