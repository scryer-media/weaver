// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Three named profiles that decide every hardware-derived limit at once.
//
// An operator picks a name, not a set of knobs: the profile answers how much
// memory a 7z decoder may hold, how much of the machine's RAM extraction may
// reserve, and how many decode and post-processing threads run. A profile that
// the machine cannot honour is never offered, so the pick is always one the
// hardware can keep.

use serde::{Deserialize, Serialize};

use crate::runtime::memory_plan::{Asked, MemoryPlan, VOLUME_BUFFER_MEMORY_DIVISOR};
use crate::runtime::system_profile::SystemProfile;

const KIB: usize = 1024;
const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

/// Shared by the whole embedded router, including both address families.
/// The caller resolves any explicit settings over these automatic limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct I2pAllowance {
    /// The automatic choice's ceiling in force: the profile's ask, held to
    /// what the memory plan fitted. The limits below are sized from it.
    pub memory_mib: u32,
    /// What the profile asks for the router, before the plan fits it.
    pub profile_mib: u32,
    /// The ceiling the memory plan fitted when it held the router below
    /// the ask it was fitted for; `None` when it gave the whole ask.
    pub held_mib: Option<u32>,
    pub workers: u8,
    pub links: u16,
    pub udp_links: u16,
    pub addresses: u8,
}

impl I2pAllowance {
    const MIN_MIB: u32 = 64;
    // The router runs at most this many workers, whatever the cores and
    // the ceiling; links, UDP links and addresses follow the workers.
    const MAX_WORKERS: usize = 4;
    // Beneath the profile's cap, the router asks memory / this.
    const MEMORY_DIVISOR: u64 = 32;

    fn automatic(memory: u64, cores: usize, cap_mib: u32, android: bool) -> Self {
        // The minimum is the router's tested startup budget. Android stays
        // there even when the host reports a large amount of physical RAM.
        let memory_mib = if android {
            Self::MIN_MIB
        } else {
            (memory / MIB / Self::MEMORY_DIVISOR)
                .clamp(u64::from(Self::MIN_MIB), u64::from(cap_mib)) as u32
        };
        // Leave cores for other work. Bound verification and socket demand
        // together, retaining one worker even under a fractional quota.
        Self::sized(memory_mib, (cores / 2).max(1))
    }

    fn sized(memory_mib: u32, worker_cap: usize) -> Self {
        let workers = worker_cap
            .min(Self::MAX_WORKERS)
            .min((memory_mib / Self::MIN_MIB).max(1) as usize) as u8;
        Self {
            memory_mib,
            profile_mib: memory_mib,
            held_mib: None,
            workers,
            links: u16::from(workers) * 32,
            udp_links: u16::from(workers) * 64,
            addresses: workers.saturating_mul(4),
        }
    }

    /// Apply the saved memory choice without raising any other profile limit.
    pub fn with_memory(self, memory_mib: u32) -> Self {
        let mut limits = Self::sized(memory_mib, usize::from(self.workers));
        limits.profile_mib = self.profile_mib;
        limits.held_mib = self.held_mib;
        limits.links = limits.links.min(self.links);
        limits.udp_links = limits.udp_links.min(self.udp_links);
        limits.addresses = limits.addresses.min(self.addresses);
        limits
    }

    /// The ceiling in force for a router asking `asked_mib`: the ask, held
    /// to what the memory plan fitted. A manual ask the plan has not fitted
    /// yet stands whole until the refit it causes arrives.
    pub fn ceiling_mib(self, asked_mib: u32) -> u32 {
        self.held_mib.map_or(asked_mib, |held| asked_mib.min(held))
    }
}

/// Every memory figure that is Android's own. A phone or a TV box shares its
/// memory with the system and the app in front, so Weaver plans a sixth of
/// it there where other platforms plan half. The plan and the limits it
/// counts both read this row. Android's I2P ceiling is in
/// [`I2pAllowance::automatic`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AndroidMemory {
    /// The most the planned limits may claim together.
    pub limit_bytes: u64,
    /// What each of these may hold: the decode backlog, the write backlog,
    /// every volume's buffers together, and the resident holds.
    pub share_bytes: u64,
    /// Extractions, and so repairs, that may run at once.
    pub extraction_slots: usize,
}

impl AndroidMemory {
    /// The most the NNTP read buffers of every connection hold together.
    pub const NNTP_READ_MAX_BYTES: u64 = 16 * MIB;
    /// The unit the WebRTC budgets are multiples of.
    pub const WEBRTC_UNIT_BYTES: u64 = MIB;
    /// What extraction may reserve in the repeated-article ledger.
    pub const EXTRACTION_LEDGER_BYTES: u64 = 64 * MIB;
    /// The SQLite file pool's connections.
    pub const SQLITE_CONNECTIONS: u32 = 8;

    const LIMIT_DIVISOR: u64 = 6;
    const LIMIT_MAX_BYTES: u64 = GIB;
    const SHARE_DIVISOR: u64 = 64;
    const SHARE_AVAILABLE_DIVISOR: u64 = 8;
    const SHARE_MIN_BYTES: u64 = 24 * MIB;
    const SHARE_MAX_BYTES: u64 = 128 * MIB;
    // Installed memory from which two extractions may run at once. A device
    // sold as 4 GB reports a little less, so the line sits below it.
    const TWO_SLOTS_FROM_BYTES: u64 = 7 * GIB / 2;

    /// This machine's figures, `None` off Android.
    pub fn of(probe: &SystemProfile) -> Option<Self> {
        Self::on(probe, cfg!(target_os = "android"))
    }

    /// [`Self::of`] with the platform given, so any host can check it.
    pub fn on(probe: &SystemProfile, android: bool) -> Option<Self> {
        if !android {
            return None;
        }
        let memory = HardwareProfile::effective_memory_bytes(probe);
        Some(Self {
            limit_bytes: (memory / Self::LIMIT_DIVISOR).min(Self::LIMIT_MAX_BYTES),
            share_bytes: (memory / Self::SHARE_DIVISOR)
                .min(probe.memory.available_bytes / Self::SHARE_AVAILABLE_DIVISOR)
                .clamp(Self::SHARE_MIN_BYTES, Self::SHARE_MAX_BYTES),
            extraction_slots: if memory < Self::TWO_SLOTS_FROM_BYTES {
                1
            } else {
                2
            },
        })
    }

    /// The figure the volume buffers are sized on and the memory that caps
    /// it, which hold every volume's buffers together to the share.
    pub fn volume_buffer_figure(self) -> (u64, u64) {
        (
            self.share_bytes,
            self.share_bytes * VOLUME_BUFFER_MEMORY_DIVISOR,
        )
    }
}

impl Default for I2pAllowance {
    fn default() -> Self {
        Self::automatic(0, 1, Self::MIN_MIB, false)
    }
}

/// The saved choice for the single embedded router. External routers and
/// disabled configurations consume no part of this process's memory plan.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum I2pMemory {
    #[default]
    Disabled,
    Automatic,
    Manual(u32),
}

impl I2pMemory {
    /// The router's ceiling this choice asks the memory plan for.
    pub fn bytes(self, allowance: I2pAllowance) -> u64 {
        let mib = match self {
            Self::Disabled => 0,
            Self::Automatic => allowance.profile_mib,
            Self::Manual(mib) => mib,
        };
        u64::from(mib) * MIB
    }
}

/// The memory the saved settings reserve beside a profile's own limits.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Reservations {
    /// Whether the saved WebRTC setting is on: its memory is counted only
    /// then.
    pub webrtc: bool,
    /// The saved choice for the embedded I2P router.
    pub i2p: I2pMemory,
}

impl Reservations {
    /// WebRTC's memory counted as `on` says, and no embedded router.
    pub const fn webrtc(on: bool) -> Self {
        Self {
            webrtc: on,
            i2p: I2pMemory::Disabled,
        }
    }

    /// The same, with the embedded router's choice `i2p`.
    pub const fn with_i2p(self, i2p: I2pMemory) -> Self {
        Self { i2p, ..self }
    }
}

// Everything a profile decides, resolved against the machine it runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProfileTuning {
    // Memory a conventional 7z extraction may hold while decoding. The
    // extraction ceiling still bounds it; this only stops one archive from
    // taking the whole allowance.
    pub sevenz_decode_memory_bytes: u64,
    // The largest window one decoder of a run may hold in memory: a RAR
    // dictionary, an xz or zstd window. A member that asks for more is
    // refused. Never more than the run's memory above.
    pub decode_window_bytes: u64,
    // The extraction memory ceiling, before the `[64 MiB, 64 GiB]` clamp and
    // before an explicit environment override replaces it.
    pub extraction_memory_bytes: u64,
    // Articles decoded at once.
    pub decode_threads: usize,
    // Threads in the post-processing pool. A profile change builds a new pool
    // for the work that starts after it; work already running finishes on the
    // pool it started on.
    pub extract_threads: usize,
    // A cap on concurrent downloads, chosen by the profile rather
    // than derived from pressure. Per-job live memory scales with the number
    // of downloads in flight, which is the whole point of the efficient
    // profile; `None` leaves the configured connection count alone.
    pub max_concurrent_downloads_cap: Option<usize>,
    // The most streaming member extractions that run at once. Each holds a
    // decoder and its output buffers, so this is the bound fast storage
    // scales up to with the cores; slow storage stays below it on its own.
    pub max_concurrent_extractions: usize,
    // How much of the machine's memory PAR3 repair may hold, split between
    // the engine and weaver's own retained state, as the profile asks it.
    pub par3_memory: MemoryShare,
    // One repair's workspace, PAR2 or PAR3: the profile's share above, as
    // the memory plan fits it beside every other limit.
    pub repair_memory_bytes: u64,
    // Every limit the profile and the machine set, fitted together under
    // the memory the process may use. The archive decoding allowance, its
    // window and the repair workspace above are this plan's.
    pub memory_plan: MemoryPlan,
    // Automatic limits even when the router is disabled, held to the
    // ceiling the plan fitted for the choice below.
    pub i2p: I2pAllowance,
    // The router memory choice the plan was fitted for.
    pub i2p_memory: I2pMemory,
    // A cap on the CPU workers PAR3 repair may run at once. `None` leaves
    // repair every core but one, as the widest profile wants; the smaller
    // profiles hold it to their post-processing thread count so a repair
    // cannot take the cores they left free.
    pub par3_cpu_cap: Option<usize>,
    // A cap on the direct-store resident holds limit Weaver derives from the
    // machine's memory. It never touches a configured limit. `None` leaves
    // the derived value alone.
    pub direct_store_resident_default_cap_bytes: Option<u64>,
    // The receive buffer of each usenet socket inside a WireGuard tunnel:
    // the window a news server may fill on one connection before it waits,
    // so one connection moves at most this much per round trip. A socket
    // dialled after a change gets the new size; one already open keeps its
    // own.
    //
    // Each socket is charged against its tunnel's bytes at exactly the
    // buffers the tunnel allocates for it: this receive buffer, the 64 KiB
    // usenet send buffer and the socket's record. The tunnel's byte budget
    // stays hard: a larger buffer means fewer usenet sockets fit, never a
    // tunnel over its budget.
    pub wireguard_usenet_receive_bytes: usize,
    // What a run whose decode window is wider than the profile's ceiling
    // gets.
    pub over_limit: OverLimit,
}

// What a decode window wider than the profile's ceiling gets. Every profile
// lends it from a scratch file first, so RAM stays at the ceiling; they
// differ only in what follows when the scratch is refused (no room, a file
// that cannot be made or mapped, or a platform that maps none).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OverLimit {
    // The run is refused and the job ends Failed, with the sizes; a retry
    // with no memory limit runs it again as `ScratchThenRam`.
    #[default]
    ScratchThenFail,
    // The run starts again with the window in RAM above the ceiling, up to
    // what the machine has.
    ScratchThenRam,
}

// A share of the machine's memory: a fraction of it, up to a ceiling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryShare {
    pub divisor: u64,
    pub cap_bytes: u64,
}

impl MemoryShare {
    // This share of `memory_bytes`.
    pub fn of(self, memory_bytes: u64) -> u64 {
        (memory_bytes / self.divisor.max(1)).min(self.cap_bytes)
    }
}

// One profile's whole definition: what it needs, and what it decides.
//
// Every number the profiles differ by lives in [`TABLE`] below. The usenet
// receive buffers inside a WireGuard tunnel (1 MiB Balanced, 2 MiB
// Performance) were set by the operator on 2026-11-18, with the connection
// count per tunnel they leave; neither is changed without the operator (see
// `proxies::socket_ledger`).
struct ProfileRow {
    profile: HardwareProfile,
    // Memory the machine must have for this profile to be offered.
    min_memory_bytes: u64,
    // Physical cores, after any cgroup limit, the machine must have.
    min_cores: usize,
    sevenz_decode_memory_bytes: u64,
    decode_window_bytes: u64,
    // The share of the machine's memory extraction may reserve.
    extraction_memory_divisor: u64,
    max_concurrent_downloads_cap: Option<usize>,
    max_concurrent_extractions: usize,
    par3_memory: MemoryShare,
    direct_store_resident_default_cap_bytes: Option<u64>,
    wireguard_usenet_receive_bytes: usize,
    i2p_cap_mib: u32,
    over_limit: OverLimit,
}

// Ordered from the least demanding to the most: `available` preserves this
// order, and `recommended` takes the last entry it yields.
const TABLE: [ProfileRow; 3] = [
    ProfileRow {
        profile: HardwareProfile::Efficient,
        min_memory_bytes: 0,
        min_cores: 0,
        sevenz_decode_memory_bytes: 512 * MIB,
        decode_window_bytes: 256 * MIB,
        extraction_memory_divisor: 4,
        max_concurrent_downloads_cap: Some(10),
        max_concurrent_extractions: 2,
        par3_memory: MemoryShare {
            divisor: 16,
            cap_bytes: 128 * MIB,
        },
        direct_store_resident_default_cap_bytes: Some(256 * MIB),
        wireguard_usenet_receive_bytes: 256 * KIB,
        i2p_cap_mib: 64,
        over_limit: OverLimit::ScratchThenFail,
    },
    ProfileRow {
        profile: HardwareProfile::Balanced,
        min_memory_bytes: 4 * GIB,
        min_cores: 4,
        sevenz_decode_memory_bytes: GIB,
        decode_window_bytes: GIB,
        extraction_memory_divisor: 2,
        max_concurrent_downloads_cap: None,
        max_concurrent_extractions: 4,
        par3_memory: MemoryShare {
            divisor: 8,
            cap_bytes: 512 * MIB,
        },
        direct_store_resident_default_cap_bytes: None,
        wireguard_usenet_receive_bytes: MIB as usize,
        i2p_cap_mib: 256,
        over_limit: OverLimit::ScratchThenRam,
    },
    ProfileRow {
        profile: HardwareProfile::Performance,
        min_memory_bytes: 16 * GIB,
        min_cores: 8,
        sevenz_decode_memory_bytes: 4 * GIB,
        decode_window_bytes: 4 * GIB,
        extraction_memory_divisor: 2,
        max_concurrent_downloads_cap: None,
        max_concurrent_extractions: 6,
        par3_memory: MemoryShare {
            divisor: 8,
            cap_bytes: GIB,
        },
        direct_store_resident_default_cap_bytes: None,
        wireguard_usenet_receive_bytes: 2 * MIB as usize,
        i2p_cap_mib: 512,
        over_limit: OverLimit::ScratchThenRam,
    },
];

// How hard Weaver leans on the machine it runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HardwareProfile {
    // Small machines and shared hosts: the smallest limits that still work.
    Efficient,
    // The default for an ordinary desktop or server.
    Balanced,
    // Large machines: the widest limits Weaver offers.
    Performance,
}

impl HardwareProfile {
    pub const ALL: [Self; 3] = [Self::Efficient, Self::Balanced, Self::Performance];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Efficient => "efficient",
            Self::Balanced => "balanced",
            Self::Performance => "performance",
        }
    }

    // Parse a persisted value. Unknown text reads as "never chosen", so a
    // hand-edited setting degrades to the recommendation instead of failing
    // startup or silently picking the widest limits.
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "efficient" => Some(Self::Efficient),
            "balanced" => Some(Self::Balanced),
            "performance" => Some(Self::Performance),
            _ => None,
        }
    }

    // Memory this machine can actually use: a container's limit where there is
    // one, the installed RAM otherwise.
    pub fn effective_memory_bytes(probe: &SystemProfile) -> u64 {
        match probe.memory.cgroup_limit {
            Some(limit) => limit.min(probe.memory.total_bytes.max(1)),
            None => probe.memory.total_bytes,
        }
    }

    // Physical cores this machine can actually use. The physical count is
    // read host-wide, so it is capped by the CPUs this process may run on,
    // which an affinity mask or cpuset narrows without any quota. A
    // fractional cgroup quota rounds down but never to zero: half a core is
    // still one thread's worth of work, and a zero here would divide by
    // nothing downstream.
    pub fn effective_cores(probe: &SystemProfile) -> usize {
        let cores = probe
            .cpu
            .physical_cores
            .max(1)
            .min(probe.cpu.logical_cores.max(1));
        match probe.cpu.cgroup_limit {
            Some(limit) if limit > 0.0 => cores.min((limit as usize).max(1)),
            _ => cores,
        }
    }

    // The profiles this machine can honour, least demanding first. Efficient
    // has no requirements, so this is never empty.
    pub fn available(probe: &SystemProfile) -> Vec<Self> {
        Self::available_on(probe, cfg!(target_os = "android"))
    }

    // A saved or scheduled profile must obey the same policy as the picker.
    fn allowed_on(self, android: bool) -> bool {
        !android || self == Self::Efficient
    }

    fn available_on(probe: &SystemProfile, android: bool) -> Vec<Self> {
        let memory = Self::effective_memory_bytes(probe);
        let cores = Self::effective_cores(probe);
        TABLE
            .iter()
            .filter(|row| {
                row.profile.allowed_on(android)
                    && memory >= row.min_memory_bytes
                    && cores >= row.min_cores
            })
            .map(|row| row.profile)
            .collect()
    }

    // The most capable profile this machine can honour.
    pub fn recommended(probe: &SystemProfile) -> Self {
        Self::available(probe)
            .last()
            .copied()
            .unwrap_or(Self::Efficient)
    }

    /// Startup uses the recommendation if a saved choice no longer fits.
    pub fn resolve(configured: Option<Self>, probe: &SystemProfile) -> Self {
        configured
            .filter(|chosen| chosen.unmet_requirement(probe).is_none())
            .unwrap_or_else(|| Self::recommended(probe))
    }

    // Why this machine cannot offer a profile. `None` when the profile is available.
    pub fn unmet_requirement(self, probe: &SystemProfile) -> Option<ProfileUnmet> {
        self.requirement_on(probe, cfg!(target_os = "android"))
    }

    fn requirement_on(self, probe: &SystemProfile, android: bool) -> Option<ProfileUnmet> {
        if !self.allowed_on(android) {
            return Some(ProfileUnmet::Android);
        }
        let row = self.row();
        let memory = Self::effective_memory_bytes(probe);
        let cores = Self::effective_cores(probe);
        if memory >= row.min_memory_bytes && cores >= row.min_cores {
            return None;
        }
        Some(ProfileUnmet::Machine {
            profile: self,
            needs: MachineSize {
                memory_bytes: row.min_memory_bytes,
                cores: row.min_cores,
            },
            has: MachineSize {
                memory_bytes: memory,
                cores,
            },
        })
    }

    // Every derived limit, resolved against this machine.
    //
    // The two extraction knobs are independent, which is why the smallest
    // profile is not the single-threaded one. Memory is bounded by
    // `sevenz_decode_memory_bytes` alone: the decoder sizes its window from
    // that allowance and then runs as many workers as it is given inside it,
    // so at the efficient profile's allowance extra threads cost nothing in
    // memory and buy most of the wall time back — decoding a large archive
    // with one thread takes roughly twice as long as with two, and a single
    // thread is the slowest arrangement at every allowance. Threads are
    // therefore scaled with the machine's cores at every profile, and only
    // the allowance separates them.
    //
    // An incompressible stream — a video payload, the common case — needs no
    // help here: the decoder narrows itself to a couple of workers on that
    // shape whatever it is offered, so the wider counts below are spent only
    // on the archives that can use them.
    //
    // `reservations` is what the saved settings reserve beside the profile's
    // own limits: WebRTC's memory, counted only while its setting is on and
    // otherwise left to the other budgets, and the embedded I2P router's
    // ceiling.
    pub fn tuning(self, probe: &SystemProfile, reservations: Reservations) -> ProfileTuning {
        self.tuning_on(probe, reservations, cfg!(target_os = "android"))
    }

    pub(super) fn tuning_on(
        self,
        probe: &SystemProfile,
        reservations: Reservations,
        android: bool,
    ) -> ProfileTuning {
        let profile = if self.allowed_on(android) {
            self
        } else {
            Self::Efficient
        };
        profile.tuning_for_machine(probe, reservations, android)
    }

    fn tuning_for_machine(
        self,
        probe: &SystemProfile,
        Reservations {
            webrtc,
            i2p: router,
        }: Reservations,
        android: bool,
    ) -> ProfileTuning {
        let row = self.row();
        let own = AndroidMemory::on(probe, android);
        let memory = Self::effective_memory_bytes(probe);
        let cores = Self::effective_cores(probe);
        let i2p = I2pAllowance::automatic(memory, cores, row.i2p_cap_mib, android);
        let extraction_slots =
            own.map_or(row.max_concurrent_extractions, |own| own.extraction_slots);
        let holds_cap_bytes = own
            .map(|own| own.share_bytes)
            .or(row.direct_store_resident_default_cap_bytes);
        let extract_threads = match self {
            Self::Efficient => (cores / 2).clamp(1, 4),
            Self::Balanced | Self::Performance => (cores / 2).clamp(1, 8),
        };
        let memory_plan = MemoryPlan::fit(
            probe,
            memory,
            Asked {
                archive_bytes: row.sevenz_decode_memory_bytes,
                window_bytes: row.decode_window_bytes,
                repair_bytes: row.par3_memory.of(memory),
                repair_slots: extraction_slots,
                holds_cap_bytes,
                i2p_bytes: router.bytes(i2p),
                webrtc,
            },
            own,
        );
        // A ceiling below the ask only lowers the router's other limits.
        let i2p = if memory_plan.i2p_bytes < router.bytes(i2p) {
            let held = (memory_plan.i2p_bytes / MIB) as u32;
            I2pAllowance {
                held_mib: Some(held),
                ..i2p.with_memory(i2p.memory_mib.min(held))
            }
        } else {
            i2p
        };
        ProfileTuning {
            i2p,
            i2p_memory: router,
            sevenz_decode_memory_bytes: memory_plan.archive_bytes,
            decode_window_bytes: memory_plan.window_bytes,
            extraction_memory_bytes: own.map_or(memory / row.extraction_memory_divisor, |_| {
                AndroidMemory::EXTRACTION_LEDGER_BYTES
            }),
            decode_threads: match self {
                Self::Efficient => 2,
                Self::Balanced => cores.min(4),
                Self::Performance => cores.min(16),
            },
            extract_threads,
            max_concurrent_downloads_cap: row.max_concurrent_downloads_cap,
            max_concurrent_extractions: extraction_slots,
            par3_memory: row.par3_memory,
            repair_memory_bytes: memory_plan.repair_bytes,
            memory_plan,
            par3_cpu_cap: match self {
                Self::Efficient | Self::Balanced => Some(extract_threads),
                Self::Performance => None,
            },
            direct_store_resident_default_cap_bytes: holds_cap_bytes,
            wireguard_usenet_receive_bytes: row.wireguard_usenet_receive_bytes,
            over_limit: row.over_limit,
        }
    }

    fn row(self) -> &'static ProfileRow {
        TABLE
            .iter()
            .find(|row| row.profile == self)
            .expect("every profile has a table row")
    }
}

// Whole gibibytes where the value divides evenly, one decimal otherwise, so a
// requirement reads as "16 GiB" and a machine as "7.8 GiB".
// The memory and cores a profile is judged on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MachineSize {
    pub memory_bytes: u64,
    pub cores: usize,
}

// Why a machine cannot offer a profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProfileUnmet {
    Android,
    Machine {
        profile: HardwareProfile,
        needs: MachineSize,
        has: MachineSize,
    },
}

impl std::fmt::Display for ProfileUnmet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Android => f.write_str("Android always uses the Efficient hardware profile"),
            Self::Machine {
                profile,
                needs,
                has,
            } => write!(
                f,
                "the {} profile needs {} of memory and {} cores; this machine has {} and {}",
                profile.as_str(),
                format_gibibytes(needs.memory_bytes),
                needs.cores,
                format_gibibytes(has.memory_bytes),
                has.cores,
            ),
        }
    }
}

fn format_gibibytes(bytes: u64) -> String {
    if bytes.is_multiple_of(GIB) {
        format!("{} GiB", bytes / GIB)
    } else {
        format!("{:.1} GiB", bytes as f64 / GIB as f64)
    }
}

#[cfg(test)]
mod tests;
