// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How large the pipeline's backlogs may grow, sized from memory.
//
// Two limits and one count follow from the memory the service may use: the
// decoded bytes that may wait for the writer, the bytes that may wait to be
// decoded, and the segments each open file may hold before it is written.
// The memory is placed in a tier, and the tier gives a base size and that
// count. The pipeline sizes both byte limits from the base size and the
// machine's memory (`compute_write_backlog_budget_bytes` and
// `compute_decode_backlog_budget_bytes`, which ask the functions below).
// On Android both are the share in `AndroidMemory` instead.

use crate::runtime::system_profile::{StorageKind, SystemProfile};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BacklogSizing {
    // The tier's base size, in bytes: the least the write backlog limit
    // grows to before memory caps it, and a third of the least the decode
    // backlog limit grows to.
    pub base_bytes: usize,
    // How many decoded segments each open file may hold before it is
    // written. Fewer on small machines.
    pub pending_writes_per_file: usize,
}

impl BacklogSizing {
    // On hosts with no memory limit, size as the 4–8 GiB tier however much
    // memory is free, so a large machine does not grow its backlogs with it.
    const UNCAPPED_HOST_MEMORY_CAP_BYTES: u64 = (8 * 1024 * 1024 * 1024) - 1;

    // The sizing for this machine: a container's memory limit when there is
    // one, otherwise the available memory capped to the 4–8 GiB tier.
    pub fn for_runtime_memory(available_bytes: u64, cgroup_limit: Option<u64>) -> Self {
        Self::for_memory(Self::sizing_memory_bytes(available_bytes, cgroup_limit))
    }

    // The memory the tier is chosen from.
    pub fn sizing_memory_bytes(available_bytes: u64, cgroup_limit: Option<u64>) -> u64 {
        cgroup_limit.unwrap_or_else(|| available_bytes.min(Self::UNCAPPED_HOST_MEMORY_CAP_BYTES))
    }

    // The tier for `memory_bytes`.
    fn for_memory(memory_bytes: u64) -> Self {
        const MIB: usize = 1024 * 1024;
        let memory_mib = memory_bytes / (1024 * 1024);
        let (base_mib, pending_writes_per_file) = if memory_mib < 1024 {
            (24, 4)
        } else if memory_mib < 2048 {
            (48, 4)
        } else if memory_mib < 4096 {
            (96, 8)
        } else if memory_mib < 8192 {
            (144, 16)
        } else if memory_mib < 16384 {
            (192, 16)
        } else if memory_mib < 32768 {
            (288, 16)
        } else {
            (384, 16)
        };
        Self {
            base_bytes: base_mib * MIB,
            pending_writes_per_file,
        }
    }
}

// The memory both backlog limits and the volume buffers are carved from:
// available memory with a 256 MiB floor, capped by the container's limit
// when there is one.
pub fn backlog_memory_ceiling_bytes(profile: &SystemProfile) -> usize {
    let available_bytes = profile.memory.available_bytes.max(256 * 1024 * 1024);
    let ceiling = match profile.memory.cgroup_limit {
        Some(cgroup_limit) => available_bytes.min(cgroup_limit),
        None => available_bytes,
    };
    usize::try_from(ceiling).unwrap_or(usize::MAX)
}

// The decoded bytes that may be parked in memory outside the volume writers
// on storage of `storage_class`, from the memory ceiling and the tier's base
// size.
//
// The write backlog stays anchored to the tier's base size: growing it with
// memory only defers flushing into a larger end-of-job drain tail (measured
// as added wall variance), while decode-side scaling is what prevents
// pressure latch cycles during download waves.
pub fn write_backlog_bytes(
    storage_class: &StorageKind,
    memory_ceiling_bytes: usize,
    backlog_base_bytes: usize,
) -> usize {
    let base = backlog_base_bytes
        .max(64 * 1024 * 1024)
        .min((memory_ceiling_bytes / 8).max(64 * 1024 * 1024));

    match storage_class {
        StorageKind::Solid => base,
        StorageKind::Rotational => {
            (base.saturating_mul(2)).min((memory_ceiling_bytes / 4).max(base))
        }
        StorageKind::Network | StorageKind::Unknown => {
            (base.saturating_mul(3) / 2).min((memory_ceiling_bytes / 5).max(base))
        }
    }
}

// The bytes that may wait to be decoded, from the memory ceiling, the tier's
// base size and the write backlog limit.
pub fn decode_backlog_bytes(
    memory_ceiling_bytes: usize,
    backlog_base_bytes: usize,
    write_backlog_bytes: usize,
) -> usize {
    const DECODE_BACKLOG_BASE_MULTIPLIER: usize = 3;
    const DECODE_BACKLOG_MEMORY_FRACTION: usize = 8;
    const DECODE_BACKLOG_MAX_BYTES: u64 = 4 << 30;

    // A full download wave (every lane's leased runway decoding at once) must
    // fit under the soft limit on machines with memory to spare, or the
    // pressure latch cycles on every wave; scale the budget with available
    // memory instead of pinning it to the tier's base size alone.
    let scaled = memory_ceiling_bytes / 12;
    let memory_cap = at_most(
        (memory_ceiling_bytes / DECODE_BACKLOG_MEMORY_FRACTION).max(write_backlog_bytes),
        DECODE_BACKLOG_MAX_BYTES,
    );
    let target = backlog_base_bytes
        .saturating_mul(DECODE_BACKLOG_BASE_MULTIPLIER)
        .max(scaled)
        .max(write_backlog_bytes);

    target.min(memory_cap).max(1)
}

// `bytes`, no more than `limit`. A limit past the address space bounds
// nothing.
pub fn at_most(bytes: usize, limit: u64) -> usize {
    usize::try_from(limit).map_or(bytes, |limit| bytes.min(limit))
}

#[cfg(test)]
mod tests;
