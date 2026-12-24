// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The memory plan: every limit Weaver puts on its own memory, fitted together
// under the memory the process may use (a container's limit where there is
// one, the installed RAM otherwise).
//
// The limits it counts together may claim at most half of that memory, or
// what `AndroidMemory` allows on Android and iOS. The rest is kept for what no limit
// bounds: the process itself, each running job's article lists, freed pages
// the allocator has not yet given back, and articles already in flight when
// pressure stops new requests.
//
// The plan counts the decode backlog, decoded bytes waiting for disk,
// resident holds, NNTP read buffers and WebRTC at their effective limits.
// What gives way are the archive decoding allowance, its window, each
// repair's workspace and an enabled embedded I2P router's ceiling. When the
// whole asks for more than that, those shrink together, never below their
// floors and never above what the profile names; with the router on, a
// share held at its floor leaves the others the rest of the room. Where
// everything fits, every value is the one asked for.

use crate::runtime::backlog_sizing::{self, BacklogSizing};
use crate::runtime::hardware_profile::{AndroidMemory, HardwareProfile, SMALL_DEVICE};
use crate::runtime::system_profile::{MemoryProfile, StorageClass, SystemProfile};

const MIB: u64 = 1024 * 1024;

// Off Android and iOS, the planned limits together claim at most memory / this.
pub const PLANNED_MEMORY_DIVISOR: u64 = 2;

// What one archive run holds beside its decoder's window. The archive
// decoding pool holds this on top of the allowance.
pub const RUN_OVERHEAD_BYTES: u64 = 4 * MIB;

// The volume buffers together hold at most memory / this, of the memory the
// backlogs are carved from.
pub const VOLUME_BUFFER_MEMORY_DIVISOR: u64 = 8;

// The NNTP read buffers of every connection together: memory / the share, up
// to the maximum. The NNTP engine sizes its buffers by the same two figures,
// and a test where both are in reach holds them equal.
pub const NNTP_READ_MEMORY_SHARE: u64 = 32;
pub const NNTP_READ_BUDGET_MAX_BYTES: u64 = 256 * MIB;

// The least the plan leaves each fitted limit. Below these, archives with
// common dictionaries (32 MiB for RAR5, 64 MiB for a 7z at its highest
// level) would not decode in RAM at all, and a repair would crawl.
pub const ARCHIVE_FLOOR_BYTES: u64 = 128 * MIB;
pub const WINDOW_FLOOR_BYTES: u64 = 64 * MIB;
pub const REPAIR_FLOOR_BYTES: u64 = 32 * MIB;
// The router's least valid budget.
pub const I2P_FLOOR_BYTES: u64 = 64 * MIB;

// The holds' derived resident limit: a sixteenth of memory, between these.
const HOLDS_RESIDENT_FLOOR_BYTES: u64 = 64 * MIB;
const HOLDS_RESIDENT_MAX_BYTES: u64 = 16 * HOLDS_RESIDENT_FLOOR_BYTES;

// The RAM the holds may keep resident when nothing configures it: a
// sixteenth of `total_memory_bytes`, no more than the profile's cap. With no
// memory known, four times the floor.
pub fn holds_resident_default_bytes(
    total_memory_bytes: Option<u64>,
    profile_cap_bytes: Option<u64>,
) -> u64 {
    let derived = total_memory_bytes.map_or(4 * HOLDS_RESIDENT_FLOOR_BYTES, |total| {
        (total / 16).clamp(HOLDS_RESIDENT_FLOOR_BYTES, HOLDS_RESIDENT_MAX_BYTES)
    });
    profile_cap_bytes.map_or(derived, |cap| derived.min(cap))
}

// The NNTP read buffers' shared budget on a host with `memory_bytes`.
pub fn nntp_read_budget_bytes(memory_bytes: u64) -> u64 {
    (memory_bytes / NNTP_READ_MEMORY_SHARE).min(NNTP_READ_BUDGET_MAX_BYTES)
}

// The memory the NNTP read buffers are sized on: a container's limit or the
// available memory, held on Android and iOS to what gives its read budget.
pub fn nntp_sizing_memory_bytes(memory: &MemoryProfile) -> u64 {
    nntp_sizing_memory_bytes_on(memory, SMALL_DEVICE)
}

fn nntp_sizing_memory_bytes_on(memory: &MemoryProfile, small_device: bool) -> u64 {
    let bytes = memory.cgroup_limit.unwrap_or(memory.available_bytes);
    if small_device {
        bytes.min(AndroidMemory::NNTP_READ_MAX_BYTES * NNTP_READ_MEMORY_SHARE)
    } else {
        bytes
    }
}

// What a profile asks for before the plan fits it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Asked {
    pub archive_bytes: u64,
    pub window_bytes: u64,
    // One repair's workspace.
    pub repair_bytes: u64,
    // Repairs that may run at once.
    pub repair_slots: usize,
    // The profile's cap on the holds' derived resident limit.
    pub holds_cap_bytes: Option<u64>,
    // The ceiling asked for the entire embedded router, zero when
    // disabled.
    pub i2p_bytes: u64,
    // Whether WebRTC is on, so its memory is counted.
    pub webrtc: bool,
}

// Sized once from the machine, independent of scheduled changes to the
// extraction profile. Live peers can keep advertised credit across a change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WebRtcPlan {
    pub packets: usize,
    pub window: usize,
    pub handshakes: usize,
    pub signalling: usize,
}

impl WebRtcPlan {
    fn fit(memory: u64, cores: usize, android: bool) -> Self {
        // At full size the classes take 8 + 2*64 + 16 + 16 MiB. Plan
        // another half send window for descriptors and 1 MiB per exit
        // for the port gates, channels and driver bookkeeping. Scale the
        // variable part to at most one sixteenth of effective memory.
        // On small hosts leave the first GiB for the fixed extraction
        // and repair floors before sharing the remaining space.
        let pool = (memory / 16).min(memory.saturating_sub(1024 * MIB) / 14);
        let unit = if android {
            AndroidMemory::WEBRTC_UNIT_BYTES
        } else {
            (pool / 25).clamp(MIB, 8 * MIB)
        } as usize;
        // 32 simultaneous 64 KiB setups per effective core, up to 256.
        let setups = (unit / (32 << 10)).min(cores.clamp(1, 8) * 32);
        Self {
            packets: unit,
            window: 8 * unit,
            handshakes: setups << 16,
            signalling: 2 * unit,
        }
    }

    pub fn bytes(self) -> u64 {
        // Reserve the full setup class even where fewer CPU slots are
        // admitted. Archive allowances must not vary with thread count.
        let setups = 2 * self.packets;
        8 * MIB
            + (self.packets + setups + self.signalling + self.window * 2 + self.window / 2) as u64
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryPlan {
    // The memory the process may use.
    pub memory_bytes: u64,
    // The most the planned limits may claim together.
    limit: u64,
    // Counted as sized elsewhere.
    pub decode_backlog_bytes: u64,
    pub waiting_for_disk_bytes: u64,
    pub holds_resident_bytes: u64,
    pub nntp_read_bytes: u64,
    pub webrtc: WebRtcPlan,
    // Whether WebRTC is on, so its memory is counted. Off, it claims none.
    pub webrtc_counted: bool,
    // Fitted. The router's ceiling is whole mebibytes.
    pub i2p_bytes: u64,
    pub archive_bytes: u64,
    pub window_bytes: u64,
    pub repair_bytes: u64,
    pub repair_slots: usize,
}

impl MemoryPlan {
    // The plan for `asked` on the machine `probe` describes, which may use
    // `memory_bytes`. WebRTC's memory is counted only when `asked.webrtc`
    // is on; its sizes are kept either way. `android` holds that platform's
    // own figures, `None` everywhere else.
    pub fn fit(
        probe: &SystemProfile,
        memory_bytes: u64,
        asked: Asked,
        android: Option<AndroidMemory>,
    ) -> Self {
        let base = BacklogSizing::for_runtime_memory(
            probe.memory.available_bytes,
            probe.memory.cgroup_limit,
        )
        .base_bytes;
        let ceiling = backlog_sizing::backlog_memory_ceiling_bytes(probe);
        // The storage class can be learned late and changes the backlogs, so
        // the plan counts the largest any class gives.
        let (write, decode) = [
            StorageClass::Ssd,
            StorageClass::Hdd,
            StorageClass::Network,
            StorageClass::Unknown,
        ]
        .iter()
        .map(|class| {
            let write = backlog_sizing::write_backlog_bytes(class, ceiling, base);
            (
                write as u64,
                backlog_sizing::decode_backlog_bytes(ceiling, base, write) as u64,
            )
        })
        .fold((0, 0), |(write, decode), (w, d)| {
            (write.max(w), decode.max(d))
        });
        // The write backlog and the volume buffers both bound decoded bytes
        // waiting for a disk, so the wider of the two is counted.
        let waiting_for_disk = write.max(ceiling as u64 / VOLUME_BUFFER_MEMORY_DIVISOR);
        let (decode, waiting_for_disk) = android.map_or((decode, waiting_for_disk), |own| {
            (own.share_bytes, own.share_bytes)
        });

        let mut plan = Self {
            memory_bytes,
            limit: android.map_or(memory_bytes / PLANNED_MEMORY_DIVISOR, |own| own.limit_bytes),
            decode_backlog_bytes: decode,
            waiting_for_disk_bytes: waiting_for_disk,
            holds_resident_bytes: holds_resident_default_bytes(
                Some(memory_bytes),
                asked.holds_cap_bytes,
            ),
            nntp_read_bytes: nntp_read_budget_bytes(nntp_sizing_memory_bytes_on(
                &probe.memory,
                android.is_some(),
            )),
            webrtc: WebRtcPlan::fit(
                memory_bytes,
                HardwareProfile::effective_cores(probe),
                android.is_some(),
            ),
            webrtc_counted: asked.webrtc,
            i2p_bytes: asked.i2p_bytes,
            archive_bytes: asked.archive_bytes,
            window_bytes: asked.window_bytes.min(asked.archive_bytes),
            repair_bytes: asked.repair_bytes,
            repair_slots: asked.repair_slots,
        };

        // The run overhead is fixed, so only what scales is set against the
        // room left.
        let room = plan
            .limit_bytes()
            .saturating_sub(plan.counted_bytes())
            .saturating_sub(RUN_OVERHEAD_BYTES);
        let wanted = plan.fitted_bytes() - RUN_OVERHEAD_BYTES;
        if wanted > room {
            let shrink = |asked: u64, floor: u64| {
                let scaled = u128::from(asked) * u128::from(room) / u128::from(wanted);
                (scaled as u64).max(floor).min(asked)
            };
            plan.archive_bytes = shrink(asked.archive_bytes, ARCHIVE_FLOOR_BYTES);
            plan.window_bytes =
                shrink(asked.window_bytes, WINDOW_FLOOR_BYTES).min(plan.archive_bytes);
            plan.repair_bytes = shrink(asked.repair_bytes, REPAIR_FLOOR_BYTES);
            // With the router funded, a share that hits its floor is held
            // there and the others split what room is left. Only the
            // floors themselves may overrun.
            if asked.i2p_bytes != 0 {
                let [archive, repair, i2p] = shared(
                    room,
                    [
                        (asked.archive_bytes, ARCHIVE_FLOOR_BYTES, 1),
                        (
                            asked.repair_bytes,
                            REPAIR_FLOOR_BYTES,
                            asked.repair_slots as u64,
                        ),
                        (asked.i2p_bytes, I2P_FLOOR_BYTES, 1),
                    ],
                );
                plan.archive_bytes = archive;
                plan.window_bytes = (scaled(asked.window_bytes, archive, asked.archive_bytes)
                    .max(WINDOW_FLOOR_BYTES))
                .min(asked.window_bytes)
                .min(archive);
                plan.repair_bytes = repair;
                plan.i2p_bytes = (i2p / MIB * MIB).max(I2P_FLOOR_BYTES.min(asked.i2p_bytes));
            }
        }
        plan
    }

    // The most the planned limits may claim together.
    pub fn limit_bytes(&self) -> u64 {
        self.limit
    }

    // What the limits counted as they are claim.
    pub fn counted_bytes(&self) -> u64 {
        self.decode_backlog_bytes
            .saturating_add(self.waiting_for_disk_bytes)
            .saturating_add(self.holds_resident_bytes)
            .saturating_add(self.nntp_read_bytes)
            .saturating_add(if self.webrtc_counted {
                self.webrtc.bytes()
            } else {
                0
            })
    }

    // What the fitted limits claim: the archive decoding pool, every
    // repair that may run at once, and the router's ceiling.
    pub fn fitted_bytes(&self) -> u64 {
        self.archive_bytes
            .max(self.window_bytes)
            .saturating_add(RUN_OVERHEAD_BYTES)
            .saturating_add((self.repair_slots as u64).saturating_mul(self.repair_bytes))
            .saturating_add(self.i2p_bytes)
    }

    // Everything the plan counts.
    pub fn planned_bytes(&self) -> u64 {
        self.counted_bytes().saturating_add(self.fitted_bytes())
    }

    // Whether a fitted limit stands at its floor, below what the profile
    // asked: the plan could not shrink further.
    pub fn at_floor(&self) -> bool {
        self.archive_bytes == ARCHIVE_FLOOR_BYTES
            || self.window_bytes == WINDOW_FLOOR_BYTES
            || self.repair_bytes == REPAIR_FLOOR_BYTES
            || self.i2p_bytes == I2P_FLOOR_BYTES
    }
}

// `value` scaled by `to / from`.
fn scaled(value: u64, to: u64, from: u64) -> u64 {
    (u128::from(value) * u128::from(to) / u128::from(from.max(1))) as u64
}

// Each share's value when `room` is split in proportion to what each asks,
// a share counting `weight` times: none above its ask, and none below its
// floor, a share held there leaving the rest to the others.
fn shared<const N: usize>(room: u64, shares: [(u64, u64, u64); N]) -> [u64; N] {
    let floors = shares.map(|(asked, floor, _)| floor.min(asked));
    let mut held = [false; N];
    loop {
        let mut taken = 0u64;
        let mut wanted = 0u64;
        for (i, &(asked, _, weight)) in shares.iter().enumerate() {
            if held[i] {
                taken = taken.saturating_add(floors[i].saturating_mul(weight));
            } else {
                wanted = wanted.saturating_add(asked.saturating_mul(weight));
            }
        }
        let left = room.saturating_sub(taken);
        let value = |asked: u64| scaled(asked, left, wanted).min(asked);
        let mut more = false;
        for (i, &(asked, _, _)) in shares.iter().enumerate() {
            if !held[i] && value(asked) < floors[i] {
                held[i] = true;
                more = true;
            }
        }
        if !more {
            let mut out = [0; N];
            for (i, &(asked, _, _)) in shares.iter().enumerate() {
                out[i] = if held[i] { floors[i] } else { value(asked) };
            }
            return out;
        }
    }
}

#[cfg(test)]
mod tests;
