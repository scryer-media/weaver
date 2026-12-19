// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::runtime::hardware_profile::HardwareProfile;
use crate::runtime::system_profile::*;

use super::*;

const GIB: u64 = 1024 * MIB;

// A host with `cores` cores and `memory_bytes` of RAM, half of it free, in a
// container limited to `limit_bytes` when there is one.
fn host(
    cores: usize,
    memory_bytes: u64,
    limit_bytes: Option<u64>,
    storage: StorageClass,
) -> SystemProfile {
    SystemProfile {
        cpu: CpuProfile {
            physical_cores: cores,
            logical_cores: cores,
            simd: SimdSupport::default(),
            cgroup_limit: None,
        },
        memory: MemoryProfile {
            total_bytes: memory_bytes,
            available_bytes: memory_bytes / 2,
            cgroup_limit: limit_bytes,
            guessed: false,
        },
        disk: DiskProfile {
            storage_class: storage,
            filesystem: FilesystemType::Ext4,
            sequential_write_mbps: 200.0,
            random_read_iops: 5000.0,
            same_filesystem: true,
        },
    }
}

const STORAGE: [StorageClass; 4] = [
    StorageClass::Ssd,
    StorageClass::Hdd,
    StorageClass::Network,
    StorageClass::Unknown,
];

// Every container size and host the plan is checked over, from a small pod to
// a large server.
fn machines() -> Vec<SystemProfile> {
    let mut machines = Vec::new();
    for storage in STORAGE {
        for cores in [2, 4, 8, 16] {
            for limit_mib in [512, 768, 1024, 1536, 1792, 2048, 3072, 4096, 6144, 8192] {
                machines.push(host(cores, 8 * GIB, Some(limit_mib * MIB), storage.clone()));
            }
            for memory_gib in [1, 2, 4, 8, 16, 32, 64, 128] {
                machines.push(host(cores, memory_gib * GIB, None, storage.clone()));
            }
        }
    }
    machines
}

// The report this plan answers: an 8 GiB board in a pod limited to 1792 MiB,
// on the efficient profile, was killed for memory. Its limits together asked
// for about 1.15 GiB of the 1.75 GiB, with nothing left for what no limit
// bounds.
#[test]
fn a_1792_mib_pod_on_efficient_plans_half_of_its_limit() {
    let pod = host(4, 8 * GIB, Some(1792 * MIB), StorageClass::Unknown);
    assert_eq!(
        HardwareProfile::recommended(&pod),
        HardwareProfile::Efficient
    );
    let tuning = HardwareProfile::Efficient.tuning(&pod);
    let plan = tuning.memory_plan;

    assert_eq!(plan.memory_bytes, 1792 * MIB);
    assert!(plan.planned_bytes() <= 896 * MIB, "{plan:?}");
    assert!(!plan.at_floor(), "{plan:?}");
    assert!(tuning.sevenz_decode_memory_bytes < 512 * MIB);
    assert!(tuning.decode_window_bytes < 256 * MIB);
    assert!(tuning.repair_memory_bytes < 112 * MIB);
}

// On every machine, every profile it offers plans at most half its memory,
// unless the fitted limits already stand at their floors.
#[test]
fn every_offered_profile_plans_at_most_half_of_memory() {
    for machine in machines() {
        for profile in HardwareProfile::available(&machine) {
            let plan = profile.tuning(&machine).memory_plan;
            assert!(
                plan.planned_bytes() <= plan.limit_bytes() || plan.at_floor(),
                "{profile:?} on {:?}: {plan:?}",
                machine.memory
            );
        }
    }
}

// From 1.5 GiB up the floors never bind, so the plan always fits there.
#[test]
fn from_one_and_a_half_gibibytes_the_plan_fits_without_its_floors() {
    for machine in machines() {
        if HardwareProfile::effective_memory_bytes(&machine) < 1536 * MIB {
            continue;
        }
        for profile in HardwareProfile::available(&machine) {
            let plan = profile.tuning(&machine).memory_plan;
            assert!(
                plan.planned_bytes() <= plan.limit_bytes() && !plan.at_floor(),
                "{profile:?} on {:?}: {plan:?}",
                machine.memory
            );
        }
    }
}

// The plan only takes away: no fitted limit is ever above what the profile
// names, and the window never passes the allowance.
#[test]
fn the_plan_never_raises_a_limit() {
    for machine in machines() {
        for profile in HardwareProfile::ALL {
            let tuning = profile.tuning(&machine);
            let named = profile.tuning(&host(16, 1024 * GIB, None, StorageClass::Ssd));
            assert!(tuning.sevenz_decode_memory_bytes <= named.sevenz_decode_memory_bytes);
            assert!(tuning.decode_window_bytes <= named.decode_window_bytes);
            assert!(tuning.decode_window_bytes <= tuning.sevenz_decode_memory_bytes);
            assert!(
                tuning.repair_memory_bytes
                    <= tuning
                        .par3_memory
                        .of(HardwareProfile::effective_memory_bytes(&machine))
            );
        }
    }
}

// A machine where everything fits keeps every value its profile names.
#[test]
fn a_large_machine_keeps_every_value_its_profile_names() {
    for memory_gib in [32, 64, 128] {
        for storage in STORAGE {
            let machine = host(16, memory_gib * GIB, None, storage);
            for (profile, archive, window) in [
                (HardwareProfile::Efficient, 512 * MIB, 256 * MIB),
                (HardwareProfile::Balanced, GIB, GIB),
                (HardwareProfile::Performance, 4 * GIB, 4 * GIB),
            ] {
                let tuning = profile.tuning(&machine);
                assert_eq!(tuning.sevenz_decode_memory_bytes, archive, "{profile:?}");
                assert_eq!(tuning.decode_window_bytes, window, "{profile:?}");
                assert_eq!(
                    tuning.repair_memory_bytes,
                    tuning.par3_memory.of(memory_gib * GIB),
                    "{profile:?}"
                );
            }
        }
    }
}

// The memory one PAR2 or PAR3 repair is granted, by profile: a sixteenth of
// memory up to 128 MiB on efficient, an eighth up to 512 MiB on balanced
// and up to 1 GiB on performance, where the plan has room for it. The
// performance profile is offered from 16 GiB and eight cores.
#[test]
fn each_profile_grants_a_repair_its_share_of_memory_up_to_its_cap() {
    for (memory_gib, efficient, balanced, performance) in [
        (32, 128 * MIB, 512 * MIB, Some(GIB)),
        (64, 128 * MIB, 512 * MIB, Some(GIB)),
        (128, 128 * MIB, 512 * MIB, Some(GIB)),
    ] {
        let machine = host(8, memory_gib * GIB, None, StorageClass::Ssd);
        let offered = HardwareProfile::available(&machine);
        for (profile, granted) in [
            (HardwareProfile::Efficient, Some(efficient)),
            (HardwareProfile::Balanced, Some(balanced)),
            (HardwareProfile::Performance, performance),
        ] {
            let Some(granted) = granted else {
                assert!(
                    !offered.contains(&profile),
                    "{profile:?} at {memory_gib} GiB"
                );
                continue;
            };
            assert!(
                offered.contains(&profile),
                "{profile:?} at {memory_gib} GiB"
            );
            assert_eq!(
                profile.tuning(&machine).repair_memory_bytes,
                granted,
                "{profile:?} at {memory_gib} GiB"
            );
        }
    }
    // Below that the plan has no room for every limit at once and fits the
    // repair's share down with the rest: under the share, never above it.
    for (memory_gib, profile) in [
        (1, HardwareProfile::Efficient),
        (2, HardwareProfile::Efficient),
        (4, HardwareProfile::Balanced),
        (8, HardwareProfile::Balanced),
        (16, HardwareProfile::Performance),
    ] {
        let machine = host(8, memory_gib * GIB, None, StorageClass::Ssd);
        let tuning = profile.tuning(&machine);
        let share = tuning.par3_memory.of(memory_gib * GIB);
        assert!(
            tuning.repair_memory_bytes < share,
            "{profile:?} at {memory_gib} GiB"
        );
        assert!(tuning.repair_memory_bytes >= 32 * MIB);
    }
}

// The plan counts the holds' resident limit the pipeline derives, and the
// NNTP budget the engine sizes from the same memory.
#[test]
fn the_plan_counts_the_limits_sized_elsewhere_as_they_are() {
    let pod = host(4, 8 * GIB, Some(1792 * MIB), StorageClass::Hdd);
    let plan = HardwareProfile::Efficient.tuning(&pod).memory_plan;
    assert_eq!(
        plan.holds_resident_bytes,
        holds_resident_default_bytes(Some(1792 * MIB), Some(256 * MIB))
    );
    assert_eq!(plan.holds_resident_bytes, 112 * MIB);
    assert_eq!(plan.nntp_read_bytes, 56 * MIB);

    let ceiling = backlog_sizing::backlog_memory_ceiling_bytes(&pod);
    let base =
        BacklogSizing::for_runtime_memory(pod.memory.available_bytes, pod.memory.cgroup_limit)
            .base_bytes;
    let write = backlog_sizing::write_backlog_bytes(&StorageClass::Hdd, ceiling, base) as u64;
    assert!(plan.waiting_for_disk_bytes >= write);
    assert!(plan.waiting_for_disk_bytes >= ceiling as u64 / VOLUME_BUFFER_MEMORY_DIVISOR);
    assert!(
        plan.decode_backlog_bytes
            >= backlog_sizing::decode_backlog_bytes(ceiling, base, write as usize) as u64
    );
}

#[test]
fn the_holds_default_is_a_sixteenth_of_memory_within_its_bounds() {
    assert_eq!(holds_resident_default_bytes(None, None), 256 * MIB);
    assert_eq!(
        holds_resident_default_bytes(Some(512 * MIB), None),
        64 * MIB
    );
    assert_eq!(holds_resident_default_bytes(Some(8 * GIB), None), 512 * MIB);
    assert_eq!(holds_resident_default_bytes(Some(64 * GIB), None), GIB);
    assert_eq!(
        holds_resident_default_bytes(Some(64 * GIB), Some(256 * MIB)),
        256 * MIB
    );
}

#[test]
fn only_the_effective_embedded_router_allowance_counts_once() {
    use crate::runtime::hardware_profile::I2pMemory;

    for machine in machines() {
        for profile in HardwareProfile::available(&machine) {
            let disabled = profile.tuning(&machine);
            assert_eq!(disabled.memory_plan.i2p_bytes, 0);
            for (choice, expected) in [
                (
                    I2pMemory::Automatic,
                    u64::from(disabled.i2p.memory_mib) * MIB,
                ),
                (I2pMemory::Manual(64), 64 * MIB),
                (I2pMemory::Manual(512), 512 * MIB),
            ] {
                let tuning = profile.tuning_with_i2p(&machine, choice);
                let plan = tuning.memory_plan;
                assert_eq!(tuning.i2p, disabled.i2p);
                assert_eq!(plan.i2p_bytes, expected);
                assert_eq!(
                    plan.counted_bytes(),
                    disabled.memory_plan.counted_bytes() + expected
                );
                assert!(plan.fitted_bytes() <= disabled.memory_plan.fitted_bytes());
                if plan.planned_bytes() > plan.limit_bytes() {
                    assert_eq!(plan.archive_bytes, ARCHIVE_FLOOR_BYTES);
                    assert_eq!(plan.repair_bytes, REPAIR_FLOOR_BYTES);
                }
            }
        }
    }
}

#[test]
fn a_small_pod_can_fund_the_router_and_both_repairs_at_their_floor() {
    use crate::runtime::hardware_profile::I2pMemory;

    let pod = host(4, 8 * GIB, Some(1536 * MIB), StorageClass::Ssd);
    let plan = HardwareProfile::Efficient
        .tuning_with_i2p(&pod, I2pMemory::Automatic)
        .memory_plan;
    assert_eq!(plan.i2p_bytes, 64 * MIB);
    assert_eq!(plan.repair_slots, 2);
    assert_eq!(plan.repair_bytes, REPAIR_FLOOR_BYTES);
    assert!(plan.archive_bytes > ARCHIVE_FLOOR_BYTES);
    assert!(plan.planned_bytes() <= plan.limit_bytes(), "{plan:?}");
}

// The plan the release before the router made, with WebRTC off, on four
// machines: two that fit whole, one whose limits shrink together and one
// that stops at the floors. Each value follows from that release's backlog
// tiers, ceilings and shares.
#[test]
fn with_the_router_off_the_plan_is_the_released_fit() {
    let cases = [
        // A 1792 MiB pod on an 8 GiB board: shrinks by room / wanted.
        (
            host(4, 8 * GIB, Some(1792 * MIB), StorageClass::Ssd),
            1792 * MIB,
            (512 * MIB, 256 * MIB, 128 * MIB, 2, Some(256 * MIB)),
            (
                156_587_349,
                224 * MIB,
                112 * MIB,
                56 * MIB,
                245_133_767,
                122_566_883,
                61_283_441,
            ),
        ),
        // A 768 MiB pod: every fitted limit stops at its floor.
        (
            host(2, 8 * GIB, Some(768 * MIB), StorageClass::Ssd),
            768 * MIB,
            (512 * MIB, 256 * MIB, 128 * MIB, 2, Some(256 * MIB)),
            (
                128 * MIB,
                128 * MIB,
                64 * MIB,
                24 * MIB,
                128 * MIB,
                64 * MIB,
                32 * MIB,
            ),
        ),
        // An 8 GiB host: everything fits as asked.
        (
            host(8, 8 * GIB, None, StorageClass::Ssd),
            8 * GIB,
            (GIB, GIB, 512 * MIB, 2, None),
            (
                432 * MIB,
                512 * MIB,
                512 * MIB,
                128 * MIB,
                GIB,
                GIB,
                512 * MIB,
            ),
        ),
        // A 64 GiB host: the decode backlog is a twelfth of free memory.
        (
            host(16, 64 * GIB, None, StorageClass::Ssd),
            64 * GIB,
            (4 * GIB, 4 * GIB, GIB, 4, None),
            (
                2_863_311_530,
                4 * GIB,
                GIB,
                256 * MIB,
                4 * GIB,
                4 * GIB,
                GIB,
            ),
        ),
    ];
    for (machine, memory, (archive, window, repair, slots, holds_cap), expected) in cases {
        let asked = Asked {
            archive_bytes: archive,
            window_bytes: window,
            repair_bytes: repair,
            repair_slots: slots,
            holds_cap_bytes: holds_cap,
            i2p_bytes: 0,
        };
        let (decode, waiting, holds, nntp, archive, window, repair) = expected;
        assert_eq!(
            MemoryPlan::fit(&machine, memory, asked),
            MemoryPlan {
                memory_bytes: memory,
                decode_backlog_bytes: decode,
                waiting_for_disk_bytes: waiting,
                holds_resident_bytes: holds,
                nntp_read_bytes: nntp,
                i2p_bytes: 0,
                archive_bytes: archive,
                window_bytes: window,
                repair_bytes: repair,
                repair_slots: slots,
            },
            "{:?}",
            machine.memory
        );
    }
}
