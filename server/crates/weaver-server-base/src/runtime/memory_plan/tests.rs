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
    let tuning = HardwareProfile::Efficient.tuning(&pod, true);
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
            let plan = profile.tuning(&machine, true).memory_plan;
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
            let plan = profile.tuning(&machine, true).memory_plan;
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
            let tuning = profile.tuning(&machine, true);
            let named = profile.tuning(&host(16, 1024 * GIB, None, StorageClass::Ssd), true);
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
                let tuning = profile.tuning(&machine, true);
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
                profile.tuning(&machine, true).repair_memory_bytes,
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
        let tuning = profile.tuning(&machine, true);
        let share = tuning.par3_memory.of(memory_gib * GIB);
        assert!(
            tuning.repair_memory_bytes < share,
            "{profile:?} at {memory_gib} GiB"
        );
        assert!(tuning.repair_memory_bytes >= 32 * MIB);
    }
}

#[test]
fn webrtc_capacity_is_included_once_across_all_routes() {
    for (cores, mib) in [(1, 512), (2, 1792), (8, 8192)] {
        let pod = host(cores, 16 * GIB, Some(mib * MIB), StorageClass::Ssd);
        let plan = HardwareProfile::recommended(&pod)
            .tuning(&pod, true)
            .memory_plan;
        let other = plan.decode_backlog_bytes
            + plan.waiting_for_disk_bytes
            + plan.holds_resident_bytes
            + plan.nntp_read_bytes;
        assert!(
            plan.counted_bytes() > other,
            "missing WebRTC allowance for {mib} MiB"
        );
        assert_eq!(plan.counted_bytes() - other, plan.webrtc.bytes());
        assert!(plan.webrtc.bytes() <= (mib / 16 + 8) * MIB);
        assert_eq!(plan.webrtc.handshakes, cores * (2 << 20));
        assert!(plan.webrtc.window >= plan.webrtc.handshakes);
        assert_eq!(
            plan.webrtc,
            HardwareProfile::Efficient
                .tuning(&pod, true)
                .memory_plan
                .webrtc
        );
    }
}

// With WebRTC off the plan counts none of its memory, keeps its sizes, and
// gives the room to the fitted limits.
#[test]
fn webrtc_off_counts_no_webrtc_memory() {
    for (cores, mib) in [(1, 512), (2, 1792), (8, 8192)] {
        let pod = host(cores, 16 * GIB, Some(mib * MIB), StorageClass::Ssd);
        let asked = Asked {
            archive_bytes: 2 * GIB,
            window_bytes: GIB,
            repair_bytes: GIB,
            repair_slots: 2,
            holds_cap_bytes: None,
        };
        let on = MemoryPlan::fit(&pod, mib * MIB, asked, true);
        let off = MemoryPlan::fit(&pod, mib * MIB, asked, false);
        assert!(on.webrtc_counted);
        assert!(!off.webrtc_counted);
        assert_eq!(off.webrtc, on.webrtc);
        assert_eq!(on.counted_bytes() - off.counted_bytes(), on.webrtc.bytes());
        assert!(off.fitted_bytes() >= on.fitted_bytes(), "{mib} MiB");
    }
}

// A profile's tuning with WebRTC off counts none of its memory and gives the
// room to the fitted limits; on a host where the plan shrinks them, at least
// one grows. Everything the plan does not fit stays the same.
#[test]
fn tuning_with_webrtc_off_gives_its_room_to_the_other_budgets() {
    let pod = host(2, 16 * GIB, Some(1792 * MIB), StorageClass::Ssd);
    let mut grew = false;
    for profile in HardwareProfile::available(&pod) {
        let on = profile.tuning(&pod, true);
        let off = profile.tuning(&pod, false);
        assert!(!off.memory_plan.webrtc_counted);
        assert_eq!(
            on.memory_plan.counted_bytes() - off.memory_plan.counted_bytes(),
            on.memory_plan.webrtc.bytes()
        );
        assert_eq!(off.memory_plan.webrtc, on.memory_plan.webrtc);
        assert!(off.sevenz_decode_memory_bytes >= on.sevenz_decode_memory_bytes);
        assert!(off.repair_memory_bytes >= on.repair_memory_bytes);
        assert!(off.decode_window_bytes >= on.decode_window_bytes);
        grew |= off.memory_plan.fitted_bytes() > on.memory_plan.fitted_bytes();
        assert_eq!(off.extract_threads, on.extract_threads);
        assert_eq!(off.decode_threads, on.decode_threads);
    }
    assert!(grew);
}

// The plan counts the holds' resident limit the pipeline derives, and the
// NNTP budget the engine sizes from the same memory.
#[test]
fn the_plan_counts_the_limits_sized_elsewhere_as_they_are() {
    let pod = host(4, 8 * GIB, Some(1792 * MIB), StorageClass::Hdd);
    let plan = HardwareProfile::Efficient.tuning(&pod, true).memory_plan;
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
