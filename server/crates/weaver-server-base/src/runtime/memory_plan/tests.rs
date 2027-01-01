// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::runtime::hardware_profile::{ProfileTuning, Reservations};
use crate::runtime::system_profile::*;

use super::*;

const GIB: u64 = 1024 * MIB;

// A host with `cores` cores and `memory_bytes` of RAM, half of it free, in a
// container limited to `limit_bytes` when there is one.
fn host(
    cores: usize,
    memory_bytes: u64,
    limit_bytes: Option<u64>,
    storage: StorageKind,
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

const STORAGE: [StorageKind; 4] = [
    StorageKind::Solid,
    StorageKind::Rotational,
    StorageKind::Network,
    StorageKind::Unknown,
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
    let pod = host(4, 8 * GIB, Some(1792 * MIB), StorageKind::Unknown);
    assert_eq!(
        HardwareProfile::recommended(&pod),
        HardwareProfile::Efficient
    );
    let tuning = HardwareProfile::Efficient.tuning(&pod, Reservations::webrtc(true));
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
            let plan = profile
                .tuning(&machine, Reservations::webrtc(true))
                .memory_plan;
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
            let plan = profile
                .tuning(&machine, Reservations::webrtc(true))
                .memory_plan;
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
            let tuning = profile.tuning(&machine, Reservations::webrtc(true));
            let named = profile.tuning(
                &host(16, 1024 * GIB, None, StorageKind::Solid),
                Reservations::webrtc(true),
            );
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
                let tuning = profile.tuning(&machine, Reservations::webrtc(true));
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
        let machine = host(8, memory_gib * GIB, None, StorageKind::Solid);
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
                profile
                    .tuning(&machine, Reservations::webrtc(true))
                    .repair_memory_bytes,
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
        let machine = host(8, memory_gib * GIB, None, StorageKind::Solid);
        let tuning = profile.tuning(&machine, Reservations::webrtc(true));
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
        let pod = host(cores, 16 * GIB, Some(mib * MIB), StorageKind::Solid);
        let plan = HardwareProfile::recommended(&pod)
            .tuning(&pod, Reservations::webrtc(true))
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
                .tuning(&pod, Reservations::webrtc(true))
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
        let pod = host(cores, 16 * GIB, Some(mib * MIB), StorageKind::Solid);
        let asked = Asked {
            archive_bytes: 2 * GIB,
            window_bytes: GIB,
            repair_bytes: GIB,
            repair_slots: 2,
            holds_cap_bytes: None,
            i2p_bytes: 0,
            webrtc: true,
        };
        let on = MemoryPlan::fit(&pod, mib * MIB, asked, None);
        let off = MemoryPlan::fit(
            &pod,
            mib * MIB,
            Asked {
                webrtc: false,
                ..asked
            },
            None,
        );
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
    let pod = host(2, 16 * GIB, Some(1792 * MIB), StorageKind::Solid);
    let mut grew = false;
    for profile in HardwareProfile::available(&pod) {
        let on = profile.tuning(&pod, Reservations::webrtc(true));
        let off = profile.tuning(&pod, Reservations::webrtc(false));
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
    let pod = host(4, 8 * GIB, Some(1792 * MIB), StorageKind::Rotational);
    let plan = HardwareProfile::Efficient
        .tuning(&pod, Reservations::webrtc(true))
        .memory_plan;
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
    let write = backlog_sizing::write_backlog_bytes(&StorageKind::Rotational, ceiling, base) as u64;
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

// The router's ceiling is fitted with the other fitted limits: where
// everything fits it is what the choice asks; where it does not, it
// shrinks with them, never under its floor or above any ask, and the plan
// stays within half of memory unless every fitted limit stands at its
// floor.
#[test]
fn the_router_ceiling_is_fitted_with_the_others() {
    use crate::runtime::hardware_profile::I2pMemory;

    for machine in machines() {
        for profile in HardwareProfile::available(&machine) {
            let disabled = profile.tuning(&machine, Reservations::default());
            assert_eq!(disabled.memory_plan.i2p_bytes, 0);
            for choice in [
                I2pMemory::Automatic,
                I2pMemory::Manual(64),
                I2pMemory::Manual(512),
                I2pMemory::Manual(2048),
            ] {
                let tuning = profile.tuning(&machine, Reservations::default().with_i2p(choice));
                let plan = tuning.memory_plan;
                let asked = choice.bytes(disabled.i2p);
                assert_eq!(tuning.i2p_memory, choice);
                assert!(plan.i2p_bytes <= asked, "{plan:?}");
                assert!(plan.i2p_bytes >= I2P_FLOOR_BYTES, "{plan:?}");
                assert_eq!(plan.i2p_bytes % MIB, 0);
                assert_eq!(
                    u64::from(tuning.i2p.ceiling_mib((asked / MIB) as u32)) * MIB,
                    plan.i2p_bytes
                );
                assert_eq!(tuning.i2p.profile_mib, disabled.i2p.profile_mib);
                assert!(tuning.i2p.memory_mib <= disabled.i2p.memory_mib);
                assert!(tuning.i2p.workers <= disabled.i2p.workers);
                assert!(tuning.i2p.links <= disabled.i2p.links);
                assert!(tuning.i2p.udp_links <= disabled.i2p.udp_links);
                assert!(tuning.i2p.addresses <= disabled.i2p.addresses);
                assert_eq!(plan.counted_bytes(), disabled.memory_plan.counted_bytes());
                assert!(plan.archive_bytes <= disabled.memory_plan.archive_bytes);
                assert!(plan.window_bytes <= disabled.memory_plan.window_bytes);
                assert!(plan.repair_bytes <= disabled.memory_plan.repair_bytes);
                assert!(plan.archive_bytes >= ARCHIVE_FLOOR_BYTES);
                assert!(plan.window_bytes >= WINDOW_FLOOR_BYTES);
                assert!(plan.repair_bytes >= REPAIR_FLOOR_BYTES);
                let every_floor = (plan.archive_bytes, plan.repair_bytes, plan.i2p_bytes)
                    == (ARCHIVE_FLOOR_BYTES, REPAIR_FLOOR_BYTES, I2P_FLOOR_BYTES);
                assert!(
                    plan.planned_bytes() <= plan.limit_bytes() || every_floor,
                    "{profile:?} {choice:?} on {:?}: {plan:?}",
                    machine.memory
                );
            }
        }
    }
}

// On a large machine every profile's router gets what it asks, the
// automatic ask and a manual one alike, and the other fitted limits keep
// theirs.
#[test]
fn a_large_machine_gives_the_router_its_ask() {
    use crate::runtime::hardware_profile::I2pMemory;

    let machine = host(16, 64 * GIB, None, StorageKind::Solid);
    for profile in HardwareProfile::ALL {
        let disabled = profile.tuning(&machine, Reservations::default());
        let automatic = profile.tuning(
            &machine,
            Reservations::default().with_i2p(I2pMemory::Automatic),
        );
        assert_eq!(
            automatic.memory_plan.i2p_bytes,
            u64::from(disabled.i2p.profile_mib) * MIB
        );
        let manual = profile.tuning(
            &machine,
            Reservations::default().with_i2p(I2pMemory::Manual(1024)),
        );
        assert_eq!(manual.memory_plan.i2p_bytes, 1024 * MIB);
        assert_eq!(manual.i2p.ceiling_mib(1024), 1024);
        for tuning in [automatic, manual] {
            assert_eq!(tuning.i2p, disabled.i2p);
            assert_eq!(tuning.i2p.held_mib, None);
            assert_eq!(
                tuning.memory_plan.archive_bytes,
                disabled.memory_plan.archive_bytes
            );
            assert_eq!(
                tuning.memory_plan.window_bytes,
                disabled.memory_plan.window_bytes
            );
            assert_eq!(
                tuning.memory_plan.repair_bytes,
                disabled.memory_plan.repair_bytes
            );
        }
    }
}

// On 1 GiB and 2 GiB the router does not fit beside the others. On 2 GiB
// a 512 MiB router shrinks together with the archive allowance, its window
// and the repairs, each below its ask and above its floor, within half of
// memory; a 2048 MiB one holds the others at their floors and takes the
// rest. On 1 GiB the floors alone pass half, the router off as well, so
// every fitted limit stands at its floor.
#[test]
fn on_a_small_machine_the_router_shrinks_with_the_others() {
    use crate::runtime::hardware_profile::I2pMemory;

    // Efficient asks these on 2 GiB: its archive allowance and window, and
    // a sixteenth of memory for each repair.
    let (archive, window, repair) = (512 * MIB, 256 * MIB, 2 * GIB / 16);
    for (memory_gib, mib) in [(1, 512), (1, 2048), (2, 512), (2, 2048)] {
        let machine = host(4, memory_gib * GIB, None, StorageKind::Solid);
        let disabled = HardwareProfile::Efficient.tuning(&machine, Reservations::default());
        let tuning = HardwareProfile::Efficient.tuning(
            &machine,
            Reservations::default().with_i2p(I2pMemory::Manual(mib)),
        );
        let plan = tuning.memory_plan;
        let floors = (ARCHIVE_FLOOR_BYTES, WINDOW_FLOOR_BYTES, REPAIR_FLOOR_BYTES);
        let fitted = (plan.archive_bytes, plan.window_bytes, plan.repair_bytes);
        assert_eq!(tuning.i2p.held_mib, Some((plan.i2p_bytes / MIB) as u32));
        assert!(plan.i2p_bytes < u64::from(mib) * MIB, "{plan:?}");
        assert!(plan.i2p_bytes >= I2P_FLOOR_BYTES, "{plan:?}");
        match (memory_gib, mib) {
            (1, _) => {
                assert!(disabled.memory_plan.planned_bytes() > disabled.memory_plan.limit_bytes());
                assert_eq!(fitted, floors, "{plan:?}");
                assert_eq!(plan.i2p_bytes, I2P_FLOOR_BYTES);
            }
            (_, 512) => {
                assert!(plan.planned_bytes() <= plan.limit_bytes(), "{plan:?}");
                assert!(fitted.0 > floors.0 && fitted.0 < archive, "{plan:?}");
                assert!(fitted.1 > floors.1 && fitted.1 < window, "{plan:?}");
                assert!(fitted.2 > floors.2 && fitted.2 < repair, "{plan:?}");
                assert!(plan.i2p_bytes > I2P_FLOOR_BYTES, "{plan:?}");
            }
            _ => {
                assert!(plan.planned_bytes() <= plan.limit_bytes(), "{plan:?}");
                assert_eq!(fitted, floors, "{plan:?}");
                assert!(plan.i2p_bytes > I2P_FLOOR_BYTES, "{plan:?}");
            }
        }
    }
}

// With the router disabled nothing is fitted for it and its limits are
// the profile's own, on every machine and profile.
// `with_the_router_off_the_plan_is_the_released_fit` pins the plan's values.
#[test]
fn a_disabled_router_leaves_the_plan_as_it_was() {
    use crate::runtime::hardware_profile::I2pMemory;

    for machine in machines() {
        for profile in HardwareProfile::available(&machine) {
            let disabled = profile.tuning(
                &machine,
                Reservations::default().with_i2p(I2pMemory::Disabled),
            );
            assert_eq!(disabled, profile.tuning(&machine, Reservations::default()));
            assert_eq!(disabled.memory_plan.i2p_bytes, 0);
            assert_eq!(disabled.i2p.held_mib, None);
            assert_eq!(disabled.i2p.memory_mib, disabled.i2p.profile_mib);
        }
    }
}

#[test]
fn a_small_pod_can_fund_the_router_and_both_repairs_at_their_floor() {
    use crate::runtime::hardware_profile::I2pMemory;

    let pod = host(4, 8 * GIB, Some(1536 * MIB), StorageKind::Solid);
    let plan = HardwareProfile::Efficient
        .tuning(&pod, Reservations::default().with_i2p(I2pMemory::Automatic))
        .memory_plan;
    assert_eq!(plan.i2p_bytes, 64 * MIB);
    assert_eq!(plan.repair_slots, 2);
    assert!(plan.repair_bytes >= REPAIR_FLOOR_BYTES);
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
            host(4, 8 * GIB, Some(1792 * MIB), StorageKind::Solid),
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
            host(2, 8 * GIB, Some(768 * MIB), StorageKind::Solid),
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
            host(8, 8 * GIB, None, StorageKind::Solid),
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
            host(16, 64 * GIB, None, StorageKind::Solid),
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
            // WebRTC off: its sizes are kept and none of its memory is counted.
            webrtc: false,
        };
        let (decode, waiting, holds, nntp, archive, window, repair) = expected;
        let plan = MemoryPlan::fit(&machine, memory, asked, None);
        assert_eq!(
            plan,
            MemoryPlan {
                memory_bytes: memory,
                limit: memory / 2,
                decode_backlog_bytes: decode,
                waiting_for_disk_bytes: waiting,
                holds_resident_bytes: holds,
                nntp_read_bytes: nntp,
                webrtc: plan.webrtc,
                webrtc_counted: false,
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

// Every limit the profiles, the plan and the backlogs give on a grid of
// machines, one line for each machine, profile and reservation.
fn sized_machines() -> String {
    use crate::runtime::hardware_profile::I2pMemory;
    use std::fmt::Write;

    let mut out = String::new();
    let machines = [512, 768, 1024, 1792, 3072, 8192]
        .map(|limit_mib| host(4, 16 * GIB, Some(limit_mib * MIB), StorageKind::Solid))
        .into_iter()
        .chain(
            [1, 2, 3, 4, 8, 16, 32, 128]
                .map(|memory_gib| host(8, memory_gib * GIB, None, StorageKind::Solid)),
        );
    for machine in machines {
        let memory = HardwareProfile::effective_memory_bytes(&machine);
        for profile in HardwareProfile::available(&machine) {
            for (webrtc, i2p) in [
                (true, I2pMemory::Disabled),
                (false, I2pMemory::Disabled),
                (true, I2pMemory::Automatic),
            ] {
                let tuning = profile.tuning(&machine, Reservations::webrtc(webrtc).with_i2p(i2p));
                let plan = tuning.memory_plan;
                writeln!(
                    out,
                    "{} {} {webrtc} {i2p:?}: limit {} planned {} decode {} disk {} holds {} nntp {} \
                     webrtc {}/{}/{}/{} i2p {} archive {} window {} repair {}x{} \
                     extraction {} downloads {:?} cap {:?}",
                    memory / MIB,
                    profile.as_str(),
                    plan.limit_bytes(),
                    plan.planned_bytes(),
                    plan.decode_backlog_bytes,
                    plan.waiting_for_disk_bytes,
                    plan.holds_resident_bytes,
                    plan.nntp_read_bytes,
                    plan.webrtc.packets,
                    plan.webrtc.window,
                    plan.webrtc.handshakes,
                    plan.webrtc.signalling,
                    plan.i2p_bytes,
                    plan.archive_bytes,
                    plan.window_bytes,
                    plan.repair_slots,
                    plan.repair_bytes,
                    tuning.extraction_memory_bytes,
                    tuning.max_concurrent_downloads_cap,
                    tuning.direct_store_resident_default_cap_bytes,
                )
                .unwrap();
            }
        }
        let sizing = BacklogSizing::for_runtime_memory(
            machine.memory.available_bytes,
            machine.memory.cgroup_limit,
        );
        let ceiling = backlog_sizing::backlog_memory_ceiling_bytes(&machine);
        for class in STORAGE {
            let write = backlog_sizing::write_backlog_bytes(&class, ceiling, sizing.base_bytes);
            let decode = backlog_sizing::decode_backlog_bytes(ceiling, sizing.base_bytes, write);
            // As that release named them.
            let named = match class {
                StorageKind::Solid => "Ssd",
                StorageKind::Rotational => "Hdd",
                StorageKind::Network => "Network",
                StorageKind::Unknown => "Unknown",
            };
            writeln!(
                out,
                "{} {named}: write {write} decode {decode}",
                memory / MIB
            )
            .unwrap();
        }
    }
    out
}

// The limits on every platform but Android are the ones 0.18.2 gave: the
// file holds what that release's code printed for the same machines.
#[test]
fn off_android_every_limit_is_the_released_one() {
    let released = include_str!("released_limits.txt");
    for (now, then) in sized_machines().lines().zip(released.lines()) {
        assert_eq!(now, then);
    }
    assert_eq!(sized_machines(), released);
}

// The Android plan on a device with `memory_mib` installed, half of it free,
// in the order the test below lists the figures.
fn android_tuning(memory_mib: u64, reservations: Reservations) -> ProfileTuning {
    let device = host(4, memory_mib * MIB, None, StorageKind::Unknown);
    HardwareProfile::Efficient.tuning_on(&device, reservations, true)
}

// What Weaver plans on Android with WebRTC on and no embedded router. Every
// size is in whole MiB, rounded down.
#[test]
fn the_android_plan_at_two_three_four_and_eight_gibibytes() {
    struct Expected {
        memory_mib: u64,
        limit: u64,
        planned: u64,
        share: u64,
        archive: u64,
        window: u64,
        repair: u64,
        slots: usize,
    }
    for expected in [
        Expected {
            memory_mib: 2048,
            limit: 341,
            planned: 341,
            share: 32,
            archive: 153,
            window: 76,
            repair: 38,
            slots: 1,
        },
        // What a 3 GB Shield reports.
        Expected {
            memory_mib: 2950,
            limit: 491,
            planned: 491,
            share: 46,
            archive: 240,
            window: 120,
            repair: 60,
            slots: 1,
        },
        Expected {
            memory_mib: 3072,
            limit: 512,
            planned: 512,
            share: 48,
            archive: 252,
            window: 126,
            repair: 63,
            slots: 1,
        },
        Expected {
            memory_mib: 4096,
            limit: 682,
            planned: 682,
            share: 64,
            archive: 291,
            window: 145,
            repair: 72,
            slots: 2,
        },
        Expected {
            memory_mib: 8192,
            limit: 1024,
            planned: 1023,
            share: 128,
            archive: 391,
            window: 195,
            repair: 97,
            slots: 2,
        },
    ] {
        let tuning = android_tuning(expected.memory_mib, Reservations::webrtc(true));
        let plan = tuning.memory_plan;
        let at = expected.memory_mib;
        assert_eq!(plan.limit_bytes() / MIB, expected.limit, "{at}: {plan:?}");
        assert_eq!(
            plan.planned_bytes() / MIB,
            expected.planned,
            "{at}: {plan:?}"
        );
        assert!(plan.planned_bytes() <= plan.limit_bytes(), "{at}: {plan:?}");
        assert!(!plan.at_floor(), "{at}: {plan:?}");
        for share in [
            plan.decode_backlog_bytes,
            plan.waiting_for_disk_bytes,
            plan.holds_resident_bytes,
        ] {
            assert_eq!(share / MIB, expected.share, "{at}: {plan:?}");
        }
        assert_eq!(plan.nntp_read_bytes, 16 * MIB, "{at}");
        assert_eq!(plan.webrtc.bytes(), 33 * MIB, "{at}");
        assert!(plan.webrtc.window >= plan.webrtc.handshakes);
        assert_eq!(plan.archive_bytes / MIB, expected.archive, "{at}: {plan:?}");
        assert_eq!(plan.window_bytes / MIB, expected.window, "{at}: {plan:?}");
        assert_eq!(plan.repair_bytes / MIB, expected.repair, "{at}: {plan:?}");
        assert_eq!(plan.repair_slots, expected.slots, "{at}");

        // The limits the rest of the process takes are the ones planned.
        assert_eq!(tuning.max_concurrent_extractions, expected.slots, "{at}");
        assert_eq!(tuning.extraction_memory_bytes, 64 * MIB, "{at}");
        assert_eq!(
            holds_resident_default_bytes(
                Some(at * MIB),
                tuning.direct_store_resident_default_cap_bytes
            ),
            plan.holds_resident_bytes,
            "{at}"
        );
        assert_eq!(tuning.sevenz_decode_memory_bytes, plan.archive_bytes);
        assert_eq!(tuning.repair_memory_bytes, plan.repair_bytes);
    }
}

// On Android the plan stays within its limit, or stands at its floors, from
// 1 GiB up, with the router on or off; no figure passes its cap.
#[test]
fn every_android_plan_holds_its_limit_or_its_floors() {
    use crate::runtime::hardware_profile::I2pMemory;
    for memory_mib in [1024, 1536, 2048, 2950, 3072, 4096, 6144, 8192, 16384] {
        for i2p in [I2pMemory::Disabled, I2pMemory::Automatic] {
            for webrtc in [false, true] {
                let plan = android_tuning(memory_mib, Reservations::webrtc(webrtc).with_i2p(i2p))
                    .memory_plan;
                assert!(
                    plan.planned_bytes() <= plan.limit_bytes() || plan.at_floor(),
                    "{memory_mib} {i2p:?}: {plan:?}"
                );
                assert!(plan.limit_bytes() <= GIB);
                assert!(plan.nntp_read_bytes <= 16 * MIB);
                assert!((24 * MIB..=128 * MIB).contains(&plan.decode_backlog_bytes));
            }
        }
    }
}

// A device short of free memory takes an eighth of what is free as its
// share, never under 24 MiB.
#[test]
fn the_android_share_follows_free_memory() {
    let mut device = host(4, 4 * GIB, None, StorageKind::Unknown);
    for (free_mib, share_mib) in [(2048, 64), (400, 50), (100, 24)] {
        device.memory.available_bytes = free_mib * MIB;
        let own = AndroidMemory::on(&device, true).unwrap();
        assert_eq!(own.share_bytes, share_mib * MIB, "{free_mib} MiB free");
    }
}

// Two extractions run at once from 4 GiB of installed memory.
#[test]
fn android_runs_a_second_extraction_on_a_device_sold_as_four_gigabytes() {
    for (memory_bytes, slots) in [(7 * GIB / 2 - 1, 1), (7 * GIB / 2, 2), (4 * GIB, 2)] {
        let device = host(4, memory_bytes, None, StorageKind::Unknown);
        let own = AndroidMemory::on(&device, true).unwrap();
        assert_eq!(own.extraction_slots, slots);
    }
}

// The NNTP pool is sized on the memory the plan counts it on, which only
// Android holds down.
#[test]
fn the_nntp_buffers_are_sized_on_what_the_plan_counts() {
    let device = host(4, 8 * GIB, None, StorageKind::Unknown);
    let sizing = nntp_sizing_memory_bytes_on(&device.memory, true);
    assert_eq!(nntp_read_budget_bytes(sizing), 16 * MIB);
    assert_eq!(nntp_sizing_memory_bytes_on(&device.memory, false), 4 * GIB);
    let pod = host(4, 8 * GIB, Some(GIB), StorageKind::Unknown);
    assert_eq!(nntp_sizing_memory_bytes_on(&pod.memory, false), GIB);
}
