// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::runtime::system_profile::*;

use super::*;

#[test]
fn android_only_allows_efficient_even_on_large_devices() {
    let probe = machine(16, 64);
    assert_eq!(
        HardwareProfile::available_on(&probe, true),
        [HardwareProfile::Efficient]
    );
    for profile in HardwareProfile::ALL {
        assert_eq!(
            profile.requirement_on(&probe, true).is_none(),
            profile == HardwareProfile::Efficient
        );
    }
}

// A machine with `cores` physical cores and `memory_gib` of RAM. Disk plays no
// part in the profile decision, so it stays fixed.
fn machine(cores: usize, memory_gib: u64) -> SystemProfile {
    SystemProfile {
        cpu: CpuProfile {
            physical_cores: cores,
            logical_cores: cores * 2,
            simd: SimdSupport::default(),
            cgroup_limit: None,
        },
        memory: MemoryProfile {
            total_bytes: memory_gib * GIB,
            available_bytes: memory_gib * GIB / 2,
            cgroup_limit: None,
            guessed: false,
        },
        disk: DiskProfile {
            storage_class: StorageKind::Solid,
            filesystem: FilesystemType::Ext4,
            sequential_write_mbps: 2000.0,
            random_read_iops: 50000.0,
            same_filesystem: true,
        },
    }
}

#[test]
fn a_four_core_eight_gibibyte_board_stops_at_balanced() {
    let pi = machine(4, 8);
    assert_eq!(
        HardwareProfile::available(&pi),
        vec![HardwareProfile::Efficient, HardwareProfile::Balanced]
    );
    assert_eq!(HardwareProfile::recommended(&pi), HardwareProfile::Balanced);
    let unmet = HardwareProfile::Performance
        .unmet_requirement(&pi)
        .expect("performance is out of reach here")
        .to_string();
    assert!(unmet.contains("16 GiB"), "{unmet}");
    assert!(unmet.contains("8 GiB"), "{unmet}");
}

#[test]
fn a_small_machine_is_offered_nothing_to_choose() {
    let small = machine(2, 2);
    assert_eq!(
        HardwareProfile::available(&small),
        vec![HardwareProfile::Efficient]
    );
    assert_eq!(
        HardwareProfile::recommended(&small),
        HardwareProfile::Efficient
    );
    assert!(
        HardwareProfile::Balanced
            .unmet_requirement(&small)
            .is_some()
    );
}

#[test]
fn a_large_machine_is_recommended_performance() {
    let large = machine(16, 32);
    assert_eq!(HardwareProfile::available(&large), HardwareProfile::ALL);
    assert_eq!(
        HardwareProfile::recommended(&large),
        HardwareProfile::Performance
    );
    for profile in HardwareProfile::ALL {
        assert_eq!(profile.unmet_requirement(&large), None);
    }
}

#[test]
fn a_container_is_held_to_its_quota_not_the_host() {
    let mut boxed = machine(16, 32);
    boxed.cpu.cgroup_limit = Some(2.5);
    boxed.memory.cgroup_limit = Some(2 * GIB);
    assert_eq!(HardwareProfile::effective_cores(&boxed), 2);
    assert_eq!(HardwareProfile::effective_memory_bytes(&boxed), 2 * GIB);
    assert_eq!(
        HardwareProfile::available(&boxed),
        vec![HardwareProfile::Efficient]
    );

    // Cores alone are enough to hold a machine back, even with memory to spare.
    let mut cpu_bound = machine(16, 32);
    cpu_bound.cpu.cgroup_limit = Some(4.0);
    assert_eq!(
        HardwareProfile::available(&cpu_bound),
        vec![HardwareProfile::Efficient, HardwareProfile::Balanced]
    );
}

// A cpuset or affinity mask narrows the CPUs a process may use without any
// quota, while the physical count is still read host-wide.
#[test]
fn a_process_pinned_to_two_cpus_is_held_to_them_without_a_quota() {
    let mut pinned = machine(16, 32);
    pinned.cpu.logical_cores = 2;
    assert_eq!(HardwareProfile::effective_cores(&pinned), 2);
    assert_eq!(
        HardwareProfile::available(&pinned),
        vec![HardwareProfile::Efficient]
    );
    let tuning = HardwareProfile::Efficient.tuning(&pinned, Reservations::webrtc(true));
    assert_eq!(tuning.decode_threads, 2);
    assert_eq!(tuning.extract_threads, 1);
}

#[test]
fn a_fractional_quota_below_one_core_still_leaves_a_thread() {
    let mut sliver = machine(8, 8);
    sliver.cpu.cgroup_limit = Some(0.5);
    assert_eq!(HardwareProfile::effective_cores(&sliver), 1);
    let tuning = HardwareProfile::Efficient.tuning(&sliver, Reservations::webrtc(true));
    assert_eq!(tuning.extract_threads, 1);
}

#[test]
fn each_profile_decides_its_own_limits() {
    let large = machine(16, 32);

    let efficient = HardwareProfile::Efficient.tuning(&large, Reservations::webrtc(true));
    assert_eq!(efficient.sevenz_decode_memory_bytes, 512 * MIB);
    assert_eq!(efficient.decode_window_bytes, 256 * MIB);
    assert_eq!(efficient.extraction_memory_bytes, 8 * GIB);
    assert_eq!(efficient.decode_threads, 2);
    assert_eq!(efficient.extract_threads, 4);
    assert_eq!(efficient.max_concurrent_downloads_cap, Some(10));
    assert_eq!(efficient.wireguard_usenet_receive_bytes, 256 * 1024);

    let balanced = HardwareProfile::Balanced.tuning(&large, Reservations::webrtc(true));
    assert_eq!(balanced.sevenz_decode_memory_bytes, GIB);
    assert_eq!(balanced.decode_window_bytes, GIB);
    assert_eq!(balanced.extraction_memory_bytes, 16 * GIB);
    assert_eq!(balanced.decode_threads, 4);
    assert_eq!(balanced.extract_threads, 8);
    assert_eq!(balanced.max_concurrent_downloads_cap, None);
    assert_eq!(balanced.wireguard_usenet_receive_bytes, 1024 * 1024);

    let performance = HardwareProfile::Performance.tuning(&large, Reservations::webrtc(true));
    assert_eq!(performance.sevenz_decode_memory_bytes, 4 * GIB);
    assert_eq!(performance.decode_window_bytes, 4 * GIB);
    assert_eq!(performance.extraction_memory_bytes, 16 * GIB);
    assert_eq!(performance.decode_threads, 16);
    assert_eq!(performance.extract_threads, 8);
    assert_eq!(performance.max_concurrent_downloads_cap, None);
    assert_eq!(performance.wireguard_usenet_receive_bytes, 2 * 1024 * 1024);
}

// On every profile the tunnel gives a usenet socket the receive buffer the
// profile names, unclamped, beside the 64 KiB send buffer.
#[test]
fn a_usenet_socket_gets_its_profiles_receive_buffer_whole() {
    let large = machine(16, 32);
    for profile in [
        HardwareProfile::Efficient,
        HardwareProfile::Balanced,
        HardwareProfile::Performance,
    ] {
        let receive = profile
            .tuning(&large, Reservations::webrtc(true))
            .wireguard_usenet_receive_bytes;
        let buffers = weaver_tunnel::wireguard::TcpBuffers::new(
            receive,
            weaver_tunnel::pipe::USENET_SEND_BYTES,
        );
        assert_eq!(buffers.receive(), receive, "{profile:?}");
        assert_eq!(
            buffers.send(),
            weaver_tunnel::pipe::USENET_SEND_BYTES,
            "{profile:?}"
        );
    }
}

// Every profile lends a window over the ceiling from scratch; where the
// scratch is refused, only the efficient profile fails it, the others go to
// RAM.
#[test]
fn only_the_efficient_profile_fails_a_window_the_scratch_refused() {
    for probe in [machine(4, 8), machine(16, 64)] {
        assert_eq!(
            HardwareProfile::Efficient
                .tuning(&probe, Reservations::webrtc(true))
                .over_limit,
            OverLimit::ScratchThenFail
        );
        assert_eq!(
            HardwareProfile::Balanced
                .tuning(&probe, Reservations::webrtc(true))
                .over_limit,
            OverLimit::ScratchThenRam
        );
        assert_eq!(
            HardwareProfile::Performance
                .tuning(&probe, Reservations::webrtc(true))
                .over_limit,
            OverLimit::ScratchThenRam
        );
    }
}

// The extraction, PAR3 and holds limits shrink with the profile, and the
// widest profile leaves each exactly where the machine alone put it.
#[test]
fn each_profile_sizes_extraction_par3_and_holds_limits() {
    for large in [machine(4, 8), machine(16, 64)] {
        let efficient = HardwareProfile::Efficient.tuning(&large, Reservations::webrtc(true));
        assert_eq!(efficient.max_concurrent_extractions, 2);
        assert_eq!(
            efficient.par3_memory,
            MemoryShare {
                divisor: 16,
                cap_bytes: 128 * MIB
            }
        );
        assert_eq!(efficient.par3_cpu_cap, Some(efficient.extract_threads));
        assert_eq!(
            efficient.direct_store_resident_default_cap_bytes,
            Some(256 * MIB)
        );

        let balanced = HardwareProfile::Balanced.tuning(&large, Reservations::webrtc(true));
        assert_eq!(balanced.max_concurrent_extractions, 4);
        assert_eq!(
            balanced.par3_memory,
            MemoryShare {
                divisor: 8,
                cap_bytes: 512 * MIB
            }
        );
        assert_eq!(balanced.par3_cpu_cap, Some(balanced.extract_threads));
        assert_eq!(balanced.direct_store_resident_default_cap_bytes, None);

        let performance = HardwareProfile::Performance.tuning(&large, Reservations::webrtc(true));
        assert_eq!(performance.max_concurrent_extractions, 6);
        assert_eq!(
            performance.par3_memory,
            MemoryShare {
                divisor: 8,
                cap_bytes: GIB
            }
        );
        assert_eq!(performance.par3_cpu_cap, None);
        assert_eq!(performance.direct_store_resident_default_cap_bytes, None);
    }

    let share = HardwareProfile::Balanced
        .tuning(&machine(4, 8), Reservations::webrtc(true))
        .par3_memory;
    assert_eq!(share.of(4 * GIB), 512 * MIB);
    assert_eq!(share.of(8 * GIB), 512 * MIB);
    assert_eq!(share.of(64 * GIB), 512 * MIB);
    assert_eq!(share.of(GIB), 128 * MIB);

    // The smallest profile's repair grant stops at 128 MiB.
    let share = HardwareProfile::Efficient
        .tuning(&machine(4, 8), Reservations::webrtc(true))
        .par3_memory;
    assert_eq!(share.of(GIB), 64 * MIB);
    assert_eq!(share.of(2 * GIB), 128 * MIB);
    assert_eq!(share.of(64 * GIB), 128 * MIB);

    // The widest profile's repair grant stops at 1 GiB however much memory
    // the machine has.
    let share = HardwareProfile::Performance
        .tuning(&machine(16, 64), Reservations::webrtc(true))
        .par3_memory;
    assert_eq!(share.of(16 * GIB), GIB);
    assert_eq!(share.of(64 * GIB), GIB);
    assert_eq!(share.of(4 * GIB), 512 * MIB);
}

#[test]
fn the_smallest_profile_still_extracts_with_every_core_it_can_spare() {
    // The allowance is what holds memory down, so the smallest profile buys
    // back the wall time threads are free to give it.
    let board = machine(4, 8);
    assert_eq!(
        HardwareProfile::Efficient
            .tuning(&board, Reservations::webrtc(true))
            .extract_threads,
        2
    );

    let cramped = machine(8, 2);
    assert_eq!(
        HardwareProfile::Efficient
            .tuning(&cramped, Reservations::webrtc(true))
            .extract_threads,
        4
    );
    assert_eq!(
        HardwareProfile::Efficient
            .tuning(&cramped, Reservations::webrtc(true))
            .sevenz_decode_memory_bytes,
        HardwareProfile::Efficient
            .tuning(&machine(2, 2), Reservations::webrtc(true))
            .sevenz_decode_memory_bytes,
        "more threads never widen the allowance that bounds them"
    );
    assert!(
        HardwareProfile::Efficient
            .tuning(&cramped, Reservations::webrtc(true))
            .sevenz_decode_memory_bytes
            <= 512 * MIB
    );
}

#[test]
fn thread_counts_follow_the_cores_a_machine_actually_has() {
    let modest = machine(4, 8);
    let balanced = HardwareProfile::Balanced.tuning(&modest, Reservations::webrtc(true));
    assert_eq!(balanced.decode_threads, 4);
    assert_eq!(balanced.extract_threads, 2);

    let wide = machine(64, 256);
    let performance = HardwareProfile::Performance.tuning(&wide, Reservations::webrtc(true));
    assert_eq!(
        performance.decode_threads, 16,
        "decode threads stay bounded"
    );
    assert_eq!(
        performance.extract_threads, 8,
        "post-processing threads stay bounded"
    );
}

#[test]
fn persisted_values_round_trip_and_unknown_text_reads_as_unchosen() {
    for profile in HardwareProfile::ALL {
        assert_eq!(HardwareProfile::parse(profile.as_str()), Some(profile));
    }
    assert_eq!(
        HardwareProfile::parse(" PERFORMANCE "),
        Some(HardwareProfile::Performance)
    );
    assert_eq!(HardwareProfile::parse("turbo"), None);
    assert_eq!(HardwareProfile::parse(""), None);
}

#[test]
fn a_requirement_reads_in_whole_gibibytes_and_a_machine_in_tenths() {
    assert_eq!(format_gibibytes(16 * GIB), "16 GiB");
    assert_eq!(format_gibibytes(GIB / 2), "0.5 GiB");
    assert_eq!(format_gibibytes(7 * GIB + 800 * MIB), "7.8 GiB");
}

#[test]
fn a_two_gibibyte_four_core_phone_is_held_to_efficient() {
    let mut phone = machine(4, 2);
    phone.cpu.logical_cores = 4;
    phone.memory.available_bytes = GIB;
    assert_eq!(
        HardwareProfile::available(&phone),
        vec![HardwareProfile::Efficient]
    );
    assert_eq!(
        HardwareProfile::recommended(&phone),
        HardwareProfile::Efficient
    );
    let tuning = HardwareProfile::Efficient.tuning(&phone, Reservations::webrtc(true));
    assert_eq!(tuning.decode_threads, 2);
    assert_eq!(tuning.extract_threads, 2);
    assert!(tuning.memory_plan.planned_bytes() <= 2 * GIB, "{tuning:#?}");
}

#[test]
fn router_defaults_follow_the_selected_profile_and_platform() {
    let large = machine(16, 64);
    for (profile, memory_mib, workers, links, udp_links, addresses) in [
        (HardwareProfile::Efficient, 64, 1, 32, 64, 4),
        (HardwareProfile::Balanced, 256, 4, 128, 256, 16),
        (HardwareProfile::Performance, 512, 4, 128, 256, 16),
    ] {
        let desktop = I2pAllowance {
            memory_mib,
            profile_mib: memory_mib,
            held_mib: None,
            workers,
            links,
            udp_links,
            addresses,
        };
        let cap = profile.row().i2p_cap_mib;
        assert_eq!(I2pAllowance::automatic(64 * GIB, 16, cap, false), desktop);
        let mobile = I2pAllowance::automatic(64 * GIB, 16, cap, true);
        assert_eq!(mobile, I2pAllowance::default());
        let expected = if cfg!(target_os = "android") {
            mobile
        } else {
            desktop
        };
        assert_eq!(
            profile.tuning(&large, Reservations::default()).i2p,
            expected
        );
    }
}

// The automatic router size is memory / 32 under each profile's cap, never
// under 64 MiB; Android stays at 64 MiB.
#[test]
fn the_automatic_router_size_follows_memory_up_to_each_profiles_cap() {
    for (memory_gib, efficient, balanced, performance) in [
        (4, 64, 128, 128),
        (8, 64, 256, 256),
        (16, 64, 256, 512),
        (64, 64, 256, 512),
    ] {
        for (profile, expected) in [
            (HardwareProfile::Efficient, efficient),
            (HardwareProfile::Balanced, balanced),
            (HardwareProfile::Performance, performance),
        ] {
            let cap = profile.row().i2p_cap_mib;
            let desktop = I2pAllowance::automatic(memory_gib * GIB, 16, cap, false);
            assert_eq!(
                (desktop.memory_mib, desktop.profile_mib),
                (expected, expected)
            );
            let android = I2pAllowance::automatic(memory_gib * GIB, 16, cap, true);
            assert_eq!(android.memory_mib, 64);
        }
    }
}

// The router's other limits at each profile cap's size: workers are half
// the cores, at most one per 64 MiB, and the rest scale with them.
#[test]
fn the_routers_other_limits_follow_its_size_and_cores() {
    for (cores, mib, workers) in [
        (8, 64, 1),
        (8, 256, 4),
        (8, 512, 4),
        (16, 64, 1),
        (16, 256, 4),
        (16, 512, 4),
        (64, 2048, 4),
    ] {
        let limits = I2pAllowance::sized(mib, cores / 2);
        assert_eq!(
            (
                limits.workers,
                limits.links,
                limits.udp_links,
                limits.addresses
            ),
            (
                workers,
                u16::from(workers) * 32,
                u16::from(workers) * 64,
                workers * 4
            )
        );
    }
}

// A manual size is the router's ask in place of the profile's, above or
// below it, whatever the profile.
#[test]
fn a_manual_router_size_is_the_ask() {
    let large = machine(16, 64);
    for profile in HardwareProfile::ALL {
        let automatic = profile.tuning(&large, Reservations::default()).i2p;
        for mib in [64, 100, 1024, 4096] {
            assert_eq!(
                I2pMemory::Manual(mib).bytes(automatic),
                u64::from(mib) * MIB
            );
            let tuning = profile.tuning(
                &large,
                Reservations::default().with_i2p(I2pMemory::Manual(mib)),
            );
            assert_eq!(tuning.memory_plan.i2p_bytes, u64::from(mib) * MIB);
            assert_eq!(tuning.i2p.ceiling_mib(mib), mib);
        }
        assert_eq!(
            I2pMemory::Automatic.bytes(automatic),
            u64::from(automatic.profile_mib) * MIB
        );
        assert_eq!(I2pMemory::Disabled.bytes(automatic), 0);
    }
}

#[test]
fn router_defaults_honour_the_process_cpu_and_memory_limits() {
    use HardwareProfile::{Balanced, Efficient, Performance};

    let mut pod = machine(16, 64);
    pod.memory.cgroup_limit = Some(4 * GIB);
    assert_eq!(HardwareProfile::resolve(None, &pod), Balanced);
    assert_eq!(HardwareProfile::resolve(Some(Performance), &pod), Balanced);
    assert_eq!(HardwareProfile::resolve(Some(Efficient), &pod), Efficient);
    // A 4 GiB limit asks a thirty-second of it, under the profile's cap.
    let balanced = Balanced.tuning(&pod, Reservations::default()).i2p;
    if !cfg!(target_os = "android") {
        assert_eq!((balanced.memory_mib, balanced.workers), (128, 2));
    }

    pod.memory.cgroup_limit = Some(16 * GIB);
    pod.cpu.cgroup_limit = Some(4.5);
    let limited = Performance.tuning(&pod, Reservations::default()).i2p;
    let workers = if cfg!(target_os = "android") { 1 } else { 2 };
    assert_eq!(limited.workers, workers);
    assert_eq!(limited.links, u16::from(workers) * 32);
    assert_eq!(limited.udp_links, u16::from(workers) * 64);
    assert_eq!(limited.addresses, workers * 4);
    pod.cpu.cgroup_limit = Some(0.5);
    assert_eq!(
        Performance
            .tuning(&pod, Reservations::default())
            .i2p
            .workers,
        1
    );
    pod.cpu.cgroup_limit = None;
    pod.cpu.logical_cores = 2;
    assert_eq!(
        Performance
            .tuning(&pod, Reservations::default())
            .i2p
            .workers,
        1
    );
}
