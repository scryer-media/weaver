# SPDX-License-Identifier: GPL-3.0-or-later
"""Run a weaver-webrtc lib test binary in an isolated Linux environment.

    python3 measure.py ./weaver_webrtc-...

For an ARM64 Android binary, mount the matching SDK runtime's linker64
at /system/bin/linker64 and its lib64/bionic directory at /system/lib64
in the network-disabled ARM64 container. This measures Android userspace
on a Linux kernel. It cannot establish power use on a physical device.

Each sample includes process startup, both endpoints, encryption, transfer
and byte verification. One GiB goes out and one comes back. No wall clock
thresholds. Simulated protocol deadlines are separate from OS wakeups.
"""
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
import time


def run(binary, case, ignored=True):
    name = f"connection::tests::{case}"
    args = [binary, "--exact", name, "--nocapture"]
    if ignored:
        args.append("--ignored")
    listed = subprocess.check_output([*args, "--list"], text=True)
    if f"{name}: test" not in listed.splitlines():
        raise RuntimeError(f"missing test {name}")
    start = time.monotonic()
    pid = os.posix_spawn(binary, args, {})
    _, status, usage = os.wait4(pid, 0)
    elapsed = time.monotonic() - start
    if status:
        raise RuntimeError(f"{name} exited with {os.waitstatus_to_exitcode(status)}")
    cpu = usage.ru_utime + usage.ru_stime
    print(f"{case} {elapsed:.3f}s wall, {cpu:.3f}s CPU, peak {usage.ru_maxrss} KiB",
          flush=True)
    return elapsed, cpu


def main(binary):
    if not sys.platform.startswith("linux"):
        raise RuntimeError("Linux required for KiB peak RSS")
    run(binary, "idle_channel_wakes_only_for_consent", ignored=False)
    run(binary, "platform_grants_cover_live_peers_and_concurrent_setups", ignored=False)
    run(binary, "five_hundred_encrypted_endpoints_share_one_budget_through_churn")
    samples = {"baseline": [], "with_five_percent_loss": []}
    for turn in range(3):
        for label in list(samples)[::1 if turn % 2 == 0 else -1]:
            samples[label].append(run(binary, f"encrypted_gigabyte_echo_{label}"))
    for label, results in samples.items():
        wall, cpu = map(median, zip(*results))
        print(f"{label} median {2048 / wall:.1f} MiB/s aggregate, "
              f"{cpu / 2:.3f} CPU seconds per delivered GiB")


if __name__ == "__main__":
    main(str(Path(sys.argv[1]).resolve(strict=True)))
