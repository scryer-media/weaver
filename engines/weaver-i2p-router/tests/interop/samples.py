# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Sample only the invoking test and its isolated endpoint and gateway.

Count all process CPU including upkeep. Linux voluntary switches are
only a proxy when scheduler wakeup statistics aren't available. Darwin
interrupt and package-idle wakeups are separate, narrower counters.
"""

import os
import subprocess
import sys

import lab

fixture = r"""
pid=$(cat /tmp/interop.pid)
test "$(cat /proc/$pid/comm)" = "$1"
"""
# JVM workers may retire within a sample. Use process accounting in
# ticks for Java, including time charged to threads which have exited.
jvm = r"""
awk -v hz="$(getconf CLK_TCK)" '
    FILENAME == "/proc/uptime" {print "uptime", $1}
    FILENAME ~ /\/stat$/ {printf "cpu_ns %.0f\n", ($14 + $15) * 1e9 / hz}
    $1 == "VmRSS:" {print "rss_kib", $2}
' /proc/uptime /proc/$pid/stat /proc/$pid/status
"""
linux = r"""
cd "/proc/$pid/task"
if test -r /proc/sys/kernel/sched_schedstats; then
    printf 'schedstats %s\n' "$(cat /proc/sys/kernel/sched_schedstats)"
fi
awk '
    FILENAME == "/proc/uptime" {print "uptime", $1; next}
    FNR == 1 {split(FILENAME, path, "/"); tid = path[1]}
    # Include start time (field 22) to distinguish reused thread ids.
    FILENAME ~ /\/stat$/ {sub(/^.*\) /, ""); print "thread", tid ":" $20; next}
    FILENAME ~ /\/schedstat$/ {print "cpu_ns", $1; print "csw", $3; print "task", tid}
    $1 == "voluntary_ctxt_switches:" {print "voluntary_csw:" tid, $2}
    $1 == "se.statistics.nr_wakeups" || $1 == "se.nr_wakeups" {print "wakeups:" tid, $3}
    $1 == "VmRSS:" {print "rss_kib", $2}
' /proc/uptime */stat */schedstat */status */sched
"""


def linux_sample(output):
    counters = {}
    threads = set()
    tasks = set()
    enabled = False
    per_thread = {"wakeups": {}, "voluntary_csw": {}}
    for line in output.decode().splitlines():
        key, value = line.split()
        name, _, tid = key.partition(":")
        if name in per_thread:
            if not tid or tid in per_thread[name]:
                raise ValueError(f"Invalid thread identifier for {name}")
            per_thread[name][tid] = int(value)
        elif key == "schedstats":
            enabled = value == "1"
        elif key == "thread":
            threads.add(value)
        elif key == "task":
            tasks.add(value)
        elif key == "uptime":
            counters[key] = float(value)
        elif key == "rss_kib":
            counters[key] = int(value)
        else:
            counters[key] = counters.get(key, 0) + int(value)
    if tasks != {thread.split(":")[0] for thread in threads}:
        raise ValueError("Thread set changed while sampling")
    for name, values in per_thread.items():
        if name == "wakeups" and not values:
            continue
        if values.keys() != tasks:
            raise ValueError(f"Incomplete thread coverage for {name}")
        # Some kernels expose the fields even when collection is off.
        if name == "wakeups" and not enabled:
            name = "unverified_wakeups"
        for tid, value in values.items():
            counters[f"{name}:{tid}"] = value
    return threads, counters


def sample_delta(first, last):
    ids, before = first
    current, after = last
    if ids != current or before.keys() != after.keys():
        raise ValueError("Thread set or available counters changed during measurement")
    delta = {}
    for key, value in after.items():
        if key == "rss_kib":
            continue
        name = key.partition(":")[0]
        change = value - before[key]
        if change < 0:
            raise ValueError(f"Counter reset during measurement: {name}")
        delta[name] = delta.get(name, 0) + change
    return delta


def check_idle(delta, elapsed, *, require_schedstats=False):
    """Apply the one-per-second limit to complete non-WireGuard runs."""
    if elapsed <= 0:
        raise ValueError("Empty idle sample")
    if "wakeups" in delta:
        counters = ("wakeups",)
    elif "interrupt_wakeups" in delta:
        # These overlap. Neither is a total count of scheduler wakeups.
        counters = ("interrupt_wakeups", "package_idle_wakeups")
    else:
        # Keep both regression checks if disabled schedstats still return data.
        counters = ("voluntary_csw",)
        if "unverified_wakeups" in delta:
            counters += ("unverified_wakeups",)
    for name in counters:
        value = delta.get(name)
        if value is None or not 0 <= value <= elapsed:
            raise ValueError(f"Idle {name} outside budget ({value} over {elapsed:.3f} s)")
    if require_schedstats and delta.get("wakeups") == 0:
        raise ValueError("Idle scheduler wakeup counter did not advance during the lifecycle")
    if require_schedstats and "wakeups" not in counters:
        raise ValueError("Idle scheduler wakeups unverified: need enabled Linux schedstats for every thread")
    return counters


def darwin_sample(pid):
    import ctypes
    from struct import Struct
    proc = ctypes.CDLL("/usr/lib/libproc.dylib")
    # PROC_PIDTASKINFO and RUSAGE_INFO_V0, respectively.
    task = Struct("=6Q12i")
    buf = ctypes.create_string_buffer(task.size)
    if proc.proc_pidinfo(pid, 4, 0, buf, task.size) != task.size:
        sys.exit("Unable to read invoking test's task info")
    switches = task.unpack(buf.raw)[6 + 8]
    usage = Struct("=16x10Q")
    buf = ctypes.create_string_buffer(usage.size)
    scale = (ctypes.c_uint32 * 2)()
    if proc.proc_pid_rusage(pid, 0, buf) or ctypes.CDLL(None).mach_timebase_info(scale):
        sys.exit("Unable to read invoking test's resource usage")
    user, system, package, interrupt, _, _, rss, *_ = usage.unpack(buf.raw)
    return None, {"cpu_ns": (user + system) * scale[0] // scale[1], "csw": switches,
                  "rss_kib": rss // 1024, "package_idle_wakeups": package,
                  "interrupt_wakeups": interrupt}


def host():
    pid = os.getppid()
    if sys.platform == "darwin":
        return darwin_sample(pid)
    return linux_sample(subprocess.check_output(["sh", "-ec", f"pid={pid}\n" + linux]))


def hop(peer, identity):
    name, code = ("java", jvm) if peer == "java" else ("i2pd-daemon", linux)
    return linux_sample(lab.podman("exec", identity, "sh", "-ec",
                                   fixture + code, "measure", name))
