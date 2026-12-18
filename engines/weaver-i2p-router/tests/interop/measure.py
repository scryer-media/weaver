# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Sample only the invoking test and the isolated i2pd fixture.

Count all process CPU including upkeep. Linux voluntary switches are
only a proxy when scheduler wakeup statistics aren't available. Darwin
interrupt and package-idle wakeups are separate, narrower counters.
"""

import os
import subprocess
import sys
import time

import lab

lab.check_network()
identity, _ = lab.owned("i2pd")
fixture = r"""
pid=$(cat /tmp/interop.pid)
test "$(cat /proc/$pid/comm)" = i2pd-daemon
"""
linux = r"""
cd "/proc/$pid/task"
awk '
    FILENAME == "/proc/uptime" {print "uptime", $1}
    FILENAME ~ /\/schedstat$/ {print "cpu_ns", $1; print "csw", $3; print "thread", FILENAME}
    $1 == "voluntary_ctxt_switches:" {print "voluntary_csw", $2}
    $1 == "se.statistics.nr_wakeups" || $1 == "se.nr_wakeups" {print "wakeups", $3}
    $1 == "VmRSS:" {print "rss_kib", $2}
' /proc/uptime */schedstat */status */sched
"""


def linux_sample(output):
    counters = {}
    threads = set()
    for line in output.decode().splitlines():
        key, value = line.split()
        if key == "thread":
            threads.add(value)
        elif key == "uptime":
            counters[key] = float(value)
        elif key == "rss_kib":
            counters[key] = int(value)
        else:
            counters[key] = counters.get(key, 0) + int(value)
    return threads, counters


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


def hop():
    return linux_sample(lab.podman("exec", identity, "sh", "-ec", fixture + linux))


def report(name, first, last, elapsed, messages):
    ids, before = first
    current, after = last
    if ids != current or before.keys() != after.keys():
        sys.exit(f"{name} thread set or available counters changed during measurement")
    delta = {k: v - before[k] for k, v in after.items() if k != "rss_kib"}
    # Timestamp inside the guest, excluding Podman command latency.
    elapsed = delta.pop("uptime", elapsed)
    cpu = delta.pop("cpu_ns")
    print(f"{name} sample_s={elapsed:.6f} rss_kib={after['rss_kib']} cpu_ns={cpu}",
          f"cpu_us_per_message={cpu / (1000 * messages):.3f}" if messages else
          " ".join(f"{k}={v} {k}_per_s={v / elapsed:.3f}" for k, v in delta.items()),
          file=sys.stderr)


messages = int(sys.argv[1]) if len(sys.argv) > 1 else 0
if messages and sys.stdin.buffer.read(1) != b"+":
    sys.exit("Missing warmup signal")
first_hop = hop()
start = time.monotonic()
first_host = host()
if messages:
    print("+", end="", flush=True)
    if sys.stdin.buffer.read(1) != b"-":
        sys.exit("Missing verification signal")
else:
    # Check the process and thread set throughout an idle series without
    # waking the host driver or generating any traffic on the test network.
    for _ in range(48):
        if hop()[0] != first_hop[0]:
            sys.exit("i2pd thread set changed during idle measurement")
last_host = host()
elapsed = time.monotonic() - start
last_hop = hop()
report("weaver", first_host, last_host, elapsed, messages)
report("i2pd", first_hop, last_hop, elapsed, messages)
