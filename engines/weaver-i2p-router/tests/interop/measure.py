# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Sample only the invoking test and the isolated i2pd fixture.

Context switches approximate wakeups. Both processes also do
unrelated upkeep. Include sampling overhead when interpreting deltas.
"""

import os
import subprocess
import sys
import time

import lab

lab.check_network()
identity, _ = lab.owned("i2pd")
# pid is recorded by the fixture immediately before exec. Read accumulated
# per-thread scheduler runtime in ns and switches since startup.
code = r"""
set -eu
pid=$(cat /tmp/interop.pid)
test "$(cat /proc/$pid/comm)" = i2pd-daemon
for thread in /proc/$pid/task/*; do
    if read -r ns rest < "$thread/schedstat"; then
        echo runtime "$ns"
        awk '/^(non)?voluntary_ctxt_switches:/ {print "switches", $2}' "$thread/status"
    fi
done
"""
stats = lab.podman("exec", identity, "sh", "-ec", code).decode()
totals = {"runtime": 0, "switches": 0}
for line in stats.splitlines():
    key, value = line.split()
    totals[key] += int(value)
pid = os.getppid()
host = subprocess.check_output(["ps", "-p", str(pid), "-o", "time=,rss="], text=True).split()
if sys.platform == "darwin":
    # Darwin ps prints '-' for nvcsw. PROC_PIDTASKINFO returns a
    # proc_taskinfo with six 64-bit quantities and twelve 32-bit fields.
    import ctypes
    from struct import Struct
    task = Struct("=6Q12i")
    buf = ctypes.create_string_buffer(task.size)
    if ctypes.CDLL("/usr/lib/libproc.dylib").proc_pidinfo(pid, 4, 0, buf, task.size) != task.size:
        sys.exit("Unable to read invoking test's task info")
    switches = task.unpack(buf.raw)[6 + 8]
else:
    from pathlib import Path
    switches = sum(int(line.split()[1])
                   for status in Path(f"/proc/{pid}/task").glob("*/status")
                   for line in status.read_text().splitlines()
                   if line.startswith(("voluntary_ctxt_switches:", "nonvoluntary_ctxt_switches:")))
print(f"sample t={time.monotonic():.6f} host_cpu={host[0]} host_csw={switches} "
      f"host_rss_kib={host[1]} hop_cpu_ns={totals['runtime']} hop_csw={totals['switches']}")
