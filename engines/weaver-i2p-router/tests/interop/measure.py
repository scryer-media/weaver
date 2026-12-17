# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Sample only the invoking test and the isolated i2pd fixture.

Voluntary context switches approximate wakeups. Both processes also do
unrelated upkeep. Include sampling overhead when interpreting deltas.
"""

import os
import subprocess
import time

import lab

lab.check_network()
identity, _ = lab.owned("i2pd")
# pid is recorded by the fixture immediately before exec. Read accumulated
# per-thread scheduler runtime in ns and voluntary switches since startup.
code = r"""
set -eu
pid=$(cat /tmp/interop.pid)
test "$(cat /proc/$pid/comm)" = i2pd-daemon
for thread in /proc/$pid/task/*; do
    if read -r ns rest < "$thread/schedstat"; then
        echo runtime "$ns"
        awk '/^voluntary_ctxt_switches:/ {print "switches", $2}' "$thread/status"
    fi
done
"""
stats = lab.podman("exec", identity, "sh", "-ec", code).decode()
totals = {"runtime": 0, "switches": 0}
for line in stats.splitlines():
    key, value = line.split()
    totals[key] += int(value)
host = subprocess.check_output(
    ["ps", "-p", str(os.getppid()), "-o", "time=,nvcsw=,rss="], text=True
).split()
print(f"sample t={time.monotonic():.6f} host_cpu={host[0]} host_nvcsw={host[1]} "
      f"host_rss_kib={host[2]} hop_cpu_ns={totals['runtime']} hop_nvcsw={totals['switches']}")
