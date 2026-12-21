# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Sample only the invoking test and its isolated endpoint and gateway.

Count all process CPU including upkeep. Linux voluntary switches are
only a proxy when scheduler wakeup statistics aren't available. Darwin
interrupt and package-idle wakeups are separate, narrower counters.
Set WEAVER_I2P_REQUIRE_SCHEDSTATS=1 to reject proxy-only lifecycle runs.
"""

import os
import sys
import time

import lab
from samples import check_idle, hop, host, sample_delta

messages = int(sys.argv[1]) if len(sys.argv) > 1 else 0
endpoint = sys.argv[2] if messages else "i2pd"
if endpoint not in ("i2pd", "java"):
    sys.exit("Expected i2pd or java")
lab.check_network()
peers = (endpoint, "east") if messages else (endpoint,)
identities = {peer: lab.owned(peer)[0] for peer in peers}


def report(name, first, last, elapsed, messages):
    try:
        delta = sample_delta(first, last)
    except ValueError as error:
        sys.exit(f"{name} {error}")
    # Timestamp inside the guest, excluding Podman command latency.
    elapsed = delta.pop("uptime", elapsed)
    if elapsed <= 0:
        sys.exit(f"{name} empty sample")
    cpu = delta.pop("cpu_ns")
    print(f"{name} sample_s={elapsed:.6f} rss_kib={last[1]['rss_kib']} cpu_ns={cpu}",
          f"cpu_us_per_verified={cpu / (1000 * messages):.3f}" if messages else
          " ".join(f"{k}={v} {k}_per_s={v / elapsed:.3f}" for k, v in delta.items()),
          file=sys.stderr)
    if name == "weaver" and not messages and os.environ.get("WEAVER_I2P_IDLE_LIFECYCLE") == "1":
        strict = os.environ.get("WEAVER_I2P_REQUIRE_SCHEDSTATS") == "1"
        checked = check_idle(delta, elapsed, require_schedstats=strict)
        label = ("idle_limit=1/s scheduler_wakeups=verified" if "wakeups" in checked else
                 "idle_proxy_limit=1/s scheduler_wakeups=unverified")
        print(label, "checked=" + ",".join(checked), file=sys.stderr)


if messages and sys.stdin.buffer.read(1) != b"+":
    sys.exit("Missing warmup signal")
first = {peer: hop(peer, identities[peer]) for peer in peers}
# Include all marker activity in the counters and neither sample's cost
# in the time allowance.
first_host = host()
start = time.monotonic()
if messages:
    print("+", end="", flush=True)
    count = sys.stdin.buffer.read(4)
    verified = int.from_bytes(count, "big")
    if len(count) != 4 or not 0 < verified <= messages:
        sys.exit("Invalid verified delivery count")
    messages = verified
elif os.environ.get("WEAVER_I2P_IDLE_LIFECYCLE") == "1":
    print("+", end="", flush=True)
    if sys.stdin.buffer.read(1) != b"+":
        sys.exit("Missing idle transition")
else:
    # Check the process and thread set throughout an idle series without
    # waking the host driver or generating any traffic on the test network.
    samples = int(os.environ.get("WEAVER_I2P_IDLE_SAMPLES", "192"))
    if not 1 <= samples <= 4096:
        sys.exit("Expected 1 to 4096 idle samples")
    for _ in range(samples):
        if hop(endpoint, identities[endpoint])[0] != first[endpoint][0]:
            sys.exit("i2pd thread set changed during idle measurement")
elapsed = time.monotonic() - start
last_host = host()
last = {peer: hop(peer, identities[peer]) for peer in peers}
report("weaver", first_host, last_host, elapsed, messages)
for peer in peers:
    report(peer, first[peer], last[peer], elapsed, messages)
