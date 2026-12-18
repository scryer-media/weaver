# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Compare optimized Linux endpoints in the stock private up-multi lab.

Place the unstripped Linux cargo test --release -p weaver-i2p-router --lib
executable at target/i2p-interop/native. Run with fast or shared and one
or more origin names in the desired order. Only the router process is
charged, including its application socket, workers and ongoing upkeep.
"""

import base64
from collections import Counter
from contextlib import ExitStack, contextmanager
import os
import subprocess
import sys
from threading import Thread

import compare
import lab
from peer import destination, exact, line, require

# Read the same nanosecond runtime counters on the same kernel. Keep this
# process outside the measured thread group. Never publish raw thread names.
SAMPLE = r"""
set -eu
pid=$(cat /tmp/interop.pid)
test "$(cat /proc/$pid/comm)" = "$1"
cd /proc/$pid/task
for cut in start finish; do
    read -r marker
    test "$marker" = "$cut"
    awk '
        FILENAME ~ /\/comm$/ {split(FILENAME, f, "/"); name[f[1]]=$0}
        FILENAME ~ /\/schedstat$/ {
            split(FILENAME, f, "/")
            print f[1], $1, $3, name[f[1]]
        }' */comm */schedstat
    echo +
done
"""


def snapshot(sampler, cut):
    sampler.stdin.write(cut + b"\n")
    rows = {}
    # Read by thread ID. Glob expansion lists every comm before any schedstat.
    while (row := line(sampler.stdout)) != b"+":
        tid, cpu, switches, name = row.split(maxsplit=3)
        rows[tid] = (int(cpu), int(switches), name)
    require(0 < len(rows) <= 256, "unexpected thread count")
    return rows


def report(role, first, last, size):
    require(first.keys() == last.keys(), "router threads changed during transfer")
    total = switches = 0
    workers = Counter()
    scheduled = Counter()
    for tid, (cpu, csw, name) in last.items():
        before, prior, task = first[tid]
        require(task == name and cpu >= before and csw >= prior, "unstable counters")
        total += cpu - before
        switches += csw - prior
        group = {b"tcp::tests::tor": "driver", b"i2p-verify": "crypto",
                 b"NTCP2": "ntcp2", b"NTCP2e": "ntcp2-extra", b"SAM": "sam",
                 b"Tunnels": "tunnels", b"ClientDest": "client", b"NetDB": "netdb",
                 b"Transports": "transports"}.get(name, "other")
        workers[group] += cpu - before
        scheduled[group] += csw - prior
    require(total > 0, "missing scheduler accounting")
    print(f"origin={role} cpu_seconds_per_verified_GB={total / size:.3f} "
          f"switches={switches} threads={len(last)} switches_by_group={dict(scheduled)} "
          f"cpu_ms_by_group={ {k: round(v / 1e6, 2) for k, v in workers.items()} }",
          flush=True)


@contextmanager
def native():
    # Cached rust:1.100-trixie. Never pull a replacement during a trial.
    image = "docker.io/library/rust@sha256:197e079cca950a0a98a9f397bc58ba4a2f5880904437a92cd43c02bf42245401"
    identity = lab.podman(
        "run", "-d", "--pull=never", "--network", lab.NET, "--dns=none",
        "--http-proxy=false", "--cap-drop=all", "--security-opt=no-new-privileges",
        "--label", lab.LABEL, "--name", "weaver-ntcp2-native",
        "--ip", "10.77.190.8", "-w", "/tmp", image, "sleep", "infinity",
    ).decode().strip()
    lab.record("native", identity)
    try:
        require(lab.owned("native")[0] == identity, "wrong native fixture")
        for file in ("native", "west.dat", "north.dat"):
            lab.podman("cp", str(lab.STATE / file), f"{identity}:/tmp/{file}")
        yield identity
    finally:
        require(lab.owned("native")[0] == identity, "native ownership changed")
        lab.podman("rm", "-f", identity)
        (lab.STATE / "native.id").unlink()


def watch_router(router, origin, peer):
    # Startup can fail while the controller is blocked on a peer barrier.
    # Both clients observe control EOF even before the first connection.
    if router.wait() != 0:
        origin.stdin.close()
        peer.stdin.close()


def transfer(ids, role, shared, waves):
    def ready(child):
        require(exact(child.stdout, 1) == b"+", "missing transfer barrier")

    def start(args):
        child = stack.enter_context(subprocess.Popen(
            args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0))
        stack.callback(child.terminate)
        return child

    width = 3 if shared else 1
    with ExitStack() as stack:
        identity = stack.enter_context(native()) if role == "weaver" else ids["i2pd"]
        peer = start(compare.command(ids["pipe"], "transit" if shared else "east"))
        remote = line(peer.stdout)
        target = destination(remote)
        lab.await_publication(("i2pd", *lab.HOPS),
                              base64.b32encode(target).lower().rstrip(b"="))
        origin = start(compare.command(ids["pipe"], "linux-origin")
                       + [role, str(width), str(waves)])
        origin.stdin.write(remote + b"\n")
        if role == "weaver":
            ready(origin)
            lab.podman("exec", identity, "chmod", "755", "/tmp/native")
            subprocess.run(["podman", "exec", "-i", identity, "sh", "-ec",
                            "cat > destination.bin"], input=target, check=True)
            router = stack.enter_context(subprocess.Popen([
                "podman", "exec", "--env", f"LAB_STREAMS={width}",
                *(["--env", "WEAVER_I2P_TRACE_PACING=1"]
                  if os.getenv("WEAVER_I2P_TRACE_PACING") == "1" else []), identity,
                "sh", "-ec", 'echo $$ > /tmp/interop.pid; exec ./native '
                '--ignored --exact tcp::tests::torrent::multi::native::private_native_origin '
                '--nocapture',
            ]))
            stack.callback(router.terminate)
            Thread(target=watch_router, args=(router, origin, peer), daemon=True).start()
        peer.stdin.write((b"SHARED " if shared else b"") + f"{waves + 4}\n".encode())
        for _ in range(width):
            ready(peer)
            origin.stdin.write(b"+")
        print(f"origin={role} stage=warmup", flush=True)
        ready(origin)
        sampler = start(["podman", "exec", "-i", identity, "sh", "-ec", SAMPLE,
                         "measure", "native" if role == "weaver" else "i2pd-daemon"])
        trace = shared and os.environ.get("WEAVER_I2P_TRACE_DROPS") == "1"
        if trace:
            drops = compare.java_drops(ids["java"], sizes=True)
            missing = compare.missing_outbound(ids["east"])
        load = os.getloadavg()[0]
        print(f"origin={role} stage=measure host_load1_start={load:.2f}", flush=True)
        first = snapshot(sampler, b"start")
        origin.stdin.write(b"+")
        verified = int.from_bytes(exact(origin.stdout, 8), "big")
        last = snapshot(sampler, b"finish")
        print(f"origin={role} stage=verified host_load1_end={os.getloadavg()[0]:.2f}", flush=True)
        require(verified == waves * width * 32768, "unverified payload")
        require(sampler.wait() == 0, "CPU sampler failed")
        origin.stdin.write(b"+")
        ready(peer)
        peer.stdin.write(b"QUIT\n")
        require(origin.wait() == 0 and peer.wait() == 0, "echo failed")
        if role == "weaver":
            require(router.wait() == 0, "router failed")
        report(role, first, last, verified)
        if trace:
            after = compare.java_drops(ids["java"], sizes=True)
            delta = [a - b for a, b in zip(after, drops, strict=True)]
            absent = compare.missing_outbound(ids["east"]) - missing
            require(min(delta) >= 0 and absent >= 0, "counter reset")
            print(f"origin={role} per_tunnel={delta[0]} shared={delta[1]} "
                  f"gateway={delta[2]} endpoint={delta[3]} participant={delta[4]} "
                  f"short_gateway={delta[5]} short_endpoint={delta[6]} "
                  f"east_missing_outbound={absent}", flush=True)


if __name__ == "__main__":
    require(len(sys.argv) >= 3 and sys.argv[1] in ("fast", "shared")
            and all(role in ("weaver", "i2pd") for role in sys.argv[2:]),
            "expected fast|shared followed by origin names")
    shared = sys.argv[1] == "shared"
    waves = int(os.environ.get("WEAVER_I2P_COMPARE_WAVES", 8 if shared else 1024))
    require(1 <= waves <= 65532, "invalid count")
    ids = compare.checked("check")
    for role in sys.argv[2:]:
        transfer(ids, role, shared, waves)
