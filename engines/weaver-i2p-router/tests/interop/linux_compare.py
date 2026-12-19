# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Compare optimized Linux endpoints in the stock private up-multi lab.

Place the unstripped Linux cargo test --release -p weaver-i2p-router --lib
executable at target/i2p-interop/native. Run with a mode and one or more
origin names in the desired order. Parallel requests two one-hop tunnels
per direction on each side, with three streams. Only the router process is
charged, including its application socket, workers and ongoing upkeep.
Set WEAVER_I2P_QUALIFY_PARALLEL=1 with parallel weaver to run an unmeasured
i2pd preflight on the same destination and require live two-path evidence.
"""

import base64
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import os
import re
import subprocess
import sys
from threading import Thread

import compare
import lab
from compare_sidecar import RENEW_WAVES, WARMUP, WAVE, max_measured
from peer import destination, exact, line, require

# Read the same nanosecond runtime counters on the same kernel. Keep this
# process outside the measured thread group. Never publish raw thread names.
SAMPLE = r"""
set -eu
pid=$(cat /tmp/interop.pid)
cd /proc/$pid/task
for cut in start finish; do
    read -r marker
    test "$marker" = "$cut"
    test "$(cat /proc/$pid/comm)" = "$1"
    awk '
        $1 == "Threads:" && FILENAME ~ /\/status$/ {print "threads", $2}
        FNR == 1 {split(FILENAME, f, "/"); tid=f[1]}
        FILENAME ~ /\/comm$/ {print "name", tid, $0}
        # Strip pid and the parenthesized name. Field 22 is starttime.
        FILENAME ~ /\/stat$/ {sub(/^.*\) /, ""); print "born", tid, $20}
        FILENAME ~ /\/schedstat$/ {print "cpu", tid, $1, $3}
    ' /proc/$pid/status */stat */comm */schedstat /proc/$pid/status
    echo +
done
"""


def snapshot(sampler, cut):
    sampler.stdin.write(cut + b"\n")
    header = line(sampler.stdout)
    fields = header.split()
    require(len(fields) == 2 and fields[0] == b"threads" and fields[1].isdigit()
            and 0 < int(fields[1]) <= 256, "unexpected thread count")
    count = int(fields[1])
    names, born, counters = {}, {}, {}
    tables = {b"name": names, b"born": born, b"cpu": counters}
    for _ in range(count * 3):
        fields = line(sampler.stdout).split(maxsplit=2)
        require(len(fields) == 3 and fields[0] in tables and fields[1].isdigit()
                and int(fields[1]) > 0, "incomplete thread sample")
        kind, raw_tid, value = fields
        tid = int(raw_tid)
        table = tables[kind]
        require(tid not in table, "duplicate thread row")
        if kind == b"name":
            table[tid] = value
        elif kind == b"born":
            require(value.isdigit(), "missing thread start time")
            table[tid] = int(value)
        else:
            values = value.split()
            require(len(values) == 2 and all(v.isdigit() for v in values), "invalid scheduler counters")
            table[tid] = tuple(map(int, values))
    require(line(sampler.stdout) == header and line(sampler.stdout) == b"+"
            and names.keys() == born.keys() == counters.keys(), "thread set changed within sample")
    return {(tid, born[tid]): (cpu, switches, names[tid])
            for tid, (cpu, switches) in counters.items()}


def report(role, first, last, size, mode):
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
          f"cpu_ms_by_group={ {k: round(v / 1e6, 2) for k, v in workers.items()} } "
          f"scenario={mode} cpu_scope=all_origin_router_threads",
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


def watch_router(router, origin, peers):
    # Startup can fail while the controller is blocked on a peer barrier.
    # Both clients observe control EOF even before the first connection.
    if router.wait() != 0:
        origin.stdin.close()
        for peer in peers:
            peer.stdin.close()


def plan(mode, waves):
    require(1 <= waves <= max_measured(mode), "invalid count")
    count = f"{waves + WARMUP}\n".encode()
    direct = ("east", count, 1)
    transit = ("transit", b"SHARED " + count, 3)
    return {"fast": [direct], "shared": [transit], "parallel": [transit],
            "mixed": [transit, direct],
            "duplex": [("east", b"DUPLEX " + count, 1)],
            "replacement": [("east", b"RENEW\n", 1)], "blackout": [direct]}[mode]


def check_delivery(mode, waves, width, verified):
    if mode == "replacement":
        # Before the requested trailing waves, at least one measured wave
        # must have crossed the native bridge's observed rotation marker.
        count, trailing = divmod(verified, WAVE)
        require(not trailing and waves < count <= RENEW_WAVES - WARMUP, "incomplete tunnel rotation")
    else:
        directions = 2 if mode == "duplex" else 1
        require(verified == waves * width * directions * WAVE, "unverified payload")


def tunnel_counts(ids, role, trace):
    # Exploratory pools are zero-hop on both i2pd routers. Only successful
    # build replies produce these messages. Never export any tunnel IDs.
    script = r"""
    /Tunnel: Inbound tunnel [0-9]+ has been created/ {inbound++}
    /Tunnel: Outbound tunnel [0-9]+ has been created/ {outbound++}
    END {print inbound+0,outbound+0}
    """
    counts = {}
    for name in (("east", "i2pd") if role == "i2pd" else ("east",)):
        counts[name] = lab.podman("exec", ids[name], "awk", script, "/tmp/interop/router.log")
    if trace:
        joins = r"""
        set -eu
        cd /tmp/interop
        test ! -f logs/log-1.txt
        if test -f logs/log-0.txt; then
            awk '/Joining as IBGW/ {g++} /Joining as OBEP/ {e++}
                 END {print g+0,e+0}' logs/log-0.txt
        else
            echo 0 0
        fi
        """
        counts["java"] = lab.podman("exec", "--user", "i2p", ids["java"], "sh", "-c", joins)
    return {name: tuple(map(int, data.split())) for name, data in counts.items()}


def report_tunnels(before, after, *, qualify=False):
    # Build counts include replacements. They cannot certify simultaneous
    # membership or actual use by i2pd, even when both joins are visible.
    require(before.keys() == after.keys(), "changed tunnel probes")
    for name, (inbound, outbound) in after.items():
        old_in, old_out = before[name]
        inbound -= old_in
        outbound -= old_out
        require(min(inbound, outbound) >= 0, "tunnel counter reset")
        left, right = ("joined_ibgw", "joined_obep") if name == "java" else ("built_in", "built_out")
        enough = "yes" if min(inbound, outbound) >= 2 else "no"
        print(f"warmup_router={name} {left}={inbound} {right}={outbound} "
              f"two_each_observed={enough}", flush=True)
        if qualify:
            require(min(inbound, outbound) >= 2, "missing parallel build evidence")


def ready(child):
    require(exact(child.stdout, 1) == b"+", "missing transfer barrier")


def preflight(start, pipe, peer, remote, waves):
    # Preserve East's transient SAM session through both runs. Finish all
    # previous receipts before allowing the native router to look it up.
    _, command, width = plan("parallel", waves)[0]
    origin = start(compare.command(pipe, "linux-origin")
                   + ["i2pd", str(width), str(waves), "preflight"])
    origin.stdin.write(remote + b"\n")
    peer.stdin.write(b"PREFLIGHT " + command)
    for _ in range(width):
        ready(peer)
        origin.stdin.write(b"+")
    ready(origin)
    origin.stdin.write(b"+")
    verified = int.from_bytes(exact(origin.stdout, 8), "big")
    check_delivery("parallel", waves, width, verified)
    origin.stdin.write(b"+")
    ready(origin)
    ready(peer)
    origin.stdin.write(b"+")
    require(origin.wait() == 0, "parallel preflight failed")
    print(f"preflight=i2pd sampled=false checked_bytes={verified}", flush=True)


def qualify_paths(output):
    # Consume the entire pipe even on malformed evidence. Keep only
    # validated aggregate counters from the isolated native test.
    pattern = (rb"native_ready_inbound=(\d{1,3}) native_ready_outbound=(\d{1,3}) "
               rb"fresh_via=(\d{1,3}) fresh_leases=(\d{1,3}) "
               rb"live_lease_choices_min=(\d{1,3}) live_lease_choices_max=(\d{1,3}) "
               rb"parallel_observed=(true|false)")
    seen = 0
    sample = None
    for row in iter(lambda: output.readline(4096), b""):
        if row.startswith(b"native_ready_inbound="):
            seen += 1
            sample = re.fullmatch(pattern, row.rstrip())
        elif re.fullmatch(rb"measured_stream_resend_bytes=\d{1,20} "
                          rb"measured_stream_resend_attempt_bytes=\d{1,20} "
                          rb"measured_fresh_probe_segments=\d{1,20}", row.rstrip()):
            print(row.rstrip().decode("ascii"), flush=True)
    require(seen == 1 and sample, "missing or ambiguous native path evidence")
    inbound, outbound, via, leases, low, high = map(int, sample.groups()[:6])
    print(sample.group().decode("ascii"), flush=True)
    require(inbound == outbound == 4 and 2 <= low <= high <= 16,
            "two live remote leases were not continuously available")
    require(via >= 2 and leases >= 2 and sample[7] == b"true",
            "fresh sends did not use two native tunnels and two remote leases")


def transfer(ids, role, mode, waves, *, qualify=False):
    require(not qualify or (role, mode) == ("weaver", "parallel"), "unexpected qualification")

    def start(args):
        child = stack.enter_context(subprocess.Popen(
            args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0))
        stack.callback(child.terminate)
        return child

    paths = plan(mode, waves)
    width = sum(count for _, _, count in paths)
    trace = mode in ("shared", "parallel", "mixed") and os.getenv("WEAVER_I2P_TRACE_DROPS") == "1"
    with ExitStack() as stack:
        identity = stack.enter_context(native()) if role == "weaver" else ids["i2pd"]
        if mode == "parallel":
            print(f"origin={role} mode=parallel requested_inbound=2 requested_outbound=2 "
                  "length=1 i2pd_active_paths=unverified comparable=false", flush=True)
            probe_role = "i2pd" if qualify else role
            before = tunnel_counts(ids, probe_role, trace)
        peers, remotes, targets = [], [], []
        for action, _, _ in paths:
            args = compare.command(ids["pipe"], action)
            if mode == "parallel":
                args.append(mode)
            peer = start(args)
            peers.append(peer)
            remote = line(peer.stdout)
            target = destination(remote)
            require(target not in targets, "duplicate destination")
            remotes.append(remote)
            targets.append(target)
            lab.await_publication(("i2pd", *lab.HOPS),
                                  base64.b32encode(target).lower().rstrip(b"="))
        if qualify:
            preflight(start, ids["pipe"], peers[0], remotes[0], waves)
        extra = [] if mode in ("fast", "shared") else [mode]
        origin = start(compare.command(ids["pipe"], "linux-origin")
                       + [role, str(width), str(waves), *extra])
        for remote in remotes:
            origin.stdin.write(remote + b"\n")
        if role == "weaver":
            ready(origin)
            lab.podman("exec", identity, "chmod", "755", "/tmp/native")
            subprocess.run(["podman", "exec", "-i", identity, "sh", "-ec",
                            "cat > destination.bin"], input=b"".join(targets), check=True)
            if qualify:
                reader = stack.enter_context(ThreadPoolExecutor(max_workers=1))
            router = stack.enter_context(subprocess.Popen([
                "podman", "exec", "--env", f"LAB_STREAMS={width}",
                "--env", f"LAB_WAVES={waves + WARMUP}",
                *(["--env", f"LAB_CASE={mode}"] if extra else []),
                *(["--env", "WEAVER_I2P_TRACE_PACING=1"]
                  if os.getenv("WEAVER_I2P_TRACE_PACING") == "1" else []), identity,
                "sh", "-ec", 'echo $$ > /tmp/interop.pid; exec ./native '
                '--ignored --exact tcp::tests::torrent::multi::native::private_native_origin '
                '--nocapture',
            ], stdout=subprocess.PIPE if qualify else None, stderr=subprocess.STDOUT if qualify else None))
            stack.callback(router.terminate)
            if qualify:
                evidence = reader.submit(qualify_paths, router.stdout)
            Thread(target=watch_router, args=(router, origin, peers), daemon=True).start()
        for peer, (_, command, count) in zip(peers, paths, strict=True):
            peer.stdin.write(b"FINAL " + command)
            for _ in range(count):
                ready(peer)
                origin.stdin.write(b"+")
        print(f"origin={role} stage=warmup", flush=True)
        ready(origin)
        if mode == "parallel":
            report_tunnels(before, tunnel_counts(ids, probe_role, trace), qualify=qualify)
        sampler = start(["podman", "exec", "-i", identity, "sh", "-ec", SAMPLE,
                         "measure", "native" if role == "weaver" else "i2pd-daemon"])
        if trace:
            probes = stack.enter_context(ThreadPoolExecutor(max_workers=2))
            java_start = probes.submit(compare.java_drops, ids["java"], sizes=True)
            east_start = probes.submit(compare.east_snapshot, ids["east"])
            drops = java_start.result()
            missing, retries = east_start.result()
        load = os.getloadavg()[0]
        print(f"origin={role} stage=measure host_load1_start={load:.2f}", flush=True)
        first = snapshot(sampler, b"start")
        origin.stdin.write(b"+")
        verified = int.from_bytes(exact(origin.stdout, 8), "big")
        last = snapshot(sampler, b"finish")
        if trace:
            # Launch both reads outside the CPU cuts, before releasing
            # the application. Never gate its final receipts on log I/O.
            java_end = probes.submit(compare.java_drops, ids["java"], sizes=True)
            east_end = probes.submit(compare.east_snapshot, ids["east"], since=retries)
        print(f"origin={role} stage=verified host_load1_end={os.getloadavg()[0]:.2f}", flush=True)
        check_delivery(mode, waves, width, verified)
        require(sampler.wait() == 0, "CPU sampler failed")
        origin.stdin.write(b"+")
        ready(origin)
        for peer in peers:
            ready(peer)
        # Keep each destination session alive through local bridge
        # shutdown, including when an older bridge waits for a remote FIN.
        origin.stdin.write(b"+")
        require(origin.wait() == 0, "origin failed")
        if role == "weaver":
            require(router.wait() == 0, "router failed")
        for peer in peers:
            peer.stdin.write(b"QUIT\n")
        require(all(peer.wait() == 0 for peer in peers), "echo failed")
        if trace:
            after = java_end.result()
            current, last_retry = east_end.result()
            compare.java_timeline(ids["java"], drops, after)
            delta = [a - b for a, b in zip(after, drops, strict=True)]
            absent = current - missing
            repeated = last_retry - retries
            require(min(delta) >= 0 and absent >= 0 and repeated >= 0, "counter reset")
            print(f"origin={role} per_tunnel={delta[0]} shared={delta[1]} "
                  f"gateway={delta[2]} endpoint={delta[3]} participant={delta[4]} "
                  f"short_gateway={delta[5]} short_endpoint={delta[6]} "
                  f"east_missing_outbound={absent} east_retries={repeated}", flush=True)
        if qualify:
            evidence.result()
        report(role, first, last, verified, mode)
        if qualify:
            print("parallel_qualified=true preflight_sampled=false", flush=True)


if __name__ == "__main__":
    defaults = {"fast": 1024, "shared": 8, "parallel": 8, "mixed": 8, "duplex": 1024,
                "replacement": 4, "blackout": 8}
    require(len(sys.argv) >= 3 and sys.argv[1] in defaults
            and all(role in ("weaver", "i2pd") for role in sys.argv[2:]),
            "expected fast|shared|parallel|mixed|duplex|replacement|blackout followed by origin names")
    mode = sys.argv[1]
    qualify = os.environ.get("WEAVER_I2P_QUALIFY_PARALLEL") == "1"
    if qualify:
        require(sys.argv[1:] == ["parallel", "weaver"], "qualification requires parallel weaver")
    if mode in ("replacement", "blackout"):
        require(sys.argv[2:] == ["weaver"], "native recovery probes require weaver alone")
        print(f"recovery_probe={mode} comparable=false", flush=True)
    waves = int(os.environ.get("WEAVER_I2P_COMPARE_WAVES", defaults[mode]))
    plan(mode, waves)
    ids = compare.checked("check")
    compare.require_stock(ids)
    for role in sys.argv[2:]:
        transfer(ids, role, mode, waves, qualify=qualify)
