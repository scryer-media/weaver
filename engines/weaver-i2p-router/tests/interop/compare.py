# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Drive the private two-origin comparison without exposing a host network socket."""

import base64
import os
import subprocess
import sys
import time

import lab
from peer import destination, exact, line, require
from samples import hop, host


def command(pipe, action):
    # Load the same SAM protocol helpers as the torrent peer without mounting
    # any host file or copying a private session key out of the container.
    support = (lab.HERE / "peer.py").read_text()
    code = ("import sys, types\npeer = sys.modules['peer'] = types.ModuleType('peer')\n"
            f"exec({support!r}, peer.__dict__)\n"
            + (lab.HERE / "compare_sidecar.py").read_text())
    args = [lab.ENGINE, "exec", "-i"]
    if os.environ.get("WEAVER_I2P_TRACE_WAVES") == "1":
        args.extend(["--env", "WEAVER_I2P_TRACE_WAVES=1"])
    args.extend([pipe, "python3", "-B", "-u", "-c", code, action])
    if action == "transit":
        args.extend([lab.HOPS["east"], lab.router_key((lab.STATE / "java.dat").read_bytes())])
    elif action == "east":
        args.append(lab.HOPS["east"])
    elif action in ("matched-origin", "shared-origin", "linux-origin"):
        args.append(",".join(lab.router_key((lab.STATE / f"{name}.dat").read_bytes())
                             for name in ("west", "north")))
    return args


def measure(role, identity):
    sample = host if role == "weaver" else lambda: hop(role, identity)
    require(exact(sys.stdin.buffer, 1) == b"+", "missing warmup completion")
    load_start = os.getloadavg()[0]
    threads, first = sample()
    start = time.monotonic()
    print("+", end="", flush=True)
    verified = int.from_bytes(exact(sys.stdin.buffer, 8), "big")
    elapsed = time.monotonic() - start
    current, last = sample()
    load_end = os.getloadavg()[0]
    require(current == threads and first.keys() == last.keys(), "unstable sampling counters")
    if "uptime" in first:
        elapsed = last["uptime"] - first["uptime"]
    cpu = last["cpu_ns"] - first["cpu_ns"]
    require(cpu >= 0 and 0 < verified <= 2**31, "invalid sample or verified byte count")
    print(f"origin={role} sample_s={elapsed:.6f} rss_kib_before={first['rss_kib']} "
          f"rss_kib_after={last['rss_kib']} cpu_ns={cpu} cpu_ns_per_verified_byte={cpu / verified:.3f} "
          f"cpu_seconds_per_verified_GB={cpu / verified:.3f} "
          f"host_load1_start={load_start:.2f} host_load1_end={load_end:.2f}",
          file=sys.stderr)


def smoke(pipe):
    def start(action):
        return subprocess.Popen(command(pipe, action), stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def send(child, data):
        child.stdin.write(data)
        child.stdin.flush()

    with start("receiver") as receiver:
        remote = line(receiver.stdout)
        key = base64.b32encode(destination(remote)).lower().rstrip(b"=")
        subprocess.run([sys.executable, "-B", lab.HERE / "lab.py", "published"], input=key, check=True)
        send(receiver, b"1\n")
        require(exact(receiver.stdout, 1) == b"+", "echo peer not ready")
        with start("origin") as origin:
            send(origin, remote + b"\n1\n")
            require(exact(origin.stdout, 1) == b"+", "reference router not ready")
            data = os.urandom(32768)
            send(origin, data)
            require(exact(origin.stdout, len(data)) == data, "echo mismatch")
            send(origin, b"+")
            require(exact(receiver.stdout, 1) == b"+", "echo peer missed completion")
            require(origin.wait() == 0, "reference router failed")
        send(receiver, b"QUIT\n")
        require(receiver.wait() == 0, "echo peer failed")
    print("i2pd two-hop origin verified 32768 echoed bytes on network 77")


def shared(pipe):
    """Reference side of private_shared_remote_limit on the same pinned lab."""
    from contextlib import ExitStack

    def start(args):
        return stack.enter_context(subprocess.Popen(args, stdin=subprocess.PIPE,
                                                    stdout=subprocess.PIPE, bufsize=0))

    def ready(process):
        require(exact(process.stdout, 1) == b"+", "missing reference signal")

    with ExitStack() as stack:
        peer = start(command(pipe, "transit"))
        remote = line(peer.stdout)
        key = base64.b32encode(destination(remote)).lower().rstrip(b"=")
        subprocess.run([sys.executable, "-B", lab.HERE / "lab.py", "published-multi"],
                       input=key, check=True)
        origin = start(command(pipe, "shared-origin"))
        origin.stdin.write(remote + b"\n")
        peer.stdin.write(b"SHARED 12\n")
        for _ in range(3):
            ready(peer)
            origin.stdin.write(b"+")
        ready(origin)
        sampler = start([sys.executable, "-B", __file__, "i2pd"])
        sampler.stdin.write(b"+")
        ready(sampler)
        origin.stdin.write(b"+")
        verified = exact(origin.stdout, 8)
        require(int.from_bytes(verified, "big") == 3 * 8 * 32768, "missing shared waves")
        sampler.stdin.write(verified)
        require(sampler.wait() == 0, "reference sample failed")
        origin.stdin.write(b"+")
        ready(peer)
        peer.stdin.write(b"QUIT\n")
        require(origin.wait() == 0 and peer.wait() == 0, "shared reference failed")


def require_stock(ids):
    """Refuse provisioned up-load fixtures in stock endpoint comparisons."""
    # Read only the configured profile flags. Never copy an entire router
    # configuration (which may include keys) to the controller.
    script = r"""
    /^[[:space:]]*(netid|router\.networkID)[[:space:]]*=[[:space:]]*77[[:space:]]*$/ {network++}
    /^[[:space:]]*(bandwidth[[:space:]]*=|i2np\.bandwidth\.)/ {limits++}
    END {print network+0,limits+0}
    """
    for name in ("i2pd", "java", *lab.HOPS):
        user, config = ("i2p", "router.config") if name == "java" else ("i2pd", "i2pd.conf")
        flags = lab.podman("exec", "--user", user, ids[name], "awk", script,
                           f"/tmp/interop/{config}")
        require(flags.split() == [b"1", b"0"], f"Expected stock network 77 limits for {name}")
    print("profile=stock network=77", flush=True)


def checked(action):
    # Verify the entire topology at startup. A long transfer launches its
    # sampler later, when the next lab configuration may already be on disk.
    # The sampler only needs the existing network and its own endpoint.
    lab.check_network()
    if action in ("check", "receiver", "transit", "east", "smoke", "shared"):
        peers = ("i2pd", "java", *lab.HOPS)
        for name in peers:
            if not (lab.STATE / f"{name}.dat").is_file():
                sys.exit(f"Missing public record for {name}. Check the up-multi lab topology.")
        required = ("pipe", *peers)
    else:
        required = {"origin": ("pipe", "i2pd"), "java-origin": ("pipe", "java"),
                    "matched-origin": ("pipe", "i2pd", "west", "north"),
                    "i2pd": ("i2pd",), "java": ("java",), "weaver": ()}[action]
    identities = {}
    for name in required:
        if not (lab.STATE / f"{name}.id").is_file():
            sys.exit(f"Missing fixture ID for {name}. Check the up-multi lab topology.")
        identities[name] = lab.owned(name)[0]
    return identities


if __name__ == "__main__":
    sessions = ("origin", "java-origin", "matched-origin", "receiver", "transit", "east")
    if len(sys.argv) != 2 or sys.argv[1] not in (*sessions, "check", "i2pd", "java", "weaver", "smoke", "shared"):
        sys.exit("Invalid comparison action")
    action = sys.argv[1]
    ids = checked(action)
    if action == "check":
        print("Verified the private fixture IDs and public records")
    elif action == "smoke":
        smoke(ids["pipe"])
    elif action == "shared":
        shared(ids["pipe"])
    elif action in sessions:
        os.execvp(lab.ENGINE, command(ids["pipe"], action))
    else:
        measure(action, ids.get(action))
