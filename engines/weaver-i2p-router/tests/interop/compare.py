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
    return ["podman", "exec", "-i", pipe, "python3", "-B", "-u", "-c", code, action]


def measure(role, identity):
    sample = host if role == "weaver" else lambda: hop("i2pd", identity)
    require(exact(sys.stdin.buffer, 1) == b"+", "missing warmup completion")
    threads, first = sample()
    start = time.monotonic()
    print("+", end="", flush=True)
    verified = int.from_bytes(exact(sys.stdin.buffer, 8), "big")
    elapsed = time.monotonic() - start
    current, last = sample()
    require(current == threads and first.keys() == last.keys(), "unstable sampling counters")
    if "uptime" in first:
        elapsed = last["uptime"] - first["uptime"]
    cpu = last["cpu_ns"] - first["cpu_ns"]
    require(cpu >= 0 and 0 < verified <= 2**31, "invalid sample or verified byte count")
    print(f"origin={role} sample_s={elapsed:.6f} rss_kib_before={first['rss_kib']} "
          f"rss_kib_after={last['rss_kib']} cpu_ns={cpu} cpu_ns_per_verified_byte={cpu / verified:.3f}",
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


def checked(action):
    # Verify the entire topology at startup. A long transfer launches its
    # sampler later, when the next lab configuration may already be on disk.
    # The sampler only needs the existing network and its own endpoint.
    lab.check_network()
    if action in ("check", "receiver", "smoke"):
        peers = ("i2pd", "java", *lab.HOPS)
        for name in peers:
            if not (lab.STATE / f"{name}.dat").is_file():
                sys.exit(f"Missing public record for {name}. Check the up-multi lab topology.")
        required = ("pipe", *peers)
    else:
        required = {"origin": ("pipe", "i2pd"), "i2pd": ("i2pd",), "weaver": ()}[action]
    identities = {}
    for name in required:
        if not (lab.STATE / f"{name}.id").is_file():
            sys.exit(f"Missing fixture ID for {name}. Check the up-multi lab topology.")
        identities[name] = lab.owned(name)[0]
    return identities


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("check", "receiver", "origin", "i2pd", "weaver", "smoke"):
        sys.exit("Expected check, receiver, origin, i2pd, weaver or smoke")
    action = sys.argv[1]
    ids = checked(action)
    if action == "check":
        print("Verified the private fixture IDs and public records")
    elif action == "smoke":
        smoke(ids["pipe"])
    elif action in ("origin", "receiver"):
        os.execvp("podman", command(ids["pipe"], action))
    else:
        measure(action, ids.get("i2pd"))
