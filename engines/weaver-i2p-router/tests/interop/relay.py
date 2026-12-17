# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver


"""One reference router, a pipe sidecar, and one seeded Weaver RouterInfo.

The ignored test runs start, tcp, udp and build for a single reference. Run
relay.py down between references and after an interrupted test. Standard
output is a binary protocol. Private destination material never leaves SAM.
"""

import base64
import hashlib
import json
import os
import re
import secrets
import subprocess
import sys

from lab import HERE, I2PD, JAVA, IMAGES, STATE as ROOT, podman

STATE = ROOT / "relay"
NETWORK = "weaver-relay-77"
OWNER = "weaver.relay.owner"
HOSTS = {"i2pd": 2, "java": 3, "pipe": 4}
USERS = {"i2pd": "i2pd", "java": "i2p"}


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def read(name, pattern):
    value = (STATE / name).read_text(encoding="ascii").strip()
    require(re.fullmatch(pattern, value), "Invalid relay fixture record")
    return value


def write(name, value):
    with (STATE / name).open("x", encoding="ascii") as handle:
        print(value, file=handle)


def remember(name, identity):
    require(re.fullmatch("[0-9a-f]{64}", identity), "Invalid Podman ID")
    write(name + ".id", identity)
    print("Recorded", name, identity, file=sys.stderr, flush=True)


def owned(name):
    identity = read(name + ".id", "[0-9a-f]{64}")
    owner = read("owner", "[0-9a-f]{32}")
    if name == "network":
        item = json.loads(podman("network", "inspect", identity))[0]
        require(item["id"] == identity and item["name"] == NETWORK,
                "Relay network ownership mismatch")
        require(item["internal"] and not item["dns_enabled"],
                "Refusing a network with external access or DNS")
        labels = item["labels"]
    else:
        item = json.loads(podman("container", "inspect", identity))[0]
        require(item["Id"] == identity and item["Name"].lstrip("/") == NETWORK + "-" + name,
                "Relay container ownership mismatch")
        labels = item["Config"]["Labels"]
    require(labels.get(OWNER) == owner, "Missing relay run label")
    return identity


def checked(name):
    owned("network")
    identity = owned(name)
    rows = podman("exec", identity, "cat", "/proc/net/route").splitlines()[1:]
    require(len(rows) == 1 and rows[0].split()[1:3] == [b"00BE4D0A", b"00000000"]
            and rows[0].split()[7] == b"00FFFFFF", "Unexpected relay network route")
    return identity


def down():
    for name in ("pipe", "i2pd", "java", "network"):
        path = STATE / (name + ".id")
        if path.exists():
            identity = owned(name)
            if name == "network":
                podman("network", "rm", identity)
            else:
                podman("rm", "-f", identity)
            path.unlink()
    for record in ("peer", "key", "owner"):
        (STATE / record).unlink(missing_ok=True)


def seed(name, info, key):
    identity = checked(name)
    subdir = "/tmp/interop/netDb/r" + key[0]
    subprocess.run(["podman", "exec", "-i", "--user", USERS[name], identity, "sh", "-ec",
                    'mkdir -p "$1"; cat > "$1/routerInfo-$2.dat"', "seed", subdir, key],
                   input=info, check=True)


def start(name):
    size = int.from_bytes(sys.stdin.buffer.read(2), "big")
    require(387 < size <= 3072, "Unexpected Weaver RouterInfo size")
    info = sys.stdin.buffer.read(size)
    end = 387 + int.from_bytes(info[385:387], "big")
    require(len(info) == size and end < len(info) - 64
            and all(field in info[end:-64] for field in (
                b"NTCP2", b"10.77.190.4", b"19777", b"netId=\x0277;")),
            "Expected the published network 77 router")
    key = base64.b64encode(hashlib.sha256(info[:end]).digest(), altchars=b"-~").decode("ascii")
    for role in (name, "pipe"):
        podman("image", "exists", IMAGES[role])
    STATE.mkdir(parents=True, exist_ok=True)
    require(not any(STATE.iterdir()), "Recorded relay fixture exists. Run relay.py down first.")
    owner = secrets.token_hex(16)
    write("owner", owner)
    try:
        write("peer", name)
        write("key", key)
        label = OWNER + "=" + owner
        podman("network", "create", "--internal", "--disable-dns", "--subnet",
               "10.77.190.0/24", "--label", label, NETWORK)
        network = json.loads(podman("network", "inspect", NETWORK))[0]
        remember("network", network["id"])
        owned("network")
        for role in (name, "pipe"):
            identity = podman(
                "run", "-d", "--network", NETWORK, "--label", label, "--pull=never",
                "--image-volume=ignore", "--http-proxy=false", "--dns=none",
                "--cap-drop=all", "--security-opt=no-new-privileges",
                "--entrypoint", "/bin/sh", "--ip", f"10.77.190.{HOSTS[role]}",
                "--name", NETWORK + "-" + role, IMAGES[role], "-c", "exec tail -f /dev/null",
            ).decode().strip()
            remember(role, identity)
            checked(role)

        seed(name, info, key)
        identity = checked(name)
        # Exploratory tunnels stay local. SAM alone requests transit.
        command = I2PD if name == "i2pd" else JAVA
        command = 'echo "$$" > /tmp/interop.pid\n' + command
        podman("exec", "-d", "--user", USERS[name], identity, "sh", "-c", command)
        probe = """
if grep -q ':4D41 .* 0A ' /proc/net/tcp && grep -q ':1DE8 .* 0A ' /proc/net/tcp && test -s /tmp/interop/router.info; then
    cat /tmp/interop/router.info
else
    kill -0 "$(cat /tmp/interop.pid)"
fi"""
        peer = b""
        while not peer:
            peer = podman("exec", "--user", USERS[name], identity, "sh", "-ec", probe)
        addr = f"10.77.190.{HOSTS[name]}".encode("ascii")
        require(387 < len(peer) <= 3072 and all(field in peer for field in
                (b"NTCP2", addr, b"19777", b"pq=\x014;", b"netId=\x0277;")),
                "Reference has no published private hybrid NTCP2 address")
        sys.stdout.buffer.write(len(peer).to_bytes(2, "big") + peer)
        sys.stdout.buffer.flush()
    except BaseException:
        down()
        raise


def bridge(action, name):
    require(read("peer", "java|i2pd") == name, "Wrong relay reference")
    checked(name)
    identity = checked("pipe")
    if action == "tcp":
        program = (HERE / "pipe.py").read_text(encoding="utf-8")
        args = [name]
    else:
        program = (HERE / "relay_sidecar.py").read_text(encoding="utf-8")
        args = [action, name, read("key", "[a-zA-Z0-9~-]{43}=")]
    os.execvp("podman", ["podman", "exec", "-i", identity,
                        "python3", "-u", "-c", program, *args])


if __name__ == "__main__":
    if sys.argv[1:] == ["down"]:
        down()
    else:
        require(len(sys.argv) == 3 and sys.argv[2] in USERS,
                "Expected start|build|tcp|listen|udp and a reference, or down")
        action, role = sys.argv[1:]
        if action == "start":
            start(role)
        else:
            require(action in ("build", "tcp", "listen", "udp"), "Unknown relay action")
            bridge(action, role)
