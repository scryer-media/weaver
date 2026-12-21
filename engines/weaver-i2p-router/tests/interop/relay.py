# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver


"""Two reference routers, a pipe sidecar, and one seeded Weaver RouterInfo.

The ignored test supplies a fresh RELAY_RUN for every fixture. After an
interrupted run, verify the recorded IDs and use that run's RELAY_RUN with
relay.py down. Standard output is a binary protocol.
"""

import base64
import hashlib
import json
import os
import re
import subprocess
import sys

from lab import (ENGINE, HERE, I2PD, IMAGES, ISOLATION, JAVA, PREFIX, STATE as ROOT,
                 image_present, network_create, network_facts, podman)

STATE = ROOT / "relay"
NETWORK = "weaver-relay-77" if ENGINE == "podman" else f"{PREFIX}-relay-77"
OWNER = "weaver.relay.owner"
RUN = os.environ.get("RELAY_RUN", "")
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
    require(owner == RUN, "Relay run mismatch")
    if name == "network":
        item = json.loads(podman("network", "inspect", identity))[0]
        net_id, net_name, labels, internal, dns = network_facts(item)
        require(net_id == identity and net_name == NETWORK,
                "Relay network ownership mismatch")
        require(internal and not dns,
                "Refusing a network with external access or DNS")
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
    require(len(rows) == 1 and rows[0].split()[1:3] == [b"00BE500A", b"00000000"]
            and rows[0].split()[7] == b"00FFFFFF", "Unexpected relay network route")
    return identity


def down():
    if not STATE.exists() or not any(STATE.iterdir()):
        return
    require(read("owner", "[0-9a-f]{32}") == RUN, "Refusing another run's relay fixture")
    for name in ("pipe", "i2pd", "java", "network"):
        path = STATE / (name + ".id")
        if path.exists():
            identity = owned(name)
            if name == "network":
                podman("network", "rm", identity)
            else:
                podman("rm", "-f", *(("--time=0",) if ENGINE == "podman" else ()), identity)
            path.unlink()
    for record in ("key", "owner"):
        (STATE / record).unlink(missing_ok=True)


def seed(name, info, key):
    identity = checked(name)
    subdir = "/tmp/interop/netDb/r" + key[0]
    subprocess.run([ENGINE, "exec", "-i", "--user", USERS[name], identity, "sh", "-ec",
                    'mkdir -p "$1"; cat > "$1/routerInfo-$2.dat"', "seed", subdir, key],
                   input=info, check=True)


def seed_reference(name, peer):
    end = 387 + int.from_bytes(peer[385:387], "big")
    require(387 <= end < len(peer) - 64, "Invalid reference identity")
    key = base64.b64encode(hashlib.sha256(peer[:end]).digest(), altchars=b"-~")
    seed(name, peer, key.decode("ascii"))


def start():
    size = int.from_bytes(sys.stdin.buffer.read(2), "big")
    require(387 < size <= 3072, "Unexpected Weaver RouterInfo size")
    info = sys.stdin.buffer.read(size)
    end = 387 + int.from_bytes(info[385:387], "big")
    require(len(info) == size and end < len(info) - 64
            and all(field in info[end:-64] for field in (
                b"NTCP2", b"10.80.190.4", b"19777", b"netId=\x0277;")),
            "Expected the published network 77 router")
    key = base64.b64encode(hashlib.sha256(info[:end]).digest(), altchars=b"-~").decode("ascii")
    for role in HOSTS:
        image_present(IMAGES[role])
    STATE.mkdir(parents=True, exist_ok=True)
    require(not any(STATE.iterdir()), "Recorded relay fixture exists. Run relay.py down first.")
    write("owner", RUN)
    try:
        write("key", key)
        label = OWNER + "=" + RUN
        network_create("10.80.190.0/24", label, NETWORK)
        network = json.loads(podman("network", "inspect", NETWORK))[0]
        remember("network", network_facts(network)[0])
        owned("network")
        for role in HOSTS:
            identity = podman(
                "run", "-d", "--network", NETWORK, "--label", label, "--pull=never",
                *ISOLATION,
                "--cap-drop=all", "--security-opt=no-new-privileges",
                "--entrypoint", "/bin/sh", "--ip", f"10.80.190.{HOSTS[role]}",
                "--name", NETWORK + "-" + role, IMAGES[role], "-c", "exec tail -f /dev/null",
            ).decode().strip()
            remember(role, identity)
            checked(role)

        # Load both floodfills' signed identities before creating the
        # destinations. No contact outside this fixture is possible.
        for name in USERS:
            seed(name, info, key)
        seed_reference("java", launch("i2pd"))
        daemon = checked("i2pd")
        podman("exec", daemon, "sh", "-ec",
               'pid=$(cat /tmp/interop.pid); test "$(cat /proc/$pid/comm)" = i2pd-daemon; kill -TERM "$pid"')
        java = launch("java")
        while podman("exec", daemon, "sh", "-ec",
                     'if test -d /proc/$(cat /tmp/interop.pid); then echo running; fi'):
            pass
        seed_reference("i2pd", java)
        for peer in (launch("i2pd"), java):
            sys.stdout.buffer.write(len(peer).to_bytes(2, "big") + peer)
        sys.stdout.buffer.flush()
    except BaseException:
        down()
        raise


def launch(name):
    identity = checked(name)
    # Exploratory tunnels stay local. SAM alone requests transit.
    command = I2PD.replace("netid=77", "netid=77\nnotransit=true") if name == "i2pd" else JAVA
    command = 'echo "$$" > /tmp/interop.pid\n' + command.replace("10.77.190.", "10.80.190.")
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
    addr = f"10.80.190.{HOSTS[name]}".encode("ascii")
    require(387 < len(peer) <= 3072 and all(field in peer for field in
            (b"NTCP2", addr, b"19777", b"pq=\x014;", b"netId=\x0277;")),
            "Reference has no published private hybrid NTCP2 address")
    return peer


def published():
    target = sys.stdin.buffer.read(52)
    require(re.fullmatch(rb"[a-z2-7]{52}", target), "Invalid destination")
    identity = checked("i2pd")
    with subprocess.Popen([ENGINE, "exec", identity, "tail", "-n", "+1",
                           "-f", "/tmp/interop/router.log"], stdout=subprocess.PIPE) as log:
        try:
            for row in log.stdout:
                if row.rstrip().endswith(b"NetDb: LeaseSet2 updated: " + target):
                    return
            raise SystemExit("Router log closed before publication")
        finally:
            log.terminate()


def bridge(action, name):
    checked(name)
    identity = checked("pipe")
    program = (HERE / "relay_sidecar.py").read_text(encoding="utf-8")
    args = [action, name, read("key", "[a-zA-Z0-9~-]{43}=")]
    os.execvp(ENGINE, [ENGINE, "exec", "-i", identity,
                        "python3", "-u", "-c", program, *args])


if __name__ == "__main__":
    require(re.fullmatch("[0-9a-f]{32}", RUN), "Missing relay run label")
    if sys.argv[1:] == ["down"]:
        down()
    elif sys.argv[1:] == ["published"]:
        published()
    else:
        require(len(sys.argv) == 3 and sys.argv[2] in USERS,
                "Expected start|build|tcp|listen|udp and a reference, or down")
        action, role = sys.argv[1:]
        if action == "start":
            start()
        else:
            require(action in ("build", "tcp", "listen", "udp"), "Unknown relay action")
            bridge(action, role)
