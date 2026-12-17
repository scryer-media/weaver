# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Manual private NTCP2 interop fixture. Requires the three images cached locally.

Run lab.py up, then the ignored interop test, then lab.py down. Use lab.py
refresh before rerunning with a new RouterInfo from the same running peers.
"""

import json
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
STATE = HERE.parents[3] / "target" / "i2p-interop"
NET = "weaver-ntcp2-77"
LABEL = "weaver.interop=ntcp2-77"
IMAGES = {
    "i2pd": "docker.io/purplei2p/i2pd@sha256:cd608e7f967cf76f87d2e86ef37673bb23132f72b3c8fe486d7e21a8dda89d60",
    "java": "docker.io/geti2p/i2p@sha256:2150431b4555c88080032ca16161d8578c9282f208cdee37c521b79f9f497806",
    "pipe": "docker.io/library/python@sha256:62dfff558065d2b648ff3cf8e22c3222b92f21d68006d2f3b6e3201260407f14",
}

# Give i2pd an empty local seed archive so even a completely empty netDb
# cannot lead it to the public reseed list. Java disables reseeding directly.
I2PD = r"""set -eu
mkdir -p /tmp/interop
cat > /tmp/interop/i2pd.conf <<EOF
netid=77
# i2pd processes direct database lookups only as a floodfill.
floodfill=true
reservedrange=false
nat=false
ipv4=true
ipv6=false
host=10.77.190.2
address4=10.77.190.2
port=19777
log=stdout
loglevel=info
[ntcp2]
enabled=true
published=true
port=19777
version=4
[ssu2]
enabled=false
[reseed]
zipfile=/tmp/interop/empty.zip
[nettime]
enabled=false
[http]
enabled=false
[httpproxy]
enabled=false
[socksproxy]
enabled=false
[sam]
enabled=false
[upnp]
enabled=false
[addressbook]
enabled=false
EOF
printf "PK\005\006" > /tmp/interop/empty.zip
head -c 18 /dev/zero >> /tmp/interop/empty.zip
exec i2pd --datadir=/tmp/interop --conf=/tmp/interop/i2pd.conf > /tmp/interop/router.log 2>&1"""
JAVA = """set -eu
mkdir -p /tmp/interop
cat > /tmp/interop/router.config <<EOF
router.networkID=77
router.reseedDisable=true
# The bundled bogon list includes this fixture's private subnet.
router.blocklist.enable=false
router.rejectStartupTime=0
router.clientConfigFile=/tmp/interop/clients.config
time.disabled=true
i2np.allowLocal=true
i2np.udp.enable=false
i2np.upnp.enable=false
i2np.ntcp.enable=true
i2np.ntcp.autoip=false
i2np.ntcp.autoport=false
i2np.ntcp.hostname=10.77.190.3
i2np.ntcp.port=19777
i2np.ntcp.ipv6=false
i2cp.disableInterface=true
EOF
touch /tmp/interop/clients.config
exec java -Xmx256m -cp "/i2p/lib/*" -Di2p.dir.base=/i2p -Di2p.dir.config=/tmp/interop -Di2p.dir.router=/tmp/interop -Di2p.dir.pid=/tmp/interop -Di2p.dir.log=/tmp/interop -Drouter.configLocation=/tmp/interop/router.config -Dtime.disabled=true -Djava.net.preferIPv4Stack=true net.i2p.router.RouterLaunch > /tmp/interop/router.log 2>&1"""


def podman(*args):
    return subprocess.check_output(["podman", *args])


def record(name, identity):
    if not re.fullmatch(r"[0-9a-f]{64}", identity):
        sys.exit(f"Unexpected ID for {name}")
    with (STATE / f"{name}.id").open("x") as handle:
        print(identity, file=handle)


def owned(name):
    identity = (STATE / f"{name}.id").read_text().strip()
    if not re.fullmatch(r"[0-9a-f]{64}", identity):
        sys.exit(f"Invalid ID for {name}")
    kind = "network" if name == "network" else "container"
    data = json.loads(podman(kind, "inspect", identity))[0]
    if kind == "network":
        if data["id"] != identity or data["name"] != NET:
            sys.exit("Network ownership mismatch")
        labels = data["labels"]
    else:
        expected = f"weaver-ntcp2-{name}"
        if data["Id"] != identity or data["Name"].lstrip("/") != expected:
            sys.exit(f"Container ownership mismatch for {name}")
        labels = data["Config"]["Labels"]
    if labels.get("weaver.interop") != "ntcp2-77":
        sys.exit(f"Missing fixture label on {name}")
    return identity, data


def check_network():
    _, network = owned("network")
    if not network["internal"] or network["dns_enabled"]:
        sys.exit("Refusing a network with external access or DNS")


def up():
    STATE.mkdir(parents=True, exist_ok=True)
    if any(STATE.glob("*.id")):
        sys.exit("Existing fixture records found. Use refresh or down.")
    for image in IMAGES.values():
        podman("image", "exists", image)
    podman("network", "create", "--internal", "--disable-dns", "--subnet",
           "10.77.190.0/24", "--label", LABEL, NET)
    network = json.loads(podman("network", "inspect", NET))[0]
    record("network", network["id"])
    check_network()
    for number, (name, image) in enumerate(IMAGES.items(), start=2):
        identity = podman(
            "run", "-d", "--network", NET, "--label", LABEL, "--pull=never",
            "--image-volume=ignore", "--http-proxy=false", "--dns=none",
            "--cap-drop=all", "--security-opt=no-new-privileges",
            "--entrypoint", "/bin/sh", "--ip", f"10.77.190.{number}",
            "--name", f"weaver-ntcp2-{name}", image, "-c", "exec tail -f /dev/null",
        ).decode().strip()
        record(name, identity)
        routes = podman("exec", identity, "cat", "/proc/net/route").splitlines()[1:]
        if len(routes) != 1 or routes[0].split()[1:3] != [b"00BE4D0A", b"00000000"]:
            sys.exit("Unexpected IPv4 route")
    i2pd, _ = owned("i2pd")
    java, _ = owned("java")
    pid = 'echo "$$" > /tmp/interop.pid\n'
    podman("exec", "-d", i2pd, "sh", "-c", pid + I2PD)
    podman("exec", "-d", "--user", "i2p", java, "sh", "-c", pid + JAVA)
    refresh()


def refresh():
    check_network()
    # Read only the signed, public RouterInfo. Keys stay in the container.
    for name, user, ip in (("i2pd", "i2pd", b"10.77.190.2"), ("java", "i2p", b"10.77.190.3")):
        identity, _ = owned(name)
        # Wait for the actual listener. The startup shell execs the router
        # in place, so a dead child fails the check during startup.
        probe = """
if grep -q ':4D41 .* 0A ' /proc/net/tcp && test -s /tmp/interop/router.info; then
    cat /tmp/interop/router.info
else
    kill -0 "$(cat /tmp/interop.pid)"
fi"""
        info = b""
        while not info:
            info = podman("exec", "--user", user, identity, "sh", "-c", probe)
        expected = (b"NTCP2", ip, b"19777", b"pq=\x014;", b"netId=\x0277;")
        if not all(field in info for field in expected):
            sys.exit(f"{name} is not ready. Inspect /tmp/interop/router.log and use refresh.")
        (STATE / f"{name}.dat").write_bytes(info)
        print(f"{name} listening on {ip.decode()}:19777, network 77")


def down():
    for name in ("pipe", "java", "i2pd", "network"):
        path = STATE / f"{name}.id"
        if not path.exists():
            continue
        identity, _ = owned(name)
        if name == "network":
            podman("network", "rm", identity)
        else:
            podman("rm", "-f", identity)
        path.unlink()


if __name__ == "__main__":
    actions = {"up": up, "refresh": refresh, "down": down}
    if len(sys.argv) != 2 or sys.argv[1] not in actions:
        sys.exit("expected up, refresh or down")
    actions[sys.argv[1]]()
