# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Private NTCP2, SSU2 and SAM interop fixture. Requires three cached images.

Run lab.py up, then the ignored interop test, then lab.py down. Use lab.py
refresh before rerunning with a new RouterInfo from the same running peers.
The test controls a transient peer through lab.py peer java or lab.py peer i2pd.
Use up-udp to also enable SSU2 and udp [java|i2pd] for framed datagrams.
up-multi-tcp starts the up-multi routers with NTCP2 only.
up-load and up-load-tcp raise every router's bandwidth to 64 MiB/s.
Set WEAVER_I2P_TRACE_BUILDS=1 with up to log the transit requests Java drops
or throttles. What it refuses while it starts writes no line.
Run lab.py transit after up-load and before the ignored fault tests: it
returns once every running router accepts a transit build.
"""

import base64
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
STATE = HERE.parents[3] / "target" / "i2p-interop"
# WEAVER_I2P_LAB_ENGINE selects the container engine: podman (the default)
# or docker. Docker fixtures carry their own name prefix.
ENGINE = os.environ.get("WEAVER_I2P_LAB_ENGINE", "podman")
if ENGINE not in ("podman", "docker"):
    sys.exit("WEAVER_I2P_LAB_ENGINE must be podman or docker")
PREFIX = {"podman": "weaver-ntcp2", "docker": "weaver-i2p-lab"}[ENGINE]
NET = f"{PREFIX}-77"
# Docker has no switch for these: its containers point their resolver at
# their own loopback, and nothing proxies an internal network.
ISOLATION = {
    "podman": ("--image-volume=ignore", "--http-proxy=false", "--dns=none"),
    "docker": ("--dns=127.0.0.1",),
}[ENGINE]
LABEL = "weaver.interop=ntcp2-77"
IMAGES = {
    "i2pd": "docker.io/purplei2p/i2pd@sha256:d7fd52d8adab97a561884d8ce743a4bc03e9abcb41d9c356a52eddaed612483c",
    "java": "docker.io/geti2p/i2p@sha256:a2569d38e31f56934c6b2c6842ad1b0f1435218645140532ddf5ec0a51dd1e29",
    "pipe": "docker.io/library/python@sha256:3ed2b2d6f92e4b4fce1ae0ea0e6759f05799626387ec288962e947565ab7d3dc",
}
# WEAVER_I2P_LAB_IMAGE_I2PD, _JAVA and _PIPE replace a pin on a host whose
# platform it does not cover. A replacement is pinned by digest as well; the
# pipe needs only python3.
for _name in IMAGES:
    _image = os.environ.get(f"WEAVER_I2P_LAB_IMAGE_{_name.upper()}")
    if _image is not None:
        if not re.fullmatch(r"[a-z0-9./_-]+@sha256:[0-9a-f]{64}", _image):
            sys.exit(f"WEAVER_I2P_LAB_IMAGE_{_name.upper()} must be pinned by digest")
        IMAGES[_name] = _image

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
enabled=true
address=10.77.190.2
port=7656
[exploratory]
inbound.length=0
outbound.length=0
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
# A local destination always looks up records on another floodfill.
router.floodfillParticipant=true
# The bundled bogon list includes this fixture's private subnet.
router.blocklist.enable=false
# Java takes no less than 90 seconds here, and 10 minutes when it is unset.
router.rejectStartupTime=0
router.clientConfigFile=/tmp/interop/clients.config
router.inboundPool.length=0
router.inboundPool.lengthVariance=0
router.outboundPool.length=0
router.outboundPool.lengthVariance=0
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
cat > /tmp/interop/clients.config <<EOF
clientApp.0.main=net.i2p.sam.SAMBridge
clientApp.0.name=SAMBridge
clientApp.0.args=sam.keys 10.77.190.3 7656
clientApp.0.startOnLoad=true
clientApp.0.delay=0
EOF
exec java -Xmx256m -cp "/i2p/lib/*" -Di2p.dir.base=/i2p -Di2p.dir.config=/tmp/interop -Di2p.dir.router=/tmp/interop -Di2p.dir.pid=/tmp/interop -Di2p.dir.log=/tmp/interop -Drouter.configLocation=/tmp/interop/router.config -Dtime.disabled=true -Djava.net.preferIPv4Stack=true net.i2p.router.RouterLaunch > /tmp/interop/router.log 2>&1"""


def podman(*args):
    return subprocess.check_output([ENGINE, *args])


def image_present(image):
    podman("image", "exists" if ENGINE == "podman" else "inspect", image)


def network_create(subnet, label, name):
    dns = ("--disable-dns",) if ENGINE == "podman" else ()
    podman("network", "create", "--internal", *dns, "--subnet", subnet, "--label", label, name)


def network_facts(data):
    """Id, name, labels, internal and DNS of an inspected network."""
    if ENGINE == "podman":
        return data["id"], data["name"], data["labels"], data["internal"], data["dns_enabled"]
    return data["Id"], data["Name"], data["Labels"] or {}, data["Internal"], False


def remove(identity):
    podman("rm", "-f", identity)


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
        net_id, net_name, labels, _, _ = network_facts(data)
        if net_id != identity or net_name != NET:
            sys.exit("Network ownership mismatch")
    else:
        expected = f"{PREFIX}-{name}"
        if data["Id"] != identity or data["Name"].lstrip("/") != expected:
            sys.exit(f"Container ownership mismatch for {name}")
        labels = data["Config"]["Labels"]
    if labels.get("weaver.interop") != "ntcp2-77":
        sys.exit(f"Missing fixture label on {name}")
    return identity, data


def check_network():
    _, network = owned("network")
    _, _, _, internal, dns = network_facts(network)
    if not internal or dns:
        sys.exit("Refusing a network with external access or DNS")


# Four distinct /16s let default three-hop paths survive a refusing relay.
HOPS = {"east": "10.78.190.5", "west": "10.79.190.6", "north": "10.76.190.7"}


def up(udp=False, multi=False, load=False):
    STATE.mkdir(parents=True, exist_ok=True)
    if any(STATE.glob("*.id")):
        sys.exit("Existing fixture records found. Use refresh or down.")
    for image in IMAGES.values():
        image_present(image)
    network_create("10.76.0.0/14" if multi else "10.77.190.0/24", LABEL, NET)
    network = json.loads(podman("network", "inspect", NET))[0]
    record("network", network_facts(network)[0])
    check_network()
    images = dict(IMAGES)
    if multi:
        images.update({name: IMAGES["i2pd"] for name in HOPS})
    for number, (name, image) in enumerate(images.items(), start=2):
        identity = podman(
            "run", "-d", "--network", NET, "--label", LABEL, "--pull=never",
            *ISOLATION,
            "--cap-drop=all", "--security-opt=no-new-privileges",
            "--entrypoint", "/bin/sh", "--ip", HOPS.get(name, f"10.77.190.{number}"),
            "--name", f"{PREFIX}-{name}", image, "-c", "exec tail -f /dev/null",
        ).decode().strip()
        record(name, identity)
        routes = podman("exec", identity, "cat", "/proc/net/route").splitlines()[1:]
        subnet, mask = (b"00004C0A", b"0000FCFF") if multi else (b"00BE4D0A", b"00FFFFFF")
        if (len(routes) != 1 or routes[0].split()[1:3] != [subnet, b"00000000"]
                or routes[0].split()[7] != mask):
            sys.exit("Unexpected IPv4 route")
    i2pd, _ = owned("i2pd")
    java, _ = owned("java")
    daemon = I2PD
    router = JAVA
    records = []
    if os.getenv("WEAVER_I2P_TRACE_BUILDS") == "1":
        # The transit requests Java drops or throttles, with their hops. Its
        # start-up refusal logs nothing, and other answers only at DEBUG.
        records += ["logger.record.net.i2p.router.tunnel.pool.BuildHandler=INFO",
                    "logger.record.net.i2p.router.RouterThrottleImpl=INFO"]
    if records:
        router = """set -eu
mkdir -p /tmp/interop
(umask 077; cat > /tmp/interop/logger.config <<EOF
logger.dropDuplicates=false
logger.dropOnOverflow=false
logger.flushInterval=0
""" + "\n".join(records) + """
EOF
)
""" + router
    if load:
        # Explicitly provision a separate high-capacity lab. Normal up-multi
        # retains the stock reference limits for congestion measurements.
        daemon = daemon.replace("netid=77", "netid=77\nbandwidth=65536")
        limits = "\n".join(
            f"i2np.bandwidth.{direction}{burst}KBytesPerSecond=65536"
            for direction in ("inbound", "outbound") for burst in ("", "Burst")
        )
        router = router.replace("router.networkID=77", "router.networkID=77\n" + limits)
    if udp:
        daemon = daemon.replace("[ssu2]\nenabled=false", """[ssu2]
enabled=true
published=true
port=19777
mtu4=1484
version=4""")
        # Java advertises ML-KEM-768 when its IPv4 MTU permits it.
        router = router.replace("i2np.udp.enable=false", """i2np.udp.enable=true
i2np.udp.host=10.77.190.3
i2np.udp.internalPort=19777
i2np.udp.port=19777
i2np.udp.fixedPort=true
i2np.udp.allowDirect=true
i2np.udp.bindInterface=10.77.190.3
i2np.udp.ipv6=false""")
    pid = 'echo "$$" > /tmp/interop.pid\n'
    if multi:
        for name, ip in HOPS.items():
            identity, _ = owned(name)
            podman("exec", "-d", identity, "sh", "-c", pid + daemon.replace("10.77.190.2", ip))
            refresh((name,), udp)
            for target, user in (("i2pd", "i2pd"), ("java", "i2p")):
                seed(name, target, user)
            podman("exec", identity, "sh", "-ec",
                   'pid=$(cat /tmp/interop.pid); test "$(cat /proc/$pid/comm)" = i2pd-daemon; kill -TERM "$pid"')
    podman("exec", "-d", i2pd, "sh", "-c", pid + daemon)
    refresh(("i2pd",), udp)
    # Each router loads the other's signed public record at startup. Generate
    # the floodfill identity first, then restart just that process with its
    # original keys once the other identity exists.
    seed("i2pd", "java", "i2p")
    podman("exec", i2pd, "sh", "-ec",
           'pid=$(cat /tmp/interop.pid); test "$(cat /proc/$pid/comm)" = i2pd-daemon; kill -TERM "$pid"')
    podman("exec", "-d", "--user", "i2p", java, "sh", "-c", pid + router)
    (STATE / "java.start").write_text(pid + router)
    refresh(("java",), udp)
    while podman("exec", i2pd, "sh", "-ec",
                 'if test -d /proc/$(cat /tmp/interop.pid); then echo running; fi'):
        pass
    seed("java", "i2pd", "i2pd")
    if multi:
        for name, ip in HOPS.items():
            identity, _ = owned(name)
            while podman("exec", identity, "sh", "-ec",
                         'if test -d /proc/$(cat /tmp/interop.pid); then echo running; fi'):
                pass
            for other in ("i2pd", "java", *HOPS):
                if other != name:
                    seed(other, name, "i2pd")
            podman("exec", "-d", identity, "sh", "-c", pid + daemon.replace("10.77.190.2", ip))
            refresh((name,), udp)
    final = pid + daemon
    podman("exec", "-d", i2pd, "sh", "-c", final)
    (STATE / "i2pd.start").write_text(final)
    (STATE / "udp").write_text("1" if udp else "0")
    refresh(udp=udp)


def await_transit(names):
    """Return once each router has accepted a one-hop transit build.

    Java refuses every build for its first 90 seconds: RouterThrottleImpl
    raises a lower router.rejectStartupTime to that floor. The probe is a
    throwaway Weaver router, so no reference router's peer profile records
    those refusals.
    """
    subprocess.run(
        ["cargo", "test", "--locked", "--offline", "-p", "weaver-i2p-router",
         "--features", "test-support", "--lib", "--",
         "--ignored", "--exact", "tcp::tests::circuits::private_transit_ready", "--nocapture"],
        cwd=HERE.parents[1], env={**os.environ, "WEAVER_I2P_LAB_PEERS": ",".join(names)},
        check=True)


def restart(name):
    """Stop one reference router and start it again with its keys and settings.

    Returns once it listens again and accepts a transit build.
    """
    check_network()
    identity, _ = owned(name)
    # Each starts as up() started it: i2pd as the image's user, Java as i2p.
    user, comm = {"i2pd": ((), "i2pd-daemon"), "java": (("--user", "i2p"), "java")}[name]
    podman("exec", *user, identity, "sh", "-ec",
           f'pid=$(cat /tmp/interop.pid); test "$(cat /proc/$pid/comm)" = {comm}; kill -TERM "$pid"')
    while podman("exec", identity, "sh", "-ec",
                 'if test -d /proc/$(cat /tmp/interop.pid); then echo running; fi'):
        pass
    # The SAM port stays bound a while after the router exits; i2pd started
    # before it is free runs on without its SAM bridge.
    while podman("exec", identity, "sh", "-c", "grep -i ':1DE8 ' /proc/net/tcp /proc/net/tcp6"
                 " 2>/dev/null || true"):
        pass
    podman("exec", "-d", *user, identity, "sh", "-c", (STATE / f"{name}.start").read_text())
    refresh((name,), (STATE / "udp").read_text() == "1")
    await_transit((name,))
    print(f"{name} restarted", flush=True)


def router_key(info):
    cert_end = 387 + int.from_bytes(info[385:387], "big")
    if not 387 <= cert_end < len(info) <= 3072:
        sys.exit("Invalid seed identity")
    digest = hashlib.sha256(info[:cert_end]).digest()
    return base64.b64encode(digest, altchars=b"-~").decode("ascii")


def seed(source, target, user):
    identity, _ = owned(target)
    info = (STATE / f"{source}.dat").read_bytes()
    key = router_key(info)
    subdir = f"/tmp/interop/netDb/r{key[0]}"
    subprocess.run([ENGINE, "exec", "-i", "--user", user, identity, "sh", "-ec",
                    'mkdir -p "$1"; cat > "$1/routerInfo-$2.dat"', "seed", subdir, key],
                   input=info, check=True)


def udp_options(info, ip):
    # Parse address mappings separately. In particular NTCP2 also has
    # host, port, s and pq fields so a whole-record search is ambiguous.
    cursor = 387 + int.from_bytes(info[385:387], "big") + 8
    if not cursor < len(info) - 64 or len(info) > 3072:
        sys.exit("Invalid RouterInfo size")
    count = info[cursor]
    cursor += 1
    for _ in range(count):
        cursor += 9  # cost and expiration
        if cursor >= len(info) - 64:
            sys.exit("Truncated address")
        end = cursor + 1 + info[cursor]
        style = info[cursor + 1:end]
        cursor = end + 2 + int.from_bytes(info[end:end + 2], "big")
        if cursor > len(info) - 64:
            sys.exit("Truncated address options")
        if style != b"SSU2":
            continue
        options = info[end + 2:cursor]
        fields = (b"\x04host=\x0b" + ip + b";", b"\x04port=\x0519777;",
                  b"\x01v=\x012;", b"\x01i=\x2c", b"\x01s=\x2c")
        if all(field in options for field in fields):
            for offered in (b"4", b"4,3"):
                if b"\x02pq=" + bytes([len(offered)]) + offered + b";" in options:
                    return offered.decode()
    sys.exit("Missing published SSU2 address with hybrid version 4")


def refresh(names=("i2pd", "java"), udp=False):
    check_network()
    # Read only the signed, public RouterInfo. Keys stay in the container.
    for name, user, ip in (("i2pd", "i2pd", b"10.77.190.2"), ("java", "i2p", b"10.77.190.3"),
                           *((name, "i2pd", ip.encode()) for name, ip in HOPS.items())):
        if name not in names:
            continue
        identity, _ = owned(name)
        # Wait for the actual listener. The startup shell execs the router
        # in place, so a dead child fails the check during startup.
        probe = """
if grep -q ':4D41 .* 0A ' /proc/net/tcp && grep -q ':1DE8 .* 0A ' /proc/net/tcp && test -s /tmp/interop/router.info; then
    cat /tmp/interop/router.info
elif grep -q 'Exception in SAM bridge' /tmp/interop/router.log 2>/dev/null; then
    echo 'lab fault: SAM bridge failed to start' >&2
    exit 1
else
    kill -0 "$(cat /tmp/interop.pid)"
fi"""
        if udp:
            probe = probe.replace("if grep", "if grep -q ':4D41 ' /proc/net/udp && grep", 1)
        info = b""
        while not info:
            info = podman("exec", "--user", user, identity, "sh", "-c", probe)
        expected = (b"NTCP2", ip, b"19777", b"pq=\x014;", b"netId=\x0277;")
        caps = info.rpartition(b"\x04caps=")[2]
        if (not all(field in info for field in expected) or not caps
                or b"f" not in caps[1:1 + caps[0]]):
            sys.exit(f"{name} is not ready. Inspect /tmp/interop/router.log and use refresh.")
        extra = f" SSU2 19777 pq={udp_options(info, ip)}" if udp else ""
        (STATE / f"{name}.dat").write_bytes(info)
        print(f"{name} listening on {ip.decode()} NTCP2 19777{extra} SAM 7656, network 77")


def down():
    for name in ("pipe", "java", "i2pd", *HOPS, "network"):
        path = STATE / f"{name}.id"
        if not path.exists():
            continue
        identity, _ = owned(name)
        if name == "network":
            podman("network", "rm", identity)
        else:
            remove(identity)
        path.unlink()


def await_publication(names, target):
    from contextlib import ExitStack
    from queue import SimpleQueue
    from threading import Thread

    def observe(stream):
        for row in stream:
            if row.rstrip().endswith(b"NetDb: LeaseSet2 updated: " + target):
                result.put(True)
                return
        result.put(False)

    result = SimpleQueue()
    with ExitStack() as stack:
        for name in names:
            identity, _ = owned(name)
            log = stack.enter_context(subprocess.Popen(
                [ENGINE, "exec", identity, "tail", "-n", "+1", "-f", "/tmp/interop/router.log"],
                stdout=subprocess.PIPE))
            reader = Thread(target=observe, args=(log.stdout,), daemon=True)
            reader.start()
            stack.callback(reader.join)
            stack.callback(log.terminate)
        if not result.get():
            sys.exit("router log closed before publication")


if __name__ == "__main__":
    if sys.argv[1:] in (["published"], ["published-multi"]):
        # SAM READY precedes publication. Wait for this exact public
        # destination's signed record at the other floodfill.
        check_network()
        target = sys.stdin.buffer.readline(54).strip()
        if not re.fullmatch(rb"[a-z2-7]{52}", target):
            sys.exit("invalid test destination")
        # A multi lab's destination may store its record at any floodfill hop.
        multi = sys.argv[1] == "published-multi" or all((STATE / f"{hop}.id").exists() for hop in HOPS)
        names = ("i2pd", *HOPS) if multi else ("i2pd",)
        await_publication(names, target)
        sys.exit(0)
    if (len(sys.argv) == 3 and sys.argv[1] in ("peer", "udp", "fault")
            and (sys.argv[2] in ("java", "i2pd") or sys.argv[1] == "udp" and sys.argv[2] in HOPS)):
        check_network()
        identity, _ = owned("pipe")
        # WEAVER_I2P_LAB_NETEM impairs each SSU2 link Weaver opens: netem.py.
        netem = os.environ.get("WEAVER_I2P_LAB_NETEM") if sys.argv[1] == "udp" else None
        script = "netem" if netem else sys.argv[1]
        os.execvp(ENGINE, [ENGINE, "exec", "-i", identity, "python3", "-u", "-c",
                            (HERE / f"{script}.py").read_text(), sys.argv[2], *([netem] if netem else [])])
    actions = {"up": up, "up-udp": lambda: up(udp=True), "refresh": refresh, "down": down}
    actions["transit"] = lambda: await_transit(
        tuple(name for name in ("i2pd", "java", *HOPS) if (STATE / f"{name}.id").exists()))
    actions["up-multi"] = lambda: up(udp=True, multi=True)
    actions["up-multi-tcp"] = lambda: up(multi=True)
    actions["up-load"] = lambda: up(udp=True, multi=True, load=True)
    actions["up-load-tcp"] = lambda: up(multi=True, load=True)
    if len(sys.argv) == 3 and sys.argv[1] == "restart" and sys.argv[2] in ("java", "i2pd"):
        restart(sys.argv[2])
        sys.exit(0)
    if len(sys.argv) != 2 or sys.argv[1] not in actions:
        sys.exit("expected up, up-udp, up-multi, up-multi-tcp, up-load, up-load-tcp, transit, refresh, down, restart [java|i2pd] or (peer|udp|fault) [java|i2pd]")
    actions[sys.argv[1]]()
