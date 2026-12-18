# SPDX-License-Identifier: GPL-3.0-or-later
"""Run offline transfers with the Rust rtc::interop::bridge test binary.

Build with cargo test --locked --offline -p weaver-torrent --lib --no-run.
Pass that test executable and a cached Linux image containing python3 and
qbittorrent-nox with WebTorrent support. Roles describe the Weaver side.
Use --seed --relay to include the TCP-only upstream. For --chromium,
--firefox or --chrome use a cached image with Playwright and that browser
installed. Chrome requests the branded channel and never falls back.
Firefox needs unshare, ip and user namespaces for its loopback-only route.
For --webtorrent use a cached image with Python 3.10+, Node and WebTorrent
3.x importable from its working directory. Its WebRTC implementation must
support IPv4 loopback. The only tracker and STUN server are local fixtures.
For --anacrolix ELF use a Python 3.10+ image and the Linux test executable
built from native/anacrolix.go.
For the independent 1 GiB echo use --chromium --echo and the binary built
by cargo test --locked --offline -p weaver-webrtc --test offline_echo --no-run.
To use a native peer instead, replace --chromium with --echo-peer ELF and
use an image with Python 3.10+. See echo.py for its signalling protocol
and native/ for the Pion and libdatachannel adapter build instructions.

Use --matrix to run both roles, each downloading, seeding and relaying
from a TCP upstream (or just both roles for --echo).

    python3 e2e/webtorrent/peer.py TORRENT_BINARY IMAGE --firefox --matrix
    python3 e2e/webtorrent/peer.py ECHO_BINARY IMAGE --echo --echo-peer ELF --matrix
"""
import argparse
from collections import deque
from dataclasses import dataclass, field
import os
from pathlib import Path
import subprocess
import threading
import time


@dataclass
class Traffic:
    verified: bool = False
    handshake_datagrams: int = 0
    largest_datagram: int = 0
    peak_checks: int = 0
    peak_replies: int = 0
    requests: deque = field(default_factory=lambda: deque(maxlen=101), repr=False)
    replies: deque = field(default_factory=lambda: deque(maxlen=101), repr=False)

    def record(self, data):
        # Observe only outer packet types. Never retain SDP or packet bodies.
        if data[0] in (20, 21, 22, 23):
            self.largest_datagram = max(self.largest_datagram, len(data))
            if data[0] in (20, 22):
                self.handshake_datagrams += 1
        elif len(data) >= 20 and data[4:8] == b"\x21\x12\xa4\x42":
            if data[:2] == b"\x00\x01":
                window = self.requests
            elif data[:2] in (b"\x01\x01", b"\x01\x11"):
                # Includes invalid and duplicate replies. This bounds how many
                # could have reached authentication, without retaining IDs.
                window = self.replies
            else:
                return
            now = time.monotonic_ns()
            while window and window[0] <= now - 1_000_000_000:
                window.popleft()
            window.append(now)
            self.peak_checks = max(self.peak_checks, len(self.requests))
            self.peak_replies = max(self.peak_replies, len(self.replies))


def forward(source, target, traffic):
    with target:
        while True:
            header = source.read(4)
            if not header:
                return
            size = int.from_bytes(header, "big")
            if len(header) != 4 or not 0 < size <= 1024 * 1024:
                break
            data = source.read(size)
            if len(data) != size:
                return
            traffic.record(data)
            try:
                target.write(header + data)
                target.flush()
            except BrokenPipeError:
                return
            if data == b"VERIFIED":
                traffic.verified = True
                return
    # A seeding Rust test emits its text footer instead of a verification
    # frame. Close the destination first and let the writer finish cleanly.
    with source:
        while source.read(65536):
            pass


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("binary", type=Path)
    parser.add_argument("image")
    client_kind = parser.add_mutually_exclusive_group()
    for browser in ("chromium", "firefox", "chrome"):
        client_kind.add_argument("--" + browser, action="store_const", const=browser, dest="browser")
    client_kind.add_argument("--echo-peer", type=Path)
    client_kind.add_argument("--anacrolix", type=Path)
    client_kind.add_argument("--webtorrent", action="store_true")
    parser.add_argument("--echo", action="store_true")
    parser.add_argument("--matrix", action="store_true")
    parser.add_argument("--offer", action="store_true")
    parser.add_argument("--seed", action="store_true")
    parser.add_argument("--relay", action="store_true")
    parser.add_argument("--size", type=int)
    args = parser.parse_args()
    if args.echo_peer and not args.echo:
        parser.error("--echo-peer requires --echo")
    native = args.echo_peer or args.anacrolix
    if native:
        if not native.is_file() or ":" in str(native.resolve()):
            parser.error("expected a mountable Linux executable")
        with native.open("rb") as executable:
            if executable.read(4) != b"\x7fELF":
                parser.error("expected a Linux executable")
    if args.echo and (not (args.browser or args.echo_peer) or args.seed or args.size is not None):
        parser.error("--echo requires a browser or --echo-peer and a fixed size without --seed")
    if args.size is None:
        args.size = 262263
    if args.relay and not args.seed:
        parser.error("--relay requires --seed")
    if args.image.startswith("-") or not 1 <= args.size <= 64 * 1024 * 1024:
        parser.error("invalid image or transfer size")
    if not args.matrix:
        return transfer(args)
    if args.offer or args.seed or args.relay:
        parser.error("--matrix selects its own roles")
    modes = [(False, False)]
    if not args.echo:
        modes.extend([(True, False), (True, True)])
    for seed, relay in modes:
        for offer in (False, True):
            case = argparse.Namespace(**vars(args))
            case.seed, case.relay, case.offer = seed, relay, offer
            transfer(case)


def transfer(args):
    torrent_client = "webtorrent" if args.webtorrent else "qbittorrent-nox"
    native = args.echo_peer or args.anacrolix
    client_name = args.browser or (native.name if native else torrent_client)
    print(f"{client_name} echo={args.echo} seed={args.seed} offer={args.offer} relay={args.relay}", flush=True)
    env = dict(os.environ, RTC_SEED=str(int(args.seed)), RTC_OFFER=str(int(args.offer)),
               RTC_RELAY=str(int(args.relay)), RTC_SIZE=str(args.size))
    case = "offline_echo" if args.echo else "rtc::interop::bridge::offline_client"
    # Parallel libtest writes a progress line to stdout during long transfers.
    # Serial libtest leaves the binary frame stream alone after READY.
    test = [args.binary.resolve(), "--ignored", "--exact", case, "--nocapture", "--test-threads=1"]
    client = ["podman", "run", "--rm", "--pull=never", "--network=none",
              "--cap-drop=all", "--security-opt=no-new-privileges", "--no-healthcheck", "-i"]
    if args.browser:
        adapter = Path(__file__).with_name("chromium.cjs").read_text()
        client.append("--shm-size=256m")
        if args.browser == "firefox":
            # Firefox's sandbox needs chroot. ICE requires a default route
            # even when gathering only loopback. Keep that route inside a
            # nested user and network namespace with no external interfaces.
            client += [
                "--user=1000:1000", "--cap-add=SYS_CHROOT", "--entrypoint=unshare",
                args.image, "-Urn", "sh", "-ec",
                'HOME=$(mktemp -d); export HOME; ip link set lo up; '
                'ip route add default dev lo src 127.0.0.1; exec node "$@"',
                "node",
            ]
        else:
            client += ["--entrypoint=node", args.image]
        peer_script = Path(__file__).with_name("browser.js").read_text()
        client += ["-e", adapter, peer_script, args.browser]
    elif args.echo_peer:
        here = Path(__file__).resolve().parent
        client += ["--read-only", "--user=1000:1000",
                   "-v", f"{args.echo_peer.resolve()}:/peer:ro",
                   "-v", f"{here / 'echo.py'}:/suite/echo.py:ro",
                   "-v", f"{here / 'qbittorrent.py'}:/suite/qbittorrent.py:ro",
                   "--entrypoint=python3", args.image, "-Bu", "/suite/echo.py"]
    else:
        adapter = Path(__file__).with_name("qbittorrent.py").read_text()
        if args.anacrolix:
            client += ["-v", f"{args.anacrolix.resolve()}:/peer:ro"]
        client += ["--user=1000:1000", "--env=HOME=/tmp", "--entrypoint=python3",
                   args.image, "-u", "-c", adapter]
        if args.webtorrent:
            client += ["--webtorrent", Path(__file__).with_name("webtorrent.mjs").read_text()]
        if args.anacrolix:
            client.append("--anacrolix")
    pipes = dict(stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    with subprocess.Popen(test, env=env, **pipes) as peer:
        for line in peer.stdout:
            if line.rstrip().endswith(b"READY"):
                break
        else:
            raise RuntimeError("Rust adapter did not start")
        with subprocess.Popen(client, **pipes) as remote:
            sent, received = Traffic(), Traffic()
            outgoing = threading.Thread(target=forward, args=(peer.stdout, remote.stdin, sent))
            outgoing.start()
            forward(remote.stdout, peer.stdin, received)
            outgoing.join()
            codes = peer.wait(), remote.wait()
            if any(codes) or not received.verified or (not args.seed and not sent.verified):
                raise RuntimeError(f"unverified transfer, exit status {codes}")
    print(f"outgoing {sent}, incoming {received}")
    size = 1 << 30 if args.echo else args.size
    print(f"verified {size} bytes", flush=True)


if __name__ == "__main__":
    main()
