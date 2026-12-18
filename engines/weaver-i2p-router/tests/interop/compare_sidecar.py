# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Transient SAM echo destination and reference origin in the private pipe sidecar."""

from contextlib import closing
import queue
import secrets
import sys
import threading

from peer import PEERS, destination, exact, line, read_commands, request, require, sam

# One wave is four 8192-byte frames. No new wave until all four are echoed.
WAVE = 4 * 8192


def session(control, hops, relay=None):
    handle = b"ID=compare" + secrets.token_hex(8).encode("ascii")
    options = [b"SESSION CREATE STYLE=STREAM", handle,
               b"DESTINATION=TRANSIENT SIGNATURE_TYPE=7",
               b"i2cp.dontPublishLeaseSet=false i2cp.leaseSetType=3 i2cp.leaseSetEncType=6,4"]
    if relay:
        options.append(b"explicitPeers=" + relay.encode("ascii"))
    for prefix in (b"inbound.", b"outbound."):
        options.extend(prefix + field for field in (
            b"length=" + str(hops).encode("ascii"), b"lengthVariance=0", b"quantity=1",
            b"backupQuantity=0", b"allowZeroHop=" + (b"false" if hops else b"true")))
    request(control, b" ".join(options), b"SESSION STATUS")
    return handle


def count(raw):
    require(raw.isdigit() and len(raw) <= 5 and 1 <= int(raw) <= 65536, "invalid wave count")
    return int(raw)


def shared_echo(host, handle, waves):
    # Only one pending SAM accept per destination. Start the next accept
    # after this one has a peer, then echo all three independently.
    from concurrent.futures import ThreadPoolExecutor

    def echo(stream):
        with closing(stream):
            for _ in range(waves):
                stream.write(exact(stream, WAVE))
                stream.flush()
            require(exact(stream, 1) == b"+", "missing shared echo acknowledgement")

    with ThreadPoolExecutor(max_workers=3) as workers:
        tasks = []
        for _ in range(3):
            stream = sam(host)
            request(stream, b"STREAM ACCEPT " + handle + b" SILENT=false", b"STREAM STATUS")
            print("+", end="", flush=True)
            destination(line(stream).split(b" ")[0])
            tasks.append(workers.submit(echo, stream))
        for task in tasks:
            task.result()


def receiver():
    commands = queue.Queue(maxsize=1)
    threading.Thread(target=read_commands, args=(commands,), daemon=True).start()
    # A separate destination forces forwarding through the Java hop.
    transit = sys.argv[1] == "transit"
    host = PEERS["java"] if sys.argv[1] == "receiver" else sys.argv[2]
    with closing(sam(host)) as control:
        handle = session(control, 1, sys.argv[3]) if transit else session(control, 0)
        remote = request(control, b"NAMING LOOKUP NAME=ME", b"NAMING REPLY")[b"VALUE"]
        destination(remote)
        print(remote.decode("ascii"), flush=True)
        while True:
            command = commands.get()
            if command == b"QUIT\n":
                return
            if command.startswith(b"SHARED "):
                shared_echo(host, handle, count(command[7:].strip()))
                print("+", end="", flush=True)
                continue
            renewal = command == b"RENEW\n"
            waves = 65536 if renewal else count(command.strip())
            with closing(sam(host)) as stream:
                request(stream, b"STREAM ACCEPT " + handle + b" SILENT=false", b"STREAM STATUS")
                print("+", end="", flush=True)
                destination(line(stream).split(b" ")[0])
                for wave in range(1, waves + 1):
                    try:
                        first = stream.read(1)
                        if renewal and first == b"+":
                            break
                        data = first + stream.read(WAVE - 1) if first else b""
                        require(len(data) == WAVE, f"echo short stream wave={wave} "
                                f"received_bytes={len(data)} expected_bytes={WAVE}")
                        stream.write(data)
                        stream.flush()
                    except OSError:
                        sys.exit(f"echo stream error wave={wave}")
                else:
                    # Keep the socket alive until the final response was verified.
                    require(exact(stream, 1) == b"+", "missing completion acknowledgment")
            print("+", end="", flush=True)


def origin():
    host = PEERS["java" if sys.argv[1] == "java-origin" else "i2pd"]
    remote = line(sys.stdin.buffer)
    destination(remote)
    waves = count(line(sys.stdin.buffer))
    with closing(sam(host)) as control, closing(sam(host)) as stream:
        handle = session(control, 2, sys.argv[2] if sys.argv[1] == "matched-origin" else None)
        request(stream, b"STREAM CONNECT " + handle + b" SILENT=false DESTINATION=" + remote,
                b"STREAM STATUS")
        print("+", end="", flush=True)
        for _ in range(waves):
            stream.write(exact(sys.stdin.buffer, WAVE))
            stream.flush()
            # Expose each arrival to the host measuring echo stalls.
            remaining = WAVE
            while remaining:
                chunk = stream.read1(remaining)
                require(chunk, "short reference echo")
                sys.stdout.buffer.write(chunk)
                sys.stdout.buffer.flush()
                remaining -= len(chunk)
        require(exact(sys.stdin.buffer, 1) == b"+", "missing client acknowledgment")
        stream.write(b"+")
        stream.flush()
        require(stream.read(1) == b"", "unexpected trailing data")


with open("/proc/net/route", encoding="ascii") as routes:
    next(routes)
    rows = [row.split() for row in routes]
require(len(rows) == 1 and rows[0][1:3] == ["00004C0A", "00000000"]
        and rows[0][7] == "0000FCFF", "expected only the isolated multi-hop lab route")
try:
    {"receiver": receiver, "transit": receiver, "east": receiver,
     "origin": origin, "java-origin": origin, "matched-origin": origin}[sys.argv[1]]()
except KeyboardInterrupt:
    pass
