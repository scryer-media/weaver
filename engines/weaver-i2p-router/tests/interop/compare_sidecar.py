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


def session(control, hops):
    handle = b"ID=compare" + secrets.token_hex(8).encode("ascii")
    options = [b"SESSION CREATE STYLE=STREAM", handle,
               b"DESTINATION=TRANSIENT SIGNATURE_TYPE=7",
               b"i2cp.dontPublishLeaseSet=false i2cp.leaseSetType=3 i2cp.leaseSetEncType=6,4"]
    for prefix in (b"inbound.", b"outbound."):
        options.extend(prefix + field for field in (
            b"length=" + str(hops).encode("ascii"), b"lengthVariance=0", b"quantity=1",
            b"backupQuantity=0", b"allowZeroHop=" + (b"false" if hops else b"true")))
    request(control, b" ".join(options), b"SESSION STATUS")
    return handle


def count(raw):
    require(raw.isdigit() and len(raw) <= 5 and 1 <= int(raw) <= 65536, "invalid wave count")
    return int(raw)


def receiver():
    commands = queue.Queue(maxsize=1)
    threading.Thread(target=read_commands, args=(commands,), daemon=True).start()
    host = PEERS["java"]
    with closing(sam(host)) as control:
        handle = session(control, 0)
        remote = request(control, b"NAMING LOOKUP NAME=ME", b"NAMING REPLY")[b"VALUE"]
        destination(remote)
        print(remote.decode("ascii"), flush=True)
        while True:
            command = commands.get()
            if command == b"QUIT\n":
                return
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
    host = PEERS["i2pd"]
    remote = line(sys.stdin.buffer)
    destination(remote)
    waves = count(line(sys.stdin.buffer))
    with closing(sam(host)) as control, closing(sam(host)) as stream:
        handle = session(control, 2)
        request(stream, b"STREAM CONNECT " + handle + b" SILENT=false DESTINATION=" + remote,
                b"STREAM STATUS")
        print("+", end="", flush=True)
        for _ in range(waves):
            stream.write(exact(sys.stdin.buffer, WAVE))
            stream.flush()
            sys.stdout.buffer.write(exact(stream, WAVE))
            sys.stdout.buffer.flush()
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
    {"receiver": receiver, "origin": origin}[sys.argv[1]]()
except KeyboardInterrupt:
    pass
