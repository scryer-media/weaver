# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver


"""Private relay helper. Executed only inside the isolated pipe container."""

import os
import re
import secrets
import select
import socket
import sys

PEERS = {"i2pd": "10.77.190.2", "java": "10.77.190.3"}
LOCAL = "10.77.190.4"
PORT = 19777
MAX = 1360


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def emit(data):
    view = memoryview(data)
    while view:
        view = view[os.write(1, view):]


def sam(stream, command, reply):
    stream.write(command + b"\n")
    stream.flush()
    line = stream.readline(8192)
    fields = line.split()
    # Never forward or log a SAM reply, which may include private keys.
    require(line.endswith(b"\n") and fields[:2] == reply.split() and b"RESULT=OK" in fields,
            "SAM did not accept the relay session")


def build(peer, key):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as link:
        link.bind((LOCAL, 0))
        link.connect((peer, 7656))
        with link.makefile("rwb") as control:
            sam(control, b"HELLO VERSION MIN=3.1 MAX=3.1", b"HELLO REPLY")
            # i2pd reads the bare option. Java accepts per-pool hints and
            # has just this one remote router for normal peer selection.
            options = [b"SESSION CREATE STYLE=STREAM ID=relay" + secrets.token_hex(8).encode("ascii"),
                       b"DESTINATION=TRANSIENT SIGNATURE_TYPE=7",
                       b"i2cp.dontPublishLeaseSet=true i2cp.leaseSetType=3 i2cp.leaseSetEncType=4",
                       b"explicitPeers=" + key]
            for prefix in (b"inbound.", b"outbound."):
                options.extend(prefix + field for field in (
                    b"length=1", b"lengthVariance=0", b"quantity=1",
                    b"backupQuantity=0", b"allowZeroHop=false", b"explicitPeers=" + key))
            sam(control, b" ".join(options), b"SESSION STATUS")
            emit(b"+")
            os.read(0, 1)


def listen(peer):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((LOCAL, PORT))
        server.listen(1)
        emit(b"+")
        while True:
            ready, _, _ = select.select((0, server), [], [])
            if 0 in ready:
                return
            link, source = server.accept()
            if source[0] == peer:
                break
            link.close()
    with link:
        emit(source[1].to_bytes(2, "big"))
        while True:
            ready, _, _ = select.select((0, link), [], [])
            if link in ready:
                data = link.recv(16384)
                if not data:
                    return
                emit(data)
            if 0 in ready:
                data = os.read(0, 16384)
                if not data:
                    return
                link.sendall(data)


def udp(peer):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.bind((LOCAL, PORT))
        link.connect((peer, PORT))
        emit(b"+")
        frame = bytearray()
        needed = 2
        while True:
            ready, _, _ = select.select((0, link), [], [])
            if link in ready:
                try:
                    data = link.recv(MAX + 1)
                except ConnectionRefusedError:
                    continue
                if 0 < len(data) <= MAX:
                    emit(len(data).to_bytes(2, "big") + data)
            if 0 in ready:
                data = os.read(0, needed - len(frame))
                if not data:
                    return
                frame.extend(data)
                if len(frame) != needed:
                    continue
                if needed == 2:
                    size = int.from_bytes(frame, "big")
                    require(0 < size <= MAX, "Invalid UDP frame length")
                    needed += size
                else:
                    require(link.send(frame[2:]) == needed - 2, "Incomplete UDP send")
                    frame.clear()
                    needed = 2


if __name__ == "__main__":
    with open("/proc/net/route", encoding="ascii") as routes:
        next(routes)
        rows = [row.split() for row in routes]
    require(len(rows) == 1 and rows[0][1:3] == ["00BE4D0A", "00000000"] and rows[0][7] == "00FFFFFF",
            "Expected only the isolated relay network")
    action, name, key = sys.argv[1:]
    require(name in PEERS and re.fullmatch("[a-zA-Z0-9~-]{43}=", key), "Invalid relay fixture")
    if action == "build":
        build(PEERS[name], key.encode("ascii"))
    elif action == "udp":
        udp(PEERS[name])
    elif action == "listen":
        listen(PEERS[name])
    else:
        raise SystemExit("Unexpected relay action")
