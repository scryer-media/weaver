# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver


"""Private relay helper. Executed only inside the isolated pipe container."""

import base64
from contextlib import ExitStack
import hashlib
import os
import re
import secrets
import select
import socket
import sys

PEERS = {"i2pd": "10.80.190.2", "java": "10.80.190.3"}
LOCAL = "10.80.190.4"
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
    code = next((field[7:] for field in fields if re.fullmatch(rb"RESULT=[A-Z_]{1,32}", field)),
                b"UNKNOWN")
    verb = command.split(maxsplit=2)[1].split(b"=")[0]
    require(line.endswith(b"\n") and fields[:2] == reply.split() and b"RESULT=OK" in fields,
            "SAM did not accept " + verb.decode("ascii") + " (" + code.decode("ascii") + ")")
    return dict(field.split(b"=", 1) for field in fields[2:] if b"=" in field)


def connect(stack, name):
    link = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_STREAM))
    link.bind((LOCAL, 0))
    link.connect((PEERS[name], 7656))
    stream = stack.enter_context(link.makefile("rwb"))
    sam(stream, b"HELLO VERSION MIN=3.1 MAX=3.1", b"HELLO REPLY")
    return stream


def session(stack, name, key):
    control = connect(stack, name)
    handle = b"ID=relay" + secrets.token_hex(8).encode("ascii")
    options = [b"SESSION CREATE STYLE=STREAM", handle,
               b"DESTINATION=TRANSIENT SIGNATURE_TYPE=7",
               b"i2cp.dontPublishLeaseSet=false i2cp.leaseSetType=3 i2cp.leaseSetEncType=4",
               b"explicitPeers=" + key]
    for prefix in (b"inbound.", b"outbound."):
        options.extend(prefix + field for field in (
            b"length=1", b"lengthVariance=0", b"quantity=1",
            b"backupQuantity=0", b"allowZeroHop=false", b"explicitPeers=" + key))
    sam(control, b" ".join(options), b"SESSION STATUS")
    public = sam(control, b"NAMING LOOKUP NAME=ME", b"NAMING REPLY")[b"VALUE"]
    require(re.fullmatch(b"[a-zA-Z0-9~-]{512,2048}={0,2}", public), "Invalid SAM destination")
    print(name, "accepted relay session", file=sys.stderr)
    return handle, public


def build(key):
    with ExitStack() as stack:
        server, address = session(stack, "java", key)
        caller, origin = session(stack, "i2pd", key)
        incoming = connect(stack, "java")
        sam(incoming, b"STREAM ACCEPT " + server + b" SILENT=false", b"STREAM STATUS")
        digest = hashlib.sha256(base64.b64decode(address, altchars=b"-~", validate=True)).digest()
        emit(b"+" + base64.b32encode(digest).lower().rstrip(b"="))
        require(os.read(0, 1) == b"+", "Publication was not observed")
        print("Observed destination at remote floodfill", file=sys.stderr)
        outgoing = connect(stack, "i2pd")
        sam(outgoing, b"STREAM CONNECT " + caller + b" SILENT=false DESTINATION=" + address,
            b"STREAM STATUS")
        require(incoming.readline(8192).split()[:1] == [origin], "Unexpected stream origin")
        emit(b"+")
        require(os.read(0, 1) == b"+", "Missing relay measurement request")
        for sender, receiver in ((outgoing, incoming), (incoming, outgoing)):
            payload = secrets.token_bytes(32768)
            sender.write(payload)
            sender.flush()
            require(receiver.read(len(payload)) == payload, "Corrupt relay transfer")
            emit(b"+")
        os.read(0, 1)


def listen():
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
            if source[0] in PEERS.values():
                break
            link.close()
    with link:
        emit(socket.inet_aton(source[0]) + source[1].to_bytes(2, "big"))
        bridge(link)


def tcp(peer):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as link:
        link.bind((LOCAL, 0))
        link.connect((peer, PORT))
        emit(b"+")
        bridge(link)


def bridge(link):
    reading = [0, link]
    while True:
        ready, _, _ = select.select(reading, [], [])
        if link in ready:
            data = link.recv(16384)
            if not data:
                return
            emit(data)
        if 0 in ready:
            data = os.read(0, 16384)
            if data:
                link.sendall(data)
            else:
                link.shutdown(socket.SHUT_WR)
                reading.remove(0)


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
    require(len(rows) == 1 and rows[0][1:3] == ["00BE500A", "00000000"] and rows[0][7] == "00FFFFFF",
            "Expected only the isolated relay network")
    action, name, key = sys.argv[1:]
    require(name in PEERS and re.fullmatch("[a-zA-Z0-9~-]{43}=", key), "Invalid relay fixture")
    if action == "build":
        build(key.encode("ascii"))
    elif action == "tcp":
        tcp(PEERS[name])
    elif action == "udp":
        udp(PEERS[name])
    elif action == "listen":
        listen()
    else:
        raise SystemExit("Unexpected relay action")
