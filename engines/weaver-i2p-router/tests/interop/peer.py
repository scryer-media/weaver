# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""A transient SAM tracker and two-piece peer, run by lab.py in the sidecar.

The control channel carries only public destinations and test events. SAM's
private session reply stays inside this process on the isolated network.
"""

import base64
from contextlib import closing
import hashlib
import os
import queue
import re
import secrets
import signal
import socket
import struct
import sys
import threading
from urllib.parse import unquote_to_bytes

PEERS = {"i2pd": "10.77.190.2", "java": "10.77.190.3"}
PIECE = b"A" * 1024
OTHER = b"B" * 1024
HASHES = hashlib.sha1(PIECE).digest() + hashlib.sha1(OTHER).digest()
INFO = b"d6:lengthi2048e4:name8:lab.data12:piece lengthi1024e6:pieces40:" + HASHES + b"e"
INFO_HASH = hashlib.sha1(INFO).digest()
HANDSHAKE = b"\x13BitTorrent protocol" + bytes(8) + INFO_HASH
PEER_ID = b"P" * 20


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def exact(stream, size):
    data = stream.read(size)
    require(len(data) == size, "short stream")
    return data


def line(stream):
    data = stream.readline(8192)
    require(data.endswith(b"\n"), "missing or oversized line")
    return data.rstrip(b"\r\n")


def request(stream, command, expected):
    stream.write(command + b"\n")
    stream.flush()
    fields = line(stream).split()
    require(fields[:2] == expected.split(), "unexpected SAM response")
    params = dict(field.split(b"=", 1) for field in fields[2:] if b"=" in field)
    result = params.get(b"RESULT", b"UNKNOWN")
    require(result == b"OK", expected.decode() + " failed: " + result[:40].decode("ascii", "replace"))
    return params


def sam(host):
    with closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as sock:
        sock.bind(("10.77.190.4", 0))
        sock.connect((host, 7656))
        stream = sock.makefile("rwb", buffering=8192)
    request(stream, b"HELLO VERSION MIN=3.1 MAX=3.1", b"HELLO REPLY")
    return stream


def destination(raw):
    require(re.fullmatch(rb"[a-zA-Z0-9~-]{516,1024}={0,2}", raw), "invalid destination")
    wire = base64.b64decode(raw, altchars=b"-~", validate=True)
    require(len(wire) == 387 + int.from_bytes(wire[385:387], "big"), "not a public destination")
    return hashlib.sha256(wire).digest()


def tracker(stream, peer, expected=INFO_HASH):
    parts = line(stream).split(b" ")
    require(len(parts) == 3 and parts[0] == b"GET" and parts[2] in (b"HTTP/1.0", b"HTTP/1.1"),
            "expected an HTTP GET")
    path, _, query = parts[1].partition(b"?")
    require(path == b"/announce", "unexpected tracker path")
    values = {}
    for pair in query.split(b"&"):
        key, sep, value = pair.partition(b"=")
        require(sep and key not in values, "malformed announce parameter")
        values[key] = unquote_to_bytes(value.replace(b"+", b" "))
    require(values.get(b"info_hash") == expected and len(values.get(b"peer_id", b"")) == 20
            and values.get(b"compact") == b"1", "invalid compact announce")
    for _ in range(64):
        if not line(stream):
            break
    else:
        raise SystemExit("too many HTTP headers")
    body = b"d8:intervali300e5:peers" + str(len(peer)).encode("ascii") + b":" + peer + b"e"
    stream.write(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/plain\r\nContent-Length: "
                 + str(len(body)).encode() + b"\r\n\r\n" + body)
    stream.flush()
    return values


BLOCK = 16384
CONTENT = (b"A" * BLOCK, b"B" * BLOCK)
ENGINE_INFO = (b"d6:lengthi32768e4:name8:lab.data12:piece lengthi16384e6:pieces40:"
               + b"".join(hashlib.sha1(piece).digest() for piece in CONTENT) + b"e")
ENGINE_HASH = hashlib.sha1(ENGINE_INFO).digest()


def engine_peer(stream, seed):
    header = HANDSHAKE[:28] + ENGINE_HASH
    stream.write(header + PEER_ID)
    stream.flush()
    hello = exact(stream, 68)
    require(hello[:20] == header[:20] and hello[28:48] == ENGINE_HASH, "wrong engine handshake")

    def send(body):
        stream.write(struct.pack(">I", len(body)) + body)
        stream.flush()

    send(b"\x05\xc0" if seed else b"\x05\x00")
    send(b"\x01" if seed else b"\x02")
    done = set()
    for _ in range(128):
        size = struct.unpack(">I", exact(stream, 4))[0]
        require(size <= BLOCK + 9, "oversize peer message")
        msg = exact(stream, size)
        if not seed and msg == b"\x01":
            for index in range(2):
                send(struct.pack(">BIII", 6, index, 0, BLOCK))
        elif seed and msg[:1] == b"\x06":
            index, begin, length = struct.unpack(">III", msg[1:])
            require(index < 2 and begin == 0 and length == BLOCK, "bad block request")
            send(struct.pack(">BII", 7, index, 0) + CONTENT[index])
            done.add(index)
        elif not seed and msg[:1] == b"\x07":
            index, begin = struct.unpack(">II", msg[1:9])
            require(index < 2 and begin == 0 and msg[9:] == CONTENT[index], "bad seed data")
            done.add(index)
        if len(done) == 2:
            return
    raise SystemExit("piece transfer incomplete")


def exchange(stream, outgoing, expected):
    stream.write(struct.pack(">I", len(outgoing)) + outgoing)
    stream.flush()
    require(exact(stream, 4) == struct.pack(">I", len(expected)), "wrong frame length")
    require(exact(stream, len(expected)) == expected, "wrong BitTorrent frame or piece bytes")


def torrent(stream):
    stream.write(HANDSHAKE + PEER_ID)
    stream.flush()
    handshake = exact(stream, 68)
    require(handshake[:48] == HANDSHAKE and handshake[48:] != PEER_ID, "bad peer handshake")
    exchange(stream, b"\x05\x80", b"\x05\x40")
    exchange(stream, b"\x02", b"\x02")
    exchange(stream, b"\x01", b"\x01")
    exchange(stream, struct.pack(">BIII", 6, 1, 0, 1024), struct.pack(">BIII", 6, 0, 0, 1024))
    exchange(stream, struct.pack(">BII", 7, 0, 0) + PIECE, struct.pack(">BII", 7, 1, 0) + OTHER)


def read_commands(commands):
    # Closing the controller's pipe must interrupt a blocked SAM accept or
    # peer read. Use raw input so interpreter shutdown cannot hold a stdin lock.
    pending = bytearray()
    while True:
        byte = os.read(0, 1)
        if not byte or len(pending) >= 2048:
            os.kill(os.getpid(), signal.SIGINT)
            return
        pending.extend(byte)
        if byte == b"\n":
            commands.put(bytes(pending))
            if pending == b"QUIT\n":
                return
            pending.clear()


def serve(host):
    session = b"ID=lab" + secrets.token_hex(8).encode("ascii")
    commands = queue.Queue(maxsize=1)
    threading.Thread(target=read_commands, args=(commands,), daemon=True).start()
    with closing(sam(host)) as control:
        request(control, b"SESSION CREATE STYLE=STREAM " + session + b" DESTINATION=TRANSIENT SIGNATURE_TYPE=7 "
                b"inbound.length=0 outbound.length=0 inbound.lengthVariance=0 outbound.lengthVariance=0 "
                b"inbound.quantity=1 outbound.quantity=1 inbound.allowZeroHop=true outbound.allowZeroHop=true "
                b"i2cp.dontPublishLeaseSet=false i2cp.leaseSetType=3 i2cp.leaseSetEncType=6,4",
                b"SESSION STATUS")
        address = request(control, b"NAMING LOOKUP NAME=ME", b"NAMING REPLY")[b"VALUE"]
        peer = destination(address)
        print("READY", address.decode("ascii"), flush=True)
        while True:
            command = commands.get()
            if command == b"QUIT\n":
                return
            op, _, remote = command.rstrip(b"\n").partition(b" ")
            with closing(sam(host)) as stream:
                if op == b"ANNOUNCE" or (op in (b"TRACKER", b"PEER", b"SEED") and not remote):
                    request(stream, b"STREAM ACCEPT " + session + b" SILENT=false", b"STREAM STATUS")
                    print("ACCEPTING", flush=True)
                    destination(line(stream).split(b" ")[0])
                elif op in (b"CALL", b"FETCH"):
                    destination(remote)
                    request(stream, b"STREAM CONNECT " + session + b" SILENT=false DESTINATION=" + remote, b"STREAM STATUS")
                else:
                    raise SystemExit("expected TRACKER, PEER, CALL or QUIT")
                if op == b"TRACKER":
                    tracker(stream, peer)
                elif op == b"ANNOUNCE":
                    values = tracker(stream, destination(remote) if remote else b"", ENGINE_HASH)
                    event = values.get(b"event", b"")
                    require(event in (b"started", b"completed", b"stopped"), "unexpected event")
                    print("EVENT", event.decode("ascii"), int(values[b"left"]), flush=True)
                elif op in (b"SEED", b"FETCH"):
                    engine_peer(stream, op == b"SEED")
                else:
                    torrent(stream)
            print("OK", flush=True)


if __name__ == "__main__":
    require(len(sys.argv) == 2 and sys.argv[1] in PEERS, "expected i2pd or java")
    with open("/proc/net/route", encoding="ascii") as routes:
        next(routes)
        routes = [row.split() for row in routes]
    require(len(routes) == 1 and routes[0][2] == "00000000"
            and (routes[0][1], routes[0][7]) in {("00BE4D0A", "00FFFFFF"), ("00004C0A", "0000FCFF")},
            "expected only the isolated lab route")
    try:
        serve(PEERS[sys.argv[1]])
    except KeyboardInterrupt:
        pass
