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
import time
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
    require(len(data) == size, f"EOF at offset {len(data)} of {size}")
    return data


def phase(*words):
    # Progress for the test's log, apart from the control lines on stdout.
    print("PEER", sys.argv[1], *words, file=sys.stderr, flush=True)


REPORT_SECS = 2.0
CHUNK = 1 << 20


class Progress:
    """Prints how far a transfer got, at most once per REPORT_SECS and at its end."""

    def __init__(self, what, size):
        self.what, self.size = what, size
        self.started = self.last = time.monotonic()

    def at(self, offset):
        now = time.monotonic()
        if now - self.last >= REPORT_SECS or offset == self.size:
            self.last = now
            phase(self.what, f"bytes={offset}/{self.size}", f"secs={now - self.started:.1f}")


def receive(stream, data, what):
    # A stream that ended early fails apart from one that carried other bytes.
    progress = Progress(what, len(data))
    got = 0
    while got < len(data):
        chunk = stream.read1(len(data) - got)
        require(chunk, f"{what}: EOF at offset {got} of {len(data)}")
        expected = data[got:got + len(chunk)]
        if chunk != expected:
            first = next(i for i, (a, b) in enumerate(zip(chunk, expected)) if a != b)
            raise SystemExit(f"{what}: mismatch at offset {got + first} of {len(data)}")
        got += len(chunk)
        progress.at(got)


def send(stream, data, what):
    # Offsets count bytes handed to SAM, not bytes the far side has read.
    progress = Progress(what, len(data))
    for start in range(0, len(data), CHUNK):
        stream.write(data[start:start + CHUNK])
        progress.at(min(start + CHUNK, len(data)))
    stream.flush()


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


def create(control, command):
    """Opens a SAM session on `control`; returns how long the router took."""
    started = time.monotonic()
    request(control, command, b"SESSION STATUS")
    return time.monotonic() - started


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
WINDOW = 64


def content(offset, size):
    # The engine test derives the same bytes: SHA-256 of a label and the
    # big-endian index of each 32-byte chunk.
    require(offset % 32 == 0 and size % 32 == 0, "unaligned payload range")
    first = offset // 32
    return b"".join(hashlib.sha256(b"weaver-lab" + struct.pack(">Q", first + k)).digest()
                    for k in range(size // 32))


class Shape:
    def __init__(self, length=2 * BLOCK, piece=BLOCK):
        require(0 < length <= 1 << 30 and piece % BLOCK == 0 and BLOCK <= piece <= 1 << 24
                and length % 32 == 0, "invalid payload shape")
        self.length = length
        self.piece = piece
        self.count = -(-length // piece)
        self.pieces = [content(i * piece, self.size(i)) for i in range(self.count)]
        self.hashes = [hashlib.sha1(data).digest() for data in self.pieces]
        hashes = b"".join(self.hashes)
        info = (b"d6:lengthi%de4:name8:lab.data12:piece lengthi%de6:pieces%d:"
                % (length, piece, len(hashes)) + hashes + b"e")
        self.hash = hashlib.sha1(info).digest()

    def size(self, index):
        return min(self.piece, self.length - index * self.piece)

    def blocks(self):
        return [(index, begin, min(BLOCK, self.size(index) - begin))
                for index in range(self.count) for begin in range(0, self.size(index), BLOCK)]


def bulk_header(stream):
    header = exact(stream, 9)
    size = struct.unpack(">Q", header[1:])[0]
    require(header[:1] in (b"W", b"R") and 0 < size <= 1 << 30 and size % 32 == 0, "bad bulk header")
    return header[:1], size


def bulk_sink(stream):
    # W: the origin writes `size` bytes and waits for "+". R: this side
    # writes them and waits for "+".
    op, size = bulk_header(stream)
    phase("sink", op.decode("ascii"), f"bytes={size}")
    data = content(0, size)
    if op == b"W":
        receive(stream, data, "sink received")
        stream.write(b"+")
        stream.flush()
    else:
        send(stream, data, "sink written")
        receive(stream, b"+", "sink acknowledgment")
    return op


def bulk_connect(host, handle, op, size, remote):
    data = content(0, size)
    with closing(sam(host)) as stream:
        request(stream, b"STREAM CONNECT " + handle + b" SILENT=false DESTINATION=" + remote, b"STREAM STATUS")
        phase("origin connected", op.decode("ascii"), f"bytes={size}")
        started = time.monotonic()
        stream.write(op + struct.pack(">Q", size))
        if op == b"W":
            send(stream, data, "origin written")
            receive(stream, b"+", "origin acknowledgment")
        else:
            stream.flush()
            receive(stream, data, "origin received")
            stream.write(b"+")
            stream.flush()
        return time.monotonic() - started


def bulk_origin(host, op, size, remote, hops):
    # A separate session: three-hop tunnels as the engine's address, or
    # zero-hop tunnels as this peer's torrent sessions.
    handle = b"ID=lab" + secrets.token_hex(8).encode("ascii")
    shape = (b"inbound.length=3 outbound.length=3 inbound.quantity=3 outbound.quantity=3 " if hops == 3 else
             b"inbound.length=0 outbound.length=0 inbound.quantity=1 outbound.quantity=1 "
             b"inbound.allowZeroHop=true outbound.allowZeroHop=true ")
    with closing(sam(host)) as control:
        secs = create(control, b"SESSION CREATE STYLE=STREAM " + handle + b" DESTINATION=TRANSIENT SIGNATURE_TYPE=7 "
                      + shape + b"inbound.lengthVariance=0 outbound.lengthVariance=0 "
                      b"i2cp.leaseSetType=3 i2cp.leaseSetEncType=6,4")
        phase("origin session created", f"hops={hops}", f"secs={secs:.1f}")
        return bulk_connect(host, handle, op, size, remote)


def engine_peer(stream, seed, shape):
    header = HANDSHAKE[:28] + shape.hash
    stream.write(header + PEER_ID)
    stream.flush()
    hello = exact(stream, 68)
    require(hello[:20] == header[:20] and hello[28:48] == shape.hash, "wrong engine handshake")

    def send(body):
        stream.write(struct.pack(">I", len(body)) + body)
        stream.flush()

    bits = bytearray(-(-shape.count // 8))
    if seed:
        for index in range(shape.count):
            bits[index // 8] |= 0x80 >> (index % 8)
    send(b"\x05" + bytes(bits))
    send(b"\x01" if seed else b"\x02")
    blocks = shape.blocks()
    known = set(blocks)
    pending = list(reversed(blocks))
    asked = set()
    served = set()
    received = {}
    verified = {}
    left = {index: shape.size(index) for index in range(shape.count)}
    unchoked = False

    def refill():
        while unchoked and pending and len(asked) < WINDOW:
            block = pending.pop()
            asked.add(block)
            send(struct.pack(">BIII", 6, *block))

    for _ in range(4 * len(blocks) + 256):
        size = struct.unpack(">I", exact(stream, 4))[0]
        require(size <= BLOCK + 9 + len(bits), "oversize peer message")
        msg = exact(stream, size)
        if not seed and msg == b"\x01":
            unchoked = True
            refill()
        elif not seed and msg == b"\x00":
            # A choke drops every outstanding request.
            unchoked = False
            pending.extend(asked)
            asked.clear()
        elif seed and msg[:1] == b"\x06":
            index, begin, length = struct.unpack(">III", msg[1:])
            require((index, begin, length) in known, "bad block request")
            send(struct.pack(">BII", 7, index, begin) + shape.pieces[index][begin:begin + length])
            served.add((index, begin, length))
            if len(served) == len(blocks):
                return None
        elif not seed and msg[:1] == b"\x07":
            index, begin = struct.unpack(">II", msg[1:9])
            block = (index, begin, len(msg) - 9)
            require(block in known, "unrequested block")
            if index in verified or (index, begin) in received:
                continue
            # A block requested before a choke may still arrive after it.
            asked.discard(block)
            if block in pending:
                pending.remove(block)
            received[(index, begin)] = msg[9:]
            left[index] -= block[2]
            if not left[index]:
                data = b"".join(received.pop((index, begin))
                                for begin in range(0, shape.size(index), BLOCK))
                require(hashlib.sha1(data).digest() == shape.hashes[index], "piece hash mismatch")
                verified[index] = data
                del left[index]
            if not left:
                whole = hashlib.sha256()
                for index in range(shape.count):
                    whole.update(verified.pop(index))
                return whole.hexdigest()
            refill()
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
        secs = create(control, b"SESSION CREATE STYLE=STREAM " + session + b" DESTINATION=TRANSIENT SIGNATURE_TYPE=7 "
                      b"inbound.length=0 outbound.length=0 inbound.lengthVariance=0 outbound.lengthVariance=0 "
                      b"inbound.quantity=1 outbound.quantity=1 inbound.allowZeroHop=true outbound.allowZeroHop=true "
                      b"i2cp.dontPublishLeaseSet=false i2cp.leaseSetType=3 i2cp.leaseSetEncType=6,4")
        phase("session created", f"secs={secs:.1f}")
        address = request(control, b"NAMING LOOKUP NAME=ME", b"NAMING REPLY")[b"VALUE"]
        peer = destination(address)
        print("READY", address.decode("ascii"), flush=True)
        shape = Shape()
        while True:
            command = commands.get()
            if command == b"QUIT\n":
                return
            op, _, remote = command.rstrip(b"\n").partition(b" ")
            if op == b"ORIGIN":
                fields = remote.split(b" ")
                require(len(fields) in (3, 4) and fields[0] in (b"W", b"R") and fields[1].isdigit()
                        and fields[3:] in ([], [b"0"], [b"3"], [b"M"]),
                        "expected ORIGIN W|R bytes destination [0|3|M]")
                destination(fields[2])
                if fields[3:] == [b"M"]:
                    # This peer's own session, which already holds the
                    # remote's lease set from a stream it accepted.
                    secs = bulk_connect(host, session, fields[0], int(fields[1]), fields[2])
                else:
                    hops = int(fields[3]) if len(fields) == 4 else 3
                    secs = bulk_origin(host, fields[0], int(fields[1]), fields[2], hops)
                print("MOVED %.1f" % secs, flush=True)
                continue
            if op == b"SHAPE":
                fields = remote.split(b" ")
                require(len(fields) == 2 and all(f.isdigit() for f in fields), "expected SHAPE length piece")
                shape = Shape(int(fields[0]), int(fields[1]))
                print("OK", flush=True)
                continue
            with closing(sam(host)) as stream:
                if op == b"ANNOUNCE" or (op in (b"TRACKER", b"PEER", b"SEED", b"SINK") and not remote):
                    request(stream, b"STREAM ACCEPT " + session + b" SILENT=false", b"STREAM STATUS")
                    print("ACCEPTING", flush=True)
                    destination(line(stream).split(b" ")[0])
                    phase("accepted", op.decode("ascii"))
                elif op in (b"CALL", b"FETCH"):
                    destination(remote)
                    request(stream, b"STREAM CONNECT " + session + b" SILENT=false DESTINATION=" + remote, b"STREAM STATUS")
                    phase("connected", op.decode("ascii"))
                else:
                    raise SystemExit("expected SHAPE, ORIGIN, SINK, TRACKER, PEER, CALL or QUIT")
                if op == b"TRACKER":
                    tracker(stream, peer)
                elif op == b"ANNOUNCE":
                    values = tracker(stream, destination(remote) if remote else b"", shape.hash)
                    event = values.get(b"event", b"")
                    require(event in (b"started", b"completed", b"stopped"), "unexpected event")
                    print("EVENT", event.decode("ascii"), int(values[b"left"]), flush=True)
                elif op == b"SINK":
                    print("SUNK", bulk_sink(stream).decode("ascii"), flush=True)
                elif op == b"SEED":
                    engine_peer(stream, True, shape)
                elif op == b"FETCH":
                    print("FETCHED", engine_peer(stream, False, shape), flush=True)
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
    except (SystemExit, OSError) as error:
        # Name the router whose SAM peer failed, and hand the test the same
        # line on stdout so it fails with it.
        cause = error.code if isinstance(error, SystemExit) else repr(error)
        message = f"{sys.argv[1]} peer: {cause}"
        try:
            print("ERROR", message, flush=True)
        except OSError:
            pass
        raise SystemExit(message) from None
