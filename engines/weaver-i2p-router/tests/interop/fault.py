# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""A SAM sink whose destination can restart with its own keys, run by lab.py.

RESTART closes the SAM session and opens a new one with the same private
destination: the reference router drops every garlic session and lease set
it held for it, and the destination publishes new leases. The private key
stays inside this process on the isolated network.
"""

from contextlib import closing
import hashlib
import os
import queue
import secrets
import signal
import socket
import struct
import sys
import threading
import time

PEERS = {"i2pd": "10.77.190.2", "java": "10.77.190.3"}
SHAPE = (b"inbound.length=0 outbound.length=0 inbound.lengthVariance=0 outbound.lengthVariance=0 "
         b"inbound.quantity=1 outbound.quantity=1 inbound.allowZeroHop=true outbound.allowZeroHop=true "
         b"i2cp.dontPublishLeaseSet=false i2cp.leaseSetType=3 i2cp.leaseSetEncType=6,4")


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
    result = params.get(b"RESULT", b"OK")
    require(result == b"OK", expected.decode() + " failed: " + result[:40].decode("ascii", "replace"))
    return params


def sam(host):
    with closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as sock:
        sock.bind(("10.77.190.4", 0))
        sock.connect((host, 7656))
        stream = sock.makefile("rwb", buffering=8192)
    request(stream, b"HELLO VERSION MIN=3.1 MAX=3.1", b"HELLO REPLY")
    return stream


def content(offset, size):
    first = offset // 32
    return b"".join(hashlib.sha256(b"weaver-lab" + struct.pack(">Q", first + k)).digest()
                    for k in range(size // 32))


def sink(stream):
    header = exact(stream, 9)
    size = struct.unpack(">Q", header[1:])[0]
    require(header[:1] == b"W" and 0 < size <= 1 << 30 and size % 32 == 0, "bad bulk header")
    data = content(0, size)
    got = 0
    while got < size:
        chunk = stream.read1(size - got)
        require(chunk and chunk == data[got:got + len(chunk)], "bulk bytes differ")
        got += len(chunk)
    stream.write(b"+")
    stream.flush()


def ask(control, handle, private):
    """Asks for the session on `control`; returns the router's RESULT."""
    control.write(b"SESSION CREATE STYLE=STREAM " + handle + b" DESTINATION=" + private
                  + b" " + SHAPE + b"\n")
    control.flush()
    fields = line(control).split()
    require(fields[:2] == [b"SESSION", b"STATUS"], "unexpected SAM response")
    params = dict(field.split(b"=", 1) for field in fields[2:] if b"=" in field)
    return params.get(b"RESULT", b"OK")


def refused(result):
    return "SESSION STATUS failed: " + result[:40].decode("ascii", "replace")


def session(host, private, handle):
    control = sam(host)
    started = time.monotonic()
    result = ask(control, handle, private)
    require(result == b"OK", refused(result))
    print("PEER", sys.argv[1], "session created", f"secs={time.monotonic() - started:.1f}",
          file=sys.stderr, flush=True)
    return control


def reopen(host, private):
    """Opens the destination again once the router has let the closed session go.

    i2pd ends a session when it reads its control socket's close, and refuses a
    new one for the same destination with DUPLICATED_DEST until then. That
    answer is the only sign of it, so the router is asked until it changes.
    """
    started = time.monotonic()
    tries = 0
    while True:
        tries += 1
        handle = b"ID=fault" + secrets.token_hex(8).encode("ascii")
        control = sam(host)
        result = ask(control, handle, private)
        if result == b"OK":
            print("PEER", sys.argv[1], "session reopened",
                  f"secs={time.monotonic() - started:.1f} tries={tries}", file=sys.stderr, flush=True)
            return control, handle
        control.close()
        require(result == b"DUPLICATED_DEST", refused(result))


def read_commands(commands):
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
    commands = queue.Queue(maxsize=1)
    threading.Thread(target=read_commands, args=(commands,), daemon=True).start()
    with closing(sam(host)) as keys:
        generated = request(keys, b"DEST GENERATE SIGNATURE_TYPE=7", b"DEST REPLY")
    public, private = generated[b"PUB"], generated[b"PRIV"]
    handle = b"ID=fault" + secrets.token_hex(8).encode("ascii")
    control = session(host, private, handle)
    print("READY", public.decode("ascii"), flush=True)
    try:
        while True:
            command = commands.get()
            if command == b"QUIT\n":
                return
            if command == b"RESTART\n":
                control.close()
                control, handle = reopen(host, private)
                print("RESTARTED", flush=True)
                continue
            require(command == b"SINK\n", "expected SINK, RESTART or QUIT")
            with closing(sam(host)) as stream:
                request(stream, b"STREAM ACCEPT " + handle + b" SILENT=false", b"STREAM STATUS")
                print("ACCEPTING", flush=True)
                line(stream)
                sink(stream)
            print("SUNK W", flush=True)
    finally:
        control.close()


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
    except SystemExit as error:
        raise SystemExit(f"{sys.argv[1]} fault peer: {error.code}") from None
