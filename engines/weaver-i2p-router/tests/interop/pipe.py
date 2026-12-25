# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""One raw TCP stream on the isolated interop network, over Podman exec."""

import os
import select
import socket
import sys

PEERS = {"i2pd": "10.77.190.2", "java": "10.77.190.3"}
PEERS.update({"east": "10.78.190.5", "west": "10.79.190.6", "north": "10.76.190.7"})

if len(sys.argv) != 2 or sys.argv[1] not in PEERS:
    sys.exit("expected i2pd or java")

with open("/proc/net/route", encoding="ascii") as routes:
    next(routes)
    ipv4 = [line.split() for line in routes]
if (len(ipv4) != 1 or ipv4[0][2] != "00000000" or (ipv4[0][1], ipv4[0][7])
        not in {("00BE4D0A", "00FFFFFF"), ("00004C0A", "0000FCFF")}):
    sys.exit("expected only the isolated lab route")

with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as link:
    link.bind(("10.77.190.4", 0))
    link.connect((PEERS[sys.argv[1]], 19777))
    os.write(1, b"+")  # Consumed by the test provider before handing out the stream.
    reading = [0, link]
    while reading:
        ready, _, _ = select.select(reading, [], [])
        if link in ready:
            data = link.recv(16384)
            if not data:
                break
            sys.stdout.buffer.write(data)
            sys.stdout.buffer.flush()
        if 0 in ready:
            data = os.read(0, 16384)
            if not data:
                link.shutdown(socket.SHUT_WR)
                reading.remove(0)
            else:
                link.sendall(data)
