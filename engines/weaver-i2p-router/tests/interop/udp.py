# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""One connected UDP socket over Podman exec. Each frame is u16be length and data."""

import os
import select
import socket
import sys

PEERS = {"i2pd": "10.77.190.2", "java": "10.77.190.3"}
PEERS.update({"east": "10.78.190.5", "west": "10.79.190.6", "north": "10.76.190.7"})
MAX_PACKET = 1500

if len(sys.argv) != 2 or sys.argv[1] not in PEERS:
    sys.exit("expected i2pd or java")

with open("/proc/net/route", encoding="ascii") as routes:
    next(routes)
    ipv4 = [line.split() for line in routes]
if (len(ipv4) != 1 or ipv4[0][2] != "00000000" or (ipv4[0][1], ipv4[0][7])
        not in {("00BE4D0A", "00FFFFFF"), ("00004C0A", "0000FCFF")}):
    sys.exit("expected only the isolated lab route")

with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
    link.bind(("10.77.190.4", 0))
    link.connect((PEERS[sys.argv[1]], 19777))
    pending = bytearray()
    frame_size = 2
    while True:
        ready, _, _ = select.select((0, link), [], [])
        if link in ready:
            data = link.recv(MAX_PACKET + 1)
            if 0 < len(data) <= MAX_PACKET:
                frame = memoryview(len(data).to_bytes(2, "big") + data)
                while frame:
                    frame = frame[os.write(1, frame):]
        if 0 in ready:
            chunk = os.read(0, frame_size - len(pending))
            if not chunk:
                if pending:
                    sys.exit("truncated frame")
                break
            pending.extend(chunk)
            if len(pending) != frame_size:
                continue
            if frame_size == 2:
                length = int.from_bytes(pending, "big")
                if not 0 < length <= MAX_PACKET:
                    sys.exit("invalid packet size")
                frame_size += length
            else:
                if link.send(pending[2:]) != frame_size - 2:
                    sys.exit("incomplete datagram")
                pending.clear()
                frame_size = 2
