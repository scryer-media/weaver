# SPDX-License-Identifier: GPL-3.0-or-later
"""Observe only datagrams exchanged by the two test sockets on loopback."""
import select
import socket
import sys
from collections import Counter

left, right = [("127.0.0.1", int(port)) for port in sys.argv[1:]]
destinations = {left: right, right: left}
counts = Counter()
classes = set()
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as relay:
    relay.setsockopt(socket.IPPROTO_IP, socket.IP_RECVTOS, 1)
    relay.bind(("127.0.0.1", 0))
    print(relay.getsockname()[1], flush=True)
    while sys.stdin not in select.select([sys.stdin, relay], [], [])[0]:
        packet, ancillary, flags, source = relay.recvmsg(1500, socket.CMSG_SPACE(4))
        assert not flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC)
        destination = destinations[source]
        (tos,) = [
            data[0] for level, kind, data in ancillary
            if level == socket.IPPROTO_IP and kind in (socket.IP_TOS, socket.IP_RECVTOS)
        ]
        classes.add(tos >> 2)  # exclude the two ECN bits
        kind = "ice" if packet[4:8] == bytes.fromhex("2112a442") else packet[0]
        counts[source, kind] += 1
        relay.sendto(packet, destination)

assert classes == {0}, classes
samples = [[counts[source, kind] for kind in ("ice", 22, 23)] for source in destinations]
assert all(all(row) for row in samples), samples
print(f"DSCP 0, ICE/DTLS handshake/application packets per sender {samples}")
