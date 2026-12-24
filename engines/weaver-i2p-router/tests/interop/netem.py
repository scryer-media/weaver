# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""udp.py with impairments on both directions, run by lab.py udp when
WEAVER_I2P_LAB_NETEM is set. Frames are u16be length and data.

WEAVER_I2P_LAB_NETEM is a comma list of name=value, every name optional:
  delay=MS       added to every datagram
  jitter=MS      uniform in [-MS, MS] on top of delay, never below zero
  loss=PCT       independent loss in the good state
  burst=P:R      Gilbert-Elliott: P percent per datagram to enter the bad
                 state, R percent to leave it; the bad state loses all
  reorder=PCT    that share is held back by one extra delay (at least 10 ms)
  blackout=N:S   after N datagrams have been seen, drop all for S seconds
  seed=N         the random sequence, so a run repeats (default 1)
The counts go to standard error when the link closes.
"""

import heapq
import os
import random
import select
import socket
import sys
import time

PEERS = {"i2pd": "10.77.190.2", "java": "10.77.190.3"}
PEERS.update({"east": "10.78.190.5", "west": "10.79.190.6", "north": "10.76.190.7"})
MAX_PACKET = 1500
NAMES = ("delay", "jitter", "loss", "burst", "reorder", "blackout", "seed")


def parse(text):
    config = {"delay": 0.0, "jitter": 0.0, "loss": 0.0, "burst": (0.0, 100.0), "reorder": 0.0,
              "blackout": None, "seed": 1}
    for item in filter(None, text.split(",")):
        name, sep, value = item.partition("=")
        if not sep or name not in NAMES:
            sys.exit(f"unknown netem setting {item}")
        if name in ("burst", "blackout"):
            first, sep, second = value.partition(":")
            if not sep:
                sys.exit(f"expected {name}=A:B")
            config[name] = (int(first), float(second)) if name == "blackout" else (float(first), float(second))
        elif name == "seed":
            config[name] = int(value)
        else:
            config[name] = float(value)
    for name in ("loss", "reorder"):
        if not 0 <= config[name] <= 100:
            sys.exit(f"{name} must be a percentage")
    enter, leave = config["burst"]
    if not (0 <= enter <= 100 and 0 < leave <= 100):
        sys.exit("burst percentages out of range")
    if config["delay"] < 0 or config["jitter"] < 0:
        sys.exit("delay and jitter must not be negative")
    return config


if len(sys.argv) != 3 or sys.argv[1] not in PEERS:
    sys.exit("expected a router and the netem settings")
config = parse(sys.argv[2])

with open("/proc/net/route", encoding="ascii") as routes:
    next(routes)
    ipv4 = [line.split() for line in routes]
if (len(ipv4) != 1 or ipv4[0][2] != "00000000" or (ipv4[0][1], ipv4[0][7])
        not in {("00BE4D0A", "00FFFFFF"), ("00004C0A", "0000FCFF")}):
    sys.exit("expected only the isolated lab route")

rng = random.Random(config["seed"])
counts = {"seen": 0, "lost": 0, "burst_lost": 0, "blackout_lost": 0, "reordered": 0, "sent": 0}
bad = False
blackout_until = None
queue = []
order = 0


def admit(data, outward, now):
    """Queue a datagram for its delivery time, or count why it is lost."""
    global bad, blackout_until, order
    counts["seen"] += 1
    if config["blackout"] and blackout_until is None and counts["seen"] >= config["blackout"][0]:
        blackout_until = now + config["blackout"][1]
        print(f"NETEM blackout from datagram {counts['seen']} for {config['blackout'][1]}s",
              file=sys.stderr, flush=True)
    if blackout_until is not None and now < blackout_until:
        counts["blackout_lost"] += 1
        return
    enter, leave = config["burst"]
    bad = rng.random() * 100 >= leave if bad else rng.random() * 100 < enter
    if bad:
        counts["burst_lost"] += 1
        return
    if rng.random() * 100 < config["loss"]:
        counts["lost"] += 1
        return
    delay = max(0.0, config["delay"] + rng.uniform(-config["jitter"], config["jitter"])) / 1000
    if rng.random() * 100 < config["reorder"]:
        counts["reordered"] += 1
        delay += max(config["delay"], 10.0) / 1000
    order += 1
    heapq.heappush(queue, (now + delay, order, outward, bytes(data)))


with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
    link.bind(("10.77.190.4", 0))
    link.connect((PEERS[sys.argv[1]], 19777))
    pending = bytearray()
    frame_size = 2
    try:
        while True:
            now = time.monotonic()
            while queue and queue[0][0] <= now:
                _, _, outward, data = heapq.heappop(queue)
                counts["sent"] += 1
                if outward:
                    link.send(data)
                else:
                    frame = memoryview(len(data).to_bytes(2, "big") + data)
                    while frame:
                        frame = frame[os.write(1, frame):]
            wait = max(0.0, queue[0][0] - now) if queue else None
            ready, _, _ = select.select((0, link), [], [], wait)
            now = time.monotonic()
            if link in ready:
                data = link.recv(MAX_PACKET + 1)
                if 0 < len(data) <= MAX_PACKET:
                    admit(data, False, now)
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
                    admit(pending[2:], True, now)
                    pending.clear()
                    frame_size = 2
    finally:
        print("NETEM " + " ".join(f"{k}={v}" for k, v in counts.items()), file=sys.stderr, flush=True)
