# SPDX-License-Identifier: GPL-3.0-or-later
"""Compare the two endpoints of one isolated Linux WebRTC transfer.

Run in a fresh network-disabled container with Python 3.11+, a WebTorrent
build of qbittorrent-nox and the Linux weaver-torrent lib test executable.
Pass the executable and one of download, upload or idle. Roles refer to
Weaver. The Python relay is a third process excluded from the CPU counts.
Weaver uses the bridge's memory store and stdio, qBittorrent uses files and
loopback UDP. Shared goodput cannot establish either client's speed alone.
"""
import argparse
import asyncio
import json
import os
from pathlib import Path
import socket
import struct
import time

import qbittorrent


def counters(pid):
    root = Path("/proc") / str(pid)
    stat = (root / "stat").read_text().rsplit(")", 1)[1].split()
    cpu = (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")
    switches = {}
    for task in (root / "task").iterdir():
        try:
            status = (task / "status").read_text().splitlines()
        except FileNotFoundError:
            continue
        switches[task.name] = int(next(s.split()[1] for s in status if s.startswith("voluntary_ctxt_switches:")))
    return cpu, switches


class Pair:
    def __init__(self, weaver, mode, size):
        self.weaver = weaver
        self.mode = mode
        self.size = size
        self.started = None
        self.result = None
        self.responses = set()
        self.application = 0

    def sample(self):
        return time.monotonic_ns(), counters(self.weaver.pid), counters(self.remote.pid)

    def record(self):
        end, *samples = self.sample()
        start, *baseline = self.started
        seconds = (end - start) / 1e9
        result = dict(mode=self.mode, seconds=seconds)
        if self.mode != "idle":
            result["MiB_per_s"] = self.size / (1 << 20) / seconds
        else:
            result["consent_intervals"] = len(self.responses) - 1
            result["incoming_application_packets"] = self.application
        for label, (cpu, threads), (initial, old) in zip(("weaver", "qbit"), samples, baseline):
            row = dict(cpu_seconds=cpu - initial)
            if self.mode == "idle":
                # Voluntary switches count blocking, not hardware wakeups.
                # Report thread turnover separately to expose missing samples.
                row["changed_threads"] = len(threads.keys() ^ old.keys())
                row["voluntary_switches"] = sum(threads[k] - old[k] for k in threads.keys() & old.keys())
            else:
                row["cpu_seconds_per_GiB"] = (cpu - initial) * (1 << 30) / self.size
            result[label] = row
        self.result = result

    def write(self, data):
        self.weaver.stdin.write(struct.pack(">I", len(data)) + data)

    def send(self, data):
        self.write(data)
        if self.result is not None:
            return
        if self.mode != "idle":
            if self.started is None and data[0] == 23:
                self.started = self.sample()
            return
        if data[0] == 23:
            self.application += 1
        if not self.application and self.started is None:
            return
        if len(data) >= 20 and data[:2] == b"\x01\x01" and data[4:8] == b"\x21\x12\xa4\x42":
            self.responses.add(data[8:20])
            if self.started is None:
                self.started = self.sample()
                self.application = 0
            elif len(self.responses) == 5:
                self.record()
                self.write(b"START_RELAY")

    def finish(self, port):
        if self.mode != "idle":
            self.record()
        assert self.result is not None
        local = f"0100007F:{port:04X}"
        rows = (line.split() for line in Path("/proc/net/udp").read_text().splitlines()[1:])
        self.result["relay_udp_drops"] = int(next(row[-1] for row in rows if row[1] == local))


async def run(binary, mode):
    if {name for _, name in socket.if_nameindex()} != {"lo"}:
        raise RuntimeError("requires an isolated loopback-only container")
    size = 262263 if mode == "idle" else 64 << 20
    env = dict(os.environ, RTC_SIZE=str(size), RTC_SEED=str(int(mode != "download")),
               RTC_RELAY=str(int(mode == "idle")), RTC_OFFER=str(int(mode == "download")))
    if mode == "idle":
        env["RTC_HOLD_RELAY"] = "1"
    weaver = await asyncio.create_subprocess_exec(
        binary, "--ignored", "--exact", "rtc::interop::bridge::offline_client",
        "--test-threads=1", "--nocapture", env=env,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )
    try:
        while line := await weaver.stdout.readline():
            if line.rstrip().endswith(b"READY"):
                break
        else:
            raise RuntimeError("bridge did not start")
        pair = Pair(weaver, mode, size)
        await qbittorrent.main(pair)
        # The bridge exits only after reading VERIFIED. Its pipe can
        # already be closed by the time qBittorrent finishes teardown.
        if await weaver.wait():
            raise RuntimeError("bridge verification failed")
        print(json.dumps(dict(pair.result, verified_bytes=size)))
    finally:
        if weaver.returncode is None:
            weaver.terminate()
            await weaver.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("mode", choices=("download", "upload", "idle"))
    args = parser.parse_args()
    asyncio.run(run(args.binary, args.mode))
