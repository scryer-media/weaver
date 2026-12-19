# SPDX-License-Identifier: GPL-3.0-or-later
"""One measured transfer in a fresh, loopback-only Linux container.

Invoke python3 -B head_to_head.py CLIENT MODE. MODE is the tested client's
direction. Mount native/reference.go's executable at /reference. Use /weaver
for the optimized weaver-torrent lib test, /peer for native/anacrolix.go,
qbittorrent-nox on PATH or Node with webtorrent in the working directory.
The same Pion peer offers every connection. Only signalling uses the harness.
"""
import argparse
import asyncio
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import socket
import time

from linux_pair import counters, peak_rss_kib
from qbittorrent import Discovery, HOST, TICKET, qbittorrent_command, receive, send

BLOCK = 16384
COUNT = 4096
SIZE = BLOCK * COUNT
SOURCE = Path("/tmp/reference.data")
FILE = Path("/tmp/data/fixture.data")
TORRENT = Path("/tmp/test.torrent")
PEER = "-PI0001-012345678901"
CASE = "rtc::interop::routed::traffic::benchmark::file_peer"


def block(index):
    return hashlib.shake_128(index.to_bytes(4, "big")).digest(BLOCK)


def metainfo():
    pieces = b"".join(hashlib.sha1(block(i)).digest() for i in range(COUNT))
    info = (b"d6:lengthi67108864e4:name12:fixture.data12:piece lengthi16384e"
            b"6:pieces81920:" + pieces + b"e")
    url = b"ws://127.0.0.1:9367/announce"
    return b"d8:announce%d:%s4:info%se" % (len(url), url, info), hashlib.sha1(info).digest()


def local_sdp(sdp):
    lines = []
    chosen = False
    for line in sdp.splitlines():
        if line.startswith("a=candidate:"):
            parts = line.split()
            if (chosen or len(parts) < 8 or parts[1] != "1" or parts[2].lower() != "udp"
                    or parts[4] != HOST or not 0 < int(parts[5]) <= 65535):
                continue
            chosen = True
        lines.append(line)
    if not chosen:
        raise ValueError("no IPv4 loopback candidate")
    return "\r\n".join(lines) + "\r\n"


def udp_drops(sdp, entries):
    # Only attribute a kernel counter if the ICE port still uniquely
    # identifies a socket. A closed connection is not a zero.
    candidate = next(row for row in sdp.splitlines() if row.startswith("a=candidate:"))
    port = f":{int(candidate.split()[5]):04X}"
    matches = [int(fields[-1]) for row in entries
               if len(fields := row.split()) >= 13 and fields[1].endswith(port)]
    return matches[0] if len(matches) == 1 else None


def rates(seconds, client_cpu, reference_cpu):
    return dict(MiB_s=SIZE / (1 << 20) / seconds,
                client_cpu_s_GiB=client_cpu * (1 << 30) / SIZE,
                reference_cpu_s_GiB=reference_cpu * (1 << 30) / SIZE)


async def tracker(reader, writer, info_hash, offer, answer, completed, discovery):
    try:
        headers = await reader.readuntil(b"\r\n\r\n")
        key = re.search(rb"(?im)^Sec-WebSocket-Key:\s*(\S+)", headers)[1]
        token = hashlib.sha1(key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest()
        writer.write(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                     b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + base64.b64encode(token) + b"\r\n\r\n")
        if discovery.wait_for_tracker:
            send(writer, b"ready", 9)
        sent = False
        while True:
            opcode, data = await receive(reader)
            if opcode == 8:
                return
            if opcode == 10 and data == b"ready":
                discovery.tracker_ready()
            if opcode == 9:
                send(writer, data, 10)
            if opcode != 1:
                continue
            msg = json.loads(data)
            if msg.get("action") != "announce":
                continue
            assert msg["info_hash"].encode("latin1") == info_hash
            if "answer" in msg:
                assert msg["offer_id"] == TICKET
                answer.set_result(local_sdp(msg["answer"]["sdp"]))
                continue
            base = dict(action="announce", info_hash=msg["info_hash"])
            send(writer, dict(base, interval=3600, complete=1, incomplete=1))
            if msg.get("event") == "completed":
                completed.set()
            elif not sent:
                sent = True
                send(writer, dict(base, peer_id=PEER, offer_id=TICKET,
                                  offer=dict(type="offer", sdp=offer)))
    except Exception as error:
        if not answer.done():
            answer.set_exception(error)
        elif not completed.is_set() and not isinstance(error, asyncio.IncompleteReadError):
            raise
    finally:
        writer.close()


async def launch(*args, **kwargs):
    return await asyncio.create_subprocess_exec(
        *args, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, **kwargs)


async def line(process, prefix):
    while data := await process.stdout.readline():
        data = data.strip().removeprefix(b"test " + CASE.encode() + b" ... ")
        if data.startswith(prefix):
            return data[len(prefix):]
    raise RuntimeError("peer stopped before " + prefix.decode())


async def transfer(client, mode, ref, info_hash, offer):
    loop = asyncio.get_running_loop()
    answer = loop.create_future()
    completed = asyncio.Event()
    discovery = Discovery()
    discovery.wait_for_tracker = client == "anacrolix"
    server = await asyncio.start_server(
        lambda r, w: tracker(r, w, info_hash, offer, answer, completed, discovery), HOST, 9367)
    stun, _ = await loop.create_datagram_endpoint(lambda: discovery, local_addr=(HOST, 3478))
    seed = mode == "upload"
    if client == "weaver":
        with Path("/tmp/offer.sdp").open("x") as stream:
            stream.write(offer)
        args = ["/weaver", "--ignored", "--exact", CASE, "--nocapture", "--test-threads=1"]
    elif client == "qbit":
        args = [*qbittorrent_command(not seed), str(TORRENT)]
    elif client == "webtorrent":
        script = Path(__file__).with_name("webtorrent.mjs").read_text()
        args = ["node", "--input-type=module", "-e", script, str(TORRENT)]
    else:
        args = ["/peer", str(TORRENT)]
    proc = await launch(*args, env=dict(os.environ, RTC_SEED=str(int(seed))))

    async def measure():
        if client == "weaver":
            sdp = local_sdp(json.loads(await line(proc, b"ANSWER ")))
        else:
            sdp = await answer
        print("loopback answer received", flush=True)
        ref.stdin.write(json.dumps(sdp).encode() + b"\n")
        await line(ref, b"READY")
        print("handshake complete", flush=True)
        before = [counters(p.pid)[0] for p in (proc, ref)]
        start = time.monotonic_ns()
        ref.stdin.write(b"GO\n")
        if seed:
            await line(ref, b"COMPLETE")
        else:
            await line(ref, b"SENT")
            if client in ("weaver", "anacrolix"):
                await line(proc, b"COMPLETE")
            else:
                await completed.wait()
        seconds = (time.monotonic_ns() - start) / 1e9
        cpu = [counters(p.pid)[0] - old for p, old in zip((proc, ref), before)]
        result = dict(client=client, mode=mode, seconds=seconds, **rates(seconds, *cpu),
                      peak_rss_KiB=peak_rss_kib(proc.pid), reference_peak_rss_KiB=peak_rss_kib(ref.pid))
        # Read socket lifetime counters only after stopping all timers.
        entries = [row for path in (Path("/proc/net/udp"), Path("/proc/net/udp6"))
                   if path.exists() for row in path.read_text().splitlines()[1:]]
        result.update(client_udp_drops=udp_drops(sdp, entries),
                      reference_udp_drops=udp_drops(offer, entries))
        with FILE.open("rb") as file:
            for i in range(COUNT):
                assert file.read(BLOCK) == block(i)
            assert not file.read(1)
        return result

    sample = asyncio.create_task(measure())
    tasks = [sample, asyncio.create_task(proc.wait()), asyncio.create_task(ref.wait())]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        if not sample.done():
            raise RuntimeError(f"premature exit client={proc.returncode} peer={ref.returncode}")
        result = sample.result()
        if client == "weaver":
            proc.stdin.write(b"DONE\n")
            if await proc.wait():
                raise RuntimeError("Weaver fixture failed")
        return result
    finally:
        server.close()
        stun.close()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if proc.returncode is None:
            proc.terminate()
        await proc.wait()


async def run(client, mode):
    if not __debug__ or {name for _, name in socket.if_nameindex()} != {"lo"}:
        raise RuntimeError("requires normal Python assertions and an isolated loopback-only container")
    FILE.parent.mkdir()
    torrent, info_hash = metainfo()
    with SOURCE.open("xb") as stream:
        for i in range(COUNT):
            stream.write(block(i))
    with TORRENT.open("xb") as stream:
        stream.write(torrent)
    if mode == "upload":
        shutil.copyfile(SOURCE, FILE)
    ref = await launch("/reference", mode, info_hash.hex())
    try:
        offer = local_sdp(json.loads(await ref.stdout.readline()))
        result = await transfer(client, mode, ref, info_hash, offer)
        print(json.dumps(dict(result, verified_bytes=SIZE, torrent_sha256=hashlib.sha256(torrent).hexdigest())))
    finally:
        if ref.returncode is None:
            ref.terminate()
        await ref.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("client", choices=["weaver", "qbit", "webtorrent", "anacrolix"])
    parser.add_argument("mode", choices=["download", "upload"])
    options = parser.parse_args()
    asyncio.run(run(options.client, options.mode))
