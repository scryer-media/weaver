# SPDX-License-Identifier: GPL-3.0-or-later
"""Container side of peer.py. All peers, STUN and signalling use loopback."""
import asyncio
import base64
import hashlib
import json
import mmap
from pathlib import Path
import re
import shutil
import struct
import sys

HOST = "127.0.0.1"
TICKET = bytes(range(20)).decode("latin1")


def emit(data):
    sys.stdout.buffer.write(struct.pack(">I", len(data)) + data)
    sys.stdout.buffer.flush()


async def frame(reader):
    size = int.from_bytes(await reader.readexactly(4), "big")
    assert 0 < size <= 1024 * 1024
    return await reader.readexactly(size)


def blocks(size):
    unit = bytes(range(251)) * 4096
    while size > 0:
        yield unit[:size]
        size -= len(unit)


class Discovery(asyncio.DatagramProtocol):
    def __init__(self):
        self.wait_for_tracker = False
        self.pending = {}

    def tracker_ready(self):
        self.wait_for_tracker = False
        for addr, data in self.pending.items():
            self.datagram_received(data, addr)
        self.pending.clear()

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        if addr[0] == HOST and len(data) >= 20 and data[:2] == b"\0\1":
            if self.wait_for_tracker:
                if len(self.pending) < 8:
                    self.pending[addr] = data[:20]
                return
            mapped = struct.pack(">HHHHI", 32, 8, 1, addr[1] ^ 0x2112, 0x7f000001 ^ 0x2112a442)
            self.transport.sendto(b"\x01\x01\0\x0c" + data[4:20] + mapped, addr)


class Relay(asyncio.DatagramProtocol):
    target = None

    def __init__(self, output=emit):
        self.output = output

    def connection_made(self, transport):
        self.transport = transport
        self.port = transport.get_extra_info("sockname")[1]

    def datagram_received(self, data, sender):
        if sender == self.target and len(data) <= 1500:
            self.output(data)

    async def pump(self, reader, done):
        loop = asyncio.get_running_loop()
        turn = asyncio.Event()
        try:
            while True:
                data = await frame(reader)
                if data == b"VERIFIED":
                    done.set_result("verified")
                    return
                assert len(data) <= 1500
                self.transport.sendto(data, self.target)
                # A buffered readexactly can complete synchronously for
                # the whole flight. Give UDP replies a turn on the loop.
                loop.call_soon(turn.set)
                await turn.wait()
                turn.clear()
        except Exception as error:
            if not done.done():
                done.set_exception(error)

    def local_description(self, sdp):
        lines = sdp.splitlines()
        candidates = (line.split() for line in lines if line.startswith("a=candidate:"))
        local = next(c for c in candidates if c[1] == "1" and c[2].lower() == "udp" and c[4] == HOST)
        self.target = HOST, int(local[5])
        selected = [line for line in lines if not line.startswith("a=candidate:") or line == " ".join(local)]
        return ("\r\n".join(selected) + "\r\n").encode()

    def remote_description(self, data):
        return re.sub(r"(a=candidate:[^\r\n]+ 127\.0\.0\.1 )\d+ ",
                      lambda m: f"{m[1]}{self.port} ", data.decode())


async def receive(reader):
    data = bytearray()
    opcode = 0
    while True:
        first, second = await reader.readexactly(2)
        opcode = first & 15 or opcode
        size = second & 127
        if size >= 126:
            size = int.from_bytes(await reader.readexactly(2 if size == 126 else 8), "big")
        assert len(data) + size <= 262144 and second & 128
        mask = await reader.readexactly(4)
        raw = await reader.readexactly(size)
        data.extend(v ^ mask[i % 4] for i, v in enumerate(raw))
        if first & 128:
            return opcode, bytes(data)


def send(writer, message, opcode=1):
    data = json.dumps(message).encode() if opcode == 1 else message
    n = len(data)
    length = bytes([n]) if n < 126 else b"\x7e" + struct.pack(">H", n)
    writer.write(bytes([128 + opcode]) + length + data)


def download_complete(message, weaver_seed):
    return weaver_seed and message.get("event") == "completed"


def qbittorrent_command(weaver_seed):
    # Some static 5.3 builds expose the preference but link libtorrent 1.2.
    # They silently ignore the only tracker in this fixture.
    with open(shutil.which("qbittorrent-nox"), "rb") as exe:
        with mmap.mmap(exe.fileno(), 0, access=mmap.ACCESS_READ) as image:
            if re.search(rb"libtorrent/(?:1\.|2\.0\.)", image):
                raise RuntimeError("this qBittorrent build needs libtorrent 2.1 with WebTorrent")
    conf = Path("/tmp/profile/qBittorrent/config/qBittorrent.conf")
    conf.parent.mkdir(parents=True)
    conf.write_text(r"""[BitTorrent]
Session\DHTEnabled=false
Session\PeXEnabled=false
Session\LSDEnabled=false
Session\WebTorrentSTUNServer=127.0.0.1:3478
Session\Port=45901
Session\DefaultSavePath=/tmp/data
Session\TempPathEnabled=false
Session\AddTorrentStopped=false
Session\IgnoreLimitsOnLAN=true
[Preferences]
Connection\UPnP=false
WebUI\Address=127.0.0.1
""")
    command = ["qbittorrent-nox", "--profile=/tmp/profile", "--confirm-legal-notice",
               "--save-path=/tmp/data", "--add-stopped=false"]
    if not weaver_seed:
        command.append("--seed-mode")
    return command


async def main(pair=None):
    loop = asyncio.get_running_loop()
    if pair is None:
        reader = asyncio.StreamReader()
        await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin.buffer)
    else:
        reader = pair.weaver.stdout
    cfg = json.loads(await frame(reader))
    anacrolix = pair.client == "anacrolix" if pair else sys.argv[1:2] == ["--anacrolix"]
    webtorrent = pair.client == "webtorrent" if pair else sys.argv[1:2] == ["--webtorrent"]
    if webtorrent:
        script = Path(__file__).with_name("webtorrent.mjs").read_text() if pair else sys.argv[2]
        command = ["node", "--input-type=module", "-e", script]
    elif anacrolix:
        command = ["/peer"]
    else:
        command = qbittorrent_command(cfg["seed"])
    done = loop.create_future()
    relay = Relay(pair.send) if pair else Relay()
    transport, _ = await loop.create_datagram_endpoint(lambda: relay, local_addr=(HOST, 0))
    if pair:
        pair.configure_relay(transport.get_extra_info("socket"))
    discovery = Discovery()
    discovery.wait_for_tracker = anacrolix
    await loop.create_datagram_endpoint(lambda: discovery, local_addr=(HOST, 3478))
    peer = bytes.fromhex(cfg["peer"]).decode("latin1")
    offered = False
    pump = None

    async def tracker(stream, writer):
        nonlocal offered, pump
        try:
            headers = await stream.readuntil(b"\r\n\r\n")
            key = re.search(rb"(?im)^Sec-WebSocket-Key:\s*(\S+)", headers)[1]
            accept = base64.b64encode(hashlib.sha1(key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest())
            writer.write(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                         b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n")
            # anacrolix clears pre-connect offers on WebSocket setup.
            # A pong proves its receive loop has passed that point.
            if anacrolix:
                send(writer, b"ready", 9)
            while True:
                opcode, data = await receive(stream)
                if opcode == 10 and data == b"ready" and anacrolix:
                    discovery.tracker_ready()
                    continue
                if opcode == 8:
                    break
                if opcode == 9:
                    send(writer, data, 10)
                    continue
                if opcode != 1:
                    continue
                msg = json.loads(data)
                if msg.get("action") != "announce":
                    continue
                info = msg["info_hash"]
                assert info.encode("latin1").hex() == cfg["hash"]
                base = dict(action="announce", info_hash=info)
                if download_complete(msg, cfg["seed"]) and not done.done():
                    done.set_result("completed")
                if "answer" in msg:
                    assert msg["offer_id"] == TICKET and pump is None
                    relay.output(relay.local_description(msg["answer"]["sdp"]))
                    pump = asyncio.create_task(relay.pump(reader, done))
                    continue
                send(writer, dict(base, interval=3600, complete=1, incomplete=1))
                if offered or msg.get("event") == "completed":
                    continue
                if cfg["offer"]:
                    offered = True
                    sdp = relay.remote_description(await frame(reader))
                    send(writer, dict(base, offer_id=TICKET, peer_id=peer,
                                      offer=dict(type="offer", sdp=sdp)))
                else:
                    if not msg.get("offers"):
                        raise RuntimeError("cached client did not supply a WebRTC offer")
                    offered = True
                    offer = msg["offers"][0]
                    relay.output(relay.local_description(offer["offer"]["sdp"]))
                    answer = relay.remote_description(await frame(reader))
                    send(writer, dict(base, offer_id=offer["offer_id"], peer_id=peer,
                                      to_peer_id=msg["peer_id"], answer=dict(type="answer", sdp=answer)))
                    pump = asyncio.create_task(relay.pump(reader, done))
        except Exception as error:
            if not done.done():
                done.set_exception(error)
        finally:
            writer.close()

    server = await asyncio.start_server(tracker, HOST, 9367)
    path = Path("/tmp/data/fixture/0.data")
    path.parent.mkdir(parents=True)
    if not cfg["seed"]:
        with path.open("wb") as out:
            for block in blocks(cfg["size"]):
                out.write(block)
    torrent = Path("/tmp/test.torrent")
    torrent.write_bytes(bytes.fromhex(cfg["torrent"]))
    null = asyncio.subprocess.DEVNULL
    process = await asyncio.create_subprocess_exec(
        *command, str(torrent), stdout=asyncio.subprocess.PIPE if anacrolix else null,
        stderr=None if anacrolix else null, stdin=null,
    )
    # The Go peer signals piece verification directly. Its WebSocket
    # tracker does not send a completed event for this transfer.
    complete = None
    try:
        if pair:
            pair.remote = process
        exited = asyncio.create_task(process.wait())
        waiting = [exited, done]
        if anacrolix and cfg["seed"]:
            complete = asyncio.create_task(process.stdout.readline())
            waiting.append(complete)
        await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
        if exited.done():
            raise RuntimeError(f"{command[0]} exited early with {exited.result()}")
        if not done.done():
            assert complete.result() == b"COMPLETE\n"
            done.set_result("completed")
        result = done.result()
        assert relay.target and result == ("completed" if cfg["seed"] else "verified")
        if pair:
            pair.finish(relay.port)
        if cfg["seed"]:
            with path.open("rb") as received:
                for block in blocks(cfg["size"]):
                    assert received.read(len(block)) == block
                assert not received.read(1)
        relay.target = None
        relay.output(b"VERIFIED")
    finally:
        server.close()
        if complete:
            complete.cancel()
        if pump:
            pump.cancel()
        if process.returncode is None:
            process.terminate()
        await process.wait()


if __name__ == "__main__":
    asyncio.run(main())
