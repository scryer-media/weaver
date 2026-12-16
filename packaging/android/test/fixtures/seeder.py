#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""A minimal BitTorrent seeder for the on-device torrent check.

It makes a payload and its .torrent, then serves it to any peer that connects:
the plain BEP 3 wire protocol, the BEP 10 extension handshake and BEP 9
ut_metadata, so a magnet link can fetch its metadata from it. It
speaks no DHT, PEX or local discovery, and talks to no tracker itself unless
--tracker is given, which announces it to that loopback tracker only. It
connects out only with --dial, to the one address given: it then sends its
handshake first and serves that peer as a listening seeder would, and exits
when the connection closes.

Usage: seeder.py <out-dir> --listen 127.0.0.1:16881 [--advertise HOST:PORT]
                 [--tracker URL] [--size-mib N] [--name NAME]
       seeder.py <out-dir> --dial HOST:PORT [--size-mib N] [--name NAME]
Prints one JSON line: {"ready": true, "torrent": ..., "magnet": ..., "infohash": ...}
and then one JSON line per event ({"event": "dialled"|"connected"|"piece"|"metadata"|"closed", ...}).
"""
import argparse
import asyncio
import hashlib
import json
import os
import random
import struct
import sys
import urllib.parse
import urllib.request
from pathlib import Path

PIECE = 256 * 1024
BLOCK_MAX = 128 * 1024
META_PIECE = 16 * 1024


def bencode(value) -> bytes:
    if isinstance(value, int):
        return b"i%de" % value
    if isinstance(value, str):
        value = value.encode()
    if isinstance(value, bytes):
        return b"%d:%s" % (len(value), value)
    if isinstance(value, list):
        return b"l" + b"".join(bencode(v) for v in value) + b"e"
    if isinstance(value, dict):
        items = sorted((k.encode() if isinstance(k, str) else k, v) for k, v in value.items())
        return b"d" + b"".join(bencode(k) + bencode(v) for k, v in items) + b"e"
    raise TypeError(type(value))


def bdecode(data: bytes, at=0):
    c = data[at:at + 1]
    if c == b"i":
        end = data.index(b"e", at)
        return int(data[at + 1:end]), end + 1
    if c == b"l":
        at += 1
        out = []
        while data[at:at + 1] != b"e":
            item, at = bdecode(data, at)
            out.append(item)
        return out, at + 1
    if c == b"d":
        at += 1
        out = {}
        while data[at:at + 1] != b"e":
            key, at = bdecode(data, at)
            out[key], at = bdecode(data, at)
        return out, at + 1
    colon = data.index(b":", at)
    length = int(data[at:colon])
    return data[colon + 1:colon + 1 + length], colon + 1 + length


def emit(**record):
    print(json.dumps(record), flush=True)


class Torrent:
    def __init__(self, root: Path, name: str):
        self.files = sorted(p for p in (root / name).rglob("*") if p.is_file())
        self.root = root
        self.name = name
        self.length = sum(p.stat().st_size for p in self.files)
        blob = b"".join(p.read_bytes() for p in self.files)
        self.blob = blob
        pieces = b"".join(hashlib.sha1(blob[i:i + PIECE]).digest() for i in range(0, len(blob), PIECE))
        self.count = len(pieces) // 20
        self.info = {
            "name": name,
            "piece length": PIECE,
            "pieces": pieces,
            "files": [{"length": p.stat().st_size,
                       "path": list(p.relative_to(root / name).parts)} for p in self.files],
        }
        self.info_bytes = bencode(self.info)
        self.infohash = hashlib.sha1(self.info_bytes).digest()


def handshake(torrent: Torrent, peer_id: bytes) -> bytes:
    reserved = bytearray(8)
    reserved[5] |= 0x10
    return bytes([19]) + b"BitTorrent protocol" + bytes(reserved) + torrent.infohash + peer_id


async def read_handshake(torrent: Torrent, reader, writer, address):
    """The peer's handshake, or None (and the connection closed) if it is not one for this torrent."""
    try:
        head = await reader.readexactly(68)
    except (asyncio.IncompleteReadError, ConnectionError):
        writer.close()
        emit(event="closed", peer=str(address), reason="short handshake")
        return None
    if head[0] != 19 or head[1:20] != b"BitTorrent protocol":
        emit(event="closed", peer=str(address), reason="not a plain BitTorrent handshake")
        writer.close()
        return None
    if head[28:48] != torrent.infohash:
        emit(event="closed", peer=str(address), reason="unknown infohash")
        writer.close()
        return None
    emit(event="connected", peer=str(address), client=head[48:56].decode("latin-1"))
    return head


async def serve_peer(torrent: Torrent, peer_id: bytes, reader, writer):
    """A peer that connected in: its handshake first, then ours."""
    address = writer.get_extra_info("peername")
    head = await read_handshake(torrent, reader, writer, address)
    if head is None:
        return
    writer.write(handshake(torrent, peer_id))
    await serve_session(torrent, head, reader, writer, address)


async def dial_peer(torrent: Torrent, peer_id: bytes, host: str, port: int):
    """Connect out to one peer: our handshake first, then theirs."""
    reader, writer = await asyncio.open_connection(host, port)
    address = writer.get_extra_info("peername")
    emit(event="dialled", peer=str(address))
    writer.write(handshake(torrent, peer_id))
    await writer.drain()
    head = await read_handshake(torrent, reader, writer, address)
    if head is None:
        return
    await serve_session(torrent, head, reader, writer, address)


async def serve_session(torrent: Torrent, head: bytes, reader, writer, address):
    """Everything after both handshakes: extension handshake, bitfield, then serve."""
    extended = bool(head[25] & 0x10)

    def send(message_id: int, payload: bytes = b""):
        writer.write(struct.pack(">IB", len(payload) + 1, message_id) + payload)

    remote_metadata_id = None
    if extended:
        send(20, b"\x00" + bencode({"m": {"ut_metadata": 1}, "metadata_size": len(torrent.info_bytes),
                                      "v": "weaver-test-seeder"}))
    bits = bytearray((torrent.count + 7) // 8)
    for i in range(torrent.count):
        bits[i // 8] |= 0x80 >> (i % 8)
    send(5, bytes(bits))
    served = set()
    try:
        while True:
            length = struct.unpack(">I", await reader.readexactly(4))[0]
            if length == 0:
                continue
            if length > BLOCK_MAX + 64:
                break
            message = await reader.readexactly(length)
            kind, payload = message[0], message[1:]
            if kind == 2:  # interested
                send(1)
            elif kind == 6:  # request
                index, begin, size = struct.unpack(">III", payload)
                offset = index * PIECE + begin
                if index >= torrent.count or size > BLOCK_MAX or offset + size > torrent.length:
                    break
                send(7, struct.pack(">II", index, begin) + torrent.blob[offset:offset + size])
                if index not in served:
                    served.add(index)
                    emit(event="piece", index=index, served=len(served), of=torrent.count)
            elif kind == 20:
                ext_id, body = payload[0], payload[1:]
                if ext_id == 0:
                    handshake_dict, _ = bdecode(body)
                    remote_metadata_id = handshake_dict.get(b"m", {}).get(b"ut_metadata")
                elif ext_id == 1 and remote_metadata_id:
                    request, end = bdecode(body)
                    piece = request.get(b"piece", 0)
                    chunk = torrent.info_bytes[piece * META_PIECE:(piece + 1) * META_PIECE]
                    reply = bencode({"msg_type": 1, "piece": piece, "total_size": len(torrent.info_bytes)})
                    send(20, bytes([remote_metadata_id]) + reply + chunk)
                    emit(event="metadata", piece=piece)
            await writer.drain()
    except (asyncio.IncompleteReadError, ConnectionError):
        pass
    emit(event="closed", peer=str(address), served=len(served))
    writer.close()


async def announce(tracker: str, torrent: Torrent, peer_id: bytes, port: int, event: str):
    query = "info_hash=%s&peer_id=%s&port=%d&uploaded=0&downloaded=0&left=0&compact=1&event=%s" % (
        urllib.parse.quote(torrent.infohash), urllib.parse.quote(peer_id), port, event)
    url = tracker + ("&" if "?" in tracker else "?") + query
    reply = await asyncio.to_thread(lambda: urllib.request.urlopen(url).read())
    decoded, _ = bdecode(reply)
    emit(event="announced", tracker_event=event, interval=decoded.get(b"interval"))
    return decoded.get(b"interval", 60)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out")
    parser.add_argument("--listen", default="127.0.0.1:16881")
    parser.add_argument("--dial", help="HOST:PORT to connect out to and serve, instead of listening")
    parser.add_argument("--advertise", help="peer address written into the magnet's x.pe")
    parser.add_argument("--tracker", help="loopback announce URL to register with and to name in the torrent")
    parser.add_argument("--size-mib", type=int, default=16)
    parser.add_argument("--name", default="Weaver Torrent Test")
    parser.add_argument("--seed", type=int, default=20261214)
    args = parser.parse_args()

    out = Path(args.out)
    payload = out / args.name
    if not payload.exists():
        payload.mkdir(parents=True)
        rng = random.Random(args.seed)
        (payload / "video.bin").write_bytes(rng.randbytes(args.size_mib * 1024 * 1024))
        (payload / "readme.txt").write_text("Weaver Android torrent fixture\n" * 500)
    torrent = Torrent(out, args.name)
    peer_id = b"-WT0001-" + os.urandom(12)
    torrent_path = out / f"{args.name}.torrent"
    if args.dial:
        # One outgoing connection to the given peer. The listening seeder owns
        # the .torrent, expected.json and the tracker; this one leaves them be.
        emit(ready=True, torrent=str(torrent_path), infohash=torrent.infohash.hex(),
             pieces=torrent.count, bytes=torrent.length, dial=args.dial)
        host, port = args.dial.rsplit(":", 1)
        await dial_peer(torrent, peer_id, host, int(port))
        return
    meta = {"info": torrent.info, "created by": "weaver-test-seeder", "creation date": 1797249600}
    if args.tracker:
        meta["announce"] = args.tracker
    torrent_path.write_bytes(bencode(meta))
    host, port = args.listen.rsplit(":", 1)
    magnet = "magnet:?xt=urn:btih:%s&dn=%s" % (torrent.infohash.hex(), urllib.parse.quote(args.name))
    if args.advertise:
        magnet += "&x.pe=" + urllib.parse.quote(args.advertise)
    if args.tracker:
        magnet += "&tr=" + urllib.parse.quote(args.tracker, safe="")
    server = await asyncio.start_server(lambda r, w: serve_peer(torrent, peer_id, r, w), host, int(port))
    expected = [{"path": str(p.relative_to(out)), "size": p.stat().st_size,
                 "sha256": hashlib.sha256(p.read_bytes()).hexdigest()} for p in torrent.files]
    (out / "expected.json").write_text(json.dumps({"infohash": torrent.infohash.hex(), "files": expected}, indent=2))
    emit(ready=True, torrent=str(torrent_path), magnet=magnet, infohash=torrent.infohash.hex(),
         pieces=torrent.count, bytes=torrent.length)
    async with server:
        if args.tracker:
            interval = await announce(args.tracker, torrent, peer_id, int(port), "started")
            while True:
                await asyncio.sleep(interval)
                interval = await announce(args.tracker, torrent, peer_id, int(port), "")
        else:
            await server.serve_forever()


try:
    asyncio.run(main())
except KeyboardInterrupt:
    sys.exit(0)
