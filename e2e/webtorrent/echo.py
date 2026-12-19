# SPDX-License-Identifier: GPL-3.0-or-later
"""Container adapter for a prebuilt native DataChannel echo peer.

The executable takes one argument, offer or answer. Exchange one complete
SDP per direction on stdin/stdout (four-byte big-endian length, then UTF-8),
offer first. The offerer opens one ordered, reliable binary channel. The
peer binds only IPv4 loopback, echoes all binary messages and exits on EOF.
Weaver checks the bytes and signals completion via the separate relay pipe.
"""
import asyncio
import json
import struct
import sys

from qbittorrent import HOST, Relay, emit, frame


async def main():
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin.buffer)
    config = json.loads(await frame(reader))
    assert config["echo"]
    answering = config["offer"]
    transport, relay = await loop.create_datagram_endpoint(Relay, local_addr=(HOST, 0))
    client = await asyncio.create_subprocess_exec(
        "/peer", "answer" if answering else "offer",
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )

    async def transfer():
        for remote in (answering, not answering):
            if remote:
                sdp = relay.remote_description(await frame(reader)).encode()
                client.stdin.write(struct.pack(">I", len(sdp)) + sdp)
                await client.stdin.drain()
            else:
                emit(relay.local_description((await frame(client.stdout)).decode()))
        done = loop.create_future()
        await relay.pump(reader, done)
        done.result()

    try:
        exited = asyncio.create_task(client.wait())
        run = asyncio.create_task(transfer())
        await asyncio.wait([run, exited], return_when=asyncio.FIRST_COMPLETED)
        if exited.done():
            raise RuntimeError(f"echo peer exited early with {exited.result()}")
        run.result()
        transport.close()
        client.stdin.close()
        if await exited:
            raise RuntimeError("echo peer failed on shutdown")
        emit(b"VERIFIED")
    finally:
        transport.close()
        if client.returncode is None:
            client.terminate()
            await client.wait()


if __name__ == "__main__":
    asyncio.run(main())
