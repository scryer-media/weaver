# SPDX-License-Identifier: GPL-3.0-or-later
"""Opt-in local Safari acceptance. Requires macOS remote automation enabled.

    python3 e2e/webtorrent/safari.py TORRENT_BINARY ECHO_BINARY TURN_BINARY

See peer.py for the test binaries and safari_turn.go for the test-only TURN
helper. One dedicated WebDriver window stays on its blank document. Safari
sends only through the local relay, with no remote tracker or STUN server.
"""
import argparse
import asyncio
from contextlib import contextmanager
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import socket
import struct
import subprocess

from peer import Traffic
from qbittorrent import HOST, Relay, frame


def options(port, password):
    return {
        "iceTransportPolicy": "relay",
        "iceServers": [{"urls": f"turn:{HOST}:{port}?transport=tcp",
                        "username": "browser", "credential": password}],
    }


def validate(sdp, kind):
    rows = [line.split() for line in sdp.splitlines() if line.startswith("a=candidate:")]
    if len(rows) != 1:
        raise ValueError("expected a single ICE candidate")
    row = rows[0]
    if (len(row) < 8 or row[1] != "1" or row[2].lower() != "udp" or row[4] != HOST
            or not 0 < int(row[5]) <= 65535 or row[6:8] != ["typ", kind]):
        raise ValueError("expected IPv4 loopback UDP")
    return int(row[5])


@contextmanager
def safari():
    with socket.socket() as free:
        free.bind((HOST, 0))
        port = free.getsockname()[1]

    def call(method, path, body=None):
        conn = HTTPConnection(HOST, port)
        try:
            conn.request(method, path, json.dumps(body) if body else None,
                         {"Content-Type": "application/json", "Connection": "close"})
            response = conn.getresponse()
            value = json.loads(response.read(1 << 20))["value"]
            if response.status != 200:
                if path == "/session":
                    raise RuntimeError(value["message"])
                raise RuntimeError(f"Safari WebDriver: {value['error']}")
            return value
        finally:
            conn.close()

    with subprocess.Popen(["/usr/bin/safaridriver", "-p", str(port)]) as driver:
        try:
            while driver.poll() is None:
                try:
                    if not call("GET", "/status")["ready"]:
                        raise RuntimeError("Safari WebDriver busy")
                    break
                except ConnectionRefusedError:
                    continue
            else:
                raise RuntimeError("Safari WebDriver failed to start")
            match = {"browserName": "safari", "platformName": "macOS"}
            session = call("POST", "/session", {"capabilities": {"alwaysMatch": match}})
            base = "/session/" + session["sessionId"]
            try:
                print("Safari", session["capabilities"]["browserVersion"], flush=True)

                async def execute(script, *args):
                    return await asyncio.to_thread(call, "POST", base + "/execute/async",
                                                   {"script": script, "args": args})

                yield execute
            finally:
                call("DELETE", base)
        finally:
            if driver.poll() is None:
                driver.terminate()


SETUP = """
const [cfg, iceOptions, remote, resolve] = arguments;
window.cfg = cfg;
window.iceOptions = iceOptions;
window.finished = new Promise(done => {
  window.verified = () => done(true);
  window.closedChannel = () => done(false);
  window.onerror = window.closedChannel;
});
""" + Path(__file__).with_name("browser.js").read_text() + """
(async () => {
  if (remote) await pc.setRemoteDescription({type: "offer", sdp: remote});
  else echo(pc.createDataChannel("data"));
  const gathered = new Promise(done => {
    pc.onicecandidate = e => { if (!e.candidate) done(); };
  });
  await pc.setLocalDescription();
  if (pc.iceGatheringState !== "complete") await gathered;
  resolve(pc.localDescription.sdp);
})().catch(() => resolve(null));
"""


async def transfer(execute, binary, turn, echo, offer, seed=False, upstream=False):
    print(f"echo={echo} offer={offer} seed={seed} relay={upstream}", flush=True)
    env = dict(os.environ, RTC_SEED=str(int(seed)), RTC_RELAY=str(int(upstream)),
               RTC_OFFER=str(int(offer)), RTC_SIZE="262263")
    env.pop("RTC_HOLD_RELAY", None)
    case = "offline_echo" if echo else "rtc::interop::bridge::offline_client"
    rust = await asyncio.create_subprocess_exec(
        binary, "--ignored", "--exact", case, "--nocapture", "--test-threads=1",
        env=env, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )
    sent, received = Traffic(), Traffic()

    def output(data):
        received.record(data)
        rust.stdin.write(struct.pack(">I", len(data)) + data)

    relay = Relay(output)
    loop = asyncio.get_running_loop()
    pending = []
    try:
        while line := await rust.stdout.readline():
            if line.rstrip().endswith(b"READY"):
                break
        else:
            raise RuntimeError("Rust adapter failed to start")
        cfg = json.loads(await frame(rust.stdout))
        await loop.create_datagram_endpoint(lambda: relay, local_addr=(HOST, 0))

        async def remote():
            sdp = await frame(rust.stdout)
            validate(sdp.decode(), "host")
            return relay.remote_description(sdp)

        local = await execute(SETUP, cfg, turn, await remote() if offer else None)
        if not local:
            raise RuntimeError("Safari failed to gather ICE")
        validate(local, "relay")
        output(relay.local_description(local))
        if not offer:
            if not await execute("""
                const [sdp, done] = arguments;
                pc.setRemoteDescription({type: "answer", sdp})
                  .then(() => done(true), () => done(false));
            """, await remote()):
                raise RuntimeError("Safari rejected the answer")

        async def pump():
            tick = asyncio.Event()
            while True:
                data = await frame(rust.stdout)
                if data == b"VERIFIED":
                    sent.verified = True
                    return not seed
                if len(data) > 1500:
                    raise ValueError("oversized datagram")
                sent.record(data)
                relay.transport.sendto(data, relay.target)
                # Yield to Safari's replies even when a whole flight is buffered.
                loop.call_soon(tick.set)
                await tick.wait()
                tick.clear()

        pending.append(asyncio.create_task(pump()))
        if seed:
            pending.append(asyncio.create_task(execute("window.finished.then(arguments[0]);")))
        done, remaining = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
        if not all(task.result() for task in done):
            raise RuntimeError("unverified transfer")
        # Safari may finish checking the file while the bridge is still
        # sending control packets. Stop forwarding before removing its target.
        for task in remaining:
            task.cancel()
        await asyncio.gather(*remaining, return_exceptions=True)
        relay.target = None
        received.verified = True
        output(b"VERIFIED")
        await rust.stdin.drain()
        if await rust.wait():
            raise RuntimeError("Rust verification failed")
        print(f"verified {1 << 30 if echo else cfg['size']} bytes, outgoing {sent}, incoming {received}",
              flush=True)
    finally:
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        if hasattr(relay, "transport"):
            relay.transport.close()
        if rust.returncode is None:
            rust.terminate()
            await rust.wait()
        await execute("window.pc?.close(); arguments[0](true);")


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("torrent", "echo", "turn"):
        parser.add_argument(field, type=Path)
    args = parser.parse_args()
    with safari() as execute, subprocess.Popen(
        [args.turn.resolve()], stdin=subprocess.PIPE, stdout=subprocess.PIPE
    ) as helper:
        try:
            port, password = helper.stdout.readline(128).decode().split()
            turn = options(int(port), password)
            for seed, upstream in ((False, False), (True, False), (True, True)):
                for offer in (False, True):
                    await transfer(execute, args.torrent.resolve(), turn, False, offer, seed, upstream)
            for offer in (False, True):
                await transfer(execute, args.echo.resolve(), turn, True, offer)
        finally:
            helper.stdin.close()


if __name__ == "__main__":
    asyncio.run(main())
