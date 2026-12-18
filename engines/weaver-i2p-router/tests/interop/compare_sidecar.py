# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Transient SAM echo destination and reference origin in the private pipe sidecar."""

from contextlib import closing
import queue
import secrets
import sys
import threading

from peer import PEERS, destination, exact, line, read_commands, request, require, sam

# One wave is four 8192-byte frames. No new wave until all four are echoed.
WAVE = 4 * 8192


def session(control, hops, relay=None):
    handle = b"ID=compare" + secrets.token_hex(8).encode("ascii")
    options = [b"SESSION CREATE STYLE=STREAM", handle,
               b"DESTINATION=TRANSIENT SIGNATURE_TYPE=7",
               b"i2cp.dontPublishLeaseSet=false i2cp.leaseSetType=3 i2cp.leaseSetEncType=6,4"]
    if relay:
        options.append(b"explicitPeers=" + relay.encode("ascii"))
    for prefix in (b"inbound.", b"outbound."):
        options.extend(prefix + field for field in (
            b"length=" + str(hops).encode("ascii"), b"lengthVariance=0", b"quantity=1",
            b"backupQuantity=0", b"allowZeroHop=" + (b"false" if hops else b"true")))
    request(control, b" ".join(options), b"SESSION STATUS")
    return handle


def count(raw):
    require(raw.isdigit() and len(raw) <= 5 and 1 <= int(raw) <= 65536, "invalid wave count")
    return int(raw)


def shared_echo(host, handle, waves):
    # Only one pending SAM accept per destination. Start the next accept
    # after this one has a peer, then echo all three independently.
    from concurrent.futures import ThreadPoolExecutor
    import time

    def echo(index, stream):
        # Separate forward delivery from time between an echo and the
        # next request. Never subtract timestamps from different hosts.
        previous = None
        longest_body = longest_turn = (0.0, 0)
        with closing(stream):
            for wave in range(1, waves + 1):
                first = exact(stream, 1)
                began = time.monotonic()
                body = exact(stream, WAVE - 1)
                if wave > 4:  # paired four-wave warmup in both origins
                    longest_body = max(longest_body, (time.monotonic() - began, wave))
                    if wave > 5:  # exclude the sampler barrier
                        longest_turn = max(longest_turn, (began - previous, wave))
                stream.write(first + body)
                stream.flush()
                previous = time.monotonic()
            require(exact(stream, 1) == b"+", "missing shared echo acknowledgement")
        return (f"echo_stream={index} max_request_body_s_wave={longest_body} "
                f"max_echo_to_next_request_s_wave={longest_turn}")

    with ThreadPoolExecutor(max_workers=3) as workers:
        tasks = []
        for _ in range(3):
            stream = sam(host)
            request(stream, b"STREAM ACCEPT " + handle + b" SILENT=false", b"STREAM STATUS")
            print("+", end="", flush=True)
            destination(line(stream).split(b" ")[0])
            tasks.append(workers.submit(echo, len(tasks), stream))
        for task in tasks:
            print(task.result(), file=sys.stderr)


def receiver():
    commands = queue.Queue(maxsize=1)
    threading.Thread(target=read_commands, args=(commands,), daemon=True).start()
    # A separate destination forces forwarding through the Java hop.
    transit = sys.argv[1] == "transit"
    host = PEERS["java"] if sys.argv[1] == "receiver" else sys.argv[2]
    with closing(sam(host)) as control:
        handle = session(control, 1, sys.argv[3]) if transit else session(control, 0)
        remote = request(control, b"NAMING LOOKUP NAME=ME", b"NAMING REPLY")[b"VALUE"]
        destination(remote)
        print(remote.decode("ascii"), flush=True)
        while True:
            command = commands.get()
            if command == b"QUIT\n":
                return
            if command.startswith(b"SHARED "):
                shared_echo(host, handle, count(command[7:].strip()))
                print("+", end="", flush=True)
                continue
            renewal = command == b"RENEW\n"
            waves = 65536 if renewal else count(command.strip())
            with closing(sam(host)) as stream:
                request(stream, b"STREAM ACCEPT " + handle + b" SILENT=false", b"STREAM STATUS")
                print("+", end="", flush=True)
                destination(line(stream).split(b" ")[0])
                for wave in range(1, waves + 1):
                    try:
                        first = stream.read(1)
                        if renewal and first == b"+":
                            break
                        data = first + stream.read(WAVE - 1) if first else b""
                        require(len(data) == WAVE, f"echo short stream wave={wave} "
                                f"received_bytes={len(data)} expected_bytes={WAVE}")
                        stream.write(data)
                        stream.flush()
                    except OSError:
                        sys.exit(f"echo stream error wave={wave}")
                else:
                    # Keep the socket alive until the final response was verified.
                    require(exact(stream, 1) == b"+", "missing completion acknowledgment")
            print("+", end="", flush=True)


def shared_origin():
    """Same session, relays, payload and per-stream barrier as private_shared_remote_limit."""
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import ExitStack
    import hashlib
    import select
    import socket
    import time

    role, width, measured = "i2pd", 3, 8
    if sys.argv[1] == "linux-origin":
        role, width, measured = sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
        require(role in ("i2pd", "weaver") and width in (1, 3)
                and 1 <= measured <= 65532, "invalid comparison shape")
    host = PEERS["i2pd"]
    remote = line(sys.stdin.buffer)
    destination(remote)
    data = b"".join(hashlib.sha256(i.to_bytes(4, "big")).digest() for i in range(WAVE // 32))

    def transfer(index, stream, start, count):
        gap = 0
        frame = bytearray(data)
        frame[4] = index
        for wave in range(start, start + count):
            frame[:4] = wave.to_bytes(4, "big")
            last = time.monotonic()
            stream.write(frame)
            stream.flush()
            echo = bytearray()
            while len(echo) < WAVE:
                chunk = stream.read1(WAVE - len(echo))
                require(chunk, "short shared reference echo")
                now = time.monotonic()
                gap = max(gap, now - last)
                last = now
                echo.extend(chunk)
            require(echo == frame, "shared reference echo mismatch")
        return time.monotonic() - began, gap

    with ExitStack() as stack:
        if role == "weaver":
            listener = stack.enter_context(socket.socket())
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("10.77.190.4", 17656))
            listener.listen(1)
            print("+", end="", flush=True)
        else:
            control = stack.enter_context(closing(sam(host)))
            handle = session(control, 2, sys.argv[2])
        streams = []
        for _ in range(width):
            require(exact(sys.stdin.buffer, 1) == b"+", "missing receiver accept")
            if role == "weaver":
                # The controller sends the next byte only after this
                # connection. On router failure it closes our input.
                ready, _, _ = select.select([listener, sys.stdin.buffer], [], [])
                require(listener in ready, "controller closed before router connected")
                sock, addr = listener.accept()
                with sock:
                    require(addr[0] == "10.77.190.8", "unexpected private endpoint")
                    stream = stack.enter_context(sock.makefile("rwb", buffering=8192))
                stream.write(b"+")
                stream.flush()
                require(exact(stream, 1) == b"+", "missing Weaver stream")
            else:
                stream = stack.enter_context(closing(sam(host)))
                request(stream, b"STREAM CONNECT " + handle + b" SILENT=false DESTINATION=" + remote,
                        b"STREAM STATUS")
            streams.append(stream)
        with ThreadPoolExecutor(max_workers=width) as workers:
            for start, count in ((0, 4), (4, measured)):
                if start:
                    print("+", end="", flush=True)
                    require(exact(sys.stdin.buffer, 1) == b"+", "missing sampler start")
                began = time.monotonic()
                tasks = [workers.submit(transfer, i, s, start, count) for i, s in enumerate(streams)]
                results = [task.result() for task in tasks]
                elapsed = time.monotonic() - began
                if start:
                    verified = WAVE * count * len(streams)
                    print(f"origin={role} shared streams={width} quantity=1 verified_bytes={verified} "
                          f"goodput_KiB_s={verified / 1024 / elapsed:.3f} "
                          f"per_stream_elapsed_gap_s={results}", file=sys.stderr)
                    sys.stdout.buffer.write(verified.to_bytes(8, "big"))
                    sys.stdout.buffer.flush()
        require(exact(sys.stdin.buffer, 1) == b"+", "missing sampler stop")
        for stream in streams:
            stream.write(b"+")
            stream.flush()
        for stream in streams:
            require(stream.read(1) == b"", "unexpected trailing data")


def origin():
    host = PEERS["java" if sys.argv[1] == "java-origin" else "i2pd"]
    remote = line(sys.stdin.buffer)
    destination(remote)
    waves = count(line(sys.stdin.buffer))
    with closing(sam(host)) as control, closing(sam(host)) as stream:
        handle = session(control, 2, sys.argv[2] if sys.argv[1] == "matched-origin" else None)
        request(stream, b"STREAM CONNECT " + handle + b" SILENT=false DESTINATION=" + remote,
                b"STREAM STATUS")
        print("+", end="", flush=True)
        for _ in range(waves):
            stream.write(exact(sys.stdin.buffer, WAVE))
            stream.flush()
            # Expose each arrival to the host measuring echo stalls.
            remaining = WAVE
            while remaining:
                chunk = stream.read1(remaining)
                require(chunk, "short reference echo")
                sys.stdout.buffer.write(chunk)
                sys.stdout.buffer.flush()
                remaining -= len(chunk)
        require(exact(sys.stdin.buffer, 1) == b"+", "missing client acknowledgment")
        stream.write(b"+")
        stream.flush()
        require(stream.read(1) == b"", "unexpected trailing data")


with open("/proc/net/route", encoding="ascii") as routes:
    next(routes)
    rows = [row.split() for row in routes]
require(len(rows) == 1 and rows[0][1:3] == ["00004C0A", "00000000"]
        and rows[0][7] == "0000FCFF", "expected only the isolated multi-hop lab route")
try:
    {"receiver": receiver, "transit": receiver, "east": receiver,
     "shared-origin": shared_origin, "linux-origin": shared_origin,
     "origin": origin, "java-origin": origin, "matched-origin": origin}[sys.argv[1]]()
except KeyboardInterrupt:
    pass
