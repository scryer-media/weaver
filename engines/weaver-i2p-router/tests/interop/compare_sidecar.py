# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Transient SAM echo destination and reference origin in the private pipe sidecar."""

from contextlib import closing
import os
import queue
import secrets
import sys
import threading
import time

from peer import PEERS, destination, exact, line, read_commands, request, require, sam

# One wave is four 8192-byte frames. No new wave until all four are echoed.
WAVE = 4 * 8192
WARMUP = 4
# Match the native recovery bridge. The four-byte big-endian wave number
# always starts with zero, distinct from the '+' completion receipt.
RENEW_WAVES = 1_048_576
TRACE_WAVES = os.environ.get("WEAVER_I2P_TRACE_WAVES") == "1"


def max_measured(mode):
    # Replacement requests trailing waves after a measured rotation marker.
    return RENEW_WAVES - WARMUP - 1 if mode == "replacement" else 65536 - WARMUP


def session(control, hops, relay=None, *, quantity=1):
    require(quantity == 1 or (quantity == 2 and hops == 1 and relay), "invalid tunnel shape")
    handle = b"ID=compare" + secrets.token_hex(8).encode("ascii")
    options = [b"SESSION CREATE STYLE=STREAM", handle,
               b"DESTINATION=TRANSIENT SIGNATURE_TYPE=7",
               b"i2cp.dontPublishLeaseSet=false i2cp.leaseSetType=3 i2cp.leaseSetEncType=6,4"]
    if relay:
        # i2pd clamps explicitPeers to one tunnel each way. With one hop,
        # trustedRouters constrains the entire path without that clamp.
        key = b"trustedRouters=" if quantity == 2 else b"explicitPeers="
        options.append(key + relay.encode("ascii"))
    for prefix in (b"inbound.", b"outbound."):
        options.extend(prefix + field for field in (
            b"length=" + str(hops).encode("ascii"), b"lengthVariance=0",
            b"quantity=" + str(quantity).encode("ascii"),
            b"backupQuantity=0", b"allowZeroHop=" + (b"false" if hops else b"true")))
    request(control, b" ".join(options), b"SESSION STATUS")
    return handle


def count(raw):
    require(raw.isdigit() and len(raw) <= 5 and 1 <= int(raw) <= 65536, "invalid wave count")
    return int(raw)


def confirm_peer(stream):
    # Hold SAM open until the application has verified our final response.
    stream.write(b"!")
    stream.flush()
    require(exact(stream, 1) == b"=", "missing final application receipt")


def shared_echo(host, handle, waves, confirm=False, *, preflight=False):
    # Only one pending SAM accept per destination. Start the next accept
    # after this one has a peer, then echo all three independently.
    from concurrent.futures import ThreadPoolExecutor
    trace = TRACE_WAVES and not preflight
    trace_lock = threading.Lock()
    first_measured = None

    def echo(index, stream):
        nonlocal first_measured
        # Separate forward delivery from time between an echo and the
        # next request. Origin and echo run in the same pipe container,
        # so their monotonic start markers share one clock.
        previous = None
        longest_body = longest_turn = (0.0, 0)
        with closing(stream):
            for wave in range(1, waves + 1):
                first = exact(stream, 1)
                began = time.monotonic()
                utc = None
                if trace and wave == 5:
                    with trace_lock:
                        began = time.monotonic()
                        if first_measured is None:
                            first_measured = began
                            utc = int(time.time()) % 86400
                body = exact(stream, WAVE - 1)
                if wave > 4:  # paired four-wave warmup in both origins
                    received = time.monotonic() - began
                    longest_body = max(longest_body, (received, wave))
                    if wave > 5:  # exclude the sampler barrier
                        longest_turn = max(longest_turn, (began - previous, wave))
                stream.write(first + body)
                stream.flush()
                previous = time.monotonic()
                if utc is not None:
                    sys.stderr.write(
                        f"wave_side=echo start_utc_s={utc} start_mono_s={first_measured:.6f}\n")
                if trace and 5 <= wave <= 68:
                    # Keep the newline in the same write as its record.
                    sys.stderr.write(
                        f"wave_side=echo stream={index} wave={wave - 4} "
                        f"offset_s={began - first_measured:.6f} body_s={received:.6f} "
                        f"flush_s={previous - began - received:.6f}\n")
            require(exact(stream, 1) == b"+", "missing shared echo acknowledgement")
            if confirm:
                confirm_peer(stream)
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
            result = task.result()
            if not preflight:
                print(result, file=sys.stderr)


def duplex_frame(wave, direction):
    import hashlib
    return hashlib.shake_256(direction + wave.to_bytes(4, "big")).digest(WAVE)


def duplex_wave(stream, wave, *, origin):
    # The one-byte signal also keeps the peer behind the sampler barrier.
    # Both ends send independent payloads before reading the other direction.
    if origin:
        stream.write(b"D")
    else:
        require(exact(stream, 1) == b"D", "missing duplex start")
    sent = duplex_frame(wave, b"forward" if origin else b"reverse")
    expected = duplex_frame(wave, b"reverse" if origin else b"forward")
    stream.write(sent)
    stream.flush()
    received = exact(stream, WAVE)
    require(received == expected, "duplex payload mismatch")
    if origin:
        require(exact(stream, 1) == b"A", "unverified forward payload")
    else:
        stream.write(b"A")
        stream.flush()


def receiver():
    commands = queue.Queue(maxsize=1)
    threading.Thread(target=read_commands, args=(commands,), daemon=True).start()
    # A separate destination forces forwarding through the Java hop.
    transit = sys.argv[1] == "transit"
    host = PEERS["java"] if sys.argv[1] == "receiver" else sys.argv[2]
    with closing(sam(host)) as control:
        if transit:
            require(sys.argv[4:] in ([], ["parallel"]), "invalid transit shape")
            handle = session(control, 1, sys.argv[3], quantity=2 if sys.argv[4:] else 1)
        else:
            handle = session(control, 0)
        remote = request(control, b"NAMING LOOKUP NAME=ME", b"NAMING REPLY")[b"VALUE"]
        destination(remote)
        print(remote.decode("ascii"), flush=True)
        while True:
            command = commands.get()
            if command == b"QUIT\n":
                return
            preflight = command.startswith(b"PREFLIGHT SHARED ")
            confirm = preflight or command.startswith(b"FINAL ")
            if preflight:
                require(transit and sys.argv[4:] == ["parallel"], "unexpected preflight")
                command = command.removeprefix(b"PREFLIGHT ")
            elif confirm:
                command = command[6:]
            if command.startswith(b"SHARED "):
                shared_echo(host, handle, count(command[7:].strip()), confirm, preflight=preflight)
                print("+", end="", flush=True)
                continue
            renewal = command == b"RENEW\n"
            duplex = command.startswith(b"DUPLEX ")
            waves = RENEW_WAVES if renewal else count(command[7:].strip() if duplex else command.strip())
            with closing(sam(host)) as stream:
                request(stream, b"STREAM ACCEPT " + handle + b" SILENT=false", b"STREAM STATUS")
                print("+", end="", flush=True)
                destination(line(stream).split(b" ")[0])
                for wave in range(1, waves + 1):
                    try:
                        if duplex:
                            duplex_wave(stream, wave - 1, origin=False)
                            continue
                        first = stream.read(1)
                        if renewal and first == b"+":
                            break
                        data = first + stream.read(WAVE - 1) if first else b""
                        require(len(data) == WAVE, f"echo short stream wave={wave} "
                                f"received_bytes={len(data)} expected_bytes={WAVE}")
                        if renewal:
                            require(data[:4] == (wave - 1).to_bytes(4, "big"), "wrong renewal sequence")
                        stream.write(data)
                        stream.flush()
                    except OSError:
                        sys.exit(f"echo stream error wave={wave}")
                else:
                    # Keep the socket alive until the final response was verified.
                    require(exact(stream, 1) == b"+", "missing completion acknowledgment")
                if confirm:
                    confirm_peer(stream)
            print("+", end="", flush=True)


def shared_origin():
    """Same session, relays, payload and per-stream barrier as private_shared_remote_limit."""
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import ExitStack
    import hashlib
    import select
    import socket

    mode = "shared"
    preflight = False
    role, width, measured = "i2pd", 3, 8
    if sys.argv[1] == "linux-origin":
        require(len(sys.argv) in (6, 7), "unexpected comparison arguments")
        role, width, measured = sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
        mode = sys.argv[6] if len(sys.argv) == 7 else ("fast" if width == 1 else "shared")
        if mode == "preflight":
            require(role == "i2pd", "unexpected preflight router")
            mode = "parallel"
            preflight = True
        widths = {"fast": (1,), "shared": (3,), "parallel": (3,), "mixed": (4,), "duplex": (1,),
                  "replacement": (1,), "blackout": (1,)}
        require(role in ("i2pd", "weaver") and width in widths.get(mode, ())
                and (role == "weaver" or mode not in ("replacement", "blackout"))
                and 1 <= measured <= max_measured(mode), "invalid comparison shape")
    trace = TRACE_WAVES and not preflight
    host = PEERS["i2pd"]
    remote = line(sys.stdin.buffer)
    destination(remote)
    targets = [remote] * width
    if mode == "mixed":
        targets[-1] = line(sys.stdin.buffer)
        require(destination(targets[-1]) != destination(remote), "expected distinct paths")
    data = b"".join(hashlib.sha256(i.to_bytes(4, "big")).digest() for i in range(WAVE // 32))

    def transfer(index, stream, start, count):
        gap = 0
        frame = bytearray(data)
        frame[4] = index
        replacing = mode == "replacement" and start > 0
        renewed_at = None
        for wave in range(start, RENEW_WAVES if replacing else start + count):
            if mode == "duplex":
                sent = time.monotonic()
                duplex_wave(stream, wave, origin=True)
                gap = max(gap, time.monotonic() - sent)
                continue
            frame[:4] = wave.to_bytes(4, "big")
            sent = last = time.monotonic()
            stream.write(frame)
            stream.flush()
            if mode == "blackout" and wave == 4:
                # The native bridge proves withholding and repair before
                # the first measured echo. Ordinary echoes start with zero.
                require(stream.read(1) == b"B", "unverified return blackout")
            echo = bytearray()
            trace_wave = trace and 4 <= wave < 68
            longest = 0.0
            before_gap = 0
            while len(echo) < WAVE:
                chunk = stream.read1(WAVE - len(echo))
                require(chunk, "short shared reference echo")
                now = time.monotonic()
                if not echo:
                    first = now
                if trace_wave and now - last > longest:
                    longest, before_gap = now - last, len(echo)
                gap = max(gap, now - last)
                last = now
                echo.extend(chunk)
            require(echo == frame, "shared reference echo mismatch")
            if replacing:
                marker = exact(stream, 1)
                require(marker in (b".", b"R"), "missing replacement state")
                require(renewed_at is None or marker == b"R", "replacement state regressed")
                if marker == b"R" and renewed_at is None:
                    renewed_at = wave
                if renewed_at is not None and wave - renewed_at == count:
                    break
            if trace_wave:
                sys.stderr.write(
                    f"wave_side=origin stream={index} wave={wave - 3} "
                    f"offset_s={sent - began:.6f} first_byte_s={first - sent:.6f} "
                    f"last_byte_s={last - sent:.6f} gap_s={longest:.6f} "
                    f"before_gap_bytes={before_gap}\n")
        else:
            require(not replacing, "unverified post-replacement delivery")
        return time.monotonic() - began, gap, wave - start + 1

    with ExitStack() as stack:
        if role == "weaver":
            listener = stack.enter_context(socket.socket())
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("10.77.190.4", 17656))
            listener.listen(1)
            print("+", end="", flush=True)
        else:
            control = stack.enter_context(closing(sam(host)))
            if mode == "parallel":
                handle = session(control, 1, sys.argv[2], quantity=2)
            else:
                handle = session(control, 2, sys.argv[2])
        streams = []
        for target in targets:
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
                # A legacy binary ignores LAB_CASE and would serve three
                # streams over a single tunnel. Require its shape marker.
                marker = b"P" if mode == "parallel" else b"+"
                require(exact(stream, 1) == marker, "missing Weaver stream or shape")
            else:
                stream = stack.enter_context(closing(sam(host)))
                request(stream, b"STREAM CONNECT " + handle + b" SILENT=false DESTINATION=" + target,
                        b"STREAM STATUS")
            streams.append(stream)
        with ThreadPoolExecutor(max_workers=width) as workers:
            for start, count in ((0, WARMUP), (WARMUP, measured)):
                if start:
                    print("+", end="", flush=True)
                    require(exact(sys.stdin.buffer, 1) == b"+", "missing sampler start")
                began = time.monotonic()
                if start and trace:
                    print(f"wave_side=origin start_utc_s={int(time.time()) % 86400} "
                          f"start_mono_s={began:.6f}", file=sys.stderr)
                tasks = [workers.submit(transfer, i, s, start, count) for i, s in enumerate(streams)]
                totals = [task.result() for task in tasks]
                elapsed = time.monotonic() - began
                if start:
                    forward = WAVE * sum(waves for _, _, waves in totals)
                    verified = forward * (2 if mode == "duplex" else 1)
                    # Signal both routers' stop cut as soon as the last
                    # echo is checked, before formatting or printing results.
                    sys.stdout.buffer.write(verified.to_bytes(8, "big"))
                    sys.stdout.buffer.flush()
                    if preflight:
                        continue
                    results = [(duration, gap) for duration, gap, _ in totals]
                    timing = "per_stream_elapsed_gap_s"
                    if mode == "duplex":
                        print(f"forward_verified={forward} reverse_verified={forward}", file=sys.stderr)
                        timing = "per_stream_elapsed_max_wave_s"
                    elif mode == "mixed":
                        print(f"transit_verified={3 * WAVE * count} direct_verified={WAVE * count} "
                              f"transit_elapsed_s={max(row[0] for row in totals[:3]):.6f} "
                              f"direct_elapsed_s={totals[3][0]:.6f}", file=sys.stderr)
                    shape = "requested_quantity=2" if mode == "parallel" else "quantity=1"
                    print(f"origin={role} {mode} streams={width} {shape} verified_bytes={verified} "
                          f"goodput_KiB_s={verified / 1024 / elapsed:.3f} "
                          f"{timing}={results}", file=sys.stderr)
        require(exact(sys.stdin.buffer, 1) == b"+", "missing sampler stop")
        for stream in streams:
            stream.write(b"+")
            stream.flush()
        if sys.argv[1] == "linux-origin":
            for stream in streams:
                require(exact(stream, 1) == b"!", "missing final peer receipt")
                stream.write(b"=")
                stream.flush()
            print("+", end="", flush=True)
            # The controller waits until every peer confirms receipt.
            require(exact(sys.stdin.buffer, 1) == b"+", "missing application release")
        else:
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


if __name__ == "__main__":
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
