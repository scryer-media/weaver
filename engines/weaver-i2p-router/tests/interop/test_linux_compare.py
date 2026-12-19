# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Offline framing and accounting checks. No lab or sockets required."""

import base64
from contextlib import nullcontext
import io
import sys
import unittest
from unittest.mock import MagicMock, patch

import compare_sidecar as sidecar
import linux_compare as linux
from linux_compare import check_delivery, plan, report, report_tunnels, snapshot, tunnel_counts

WAVE = sidecar.WAVE


class SchedulerSample(unittest.TestCase):
    sample = (b"threads 2\nborn 5 345\nborn 8 777\nname 8 i2p-verify\n"
              b"name 5 extra task\ncpu 5 100 5\ncpu 8 200 7\nthreads 2\n+\n")

    def parse(self, data):
        sampler = MagicMock(stdin=io.BytesIO(), stdout=io.BytesIO(data))
        rows = snapshot(sampler, b"start")
        self.assertEqual(sampler.stdin.getvalue(), b"start\n")
        return rows

    def test_cpu_per_decimal_gb_sums_exact_thread_deltas(self):
        first = self.parse(self.sample)
        last = self.parse(self.sample.replace(b"100 5", b"200 7").replace(b"200 7\nthreads", b"400 8\nthreads"))
        for role in ("weaver", "i2pd"):
            with patch.object(sys, "stdout", io.StringIO()) as output:
                report(role, first, last, 100, "fast")
            self.assertIn(f"origin={role} cpu_seconds_per_verified_GB=3.000 switches=3 threads=2",
                          output.getvalue())
            self.assertIn("scenario=fast cpu_scope=all_origin_router_threads", output.getvalue())
            self.assertNotIn("extra task", output.getvalue())

    def test_omissions_duplicates_or_changes_within_a_cut_fail(self):
        for row in self.sample.splitlines(keepends=True):
            if row != b"+\n":
                for replacement in (b"", row + row):
                    with self.subTest(row=row, replacement=replacement), self.assertRaises(SystemExit):
                        self.parse(self.sample.replace(row, replacement, 1))
        for old, new in ((b"born 8", b"born 9"), (b"name 5", b"name 8"),
                         (b"cpu 8", b"cpu 5"), (b"cpu 8 200", b"cpu 8 -2"),
                         (b"threads 2\n+", b"threads 3\n+"), (b"threads 2", b"threads 257")):
            with self.subTest(old=old), self.assertRaises(SystemExit):
                self.parse(self.sample.replace(old, new))

    def test_reuse_rename_and_counter_reset_cannot_hide_in_totals(self):
        first = self.parse(self.sample)
        larger = self.sample.replace(b"100 5", b"400 12")
        for old, new in ((b"777", b"778"), (b"i2p-verify", b"changed"),
                         (b"200 7", b"199 8"), (b"200 7", b"201 6")):
            with self.subTest(old=old), self.assertRaises(SystemExit):
                report("weaver", first, self.parse(larger.replace(old, new)), 100, "fast")


class Comparison(unittest.TestCase):
    def test_existing_shapes_and_mixed_barriers(self):
        self.assertEqual(plan("fast", 1024), [("east", b"1028\n", 1)])
        self.assertEqual(plan("shared", 8), [("transit", b"SHARED 12\n", 3)])
        self.assertEqual(plan("parallel", 8), plan("shared", 8))
        self.assertEqual(plan("mixed", 8), plan("shared", 8) + plan("fast", 8))
        self.assertEqual(plan("duplex", 8), [("east", b"DUPLEX 12\n", 1)])
        for mode, width, frames in (("fast", 1, 8), ("shared", 3, 24), ("parallel", 3, 24),
                                    ("mixed", 4, 32), ("duplex", 1, 16), ("blackout", 1, 8)):
            check_delivery(mode, 8, width, WAVE * frames)
            for invalid in (WAVE * (frames - 1), WAVE * frames + 1):
                with self.assertRaises(SystemExit):
                    check_delivery(mode, 8, width, invalid)

    def test_parallel_sessions_do_not_trigger_the_explicit_peer_quantity_clamp(self):
        with patch.object(sidecar, "request") as request:
            for relay in ("east-hop", "west-hop,north-hop"):
                sidecar.session(None, 1, relay, quantity=2)
                options = request.call_args.args[1].split()
                self.assertIn(b"trustedRouters=" + relay.encode("ascii"), options)
                self.assertFalse(any(arg.startswith(b"explicitPeers=") for arg in options))
                for direction in (b"inbound.", b"outbound."):
                    self.assertIn(direction + b"quantity=2", options)
                    self.assertIn(direction + b"length=1", options)
            sidecar.session(None, 2, "relay")
            self.assertIn(b"explicitPeers=relay", request.call_args.args[1].split())
            for shape in ((2, "relay"), (1, None), (0, None)):
                with self.assertRaises(SystemExit):
                    sidecar.session(None, *shape, quantity=2)

    def test_parallel_bridge_requires_a_shape_marker_on_all_three_streams(self):
        def exercise(markers):
            listener = MagicMock()
            sockets = [MagicMock() for _ in markers]
            listener.accept.side_effect = [(sock, ("10.77.190.8", 1)) for sock in sockets]
            for sock, marker in zip(sockets, markers, strict=True):
                stream = sock.makefile.return_value.__enter__.return_value
                stream.read.side_effect = [marker, b"!"]
                stream.read1.side_effect = lambda _, s=stream: bytes(s.write.call_args.args[0])
            stdin = io.TextIOWrapper(io.BytesIO(base64.b64encode(bytes(387)) + b"\n++++++"))
            stdout = io.TextIOWrapper(io.BytesIO(), write_through=True)
            args = ["test", "linux-origin", "relay", "weaver", "3", "2", "parallel"]
            with (patch.object(sys, "argv", args), patch.object(sys, "stdin", stdin),
                  patch.object(sys, "stdout", stdout), patch.object(sys, "stderr", io.StringIO()),
                  patch("socket.socket") as socket, patch("select.select", return_value=([listener], [], []))):
                socket.return_value.__enter__.return_value = listener
                sidecar.shared_origin()
            self.assertEqual(stdout.buffer.getvalue(), b"++" + (6 * WAVE).to_bytes(8, "big") + b"+")

        exercise([b"P", b"P", b"P"])
        with self.assertRaisesRegex(SystemExit, "missing Weaver stream or shape"):
            exercise([b"P", b"P", b"+"])

    def test_parallel_builds_report_missing_quantity_and_reject_reset(self):
        ids = dict(east="a", i2pd="b", java="c")
        with patch("lab.podman", side_effect=[b"3 1", b"5 2", b"2 2", b"5 3", b"6 4", b"4 4"]):
            before = tunnel_counts(ids, "i2pd", True)
            after = tunnel_counts(ids, "i2pd", True)
        with patch.object(sys, "stdout", io.StringIO()) as output:
            report_tunnels(before, after)
        self.assertIn("east built_in=2 built_out=2 two_each_observed=yes", output.getvalue())
        self.assertIn("i2pd built_in=1 built_out=2 two_each_observed=no", output.getvalue())
        self.assertIn("java joined_ibgw=2 joined_obep=2", output.getvalue())
        with self.assertRaises(SystemExit):
            report_tunnels(after, before)
        with patch.object(sys, "stdout", io.StringIO()), self.assertRaises(SystemExit):
            report_tunnels(before, after, qualify=True)

    evidence = (b"native_ready_inbound=4 native_ready_outbound=4 fresh_via=2 fresh_leases=2 "
                b"live_lease_choices_min=2 live_lease_choices_max=2 parallel_observed=true\n")

    def test_preflight_checks_echo_and_receipts_without_reporting_a_trial(self):
        remote = base64.b64encode(bytes(387))
        stdin = io.TextIOWrapper(io.BytesIO(remote + b"\n++++++"))
        stdout = io.TextIOWrapper(io.BytesIO(), write_through=True)
        streams = [MagicMock() for _ in range(3)]
        for stream in streams:
            stream.read1.side_effect = lambda _, s=stream: bytes(s.write.call_args.args[0])
            stream.read.return_value = b"!"
        args = ["test", "linux-origin", "relay", "i2pd", "3", "2", "preflight"]
        with (patch.object(sys, "argv", args), patch.object(sys, "stdin", stdin),
              patch.object(sys, "stdout", stdout), patch.object(sys, "stderr", io.StringIO()) as trace,
              patch.object(sidecar, "TRACE_WAVES", True),
              patch.object(sidecar, "sam", side_effect=[MagicMock(), *streams]),
              patch.object(sidecar, "session", return_value=b"ID=test") as session,
              patch.object(sidecar, "request") as request):
            sidecar.shared_origin()
        session.assert_called_once()
        self.assertEqual(session.call_args.kwargs, {"quantity": 2})
        self.assertEqual([call.args[1].split(b"DESTINATION=")[1] for call in request.call_args_list],
                         [remote] * 3)
        self.assertEqual(stdout.buffer.getvalue(), b"+" + (6 * WAVE).to_bytes(8, "big") + b"+")
        self.assertEqual(trace.getvalue(), "")
        for stream in streams:
            stream.write.assert_called_with(b"=")

    def test_qualification_reports_only_numeric_repair_counters(self):
        repairs = (b"measured_stream_resend_bytes=821 measured_stream_resend_attempt_bytes=910 "
                   b"measured_fresh_probe_segments=3\n")
        malformed = repairs.rstrip() + b" unexpected\n"
        with patch.object(sys, "stdout", io.StringIO()) as output:
            linux.qualify_paths(io.BytesIO(malformed + repairs + self.evidence))
        self.assertEqual(output.getvalue(), (repairs + self.evidence).decode())

    def test_qualification_requires_live_choices_and_fresh_sends(self):
        with patch.object(sys, "stdout", io.StringIO()) as output:
            linux.qualify_paths(io.BytesIO(b"discarded\n" + self.evidence))
            self.assertEqual(output.getvalue(), self.evidence.decode())
            for data in (b"", self.evidence * 2, self.evidence.replace(b"min=2", b"min=1"),
                         self.evidence.replace(b"via=2", b"via=1"),
                         self.evidence.replace(b"leases=2", b"leases=1"),
                         self.evidence.replace(b"true", b"false"),
                         self.evidence.replace(b"true", b"true extra")):
                with self.assertRaises(SystemExit):
                    linux.qualify_paths(io.BytesIO(data))

    def test_qualification_reuses_only_the_echo_session_and_samples_once(self):
        remote = base64.b64encode(bytes(387)) + b"\n"
        verified = (6 * WAVE).to_bytes(8, "big")

        def child(data):
            process = MagicMock(stdin=io.BytesIO(), stdout=io.BytesIO(data))
            process.__enter__.return_value = process
            process.wait.return_value = 0
            return process

        peer = child(remote + b"++++++++")
        prior = child(b"+" + verified + b"+")
        origin = child(b"++" + verified + b"+")
        router = child(self.evidence)
        sampler = child(b"")
        before = dict(east=(0, 1), i2pd=(1, 2))
        after = dict(east=(2, 3), i2pd=(3, 4))

        def cut(process, marker):
            self.assertIs(process, sampler)
            prior.wait.assert_called_once()
            self.assertEqual(prior.stdin.getvalue(), remote + b"++++++")
            return {(1, 2): (1 if marker == b"start" else 2, 0, b"worker")}

        with (patch.object(sys, "stdout", io.StringIO()) as output,
              patch.dict(linux.os.environ, WEAVER_I2P_TRACE_DROPS="1"),
              patch.object(linux, "native", return_value=nullcontext("local")),
              patch.object(linux.compare, "command", side_effect=lambda _, action: [action]),
              patch.object(linux.compare, "java_drops", side_effect=[(1,) * 7, (2,) * 7]),
              patch.object(linux.compare, "java_timeline"),
              patch.object(linux.compare, "east_snapshot", side_effect=[(9, 16), (11, 19)]) as east,
              patch.object(linux.lab, "podman"), patch.object(linux.lab, "await_publication"),
              patch.object(linux, "tunnel_counts", side_effect=[before, after]),
              patch.object(linux, "snapshot", side_effect=cut) as snapshot,
              patch.object(linux.subprocess, "run"),
              patch.object(linux.subprocess, "Popen",
                           side_effect=[peer, prior, origin, router, sampler]) as popen):
            ids = dict(pipe="app", java="relay", east="echo")
            linux.transfer(ids, "weaver", "parallel", 2, qualify=True)
        east.assert_called_with("echo", since=16)
        self.assertIn("east_missing_outbound=2 east_retries=3", output.getvalue())
        self.assertEqual(popen.call_args_list[1].args[0][-1], "preflight")
        self.assertEqual([call.args[1] for call in snapshot.call_args_list], [b"start", b"finish"])
        self.assertEqual(origin.stdin.getvalue(), remote + b"++++++")
        self.assertEqual(peer.stdin.getvalue(), b"PREFLIGHT SHARED 6\nFINAL SHARED 6\nQUIT\n")
        self.assertIn("parallel_qualified=true", output.getvalue())
        self.assertEqual(output.getvalue().count("cpu_seconds_per_verified_GB"), 1)

    def test_replacement_requires_marker_and_subsequent_waves(self):
        self.assertEqual(plan("replacement", 4), [("east", b"RENEW\n", 1)])
        check_delivery("replacement", 4, 1, 5 * WAVE)
        limit = 1_048_576 - 4
        plan("replacement", limit - 1)
        with self.assertRaises(SystemExit):
            plan("replacement", limit)
        check_delivery("replacement", 4, 1, 65537 * WAVE)
        check_delivery("replacement", limit - 1, 1, limit * WAVE)
        for invalid in (4 * WAVE, 5 * WAVE + 1, (limit + 1) * WAVE):
            with self.assertRaises(SystemExit):
                check_delivery("replacement", 4, 1, invalid)

    def test_native_recovery_requires_attested_blackout_or_rotation(self):
        def exercise(mode, markers, expected):
            listener = MagicMock()
            sock = MagicMock()
            stream = sock.makefile.return_value.__enter__.return_value
            stream.read.side_effect = [b"+", *markers, b"!"]
            stream.read1.side_effect = lambda _: bytes(stream.write.call_args.args[0])
            listener.accept.return_value = (sock, ("10.77.190.8", 1))
            stdin = io.TextIOWrapper(io.BytesIO(base64.b64encode(bytes(387)) + b"\n++++"))
            stdout = io.TextIOWrapper(io.BytesIO(), write_through=True)
            args = ["test", "linux-origin", "relay", "weaver", "1", "2"]
            if mode != "fast":
                args.append(mode)
            with (patch.object(sys, "argv", args), patch.object(sys, "stdin", stdin),
                  patch.object(sys, "stdout", stdout), patch.object(sys, "stderr", io.StringIO()) as trace,
                  patch("socket.socket") as socket, patch("select.select", return_value=([listener], [], []))):
                socket.return_value.__enter__.return_value = listener
                sidecar.shared_origin()
            listener.accept.assert_called_once()
            self.assertIn(f"origin=weaver {mode} streams=1", trace.getvalue())
            self.assertEqual(stdout.buffer.getvalue(), b"++" + (expected * WAVE).to_bytes(8, "big") + b"+")
            stream.write.assert_called_with(b"=")

        exercise("fast", [], 2)
        # Shrink the cap so the final valid wave and one missing trailing
        # wave are both exercised without generating gigabytes of data.
        with patch.object(sidecar, "RENEW_WAVES", 8):
            exercise("replacement", [b".", b"R", b"R", b"R"], 4)
            with self.assertRaisesRegex(SystemExit, "unverified post-replacement delivery"):
                exercise("replacement", [b".", b".", b"R", b"R"], 4)
        for invalid in ([b"R", b"."], [b"?"], [b"R", b"R"]):
            with self.assertRaises(SystemExit):
                exercise("replacement", invalid, 4)
        exercise("blackout", [b"B"], 2)
        for invalid in (b"\0", b"", b"R"):
            with self.assertRaisesRegex(SystemExit, "unverified return blackout"):
                exercise("blackout", [invalid], 2)

    def test_duplex_verifies_each_direction_sequence_and_acknowledgement(self):
        forward = sidecar.duplex_frame(4, b"forward")
        reverse = sidecar.duplex_frame(4, b"reverse")
        self.assertNotEqual(forward, reverse)
        for origin, incoming, expected in ((True, reverse + b"A", b"D" + forward),
                                            (False, b"D" + forward, reverse + b"A")):
            stream = MagicMock()
            stream.read.side_effect = io.BytesIO(incoming).read
            sidecar.duplex_wave(stream, 4, origin=origin)
            self.assertEqual(b"".join(call.args[0] for call in stream.write.call_args_list), expected)
            for data in (incoming[:-1], expected, bytes(len(incoming))):
                stream.read.side_effect = io.BytesIO(data).read
                with self.assertRaises(SystemExit):
                    sidecar.duplex_wave(stream, 4, origin=origin)
            stream.read.side_effect = io.BytesIO(incoming).read
            with self.assertRaises(SystemExit):
                sidecar.duplex_wave(stream, 5, origin=origin)

    def test_shared_echo_trace_uses_one_clock_and_excludes_warmup(self):
        streams = [MagicMock() for _ in range(3)]
        for stream in streams:
            stream.readline.return_value = base64.b64encode(bytes(387)) + b"\n"
            stream.read.side_effect = io.BytesIO(bytes(WAVE * 6) + b"+").read
        trace = io.StringIO()
        with (patch.object(sys, "stderr", trace), patch.object(sys, "stdout", io.StringIO()),
              patch.object(sidecar, "TRACE_WAVES", True),
              patch.object(sidecar, "sam", side_effect=streams), patch.object(sidecar, "request")):
            sidecar.shared_echo("test", b"ID=test", 6)
        output = trace.getvalue()
        self.assertEqual(output.count(" start_mono_s="), 1)
        self.assertEqual(output.count(" flush_s="), 6)
        for stream in range(3):
            for wave in (1, 2):
                self.assertEqual(output.count(f"wave_side=echo stream={stream} wave={wave} "), 1)

    def test_mixed_origin_uses_one_session_and_two_destinations(self):
        targets = [base64.b64encode(bytes([i]) + bytes(386)) for i in (1, 2)]
        command = b"\n".join(targets) + b"\n+++++++"
        stdin = io.TextIOWrapper(io.BytesIO(command))
        stdout = io.TextIOWrapper(io.BytesIO(), write_through=True)
        streams = [MagicMock() for _ in range(4)]
        for stream in streams:
            stream.read1.side_effect = lambda _, s=stream: bytes(s.write.call_args.args[0])
            stream.read.return_value = b"!"
        trace = io.StringIO()
        with (patch.object(sys, "argv", ["test", "linux-origin", "relay", "i2pd", "4", "2", "mixed"]),
              patch.object(sys, "stdin", stdin), patch.object(sys, "stdout", stdout),
              patch.object(sys, "stderr", trace), patch.object(sidecar, "TRACE_WAVES", True),
              patch.object(sidecar, "sam", side_effect=[MagicMock(), *streams]),
              patch.object(sidecar, "session", return_value=b"ID=test") as session,
              patch.object(sidecar, "request") as request):
            sidecar.shared_origin()
        session.assert_called_once()
        self.assertEqual([call.args[1].split(b"DESTINATION=")[1] for call in request.call_args_list],
                         [targets[0]] * 3 + [targets[1]])
        self.assertEqual(stdout.buffer.getvalue(), b"+" + (8 * WAVE).to_bytes(8, "big") + b"+")
        for stream in streams:
            stream.write.assert_called_with(b"=")
        output = trace.getvalue()
        self.assertEqual(output.count("first_byte_s="), 8)
        self.assertEqual(output.count("last_byte_s="), 8)
        self.assertEqual(output.count(" start_mono_s="), 1)
        self.assertEqual(output.count(" gap_s="), 8)
        self.assertEqual(output.count("before_gap_bytes=0"), 8)
        self.assertIn("wave_side=origin start_utc_s=", output)
        self.assertIn("transit_verified=196608 direct_verified=65536", output)

    def test_peer_confirmation_rejects_missing_or_extra_payload(self):
        stream = MagicMock()
        stream.read.return_value = b"="
        sidecar.confirm_peer(stream)
        stream.write.assert_called_once_with(b"!")
        for invalid in (b"", b"?", b"+"):
            stream.read.return_value = invalid
            with self.assertRaises(SystemExit):
                sidecar.confirm_peer(stream)


if __name__ == "__main__":
    unittest.main()
