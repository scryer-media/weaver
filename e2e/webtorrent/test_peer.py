# SPDX-License-Identifier: GPL-3.0-or-later
"""Offline runner tests. No browser, test executable or container required."""
import asyncio
import io
import sys
import unittest
from unittest.mock import MagicMock, patch

import linux_pair
import peer
import qbittorrent


class RelayTests(unittest.IsolatedAsyncioTestCase):
    def test_benchmark_reports_the_granted_receive_buffer(self):
        pair = linux_pair.Pair(None, "download", 64 << 20)
        sock = MagicMock()
        sock.getsockopt.return_value = 425984
        pair.configure_relay(sock)
        sock.setsockopt.assert_called_once_with(
            linux_pair.socket.SOL_SOCKET, linux_pair.socket.SO_RCVBUF, 4 << 20
        )
        self.assertEqual(pair.relay_buffer, 425984)

    def test_go_peer_gathers_its_candidate_only_after_tracker_ready(self):
        discovery = qbittorrent.Discovery()
        discovery.connection_made(MagicMock())
        discovery.wait_for_tracker = True
        source = (qbittorrent.HOST, 41234)
        request = b"\0\1\0\0\x21\x12\xa4\x42" + bytes(range(12))
        discovery.datagram_received(request, source)
        discovery.transport.sendto.assert_not_called()
        discovery.tracker_ready()
        reply, addr = discovery.transport.sendto.call_args.args
        self.assertEqual(addr, source)
        self.assertEqual(reply[4:20], request[4:20])
        discovery.datagram_received(request, source)
        self.assertEqual(discovery.transport.sendto.call_count, 2)

    async def test_buffered_transfer_services_return_traffic(self):
        loop = asyncio.get_running_loop()
        events = []
        relay = qbittorrent.Relay(events.append)
        relay.target = ("127.0.0.1", 9000)
        relay.transport = MagicMock()

        def deliver(data, target):
            events.append(data)
            loop.call_soon(relay.datagram_received, b"ack", target)

        relay.transport.sendto.side_effect = deliver
        reader = asyncio.StreamReader()
        reader.feed_data(b"\0\0\0\x01x" * 64 + b"\0\0\0\x08VERIFIED")
        done = loop.create_future()
        await relay.pump(reader, done)
        self.assertEqual(done.result(), "verified")
        self.assertIn(b"ack", events[:16])


class RunnerTests(unittest.TestCase):
    def test_offerer_can_vary_independently_of_transfer_direction(self):
        for mode in ("upload", "download", "idle"):
            default = linux_pair.bridge_env(mode, 1024, None)
            self.assertEqual(default["RTC_OFFER"], "1" if mode == "download" else "0")
            for offerer in ("weaver", "peer"):
                env = linux_pair.bridge_env(mode, 1024, offerer)
                self.assertEqual(env["RTC_SEED"], "0" if mode == "download" else "1")
                self.assertEqual(env["RTC_OFFER"], "1" if offerer == "weaver" else "0")
                self.assertEqual("RTC_HOLD_RELAY" in env, mode == "idle")

    def test_transfer_costs_follow_the_selected_peer_and_exclude_the_relay(self):
        for client in ("qbit", "webtorrent", "anacrolix"):
            for mode in ("download", "upload"):
                pair = linux_pair.Pair(MagicMock(pid=11), mode, 64 << 20, client)
                pair.remote = MagicMock(pid=22)
                pair.write = MagicMock()
                pair.sample = MagicMock(side_effect=[
                    (1_000_000_000, (0.5, {}), (1.0, {})),
                    (3_000_000_000, (1.0, {}), (2.5, {})),
                ])
                with patch("linux_pair.time.process_time_ns", side_effect=[0, 250_000_000]), \
                        patch("linux_pair.peak_rss_kib", side_effect=lambda pid: pid * 10):
                    pair.send(b"\x16")
                    self.assertIsNone(pair.started)
                    pair.send(b"\x17")
                    pair.send(b"\x17")
                    pair.record()
                self.assertEqual(pair.result["MiB_per_s"], 32)
                self.assertEqual(pair.result["weaver"]["cpu_seconds_per_GiB"], 8)
                self.assertEqual(pair.result[client]["cpu_seconds_per_GiB"], 24)
                self.assertEqual(pair.result["relay_cpu_seconds"], 0.25)
                self.assertEqual(pair.result["weaver"]["peak_rss_KiB"], 110)
                self.assertEqual(pair.result[client]["peak_rss_KiB"], 220)

    def test_binding_replies_have_a_separate_rolling_peak(self):
        traffic = peer.Traffic()
        header = b"\0\0\x21\x12\xa4\x42" + bytes(12)
        with patch("peer.time.monotonic_ns", return_value=0) as clock:
            traffic.record(b"\x00\x01" + header)
            traffic.record(b"\x01\x01" + header)
            traffic.record(b"\x01\x11" + header)
            traffic.record(b"\x01\x01" + bytes(18))
            traffic.record(b"\x01\x01" + header[:-1])
            clock.return_value = 1_000_000_000
            traffic.record(b"\x01\x01" + header)
        self.assertEqual((traffic.peak_checks, traffic.peak_replies), (1, 2))

    def test_idle_window_requires_consent_but_no_further_payload(self):
        pair = linux_pair.Pair(MagicMock(), "idle", 100)
        pair.write = MagicMock()
        sample = (0.0, {"1": 2})
        pair.sample = MagicMock(side_effect=[(0, sample, sample), (20_000_000_000, sample, sample)])
        response = b"\x01\x01\0\0\x21\x12\xa4\x42"
        pair.send(response + bytes(12))
        pair.send(b"\x17")
        for i in range(5):
            self.assertIsNone(pair.result)
            pair.send(response + bytes([i]) * 12)
        pair.write.assert_called_with(b"START_RELAY")
        self.assertEqual(pair.result["consent_intervals"], 4)
        self.assertEqual(pair.result["incoming_application_packets"], 0)

    def test_anacrolix_is_mounted_read_only_in_the_isolated_tracker(self):
        import tempfile

        with tempfile.NamedTemporaryFile() as exe:
            exe.write(b"\x7fELF")
            exe.flush()
            argv = ["peer.py", "binary", "image", "--anacrolix", exe.name]
            rust = MagicMock()
            rust.__enter__.return_value.stdout = io.BytesIO(b"READY\n")
            with patch.object(sys, "argv", argv), patch("peer.subprocess.Popen", side_effect=[rust, OSError]) as run:
                with self.assertRaises(OSError):
                    peer.main()
                command = run.call_args.args[0]
                self.assertIn("--network=none", command)
                self.assertIn("--pull=never", command)
                self.assertIn(f"{peer.Path(exe.name).resolve()}:/peer:ro", command)
                self.assertIn("--anacrolix", command)

    def test_node_uses_the_offline_tracker_container(self):
        argv = ["peer.py", "binary", "image", "--webtorrent"]
        rust = MagicMock()
        rust.__enter__.return_value.stdout = io.BytesIO(b"READY\n")
        with patch.object(sys, "argv", argv), patch("peer.subprocess.Popen", side_effect=[rust, OSError]) as run:
            with self.assertRaises(OSError):
                peer.main()
            command = run.call_args.args[0]
            self.assertIn("--network=none", command)
            self.assertIn("--pull=never", command)
            self.assertIn("--webtorrent", command)
            self.assertIn("--entrypoint=python3", command)

    def test_preexisting_seed_cannot_finish_the_download(self):
        # WebTorrent also announces completion after verifying existing files.
        self.assertFalse(qbittorrent.download_complete({"event": "completed"}, weaver_seed=False))
        self.assertFalse(qbittorrent.download_complete({"event": "started"}, weaver_seed=True))
        self.assertTrue(qbittorrent.download_complete({"event": "completed"}, weaver_seed=True))

    def test_rust_progress_never_shares_the_frame_stream(self):
        argv = ["peer.py", "binary", "image", "--firefox", "--echo"]
        with patch.object(sys, "argv", argv), patch("peer.subprocess.Popen", side_effect=OSError) as run:
            with self.assertRaises(OSError):
                peer.main()
            self.assertIn("--test-threads=1", run.call_args.args[0])

    def test_invalid_frame_releases_writer(self):
        source = io.BytesIO(b"test offline_echo has been running for over 60 seconds\n")
        target = io.BytesIO()
        traffic = peer.Traffic()
        peer.forward(source, target, traffic)
        self.assertFalse(traffic.verified)
        self.assertTrue(target.closed)
        self.assertTrue(source.closed)

    def test_libtest_footer_is_drained(self):
        source = MagicMock()
        source.read.side_effect = [b"ok\n\n", b"test result: ok\n", b""]
        traffic = peer.Traffic()
        peer.forward(source, io.BytesIO(), traffic)
        self.assertFalse(traffic.verified)
        self.assertEqual(source.read.call_count, 3)

    def test_matrix_runs_every_role_once(self):
        for echo in (False, True):
            argv = ["peer.py", "binary", "image", "--chrome", "--matrix"]
            if echo:
                argv.append("--echo")
            with patch.object(sys, "argv", argv), patch("peer.transfer") as run:
                peer.main()
                roles = [call.args[0] for call in run.call_args_list]
                self.assertTrue(all(role.browser == "chrome" for role in roles))
                self.assertCountEqual(
                    [(role.offer, role.seed, role.relay) for role in roles],
                    [(offer, seed, relay)
                     for offer in (True, False)
                     for seed, relay in ((False, False), (True, False), (True, True))
                     if not echo or not seed],
                )


if __name__ == "__main__":
    unittest.main()
