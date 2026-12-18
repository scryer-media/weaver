# SPDX-License-Identifier: GPL-3.0-or-later
import asyncio
import hashlib
from types import SimpleNamespace
import unittest

import head_to_head as bench


class OutputTests(unittest.IsolatedAsyncioTestCase):
    async def test_first_signal_may_share_the_libtest_header(self):
        stdout = asyncio.StreamReader()
        stdout.feed_data(b"test " + bench.CASE.encode() + b' ... ANSWER "sdp"\n')
        stdout.feed_eof()
        result = await bench.line(SimpleNamespace(stdout=stdout), b"ANSWER ")
        self.assertEqual(result, b'"sdp"')


class ComparisonTests(unittest.TestCase):
    def test_udp_drops_are_attributed_only_to_a_unique_live_socket(self):
        sdp = "a=candidate:1 1 UDP 1 127.0.0.1 4001 typ host\r\n"
        entry = " 1: 0100007F:0FA1 00000000:0000 07 0:0 0:0 0 1000 0 10 2 0 93"
        other = entry.replace(":0FA1", ":0FA2")
        self.assertEqual(bench.udp_drops(sdp, [other, entry]), 93)
        self.assertIsNone(bench.udp_drops(sdp, [other]))
        self.assertIsNone(bench.udp_drops(sdp, [entry, entry]))

    def test_the_same_torrent_describes_every_indexed_block(self):
        torrent, info_hash = bench.metainfo()
        info = torrent.split(b"4:info", 1)[1][:-1]
        self.assertEqual(hashlib.sha1(info).digest(), info_hash)
        hashes = info.split(b"6:pieces81920:", 1)[1][:-1]
        self.assertEqual(len(hashes), 4096 * 20)
        self.assertEqual(len(set(bench.block(i)[:32] for i in range(4096))), 4096)
        for index in range(4096):
            data = bench.block(index)
            self.assertEqual(len(data), 16384)
            self.assertEqual(hashlib.sha1(data).digest(), hashes[20*index:20*index+20])

    def test_only_one_loopback_udp_candidate_is_sent(self):
        local = "a=candidate:1 1 UDP 1 127.0.0.1 4001 typ host\r\n"
        other = local.replace("127.0.0.1", "192.0.2.1")
        self.assertEqual(bench.local_sdp(other + local), local)
        with self.assertRaises(ValueError):
            bench.local_sdp(other)

    def test_costs_are_computed_over_the_same_interval(self):
        result = bench.rates(2.0, 3.5, 0.5)
        self.assertEqual(result["MiB_s"], 32)
        self.assertEqual(result["client_cpu_s_GiB"], 56)
        self.assertEqual(result["reference_cpu_s_GiB"], 8)
