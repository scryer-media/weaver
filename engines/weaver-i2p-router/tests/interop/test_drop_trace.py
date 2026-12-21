# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Exercise the fixture log parsers offline. No router or container required."""

import contextlib
import io
import os
import subprocess
import unittest
from unittest.mock import patch

import compare


def local_logs(*args):
    if "awk" in args:
        logs = (
            "23:59:58@worker Streaming: Resend #2, stream=drop-me\n"
            "23:59:59@worker Streaming: No outbound tunnels in the pool\n"
            "00:00:07@worker Streaming: Resend #3, stream=drop-me\n"
        )
        cmd = list(args[args.index("awk"):-1])
    else:
        _, script, _, first, last = args[-5:]
        logs = (
            "Dec 18, 2026, 11:59:59\u202fPM Drop per-tunnel part. msg. IBGW drop-me\n"
            "Dec 19, 2026, 12:00:00\u202fAM Drop per-tunnel part. msg. IBGW drop-me\n"
            "Dec 19, 2026, 12:00:00\u202fAM Drop shared part. msg. OBEP drop-me\n"
            "Dec 19, 2026, 12:00:01\u202fPM Drop shared part. msg. PARTICIPANT drop-me\n"
            "Dec 19, 2026, 12:00:02\u202fPM Drop shared part. msg. OBEP drop-me\n"
        )
        # Use the exact awk body between the two shell quotes.
        cmd = ["awk", "-v", f"first={first}", "-v", f"last={last}", script.split("'")[1]]
    return subprocess.check_output(cmd, input=logs.encode())


@patch.dict(os.environ, WEAVER_I2P_TRACE_WAVES="1")
@patch.object(compare.lab, "podman", local_logs)
class DropTrace(unittest.TestCase):
    def test_exact_counter_cut_across_midnight_and_noon(self):
        with contextlib.redirect_stderr(io.StringIO()) as log:
            compare.java_timeline("java", (1, 0, 1, 0, 0), (2, 2, 2, 1, 1))
        self.assertEqual(log.getvalue().splitlines(), [
            "java_drop_utc_s=0 gateway=1 endpoint=1 participant=0 shared=1",
            "java_drop_utc_s=43201 gateway=0 endpoint=0 participant=1 shared=1",
        ])

    def test_echo_cut_excludes_previous_attempts_and_identifiers(self):
        with contextlib.redirect_stderr(io.StringIO()) as log:
            self.assertEqual(compare.east_snapshot("east", since=1), (1, 2))
        self.assertEqual(log.getvalue(), "echo_retry_utc_s=7 attempt=3\n")
        with self.assertRaises(SystemExit):
            compare.east_snapshot("east", since=3)


class StockProfile(unittest.TestCase):
    def test_all_five_references_must_have_default_bandwidth(self):
        ids = {name: name for name in ("i2pd", "java", *compare.lab.HOPS)}
        overrides = {}

        def profiles(action, user_flag, user, name, program, script, config):
            body = "router.networkID=77\n" if name == "java" else "netid=77\n"
            return subprocess.check_output([program, script],
                                           input=(body + overrides.get(name, "")).encode())

        with patch.object(compare.lab, "podman", profiles), contextlib.redirect_stdout(io.StringIO()):
            compare.require_stock(ids)
            for name in ids:
                overrides[name] = ("i2np.bandwidth.inboundKBytesPerSecond=65536\n"
                                   if name == "java" else "bandwidth=65536\n")
                with self.subTest(name=name), self.assertRaises(SystemExit):
                    compare.require_stock(ids)
                overrides.clear()


if __name__ == "__main__":
    unittest.main()
