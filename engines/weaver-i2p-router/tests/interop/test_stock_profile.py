# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Check the stock profile guard offline. No router or container required."""

import contextlib
import io
import subprocess
import unittest
from unittest.mock import patch

import compare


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
