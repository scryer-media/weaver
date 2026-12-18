# SPDX-License-Identifier: GPL-3.0-or-later
"""Container isolation for the offline browser peers."""
import io
import sys
import unittest
from unittest.mock import MagicMock, patch

import peer


class BrowserTests(unittest.TestCase):
    def command(self, browser):
        argv = ["peer.py", "binary", "image", "--" + browser]
        rust = MagicMock()
        rust.__enter__.return_value.stdout = io.BytesIO(b"READY\n")
        with patch.object(sys, "argv", argv), patch(
            "peer.subprocess.Popen", side_effect=[rust, OSError]
        ) as run:
            with self.assertRaises(OSError):
                peer.main()
        command = run.call_args.args[0]
        self.assertIn("--network=none", command)
        self.assertIn("--cap-drop=all", command)
        self.assertIn("--security-opt=no-new-privileges", command)
        self.assertEqual(command[-1], browser)
        return command

    def test_firefox_uses_a_private_loopback_default_route(self):
        command = self.command("firefox")
        self.assertIn("--user=1000:1000", command)
        self.assertEqual([arg for arg in command if arg.startswith("--cap-add")],
                         ["--cap-add=SYS_CHROOT"])
        self.assertIn("--entrypoint=unshare", command)
        self.assertIn("-Urn", command)
        self.assertIn("ip route add default dev lo src 127.0.0.1", command[command.index("-ec") + 1])

    def test_chrome_channels_keep_the_direct_node_entrypoint(self):
        for browser in ("chrome", "chromium"):
            with self.subTest(browser=browser):
                command = self.command(browser)
                self.assertIn("--entrypoint=node", command)
                self.assertFalse(any(arg.startswith("--cap-add") for arg in command))
                self.assertNotIn("-Urn", command)


if __name__ == "__main__":
    unittest.main()
