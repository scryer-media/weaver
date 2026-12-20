# SPDX-License-Identifier: GPL-3.0-or-later
"""Safari signaling must never advertise or accept a non-loopback path."""
import unittest

import safari


class SafariTests(unittest.TestCase):
    def test_the_only_ice_server_is_our_loopback_turn(self):
        options = safari.options(45123, "test")
        self.assertEqual(options["iceTransportPolicy"], "relay")
        self.assertEqual([s["urls"] for s in options["iceServers"]],
                         ["turn:127.0.0.1:45123?transport=tcp"])

    def test_safari_must_supply_a_loopback_relay(self):
        base = "a=candidate:1 1 udp 42 127.0.0.1 11111 typ relay\r\n"
        self.assertEqual(safari.validate(base, "relay"), 11111)
        for sdp in (base * 2, "", base.replace("relay", "host"),
                    base.replace("127.0.0.1", "192.0.2.1"),
                    base.replace("udp", "tcp"), base.replace("11111", "0")):
            with self.assertRaises(ValueError):
                safari.validate(sdp, "relay")

    def test_no_additional_path_in_the_weaver_sdp(self):
        base = "a=candidate:1 1 UDP 42 127.0.0.1 6881 typ host\r\n"
        self.assertEqual(safari.validate(base, "host"), 6881)
        with self.assertRaises(ValueError):
            safari.validate(base + base.replace("127.0.0.1", "peer.invalid"), "host")


if __name__ == "__main__":
    unittest.main()
