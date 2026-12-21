# SPDX-License-Identifier: GPL-3.0-or-later
"""Test report validation without starting a tracker or borrowing its results."""
import contextlib
import io
import json
import sys
from pathlib import Path
import tempfile
import unittest

import lifecycle


class LifecycleTests(unittest.TestCase):
    def test_missing_inputs_are_unavailable(self):
        out = io.StringIO()
        with tempfile.TemporaryDirectory() as root, contextlib.redirect_stdout(out):
            code = lifecycle.main(["a" * 12, "--matrix", "--fixtures", root])
        report = json.loads(out.getvalue())
        self.assertNotEqual(code, 0)
        self.assertEqual(set(report["cases"]), {"js", "wt", "aquatic", "owt"})
        for case in report["cases"].values():
            self.assertEqual(case["status"], "unavailable")
            self.assertNotIn("streams", case)

    def test_exit_zero_and_test_name_alone_are_insufficient(self):
        with self.assertRaises(RuntimeError):
            lifecycle.evidence(f"test {lifecycle.TEST} ... ok\n", "")

    def test_invalid_bridge_records_fail_the_case(self):
        for record in ("[[]]", "null", '[["A","periodic",42,0,111]]'):
            with self.subTest(record=record), self.assertRaisesRegex(RuntimeError, "invalid tracker"):
                lifecycle.evidence(
                    f"test {lifecycle.TEST} ... ok\n", f"TRACKER_FRAMES {record}\n"
                )

    def test_override_is_limited_to_one_case(self):
        args = lifecycle.arguments([
            "a" * 12, "--matrix", "--runtime", "wt=" + "b" * 12,
            "--fixture", "aquatic=target/aquatic_ws",
        ])
        self.assertEqual(args.runtime, {"wt": "b" * 12})
        self.assertEqual(args.fixture, {"aquatic": "target/aquatic_ws"})
        self.assertEqual(args.image, "a" * 12)

    def test_matrix_rejects_tags_and_unknown_names(self):
        for override in ("unknown=" + "a" * 12, "owt=image:latest"):
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                lifecycle.arguments(["b" * 12, "--matrix", "--runtime", override])

    @unittest.skipIf(sys.version_info < (3, 11), "custom configuration uses tomllib")
    def test_custom_aquatic_config_supplies_loopback_port_only(self):
        with tempfile.TemporaryDirectory() as root:
            config = Path(root) / "test.toml"
            config.write_text('[network]\naddress = "127.0.0.1:19777"\n')
            self.assertEqual(lifecycle.aquatic_port(config), "19777")
            config.write_text('[network]\naddress = "0.0.0.0:19777"\n')
            with self.assertRaises(ValueError):
                lifecycle.aquatic_port(config)
            config.write_text('network = "loopback"\n')
            with self.assertRaises(ValueError):
                lifecycle.aquatic_port(config)


if __name__ == "__main__":
    unittest.main()
