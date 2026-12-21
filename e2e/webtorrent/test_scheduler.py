# SPDX-License-Identifier: GPL-3.0-or-later
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import scheduler


class WakeupTests(unittest.TestCase):
    def test_trace_errors_surface_after_the_relay_is_released(self):
        pair = scheduler.TracedPair(None, "idle", 1)
        baseline = (1, (0, {"1": 0}), (0, {"2": 0}))
        with tempfile.TemporaryDirectory() as root:
            pair.directory = Path(root)
            with patch.object(scheduler.linux_pair.Pair, "sample", return_value=baseline):
                pair.started = pair.sample()
            with patch.object(scheduler.linux_pair.Pair, "finish"), self.assertRaises(FileNotFoundError):
                pair.finish(1)

    def test_existing_thread_exits_keep_its_wakeups(self):
        pair = scheduler.TracedPair(None, "idle", 1)
        samples = [(1, (0, {"1": 0, "3": 0}), (0, {"2": 0})),
                   (2, (0, {"1": 1}), (0, {"2": 0}))]
        with tempfile.TemporaryDirectory() as root:
            pair.directory = Path(root)
            events = pair.directory / "events/sched"
            for name in ("sched_wakeup", "sched_process_fork"):
                (events / name).mkdir(parents=True)
            with patch.object(scheduler.linux_pair.Pair, "sample", side_effect=samples):
                pair.started = pair.sample()
                pair.record()
            self.assertEqual((pair.directory / "tracing_on").read_text(), "0")
            (pair.directory / "trace").write_text(
                "# entries-in-buffer/entries-written: 1/1\n"
                "thread-2 [000] d..2. 17.10: sched_wakeup: comm=worker pid=3 prio=120 target_cpu=000\n"
            )
            with patch.object(scheduler.linux_pair.Pair, "finish"):
                pair.finish(1)
            self.assertEqual(pair.result["weaver"]["scheduler_wakeups"], 1)
            self.assertEqual(pair.result["weaver"]["changed_threads"], 1)

    def test_filter_uses_woken_threads(self):
        self.assertEqual(scheduler.pid_filter([{21: 0, 23: 1}, {7: 0}]),
                         "pid == 7 || pid == 21 || pid == 23")
        with self.assertRaises(ValueError):
            scheduler.pid_filter([{}, {4: 0}])
        self.assertEqual(scheduler.pid_filter([{"7": 0}], "parent_pid"), "parent_pid == 7")

    def test_new_threads_invalidate_the_measurement_even_if_they_already_exited(self):
        trace = """# entries-in-buffer/entries-written: 1/1
thread-7 [000] d..2. 17.20: sched_process_fork: comm=worker pid=7 child_comm=helper child_pid=9
"""
        with self.assertRaisesRegex(RuntimeError, "new thread"):
            scheduler.wakeups(trace, [{"7": 0}])

    def test_wakeup_counts_follow_target_not_waker(self):
        trace = """# entries-in-buffer/entries-written: 2/2   #P:1
thread-21 [000] d..2. 17.10: sched_wakeup: comm=worker pid=7 prio=120 target_cpu=000
thread-7 [000] d..2. 17.20: sched_wakeup: comm=other worker pid=7 prio=120 target_cpu=000
"""
        self.assertEqual(scheduler.wakeups(trace, [{"21": 0}, {"7": 0}]), [0, 2])
        for invalid in (trace.replace("2/2", "2/3"), trace.replace("pid=7", "pid=9"),
                        trace.replace("2/2", "3/3"), ""):
            with self.subTest(invalid=invalid), self.assertRaises(RuntimeError):
                scheduler.wakeups(invalid, [{"21": 0}, {"7": 0}])


if __name__ == "__main__":
    unittest.main()
