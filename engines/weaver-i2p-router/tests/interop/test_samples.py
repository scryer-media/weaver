# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import unittest

from samples import check_idle, linux_sample, sample_delta


def snapshot(first, second, enabled=1):
    return linux_sample(f"""schedstats {enabled}
thread 1:101
thread 2:102
task 1
task 2
voluntary_csw:1 {first}
voluntary_csw:2 {second}
wakeups:1 {first}
wakeups:2 {second}
""".encode())


class IdleBudget(unittest.TestCase):
    def test_boundaries_and_counter_reset(self):
        for name in ("interrupt_wakeups", "package_idle_wakeups", "wakeups", "voluntary_csw"):
            counters = {}
            if name in ("interrupt_wakeups", "package_idle_wakeups"):
                counters.update(interrupt_wakeups=0, package_idle_wakeups=0)
            with self.subTest(name=name):
                counters[name] = 1200
                self.assertIn(name, check_idle(counters, 1200))
                for value in (1201, -1):
                    counters[name] = value
                    with self.assertRaises(ValueError):
                        check_idle(counters, 1200)

    def test_missing_data_is_not_zero(self):
        for counters in ({}, {"interrupt_wakeups": 1}):
            with self.assertRaises(ValueError):
                check_idle(counters, 1200)
        with self.assertRaises(ValueError):
            check_idle({"wakeups": 0}, 0)
        with self.assertRaisesRegex(ValueError, "did not advance"):
            check_idle({"wakeups": 0}, 1200, require_schedstats=True)

    def test_scheduler_totals_across_threads_take_priority_over_proxy(self):
        totals = sample_delta(snapshot(7, 2), snapshot(24, 15))
        self.assertEqual(totals, {"wakeups": 30, "voluntary_csw": 30})
        totals["voluntary_csw"] = 142
        self.assertEqual(check_idle(totals, 30, require_schedstats=True), ("wakeups",))
        with self.assertRaises(ValueError):
            check_idle(totals, 29)

    def test_incomplete_thread_coverage_is_never_a_total(self):
        tasks = b"thread 1:1\nthread 2:1\ntask 1\ntask 2\nvoluntary_csw:1 0\n"
        for suffix in (b"", b"voluntary_csw:2 0\nwakeups:1 1\n",
                       b"voluntary_csw:2 0\nwakeups:1 1\nwakeups:1 1\n"):
            with self.assertRaises(ValueError):
                linux_sample(tasks + suffix)

    def test_resets_or_reused_thread_ids_cannot_be_masked_by_other_threads(self):
        before = snapshot(10, 20)
        ids, counters = snapshot(15, 40)
        with self.assertRaises(ValueError):
            sample_delta(before, ({"1:101", "2:103"}, counters))
        with self.assertRaises(ValueError):
            sample_delta(before, (ids, {**counters, "wakeups:1": 9}))
        with self.assertRaises(ValueError):
            sample_delta(before, snapshot(15, 40, enabled=0))

    def test_disabled_scheduler_counters_do_not_certify_idle(self):
        delta = sample_delta(snapshot(0, 0, enabled=0), snapshot(1, 2, enabled=0))
        self.assertEqual(check_idle(delta, 3), ("voluntary_csw", "unverified_wakeups"))
        for counter in delta:
            with self.assertRaises(ValueError):
                check_idle({**delta, counter: 4}, 3)
        for proxy in (delta, {"voluntary_csw": 3},
                      {"interrupt_wakeups": 2, "package_idle_wakeups": 2}):
            with self.assertRaisesRegex(ValueError, "unverified"):
                check_idle(proxy, 3, require_schedstats=True)

    def test_process_accounting_for_java_needs_no_thread_counters(self):
        before = linux_sample(b"cpu_ns 20\nrss_kib 123\nuptime 9\n")
        after = linux_sample(b"cpu_ns 35\nrss_kib 120\nuptime 12\n")
        self.assertEqual(sample_delta(before, after), {"cpu_ns": 15, "uptime": 3})


if __name__ == "__main__":
    unittest.main()
