# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import unittest

from samples import check_idle, linux_sample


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

    def test_scheduler_totals_across_threads_take_priority_over_proxy(self):
        ids, totals = linux_sample(b"thread 1\nwakeups 17\nvoluntary_csw 100\n"
                                   b"thread 2\nwakeups 13\nvoluntary_csw 42\n")
        self.assertEqual(ids, {"1", "2"})
        self.assertEqual(check_idle(totals, 30), ("wakeups",))
        with self.assertRaises(ValueError):
            check_idle(totals, 29)


if __name__ == "__main__":
    unittest.main()
