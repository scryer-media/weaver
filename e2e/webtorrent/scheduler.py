# SPDX-License-Identifier: GPL-3.0-or-later
"""Trace scheduler wakeups in the idle case of linux_pair.py.

Run python3 scheduler.py TEST_BINARY inside a disposable loopback-only Linux
guest with tracefs mounted. Requires access to a private tracefs instance.
The sched_wakeup filter selects each client's woken threads. Exiting workers
remain in the count. A new thread would escape the initial filter, so reject
traces with any client forks, missed events or unknown targets.
"""
import asyncio
from contextlib import contextmanager
import os
from pathlib import Path
import re
import sys
from unittest.mock import patch

import linux_pair


def pid_filter(groups, field="pid"):
    if not all(groups):
        raise ValueError("missing client threads")
    pids = sorted(int(k) for group in groups for k in group)
    return " || ".join(f"{field} == {pid}" for pid in pids)


def wakeups(trace, groups):
    header = re.search(r"entries-in-buffer/entries-written:\s*(\d+)/(\d+)", trace)
    if not header or header[1] != header[2]:
        raise RuntimeError("missing or overwritten scheduler events")
    if "sched_process_fork:" in trace:
        raise RuntimeError("new thread during scheduler trace")
    owners = {int(pid): index for index, group in enumerate(groups) for pid in group}
    counts = [0] * len(groups)
    for pid in re.findall(r"sched_wakeup: .*?\bpid=(\d+)\b", trace):
        if int(pid) not in owners:
            raise RuntimeError("unexpected wakeup target")
        counts[owners[int(pid)]] += 1
    if sum(counts) != int(header[1]):
        raise RuntimeError("unparsed scheduler events")
    return counts


@contextmanager
def private_trace():
    directory = Path("/sys/kernel/tracing/instances") / f"webrtc-{os.getpid()}"
    directory.mkdir()
    try:
        yield directory
    finally:
        directory.rmdir()


class TracedPair(linux_pair.Pair):
    trace_error = None

    def sample(self):
        sample = super().sample()
        groups = [threads for _, threads in sample[1:]]
        tracing = self.directory / "tracing_on"
        try:
            tracing.write_text("0")
            if self.started is None:
                self.groups = groups
                for name, field in (("sched_wakeup", "pid"), ("sched_process_fork", "parent_pid")):
                    event = self.directory / "events/sched" / name
                    (event / "filter").write_text(pid_filter(groups, field))
                    (event / "enable").write_text("1")
                tracing.write_text("1")
            elif any(new.keys() - old.keys() for new, old in zip(groups, self.groups)):
                raise RuntimeError("new thread outside the scheduler filter")
        except (OSError, RuntimeError, ValueError) as error:
            # The UDP callback must release the held transfer even on failure.
            self.trace_error = error
        return sample

    def finish(self, port):
        super().finish(port)
        if self.trace_error is not None:
            raise self.trace_error
        counts = wakeups((self.directory / "trace").read_text(), self.groups)
        for label, count in zip(("weaver", "qbit"), counts):
            self.result[label]["scheduler_wakeups"] = count


if __name__ == "__main__":
    with private_trace() as TracedPair.directory, patch.object(linux_pair, "Pair", TracedPair):
        asyncio.run(linux_pair.run(sys.argv[1], "idle"))
