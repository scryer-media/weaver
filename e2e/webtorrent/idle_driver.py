#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""On macOS, pass the weaver-torrent lib test executable as the only argument.

Measure the entire two-session test process, including its runtimes, across
real ICE consent exchanges, alongside a control with no SDP exchange and
two peers connected over TCP loopback. RTC uses simulated sockets.
"""
import ctypes
import os
from pathlib import Path
import subprocess
import sys


class Usage(ctypes.Structure):
    # rusage_info_v0 from the macOS sys/resource.h SDK header.
    _fields_ = [
        ("uuid", ctypes.c_ubyte * 16),
        ("user", ctypes.c_uint64),
        ("system", ctypes.c_uint64),
        ("package_idle", ctypes.c_uint64),
        ("interrupt", ctypes.c_uint64),
        ("remaining", ctypes.c_uint64 * 6),
    ]


def main(binary):
    if sys.platform != "darwin":
        raise RuntimeError("requires macOS process wakeup accounting")
    read = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True).proc_pid_rusage
    read.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.POINTER(Usage))
    read.restype = ctypes.c_int
    command = [binary, "--ignored", "--exact", "rtc::interop::idle_driver_unparks",
               "--test-threads=1", "--nocapture"]

    def launch(role):
        return subprocess.Popen(command, env=dict(os.environ, RTC_IDLE_SAMPLE=role),
                                stdin=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    def sample(child):
        usage = Usage()
        if read(child.pid, 0, ctypes.byref(usage)) != 0:
            raise OSError(ctypes.get_errno(), "proc_pid_rusage failed")
        return usage

    def boundary(child, marker):
        for line in child.stderr:
            if line.strip() == marker:
                return
            if line.startswith("RTC_IDLE_"):
                break
            print(line, end="", file=sys.stderr)
        raise RuntimeError(f"missing boundary {marker}")

    def resume(child, marker):
        child.stdin.write(marker + "\n")
        child.stdin.flush()

    with launch("control") as control, launch("tcp") as tcp, launch("connected") as connected:
        boundary(control, "RTC_IDLE_CONTROL")
        boundary(tcp, "RTC_IDLE_TCP")
        samples = []
        for marker in ("RTC_IDLE_START", "RTC_IDLE_END"):
            boundary(connected, marker)
            samples.append((sample(control), sample(tcp), sample(connected)))
            resume(connected, marker)
            if marker == "RTC_IDLE_START":
                resume(tcp, "RTC_IDLE_TCP")
                boundary(tcp, "RTC_IDLE_TCP_END")
        resume(control, "RTC_IDLE_CONTROL")
        resume(tcp, "RTC_IDLE_TCP_END")
        for child in (control, tcp, connected):
            _, log = child.communicate()
            print(log, end="", file=sys.stderr)
            if child.returncode:
                raise RuntimeError("idle driver measurement did not finish")
    for label, (first, last) in zip(("control", "tcp", "rtc"), zip(*samples)):
        print(f"{label} interrupt wakeups {last.interrupt - first.interrupt}, "
              f"package idle wakeups {last.package_idle - first.package_idle}")


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve(strict=True))
