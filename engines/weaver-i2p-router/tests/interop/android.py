# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Measure the configured 64 MiB dual-stack fixture without live router traffic.

Set ANDROID_NDK_HOME to the installed NDK. The Rust Android target and Cargo
dependencies must be cached. Run with --build-only for offline compilation.
For an operator-owned, already isolated ARM64 emulator, start local ADB first
and use --run-offline emulator-5554 with the exact emulator serial. All guest
network interfaces except loopback must be down. No emulator or radio
settings are changed. The temporary executables are removed after the run.

The first child exercises Configured::serve through clean stop and route
revocation during bootstrap. Two more use Configured::activate, dual-stack
transport, a full names table, signed reseed, save and shutdown. The last
includes 65,536 pressure rounds and relay admission. The router uses simulated
ports and storage. Server startup and physical sockets are outside this test.
RSS covers each entire test process. Charged bytes cover router pools only.
"""

import argparse
import hashlib
import json
import mmap
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
TARGET = ROOT / "target" / "android-cargo"
TRIPLE = "aarch64-linux-android"
CASES = (
    ("serve", "driver::runtime::tests::revocation_and_clean_stop_cancel_bootstrap_and_fence_address_handles"),
    ("cold", "pressure::cold_start_and_reseed_with_maximum_indices_and_pending_addresses"),
    ("pressure", "pressure::sustained_pressure_profile"),
)


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def output(*args, env=None):
    return subprocess.check_output(args, cwd=ROOT, env=env, text=True)


def verify_android(cc, binary):
    info = output(cc.parent / "llvm-readelf", "-h", "-l", "-d", "-W", binary)
    segments = [row.split() for row in info.splitlines() if row.lstrip().startswith("LOAD ")]
    require(re.search(r"Class:\s+ELF64", info) and re.search(r"Machine:\s+AArch64", info)
            and "/system/bin/linker64" in info and segments
            and all(int(row[-1], 16) >= 16384 and int(row[1], 16) % 16384 == int(row[2], 16) % 16384
                    for row in segments),
            "Expected an ARM64 Android executable with 16 KiB page support")
    # Resolve strong imports against the minimum API's public stubs. A weak
    # import may be absent on that API. Keep versioned imports distinct.
    nm = cc.parent / "llvm-nm"
    imports = {row.split()[-1] for row in output(nm, "-D", "--undefined-only", binary).splitlines()
               if row.split()[:1] == ["U"]}
    stubs = cc.parents[1] / "sysroot" / "usr" / "lib" / TRIPLE / "29"
    exported = set()
    for name in re.findall(r"\(NEEDED\).*?\[([^\]]+)\]", info):
        require(re.fullmatch(r"lib\w+\.so", name) and (stubs / name).is_file(),
                f"Missing Android API 29 library {name}")
        for row in output(nm, "-D", "--defined-only", stubs / name).splitlines():
            symbol = row.split()[-1]
            exported.add(symbol.replace("@@", "@"))
            if "@@" in symbol:
                exported.add(symbol.split("@@")[0])
    require(imports and imports <= exported, f"Unresolved API 29 imports {sorted(imports - exported)}")
    with binary.open("rb") as stream, mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as data:
        for _, test in CASES:
            require(data.find(test.encode("ascii")) >= 0, f"Missing test name {test}")
        digest = hashlib.sha256(data).hexdigest()
    print(f"{binary.name} verified_api29_imports={len(imports)} sha256={digest}")


def build(measure):
    require(os.environ.get("ANDROID_NDK_HOME"), "Set ANDROID_NDK_HOME to an installed NDK")
    ndk = Path(os.environ["ANDROID_NDK_HOME"]).resolve(strict=True)
    candidates = list(ndk.glob("toolchains/llvm/prebuilt/*/bin/aarch64-linux-android29-clang"))
    require(len(candidates) == 1, "Expected one installed API 29 ARM64 compiler")
    cc = candidates[0]
    env = dict(os.environ, RUSTUP_AUTO_INSTALL="0", CARGO_NET_OFFLINE="true",
               CARGO_TARGET_DIR=str(TARGET), CC_aarch64_linux_android=str(cc),
               CXX_aarch64_linux_android=str(cc) + "++",
               AR_aarch64_linux_android=str(cc.parent / "llvm-ar"),
               CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER=str(cc),
               CARGO_TARGET_AARCH64_LINUX_ANDROID_RUSTFLAGS=(
                   f"--remap-path-prefix={Path.home()}=/build -Clink-arg=-Wl,-z,max-page-size=16384"))
    output(cc, "-std=gnu11", "-Wall", "-Wextra", "-Werror", "-O2",
           "-Wl,-z,max-page-size=16384", HERE / "android_measure.c", "-o", measure)
    stream = output("cargo", "test", "--frozen", "--no-run", "--lib", "-j", "3",
                    "-p", "weaver-i2p-router", "--target", TRIPLE,
                    "--message-format=json-render-diagnostics", env=env)
    executables = [row["executable"] for line in stream.splitlines()
                   if (row := json.loads(line)).get("reason") == "compiler-artifact"
                   and row["target"]["name"] == "weaver_i2p_router" and row.get("executable")]
    require(len(executables) == 1, "Missing unique Android router test binary")
    profile = Path(executables[0]).resolve(strict=True)
    require(profile.is_relative_to(TARGET / TRIPLE), "Unexpected Cargo artifact path")
    for binary in (profile, measure):
        verify_android(cc, binary)
    return profile


def check_serial(serial):
    require(re.fullmatch(r"emulator-[0-9]{4,5}", serial), "Expected a local emulator serial")
    port = int(serial.split("-")[1])
    require(5554 <= port <= 5682 and port % 2 == 0, "Expected an even emulator console port")


def check_links(table):
    # Fail closed on unknown formats and avoid relying on a single route table.
    rows = [line for line in table.splitlines() if line and not line[0].isspace()]
    loopback = False
    for row in rows:
        match = re.match(r"^\d+: ([^:]+):\s*<([^>]*)>", row)
        require(match, "Cannot verify guest interfaces")
        name, flags = match.groups()
        flags = set(flags.split(","))
        if name == "lo":
            loopback = {"LOOPBACK", "UP"} <= flags
        else:
            require("UP" not in flags, "Offline run refused while a guest interface is up")
    require(loopback, "Guest loopback unavailable")


def parse(text):
    sections = re.split(r"^begin=(\w+)\n", text, flags=re.M)
    require(sections[1::2] == [name for name, _ in CASES], "Missing or reordered measurements")
    for (name, case), body in zip(CASES, sections[2::2]):
        require(body.count(f"test {case} ...") == 1
                and body.count("test result: ok. 1 passed; 0 failed;") == 1,
                f"Expected one successful {name} test")
        match = re.search(rf"^end={name} max_rss_bytes=(\d+) user_us=(\d+) system_us=(\d+) "
                          r"elapsed_ns=(\d+) page_bytes=(\d+)\s*\Z", body, re.M)
        require(match and body.count("end=") == 1 and all(int(match[i]) > 0 for i in (1, 4, 5)),
                f"Invalid {name} resource counters")
        if name != "serve":
            require(body.count("cold_start=Snapshot") == 1, f"Missing {name} startup snapshot")
    stats = re.search(r"queued=(\d+) frames=3538944 evictions=(\d+) peak_sample_bytes=(\d+)",
                      sections[-1])
    require(stats and int(stats[1]) > 0 and int(stats[2]) > 0 and 0 < int(stats[3]) <= 64 << 20,
            "Missing full pressure workload or invalid charged memory")
    return text


def run(serial, profile, measure):
    check_serial(serial)
    # Refuse a missing server before running any command that might start ADB.
    with socket.create_connection(("127.0.0.1", 5037)):
        pass
    adb = ["adb", "-H", "127.0.0.1", "-P", "5037"]
    env = os.environ.copy()
    for key in ("ADB_SERVER_SOCKET", "ANDROID_ADB_SERVER_PORT", "ANDROID_SERIAL"):
        env.pop(key, None)
    rows = [line.split() for line in output(*adb, "devices", "-l", env=env).splitlines()
            if line.split()[:2] == [serial, "device"]]
    require(len(rows) == 1 and not any(v.startswith("usb:") for v in rows[0]),
            "Expected one matching local emulator transport")
    ids = [v.split(":")[1] for v in rows[0] if re.fullmatch(r"transport_id:\d+", v)]
    require(len(ids) == 1, "No unique ADB transport ID")
    adb.extend(["-t", ids[0]])

    def shell(command):
        return output(*adb, "shell", "-T", command, env=env)

    def isolated():
        require(shell("getprop ro.kernel.qemu").strip() == "1", "Expected an emulator")
        require(shell("getprop ro.product.cpu.abi").strip() == "arm64-v8a", "Expected ARM64")
        sdk = shell("getprop ro.build.version.sdk").strip()
        require(sdk.isdigit() and int(sdk) >= 29, "Expected API 29 or newer")
        check_links(shell("ip link show"))
        return sdk

    sdk = isolated()
    directory = "/data/local/tmp/router-" + secrets.token_hex(16)
    shell(f"umask 077 && mkdir {directory}")
    try:
        for path, name in ((profile, "profile"), (measure, "measure")):
            output(*adb, "push", path, directory + "/" + name, env=env)
        require(isolated() == sdk, "Emulator changed during preparation")
        data = shell(f"cd {directory} && chmod 700 profile measure && ./measure 2>&1")
        require(isolated() == sdk, "Emulator changed during measurement")
        print(f"android_api={sdk} abi=arm64-v8a budget_mib=64 profile=debug")
        print(parse(data), end="")
    finally:
        shell(f"rm -f {directory}/profile {directory}/measure && rmdir {directory}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--build-only", action="store_true", help="Compile and inspect both binaries without ADB")
    mode.add_argument("--run-offline", metavar="SERIAL", help="Measure on this isolated local emulator")
    args = parser.parse_args()
    if args.run_offline is not None:
        check_serial(args.run_offline)
    with tempfile.TemporaryDirectory() as temp:
        measure = Path(temp) / "measure"
        profile = build(measure)
        if args.run_offline is None:
            print("Verified ARM64 Android test and resource monitor with 16 KiB page support")
        else:
            run(args.run_offline, profile, measure)


if __name__ == "__main__":
    main()
