# SPDX-License-Identifier: GPL-3.0-or-later
r"""Run identical WebSocket tracker lifecycle assertions offline.

From the repository root use Python 3.10+, an existing local Podman machine,
a cached Node 24 image ID, and the repository's pinned Rust toolchain.
Put its bin directory first if the host also has a system compiler.

    export PATH="$(dirname "$(rustup which cargo)"):$PATH"
    python3 e2e/webtorrent/trackers/lifecycle.py IMAGE_ID js wt aquatic owt
    python3 e2e/webtorrent/trackers/lifecycle.py IMAGE_ID js --binary TEST_BINARY
    python3 e2e/webtorrent/trackers/lifecycle.py BASE_ID wt --node-image NODE_ID
    python3 e2e/webtorrent/trackers/lifecycle.py NODE_ID --matrix --runtime wt=BASE_ID \
        --node-image NODE_ID --fixture owt=OWT_ELF --fixture aquatic=AQUATIC_ELF

The matrix includes all four trackers. Override a runtime with --runtime
and the Linux executables with --fixture. For Aquatic, --aquatic-config
accepts a local TOML file with a loopback network.address (Python 3.11+).
Stdout is a JSON report. Only a complete pass exits zero. The report
retains event and byte counts, never tracker URLs or session descriptions.

Supply the reference fixtures under --fixtures (default target/plan191-trackers).
The script never downloads, installs, builds or patches third-party trackers.
For each selected tracker provide these read-only inputs:

  js       desktop/node_modules with WebTorrent Desktop's bittorrent-tracker
           9.19.0 and its server dependencies
  wt       wt-tracker/src and wt-tracker/node_modules from fe54783 with
           the matching Linux uWebSockets.js native module
  aquatic  aquatic_ws Linux executable from a2ddc4b, io_uring required
  owt      owt-build/openwebtorrent-tracker Linux executable from 4112d72

Choose an image compatible with the fixtures' architecture, libc and libraries.
If the Node image lacks the required libc (e.g. glibc 2.38 for Linux arm64
uWebSockets.js), select a compatible base and use --node-image to mount the
cached Node image's /usr/local/bin read-only inside the test container.
Node carries each tracker connection on a separate stdio pipe. One disposable
network-disabled container runs at a time, with no published ports. The Rust
test inspects the upgrade and frames across all three connections. Use
--binary for an existing weaver-torrent lib test executable, otherwise the
pinned Cargo build and its dependencies must be available in the local cache.
"""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
TEST = "tracker::tracker_comms::ws::tests::local_reference_tracker_lifecycle"
PORT = "19391"
FIXTURES = {
    "js": "desktop/node_modules/bittorrent-tracker/server.js",
    "wt": "wt-tracker/src/socket-app.ts",
    "aquatic": "aquatic_ws",
    "owt": "owt-build/openwebtorrent-tracker",
}


class Unavailable(RuntimeError):
    """A required local input is missing or incompatible."""


def aquatic_port(path):
    import tomllib

    with path.open("rb") as config:
        network = tomllib.load(config).get("network")
    address = network.get("address") if isinstance(network, dict) else None
    match = re.fullmatch(r"127\.0\.0\.1:([1-9][0-9]{0,4})", str(address))
    if not match or int(match[1]) > 65535:
        raise ValueError("expected a loopback Aquatic network.address")
    return match[1]


def launch(name, args):
    fixtures = args.fixtures.resolve()
    path = Path(args.fixture.get(name, fixtures / FIXTURES[name])).resolve()
    if not path.is_file():
        raise Unavailable(f"missing {name} fixture")
    if name in ("js", "wt"):
        source = fixtures / ("desktop" if name == "js" else "wt-tracker")
        return source, "node", ["/suite/launch.mjs", name, PORT]
    with path.open("rb") as binary:
        if binary.read(4) != b"\x7fELF":
            raise Unavailable(f"{name} requires a Linux executable")
    if name == "aquatic":
        config = "/aquatic.toml" if args.aquatic_config else "/suite/aquatic.toml"
        return path, "/fixture", ["-c", config]
    return path, "/fixture", ["--no-ssl", "--host", "127.0.0.1", "--port", PORT, "--threads", "1"]


def cached_image(image):
    result = subprocess.run(
        ["podman", "image", "inspect", "--format", "{{.ID}}", image],
        text=True, stdout=subprocess.PIPE,
    )
    if result.returncode:
        raise Unavailable(f"cannot inspect cached image {image}")
    full = result.stdout.strip()
    if not re.fullmatch("[0-9a-f]{64}", full) or not full.startswith(image):
        raise RuntimeError("unexpected image ID")
    return full


def run(name, args, case):
    source, entrypoint, options = launch(name, args)
    image = case["image"] = cached_image(case["image"])
    port = PORT
    ready = "created tcp listener" if name == "aquatic" else "127.0.0.1:" + PORT
    command = [
        "podman", "create", "--pull=never", "--network=none", "--read-only",
        "--no-healthcheck", "--image-volume=ignore", "--workdir=/suite",
        "--cap-drop=all", "--security-opt=no-new-privileges", "--user=1000:1000",
        "-v", f"{HERE}:/suite:ro", "-v", f"{source}:/fixture:ro",
    ]
    if name == "aquatic" and args.aquatic_config:
        config = args.aquatic_config.resolve(strict=True)
        port = aquatic_port(config)
        command.extend(["-v", f"{config}:/aquatic.toml:ro"])
    node = case["node_image"] = cached_image(args.node_image) if args.node_image else image
    if node != image:
        command.extend([
            "--mount", f"type=image,source={node},destination=/runtime,subpath=/usr/local/bin",
            "--env", "PATH=/runtime:/usr/bin:/bin",
        ])
    command.extend(["--entrypoint", entrypoint, image, *options])
    created = subprocess.check_output(command, text=True).strip()
    if not re.fullmatch("[0-9a-f]{64}", created):
        raise RuntimeError("unexpected Podman container ID")
    print(f"{name} created {created}", file=sys.stderr, flush=True)
    worker = None
    try:
        worker = subprocess.Popen(
            ["podman", "start", "--attach", created], stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True,
        )
        for line in worker.stdout:
            print(line, end="", file=sys.stderr, flush=True)
            if ready in line and (name == "aquatic" or "listening" in line.lower()):
                break
        else:
            raise RuntimeError(f"{name} exited before opening its loopback socket")

        command = [str(args.binary.resolve())] if args.binary else [
            "cargo", "test", "--offline", "--locked", "-p", "weaver-torrent", "--lib", "--"
        ]
        env = dict(
            os.environ, WEAVER_TEST_WS_PORT=port, WEAVER_TEST_WS_CONTAINER=created,
            CARGO_NET_OFFLINE="true", RUSTUP_AUTO_INSTALL="0",
        )
        result = subprocess.run(
            [*command, "--ignored", "--show-output", "--exact", TEST], env=env,
            cwd=ROOT, capture_output=True, text=True,
        )
        if result.returncode:
            print(result.stdout, result.stderr, file=sys.stderr)
            raise RuntimeError(f"reference test exited {result.returncode}")
        case.update(evidence(result.stdout, result.stderr))
    finally:
        subprocess.run(["podman", "rm", "--force", created], check=True, stdout=subprocess.DEVNULL)
        if worker is not None:
            worker.wait()
            worker.stdout.close()


def evidence(stdout, stderr):
    if f"test {TEST} ... ok" not in stdout.splitlines():
        raise RuntimeError("reference test did not run")
    replies = re.findall(
        r"^tracker replies in bytes (\[\d+(?:, \d+)*\]), largest announce (\d+)$",
        stdout, re.MULTILINE,
    )
    # Streams close independently. Identify them by their event sequences,
    # never by the order of output lines from the three Podman processes.
    expected = {
        "shared": [
            ["A", "started", 8, 10], ["B", "started", 8, 10],
            ["A", "stopped", 8, 0], ["B", "completed", 42, 0], ["B", "stopped", 42, 0],
        ],
        "moved": [["A", "periodic", 8, 10]],
        "reconnected": [["A", "completed", 42, 0], ["A", "stopped", 42, 0]],
    }
    streams = {}
    for line in stderr.splitlines():
        if not line.startswith("TRACKER_FRAMES "):
            continue
        events = json.loads(line.removeprefix("TRACKER_FRAMES "))
        if not isinstance(events, list) or any(
            not isinstance(row, list) or len(row) != 5
            or any(type(value) is not int for value in row[2:])
            or not 0 < row[4] <= 16384 for row in events
        ):
            raise RuntimeError("invalid tracker capture")
        labels = [row[:4] for row in events]
        key = next((k for k, v in expected.items() if v == labels), None)
        if not key or key in streams:
            raise RuntimeError("invalid tracker event sequence")
        streams[key] = [
            dict(torrent=torrent, event=event, downloaded=downloaded, numwant=want, bytes=size)
            for torrent, event, downloaded, want, size in events
        ]
    if streams.keys() != expected.keys() or len(replies) != 3:
        raise RuntimeError("incomplete tracker observations")
    largest = [max(row["bytes"] for row in stream) for stream in streams.values()]
    if sorted(largest) != sorted(int(size) for _, size in replies):
        raise RuntimeError("announce sizes differ between the client and tracker bridge")
    return dict(streams=streams, reply_bytes=sorted(json.loads(row) for row, _ in replies))


def arguments(argv):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("image", help="cached tracker runtime image ID")
    parser.add_argument("--node-image", help="optional cached image supplying the Node binary")
    parser.add_argument("trackers", nargs="*", metavar="TRACKER")
    parser.add_argument("--matrix", action="store_true")
    parser.add_argument("--runtime", action="append", default=[], metavar="TRACKER=IMAGE_ID")
    parser.add_argument("--fixture", action="append", default=[], metavar="TRACKER=ELF")
    parser.add_argument("--aquatic-config", type=Path)
    parser.add_argument("--fixtures", type=Path, default=ROOT / "target/plan191-trackers")
    parser.add_argument("--binary", type=Path)
    args = parser.parse_args(argv)
    if bool(args.trackers) == args.matrix:
        parser.error("select tracker names or --matrix")
    if args.matrix:
        args.trackers = list(FIXTURES)
    if set(args.trackers) - FIXTURES.keys() or len(set(args.trackers)) != len(args.trackers):
        parser.error("choose distinct names from js, wt, aquatic and owt")

    def overrides(entries, allowed):
        result = {}
        for entry in entries:
            name, _, value = entry.partition("=")
            if name in result or name not in allowed or not value:
                parser.error("expected one TRACKER=value for a selected tracker")
            result[name] = value
        return result

    args.runtime = overrides(args.runtime, args.trackers)
    args.fixture = overrides(args.fixture, {"owt", "aquatic"}.intersection(args.trackers))
    for image in (args.image, args.node_image, *args.runtime.values()):
        if image is not None and not re.fullmatch("[0-9a-f]{12,64}", image):
            parser.error("provide cached image IDs")
    return args


def main(argv=None):
    args = arguments(argv)
    cases = {}
    for name in args.trackers:
        case = cases[name] = {"image": args.runtime.get(name, args.image)}
        try:
            run(name, args, case)
        except Unavailable as exc:
            case.update(status="unavailable", reason=str(exc))
        except (FileNotFoundError, ModuleNotFoundError) as exc:
            case.update(status="unavailable", reason="missing local input or tool")
            print(exc, file=sys.stderr)
        except RuntimeError as exc:
            case.update(status="failed", reason=str(exc))
        except (OSError, ValueError, subprocess.CalledProcessError) as exc:
            case.update(status="failed", reason=type(exc).__name__)
            print(exc, file=sys.stderr)
        else:
            case.update(status="passed")
    print(json.dumps({"cases": cases}, indent=2))
    return int(any(case["status"] != "passed" for case in cases.values()))


if __name__ == "__main__":
    sys.exit(main())
