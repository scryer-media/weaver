# SPDX-License-Identifier: GPL-3.0-or-later
"""Run identical WebSocket tracker lifecycle assertions offline.

From the repository root use Python 3.10+, an existing local Podman machine,
a cached Node 24 image ID, and the repository's pinned Rust toolchain.
Put its bin directory first if the host also has a system compiler.

    export PATH="$(dirname "$(rustup which cargo)"):$PATH"
    python3 e2e/webtorrent/trackers/lifecycle.py IMAGE_ID js wt aquatic owt
    python3 e2e/webtorrent/trackers/lifecycle.py IMAGE_ID js --binary TEST_BINARY
    python3 e2e/webtorrent/trackers/lifecycle.py BASE_ID wt --node-image NODE_ID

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


def launch(name, fixtures):
    path = fixtures / FIXTURES[name]
    if not path.is_file():
        raise FileNotFoundError(path)
    if name in ("js", "wt"):
        source = fixtures / ("desktop" if name == "js" else "wt-tracker")
        return source, "node", ["/suite/launch.mjs", name, PORT]
    with path.open("rb") as binary:
        if binary.read(4) != b"\x7fELF":
            raise ValueError(f"{name} requires a Linux executable")
    if name == "aquatic":
        return path, "/fixture", ["-c", "/suite/aquatic.toml"]
    return path, "/fixture", ["--no-ssl", "--host", "127.0.0.1", "--port", PORT, "--threads", "1"]


def run(name, args):
    source, entrypoint, options = launch(name, args.fixtures.resolve())
    ready = "created tcp listener" if name == "aquatic" else "127.0.0.1:" + PORT
    command = [
        "podman", "create", "--pull=never", "--network=none", "--read-only",
        "--no-healthcheck", "--image-volume=ignore", "--workdir=/suite",
        "--cap-drop=all", "--security-opt=no-new-privileges", "--user=1000:1000",
        "-v", f"{HERE}:/suite:ro", "-v", f"{source}:/fixture:ro",
    ]
    if args.node_image:
        node = subprocess.check_output(
            ["podman", "image", "inspect", "--format", "{{.ID}}", args.node_image],
            text=True,
        ).strip()
        if not re.fullmatch("[0-9a-f]{64}", node) or not node.startswith(args.node_image):
            raise RuntimeError("unexpected Node image ID")
        command.extend([
            "--mount", f"type=image,source={node},destination=/runtime,subpath=/usr/local/bin",
            "--env", "PATH=/runtime:/usr/bin:/bin",
        ])
    command.extend(["--entrypoint", entrypoint, args.image, *options])
    created = subprocess.check_output(command, text=True).strip()
    if not re.fullmatch("[0-9a-f]{64}", created):
        raise RuntimeError("unexpected Podman container ID")
    print(f"{name} created {created}", flush=True)
    worker = None
    try:
        worker = subprocess.Popen(
            ["podman", "start", "--attach", created], stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True,
        )
        for line in worker.stdout:
            print(line, end="", flush=True)
            if ready in line and (name == "aquatic" or "listening" in line.lower()):
                break
        else:
            raise RuntimeError(f"{name} exited before opening its loopback socket")

        command = [str(args.binary.resolve())] if args.binary else [
            "cargo", "test", "--offline", "--locked", "-p", "weaver-torrent", "--lib", "--"
        ]
        env = dict(
            os.environ, WEAVER_TEST_WS_PORT=PORT, WEAVER_TEST_WS_CONTAINER=created,
            CARGO_NET_OFFLINE="true", RUSTUP_AUTO_INSTALL="0",
        )
        result = subprocess.run(
            [*command, "--ignored", "--show-output", "--exact", TEST], env=env,
            cwd=ROOT, stdout=subprocess.PIPE, text=True,
        )
        print(result.stdout, end="", flush=True)
        result.check_returncode()
        if f"test {TEST} ... ok" not in result.stdout:
            raise RuntimeError("reference test did not run")
    finally:
        subprocess.run(["podman", "rm", "--force", created], check=True)
        if worker is not None:
            worker.wait()


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("image", help="cached tracker runtime image ID")
    parser.add_argument("--node-image", help="optional cached image supplying the Node binary")
    parser.add_argument("trackers", nargs="+", choices=FIXTURES)
    parser.add_argument("--fixtures", type=Path, default=ROOT / "target/plan191-trackers")
    parser.add_argument("--binary", type=Path)
    args = parser.parse_args()
    for image in (args.image, args.node_image):
        if image is not None and not re.fullmatch("[0-9a-f]{12,64}", image):
            parser.error("provide cached image IDs")
    failed = []
    for name in args.trackers:
        try:
            run(name, args)
        except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as exc:
            print(f"{name} failed: {exc}", file=sys.stderr)
            failed.append(name)
    if failed:
        sys.exit("Failed tracker fixtures: " + ", ".join(failed))


if __name__ == "__main__":
    main()
