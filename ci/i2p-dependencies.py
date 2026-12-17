# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

"""Check the complete production graph, excluding the private lab's dev edges."""
import subprocess

for root in ("weaver-i2p-proto", "weaver-i2p-router"):
    output = subprocess.check_output([
        "cargo", "tree", "--frozen", "--all-features", "--target", "all",
        "--edges", "normal,build", "--prefix", "none", "--format", "{p}", "-p", root,
    ], text=True)
    packages = {line.split()[0] for line in output.splitlines() if line}
    forbidden = {name for name in packages if name.startswith("weaver-")}
    forbidden -= {root, "weaver-i2p-proto"}
    forbidden |= packages & {"reqwest", "hyper", "sqlx", "rusqlite", "tokio-postgres"}
    if root == "weaver-i2p-proto":
        forbidden |= packages & {"tokio", "async-std", "smol", "mio"}
    if root not in packages or forbidden:
        raise SystemExit(f"Invalid dependencies for {root}: {sorted(forbidden)}")
    print(f"{root}: checked {len(packages)} production and build dependencies")
