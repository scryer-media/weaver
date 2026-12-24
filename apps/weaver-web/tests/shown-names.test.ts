// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { formatJobReleaseName } from "../src/lib/job-types.ts";
import { pathBelow } from "../src/lib/path-below.ts";

test("a torrent keeps the dots of its name, and a post's are spaces", () => {
  const name = "debian-12.8.0-amd64-netinst.iso";
  const job = { name, originalTitle: name, displayTitle: "debian" };
  assert.equal(formatJobReleaseName({ ...job, protocol: "TORRENT" }), name);
  assert.equal(
    formatJobReleaseName({ ...job, protocol: "USENET" }),
    "debian-12 8 0-amd64-netinst iso",
  );
});

test("a file is told by its path below the job's folder, else by its name", () => {
  const file = (path: string) => ({ path, name: "b.txt" });
  assert.equal(pathBelow("/done/job", file("/done/job/a/b.txt")), "a/b.txt");
  assert.equal(pathBelow("/done/job/", file("/done/job/b.txt")), "b.txt");
  assert.equal(pathBelow("C:\\job", file("C:\\job\\a\\b.txt")), "a\\b.txt");
  assert.equal(pathBelow("/", file("/a/b.txt")), "a/b.txt");
  assert.equal(pathBelow("/done/job", file("/done/job 2/a/b.txt")), "b.txt");
  assert.equal(pathBelow("/done/job", file("/done/job")), "b.txt");
  assert.equal(pathBelow(null, file("/done/job/a/b.txt")), "b.txt");
});
