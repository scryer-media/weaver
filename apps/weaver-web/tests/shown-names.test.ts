// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { formatJobReleaseName } from "../src/lib/job-types.ts";

test("a torrent keeps the dots of its name, and a post's are spaces", () => {
  const name = "debian-12.8.0-amd64-netinst.iso";
  const job = { name, originalTitle: name, displayTitle: "debian" };
  assert.equal(formatJobReleaseName({ ...job, protocol: "TORRENT" }), name);
  assert.equal(
    formatJobReleaseName({ ...job, protocol: "USENET" }),
    "debian-12 8 0-amd64-netinst iso",
  );
});
