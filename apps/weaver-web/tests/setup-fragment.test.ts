// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  captureSetupFragment,
  claimSetupCode,
} from "../src/lib/setup-fragment.ts";

// An address bar that records what it was set to.
function address(hash: string, state: unknown = { key: "entry" }) {
  const replaced: { state: unknown; url: string }[] = [];
  return {
    location: { hash, pathname: "/", search: "?a=1" },
    history: {
      state,
      replaceState: (next: unknown, _title: string, url: string) => {
        replaced.push({ state: next, url });
      },
    },
    replaced,
  };
}
const settled = () => new Promise((resolve) => setTimeout(resolve, 0));

test("a setup code in the address is held and taken out of the address", async () => {
  const bar = address("#setup-code=K7PM-2XQR");
  captureSetupFragment(bar.location, bar.history);
  assert.deepEqual(bar.replaced, [{ state: { key: "entry" }, url: "/?a=1" }]);
  // A double render of the form in the same task reads the same code.
  assert.equal(claimSetupCode(), "K7PM-2XQR");
  assert.equal(claimSetupCode(), "K7PM-2XQR");
  await settled();
  // A form mounted later starts empty.
  assert.equal(claimSetupCode(), null);
});

test("a malformed code leaves the address but is not held", async () => {
  for (const hash of [
    "#setup-code=",
    "#setup-code=K7PM 2XQR",
    "#setup-code=<script>",
    `#setup-code=${"A".repeat(33)}`,
  ]) {
    const bar = address(hash);
    captureSetupFragment(bar.location, bar.history);
    assert.equal(bar.replaced.length, 1, hash);
    assert.equal(bar.replaced[0]!.url, "/?a=1");
    assert.equal(claimSetupCode(), null, hash);
  }
  await settled();
});

test("any other fragment is left alone", () => {
  for (const hash of ["", "#", "#settings", "#setup", "#code=K7PM-2XQR"]) {
    const bar = address(hash);
    captureSetupFragment(bar.location, bar.history);
    assert.deepEqual(bar.replaced, [], hash);
  }
  assert.equal(claimSetupCode(), null);
});
