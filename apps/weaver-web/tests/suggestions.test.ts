// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  matchingSuggestions,
  suggestionStep,
} from "../src/next/data/suggestions.ts";

test("what is typed narrows the suggestions, in any case, by value or by note", () => {
  const all = [
    { value: "192.0.2.12", note: "eth0" },
    { value: "192.0.2.40", note: "WAN" },
    { value: "2001:DB8::1", note: "eth0" },
  ];
  const matches = (typed: string) =>
    matchingSuggestions(all, typed).map(({ value }) => value);
  assert.deepEqual(
    matches(""),
    all.map(({ value }) => value),
  );
  assert.deepEqual(matches(" 192.0 "), ["192.0.2.12", "192.0.2.40"]);
  assert.deepEqual(matches("2001:db8"), ["2001:DB8::1"]);
  assert.deepEqual(matches("wan"), ["192.0.2.40"]);
  assert.deepEqual(matches("10."), []);
  // One already typed out is not offered again; in another case it still is.
  assert.deepEqual(matches("2001:DB8::1"), []);
  assert.deepEqual(matches("2001:db8::1"), ["2001:DB8::1"]);
  const longer = [{ value: "Accept" }, { value: "Accept-Language" }];
  assert.deepEqual(matchingSuggestions(longer, "Accept"), longer);
});

test("the arrows mark a suggestion and go round, and open a shut list at an end", () => {
  const mark = (index: number) => ({ kind: "mark", index });
  assert.deepEqual(suggestionStep("ArrowDown", true, null, 3), mark(0));
  assert.deepEqual(suggestionStep("ArrowDown", true, 0, 3), mark(1));
  assert.deepEqual(suggestionStep("ArrowDown", true, 2, 3), mark(0));
  assert.deepEqual(suggestionStep("ArrowUp", true, null, 3), mark(2));
  assert.deepEqual(suggestionStep("ArrowUp", true, 2, 3), mark(1));
  assert.deepEqual(suggestionStep("ArrowUp", true, 0, 3), mark(2));
  assert.deepEqual(suggestionStep("ArrowDown", false, null, 3), mark(0));
  assert.deepEqual(suggestionStep("ArrowUp", false, null, 3), mark(2));
});

test("Enter picks only what is marked, and every other key is the field's", () => {
  assert.deepEqual(suggestionStep("Enter", true, 1, 3), {
    kind: "pick",
    index: 1,
  });
  assert.equal(suggestionStep("Enter", true, null, 3), null);
  assert.equal(suggestionStep("Enter", false, 1, 3), null);
  for (const key of ["Tab", "Escape", "Home", "a"])
    assert.equal(suggestionStep(key, true, 1, 3), null, key);
  for (const key of ["ArrowDown", "ArrowUp", "Enter"])
    assert.equal(suggestionStep(key, true, null, 0), null, key);
});
