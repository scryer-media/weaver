// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { nextEn } from "../src/next/i18n/en.ts";
import {
  runtimeDroppedLine,
  runtimeErrorText,
  runtimeMoving,
  runtimeOffered,
  runtimeProgress,
  runtimeUpgrades,
  versionLabel,
  type ScriptRuntime,
  type ScriptRuntimeErrorCode,
} from "../src/next/data/script-runtimes.ts";

const schema = readFileSync(
  new URL("../../../api/graphql/schema.graphql", import.meta.url),
  "utf8",
);

/** The values the served schema gives an enum. */
function served(name: string): string[] {
  const body = schema.split(`\nenum ${name} {\n`)[1]?.split("\n}")[0];
  assert.ok(body, name);
  return [...body.matchAll(/^\t([A-Z_]+)$/gm)].map((match) => match[1]!);
}

const runtime = (given: Partial<ScriptRuntime>): ScriptRuntime => ({
  runtime: "GO",
  state: "INSTALLED",
  version: "1.26.10",
  lineState: "LISTED",
  received: null,
  total: null,
  error: null,
  autoUpdate: false,
  availableSafe: "1.26.12",
  availableUnsafe: "1.27.5",
  offered: [],
  checking: false,
  checkError: null,
  ...given,
});

test("a later line always has its button, and a later patch only when the daemon does not take it", () => {
  assert.deepEqual(runtimeUpgrades(runtime({})), ["1.26.12", "1.27.5"]);
  assert.deepEqual(runtimeUpgrades(runtime({ autoUpdate: true })), ["1.27.5"]);
  assert.deepEqual(runtimeUpgrades(runtime({ state: "INSTALLING" })), []);
  assert.deepEqual(
    runtimeUpgrades(runtime({ state: "NOT_INSTALLED", version: null })),
    [],
  );
});

test("a toolchain is followed only while something is under way", () => {
  assert.equal(runtimeMoving(runtime({})), false);
  assert.equal(runtimeMoving(runtime({ checking: true })), true);
  assert.equal(runtimeMoving(runtime({ state: "INSTALLING" })), true);
  assert.equal(runtimeOffered(runtime({ state: "UNSUPPORTED" })), false);
  assert.equal(runtimeOffered(runtime({ state: "UNAVAILABLE" })), false);
  assert.equal(runtimeOffered(runtime({ state: "FAILED" })), true);
});

test("a version reads without its build, unless only the build differs", () => {
  assert.equal(versionLabel("3.13.18+20261215"), "3.13.18");
  assert.equal(versionLabel("1.27.5", "1.26.10"), "1.27.5");
  assert.equal(
    versionLabel("3.13.18+20261215", "3.13.18+20261201"),
    "3.13.18+20261215",
  );
});

test("an installed line its publisher dropped is named", () => {
  assert.equal(runtimeDroppedLine(runtime({})), null);
  assert.equal(
    runtimeDroppedLine(runtime({ lineState: "NO_LONGER_LISTED" })),
    "1.26",
  );
});

test("progress is known once the size is", () => {
  assert.equal(
    runtimeProgress(runtime({ state: "INSTALLING", received: 5 })),
    null,
  );
  assert.equal(
    runtimeProgress(runtime({ state: "INSTALLING", received: 5, total: 20 })),
    0.25,
  );
});

test("every cause the daemon gives has a sentence", () => {
  const codes = served("ScriptRuntimeErrorCode");
  assert.ok(codes.length > 0);
  for (const code of codes) {
    const text = runtimeErrorText(
      (key) => (nextEn as Record<string, string>)[key] ?? "",
      {
        code: code as ScriptRuntimeErrorCode,
        message: "",
      },
    );
    assert.ok(text, code);
  }
});
