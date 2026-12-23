// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  scriptSetupForm,
  scriptStepSaves,
  type ScriptSetup,
} from "../src/next/data/first-run-scripts.ts";
import { stepFrom, stepsFor } from "../src/next/data/first-run-steps.ts";

const SAVED: ScriptSetup = {
  scriptDirectory: "/data/scripts",
  executionEnabled: true,
  concurrency: 4,
  terminationGraceSeconds: 25,
  pythonInterpreter: "/usr/bin/python3",
  powershellInterpreter: "pwsh",
  batchInterpreter: null,
  goInterpreter: "/usr/local/go/bin/go",
};

const NOTHING = { directory: null, input: null };

test("import comes first, and scripts after performance, or after folders without it", () => {
  assert.deepEqual(stepsFor(true), [
    "import",
    "provider",
    "folders",
    "performance",
    "scripts",
    "done",
  ]);
  assert.deepEqual(stepsFor(false), [
    "import",
    "provider",
    "folders",
    "scripts",
    "done",
  ]);
});

test("the walk goes to the neighbouring step and stops at either end", () => {
  assert.equal(stepFrom(stepsFor(true), "import", 1), "provider");
  assert.equal(stepFrom(stepsFor(true), "folders", 1), "performance");
  assert.equal(stepFrom(stepsFor(true), "scripts", -1), "performance");
  assert.equal(stepFrom(stepsFor(false), "folders", 1), "scripts");
  assert.equal(stepFrom(stepsFor(false), "scripts", -1), "folders");
  assert.equal(stepFrom(stepsFor(false), "import", -1), "import");
  assert.equal(stepFrom(stepsFor(false), "done", 1), "done");
});

test("changing one interpreter sends them all, with the limits as they are", () => {
  const form = { ...scriptSetupForm(SAVED), pythonInterpreter: " /opt/py " };
  assert.deepEqual(scriptStepSaves("continue", SAVED, form), {
    directory: null,
    input: {
      executionEnabled: true,
      concurrency: 4,
      terminationGraceSeconds: 25,
      pythonInterpreter: "/opt/py",
      powershellInterpreter: "pwsh",
      batchInterpreter: null,
      goInterpreter: "/usr/local/go/bin/go",
    },
  });
});

test("clearing an interpreter is a change", () => {
  const form = { ...scriptSetupForm(SAVED), goInterpreter: "" };
  assert.equal(
    scriptStepSaves("continue", SAVED, form).input?.goInterpreter,
    null,
  );
});

test("another scripts directory is sent on its own", () => {
  const form = { ...scriptSetupForm(SAVED), scriptDirectory: "/srv/scripts" };
  assert.deepEqual(scriptStepSaves("continue", SAVED, form), {
    directory: "/srv/scripts",
    input: null,
  });
});

test("Continue saves nothing when nothing changed", () => {
  assert.deepEqual(
    scriptStepSaves("continue", SAVED, scriptSetupForm(SAVED)),
    NOTHING,
  );
});

test("Skip saves nothing, whatever was typed", () => {
  const form = {
    ...scriptSetupForm(SAVED),
    pythonInterpreter: "/opt/py",
    scriptDirectory: "/srv/scripts",
  };
  assert.deepEqual(scriptStepSaves("skip", SAVED, form), NOTHING);
});
