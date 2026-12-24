// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  scriptSetupForm,
  scriptStepSaves,
  type ScriptSetup,
} from "../src/next/data/first-run-scripts.ts";
import {
  stepFrom,
  stepsFor,
  type FirstRunPlan,
} from "../src/next/data/first-run-steps.ts";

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

const PLAN: FirstRunPlan = {
  usenet: true,
  torrents: true,
  offersProfile: true,
  networking: "undecided",
  trackers: "undecided",
};

test("the walk with everything set up now has every step, in order", () => {
  assert.deepEqual(stepsFor({ ...PLAN, networking: "now", trackers: "now" }), [
    "interests",
    "import",
    "network",
    "networkConnection",
    "networkRoutes",
    "provider",
    "trackers",
    "trackerSetup",
    "folders",
    "torrentImport",
    "performance",
    "scripts",
    "done",
  ]);
});

test("a gate not taken, or not answered yet, keeps its steps out", () => {
  const gates = [
    "interests",
    "import",
    "network",
    "provider",
    "trackers",
    "folders",
    "torrentImport",
    "performance",
    "scripts",
    "done",
  ];
  assert.deepEqual(stepsFor(PLAN), gates);
  assert.deepEqual(
    stepsFor({ ...PLAN, networking: "later", trackers: "later" }),
    gates,
  );
});

test("usenet alone has no tracker or torrent import step, whatever the gate held", () => {
  for (const trackers of ["undecided", "now", "later"] as const) {
    assert.deepEqual(stepsFor({ ...PLAN, torrents: false, trackers }), [
      "interests",
      "import",
      "network",
      "provider",
      "folders",
      "performance",
      "scripts",
      "done",
    ]);
  }
});

test("torrents alone have no provider step", () => {
  assert.deepEqual(stepsFor({ ...PLAN, usenet: false, trackers: "now" }), [
    "interests",
    "import",
    "network",
    "trackers",
    "trackerSetup",
    "folders",
    "torrentImport",
    "performance",
    "scripts",
    "done",
  ]);
});

test("each gate opens its own steps only", () => {
  const networking = stepsFor({ ...PLAN, networking: "now" });
  assert.deepEqual(networking.slice(2, 6), [
    "network",
    "networkConnection",
    "networkRoutes",
    "provider",
  ]);
  assert.equal(networking.includes("trackerSetup"), false);
  const trackers = stepsFor({ ...PLAN, trackers: "now" });
  assert.deepEqual(trackers.slice(4, 7), [
    "trackers",
    "trackerSetup",
    "folders",
  ]);
  assert.equal(trackers.includes("networkConnection"), false);
});

test("torrents are imported right after folders, and only with torrents on", () => {
  for (const offersProfile of [true, false]) {
    const steps = stepsFor({ ...PLAN, offersProfile });
    assert.equal(stepFrom(steps, "folders", 1), "torrentImport");
    assert.equal(
      stepsFor({ ...PLAN, offersProfile, torrents: false }).includes(
        "torrentImport",
      ),
      false,
    );
  }
});

test("scripts follow performance, or the step before it without one", () => {
  const without = { ...PLAN, offersProfile: false };
  assert.equal(stepFrom(stepsFor(PLAN), "scripts", -1), "performance");
  assert.equal(stepFrom(stepsFor(without), "scripts", -1), "torrentImport");
  assert.equal(
    stepFrom(stepsFor({ ...without, torrents: false }), "scripts", -1),
    "folders",
  );
});

test("the walk goes to the neighbouring step and stops at either end", () => {
  const steps = stepsFor(PLAN);
  assert.equal(stepFrom(steps, "interests", 1), "import");
  assert.equal(stepFrom(steps, "provider", -1), "network");
  assert.equal(stepFrom(steps, "folders", -1), "trackers");
  assert.equal(stepFrom(steps, "interests", -1), "interests");
  assert.equal(stepFrom(steps, "done", 1), "done");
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
