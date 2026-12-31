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
  canRoute,
  NO_ROUTING,
  readsAnswered,
  routeRows,
  stepFrom,
  stepsFor,
  type FirstRunPlan,
  type Routing,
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

const SERVER = { kind: "SERVER" } as const;
const TORRENTS = { kind: "TORRENT_DEFAULT" } as const;
const RSS = { kind: "RSS" } as const;
const OUTBOUND = { kind: "OUTBOUND" } as const;
const SIGN_IN = { kind: "SIGN_IN" } as const;

const ROUTING: Routing = {
  proxies: [{ enabled: true }],
  consumers: [SERVER, RSS, OUTBOUND, SIGN_IN, TORRENTS],
};

const PLAN: FirstRunPlan = {
  usenet: true,
  torrents: true,
  rssFeeds: true,
  offersProfile: true,
  networking: "undecided",
  routing: ROUTING,
  trackers: "undecided",
};

test("the walk with everything set up now has every step, in order", () => {
  assert.deepEqual(stepsFor({ ...PLAN, networking: "now", trackers: "now" }), [
    "interests",
    "import",
    "network",
    "networkConnection",
    "networkDns",
    "networkRoutes",
    "networkOverview",
    "provider",
    "folders",
    "trackers",
    "trackerSetup",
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
    "folders",
    "trackers",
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
    "folders",
    "trackers",
    "trackerSetup",
    "torrentImport",
    "performance",
    "scripts",
    "done",
  ]);
});

test("each gate opens its own steps only", () => {
  const networking = stepsFor({ ...PLAN, networking: "now" });
  assert.deepEqual(networking.slice(2, 8), [
    "network",
    "networkConnection",
    "networkDns",
    "networkRoutes",
    "networkOverview",
    "provider",
  ]);
  assert.equal(networking.includes("trackerSetup"), false);
  const trackers = stepsFor({ ...PLAN, trackers: "now" });
  assert.deepEqual(trackers.slice(4, 8), [
    "folders",
    "trackers",
    "trackerSetup",
    "torrentImport",
  ]);
  assert.equal(trackers.includes("networkConnection"), false);
});

test("the routes are walked only when they would list something", () => {
  const both = { usenet: true, torrents: true, rssFeeds: true };
  const usenet = { usenet: true, torrents: false, rssFeeds: true };
  const torrents = { usenet: false, torrents: true, rssFeeds: true };
  assert.equal(canRoute(ROUTING, both), true);
  for (const proxies of [[], [{ enabled: false }]]) {
    assert.equal(canRoute({ ...ROUTING, proxies }, both), false);
  }
  const proxies = [{ enabled: false }, { enabled: true }];
  assert.equal(canRoute({ ...ROUTING, proxies }, both), true);

  // No usenet server is saved yet: the provider step picks its connection.
  const noServer = { ...ROUTING, consumers: [TORRENTS, SIGN_IN] };
  assert.equal(canRoute(noServer, usenet), false);
  assert.equal(canRoute(noServer, torrents), true);
  assert.equal(canRoute({ ...ROUTING, consumers: [SERVER] }, torrents), false);
  // Feeds and the daemon's own requests are routed whatever was chosen.
  for (const consumer of [RSS, OUTBOUND]) {
    assert.equal(canRoute({ ...ROUTING, consumers: [consumer] }, usenet), true);
  }
});

test("the routes list the chosen interests' consumers, in order", () => {
  const rows = (usenet: boolean, torrents: boolean, rssFeeds = true) =>
    routeRows(ROUTING, { usenet, torrents, rssFeeds });
  assert.deepEqual(rows(true, true), [SERVER, RSS, OUTBOUND, TORRENTS]);
  assert.deepEqual(rows(true, false), [SERVER, RSS, OUTBOUND]);
  assert.deepEqual(rows(false, true), [RSS, OUTBOUND, TORRENTS]);
  assert.deepEqual(rows(false, false), [RSS, OUTBOUND]);
  // A build without feeds has none to route.
  assert.deepEqual(rows(true, true, false), [SERVER, OUTBOUND, TORRENTS]);
});

test("with nothing to route the walk goes past the routes, both ways", () => {
  const cases = [
    [{ usenet: true, torrents: true }, "networkDns", "provider"],
    [{ usenet: false, torrents: true }, "networkDns", "folders"],
    [{ usenet: true, torrents: false }, "networkDns", "provider"],
  ] as const;
  for (const [interests, before, after] of cases) {
    const plan: FirstRunPlan = { ...PLAN, ...interests, networking: "now" };
    const without = stepsFor({ ...plan, routing: NO_ROUTING });
    assert.equal(without.includes("networkRoutes"), false);
    assert.equal(stepFrom(without, before, 1), after);
    assert.equal(stepFrom(without, after, -1), before);

    // The routes come before the provider, whose first connection leaves on one.
    const routed = stepsFor(plan);
    assert.equal(routed.length, without.length + 2);
    assert.equal(stepFrom(routed, before, 1), "networkRoutes");
    assert.equal(stepFrom(routed, "networkRoutes", 1), "networkOverview");
    assert.equal(stepFrom(routed, "networkOverview", -1), "networkRoutes");
    assert.equal(stepFrom(routed, after, -1), "networkOverview");
  }
});

test("a connections read that failed or is under way holds the walk", () => {
  const answered = { data: {}, error: undefined, fetching: false };
  const failed = { data: undefined, error: new Error(), fetching: false };
  assert.equal(readsAnswered([answered, answered]), true);
  assert.equal(readsAnswered([answered, failed]), false);
  assert.equal(readsAnswered([failed, answered]), false);
  // A reread that failed keeps holding it, whatever was read before.
  assert.equal(readsAnswered([{ ...failed, data: {} }]), false);
  assert.equal(readsAnswered([{ ...failed, fetching: true }]), false);
  assert.equal(readsAnswered([{ ...answered, fetching: true }]), false);
  assert.equal(
    readsAnswered([{ data: undefined, error: undefined, fetching: false }]),
    false,
  );
});

test("an enabled proxy does not open the routes past an untaken gate", () => {
  for (const networking of ["undecided", "later"] as const) {
    assert.equal(
      stepsFor({ ...PLAN, networking }).includes("networkRoutes"),
      false,
    );
  }
});

test("DNS follows the connections, exactly when they are walked", () => {
  let shown = 0;
  for (const networking of ["undecided", "now", "later"] as const)
    for (const routing of [ROUTING, NO_ROUTING])
      for (const usenet of [true, false])
        for (const torrents of [true, false]) {
          const steps = stepsFor({
            ...PLAN,
            networking,
            routing,
            usenet,
            torrents,
          });
          const connections = steps.includes("networkConnection");
          assert.equal(connections, networking === "now");
          assert.equal(steps.includes("networkDns"), connections);
          if (connections) {
            assert.equal(stepFrom(steps, "networkConnection", 1), "networkDns");
            shown += 1;
          }
        }
  assert.equal(shown, 8);
});

test("the overview is walked exactly when the routes are", () => {
  let shown = 0;
  for (const networking of ["undecided", "now", "later"] as const)
    for (const routing of [ROUTING, NO_ROUTING])
      for (const usenet of [true, false])
        for (const torrents of [true, false]) {
          const steps = stepsFor({
            ...PLAN,
            networking,
            routing,
            usenet,
            torrents,
          });
          const routes = steps.includes("networkRoutes");
          assert.equal(steps.includes("networkOverview"), routes);
          if (routes) shown += 1;
        }
  assert.equal(shown, 4);
});

test("the torrent steps come together after folders, and only with torrents on", () => {
  for (const offersProfile of [true, false]) {
    const steps = stepsFor({ ...PLAN, offersProfile, trackers: "now" });
    assert.equal(stepFrom(steps, "folders", 1), "trackers");
    assert.equal(stepFrom(steps, "trackers", 1), "trackerSetup");
    assert.equal(stepFrom(steps, "trackerSetup", 1), "torrentImport");
    assert.equal(stepFrom(steps, "folders", -1), "provider");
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
  assert.equal(stepFrom(steps, "folders", -1), "provider");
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

test("every step but the last has a documentation page", async () => {
  const { firstRunDoc } = await import("../src/next/data/first-run-docs.ts");
  const steps = stepsFor({ ...PLAN, networking: "now", trackers: "now" });
  for (const step of steps) {
    const doc = firstRunDoc(step);
    if (step === "done") {
      assert.equal(doc, null);
    } else {
      assert.match(doc ?? "", /^https:\/\/www\.scryer\.media\/weaver\/docs\//);
    }
  }
});

test("the overview's documentation is the overview page's own", async () => {
  const { firstRunDoc } = await import("../src/next/data/first-run-docs.ts");
  assert.equal(
    firstRunDoc("networkOverview"),
    "https://www.scryer.media/weaver/docs/guides/advanced-networking/#the-overview-page",
  );
});

test("the DNS step's documentation is the DNS guide", async () => {
  const { firstRunDoc } = await import("../src/next/data/first-run-docs.ts");
  assert.equal(
    firstRunDoc("networkDns"),
    "https://www.scryer.media/weaver/docs/guides/dns/",
  );
});
