// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { I2P_DEFAULT_TUNNELS, I2P_SAM_PORT } from "../src/lib/proxies.ts";
import { nextEn } from "../src/next/i18n/en.ts";
import { englishTranslate } from "./english-translate.ts";
import {
  compatibleDns,
  i2pBlockedKey,
  i2pStateKey,
  draftAfterSave,
  editI2pSources,
  i2pChangeFailure,
  i2pChangeOutcome,
  i2pConflictKey,
  i2pFetchFailure,
  i2pFetchKey,
  i2pIssueKey,
  i2pRouteKey,
  i2pModeChoices,
  i2pProxyInput,
  tunnelRanges,
  listConfirmation,
  readI2pList,
  reviewedList,
  settingsPatch,
  type I2pSettings,
  type ReviewedList,
} from "../src/lib/i2p.ts";

test("the picker offers local routing only with confirmed server support", () => {
  const external = { value: "EXTERNAL", disabled: false };
  for (const supported of [undefined, false]) {
    assert.deepEqual(i2pModeChoices("EXTERNAL", supported), [external]);
    assert.deepEqual(i2pModeChoices("BUILT_IN", supported), [
      external,
      { value: "BUILT_IN", disabled: true },
    ]);
  }
  assert.deepEqual(i2pModeChoices("EXTERNAL", true), [
    external,
    { value: "BUILT_IN", disabled: false },
  ]);
});

test("switching to built-in drops the SAM endpoint and GraphQL metadata", () => {
  const received = { ...I2P_DEFAULT_TUNNELS, __typename: "I2pTunnels" };
  const builtIn = i2pProxyInput(
    "BUILT_IN",
    "sam.invalid",
    I2P_SAM_PORT,
    received,
  );
  assert.deepEqual(builtIn, {
    host: "",
    port: 0,
    i2pMode: "BUILT_IN",
    i2p: I2P_DEFAULT_TUNNELS,
  });
  assert.deepEqual(
    i2pProxyInput("EXTERNAL", " sam.invalid ", I2P_SAM_PORT, builtIn.i2p),
    {
      host: "sam.invalid",
      port: 7656,
      i2pMode: "EXTERNAL",
      i2p: I2P_DEFAULT_TUNNELS,
    },
  );
});

test("built-in hop counts and variance fit each direction, external keeps SAM bounds", () => {
  const paths = { ...I2P_DEFAULT_TUNNELS, inboundLength: 7, outboundLength: 7 };
  const local = tunnelRanges("BUILT_IN", paths);
  assert.equal(local.inboundLength.min, 1);
  assert.equal(local.outboundLength.min, 1);
  assert.deepEqual(local.inboundLengthVariance, { min: 0, max: 0 });
  assert.deepEqual(local.outboundLengthVariance, { min: -1, max: 1 });
  const remote = tunnelRanges("EXTERNAL", paths);
  assert.equal(remote.inboundLength.min, 0);
  assert.deepEqual(remote.outboundLengthVariance, { min: -7, max: 7 });
});

test("router DNS must match every enabled built-in proxy", () => {
  const proxy = {
    enabled: true,
    i2pMode: "BUILT_IN" as const,
    dnsProfileId: 9,
  };
  const other = { ...proxy, dnsProfileId: 8 };
  assert.equal(compatibleDns([proxy], null), true);
  assert.equal(compatibleDns([proxy], 0), false);
  assert.equal(compatibleDns([proxy, other], 9), false);
  assert.equal(compatibleDns([proxy, { ...other, enabled: false }], 9), true);
  assert.equal(
    compatibleDns([proxy, { ...other, i2pMode: "EXTERNAL" }], 9),
    true,
  );
});

const saved: I2pSettings = {
  autoMemory: false,
  autoTcp: true,
  autoUdp: true,
  autoAddresses: true,
  profile: {
    memoryMib: 64,
    tcpMaxLinks: 64,
    udpMaxLinks: 128,
    maxAddresses: 8,
    workers: 2,
  },
  maxMemoryMib: 4096,
  inheritInbound: true,
  inheritOutbound: true,
  inboundKib: null,
  outboundKib: null,
  memoryMib: 128,
  tcpMaxLinks: 64,
  udpMaxLinks: 128,
  maxAddresses: 8,
  socketCeiling: 196,
  ipv4: true,
  ipv6: false,
  listenPort: 7654,
  publicEndpoint: "192.0.2.1:7654",
  reachability: "AUTO",
  relay: null,
  dnsProfileId: 7,
};

test("saving lower memory adopts the server profile before pinning a limit", () => {
  const submitted = { ...saved, memoryMib: 64 };
  const limits = { tcpMaxLinks: 32, udpMaxLinks: 64, maxAddresses: 4 };
  const canonical = {
    ...submitted,
    ...limits,
    socketCeiling: 100,
    profile: { ...submitted.profile, ...limits, workers: 1 },
  };
  const draft = draftAfterSave(submitted, submitted, canonical);
  assert.deepEqual(draft, canonical);
  assert.deepEqual(settingsPatch(canonical, draft, false), {});
  assert.deepEqual(
    settingsPatch(canonical, { ...draft, autoTcp: false }, false),
    {
      tcpMaxLinks: 32,
    },
  );
});

test("a late settings read preserves only newer edits and explicit pins", () => {
  const submitted = { ...saved, memoryMib: 64, autoTcp: false };
  const canonical = {
    ...submitted,
    udpMaxLinks: 64,
    socketCeiling: 132,
    profile: { ...saved.profile, tcpMaxLinks: 32, udpMaxLinks: 64, workers: 1 },
  };
  const current = { ...submitted, autoTcp: true, autoUdp: false, ipv6: true };
  const draft = draftAfterSave(submitted, current, canonical);
  assert.deepEqual(draft.profile, canonical.profile);
  assert.equal(draft.socketCeiling, 132);
  assert.equal(draft.tcpMaxLinks, 32);
  assert.deepEqual(settingsPatch(canonical, draft, false), {
    ipv6: true,
    tcpMaxLinks: null,
    udpMaxLinks: 128,
  });
});

test("pinning an equal value and resuming one limit preserve unrelated resources", () => {
  assert.deepEqual(settingsPatch(saved, { ...saved, autoTcp: false }, false), {
    tcpMaxLinks: 64,
  });
  assert.deepEqual(
    settingsPatch(saved, { ...saved, autoMemory: true, memoryMib: 64 }, false),
    { memoryMib: null },
  );
  assert.deepEqual(
    settingsPatch(
      saved,
      { ...saved, udpMaxLinks: 256, profile: { ...saved.profile, workers: 4 } },
      false,
    ),
    {},
  );
});

test("ordinary settings changes preserve the endpoint binding and excluded fields", () => {
  assert.deepEqual(settingsPatch(saved, saved, false), {});
  assert.deepEqual(
    settingsPatch(
      saved,
      {
        ...saved,
        memoryMib: 256,
        socketCeiling: 0,
        publicEndpoint: " 192.0.2.1:7654 ",
      },
      false,
    ),
    { memoryMib: 256 },
  );
  assert.deepEqual(settingsPatch(saved, saved, true), {
    publicEndpoint: saved.publicEndpoint,
  });
  assert.deepEqual(
    settingsPatch(
      saved,
      {
        ...saved,
        publicEndpoint: "",
        listenPort: null,
      },
      false,
    ),
    { publicEndpoint: null, listenPort: null },
  );
});

test("relay can be turned off and GraphQL metadata never enters an input object", () => {
  const options = {
    family: "IPV4" as const,
    sharePercent: 80,
    maxTunnels: 1000,
    stopAfterMs: 0,
  };
  const enabled = { ...saved, relay: { ...options, __typename: "I2pRelay" } };
  assert.deepEqual(
    settingsPatch(enabled, { ...saved, relay: { ...options } }, false),
    {},
  );
  for (const change of [
    { family: "IPV6" as const },
    { sharePercent: 70 },
    { maxTunnels: 500 },
    { stopAfterMs: 1000 },
  ]) {
    const relay = { ...options, ...change };
    assert.deepEqual(settingsPatch(enabled, { ...saved, relay }, false), {
      relay,
    });
  }
  assert.deepEqual(settingsPatch(saved, enabled, false), { relay: options });
  assert.deepEqual(settingsPatch(enabled, saved, false), { relay: null });
});

test("explicit unlimited, finite and inherited rates are distinct", () => {
  const unlimited = { ...saved, inheritInbound: false };
  const capped = { ...unlimited, inboundKib: 80 };
  assert.deepEqual(settingsPatch(saved, unlimited, false), {
    inheritInbound: false,
  });
  assert.deepEqual(settingsPatch(unlimited, capped, false), { inboundKib: 80 });
  assert.deepEqual(settingsPatch(capped, unlimited, false), {
    inboundKib: null,
  });
});

test("starter list reads only bounded UTF-8 without normalization", async () => {
  const wire = "\ufeff{ }\r\n";
  assert.equal(await readI2pList(new Blob([wire])), wire);
  await assert.rejects(
    readI2pList(new Blob([new Uint8Array([255])])),
    TypeError,
  );
  await assert.rejects(readI2pList(new Blob()), RangeError);
  const huge = new Blob([new Uint8Array(1024 * 1024 + 1)]);
  huge.arrayBuffer = async () => assert.fail("must check size before reading");
  await assert.rejects(readI2pList(huge), RangeError);
});

test("review pairs each canonical tracker name with its submitted destination", () => {
  const json = JSON.stringify({
    names: [
      { name: "First.i2p", addressBase64: "A" },
      { name: "second.i2p", addressBase64: "B" },
    ],
  });
  const preview = {
    version: 1,
    sha256: "a".repeat(64),
    su3Sha256: null,
    sources: [],
    names: ["first.i2p", "second.i2p"],
    signers: [],
  };
  assert.deepEqual(reviewedList(json, preview).destinations, ["A", "B"]);
  assert.throws(() => reviewedList(json, { ...preview, names: [] }));
  assert.throws(() =>
    reviewedList(json, { ...preview, names: preview.names.toReversed() }),
  );
});

test("list acceptance requires saved DNS and trust in the current digest", () => {
  const review: ReviewedList = {
    json: "{ }\n",
    preview: {
      version: 1,
      sha256: "a".repeat(64),
      su3Sha256: null,
      sources: [],
      names: [],
      signers: [],
    },
  };
  const digest = review.preview.sha256;
  assert.equal(listConfirmation(null, digest, 1), null);
  assert.equal(listConfirmation(review, digest, null), null);
  assert.equal(listConfirmation(review, digest, 0), null);
  assert.equal(listConfirmation(review, null, 1), null);
  assert.equal(listConfirmation(review, "b".repeat(64), 1), null);
  assert.deepEqual(listConfirmation(review, digest, 1), {
    json: review.json,
    sha256: digest,
    trusted: true,
  });
  review.preview.su3Sha256 = "c".repeat(64);
  assert.ok(listConfirmation(review, digest, null));
  assert.equal(listConfirmation(review, "b".repeat(64), null), null);
});

test("editing a reviewed list replaces only the sources and bounds SU3 before reading", async () => {
  const original = {
    version: 1,
    sources: ["https://seed.invalid"],
    signers: [{ name: "key" }],
    names: [],
  };
  const review: ReviewedList = {
    json: JSON.stringify(original),
    preview: {
      ...original,
      signers: [],
      sha256: "a".repeat(64),
      su3Sha256: null,
    },
  };
  const json = await editI2pSources(
    review,
    "",
    new Blob([new Uint8Array([0, 255])]),
  );
  assert.deepEqual(JSON.parse(json), {
    ...original,
    sources: [],
    su3Base64: "AP8=",
  });
  assert.deepEqual(
    JSON.parse(
      await editI2pSources({ ...review, json }, " https://other.invalid\n"),
    ),
    {
      ...original,
      sources: ["https://other.invalid"],
    },
  );
  const huge = new Blob([new Uint8Array(512 * 1024 + 1)]);
  huge.arrayBuffer = async () => assert.fail("must bound before reading");
  await assert.rejects(editI2pSources(review, "", huge), RangeError);
  await assert.rejects(editI2pSources(review, "a\n".repeat(33)), RangeError);
  assert.equal(review.json, JSON.stringify(original));
});

test("a list that was not fetched is named by its code, never the daemon's wording", () => {
  const fail = (code?: string) =>
    i2pFetchFailure(
      englishTranslate,
      {
        message: "request words",
        graphQLErrors: [{ message: "daemon words", extensions: { code } }],
      },
      "fallback",
    );
  for (const [code, key] of [
    ["I2P_LIST_FETCH", "next.i2p.fetch.unreachable"],
    ["I2P_LIST_NOT_PUBLISHED", "next.i2p.fetch.notPublished"],
    ["I2P_LIST_STATUS", "next.i2p.fetch.status"],
    ["I2P_LIST_SIGNATURE", "next.i2p.fetch.signature"],
    ["I2P_LIST_OLDER", "next.i2p.fetch.older"],
  ] as const) {
    assert.equal(fail(code), nextEn[key], code);
  }
  const keys = Object.values(i2pFetchKey);
  assert.equal(new Set(keys).size, keys.length);
  assert.equal(fail("I2P_STORAGE"), "fallback");
  assert.equal(fail(), "fallback");
  assert.equal(
    i2pFetchFailure(englishTranslate, undefined, "fallback"),
    "fallback",
  );
});

test("a busy router is named by its reason, never the daemon's wording", () => {
  const fail = (code: string, reason?: string) =>
    i2pChangeFailure(
      englishTranslate,
      {
        message: "request words",
        graphQLErrors: [
          { message: "daemon words", extensions: { code, reason } },
        ],
      },
      "fallback",
    );
  assert.equal(
    fail("CONFLICT", "I2P_CHANGE_IN_PROGRESS"),
    nextEn["next.i2p.conflict.changeInProgress"],
  );
  assert.equal(
    fail("CONFLICT", "I2P_STOPPING"),
    nextEn["next.i2p.conflict.stopping"],
  );
  assert.notEqual(
    nextEn["next.i2p.conflict.changeInProgress"],
    nextEn["next.i2p.conflict.stopping"],
  );
  assert.equal(fail("BAD_USER_INPUT"), "daemon words");
  // A refusal with its own code reads by that code.
  for (const code of [
    "I2P_BOOTSTRAP_DNS_REQUIRED",
    "I2P_BUILTIN_PATH_CONFLICT",
  ]) {
    assert.equal(fail(code), nextEn[`next.refusal.${code}`], code);
  }
  assert.equal(
    i2pChangeFailure(englishTranslate, undefined, "fallback"),
    "fallback",
  );
  const keys = Object.values(i2pConflictKey);
  assert.equal(new Set(keys).size, keys.length);
  for (const key of keys) assert.ok(nextEn[key], key);
});

test("a path that does not fit is named by its reason, never the daemon's wording", () => {
  const fail = (code: string, reason: string) =>
    i2pChangeFailure(
      englishTranslate,
      {
        message: "request words",
        graphQLErrors: [
          { message: "daemon words", extensions: { code, reason } },
        ],
      },
      "fallback",
    );
  for (const [reason, key] of Object.entries(i2pRouteKey)) {
    assert.ok(nextEn[key], key);
    assert.equal(fail("INVALID_INPUT", reason), nextEn[key], reason);
    // The reason is read only beside the code that carries it.
    assert.notEqual(fail("CONFLICT", reason), nextEn[key], reason);
  }
  const keys = Object.values(i2pRouteKey);
  assert.equal(new Set(keys).size, keys.length);
  assert.equal(new Set(keys.map((key) => nextEn[key])).size, keys.length);
  // A reason the interface does not word keeps the code's sentence.
  assert.equal(
    fail("INVALID_INPUT", "I2P_ROUTE_SOMETHING_NEW"),
    i2pChangeFailure(
      englishTranslate,
      {
        message: "request words",
        graphQLErrors: [
          { message: "daemon words", extensions: { code: "INVALID_INPUT" } },
        ],
      },
      "fallback",
    ),
  );
});

test("a change is done only once the router has nothing left to apply", () => {
  assert.equal(
    i2pChangeOutcome({ changePending: true, reason: null }),
    "pending",
  );
  assert.equal(
    i2pChangeOutcome({ changePending: true, reason: "STORAGE" }),
    "pending",
  );
  assert.equal(
    i2pChangeOutcome({ changePending: false, reason: "STORAGE" }),
    "blocked",
  );
  assert.equal(
    i2pChangeOutcome({ changePending: false, reason: null }),
    "done",
  );
});

test("every source issue reason has its own words", () => {
  const keys = Object.values(i2pIssueKey);
  assert.equal(new Set(keys).size, keys.length);
  for (const key of keys) assert.ok(nextEn[key], key);
  // Each lookup failure the server names has words of its own.
  for (const reason of [
    "NO_SUCH_NAME",
    "NO_ADDRESS",
    "LOOKUP_TIMED_OUT",
    "NOT_VALIDATED",
    "ADDRESS_REFUSED",
  ] as const) {
    assert.notEqual(
      nextEn[i2pIssueKey[reason]],
      nextEn[i2pIssueKey.NAME],
      reason,
    );
  }
});

test("every state and blocked reason the server serves has its own words", () => {
  const schema = readFileSync(
    new URL("../../../api/graphql/schema.graphql", import.meta.url),
    "utf8",
  );
  for (const [name, keys] of [
    ["I2pState", i2pStateKey],
    ["I2pBlockedReason", i2pBlockedKey],
  ] as const) {
    const served = schema
      .match(new RegExp(`^enum ${name} \\{([^}]*)\\}`, "m"))?.[1]
      .trim()
      .split(/\s+/);
    assert.deepEqual(served, Object.keys(keys), name);
    const words = Object.values(keys).map((key) => nextEn[key]);
    assert.ok(words.every(Boolean), name);
    assert.equal(new Set(words).size, words.length, name);
  }
});
