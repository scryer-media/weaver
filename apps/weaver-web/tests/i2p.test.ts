// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import {
  I2P_DEFAULT_TUNNELS,
  I2P_SAM_PORT,
  type ProxyProfile,
} from "../src/lib/proxies.ts";
import {
  i2pBrowsingTo,
  i2pLive,
  i2pLiveAnswered,
  NO_I2P_LIVE,
  type I2pLive,
  type I2pLiveChange,
} from "../src/next/data/i2p-live-site.ts";
import { nextEn } from "../src/next/i18n/en.ts";
import { englishTranslate } from "./english-translate.ts";
import { serverCodes } from "./refusal-codes.ts";
import {
  EMPTY_FIRST_ENABLE,
  i2pFirstEnableFilled,
  compatibleDns,
  i2pFirstEnableInput,
  needsI2pFirstEnable,
  i2pBlockedKey,
  i2pStateKey,
  draftAfterSave,
  i2pChangeFailure,
  i2pChangeOutcome,
  i2pFavoriteMarked,
  i2pFavoritesShown,
  i2pEnableOffered,
  i2pEnableStep,
  I2pBrowsingSaver,
  i2pB32Name,
  i2pB32Short,
  i2pSiteFrameUrl,
  i2pHeldFailure,
  i2pHeldQueue,
  i2pSiteLeave,
  i2pSiteSaid,
  i2pSiteName,
  i2pSiteRoute,
  i2pBrowsingBindFaultKey,
  i2pBrowsingBindKey,
  i2pBrowsingListenerKey,
  i2pBrowsingPatch,
  i2pBrowsingPortFits,
  i2pBrowsingReaches,
  i2pBrowsingStatusKeys,
  i2pBrowsingUnroutedKey,
  browserPlatform,
  i2pBrowserCheck,
  i2pBrowserCheckKey,
  proxySettingsHref,
  i2pProxyConfigUrl,
  i2pSiteHref,
  i2pConflictKey,
  i2pListFaultKey,
  i2pUpdatedRelease,
  i2pUpdateFailureKey,
  i2pIssueKey,
  i2pRouteKey,
  i2pModeChoices,
  i2pProxyInput,
  tunnelRanges,
  readI2pList,
  settingsPatch,
  i2pUnsavable,
  I2pSettingsSaver,
  type I2pBrowsingSettings,
  type I2pChangeOutcome,
  type I2pFavoriteMarks,
  type I2pSaveCalls,
  type I2pSettings,
  type I2pState,
} from "../src/lib/i2p.ts";
import {
  formFor,
  newBuiltInI2pForm,
  proxyInput,
} from "../src/lib/proxy-form.ts";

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
  assert.equal(compatibleDns([{ ...proxy, dnsProfileId: 0 }], 0), true);
  assert.equal(compatibleDns([proxy, other], 9), false);
  assert.equal(compatibleDns([proxy, { ...other, enabled: false }], 9), true);
  assert.equal(
    compatibleDns([proxy, { ...other, i2pMode: "EXTERNAL" }], 9),
    true,
  );
});

test("the first enable is sent once a route and a DNS profile are chosen, System and Direct among them", () => {
  const chosen = { egressId: 0, proxyIds: [], dnsProfileId: 0 };
  assert.equal(i2pFirstEnableInput(EMPTY_FIRST_ENABLE), null);
  for (const field of ["egressId", "proxyIds", "dnsProfileId"] as const) {
    assert.equal(i2pFirstEnableInput({ ...chosen, [field]: null }), null);
  }
  assert.deepEqual(i2pFirstEnableInput(chosen), chosen);
});

test("only the coded refusal asks for the first enable's choices", () => {
  const refused = (code: string) => ({
    message: "",
    graphQLErrors: [{ message: "", extensions: { code } }],
  });
  assert.equal(
    needsI2pFirstEnable(refused("I2P_ROUTE_AND_DNS_UNCONFIRMED")),
    true,
  );
  assert.equal(
    needsI2pFirstEnable(refused("I2P_BUILTIN_PATH_CONFLICT")),
    false,
  );
  assert.equal(needsI2pFirstEnable({ message: "", graphQLErrors: [] }), false);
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
  boundPort: null,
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

test("an updated list is told only while it is used in place of the built-in one", () => {
  assert.equal(i2pUpdatedRelease({ release: 2, builtInRelease: 2 }), null);
  assert.equal(i2pUpdatedRelease({ release: 3, builtInRelease: 2 }), 3);
  assert.equal(i2pUpdatedRelease({ release: null, builtInRelease: 2 }), null);
});

test("a refused list is named by its fault, never the daemon's wording", () => {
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
  for (const [reason, key] of Object.entries(i2pListFaultKey)) {
    assert.ok(nextEn[key], key);
    assert.equal(fail("INVALID_INPUT", reason), nextEn[key], reason);
    // The reason is read only beside the code that carries it.
    assert.notEqual(fail("CONFLICT", reason), nextEn[key], reason);
  }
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
  assert.equal(
    fail("I2P_BUILTIN_PATH_CONFLICT"),
    nextEn["next.refusal.I2P_BUILTIN_PATH_CONFLICT"],
  );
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

test("every state, reason and list value the server serves has its own words", () => {
  const schema = readFileSync(
    new URL("../../../api/graphql/schema.graphql", import.meta.url),
    "utf8",
  );
  for (const [name, keys] of [
    ["I2pState", i2pStateKey],
    ["I2pBlockedReason", i2pBlockedKey],
    ["I2pListUpdateFailure", i2pUpdateFailureKey],
    ["I2pBrowsingUnrouted", i2pBrowsingUnroutedKey],
    ["I2pBrowsingBindFault", i2pBrowsingBindFaultKey],
    ["I2pBrowsingBind", i2pBrowsingBindKey],
    ["I2pBrowsingListener", i2pBrowsingListenerKey],
  ] as const) {
    const served = schema
      .match(new RegExp(`^enum ${name} \\{([^}]*)\\}`, "m"))?.[1]
      .replace(/"""[^]*?"""/g, "")
      .trim()
      .split(/\s+/);
    assert.deepEqual(served, Object.keys(keys), name);
    const words = Object.values(keys).map((key) => nextEn[key]);
    assert.ok(words.every(Boolean), name);
    assert.equal(new Set(words).size, words.length, name);
  }
});

test("enabling is offered only for a supported router that is off for no other reason", () => {
  const off = { state: "OFF", reason: null, supported: true } as const;
  assert.equal(i2pEnableOffered(off), true);
  assert.equal(i2pEnableOffered(undefined), false);
  assert.equal(i2pEnableOffered({ ...off, supported: false }), false);
  assert.equal(i2pEnableOffered({ ...off, reason: "STORAGE" }), false);
  for (const state of Object.keys(i2pStateKey) as I2pState[]) {
    assert.equal(i2pEnableOffered({ ...off, state }), state === "OFF", state);
  }
});

test("enabling makes a built-in proxy, or turns on the saved one", () => {
  const external = { id: 1, i2pMode: "EXTERNAL", enabled: true } as const;
  const other = { id: 2, i2pMode: null, enabled: true } as const;
  const off = { id: 3, i2pMode: "BUILT_IN", enabled: false } as const;
  const on = { id: 4, i2pMode: "BUILT_IN", enabled: true } as const;
  assert.deepEqual(i2pEnableStep([]), { kind: "create" });
  assert.deepEqual(i2pEnableStep([external, other]), { kind: "create" });
  assert.deepEqual(i2pEnableStep([external, off]), {
    kind: "enable",
    proxy: off,
  });
  assert.deepEqual(i2pEnableStep([off, on]), { kind: "none" });
});

test("a new built-in proxy is sent on the editor's defaults", () => {
  assert.deepEqual(proxyInput(newBuiltInI2pForm("I2P")), {
    name: "I2P",
    kind: "I2P",
    enabled: true,
    host: "",
    port: 0,
    i2pMode: "BUILT_IN",
    i2p: I2P_DEFAULT_TUNNELS,
    dnsServers: [],
    dnsProfileId: 0,
    tunnelAddresses: [],
    peerPublicKey: null,
    mtu: 1280,
    keepaliveSeconds: 25,
    natpmp: false,
    forwardedPort: null,
    timeoutSeconds: 30,
  });
});

test("turning a saved built-in proxy on changes nothing else of it", () => {
  const i2p = { ...I2P_DEFAULT_TUNNELS, inboundQuantity: 4 };
  const saved: ProxyProfile = {
    id: 7,
    name: "Router",
    kind: "I2P",
    enabled: false,
    host: "",
    port: 0,
    dnsServers: [],
    dnsProfileId: 5,
    tunnelAddresses: [],
    peerPublicKey: null,
    tunnelPublicKey: null,
    mtu: 1280,
    keepaliveSeconds: 25,
    timeoutSeconds: 45,
    hostKeyFingerprint: null,
    natpmp: false,
    forwardedPort: null,
    i2p,
    i2pMode: "BUILT_IN",
    hasUsername: false,
    hasPassword: false,
    hasPrivateKey: false,
    hasPassphrase: false,
    hasPresharedKey: false,
  };
  const form = formFor(saved);
  const { enabled: was, ...kept } = proxyInput(form);
  const { enabled, ...sent } = proxyInput({ ...form, enabled: true });
  assert.deepEqual([was, enabled], [false, true]);
  assert.deepEqual(sent, kept);
  assert.deepEqual(
    [sent.name, sent.dnsProfileId, sent.timeoutSeconds, sent.i2p],
    ["Router", 5, 45, i2p],
  );
});

type SaveInput = Parameters<I2pSaveCalls["write"]>[0];
type SaveAnswer = Awaited<ReturnType<I2pSaveCalls["write"]>>;

/** A saver whose daemon answers only when the test says so. */
function saverUnderTest(initial: I2pSettings = saved) {
  const sent: SaveInput[] = [];
  const answers: ((answer: SaveAnswer) => void)[] = [];
  const reads: ((settings: I2pSettings | null) => void)[] = [];
  const applied: ((outcome: I2pChangeOutcome) => void)[] = [];
  const saver = new I2pSettingsSaver(initial, {
    write: (input) => {
      sent.push(input);
      return new Promise((settle) => answers.push(settle));
    },
    read: () => new Promise((settle) => reads.push(settle)),
    applied: () => new Promise((settle) => applied.push(settle)),
  });
  /** Resolves once it fits, looked at after each step the saver takes. */
  const until = (fits: () => boolean) =>
    new Promise<void>((resolve) => {
      if (fits()) return resolve();
      const stop = saver.subscribe(() =>
        // The saver makes its next call right after it tells of a step.
        queueMicrotask(() => {
          if (!fits()) return;
          stop();
          resolve();
        }),
      );
    });
  const idle = () => until(() => !saver.state().saving);
  return { saver, sent, answers, reads, applied, until, idle };
}

test("a committed edit is sent alone, and is saved once the router applied it", async () => {
  const { saver, sent, answers, reads, applied, until, idle } =
    saverUnderTest();
  saver.commit({ ipv6: true });
  assert.deepEqual(sent, [{ ipv6: true }]);
  assert.equal(saver.state().saving, true);
  answers[0]({ ok: true });
  await until(() => saver.state().written !== null && reads.length === 1);
  const canonical = { ...saved, ipv6: true };
  reads[0](canonical);
  await until(() => saver.state().saved === canonical);
  assert.equal(saver.state().saving, true, "the router has not applied it");
  applied[0]("done");
  await idle();
  assert.equal(saver.state().done, true);
  assert.equal(saver.state().draft, canonical);
});

test("a commit that changes nothing sends nothing", () => {
  const { saver, sent } = saverUnderTest();
  saver.commit({});
  saver.commit({ ipv4: true });
  assert.deepEqual(sent, []);
  assert.equal(saver.state().saving, false);
});

test("edits committed during a save go together once it has finished", async () => {
  const { saver, sent, answers, reads, applied, until, idle } =
    saverUnderTest();
  saver.commit({ ipv6: true });
  saver.commit({ listenPort: 8000 });
  saver.commit({ listenPort: 9000 });
  saver.commit({ reachability: "FIREWALLED" });
  answers[0]({ ok: true });
  await until(() => saver.state().written !== null && reads.length === 1);
  const first = { ...saved, ipv6: true };
  reads[0](first);
  await until(() => saver.state().saved === first);
  assert.equal(sent.length, 1, "the router still applies the first");
  applied[0]("done");
  await until(() => sent.length === 2 || !saver.state().saving);
  assert.deepEqual(sent, [
    { ipv6: true },
    { listenPort: 9000, reachability: "FIREWALLED" },
  ]);
  answers[1]({ ok: true });
  await until(() => saver.state().written !== null && reads.length === 2);
  reads[1]({ ...first, listenPort: 9000, reachability: "FIREWALLED" });
  applied[1]("done");
  await idle();
  assert.equal(sent.length, 2);
  assert.equal(saver.state().draft.listenPort, 9000);
});

test("a refused save keeps the edit, and the next commit sends all of it", async () => {
  const { saver, sent, answers, idle } = saverUnderTest();
  saver.commit({ ipv6: true });
  answers[0]({ ok: false, error: undefined });
  await idle();
  assert.deepEqual(saver.state().failure, {
    kind: "refused",
    error: undefined,
  });
  assert.equal(saver.state().draft.ipv6, true);
  saver.commit({ listenPort: 9000 });
  assert.deepEqual(sent[1], { ipv6: true, listenPort: 9000 });
  answers[1]({ ok: false, error: undefined });
  await idle();
  saver.revert();
  assert.equal(saver.state().draft, saved);
  assert.equal(saver.state().failure, null);
});

test("a failed read never sends the endpoint's rebind again", async () => {
  const { saver, sent, answers, reads, applied, until, idle } =
    saverUnderTest();
  saver.commit({}, true);
  assert.deepEqual(sent, [{ publicEndpoint: saved.publicEndpoint }]);
  answers[0]({ ok: true });
  await until(() => saver.state().written !== null && reads.length === 1);
  reads[0](null);
  await idle();
  assert.deepEqual(saver.state().failure, { kind: "unread" });
  assert.equal(saver.state().rebind, false);

  saver.commit({ ipv6: true });
  assert.equal(sent.length, 1, "it is read before anything is sent");
  reads[1]({ ...saved });
  applied[1]("done");
  await until(() => sent.length === 2 || !saver.state().saving);
  assert.deepEqual(sent[1], { ipv6: true });
});

test("settings that cannot be saved are not sent until they can", async () => {
  const { saver, sent, idle } = saverUnderTest();
  saver.commit({ ipv4: false });
  await idle();
  assert.deepEqual(sent, []);
  assert.equal(saver.state().draft.ipv4, false);
  saver.commit({ ipv6: true });
  assert.deepEqual(sent, [{ ipv4: false, ipv6: true }]);

  const proxies = saverUnderTest();
  proxies.saver.judgeDns((id) => id === saved.dnsProfileId);
  proxies.saver.commit({ dnsProfileId: 9 });
  await proxies.idle();
  assert.deepEqual(proxies.sent, []);
  assert.equal(proxies.saver.state().draft.dnsProfileId, 9);
});

test("each reason settings are not sent is told apart", () => {
  const fits = () => true;
  const why = (edit: Partial<I2pSettings>, dns: () => boolean = fits) =>
    i2pUnsavable(saved, { ...saved, ...edit }, dns);
  assert.equal(why({ ipv6: true }), null);
  assert.deepEqual(why({ ipv4: false }), { kind: "noFamily" });
  assert.deepEqual(
    why({}, () => false),
    { kind: "dnsMismatch" },
  );
  assert.deepEqual(why({ memoryMib: 8192 }), {
    kind: "range",
    field: "memoryMib",
    min: 64,
    max: saved.maxMemoryMib,
  });
  const relay = {
    family: "IPV4" as const,
    sharePercent: 95,
    maxTunnels: 1000,
    stopAfterMs: 600_000,
  };
  assert.deepEqual(why({ relay }), {
    kind: "range",
    field: "sharePercent",
    min: 10,
    max: 90,
  });
  assert.equal(why({ listenPort: null, memoryMib: 64 }), null);
  // A saved number past the range does not hold up another edit.
  const wide = { ...saved, memoryMib: 8192 };
  assert.equal(i2pUnsavable(wide, { ...wide, ipv6: true }, fits), null);
});

test("a site's link, its b32 name and the proxy file's address are built as a browser takes them", () => {
  assert.equal(i2pSiteHref("site.i2p"), "http://site.i2p/");
  const b32 = `abcdefgh${"x".repeat(36)}23456723`;
  assert.equal(i2pB32Name(b32), `${b32}.b32.i2p`);
  assert.equal(i2pB32Short(b32), "abcdefgh…23456723.b32.i2p");
  assert.equal(i2pB32Short("short"), "short.b32.i2p");
  assert.equal(
    i2pProxyConfigUrl("http://weaver.test:9090/"),
    "http://weaver.test:9090/i2p/proxy.pac",
  );
  assert.equal(
    i2pProxyConfigUrl("https://host.test/weaver/"),
    "https://host.test/weaver/i2p/proxy.pac",
  );
});

test("the browsing status names the port, then each thing that is wrong", () => {
  const words = (status: Parameters<typeof i2pBrowsingStatusKeys>[0]) =>
    i2pBrowsingStatusKeys(status).map((key) => nextEn[key]);
  assert.deepEqual(
    words({ listener: "LISTENING", bindFault: null, unrouted: null }),
    ["Listening"],
  );
  assert.deepEqual(
    words({ listener: "FAILED", bindFault: "PORT_IN_USE", unrouted: null }),
    ["Not listening", nextEn["next.i2p.browsing.portInUse"]],
  );
  assert.deepEqual(
    words({ listener: "OFF", bindFault: null, unrouted: "NO_PATH" }),
    [nextEn["next.common.off"], nextEn["next.i2p.route.noPath"]],
  );
});

const browsing: I2pBrowsingSettings = {
  enabled: false,
  port: 4444,
  bind: "LOOPBACK",
};

test("only the browsing settings that changed are sent", () => {
  assert.deepEqual(i2pBrowsingPatch(browsing, browsing), {});
  assert.deepEqual(i2pBrowsingPatch(browsing, { ...browsing, enabled: true }), {
    enabled: true,
  });
  assert.deepEqual(
    i2pBrowsingPatch(browsing, {
      enabled: false,
      port: 8080,
      bind: "ALL_INTERFACES",
    }),
    { port: 8080, bind: "ALL_INTERFACES" },
  );
  assert.deepEqual([0, 1, 65535, 65536, 1.5].map(i2pBrowsingPortFits), [
    false,
    true,
    true,
    false,
    false,
  ]);
});

test("the reach is offered only where there is more than one", () => {
  assert.deepEqual(i2pBrowsingReaches(["ALL_INTERFACES"]), []);
  assert.deepEqual(i2pBrowsingReaches(["LOOPBACK", "ALL_INTERFACES"]), [
    "LOOPBACK",
    "ALL_INTERFACES",
  ]);
  const refusal = {
    message: "request words",
    graphQLErrors: [
      {
        message: "daemon words",
        extensions: {
          code: "INVALID_INPUT",
          reason: "I2P_BROWSING_BIND_NOT_OFFERED",
        },
      },
    ],
  };
  assert.equal(
    i2pChangeFailure(englishTranslate, refusal, "fallback"),
    nextEn["next.i2p.browsing.reachNotOffered"],
  );
});

test("a favourite shows at once and until the names are read again", () => {
  const site = (name: string, favorite: boolean) => ({
    name,
    b32: "a".repeat(52),
    favorite,
  });
  const items = [site("a.i2p", false), site("b.i2p", true)];
  const none: I2pFavoriteMarks = new Map();
  assert.deepEqual(i2pFavoritesShown(items, none), items);

  // Without an answer it stands over whatever is read meanwhile.
  const asked = i2pFavoriteMarked(none, items, "a.i2p", {
    favorite: true,
    over: null,
  });
  const both = [site("a.i2p", true), site("b.i2p", true)];
  assert.deepEqual(i2pFavoritesShown(items, asked), both);
  assert.deepEqual(i2pFavoritesShown([...items], asked), both);

  // Refused, the row is as it was.
  const refused = i2pFavoriteMarked(asked, items, "a.i2p", null);
  assert.deepEqual(i2pFavoritesShown(items, refused), items);

  // Taken, it stands until the names come again, and they are right.
  const taken = i2pFavoriteMarked(asked, items, "a.i2p", {
    favorite: true,
    over: items,
  });
  assert.deepEqual(i2pFavoritesShown(items, taken), both);
  const later = [...items];
  assert.deepEqual(i2pFavoritesShown(later, taken), later);
  const next = i2pFavoriteMarked(taken, later, "b.i2p", {
    favorite: false,
    over: null,
  });
  assert.deepEqual([...next.keys()], ["b.i2p"]);
});

test("a site past the most is refused in the page's own words", () => {
  for (const [reason, words] of [
    ["I2P_FAVORITES_FULL", "next.i2p.browsing.favoritesFull"],
    ["I2P_SCRIPTS_OFF_FULL", "next.i2p.browsing.scriptsOffFull"],
  ] as const) {
    const refusal = {
      message: "request words",
      graphQLErrors: [
        {
          message: "daemon words",
          extensions: { code: "INVALID_INPUT", reason },
        },
      ],
    };
    assert.equal(
      i2pChangeFailure(englishTranslate, refusal, "fallback"),
      nextEn[words],
    );
  }
});

test("a browsing edit made during a save is kept and sent after it", async () => {
  const sent: Partial<I2pBrowsingSettings>[] = [];
  let held = browsing;
  const saver = new I2pBrowsingSaver(browsing, {
    write: (input) => {
      // Made while the first save is still under way.
      if (sent.length === 0) saver.commit({ port: 8080 });
      sent.push(input);
      held = { ...held, ...input };
      return Promise.resolve({ ok: true });
    },
    read: () => Promise.resolve({ ...held }),
    applied: () => Promise.resolve("done"),
  });
  saver.commit({ enabled: true });
  const idle = new Promise<void>((resolve) => {
    saver.subscribe(() => {
      if (!saver.state().saving) resolve();
    });
  });
  await idle;
  assert.deepEqual(sent, [{ enabled: true }, { port: 8080 }]);
  assert.deepEqual(saver.state().draft, {
    enabled: true,
    port: 8080,
    bind: "LOOPBACK",
  });
  assert.equal(saver.state().done, true);

  saver.commit({ port: 0 });
  assert.equal(sent.length, 2, "a port that does not fit is not sent");
});

test("the browser check tells its three outcomes apart", async () => {
  const asked: [string, RequestInit][] = [];
  const answering = (status: number) => (url: string, init: RequestInit) => {
    asked.push([url, init]);
    return Promise.resolve({ status });
  };
  const host = "weaver-i2p-check.invalid";
  assert.equal(
    await i2pBrowserCheck(host, "http:", answering(204)),
    "USING_PROXY",
  );
  assert.deepEqual(asked, [
    ["http://weaver-i2p-check.invalid/", { mode: "cors", cache: "no-store" }],
  ]);
  assert.equal(
    await i2pBrowserCheck(host, "http:", () =>
      Promise.reject(new TypeError("Failed to fetch")),
    ),
    "NOT_USING_PROXY",
  );
  // Another answer is not the proxy's.
  assert.equal(
    await i2pBrowserCheck(host, "http:", answering(200)),
    "NOT_USING_PROXY",
  );
  asked.length = 0;
  assert.equal(
    await i2pBrowserCheck(host, "https:", answering(204)),
    "UNKNOWN",
  );
  assert.deepEqual(asked, [], "a page over https asks nothing");
  assert.deepEqual(
    Object.values(i2pBrowserCheckKey).map((key) => nextEn[key]),
    ["Using the proxy", "Not using the proxy", "Not checked"],
  );
});

test("the system's proxy settings are linked to where a link opens them", () => {
  const windows = "ms-settings:network-proxy";
  const mac = null;
  for (const [hinted, platform, maxTouchPoints, href] of [
    ["Windows", "Win32", 0, windows],
    ["Windows", "Win32", 10, windows],
    [undefined, "Win32", 0, windows],
    ["macOS", "MacIntel", 0, mac],
    [undefined, "MacIntel", 0, mac],
    // An iPad.
    [undefined, "MacIntel", 5, null],
    [undefined, "iPhone", 5, null],
    ["Linux", "Linux x86_64", 0, null],
    [undefined, "Linux x86_64", 0, null],
    ["Android", "Linux armv8l", 5, null],
    ["Chrome OS", "Linux x86_64", 0, null],
    ["Unknown", "Win32", 0, null],
    [undefined, "", 0, null],
  ] as const) {
    const hints = {
      userAgentData: hinted === undefined ? undefined : { platform: hinted },
      platform,
      maxTouchPoints,
    };
    assert.equal(
      proxySettingsHref[browserPlatform(hints)],
      href,
      `${hinted} ${platform} ${maxTouchPoints}`,
    );
  }
});

test("a first enable starts on what is offered first", () => {
  assert.deepEqual(i2pFirstEnableFilled(EMPTY_FIRST_ENABLE, [4, 2], [7, 0]), {
    egressId: 4,
    proxyIds: [],
    dnsProfileId: 0,
  });
  // Without the System profile, the first one offered.
  assert.equal(
    i2pFirstEnableFilled(EMPTY_FIRST_ENABLE, [4], [7, 9]).dnsProfileId,
    7,
  );
  // Nothing offered yet leaves that part open.
  assert.deepEqual(i2pFirstEnableFilled(EMPTY_FIRST_ENABLE, [], []), {
    egressId: null,
    proxyIds: [],
    dnsProfileId: null,
  });
  // What was chosen stays.
  assert.deepEqual(
    i2pFirstEnableFilled(
      { egressId: 2, proxyIds: [5], dnsProfileId: 9 },
      [4, 2],
      [0, 9],
    ),
    { egressId: 2, proxyIds: [5], dnsProfileId: 9 },
  );
});

test("only an I2P host is shown here", () => {
  assert.equal(i2pSiteName("Tracker.example.I2P"), "tracker.example.i2p");
  assert.equal(i2pSiteName(`${"a".repeat(52)}.b32.i2p`)?.length, 60);
  for (const value of [
    "",
    "i2p",
    ".i2p",
    "example.com",
    "site.i2p.com",
    "site.i2p/path",
    "a b.i2p",
    "site.i2p:80",
    `${"a.".repeat(130)}i2p`,
    null,
    7,
  ]) {
    assert.equal(i2pSiteName(value), null, String(value));
  }
});

test("a site's page is framed beneath its own address", () => {
  const base = "http://weaver.lan/base/i2p-browsing/";
  const root = "http://weaver.lan/base/i2p-browsing/i2p/site/pass/site.i2p/";
  const url = (path: string) => i2pSiteFrameUrl(base, "pass", "site.i2p", path);
  assert.equal(url("/"), root);
  assert.equal(url("/a/b?c=1&d#e"), `${root}a/b?c=1&d#e`);
  // Nothing in a path leads to the rest of Weaver, or off it.
  assert.equal(url("/../../../../graphql"), root);
  assert.equal(url("/%2e%2e/other.i2p/"), root);
  assert.equal(url("//example.com/"), `${root}/example.com/`);
});

test("a page shown here leads only to another I2P site", () => {
  assert.deepEqual(i2pSiteLeave({ host: "Other.i2p", path: "/a?b" }), {
    host: "other.i2p",
    path: "/a?b",
  });
  for (const said of [
    null,
    "other.i2p",
    { host: "other.i2p" },
    { host: "example.com", path: "/" },
    { host: "other.i2p", path: "a" },
    { host: "other.i2p", path: 1 },
  ]) {
    assert.equal(i2pSiteLeave(said), null, JSON.stringify(said));
  }
  assert.equal(i2pSiteRoute("other.i2p"), "/i2p-browsing/site/other.i2p");
  assert.equal(
    i2pSiteRoute("other.i2p", "/a?b=1&c"),
    "/i2p-browsing/site/other.i2p?path=%2Fa%3Fb%3D1%26c",
  );
});

test("only the site's own frame is heard", () => {
  const frame = {};
  const held = { kind: "held" };
  assert.deepEqual(i2pSiteSaid(frame, frame, held), { kind: "HELD" });
  const to = { host: "other.i2p", path: "/a" };
  assert.deepEqual(i2pSiteSaid(frame, frame, to), { kind: "LEAVE", to });
  for (const said of [held, to]) {
    assert.equal(i2pSiteSaid({}, frame, said), null);
    // A frame that is gone is not one with no source.
    assert.equal(i2pSiteSaid(null, null, said), null);
    assert.equal(i2pSiteSaid(undefined, undefined, said), null);
  }
  for (const said of [null, "held", {}, { kind: "HELD" }, { kind: 1 }]) {
    assert.equal(i2pSiteSaid(frame, frame, said), null, JSON.stringify(said));
  }
});

test("held torrents are asked about in turn, and each once", () => {
  const [a, b, c] = ["a", "b", "c"].map((id) => ({
    id,
    name: id,
    sizeBytes: null,
  }));
  const none = new Set<string>();
  assert.deepEqual(i2pHeldQueue([], [], none), []);
  assert.deepEqual(i2pHeldQueue([], [a, b], none), [a, b]);
  // The one asked about stays first, and stays when it is held no longer.
  assert.deepEqual(i2pHeldQueue([b, a], [a, b, c], none), [b, a, c]);
  assert.deepEqual(i2pHeldQueue([a, b], [c], none), [a, c]);
  assert.deepEqual(i2pHeldQueue([], [a, b], new Set(["a"])), [b]);
});

test("a held torrent not added is gone, or refused in the daemon's words", () => {
  const failed = (extensions?: Record<string, unknown>) =>
    i2pHeldFailure({
      message: "",
      graphQLErrors: [{ message: "", extensions }],
    });
  assert.ok([...serverCodes("RefusalCode").values()].includes("NOT_FOUND"));
  assert.equal(failed({ code: "NOT_FOUND" }), "GONE");
  for (const extensions of [undefined, { code: 1 }, { code: "FORBIDDEN" }]) {
    assert.equal(failed(extensions), "OTHER", JSON.stringify(extensions));
  }
  assert.equal(i2pHeldFailure({ message: "", graphQLErrors: [] }), "OTHER");
});

const afterLive = (...changes: I2pLiveChange[]): I2pLive =>
  changes.reduce(i2pLive, NO_I2P_LIVE);
const showSite = (host: string, path = "/"): I2pLiveChange => ({
  kind: "SHOW",
  host,
  path,
});

test("the open site goes on while other pages are shown", () => {
  const open = afterLive(showSite("a.i2p", "/x"));
  assert.deepEqual(open, {
    site: { host: "a.i2p", path: "/x", turn: 1 },
    shown: true,
    turns: 1,
  });
  const away = i2pLive(open, { kind: "HIDE" });
  assert.equal(away.shown, false);
  assert.equal(away.site, open.site);
  assert.deepEqual(i2pLive(away, showSite("a.i2p", "/x")), open);
  assert.equal(i2pBrowsingTo(away.site), "/i2p-browsing/site/a.i2p?path=%2Fx");
});

test("one site is open at a time, until it is closed", () => {
  const open = afterLive(showSite("a.i2p"));
  for (const next of [showSite("b.i2p"), showSite("a.i2p", "/x")]) {
    const replaced = i2pLive(open, next);
    assert.equal(replaced.site?.turn, 2);
    assert.equal(replaced.shown, true);
  }
  const closed = i2pLive(open, { kind: "CLOSE" });
  assert.deepEqual([closed.site, closed.shown], [null, false]);
  assert.equal(i2pBrowsingTo(closed.site), "/i2p-browsing");
  // Nothing brings it back but opening it, in another frame.
  for (const change of [
    { kind: "HIDE" },
    { kind: "RELOAD", host: "a.i2p" },
  ] as const) {
    assert.equal(i2pLive(closed, change).site, null);
  }
  assert.equal(i2pLive(closed, showSite("a.i2p")).site?.turn, 2);
});

test("a reload starts the same page over", () => {
  const reload: I2pLiveChange = { kind: "RELOAD", host: "a.i2p" };
  const open = afterLive(showSite("a.i2p", "/x"), reload);
  assert.deepEqual(open.site, { host: "a.i2p", path: "/x", turn: 2 });
  const hidden = i2pLive(i2pLive(open, { kind: "HIDE" }), reload);
  assert.equal(hidden.shown, false);
  // One asked for by a site that has made way for another is none of its.
  const other = afterLive(showSite("b.i2p"));
  assert.equal(i2pLive(other, reload), other);
});

test("a site opened again keeps its frame unless its pass is another", () => {
  const opened = { host: "a.i2p", pass: "one", scripts: true };
  const first = i2pLiveAnswered(null, 1, { ok: true, opened });
  assert.deepEqual(first, { turn: 1, opened, error: null });
  const error = { message: "", graphQLErrors: [] };
  // No answer takes nothing from the frame shown, and is told.
  const failed = i2pLiveAnswered(first, 1, { ok: false, error });
  assert.deepEqual(failed, { turn: 1, opened, error });
  assert.deepEqual(i2pLiveAnswered(failed, 1, { ok: true, opened }), first);
  // The next frame has nothing of the last one.
  assert.equal(i2pLiveAnswered(first, 2, { ok: false, error }).opened, null);
  const next = { ...opened, pass: "two", scripts: false };
  assert.equal(
    i2pLiveAnswered(first, 2, { ok: true, opened: next }).opened,
    next,
  );
});
