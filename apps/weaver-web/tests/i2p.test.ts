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
  i2pActiveTab,
  i2pBrowsingRoute,
  i2pBrowsingTo,
  I2P_PAGES_MAX,
  I2P_TABS_MAX,
  i2pLive as i2pLiveAsking,
  i2pRevisits,
  i2pSiteShows,
  i2pTabAddress,
  i2pTabColors,
  i2pTabIcon,
  i2pTabLoads,
  i2pTabMoves,
  i2pTabPlace,
  i2pTabStarts,
  NO_I2P_LIVE,
  type I2pAsking,
  type I2pTab,
  type I2pLive,
  type I2pLiveChange,
  type I2pLiveSite,
} from "../src/next/data/i2p-live-site.ts";
import {
  I2P_COLORS_KEY,
  i2pPageBase,
  i2pSchemeOf,
  keepI2pColors,
  keptI2pColors,
} from "../src/next/data/i2p-colors.ts";
import { appearanceMessage } from "../src/lib/android-bridge.ts";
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
  i2pAddress,
  i2pSavedIcon,
  i2pSiteFrameUrl,
  i2pHeldFailure,
  i2pHeldQueue,
  i2pScriptsChoice,
  i2pSiteFailure,
  i2pSiteFailureKey,
  needsI2pScriptsChoice,
  i2pSiteLeave,
  i2pSiteSaid,
  i2pSiteSaidBy,
  i2pHostShort,
  i2pFavoriteToggle,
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
  type I2pScriptsChoice,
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
    icon: null,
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

test("a site's saved icon is beneath the base URL until it fails", () => {
  const base = "http://weaver.lan/base/";
  const shown = (icon: string | null, failed: string | null = null) =>
    i2pSavedIcon(icon, base, failed);
  assert.equal(shown(null), null);
  const address = shown("/i2p/icon/a.i2p?v=1");
  assert.equal(address, "http://weaver.lan/base/i2p/icon/a.i2p?v=1");
  assert.equal(shown("/i2p/icon/a.i2p?v=1", address), null);
  // One saved since is another.
  assert.equal(
    shown("/i2p/icon/a.i2p?v=2", address),
    "http://weaver.lan/base/i2p/icon/a.i2p?v=2",
  );
});

test("a site past the most is refused in the page's own words", () => {
  for (const [reason, words] of [
    ["I2P_FAVORITES_FULL", "next.i2p.browsing.favoritesFull"],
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
  const leave = { kind: "leave", ...to };
  assert.deepEqual(i2pSiteSaid(frame, frame, leave), { kind: "LEAVE", to });
  // One that cannot be followed is told, for the frame to be taken back.
  for (const said of [
    { kind: "leave" },
    { kind: "leave", host: "example.com", path: "/" },
  ]) {
    assert.deepEqual(i2pSiteSaid(frame, frame, said), {
      kind: "LEAVE",
      to: null,
    });
  }
  for (const said of [held, leave]) {
    assert.equal(i2pSiteSaid({}, frame, said), null);
    // A frame that is gone is not one with no source.
    assert.equal(i2pSiteSaid(null, null, said), null);
    assert.equal(i2pSiteSaid(undefined, undefined, said), null);
  }
  for (const said of [null, "held", {}, to, { kind: "HELD" }, { kind: 1 }]) {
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

test("a message is of the tab whose frame it is from, whichever is shown", () => {
  const [one, two] = [{}, {}];
  const frames = [
    [1, one],
    [4, two],
    [5, null],
  ] as const;
  const held = { kind: "held" };
  assert.deepEqual(i2pSiteSaidBy(two, frames, held), {
    tab: 4,
    said: { kind: "HELD" },
  });
  assert.deepEqual(
    i2pSiteSaidBy(one, frames, { kind: "leave", host: "b.i2p", path: "/x" }),
    { tab: 1, said: { kind: "LEAVE", to: { host: "b.i2p", path: "/x" } } },
  );
  for (const source of [{}, null, undefined]) {
    assert.equal(i2pSiteSaidBy(source, frames, held), null);
  }
  assert.equal(i2pSiteSaidBy(one, frames, { kind: "other" }), null);
});

const B32 = `${"a".repeat(26)}${"b".repeat(26)}`;

test("an address leads to a page of an I2P site, or nowhere", () => {
  const b32 = `${B32}.b32.i2p`;
  for (const [text, host, path] of [
    ["site.i2p", "site.i2p", "/"],
    [" http://site.i2p/a/b?c=1&d ", "site.i2p", "/a/b?c=1&d"],
    ["HTTP://Site.I2P/A#part", "site.i2p", "/A"],
    ["site.i2p:80/a b", "site.i2p", "/a%20b"],
    ["site.i2p/?to=http://x", "site.i2p", "/?to=http://x"],
    ["not-in-the-book.i2p/", "not-in-the-book.i2p", "/"],
    [b32, b32, "/"],
    [`${b32.toUpperCase()}/A/x?Y=1`, b32, "/A/x?Y=1"],
    [`http://${b32}/`, b32, "/"],
  ] as const) {
    assert.deepEqual(i2pAddress(text), { host, path }, text);
  }
  for (const text of [
    "",
    "https://site.i2p/",
    "example.com",
    "http://example.com/site.i2p",
    "/a",
    "site.i2p:8080",
    "http://user:secret@site.i2p/",
    "javascript:alert(1)",
    "ftp://site.i2p/",
    "not an address",
    "http://",
  ]) {
    assert.equal(i2pAddress(text), null, text);
  }
  assert.equal(i2pSiteHref("site.i2p", "/a?b"), "http://site.i2p/a?b");
});

test("a title shortens a b32 name alone", () => {
  assert.equal(i2pHostShort("site.i2p"), "site.i2p");
  assert.equal(i2pHostShort(`${B32}.b32.i2p`), i2pB32Short(B32));
});

test("the favourite toggle shows what the daemon has, or was asked for", () => {
  assert.deepEqual(i2pFavoriteToggle(undefined, null), {
    pressed: false,
    disabled: true,
  });
  for (const read of [true, false]) {
    assert.deepEqual(i2pFavoriteToggle(read, null), {
      pressed: read,
      disabled: false,
    });
    for (const taken of [true, false]) {
      assert.deepEqual(i2pFavoriteToggle(read, { favorite: !read, taken }), {
        pressed: !read,
        disabled: !taken,
      });
    }
  }
});

/** `live` with `choice` told of each site whose scripts are read. */
const chosen = (
  live: I2pLive,
  choice: I2pScriptsChoice | null = "ON",
): I2pLive =>
  live.tabs.reduce(
    (live, { asking }) =>
      asking?.choice === "READING"
        ? i2pLiveAsking(live, { kind: "CHOICE", turn: asking.turn, choice })
        : live,
    live,
  );
/** What comes of `change` with the scripts of every site chosen. */
const i2pLive = (live: I2pLive, change: I2pLiveChange): I2pLive =>
  chosen(i2pLiveAsking(live, change));
const after = (live: I2pLive, ...changes: I2pLiveChange[]): I2pLive =>
  changes.reduce((live, change) => i2pLive(live, change), live);
let routes = 0;
/** Weaver's page is shown at another address, on a page of `host` or none. */
const show = (
  host: string | null,
  path = "/",
  follows = false,
): I2pLiveChange => ({
  kind: "SHOW",
  route: `route-${(routes += 1)}`,
  to: host === null ? null : { host, path },
  follows,
});
const activeOf = (live: I2pLive): I2pTab => {
  const tab = i2pActiveTab(live);
  assert.ok(tab);
  return tab;
};
const tabOf = (live: I2pLive, id: number): I2pTab => {
  const tab = live.tabs.find((tab) => tab.id === id);
  assert.ok(tab);
  return tab;
};
const siteOf = (live: I2pLive, id = activeOf(live).id): I2pLiveSite => {
  const { site } = tabOf(live, id);
  assert.ok(site);
  return site;
};
const go = (live: I2pLive, host: string, path = "/"): I2pLive =>
  i2pLive(live, { kind: "GO", tab: activeOf(live).id, host, path });
const answer = (live: I2pLive, pass = "one", id = activeOf(live).id): I2pLive =>
  i2pLive(live, {
    kind: "ANSWERED",
    turn: siteOf(live, id).turn,
    answer: {
      ok: true,
      opened: { host: siteOf(live, id).host, pass, scripts: true },
    },
  });
/** The frame of the active tab loads, and the daemon has it on `page`. */
const load = (
  live: I2pLive,
  page: string | null,
  icon: string | null = null,
  transitions: number | null = null,
): I2pLive => {
  const tab = activeOf(live).id;
  const pass = siteOf(live).opened?.pass ?? "";
  const loaded = i2pLive(live, { kind: "LOADED", tab, pass });
  assert.deepEqual(
    [siteOf(loaded).loading, siteOf(loaded).unread],
    [false, true],
  );
  return i2pLive(loaded, {
    kind: "REPORTED",
    tab,
    pass,
    page,
    icon,
    transitions,
  });
};
/** One tab, which went over `pages` of a site. */
const browsed = (...pages: string[]): I2pLive =>
  pages.reduce(
    (live, page) => load(live, page),
    answer(after(NO_I2P_LIVE, show("a.i2p", pages[0]))),
  );
/** Back or forward in the active tab, once the daemon was asked of the page. */
const move = (live: I2pLive, kind: "BACK" | "FORWARD"): I2pLive =>
  after(live, { kind }, { kind: "REVISITED", tab: activeOf(live).id });
/** What the history of the active tab has, with what it is on marked. */
const history = (live: I2pLive) => {
  const { entries, index, site } = activeOf(live);
  assert.deepEqual([site?.going ?? null, site?.unread ?? false], [null, false]);
  return entries.map((entry, at) => {
    const name =
      entry.kind === "BOOK"
        ? "book"
        : entry.host === "a.i2p"
          ? entry.path
          : entry.host + entry.path;
    return at === index ? `>${name}` : name;
  });
};

test("the browser starts with what its address says", () => {
  const book = after(NO_I2P_LIVE, show(null));
  assert.equal(book.tabs.length, 1);
  assert.deepEqual(activeOf(book).entries, [{ kind: "BOOK" }]);
  assert.equal(activeOf(book).site, null);
  assert.equal(i2pTabAddress(activeOf(book)), "");
  assert.equal(i2pBrowsingTo(book), "/i2p-browsing");
  assert.equal(i2pBrowsingTo(NO_I2P_LIVE), "/i2p-browsing");
  // An address of a tab that is gone, as after a reload, is one to start at.
  for (const follows of [true, false]) {
    const site = after(NO_I2P_LIVE, show("a.i2p", "/x", follows));
    assert.equal(site.tabs.length, 1);
    assert.equal(siteOf(site).from, "/x");
    assert.equal(siteOf(site).loading, true);
    assert.equal(
      i2pBrowsingTo(site),
      i2pBrowsingRoute({ host: "a.i2p", path: "/x" }),
    );
  }
});

test("the tabs go on while other pages are shown", () => {
  const open = browsed("/x", "/y");
  const away = i2pLive(open, { kind: "HIDE" });
  assert.equal(away.route, null);
  assert.equal(away.tabs, open.tabs);
  assert.equal(i2pBrowsingTo(away), "/i2p-browsing/site/a.i2p?path=%2Fy");
  // Its own address, or one that names no site, moves nothing.
  for (const change of [
    show("a.i2p", "/y"),
    show(null),
    show("a.i2p", "/x", true),
  ]) {
    const back = i2pLive(away, change);
    assert.equal(back.tabs, open.tabs);
    assert.notEqual(back.route, null);
  }
  // A link to another page is one to follow, in the tab that is active.
  const linked = after(away, show("a.i2p", "/z"));
  assert.equal(linked.tabs.length, 1);
  assert.equal(siteOf(linked).going?.path, "/z");
  assert.equal(siteOf(after(away, show("b.i2p"))).host, "b.i2p");
});

test("tabs open, close and take turns, up to the most there can be", () => {
  let live = browsed("/x");
  const first = activeOf(live).id;
  live = i2pLive(live, { kind: "OPEN" });
  const second = activeOf(live).id;
  live = i2pLive(live, { kind: "OPEN" });
  const third = activeOf(live).id;
  assert.deepEqual(
    live.tabs.map(({ id, slot }) => [id, slot]),
    [
      [first, 0],
      [second, 1],
      [third, 2],
    ],
  );
  assert.equal(activeOf(live).site, null);
  // The one shown before goes on.
  assert.deepEqual(history(browsedAs(live, first)), [">/x"]);

  // The next takes the place of the one closed, else the one before.
  const middle = after(
    live,
    { kind: "ACTIVATE", tab: second },
    { kind: "CLOSE", tab: second },
  );
  assert.equal(middle.active, third);
  assert.equal(i2pLive(live, { kind: "CLOSE", tab: third }).active, second);
  // Closing another leaves the active one.
  assert.equal(i2pLive(live, { kind: "CLOSE", tab: first }).active, third);
  // The daemon's number of the closed one is free again, its id is not.
  const again = activeOf(i2pLive(middle, { kind: "OPEN" }));
  assert.equal(again.slot, 1);
  assert.ok(again.id > third);
  // The last leaves another on the address book.
  const last = browsed("/x");
  const none = i2pLive(last, { kind: "CLOSE", tab: activeOf(last).id });
  assert.equal(none.tabs.length, 1);
  assert.notEqual(none.active, last.active);
  assert.deepEqual(history(none), [">book"]);
  // None is open once browsing is off.
  const off = i2pLive(live, { kind: "CLOSE_ALL" });
  assert.deepEqual([off.tabs, off.active], [[], null]);
  assert.equal(i2pLive(off, { kind: "BACK" }), off);

  while (live.tabs.length < I2P_TABS_MAX)
    live = i2pLive(live, { kind: "OPEN" });
  assert.deepEqual(
    live.tabs.map(({ slot }) => slot),
    [0, 1, 2, 3, 4, 5, 6, 7],
  );
  assert.equal(i2pLive(live, { kind: "OPEN" }), live);
  // Of tabs that are gone nothing is made.
  for (const change of [
    { kind: "ACTIVATE", tab: 99 },
    { kind: "CLOSE", tab: 99 },
    { kind: "GO", tab: 99, host: "a.i2p", path: "/" },
  ] as const) {
    assert.equal(i2pLive(live, change), live);
  }
});

/** `live` with the tab of `id` active. */
const browsedAs = (live: I2pLive, id: number): I2pLive =>
  i2pLive(live, { kind: "ACTIVATE", tab: id });

test("a tab leads from the address book over sites, and back", () => {
  const book = after(NO_I2P_LIVE, show(null));
  let live = load(answer(go(book, "a.i2p", "/x")), "/x");
  assert.deepEqual(history(live), ["book", ">/x"]);
  live = go(live, "b.i2p", "/y");
  // Another site is another frame, in the same tab.
  assert.equal(live.tabs.length, 1);
  assert.equal(siteOf(live).opened, null);
  live = load(answer(live, "two"), "/y");
  assert.deepEqual(history(live), ["book", "/x", ">b.i2p/y"]);

  live = i2pLive(live, { kind: "BACK" });
  assert.deepEqual([siteOf(live).host, siteOf(live).from], ["a.i2p", "/x"]);
  live = load(answer(live, "three"), "/x");
  assert.deepEqual(history(live), ["book", ">/x", "b.i2p/y"]);
  live = i2pLive(live, { kind: "BACK" });
  assert.deepEqual(history(live), [">book", "/x", "b.i2p/y"]);
  assert.deepEqual(i2pTabMoves(activeOf(live)), { back: false, forward: true });
  assert.equal(i2pLive(live, { kind: "RELOAD" }), live);
  live = load(answer(i2pLive(live, { kind: "FORWARD" }), "four"), "/x");
  assert.deepEqual(history(live), ["book", ">/x", "b.i2p/y"]);
});

test("each tab has a history of its own, and what comes late is its own", () => {
  const one = browsed("/a", "/b");
  const first = activeOf(one).id;
  const live = load(
    answer(go(i2pLive(one, { kind: "OPEN" }), "a.i2p", "/q"), "two"),
    "/q",
  );
  const second = activeOf(live).id;
  assert.deepEqual(history(live), ["book", ">/q"]);
  assert.deepEqual(history(browsedAs(live, first)), ["/a", ">/b"]);
  // A frame that is not shown goes where it is told.
  const led = i2pLive(live, {
    kind: "GO",
    tab: first,
    host: "b.i2p",
    path: "/",
  });
  assert.equal(led.active, second);
  assert.equal(siteOf(led, first).host, "b.i2p");
  assert.equal(siteOf(led, second), siteOf(live, second));
  const held = i2pLive(live, { kind: "HELD", tab: first });
  assert.deepEqual(
    [siteOf(held, first).holds, siteOf(held, first).going?.kind],
    [1, "RETURN"],
  );
  assert.equal(siteOf(held, second), siteOf(live, second));
});

test("a tab loads from when its frame sets out until a page is in", () => {
  const live = i2pLive(browsed("/a"), { kind: "OPEN" });
  // It is not the one shown.
  const tab = live.tabs[0]!.id;
  const loading = (now: I2pLive) => siteOf(now, tab).loading;
  assert.equal(loading(live), false);
  const out = i2pLive(live, { kind: "TRANSITION", tab, pass: "one", count: 1 });
  assert.equal(loading(out), true);
  assert.equal(siteOf(out, tab).loaded, true);
  // One more changes nothing, and nor does that of a pass that is gone.
  assert.deepEqual(
    i2pLive(out, { kind: "TRANSITION", tab, pass: "one", count: 1 }),
    out,
  );
  assert.equal(
    i2pLive(live, { kind: "TRANSITION", tab, pass: "old", count: 1 }),
    live,
  );
  assert.equal(
    loading(i2pLive(out, { kind: "LOADED", tab, pass: "one" })),
    false,
  );
  // A page in without one is fine.
  assert.equal(
    loading(i2pLive(live, { kind: "LOADED", tab, pass: "one" })),
    false,
  );
  // A torrent held leaves no page to wait for.
  assert.equal(loading(i2pLive(out, { kind: "HELD", tab })), false);
  assert.equal(loading(i2pLive(out, { kind: "RETURN", tab })), false);

  const on = browsed("/a", "/b");
  for (const change of [
    { kind: "BACK" },
    { kind: "RELOAD" },
    { kind: "GO", tab: 1, host: "a.i2p", path: "/c" },
    { kind: "GO", tab: 1, host: "b.i2p", path: "/" },
    { kind: "REOPEN", host: "a.i2p" },
  ] as const) {
    assert.equal(siteOf(i2pLive(on, change)).loading, true, change.kind);
  }
});

test("a page left before all of it is in is one to go back to", () => {
  const on = browsed("/a");
  const tab = activeOf(on).id;
  /** The frame sets out for `page`, which begins to arrive and never loads. */
  const arrive = (live: I2pLive, page: string, count: number): I2pLive => {
    const out = after(
      live,
      { kind: "TRANSITION", tab, pass: "one", count },
      { kind: "ARRIVED", tab, pass: "one" },
    );
    assert.deepEqual([siteOf(out).loading, siteOf(out).unread], [true, true]);
    return i2pLive(out, {
      kind: "REPORTED",
      tab,
      pass: "one",
      page,
      icon: null,
      transitions: count,
    });
  };
  const left = arrive(arrive(on, "/b", 1), "/c", 2);
  assert.deepEqual(history(left), ["/a", "/b", ">/c"]);
  // It still waits for the rest of the page, and its load adds none.
  assert.equal(siteOf(left).loading, true);
  assert.deepEqual(history(load(left, "/c")), ["/a", "/b", ">/c"]);
  // That of a pass that is gone tells nothing.
  assert.equal(i2pLive(on, { kind: "ARRIVED", tab, pass: "old" }), on);
});

test("a page told of late is not one that a tab waits for", () => {
  const on = load(browsed("/a"), "/b", null, 3);
  const { id: tab } = activeOf(on);
  const told = (live: I2pLive, count: number) =>
    i2pLive(live, { kind: "TRANSITION", tab, pass: "one", count });
  const report = (live: I2pLive, transitions: number | null) =>
    i2pLive(live, {
      kind: "REPORTED",
      tab,
      pass: "one",
      page: "/c",
      icon: null,
      transitions,
    });
  assert.equal(siteOf(told(on, 2)).loading, false);
  assert.equal(siteOf(told(on, 3)).loading, false);
  const out = told(on, 4);
  assert.equal(siteOf(out).loading, true);

  // Before the daemon has said which page is in, it is not known of which.
  const loaded = i2pLive(on, { kind: "LOADED", tab, pass: "one" });
  const late = told(loaded, 4);
  assert.equal(siteOf(late).loading, false);
  assert.equal(siteOf(report(late, 4)).loading, false);
  assert.equal(siteOf(report(late, null)).loading, false);
  // One more than what it says is of another page.
  assert.equal(siteOf(report(told(late, 5), 4)).loading, true);
  // Another pass counts anew.
  const anew = load(answer(on, "two"), "/b", null, 1);
  assert.equal(
    siteOf(i2pLive(anew, { kind: "TRANSITION", tab, pass: "two", count: 2 }))
      .loading,
    true,
  );
});

test("back and forward on a site wait for the page that was kept", () => {
  const on = load(move(browsed("/a", "/b?c", "/c"), "BACK"), "/b?c");
  const { id: tab } = activeOf(on);
  const asks = (live: I2pLive) => i2pRevisits(siteOf(live));
  assert.equal(asks(on), null);
  assert.equal(asks(i2pLive(on, { kind: "FORWARD" })), "/c");
  const back = i2pLive(on, { kind: "BACK" });
  assert.equal(asks(back), "/a");
  // No other starts meanwhile, and what comes in is not what it leads to.
  assert.deepEqual(i2pTabMoves(activeOf(back)), {
    back: false,
    forward: false,
  });
  assert.equal(i2pLive(back, { kind: "FORWARD" }), back);
  const other = after(
    back,
    { kind: "LOADED", tab, pass: "one" },
    {
      kind: "REPORTED",
      tab,
      pass: "one",
      page: "/x",
      icon: null,
      transitions: 9,
    },
  );
  assert.deepEqual(siteOf(other).going, siteOf(back).going);
  assert.equal(siteOf(other).loading, true);
  const went = i2pLive(back, { kind: "REVISITED", tab });
  assert.equal(asks(went), null);
  assert.equal(siteOf(went).going?.path, "/a");
  assert.deepEqual(history(load(went, "/a")), [">/a", "/b?c", "/c"]);

  // Nothing else asks, and any of it takes the place of a move that waits.
  for (const change of [
    { kind: "RELOAD" },
    { kind: "GO", tab, host: "a.i2p", path: "/a" },
    { kind: "GO", tab, host: "b.i2p", path: "/a" },
    { kind: "REOPEN", host: "a.i2p" },
  ] as const) {
    for (const from of [on, back]) {
      assert.equal(asks(i2pLive(from, change)), null, change.kind);
    }
  }
  // Under another pass there is none kept: its frame starts there.
  const ended = answer(back, "two");
  assert.equal(asks(ended), null);
  assert.equal(siteOf(ended).from, "/a");
  // Nor on another site, or before one is open.
  const across = load(answer(go(on, "b.i2p"), "two"), "/");
  assert.equal(asks(i2pLive(across, { kind: "BACK" })), null);
  const shut = i2pLive(on, { kind: "REOPEN", host: "a.i2p" });
  assert.equal(asks(i2pLive(shut, { kind: "BACK" })), null);
});

test("a tab shows the icon its page names, else the site's own", () => {
  const base = "http://weaver.test/w/";
  const at = (path: string) => i2pSiteFrameUrl(base, "one", "a.i2p", path);
  const icon = (live: I2pLive) => i2pTabIcon(activeOf(live), base);
  assert.equal(icon(after(NO_I2P_LIVE, show(null))), null);
  // Not before a page is in.
  const opening = answer(after(NO_I2P_LIVE, show("a.i2p")));
  assert.equal(icon(opening), null);
  const plain = load(opening, "/");
  assert.equal(icon(plain), at("/favicon.ico"));
  const named = load(plain, "/x", "/i.svg?v=1");
  assert.equal(icon(named), at("/i.svg?v=1"));
  // A page of Weaver's own names none, and takes none away.
  assert.equal(icon(load(named, null)), at("/i.svg?v=1"));
  assert.equal(icon(load(named, "/y")), at("/favicon.ico"));

  const failed = i2pLive(named, {
    kind: "ICON_FAILED",
    tab: activeOf(named).id,
    address: at("/i.svg?v=1"),
  });
  assert.equal(icon(failed), null);
  assert.equal(icon(load(failed, "/z", "/i.svg?v=1")), null);
  assert.equal(icon(load(failed, "/z", "/j.png")), at("/j.png"));
});

test("a tab's history follows its frame", () => {
  assert.deepEqual(history(browsed("/a")), [">/a"]);
  // The first page reported is where it opened, wherever it was sent.
  assert.deepEqual(
    history(load(answer(after(NO_I2P_LIVE, show("a.i2p", "/x"))), "/y")),
    [">/y"],
  );
  let live = browsed("/a", "/b", "/b", "/c");
  assert.deepEqual(history(live), ["/a", "/b", ">/c"]);
  live = load(live, null);
  assert.deepEqual(history(live), ["/a", "/b", ">/c"]);
  assert.deepEqual(i2pTabMoves(activeOf(live)), { back: true, forward: false });

  const back = move(live, "BACK");
  // It is on its way: the page it is on is the last until then.
  assert.equal(i2pTabAddress(activeOf(back)), "a.i2p/b");
  assert.equal(i2pTabPlace(activeOf(back))?.path, "/c");
  const twice = move(back, "BACK");
  assert.deepEqual(siteOf(twice).going, {
    kind: "ENTRY",
    index: 0,
    path: "/a",
    starts: false,
    waits: false,
  });
  assert.deepEqual(i2pTabMoves(activeOf(twice)), {
    back: false,
    forward: true,
  });
  assert.equal(i2pLive(twice, { kind: "BACK" }), twice);
  assert.deepEqual(history(load(twice, "/a")), [">/a", "/b", "/c"]);
  live = load(back, "/b");
  assert.deepEqual(history(live), ["/a", ">/b", "/c"]);
  const forward = load(move(live, "FORWARD"), "/c");
  assert.deepEqual(history(forward), ["/a", "/b", ">/c"]);
  assert.equal(i2pLive(forward, { kind: "FORWARD" }), forward);

  live = load(i2pLive(live, { kind: "RELOAD" }), "/b");
  assert.deepEqual(history(live), ["/a", ">/b", "/c"]);
  // A page that sends it on takes its place.
  assert.deepEqual(history(load(back, "/z")), ["/a", ">/z", "/c"]);
  // Another page drops what was ahead.
  assert.deepEqual(history(load(live, "/d")), ["/a", "/b", ">/d"]);
});

test("the history is bounded, and drops the oldest", () => {
  const pages = Array.from({ length: I2P_PAGES_MAX + 5 }, (_, n) => `/${n}`);
  const { entries, index } = activeOf(browsed(...pages));
  assert.deepEqual(
    entries,
    pages.slice(5).map((path) => ({ kind: "SITE", host: "a.i2p", path })),
  );
  assert.equal(index, I2P_PAGES_MAX - 1);
});

test("an address given is the next page", () => {
  const on = browsed("/a", "/b");
  const to = (path: string) => go(on, "a.i2p", path);
  assert.equal(siteOf(to("/c")).going?.kind, "ADDRESS");
  assert.deepEqual(history(load(to("/c"), "/c")), ["/a", "/b", ">/c"]);
  assert.deepEqual(history(load(to("/c"), "/d")), ["/a", "/b", ">/d"]);
  // One that no page came of is there to be tried again.
  assert.deepEqual(history(load(to("/c"), null)), ["/a", "/b", ">/c"]);
  assert.deepEqual(history(load(to("/b"), "/b")), ["/a", ">/b"]);
});

test("a held torrent takes the frame back to its page", () => {
  const held = (live: I2pLive) =>
    i2pLive(live, { kind: "HELD", tab: activeOf(live).id });
  const on = browsed("/a", "/b");
  const back = held(on);
  // It waits for the daemon to be asked for the page as it kept it, as a
  // step back does: the site is not asked for the page again.
  const to = (path: string) => ({
    kind: "RETURN",
    path,
    starts: false,
    waits: true,
  });
  assert.deepEqual(siteOf(back).going, to("/b"));
  assert.equal(i2pRevisits(siteOf(back)), "/b");
  const asked = i2pLive(back, { kind: "REVISITED", tab: activeOf(back).id });
  assert.equal(i2pRevisits(siteOf(asked)), null);
  assert.deepEqual(siteOf(asked).going, { ...to("/b"), waits: false });
  // The daemon knows of no page while its own is shown.
  assert.deepEqual(history(load(asked, null)), ["/a", ">/b"]);
  assert.deepEqual(history(load(asked, "/b")), ["/a", ">/b"]);
  // The next one does the same.
  assert.deepEqual(siteOf(held(load(asked, "/b"))).going, to("/b"));
  // Where an address or an entry leads to it, the page before is returned to.
  for (const led of [go(on, "a.i2p", "/t"), i2pLive(on, { kind: "BACK" })]) {
    assert.deepEqual(siteOf(held(led)).going, to("/b"));
  }

  // With no page yet it is the front page, which is then where it opened.
  const front = held(answer(after(NO_I2P_LIVE, show("a.i2p", "/t"))));
  assert.deepEqual(siteOf(front).going, to("/"));
  assert.equal(i2pTabPlace(activeOf(front))?.path, "/");
  const sent = i2pLive(front, { kind: "REVISITED", tab: activeOf(front).id });
  assert.deepEqual(history(load(sent, "/")), [">/"]);
  // A page that leads to one itself is left for the front page, and no more.
  const again = held(back);
  assert.deepEqual(siteOf(again).going, to("/"));
  assert.equal(siteOf(held(again)).going, null);
  assert.equal(siteOf(held(again)).loading, false);
  // Before the site is open there is no frame to take back.
  assert.deepEqual(
    siteOf(held(after(NO_I2P_LIVE, show("a.i2p", "/t")))).going?.path,
    "/t",
  );
});

test("a toggle opens each tab on the site again, where it was", () => {
  let live = browsed("/a");
  const first = activeOf(live).id;
  live = load(
    answer(go(i2pLive(live, { kind: "OPEN" }), "a.i2p", "/q"), "two"),
    "/q",
  );
  const second = activeOf(live).id;
  live = load(
    answer(go(i2pLive(live, { kind: "OPEN" }), "b.i2p", "/"), "three"),
    "/",
  );
  const third = activeOf(live).id;
  const reopened = i2pLive(live, { kind: "REOPEN", host: "a.i2p" });
  assert.equal(siteOf(reopened, third), siteOf(live, third));
  const turns = [first, second].map((id) => siteOf(reopened, id).turn);
  assert.notEqual(turns[0], turns[1]);
  for (const [id, page] of [
    [first, "/a"],
    [second, "/q"],
  ] as const) {
    assert.equal(siteOf(reopened, id).opened, null);
    const answered = answer(reopened, `new-${id}`, id);
    assert.equal(siteOf(answered, id).from, page);
    assert.equal(siteOf(answered, id).opened?.pass, `new-${id}`);
  }
});

test("other colours or another theme open every site again once, where it was", () => {
  let live = browsed("/a");
  const first = activeOf(live).id;
  live = load(
    answer(go(i2pLive(live, { kind: "OPEN" }), "b.i2p", "/q"), "two"),
    "/q",
  );
  const second = activeOf(live).id;
  live = i2pLive(live, { kind: "OPEN" });
  const book = activeOf(live);
  assert.deepEqual(live.look, { colors: "REWRITTEN", scheme: "DARK" });
  for (const [change, look] of [
    [
      { kind: "COLORS", colors: "DARK_READER" },
      { colors: "DARK_READER", scheme: "DARK" },
    ],
    [
      { kind: "SCHEME", scheme: "LIGHT" },
      { colors: "DARK_READER", scheme: "LIGHT" },
    ],
  ] as const) {
    const before = live;
    live = i2pLive(live, change);
    assert.deepEqual(live.look, look);
    assert.equal(activeOf(live), book);
    for (const [id, page] of [
      [first, "/a"],
      [second, "/q"],
    ] as const) {
      assert.equal(siteOf(live, id).opened, null);
      assert.notEqual(siteOf(live, id).turn, siteOf(before, id).turn);
      live = answer(live, `${change.kind} ${id}`, id);
      assert.equal(siteOf(live, id).from, page);
    }
    // What it is in already is no change.
    assert.equal(i2pLive(live, change), live);
  }
});

test("the colours of pages are kept by this browser and match the theme at first", () => {
  const kept = new Map<string, string>();
  const storage = () =>
    ({
      getItem: (key: string) => kept.get(key) ?? null,
      setItem: (key: string, value: string) => void kept.set(key, value),
    }) as Storage;
  assert.equal(keptI2pColors(storage), "REWRITTEN");
  for (const colors of ["SITES", "DARK_READER", "REWRITTEN"] as const) {
    keepI2pColors(colors, storage);
    assert.equal(kept.get(I2P_COLORS_KEY), colors);
    assert.equal(keptI2pColors(storage), colors);
  }
  for (const other of ["", "dark", "sites"]) {
    kept.set(I2P_COLORS_KEY, other);
    assert.equal(keptI2pColors(storage), "REWRITTEN");
  }
  const blocked = () => {
    throw new Error("blocked");
  };
  keepI2pColors("SITES", blocked);
  assert.equal(keptI2pColors(blocked), "REWRITTEN");
});

test("pages go to the scheme that Weaver is drawn in", () => {
  const drawn = (ink: string, page: string) =>
    appearanceMessage((color) => (color === "var(--color-wv-fg)" ? ink : page));
  assert.equal(i2pSchemeOf(drawn("#222222", "#f4f1e8")), "LIGHT");
  assert.equal(i2pSchemeOf(drawn("#e6e6e6", "#1a1b1e")), "DARK");
  assert.equal(i2pSchemeOf(null), "DARK");
  for (const colors of ["REWRITTEN", "DARK_READER"] as const) {
    assert.equal(i2pPageBase({ colors, scheme: "DARK" }), "DARK");
    assert.equal(i2pPageBase({ colors, scheme: "LIGHT" }), "WHITE");
  }
  for (const scheme of ["DARK", "LIGHT"] as const) {
    assert.equal(i2pPageBase({ colors: "SITES", scheme }), "WHITE");
  }
});

test("a site opened again is on the page it was on, with its history", () => {
  const on = load(move(browsed("/a", "/b", "/c"), "BACK"), "/b");
  const tab = activeOf(on).id;
  // The same pass leaves the frame as it is.
  assert.deepEqual(answer(on).tabs, on.tabs);

  const ended = answer(on, "two");
  assert.equal(siteOf(ended).from, "/b");
  assert.equal(siteOf(ended).loaded, false);
  assert.equal(siteOf(ended).going?.starts, true);
  assert.deepEqual(history(load(ended, "/b")), ["/a", ">/b", "/c"]);

  const reopened = i2pLive(on, { kind: "REOPEN", host: "a.i2p" });
  // What came of an earlier asking, or a frame that is gone, says nothing.
  const late: I2pLiveChange = {
    kind: "ANSWERED",
    turn: siteOf(on).turn,
    answer: { ok: true, opened: { host: "a.i2p", pass: "one", scripts: true } },
  };
  assert.equal(i2pLive(reopened, late), reopened);
  for (const change of [
    { kind: "LOADED", tab, pass: "one" },
    {
      kind: "REPORTED",
      tab,
      pass: "one",
      page: "/x",
      icon: null,
      transitions: null,
    },
  ] as const) {
    assert.equal(i2pLive(reopened, change), reopened);
  }
  assert.deepEqual(history(load(answer(reopened, "two"), "/b")), [
    "/a",
    ">/b",
    "/c",
  ]);
  // A move made meanwhile is where the next frame starts.
  const moved = answer(i2pLive(reopened, { kind: "FORWARD" }), "two");
  assert.equal(siteOf(moved).from, "/c");
  assert.deepEqual(history(load(moved, "/c")), ["/a", "/b", ">/c"]);
  // A reload asks again, as the pass may have ended.
  const reload = i2pLive(on, { kind: "RELOAD" });
  assert.notEqual(siteOf(reload).turn, siteOf(on).turn);
  assert.equal(siteOf(reload).opened, siteOf(on).opened);
  assert.equal(siteOf(answer(reload)).going, siteOf(reload).going);
  assert.equal(siteOf(answer(reload, "two")).from, "/b");
});

test("no answer takes nothing from the frame shown, and is told", () => {
  const error = { message: "", graphQLErrors: [] };
  const fail = (live: I2pLive) =>
    i2pLive(live, {
      kind: "ANSWERED",
      turn: siteOf(live).turn,
      answer: { ok: false, error },
    });
  const on = browsed("/a");
  assert.deepEqual(siteOf(fail(on)), { ...siteOf(on), error });
  assert.deepEqual(answer(fail(on)).tabs, on.tabs);
  const failed = fail(after(NO_I2P_LIVE, show("a.i2p")));
  const none = siteOf(failed);
  assert.deepEqual(
    [none.opened, none.error, none.loading],
    [null, error, false],
  );
  const again = siteOf(i2pLive(failed, { kind: "RELOAD" }));
  assert.deepEqual([again.error, again.loading], [null, true]);
});

const askingOf = (live: I2pLive, id = activeOf(live).id): I2pAsking => {
  const { asking } = tabOf(live, id);
  assert.ok(asking);
  return asking;
};

test("each way to a site waits for what is chosen for its scripts", () => {
  const book = after(NO_I2P_LIVE, show(null));
  const on = browsed("/a");
  // Back from another site, so that the way forward is to it.
  const ahead = load(
    answer(
      i2pLive(load(answer(go(on, "b.i2p", "/b"), "two"), "/b"), {
        kind: "BACK",
      }),
      "three",
    ),
    "/a",
  );
  const to = { host: "b.i2p", path: "/b" };
  const ways: [string, I2pLive, I2pLiveChange][] = [
    ["address book", book, { kind: "GO", tab: activeOf(book).id, ...to }],
    ["another site", on, { kind: "GO", tab: activeOf(on).id, ...to }],
    ["first shown", NO_I2P_LIVE, show(to.host, to.path)],
    ["shown", on, show(to.host, to.path)],
    ["forward", ahead, { kind: "FORWARD" }],
  ];
  for (const [way, from, change] of ways) {
    const waits = i2pLiveAsking(from, change);
    const { id, site } = activeOf(waits);
    const { turn, choice, host, path } = askingOf(waits);
    assert.equal(site, null, way);
    assert.deepEqual([choice, host, path], ["READING", to.host, to.path], way);
    assert.equal(i2pTabAddress(activeOf(waits)), "b.i2p/b", way);
    assert.equal(i2pTabLoads(activeOf(waits)), true, way);
    // There is no page to wait for yet.
    assert.equal(i2pTabStarts(activeOf(waits)), false, way);
    assert.deepEqual(
      i2pTabMoves(activeOf(waits)),
      { back: false, forward: false },
      way,
    );
    for (const kind of ["BACK", "FORWARD", "RELOAD"] as const) {
      assert.equal(i2pLiveAsking(waits, { kind }), waits, `${way} ${kind}`);
    }
    // One that is chosen, or not told, is left to the daemon.
    for (const told of ["ON", "OFF", null] as const) {
      const open = i2pLiveAsking(waits, { kind: "CHOICE", turn, choice: told });
      assert.equal(activeOf(open).asking, null, way);
      assert.deepEqual([siteOf(open).host, siteOf(open).from], ["b.i2p", "/b"]);
      assert.equal(i2pTabStarts(activeOf(open)), true, way);
    }
    const unasked = i2pLiveAsking(waits, {
      kind: "CHOICE",
      turn,
      choice: "NOT_CHOSEN",
    });
    assert.equal(askingOf(unasked).choice, "NOT_CHOSEN", way);
    assert.equal(activeOf(unasked).site, null, way);
    assert.equal(i2pTabLoads(activeOf(unasked)), false, way);
    // Either answer opens it, where it was to go.
    const open = i2pLiveAsking(unasked, { kind: "REOPEN", host: "b.i2p" });
    assert.equal(activeOf(open).asking, null, way);
    assert.deepEqual([siteOf(open).host, siteOf(open).from], ["b.i2p", "/b"]);
    assert.equal(open.active, id, way);
    // Cancelled, it is on the address book, and is asked about the next time.
    const cancelled = i2pLiveAsking(unasked, { kind: "CANCEL", tab: id });
    assert.deepEqual(
      [activeOf(cancelled).site, activeOf(cancelled).asking],
      [null, null],
    );
    assert.equal(i2pBrowsingTo(cancelled), "/i2p-browsing", way);
    const again = i2pLiveAsking(cancelled, { kind: "GO", tab: id, ...to });
    assert.equal(askingOf(again).choice, "READING", way);
  }
  // Another page of the site it is on is not asked about.
  const same = i2pLiveAsking(on, {
    kind: "GO",
    tab: activeOf(on).id,
    host: "a.i2p",
    path: "/z",
  });
  assert.equal(activeOf(same).asking, null);
});

/** `live` with its active tab asking about the scripts of `host`. */
const askingFor = (live: I2pLive, host: string, path = "/"): I2pLive => {
  const waits = i2pLiveAsking(live, {
    kind: "GO",
    tab: activeOf(live).id,
    host,
    path,
  });
  return chosen(waits, "NOT_CHOSEN");
};

test("a site cancelled leaves its tab on the address book", () => {
  const cancel = (live: I2pLive) =>
    i2pLiveAsking(live, { kind: "CANCEL", tab: activeOf(live).id });
  const book = after(NO_I2P_LIVE, show(null));
  assert.deepEqual(history(cancel(askingFor(book, "b.i2p"))), [">book"]);
  const cancelled = cancel(askingFor(browsed("/a"), "b.i2p"));
  assert.deepEqual(history(cancelled), ["/a", ">book"]);
  // There is nothing to cancel in one that does not ask.
  assert.equal(cancel(cancelled), cancelled);
});

test("scripts set for a site open it in each tab that asks about it", () => {
  let live = askingFor(after(NO_I2P_LIVE, show(null)), "b.i2p", "/x");
  const first = activeOf(live).id;
  live = askingFor(i2pLiveAsking(live, { kind: "OPEN" }), "b.i2p", "/y");
  const second = activeOf(live).id;
  assert.equal(askingOf(live, first).choice, "NOT_CHOSEN");
  const open = i2pLiveAsking(live, { kind: "REOPEN", host: "b.i2p" });
  assert.deepEqual(
    [siteOf(open, first).from, siteOf(open, second).from],
    ["/x", "/y"],
  );
  assert.notEqual(siteOf(open, first).turn, siteOf(open, second).turn);
  // Of another site, neither.
  assert.deepEqual(
    i2pLiveAsking(live, { kind: "REOPEN", host: "c.i2p" }).tabs,
    live.tabs,
  );
  // One that is cancelled or closed leaves the other asking.
  for (const kind of ["CANCEL", "CLOSE"] as const) {
    const left = i2pLiveAsking(live, { kind, tab: second });
    assert.equal(tabOf(left, first), tabOf(live, first), kind);
  }
});

test("what is chosen is of the asking that is under way", () => {
  const book = after(NO_I2P_LIVE, show(null));
  const tab = activeOf(book).id;
  const one = i2pLiveAsking(book, {
    kind: "GO",
    tab,
    host: "b.i2p",
    path: "/",
  });
  const two = i2pLiveAsking(one, { kind: "GO", tab, host: "c.i2p", path: "/" });
  const { turn } = askingOf(one);
  assert.notEqual(turn, askingOf(two).turn);
  assert.equal(i2pLiveAsking(two, { kind: "CHOICE", turn, choice: "ON" }), two);
  for (const choice of ["ON", "OFF", "NOT_CHOSEN"]) {
    assert.equal(i2pScriptsChoice(choice), choice);
  }
  for (const value of ["on", "toString", "", null, undefined, true]) {
    assert.equal(i2pScriptsChoice(value), null, String(value));
  }
});

test("a site refused for want of a choice asks for it", () => {
  const refusal = (code: string, reason?: string) => ({
    message: "",
    graphQLErrors: [{ message: "", extensions: { code, reason } }],
  });
  const reason = "I2P_SITE_SCRIPTS_NOT_CHOSEN";
  const unchosen = refusal("CONFLICT", reason);
  assert.equal(needsI2pScriptsChoice(unchosen), true);
  for (const other of [
    refusal("CONFLICT"),
    refusal("CONFLICT", "OTHER"),
    refusal("INVALID_INPUT", reason),
    { message: reason, graphQLErrors: [] },
  ]) {
    assert.equal(needsI2pScriptsChoice(other), false, JSON.stringify(other));
  }
  const refuse = (live: I2pLive, error = unchosen) =>
    i2pLiveAsking(live, {
      kind: "ANSWERED",
      turn: siteOf(live).turn,
      answer: { ok: false, error },
    });
  const cancel = (live: I2pLive) =>
    i2pLiveAsking(live, { kind: "CANCEL", tab: activeOf(live).id });

  // One that no page was in of is no entry.
  const book = after(NO_I2P_LIVE, show(null));
  const fresh = refuse(go(book, "a.i2p", "/x"));
  assert.deepEqual(
    [askingOf(fresh).choice, askingOf(fresh).path],
    ["NOT_CHOSEN", "/x"],
  );
  assert.deepEqual(history(cancel(fresh)), [">book"]);
  const open = i2pLiveAsking(fresh, { kind: "REOPEN", host: "a.i2p" });
  assert.deepEqual(history(load(answer(open), "/x")), ["book", ">/x"]);

  // One that was on a page asks to open where it was, or was going.
  const on = browsed("/a", "/b");
  const again = refuse(i2pLive(on, { kind: "REOPEN", host: "a.i2p" }));
  assert.equal(askingOf(again).path, "/b");
  assert.deepEqual(history(cancel(again)), ["/a", "/b", ">book"]);
  const back = refuse(
    i2pLive(i2pLive(on, { kind: "REOPEN", host: "a.i2p" }), { kind: "BACK" }),
  );
  assert.equal(askingOf(back).path, "/a");
  const given = refuse(
    go(i2pLive(on, { kind: "REOPEN", host: "a.i2p" }), "a.i2p", "/c"),
  );
  assert.equal(askingOf(given).path, "/c");

  // Any other refusal is told, and asks nothing.
  const other = refuse(go(book, "a.i2p", "/x"), refusal("CONFLICT"));
  assert.equal(activeOf(other).asking, null);
  assert.notEqual(siteOf(other).error, null);
});

/** What each code is that a method of `source` words an enum's cases by. */
const codesOf = (path: string, owner: string): string[] => {
  const source = readFileSync(new URL(path, import.meta.url), "utf8");
  const from = source.indexOf(`impl ${owner} {`);
  assert.notEqual(from, -1, owner);
  const worded = source.slice(source.indexOf("fn as_str(", from));
  const body = worded.slice(0, worded.indexOf("\n    }\n"));
  return [...body.matchAll(/=> "([a-z0-9_]+)"/g)].map(([, code]) => code!);
};

test("every code of a page that failed has a heading", () => {
  const refusals = codesOf(
    "../../../engines/weaver-tunnel/src/i2p/proxy.rs",
    "Refusal",
  );
  const failures = codesOf(
    "../../../server/app/weaver/src/http/i2p_site.rs",
    "Failed",
  );
  assert.ok(refusals.includes("timed_out"));
  assert.ok(failures.includes("torrent_too_large"));
  const headed = (code: string) => i2pSiteFailureKey(i2pSiteFailure(code));
  for (const code of [...refusals, ...failures]) {
    assert.notEqual(i2pSiteFailure(code), "OTHER", code);
    assert.ok(nextEn[headed(code)], code);
  }
  const heading = (key: string) => `next.i2p.browsing.${key}`;
  for (const [code, key] of [
    ["timed_out", "siteTimedOut"],
    ["unreachable", "siteUnreachable"],
    ["unknown_name", "siteUnknown"],
    ["route_down", "routeDown"],
    ["bad_answer", "siteUnreadable"],
    ["full", "browsingBusy"],
    ["too_many_failures", "browsingBusy"],
    ["torrent_too_large", "torrentTooLarge"],
    ["not_a_torrent", "torrentUnreadable"],
    ["other_device", "siteFailed"],
    ["login", "siteFailed"],
    ["malformed", "siteFailed"],
    ["not_proxied", "siteFailed"],
    ["scheme", "siteFailed"],
    ["off_i2p", "siteFailed"],
    ["ended", "siteFailed"],
  ] as const) {
    assert.equal(headed(code), heading(key), code);
  }
  for (const code of ["new_code", "toString", "", 7, null, undefined]) {
    assert.equal(i2pSiteFailure(code), "OTHER", String(code));
  }
  assert.equal(i2pSiteFailureKey("OTHER"), heading("siteFailed"));

  const frame = {};
  for (const [message, reason] of [
    [{ kind: "failed", reason: "timed_out" }, "TIMED_OUT"],
    [{ kind: "failed" }, "OTHER"],
  ] as const) {
    const said = { kind: "FAILED", reason };
    assert.deepEqual(i2pSiteSaid(frame, frame, message), said);
    assert.equal(i2pSiteSaid({}, frame, message), null);
  }
});

const fail = (live: I2pLive, tab = activeOf(live).id): I2pLive =>
  i2pLive(live, { kind: "FAILED", tab, reason: "TIMED_OUT" });

test("a tab tells why a page failed until it goes on", () => {
  const on = browsed("/a", "/b");
  const tab = activeOf(on).id;
  const out = i2pLive(on, {
    kind: "TRANSITION",
    tab,
    pass: "one",
    count: 1,
  });
  const failed = fail(out);
  assert.equal(siteOf(failed).failed?.reason, "TIMED_OUT");
  assert.equal(i2pTabLoads(activeOf(failed)), false);
  assert.equal(i2pSiteShows(siteOf(failed)), false);
  // The page that told so comes in after it, and is the one it is on.
  const told = load(failed, "/c", "/c.png");
  assert.equal(siteOf(told).failed?.reason, "TIMED_OUT");
  assert.equal(siteOf(told).icon, null);
  assert.equal(i2pTabAddress(activeOf(told)), "a.i2p/c");
  assert.deepEqual(history(told), ["/a", "/b", ">/c"]);
  // The answer to an asking made on being shown again changes nothing.
  assert.equal(siteOf(answer(told)).failed?.reason, "TIMED_OUT");

  for (const change of [
    { kind: "RELOAD" },
    { kind: "BACK" },
    { kind: "GO", tab, host: "a.i2p", path: "/c" },
    { kind: "GO", tab, host: "a.i2p", path: "/d" },
    { kind: "GO", tab, host: "b.i2p", path: "/" },
    { kind: "REOPEN", host: "a.i2p" },
    { kind: "LOADED", tab, pass: "one" },
  ] as const) {
    assert.equal(siteOf(i2pLive(told, change)).failed, null, change.kind);
  }
  assert.equal(siteOf(answer(told, "two")).failed, null);
  // Until the site's own page is in, nothing of the failed one is shown.
  const again = i2pLive(told, { kind: "RELOAD" });
  assert.equal(i2pSiteShows(siteOf(again)), false);
  assert.equal(i2pTabStarts(activeOf(again)), true);
  const back = load(again, "/c");
  assert.equal(i2pSiteShows(siteOf(back)), true);
  assert.deepEqual(history(back), ["/a", "/b", ">/c"]);

  // One told while a move waits is not of what the move leads to.
  const waits = i2pLive(on, { kind: "BACK" });
  assert.equal(fail(waits), waits);
  // Nor is there any on the address book.
  const book = after(NO_I2P_LIVE, show(null));
  assert.equal(fail(book), book);
});

test("other colours leave a tab asking, and try a failed page again", () => {
  const other = { kind: "COLORS", colors: "SITES" } as const;
  const light = { kind: "SCHEME", scheme: "LIGHT" } as const;
  const failed = load(fail(browsed("/a")), "/a");
  const first = activeOf(failed).id;
  assert.equal(i2pTabColors(failed, activeOf(failed)), "REWRITTEN");
  const beside = i2pLiveAsking(failed, { kind: "OPEN" });
  // The address book can change them for the site of another tab.
  assert.equal(i2pTabColors(beside, activeOf(beside)), "REWRITTEN");
  const live = askingFor(beside, "b.i2p", "/x");
  assert.equal(i2pTabColors(live, activeOf(live)), null);
  for (const change of [other, light]) {
    const next = i2pLiveAsking(live, change);
    assert.equal(activeOf(next), activeOf(live), change.kind);
    // One the daemon has a choice for is opened, not asked about.
    const { asking, site } = tabOf(next, first);
    assert.equal(asking, null, change.kind);
    assert.ok(site);
    assert.deepEqual(
      [site.failed, site.opened, site.loading],
      [null, null, true],
      change.kind,
    );
    assert.equal(i2pTabStarts(tabOf(next, first)), true, change.kind);
  }
  const alone = askingFor(after(NO_I2P_LIVE, show(null)), "b.i2p");
  const next = i2pLiveAsking(alone, other);
  assert.equal(next.tabs, alone.tabs);
  assert.equal(next.look.colors, "SITES");
  const book = after(NO_I2P_LIVE, show(null));
  assert.equal(i2pTabColors(book, activeOf(book)), null);
});

test("a tab that is not shown keeps why its page failed", () => {
  const one = answer(after(NO_I2P_LIVE, show("a.i2p", "/a")));
  const first = activeOf(one).id;
  const live = i2pLive(one, { kind: "OPEN" });
  assert.equal(i2pTabStarts(tabOf(live, first)), true);
  const failed = fail(live, first);
  assert.equal(failed.active, live.active);
  assert.equal(siteOf(failed, first).failed?.reason, "TIMED_OUT");
  assert.equal(i2pTabStarts(tabOf(failed, first)), false);
  assert.equal(activeOf(failed), activeOf(live));
  assert.equal(
    siteOf(browsedAs(failed, first)).failed,
    siteOf(failed, first).failed,
  );
});

test("a tab waits in full for the first page of each site alone", () => {
  const starts = (live: I2pLive) => i2pTabStarts(activeOf(live));
  assert.equal(starts(after(NO_I2P_LIVE, show(null))), false);
  const fresh = after(NO_I2P_LIVE, show("a.i2p", "/a"));
  assert.equal(starts(fresh), true);
  const opened = answer(fresh);
  assert.equal(starts(opened), true);
  const on = load(opened, "/a");
  assert.equal(starts(on), false);
  // Later pages are waited for with the one before in sight.
  const tab = activeOf(on).id;
  for (const change of [
    { kind: "TRANSITION", tab, pass: "one", count: 1 },
    { kind: "RELOAD" },
    { kind: "GO", tab, host: "a.i2p", path: "/b" },
  ] as const) {
    const later = i2pLive(on, change);
    assert.equal(i2pTabLoads(activeOf(later)), true, change.kind);
    assert.equal(starts(later), false, change.kind);
    assert.equal(i2pSiteShows(siteOf(later)), true, change.kind);
  }
  assert.equal(starts(go(on, "b.i2p")), true);
  // What failed first is no page, so the next is still the first.
  const failed = load(fail(opened), "/a");
  assert.equal(starts(failed), false);
  assert.equal(starts(i2pLive(failed, { kind: "RELOAD" })), true);
  // A torrent held leaves none to wait for, and no page of the site's.
  const held = i2pLive(opened, { kind: "HELD", tab });
  assert.equal(starts(held), false);
  assert.equal(
    i2pSiteShows(siteOf(i2pLive(held, { kind: "LOADED", tab, pass: "one" }))),
    false,
  );
});
