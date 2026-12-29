// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import test from "node:test";
import assert from "node:assert/strict";
import {
  appendProxy,
  chainHopProfiles,
  ladderEnd,
  mixesI2p,
  moveProxy,
  directRouting,
  proxyLabel,
  proxyLabels,
  routeOffers,
  rungEnd,
  withChainHop,
} from "../src/lib/proxies.ts";
import type {
  ConsumerKind,
  NetworkRoute,
  Rung,
} from "../src/lib/networking.ts";

test("first proxy blocks direct fallback, subsequent additions preserve the explicit choice", () => {
  const first = appendProxy(directRouting, 3);
  assert.deepEqual(first, { proxyIds: [3], allowDirect: false });
  assert.deepEqual(appendProxy({ ...first, allowDirect: true }, 7), {
    proxyIds: [3, 7],
    allowDirect: true,
  });
  assert.deepEqual(directRouting, { proxyIds: [], allowDirect: true });
});
test("ladder enforces eight distinct alternatives without changing order", () => {
  let policy = directRouting;
  for (let id = 1; id <= 10; id++) policy = appendProxy(policy, id);
  assert.deepEqual(policy.proxyIds, [1, 2, 3, 4, 5, 6, 7, 8]);
  assert.equal(appendProxy(policy, 2), policy);
  assert.equal(policy.allowDirect, false);
});
test("moving a proxy changes priority and preserves blocked/direct policy", () => {
  const policy = { proxyIds: [1, 2, 3], allowDirect: false };
  assert.deepEqual(moveProxy(policy, 2, -1), {
    proxyIds: [1, 3, 2],
    allowDirect: false,
  });
  assert.equal(moveProxy(policy, 0, -1), policy);
  assert.equal(moveProxy(policy, 2, 1), policy);
  assert.deepEqual(policy.proxyIds, [1, 2, 3]);
});
test("every API profile type has its settings label", () => {
  assert.deepEqual(proxyLabels, {
    HTTP_CONNECT: "HTTP CONNECT",
    HTTP3_CONNECT: "HTTP/3 CONNECT",
    SOCKS5: "SOCKS5",
    SSH: "SSH",
    WIRE_GUARD: "WireGuard",
    I2P: "I2P",
  });
});
test("a later chain hop offers WireGuard only on a WireGuard hop and never HTTP/3", () => {
  const profiles = [
    { id: 1, kind: "WIRE_GUARD" as const },
    { id: 2, kind: "WIRE_GUARD" as const },
    { id: 3, kind: "SOCKS5" as const },
    { id: 4, kind: "HTTP3_CONNECT" as const },
  ];
  const ids = (list: { id: number }[]) => list.map((profile) => profile.id);
  assert.deepEqual(ids(chainHopProfiles(profiles, [], 0)), [1, 2, 3, 4]);
  assert.deepEqual(ids(chainHopProfiles(profiles, [1], 1)), [2, 3]);
  assert.deepEqual(ids(chainHopProfiles(profiles, [3], 1)), []);
  assert.deepEqual(ids(chainHopProfiles(profiles, [4], 1)), [3]);
  // A saved stack keeps its later WireGuard hop selectable.
  assert.deepEqual(ids(chainHopProfiles(profiles, [1, 2], 1)), [2, 3]);
  assert.deepEqual(ids(chainHopProfiles(profiles, [1, 2, 3], 2)), [3]);
});
test("a chain hop never offers a proxy the chain or its ladder already uses", () => {
  const profiles = [
    { id: 1, kind: "WIRE_GUARD" as const },
    { id: 2, kind: "WIRE_GUARD" as const },
    { id: 3, kind: "SOCKS5" as const },
    { id: 5, kind: "SSH" as const },
  ];
  const ids = (list: { id: number }[]) => list.map((profile) => profile.id);
  // The first hop gives up what a later hop holds, and each keeps its own choice listed.
  assert.deepEqual(ids(chainHopProfiles(profiles, [1, 3], 0)), [1, 2, 5]);
  assert.deepEqual(ids(chainHopProfiles(profiles, [1, 3], 1)), [2, 3, 5]);
  assert.deepEqual(ids(chainHopProfiles(profiles, [1, 3], 2)), [5]);
  // Nothing rides SSH but a proxy that needs no UDP.
  assert.deepEqual(ids(chainHopProfiles(profiles, [5], 1)), [3]);
  // Another rung's proxy, or a pool's member, is the ladder's already.
  assert.deepEqual(
    ids(chainHopProfiles(profiles, [1], 1, { taken: new Set([2, 5]) })),
    [3],
  );
  assert.deepEqual(
    ids(chainHopProfiles(profiles, [], 0, { taken: new Set([1]) })),
    [2, 3, 5],
  );
});
test("changing a chain hop keeps the hops above it only while they can still follow", () => {
  const profiles = [
    { id: 1, kind: "WIRE_GUARD" as const },
    { id: 2, kind: "WIRE_GUARD" as const },
    { id: 3, kind: "SOCKS5" as const },
    { id: 5, kind: "SSH" as const },
  ];
  assert.deepEqual(withChainHop(profiles, [], 0, 1), [1]);
  assert.deepEqual(withChainHop(profiles, [1], 1, 2), [1, 2]);
  // WireGuard no longer rides once the hop beneath it is SSH, and what sat on it goes too.
  assert.deepEqual(withChainHop(profiles, [1, 2, 3], 0, 5), [5]);
  assert.deepEqual(withChainHop(profiles, [1, 3, 5], 0, 2), [2, 3, 5]);
  // A hop picked again further down is not kept above.
  assert.deepEqual(withChainHop(profiles, [1, 3], 0, 3), [3]);
  // Taking a hop out moves the ones above it down, where they still fit.
  assert.deepEqual(withChainHop(profiles, [1, 3, 5], 1, null), [1, 5]);
  assert.deepEqual(withChainHop(profiles, [5, 3, 1], 0, null), [3]);
  assert.deepEqual(withChainHop(profiles, [1, 3], 1, null), [1]);
});
test("an I2P proxy ends a chain: it may follow any hop, and nothing follows it", () => {
  const profiles = [
    { id: 1, kind: "WIRE_GUARD" as const },
    { id: 3, kind: "SOCKS5" as const },
    { id: 5, kind: "SSH" as const },
    { id: 8, kind: "I2P" as const },
    { id: 9, kind: "I2P" as const },
  ];
  const ids = (list: { id: number }[]) => list.map((profile) => profile.id);
  assert.deepEqual(ids(chainHopProfiles(profiles, [], 0)), [1, 3, 5, 8, 9]);
  assert.deepEqual(ids(chainHopProfiles(profiles, [1], 1)), [3, 5, 8, 9]);
  assert.deepEqual(ids(chainHopProfiles(profiles, [5], 1)), [3, 8, 9]);
  assert.deepEqual(ids(chainHopProfiles(profiles, [3, 5], 2)), [8, 9]);
  assert.deepEqual(ids(chainHopProfiles(profiles, [8], 1)), []);
  assert.deepEqual(ids(chainHopProfiles(profiles, [3, 8], 2)), []);
  // Putting I2P under a hop cuts the chain there.
  assert.deepEqual(withChainHop(profiles, [3, 5], 0, 8), [8]);
  assert.deepEqual(withChainHop(profiles, [1, 3, 8], 1, 5), [1, 5, 8]);
});
test("only a route that may reach I2P is offered an I2P proxy or pool", () => {
  const items = [
    { id: 1, kind: "SOCKS5" as const },
    { id: 8, kind: "I2P" as const },
    { id: 3, kind: "WIRE_GUARD" as const },
  ];
  const ids = (list: { id: number }[]) => list.map((item) => item.id);
  const reaches: Record<ConsumerKind, boolean> = {
    SERVER: false,
    SERVER_POSTING: false,
    RSS: true,
    OUTBOUND: false,
    SIGN_IN: false,
    CROSS_SEED_SEARCH: true,
    I2P_BROWSING: true,
    SHARE: false,
    SHARE_DISCOVERY: false,
    TORRENT_DEFAULT: true,
    TORRENT_CATEGORY: true,
    TORRENT_TRACKER: true,
  };
  for (const [kind, i2p] of Object.entries(reaches))
    assert.deepEqual(
      ids(routeOffers(items, kind as ConsumerKind)),
      i2p ? [1, 8, 3] : [1, 3],
      kind,
    );
});

test("a route that reaches I2P is offered nothing else", () => {
  const profiles = [
    { id: 1, kind: "SOCKS5" as const },
    { id: 2, kind: "SOCKS5" as const },
    { id: 8, kind: "I2P" as const },
    { id: 9, kind: "I2P" as const },
  ];
  const pools = [
    { id: 20, kind: "SOCKS5" as const },
    { id: 21, kind: "I2P" as const },
  ];
  const rung = (kind: Rung["kind"], target: number | number[]): Rung => ({
    kind,
    proxyId: kind === "PROXY" ? (target as number) : null,
    poolId: kind === "POOL" ? (target as number) : null,
    chainIds: kind === "CHAIN" ? (target as number[]) : [],
  });
  assert.equal(rungEnd(rung("PROXY", 8), profiles, pools), "I2P");
  assert.equal(rungEnd(rung("POOL", 20), profiles, pools), "CLEAR");
  assert.equal(rungEnd(rung("CHAIN", [1, 9]), profiles, pools), "I2P");
  assert.equal(rungEnd(rung("PROXY", 5), profiles, pools), null);

  const i2pLadder = [rung("POOL", 21), rung("PROXY", 1)];
  assert.equal(ladderEnd(i2pLadder, 1, false, profiles, pools), "I2P");
  assert.equal(ladderEnd(i2pLadder, 0, false, profiles, pools), "CLEAR");
  assert.equal(ladderEnd(i2pLadder, 0, true, profiles, pools), "CLEAR");
  assert.equal(ladderEnd([rung("PROXY", 8)], 0, false, profiles, pools), null);

  // A chain beside I2P must end in I2P: its third hop is I2P only.
  assert.deepEqual(
    chainHopProfiles(profiles, [1, 2], 2, { end: "I2P" }).map((p) => p.id),
    [8, 9],
  );
  assert.deepEqual(
    chainHopProfiles(profiles, [1], 1, { end: "I2P" }).map((p) => p.id),
    [2, 8, 9],
  );
  // A chain beside the clearnet holds no I2P hop.
  assert.deepEqual(
    chainHopProfiles(profiles, [1], 1, { end: "CLEAR" }).map((p) => p.id),
    [2],
  );

  const route = (rungs: Rung[], directFallback: boolean): NetworkRoute => ({
    failover: "REDISTRIBUTE",
    legs: [
      {
        egressId: 0,
        weight: 100,
        path: { kind: "LADDER", rungs, directFallback },
      },
    ],
  });
  assert.equal(
    mixesI2p(
      route([rung("PROXY", 8), rung("POOL", 21)], false),
      profiles,
      pools,
    ),
    false,
  );
  assert.equal(
    mixesI2p(route([rung("PROXY", 1)], true), profiles, pools),
    false,
  );
  assert.equal(
    mixesI2p(route([rung("PROXY", 8)], true), profiles, pools),
    true,
  );
  assert.equal(mixesI2p(route(i2pLadder, false), profiles, pools), true);
  assert.equal(
    mixesI2p(
      route([rung("CHAIN", [8, 1]), rung("PROXY", 9)], false),
      profiles,
      pools,
    ),
    true,
  );
});

test("an I2P proxy is shown with the router it uses, a pool by its kind alone", () => {
  const t = (key: string) => key.replace("next.proxies.i2pMode", "");
  assert.equal(
    proxyLabel(t, { kind: "I2P", i2pMode: "EXTERNAL" }),
    "I2P · External",
  );
  assert.equal(
    proxyLabel(t, { kind: "I2P", i2pMode: "BUILT_IN" }),
    "I2P · BuiltIn",
  );
  assert.equal(proxyLabel(t, { kind: "I2P" }), "I2P");
  assert.equal(proxyLabel(t, { kind: "SOCKS5", i2pMode: null }), "SOCKS5");
});
