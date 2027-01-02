// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  allocation,
  blockedRoute,
  directLeg,
  routeInput,
  routeProblem,
  routeTargets,
  testedPlan,
  adjustWeight,
  appendLeg,
  removeLeg,
  torrentRouteFault,
  zoneText,
  type NetworkRoute,
  type Rung,
} from "../src/lib/networking.ts";
import {
  blockedRouting,
  policyAsRoute,
  routeFields,
} from "../src/lib/proxies.ts";

test("apportionment uses largest remainders with stable positional ties", () => {
  assert.deepEqual(allocation([60, 30, 10], 50), [30, 15, 5]);
  assert.deepEqual(allocation([60, 30, 0], 50), [33, 17, 0]);
  assert.deepEqual(allocation([1, 1, 1], 2), [1, 1, 0]);
  for (let a = 1; a < 100; a++)
    for (let cap = 0; cap < 20; cap++) {
      const targets = allocation([a, 100 - a], cap);
      assert.equal(
        targets.reduce((a, b) => a + b, 0),
        cap,
      );
    }
});
test("full route serialization preserves pools chains egress and failover without output-only fields", () => {
  const route = {
    failover: "HOLD" as const,
    legs: [
      {
        egressId: 7,
        weight: 100,
        path: {
          kind: "LADDER" as const,
          directFallback: false,
          rungs: [
            { kind: "POOL" as const, proxyId: null, poolId: 5, chainIds: [] },
            {
              kind: "CHAIN" as const,
              proxyId: null,
              poolId: null,
              chainIds: [1, 2],
            },
          ],
        },
      },
    ],
  };
  assert.deepEqual(routeInput(route), {
    failover: "HOLD",
    legs: [
      {
        egressId: 7,
        weight: 100,
        path: {
          ladder: {
            directFallback: false,
            rungs: [{ pool: 5 }, { chain: [1, 2] }],
          },
        },
      },
    ],
  });
  assert.equal(routeProblem(route), null);
});
test("legacy direct and blocked routes preserve their meaning", () => {
  assert.deepEqual(policyAsRoute({ proxyIds: [], allowDirect: true }).legs, [
    directLeg(),
  ]);
  assert.equal(policyAsRoute(blockedRouting).legs[0]!.path.kind, "LADDER");
  // A route cannot say that nothing leaves, so a blocked one is named the older way, however it was read.
  assert.deepEqual(routeFields(blockedRouting), {
    routing: { proxyIds: [], allowDirect: false },
  });
  assert.deepEqual(
    routeFields({ ...blockedRouting, ...policyAsRoute(blockedRouting) }),
    { routing: { proxyIds: [], allowDirect: false } },
  );
  assert.deepEqual(routeFields({ proxyIds: [4], allowDirect: true }), {
    route: {
      failover: "REDISTRIBUTE",
      legs: [
        {
          egressId: 0,
          weight: 100,
          path: { ladder: { directFallback: true, rungs: [{ proxy: 4 }] } },
        },
      ],
    },
  });
  assert.ok(
    routeProblem({
      legs: [{ ...directLeg(), weight: 99 }],
      failover: "REDISTRIBUTE",
    }),
  );
});

test("a path with nothing on it is blocked, not down", () => {
  const closed: NetworkRoute = {
    failover: "REDISTRIBUTE",
    legs: [
      {
        ...directLeg(),
        path: { kind: "LADDER", rungs: [], directFallback: false },
      },
    ],
  };
  const none = {
    downLegs: [],
    downRungs: [],
    downProxies: [],
    downEgresses: [],
  };
  assert.equal(blockedRoute(closed), true);
  assert.deepEqual(testedPlan(closed, none, []).legDown, [false]);
  const mixed = { ...closed, legs: [...closed.legs, directLeg()] };
  assert.equal(blockedRoute(mixed), false);
  assert.equal(blockedRoute({ ...closed, legs: [] }), false);
  const proxied: NetworkRoute = {
    failover: "REDISTRIBUTE",
    legs: [
      {
        ...directLeg(),
        path: {
          kind: "LADDER",
          rungs: [{ kind: "PROXY", proxyId: 1, poolId: null, chainIds: [] }],
          directFallback: false,
        },
      },
    ],
  };
  assert.deepEqual(
    testedPlan(proxied, { ...none, downProxies: [1] }, []).legDown,
    [true],
  );
});

test("health vectors preserve caps and Hold ceilings", () => {
  for (const weights of [[60, 30, 10], [34, 33, 33], [1, 99], [100]])
    for (let cap = 0; cap <= 50; cap++)
      for (let mask = 0; mask < 1 << weights.length; mask++) {
        const legs = weights.map((weight) => ({ ...directLeg(), weight }));
        const down = new Set(
          weights.flatMap((_, i) => (mask & (1 << i) ? [i] : [])),
        );
        const hold = routeTargets({ legs, failover: "HOLD" }, cap, down),
          baseline = allocation(weights, cap);
        assert.ok(hold.every((n, i) => n <= baseline[i]));
        assert.ok(hold.reduce((a, b) => a + b, 0) <= cap);
        const redistributed = routeTargets(
          { legs, failover: "REDISTRIBUTE" },
          cap,
          down,
        );
        assert.equal(
          redistributed.reduce((a, b) => a + b, 0),
          down.size === weights.length ? 0 : cap,
        );
        for (const i of down) {
          assert.equal(hold[i], 0);
          assert.equal(redistributed[i], 0);
        }
      }
});
test("weight editing adding and removing preserve integer shares", () => {
  let legs = [directLeg()];
  for (let i = 0; i < 7; i++) legs = appendLeg(legs);
  assert.equal(legs.length, 8);
  for (let i = 0; i < legs.length; i++)
    for (const value of [-20, 1, 33.3, 80, 200]) {
      legs = adjustWeight(legs, i, value);
      assert.equal(
        legs.reduce((n, l) => n + l.weight, 0),
        100,
      );
      assert.ok(legs.every((l) => Number.isInteger(l.weight) && l.weight > 0));
    }
  while (legs.length > 1) legs = removeLeg(legs, legs.length - 1);
  assert.equal(legs[0].weight, 100);
});

test("a ladder that repeats a proxy, or a leg on a disabled egress, cannot be saved", () => {
  const ladder = (
    rungs: {
      kind: "PROXY" | "POOL" | "CHAIN";
      proxyId: number | null;
      poolId: number | null;
      chainIds: number[];
    }[],
  ) => ({
    failover: "HOLD" as const,
    legs: [
      {
        egressId: 7,
        weight: 100,
        path: { kind: "LADDER" as const, directFallback: false, rungs },
      },
    ],
  });
  const pools = [
    {
      id: 5,
      name: "pool",
      kind: "SOCKS5" as const,
      memberIds: [1, 2],
      enabled: true,
    },
  ];
  const viaPool = ladder([
    { kind: "PROXY", proxyId: 2, poolId: null, chainIds: [] },
    { kind: "POOL", proxyId: null, poolId: 5, chainIds: [] },
  ]);
  assert.equal(routeProblem(viaPool, { pools }), "proxyRepeated");
  assert.equal(
    routeProblem(
      ladder([
        { kind: "PROXY", proxyId: 3, poolId: null, chainIds: [] },
        { kind: "CHAIN", proxyId: null, poolId: null, chainIds: [4, 3] },
      ]),
    ),
    "proxyRepeated",
  );
  assert.equal(
    routeProblem(
      ladder([
        { kind: "PROXY", proxyId: 3, poolId: null, chainIds: [] },
        { kind: "POOL", proxyId: null, poolId: 5, chainIds: [] },
      ]),
      { pools },
    ),
    null,
  );
  const egress = (enabled: boolean) => [
    {
      id: 7,
      name: "e",
      bindingKind: "INTERFACE" as const,
      interfaceName: "e0",
      sourceAddress: null,
      enabled,
      downloadBps: null,
      uploadBps: null,
      health: "UP",
      reason: null,
    },
  ];
  const direct = {
    failover: "HOLD" as const,
    legs: [{ ...directLeg(), egressId: 7 }],
  };
  assert.equal(
    routeProblem(direct, { egresses: egress(false) }),
    "egressDisabled",
  );
  assert.equal(routeProblem(direct, { egresses: egress(true) }), null);
});

test("a torrent route is one leg with one exit", () => {
  const pools = [
    {
      id: 5,
      name: "pool",
      kind: "SOCKS5" as const,
      memberIds: [1, 2],
      enabled: true,
    },
  ];
  const proxy = (proxyId: number) => ({
    kind: "PROXY" as const,
    proxyId,
    poolId: null,
    chainIds: [],
  });
  const ladder = (rungs: Rung[], directFallback = false): NetworkRoute => ({
    failover: "HOLD",
    legs: [
      {
        egressId: 0,
        weight: 100,
        path: { kind: "LADDER", directFallback, rungs },
      },
    ],
  });
  const direct: NetworkRoute = { failover: "HOLD", legs: [directLeg()] };
  const proxies = (count: number) =>
    Array.from({ length: count }, (_, index) => proxy(index + 1));
  // Each rung is an exit, a pool as one, and so is direct fallback: eight at most.
  const accepted = [
    direct,
    ladder([proxy(3)]),
    ladder([{ kind: "CHAIN", proxyId: null, poolId: null, chainIds: [3, 4] }]),
    ladder([{ kind: "POOL", proxyId: null, poolId: 5, chainIds: [] }]),
    ladder([proxy(3)], true),
    ladder([proxy(3), proxy(4)]),
    ladder(
      [{ kind: "POOL", proxyId: null, poolId: 5, chainIds: [] }, proxy(3)],
      true,
    ),
    ladder(proxies(8)),
    ladder(proxies(7), true),
  ];
  const refused: [NetworkRoute, string][] = [
    [
      {
        failover: "HOLD",
        legs: [
          { ...directLeg(), weight: 50 },
          { ...directLeg(), weight: 50 },
        ],
      },
      "TORRENT_ROUTE_LEGS",
    ],
    [ladder(proxies(8), true), "TORRENT_ROUTE_EXITS"],
  ];
  for (const route of accepted) assert.equal(torrentRouteFault(route), null);
  for (const [route, fault] of refused)
    assert.equal(torrentRouteFault(route), fault);
  // A ladder with no rung that never goes direct, the kill switch, has no exit and is not refused.
  assert.equal(torrentRouteFault(ladder([])), null);
  for (const kind of [
    "TORRENT_DEFAULT",
    "TORRENT_CATEGORY",
    "TORRENT_TRACKER",
  ] as const) {
    for (const route of accepted)
      assert.equal(routeProblem(route, { pools, kind }), null);
    for (const [route, fault] of refused)
      assert.equal(routeProblem(route, { pools, kind }), fault);
  }
  for (const [route] of refused)
    assert.equal(routeProblem(route, { pools, kind: "SERVER" }), null);
});

test("a zone without a name shows its offset", () => {
  for (const [name, offsetSeconds, shown] of [
    ["America/Denver", -25_200, "America/Denver"],
    [null, -25_200, "-07:00"],
    [null, 20_700, "+05:45"],
    [null, 0, "+00:00"],
  ] as const)
    assert.equal(zoneText({ name, offsetSeconds }), shown);
});
