// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { routeInput, type NetworkRoute } from "../src/lib/networking.ts";
import {
  changedRoute,
  connectionOf,
  defaultProviderConnection,
  providerConnections,
  providerRoute,
  routeThrough,
  type ConnectionChoice,
} from "../src/next/data/first-run-routes.ts";

const PROXY = { kind: "PROXY", id: 7 } as const;

test("a proxy chosen in the setup never falls back to going direct", () => {
  assert.deepEqual(routeInput(routeThrough(PROXY, null)).legs, [
    {
      egressId: 0,
      weight: 100,
      path: { ladder: { directFallback: false, rungs: [{ proxy: 7 }] } },
    },
  ]);
});

test("a route the setup made reads back as what was chosen", () => {
  assert.deepEqual(connectionOf(null), { kind: "DIRECT" });
  assert.deepEqual(connectionOf(routeThrough({ kind: "DIRECT" }, null)), {
    kind: "DIRECT",
  });
  assert.deepEqual(connectionOf(routeThrough(PROXY, null)), PROXY);
});

test("a route with more to it is not taken for a single choice", () => {
  const route = routeThrough(PROXY, null);
  const leg = route.legs[0]!;
  const others: NetworkRoute[] = [
    { ...route, legs: [leg, leg] },
    { ...route, legs: [{ ...leg, egressId: 3 }] },
    {
      ...route,
      legs: [{ ...leg, path: { ...leg.path, directFallback: true } }],
    },
    {
      ...route,
      legs: [
        {
          ...leg,
          path: { ...leg.path, rungs: [...leg.path.rungs, ...leg.path.rungs] },
        },
      ],
    },
  ];
  for (const other of others) {
    assert.deepEqual(connectionOf(other), { kind: "OTHER" });
  }
});

test("another connection keeps the route's DNS profile", () => {
  const current = { ...routeThrough(PROXY, null), dnsProfileId: 4 };
  assert.equal(routeThrough({ kind: "DIRECT" }, current).dnsProfileId, 4);
  assert.equal("dnsProfileId" in routeThrough(PROXY, null), false);
});

test("a route is made of the connection and the DNS profile chosen for it", () => {
  const saved = { ...routeThrough(PROXY, null), dnsProfileId: 4 };
  const direct = { kind: "DIRECT" } as const;
  assert.equal(routeThrough(direct, saved, 0).dnsProfileId, 0);
  assert.deepEqual(
    changedRoute(saved, { connection: direct, dnsProfileId: 9 }),
    { ...routeThrough(direct, null), dnsProfileId: 9 },
  );
  // One changed alone leaves the other as saved.
  assert.deepEqual(changedRoute(saved, { connection: direct }), {
    ...routeThrough(direct, null),
    dnsProfileId: 4,
  });
  assert.deepEqual(changedRoute(saved, { dnsProfileId: 0 }), {
    ...saved,
    dnsProfileId: 0,
  });
  assert.deepEqual(changedRoute(null, { dnsProfileId: 9 }), {
    ...routeThrough(direct, null),
    dnsProfileId: 9,
  });
});

test("another DNS profile alone keeps a route only the route editor can show", () => {
  const single = routeThrough(PROXY, null);
  const split = { ...single, legs: [single.legs[0]!, single.legs[0]!] };
  assert.deepEqual(changedRoute(split, { dnsProfileId: 9 }), {
    ...split,
    dnsProfileId: 9,
  });
});

test("a route chosen as it is saved is not sent", () => {
  const plain = routeThrough(PROXY, null);
  const saved = { ...plain, dnsProfileId: 4 };
  for (const [current, choice] of [
    [saved, {}],
    [saved, { connection: PROXY }],
    [saved, { dnsProfileId: 4 }],
    [saved, { connection: PROXY, dnsProfileId: 4 }],
    // One with no profile is on System.
    [plain, { dnsProfileId: 0 }],
    [null, { connection: { kind: "DIRECT" }, dnsProfileId: 0 }],
  ] as const)
    assert.equal(changedRoute(current, choice), null);
});

function proxy(
  id: number,
  fields: Partial<ConnectionChoice> = {},
): ConnectionChoice {
  return {
    id,
    name: `Proxy ${id}`,
    kind: "WIRE_GUARD",
    i2pMode: null,
    enabled: true,
    ...fields,
  };
}

test("a new provider is offered the proxies that can carry it", () => {
  const offered = providerConnections([
    proxy(1),
    proxy(2, { enabled: false }),
    proxy(3, { kind: "I2P" }),
  ]);
  assert.deepEqual(
    offered.map(({ id }) => id),
    [1],
  );
});

test("a new provider starts on the one proxy saved in the setup", () => {
  const offered = providerConnections([proxy(7), proxy(8)]);
  const direct = { kind: "DIRECT" };
  assert.deepEqual(defaultProviderConnection([7], offered), PROXY);
  // Saved before the setup, or several saved in it: nothing says which.
  assert.deepEqual(defaultProviderConnection([], offered), direct);
  assert.deepEqual(defaultProviderConnection([7, 8], offered), direct);
  // The one saved cannot carry a provider.
  assert.deepEqual(defaultProviderConnection([9], offered), direct);
});

test("a new provider's test and save leave on its proxy with no way around it", () => {
  assert.deepEqual(providerRoute(PROXY, [proxy(7)]).route?.legs, [
    {
      egressId: 0,
      weight: 100,
      path: { ladder: { directFallback: false, rungs: [{ proxy: 7 }] } },
    },
  ]);
  assert.deepEqual(
    providerRoute({ kind: "DIRECT" }, [proxy(7)]).route?.legs[0]?.path,
    { direct: true },
  );
});

test("with no saved proxy a new provider is sent as it always was", () => {
  assert.deepEqual(providerRoute({ kind: "DIRECT" }, []), {});
});
