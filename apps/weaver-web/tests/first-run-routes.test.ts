// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { routeInput, type NetworkRoute } from "../src/lib/networking.ts";
import {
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
