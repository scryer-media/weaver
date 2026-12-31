// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { SYSTEM_DNS_PROFILE_ID } from "../../lib/dns.ts";
import { routeInput, type NetworkRoute } from "../../lib/networking.ts";
import {
  directRouting,
  policyAsRoute,
  routeOffers,
  type ProxyProfile,
} from "../../lib/proxies.ts";

/** A saved proxy, as much of it as choosing one takes. */
export type ConnectionChoice = Pick<
  ProxyProfile,
  "id" | "name" | "kind" | "i2pMode" | "enabled"
>;

/** What a route leaves on, as the setup offers it: direct, or one saved proxy and nothing else. */
export type Connection =
  { kind: "DIRECT" } | { kind: "PROXY"; id: number } | { kind: "OTHER" };

/** A connection the setup can save a route for. */
export type ChosenConnection = Exclude<Connection, { kind: "OTHER" }>;

/** What `route` leaves on; `OTHER` is a route only the route editor can show. */
export function connectionOf(route: NetworkRoute | null): Connection {
  if (route === null) {
    return { kind: "DIRECT" };
  }
  const [leg, ...others] = route.legs;
  if (leg === undefined || others.length > 0 || leg.egressId !== 0) {
    return { kind: "OTHER" };
  }
  if (leg.path.kind === "DIRECT") {
    return { kind: "DIRECT" };
  }
  const [rung, ...rest] = leg.path.rungs;
  return rung?.kind === "PROXY" &&
    rung.proxyId !== null &&
    rest.length === 0 &&
    !leg.path.directFallback
    ? { kind: "PROXY", id: rung.proxyId }
    : { kind: "OTHER" };
}

/**
 * The route that leaves on `connection` alone: a proxy that is down is never
 * gone around. It resolves names with `dnsProfileId`, or as `current` does.
 */
export function routeThrough(
  connection: ChosenConnection,
  current: NetworkRoute | null,
  dnsProfileId = current?.dnsProfileId,
): NetworkRoute {
  const route = policyAsRoute(
    connection.kind === "DIRECT"
      ? directRouting
      : { proxyIds: [connection.id], allowDirect: false },
  );
  return dnsProfileId === undefined ? route : { ...route, dnsProfileId };
}

/** What was picked for one route; what was not picked stays as saved. */
export interface RouteChoice {
  connection?: ChosenConnection;
  dnsProfileId?: number;
}

function sameConnection(chosen: ChosenConnection, saved: Connection): boolean {
  switch (chosen.kind) {
    case "DIRECT":
      return saved.kind === "DIRECT";
    case "PROXY":
      return saved.kind === "PROXY" && saved.id === chosen.id;
  }
}

/**
 * The route `choice` makes of the one saved, or null where it changes nothing.
 * Another DNS profile alone keeps the rest of the route, whatever it holds.
 */
export function changedRoute(
  current: NetworkRoute | null,
  { connection, dnsProfileId }: RouteChoice,
): NetworkRoute | null {
  const saved = connectionOf(current);
  const dns =
    dnsProfileId === (current?.dnsProfileId ?? SYSTEM_DNS_PROFILE_ID)
      ? undefined
      : dnsProfileId;
  if (connection !== undefined && !sameConnection(connection, saved)) {
    return routeThrough(connection, current, dns);
  }
  if (dns === undefined) {
    return null;
  }
  return current === null
    ? routeThrough({ kind: "DIRECT" }, null, dns)
    : { ...current, dnsProfileId: dns };
}

/** The saved proxies a Usenet provider can leave on. */
export function providerConnections(
  proxies: readonly ConnectionChoice[],
): ConnectionChoice[] {
  return routeOffers(
    proxies.filter(({ enabled }) => enabled),
    "SERVER",
  );
}

/** What a new provider starts on: the one proxy `saved` in the setup, or direct when it is not one alone. */
export function defaultProviderConnection(
  saved: readonly number[],
  offered: readonly ConnectionChoice[],
): ChosenConnection {
  const [only, ...others] = saved;
  return only !== undefined &&
    others.length === 0 &&
    offered.some(({ id }) => id === only)
    ? { kind: "PROXY", id: only }
    : { kind: "DIRECT" };
}

/**
 * The route a new provider's test and save both carry, so the daemon's first
 * connection to it already leaves on `connection`. Nothing is sent where no
 * proxy is offered.
 */
export function providerRoute(
  connection: ChosenConnection,
  offered: readonly ConnectionChoice[],
): { route?: ReturnType<typeof routeInput> } {
  return offered.length === 0
    ? {}
    : { route: routeInput(routeThrough(connection, null)) };
}
