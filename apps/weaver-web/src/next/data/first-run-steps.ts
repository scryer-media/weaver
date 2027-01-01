// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ConsumerKind } from "../../lib/networking.ts";

export type FirstRunStep =
  | "interests"
  | "import"
  | "network"
  | "networkConnection"
  | "networkDns"
  | "networkRoutes"
  | "networkOverview"
  | "provider"
  | "trackers"
  | "trackerSetup"
  | "folders"
  | "torrentImport"
  | "performance"
  | "scripts"
  | "done";

/** What the operator means to download with; the other steps follow it. */
export interface Interests {
  usenet: boolean;
  torrents: boolean;
}

/** What decides the routes the setup offers. */
export interface RoutesFor extends Interests {
  /** The server's build has RSS feeds. */
  rssFeeds: boolean;
}

/** What was answered at a gate: whether the steps behind it are walked now. */
export type GateChoice = "undecided" | "now" | "later";

/** The saved proxies, and what could be routed through them. */
export interface Routing<
  C extends { kind: ConsumerKind } = { kind: ConsumerKind },
> {
  proxies: readonly { enabled: boolean }[];
  consumers: readonly C[];
}

export const NO_ROUTING: Routing = { proxies: [], consumers: [] };

/** Everything that decides which steps the walk has. */
export interface FirstRunPlan extends RoutesFor {
  /**
   * Whether the machine has a performance profile to choose: a board that can
   * honour a single one is asked nothing.
   */
  offersProfile: boolean;
  networking: GateChoice;
  /** What was last read of what can be routed. */
  routing: Routing;
  trackers: GateChoice;
}

/**
 * Whether the setup offers a route for `kind`: each usenet server's, the
 * torrents' default, and what leaves whatever was chosen, feeds where the
 * build has them and the daemon's own requests.
 */
function routeOffered(kind: ConsumerKind, offered: RoutesFor): boolean {
  switch (kind) {
    case "SERVER":
      return offered.usenet;
    case "TORRENT_DEFAULT":
      return offered.torrents;
    case "RSS":
      return offered.rssFeeds;
    case "OUTBOUND":
      return true;
    case "SERVER_POSTING":
    case "SIGN_IN":
    case "CROSS_SEED_SEARCH":
    case "I2P_BROWSING":
    case "SHARE":
    case "SHARE_DISCOVERY":
    case "TORRENT_CATEGORY":
    case "TORRENT_TRACKER":
      return false;
  }
}

/**
 * The consumers the routes step lists. Without an enabled proxy there are none;
 * a linked VPN account carries nothing until a proxy is made from it.
 */
export function routeRows<C extends { kind: ConsumerKind }>(
  { proxies, consumers }: Routing<C>,
  offered: RoutesFor,
): readonly C[] {
  return proxies.some(({ enabled }) => enabled)
    ? consumers.filter(({ kind }) => routeOffered(kind, offered))
    : [];
}

/** Whether the routes step would list anything. */
export function canRoute(routing: Routing, offered: RoutesFor): boolean {
  return routeRows(routing, offered).length > 0;
}

/** A read the walk waits for, as the query holds it. */
export interface StepRead {
  data?: unknown;
  error?: unknown;
  fetching: boolean;
}

/**
 * Whether every read has answered. A failed one has not: what it would have
 * said decides which step comes next.
 */
export function readsAnswered(reads: readonly StepRead[]): boolean {
  return reads.every(
    ({ data, error, fetching }) =>
      data !== undefined && error === undefined && !fetching,
  );
}

function shows(step: FirstRunStep, plan: FirstRunPlan): boolean {
  switch (step) {
    case "interests":
    case "import":
    case "network":
    case "folders":
    case "scripts":
    case "done":
      return true;
    case "networkConnection":
    case "networkDns":
      return plan.networking === "now";
    case "networkRoutes":
    case "networkOverview":
      return plan.networking === "now" && canRoute(plan.routing, plan);
    case "provider":
      return plan.usenet;
    case "trackers":
    case "torrentImport":
      return plan.torrents;
    case "trackerSetup":
      return plan.torrents && plan.trackers === "now";
    case "performance":
      return plan.offersProfile;
  }
}

const ORDER: readonly FirstRunStep[] = [
  "interests",
  "import",
  "network",
  "networkConnection",
  // Before the routes, each of which follows a DNS profile.
  "networkDns",
  // Before the provider, whose first connection leaves on a route.
  "networkRoutes",
  "networkOverview",
  "provider",
  "folders",
  // The torrent steps together, after what Usenet and torrents share.
  "trackers",
  "trackerSetup",
  "torrentImport",
  "performance",
  "scripts",
  "done",
];

/** The walk's steps, in order. */
export function stepsFor(plan: FirstRunPlan): readonly FirstRunStep[] {
  return ORDER.filter((step) => shows(step, plan));
}

/** The step `by` places along from `step`, or `step` itself past either end. */
export function stepFrom(
  steps: readonly FirstRunStep[],
  step: FirstRunStep,
  by: -1 | 1,
): FirstRunStep {
  return steps[steps.indexOf(step) + by] ?? step;
}
