// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { directLeg, type NetworkRoute } from "@/lib/networking";

/*
 * What the settings pages of the TV app read, with `?tv-settings`: a network
 * of two ways out, one proxy and more consumers than a screen holds, and the
 * RSS feeds a test adds to and removes from.
 */

const egress = (id: number, name: string, address: string) => ({
  id,
  name,
  addresses: [address],
  bindingKind: "SYSTEM" as const,
  interfaceName: null,
  sourceAddress: null,
  enabled: true,
  downloadBps: null,
  uploadBps: null,
  health: "UP" as const,
  reason: null,
});
const egresses = [
  egress(0, "System", "192.0.2.21"),
  egress(1, "Second line", "198.51.100.10"),
];
const profiles = [
  {
    id: 1,
    name: "Relay",
    kind: "SOCKS5" as const,
    enabled: true,
    host: "relay.fixture.invalid",
    port: 1080,
    dnsServers: [],
  },
];
const pools = [
  {
    id: 1,
    name: "Relays",
    kind: "SOCKS5" as const,
    memberIds: [1],
    enabled: true,
  },
];

const direct: NetworkRoute = { failover: "REDISTRIBUTE", legs: [directLeg()] };
const split: NetworkRoute = {
  failover: "REDISTRIBUTE",
  legs: [
    {
      egressId: 0,
      weight: 50,
      path: {
        kind: "LADDER",
        directFallback: true,
        rungs: [{ kind: "PROXY", proxyId: 1, poolId: null, chainIds: [] }],
      },
    },
    { ...directLeg(), egressId: 1, weight: 50 },
  ],
};
const consumers = [
  {
    key: "outbound",
    id: 0,
    name: "Default outbound",
    kind: "OUTBOUND",
    cap: 1,
    route: direct,
  },
  ...Array.from({ length: 8 }, (_, index) => ({
    key: `server:${index + 1}`,
    id: index + 1,
    name: `news-${index + 1}.fixture.invalid`,
    kind: "SERVER",
    cap: 20,
    route: index === 0 ? split : direct,
  })),
];
const flowLegs = consumers.flatMap(({ key, kind, route }) =>
  route.legs.map((leg, position) => ({
    ...leg,
    consumer: key,
    consumerKind: kind,
    position,
    target: 10,
    open: 8,
    opening: 0,
    state: "UP",
    reason: null,
    pinnedAddress: null,
    sourceAddress: "192.0.2.21:45123",
    publicAddress: null,
    bytesPerSecond: 6_000_000,
    selectedRung: leg.path.rungs.length > 0 ? 0 : null,
    selectedProxyId: leg.path.rungs.length > 0 ? 1 : null,
    rungStates: leg.path.rungs.length > 0 ? ["STANDBY", "STANDBY"] : [],
    failingHops: [],
  })),
);

// The server names the sign-in provider's route on every device.
const signIn = {
  key: "sign-in",
  id: 0,
  name: "sign-in",
  kind: "SIGN_IN",
  cap: 1,
  route: direct,
};
export const tvNetworkFlow = {
  sampledAt: 1790640000,
  consumers: [...consumers, signIn],
  proxies: profiles,
  proxyPools: pools,
  egresses,
  legs: flowLegs,
  pools: [],
};
export const tvNetworking = {
  egressInterfaces: egresses,
  discoverNetworkInterfaces: [],
  platformNetworking: {
    operatingSystem: "UNKNOWN",
    egressBindingKinds: ["SYSTEM", "INTERFACE", "SOURCE_ADDRESS"],
    sourceAddressHint: null,
    container: false,
    bridgeNetworkSuspected: false,
    notes: [],
  },
  proxyProfiles: profiles,
  proxyPools: pools,
  servers: consumers.slice(1).map(({ id, name, cap, route }) => ({
    id,
    host: name,
    connections: cap,
    active: true,
    routing: { ...route, dnsProfileId: null },
  })),
  rssFeeds: [],
};

interface Rule {
  id: number;
  feedId: number;
  [field: string]: unknown;
}
interface Feed {
  id: number;
  rules: Rule[];
  [field: string]: unknown;
}
let feeds: Feed[] = [];

/** What the RSS page reads just now. */
export const tvRss = () => ({
  rssFeeds: feeds,
  rssSeenItems: [],
  categories: [{ id: 7, name: "linux" }],
  scriptInstances: [],
});

/** Applies a change to the feeds or their rules, and answers it; undefined for any other change. */
export function applyRss(
  name: string,
  {
    id,
    feedId,
    input,
  }: { id?: number; feedId?: number; input?: Record<string, unknown> },
): unknown {
  switch (name) {
    case "AddRssFeed": {
      const feed: Feed = {
        routing: null,
        routingStatus: null,
        enabled: true,
        pollIntervalSecs: 900,
        scriptInstanceIds: [],
        username: null,
        hasPassword: false,
        passwordSecret: null,
        defaultCategory: null,
        defaultMetadata: [],
        etag: null,
        lastModified: null,
        lastPolledAt: null,
        lastSuccessAt: null,
        lastError: null,
        lastFault: null,
        consecutiveFailures: 0,
        ...input,
        id: 11,
        rules: [],
      };
      feeds = [...feeds, feed];
      return { addRssFeed: feed };
    }
    case "UpdateRssFeed":
      feeds = feeds.map((feed) =>
        feed.id === id ? { ...feed, ...input } : feed,
      );
      return { updateRssFeed: feeds.find((feed) => feed.id === id) };
    case "DeleteRssFeed":
      feeds = feeds.filter((feed) => feed.id !== id);
      return { deleteRssFeed: true };
    case "AddRssRule": {
      const rule: Rule = {
        sortOrder: 0,
        enabled: true,
        action: "ACCEPT",
        titleRegex: null,
        itemCategories: [],
        minSizeBytes: null,
        maxSizeBytes: null,
        categoryOverride: null,
        metadata: [],
        ...input,
        id: 21,
        feedId: feedId!,
      };
      feeds = feeds.map((feed) =>
        feed.id === feedId ? { ...feed, rules: [...feed.rules, rule] } : feed,
      );
      return { addRssRule: rule };
    }
    case "DeleteRssRule":
      feeds = feeds.map((feed) => ({
        ...feed,
        rules: feed.rules.filter((rule) => rule.id !== id),
      }));
      return { deleteRssRule: true };
    case "RunRssSync":
      return {
        runRssSync: {
          feedsPolled: feeds.length,
          itemsFetched: 0,
          itemsNew: 0,
          itemsAccepted: 0,
          itemsSubmitted: 0,
          itemsIgnored: 0,
          errors: [],
        },
      };
    default:
      return undefined;
  }
}
