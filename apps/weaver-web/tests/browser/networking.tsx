// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router";
import { Client, Provider } from "urql";
import { fromValue, mergeMap, pipe } from "wonka";
import { TranslateContext } from "@/lib/context/translate-context";
import { translateDictionary } from "@/lib/i18n";
import en from "@/lib/i18n/locales/en";
import {
  NextDataContext,
  useDnsProfileReads,
  type NextData,
} from "@/next/data/next-data";
import {
  plannedFlow,
  type Consumer,
  type NetworkingAction,
  type NetworkingData,
} from "@/next/features/networking/data";
import { FlowEditor } from "@/next/features/networking/FlowEditor";
import {
  NetworkFlow,
  type FlowTarget,
} from "@/next/features/networking/NetworkFlow";
import { RouteEditor } from "@/next/features/networking/RouteEditor";
import { TouchFlow } from "@/next/features/networking/TouchFlow";
import { ProxyEditorFor } from "@/next/pages/settings/panels/ProxiesPanel";
import {
  directLeg,
  type Egress,
  type NetworkFlow as Flow,
  type NetworkRoute,
} from "@/lib/networking";
import type { ProxyKind, ProxyProfile } from "@/lib/proxies";
import "@/next/fonts.css";
import "@/next/theme.css";
const quota = (downloadBytes: number) => ({
  downloadBytes,
  uploadSoftBytes: null,
  uploadTrickleBps: 2048,
  uploadHardBytes: null,
  period: "MONTHLY" as const,
  resetTimeMinutesLocal: 0,
  weeklyResetWeekday: "MON" as const,
  monthlyResetDay: 1,
});
const usage = (usedBytes: number, stopped: boolean) => ({
  down: {
    usedBytes,
    remainingBytes: null,
    state: stopped ? ("STOPPED" as const) : ("NORMAL" as const),
  },
  up: { usedBytes: 0, remainingBytes: null, state: "NORMAL" as const },
  state: stopped ? ("STOPPED" as const) : ("NORMAL" as const),
  periodStartEpochMs: null,
  periodEndEpochMs: null,
  timezone: { name: "UTC", offsetSeconds: 0 },
});
const egresses: Egress[] = [
  {
    id: 0,
    name: "System",
    addresses: ["192.0.2.21", "2001:db8::21"],
    bindingKind: "SYSTEM",
    interfaceName: null,
    sourceAddress: null,
    enabled: true,
    downloadBps: null,
    uploadBps: null,
    health: "UP",
    reasons: [],
  },
  {
    id: 1,
    name: "WAN Fiber",
    bindingKind: "SOURCE_ADDRESS",
    interfaceName: null,
    sourceAddress: "192.0.2.10",
    enabled: true,
    downloadBps: 52_428_800,
    uploadBps: null,
    quota: quota(536_870_912_000),
    quotaUsage: usage(128_849_018_880, false),
    health: "UP",
    reasons: [],
  },
  {
    id: 2,
    name: "LTE standby",
    bindingKind: "SOURCE_ADDRESS",
    interfaceName: null,
    sourceAddress: "198.51.100.10",
    enabled: true,
    downloadBps: null,
    uploadBps: null,
    quota: quota(21_474_836_480),
    quotaUsage: usage(21_474_836_480, true),
    health: "DOWN",
    reasons: [{ code: "INTERFACE_DOWN", message: "Interface is down" }],
  },
  {
    id: 3,
    name: "Spare uplink",
    bindingKind: "SOURCE_ADDRESS",
    interfaceName: null,
    sourceAddress: "203.0.113.10",
    enabled: true,
    downloadBps: null,
    uploadBps: null,
    health: "UP",
    reasons: [],
  },
];
const profile = (
  id: number,
  name: string,
  kind: ProxyKind,
  enabled = true,
): ProxyProfile => ({
  id,
  name,
  kind,
  enabled,
  host: `${name.toLowerCase().replaceAll(" ", "-")}.fixture.invalid`,
  port: kind === "WIRE_GUARD" ? 51820 : 1080,
  dnsServers: [],
  tunnelAddresses: kind === "WIRE_GUARD" ? [`10.0.0.${id}/32`] : [],
  peerPublicKey: null,
  tunnelPublicKey: null,
  mtu: 1420,
  keepaliveSeconds: null,
  timeoutSeconds: 10,
  hostKeyFingerprint: null,
  natpmp: false,
  forwardedPort: null,
  i2p: null,
  hasUsername: false,
  hasPassword: false,
  hasPrivateKey: kind === "WIRE_GUARD",
  hasPassphrase: false,
  hasPresharedKey: false,
});
const profiles = [
  profile(1, "Amsterdam", "WIRE_GUARD"),
  profile(2, "Frankfurt", "WIRE_GUARD"),
  profile(3, "Lisbon", "WIRE_GUARD", false),
  profile(4, "Relay one", "SOCKS5"),
  profile(5, "Relay two", "SOCKS5"),
  profile(6, "Exit", "HTTP_CONNECT"),
];
// A pool can be saved before it has a member; no route may use it until it does.
const pools = [
  {
    id: 1,
    name: "Europe",
    kind: "WIRE_GUARD" as const,
    memberIds: [2, 3, 1],
    enabled: true,
  },
  {
    id: 2,
    name: "Relays",
    kind: "SOCKS5" as const,
    memberIds: [4],
    enabled: true,
  },
  {
    id: 3,
    name: "Empty",
    kind: "SOCKS5" as const,
    memberIds: [],
    enabled: true,
  },
];
const initial: NetworkRoute = {
  failover: "HOLD",
  legs: [
    {
      egressId: 1,
      weight: 60,
      path: {
        kind: "LADDER",
        directFallback: false,
        rungs: [{ kind: "POOL", poolId: 1, proxyId: null, chainIds: [] }],
      },
    },
    { ...directLeg(), weight: 30 },
    { ...directLeg(), egressId: 2, weight: 10 },
  ],
};
// With `?shared`, News backup leaves through Frankfurt, which Feed mirror's ladder names too.
const backupProxy = new URLSearchParams(location.search).has("shared") ? 2 : 1;
// A backup server that leaves through one proxy.
const backup: NetworkRoute = {
  failover: "REDISTRIBUTE",
  legs: [
    {
      egressId: 0,
      weight: 100,
      path: {
        kind: "LADDER",
        directFallback: false,
        rungs: [
          {
            kind: "PROXY",
            proxyId: backupProxy,
            poolId: null,
            chainIds: [],
          },
        ],
      },
    },
  ],
};
const backupLeg = {
  ...backup.legs[0]!,
  consumer: "server:2",
  consumerKind: "SERVER",
  position: 0,
  target: 20,
  open: 8,
  opening: 0,
  state: "UP",
  reasons: [],
  pinnedAddress: null,
  sourceAddress: "127.0.0.1:45125",
  bytesPerSecond: 6_000_000,
  selectedRung: 0,
  selectedProxyId: backupProxy,
  rungStates: ["STANDBY"],
};
// A server made behind a kill switch and not given a route since: switched off, so the daemon has only its egress to report.
const held: NetworkRoute = {
  failover: "REDISTRIBUTE",
  legs: [
    {
      egressId: 0,
      weight: 100,
      path: { kind: "LADDER", directFallback: false, rungs: [] },
    },
  ],
};
const heldLeg = {
  ...held.legs[0]!,
  consumer: "server:3",
  consumerKind: "SERVER",
  position: 0,
  target: 0,
  open: 0,
  opening: 0,
  state: "IDLE",
  reasons: [],
  pinnedAddress: null,
  sourceAddress: null,
  bytesPerSecond: 0,
  selectedRung: null,
  selectedProxyId: null,
  rungStates: [],
  failingHops: [],
};
// A feed whose chain fails at its second hop and whose next proxy fails too, so it has fallen back to going direct.
const feed: NetworkRoute = {
  failover: "REDISTRIBUTE",
  legs: [
    {
      egressId: 0,
      weight: 100,
      path: {
        kind: "LADDER",
        directFallback: true,
        rungs: [
          { kind: "CHAIN", proxyId: null, poolId: null, chainIds: [4, 5, 6] },
          { kind: "PROXY", proxyId: 2, poolId: null, chainIds: [] },
        ],
      },
    },
  ],
};
const feedLeg = {
  ...feed.legs[0]!,
  consumer: "rss:1",
  consumerKind: "RSS",
  position: 0,
  target: 1,
  open: 1,
  opening: 0,
  state: "UP",
  reasons: [],
  pinnedAddress: null,
  sourceAddress: "127.0.0.1:45130",
  bytesPerSecond: 0,
  selectedRung: null,
  selectedProxyId: null,
  rungStates: ["COOLDOWN", "FAILING", "STANDBY"],
  failingHops: [
    {
      rung: 0,
      proxyId: 5,
      reason: "The connection was refused.",
      code: "CONNECTION_REFUSED",
      params: {},
    },
    {
      rung: 1,
      proxyId: 2,
      reason: "No handshake within 12 seconds.",
      code: "WIREGUARD_NO_HANDSHAKE",
      params: { seconds: 12, publicKey: "Fixture+peer+key=" },
    },
  ],
};
// Default outbound, going direct from System with nothing open.
const outbound: NetworkRoute = {
  failover: "REDISTRIBUTE",
  legs: [directLeg()],
};
const outboundLeg = {
  ...outbound.legs[0]!,
  consumer: "outbound",
  consumerKind: "OUTBOUND",
  position: 0,
  target: 1,
  open: 0,
  opening: 0,
  state: "UP",
  reasons: [],
  pinnedAddress: null,
  sourceAddress: null,
  bytesPerSecond: 0,
  selectedRung: null,
  selectedProxyId: null,
};
const consumersFor = (route: NetworkRoute): Consumer[] => [
  {
    key: "outbound",
    id: 0,
    name: "Default outbound",
    kind: "OUTBOUND",
    cap: 1,
    route: outbound,
  },
  {
    key: "server:1",
    id: 1,
    name: "News primary",
    kind: "SERVER",
    cap: 50,
    route,
  },
  {
    key: "server:2",
    id: 2,
    name: "News backup",
    kind: "SERVER",
    cap: 20,
    route: backup,
  },
  {
    key: "server:3",
    id: 3,
    name: "News archive",
    kind: "SERVER",
    cap: 10,
    route: held,
  },
  {
    key: "rss:1",
    id: 1,
    name: "Feed mirror",
    kind: "RSS",
    cap: 1,
    route: feed,
  },
];
// With `?split`, Frankfurt carries a share of the pool beside Amsterdam.
const split = new URLSearchParams(location.search).has("split");
const flowFor = (route: NetworkRoute, down: boolean): Flow => ({
  sampledAt: 1790640000,
  legs: [
    ...route.legs.map((leg, position) => ({
      ...leg,
      consumer: "server:1",
      consumerKind: "SERVER",
      position,
      target: position === 2 || down ? 0 : ([30, 15][position] ?? 0),
      open: position === 2 || down ? 0 : ([24, 12][position] ?? 0),
      opening: 0,
      state: position === 2 || down ? "DOWN" : "UP",
      reasons:
        position === 2
          ? [{ code: "INTERFACE_DOWN", message: "Interface is down" }]
          : [],
      pinnedAddress: null,
      sourceAddress: position === 0 ? "192.0.2.10:45123" : "127.0.0.1:45124",
      bytesPerSecond: position === 0 ? 24_000_000 : 0,
      selectedRung: position === 0 ? 0 : null,
      selectedProxyId: position === 0 ? 1 : null,
    })),
    backupLeg,
    heldLeg,
    feedLeg,
    outboundLeg,
  ],
  pools: [
    {
      poolId: 1,
      egressId: 1,
      pinnedMember: 1,
      members: [
        {
          id: 1,
          open: split ? 18 : 24,
          opening: 0,
          warmed: true,
          blocked: null,
          connectMs: 20,
          bytesPerSecond: 1_000_000,
          liveBytesPerSecond: split ? 18_000_000 : 24_000_000,
          samples: 40,
          failures: 0,
        },
        {
          id: 2,
          open: split ? 6 : 0,
          opening: 0,
          warmed: true,
          blocked: null,
          connectMs: 25,
          bytesPerSecond: 800_000,
          liveBytesPerSecond: split ? 6_000_000 : 0,
          samples: 20,
          failures: 0,
        },
        {
          id: 3,
          state: "DISABLED",
          open: 0,
          opening: 0,
          warmed: false,
          blocked: null,
          connectMs: null,
          bytesPerSecond: null,
          liveBytesPerSecond: 0,
          samples: 0,
          failures: 0,
        },
      ],
    },
  ],
});
const data: NetworkingData = {
  egressInterfaces: egresses,
  proxyProfiles: profiles,
  proxyPools: pools,
  discoverNetworkInterfaces: [],
  platformNetworking: {
    operatingSystem: "UNKNOWN",
    egressBindingKinds: ["SYSTEM", "INTERFACE", "SOURCE_ADDRESS"],
    sourceAddressHint: null,
    container: false,
    bridgeNetworkSuspected: false,
    notes: [],
  },
  servers: [],
  rssFeeds: [],
};
// A test through a drafted route, as the daemon runs one: every path once, with each proxy under test on top. A disabled proxy fails where it stands.
type TestVariables = {
  route: {
    legs: {
      egressId: number;
      path: {
        direct?: boolean;
        ladder?: {
          directFallback: boolean;
          rungs: { proxy?: number; pool?: number; chain?: number[] }[];
        };
      };
    }[];
  };
  subject: { proxy?: number; pool?: number } | null;
  target: { host: string; port: number } | null;
  torrent: boolean;
};
const tests: TestVariables[] = [];
Object.assign(window, { networkingFixture: { tests } });
const members = (pool: number) =>
  pools.find((candidate) => candidate.id === pool)?.memberIds ?? [];
function testVia(variables: TestVariables) {
  tests.push(structuredClone(variables));
  const { subject, target } = variables;
  const seen = new Set<string>();
  const paths = variables.route.legs.flatMap((leg, index) => {
    const ladder = leg.path.ladder;
    const carriers = ladder
      ? [
          ...ladder.rungs.flatMap((rung) =>
            rung.proxy !== undefined
              ? [[rung.proxy]]
              : rung.pool !== undefined
                ? members(rung.pool).map((id) => [id])
                : [rung.chain ?? []],
          ),
          ...(ladder.directFallback ? [[]] : []),
        ]
      : [[]];
    return carriers.flatMap((carrierIds) => {
      const key = `${leg.egressId}:${carrierIds.join(",")}`;
      if (seen.has(key)) return [];
      seen.add(key);
      return [{ leg: index, egressId: leg.egressId, carrierIds }];
    });
  });
  // A pool given somewhere to go carries it through the member it picks: here, its first that is turned on.
  const poolId = subject?.pool !== undefined && target ? subject.pool : null;
  const onTop: (number | null)[] =
    poolId !== null
      ? [
          members(poolId).find(
            (id) =>
              profiles.find((entry) => entry.id === id)?.enabled !== false,
          ) ?? null,
        ]
      : subject?.proxy !== undefined
        ? [subject.proxy]
        : subject?.pool !== undefined
          ? members(subject.pool)
          : [null];
  return paths.flatMap((path) =>
    onTop.map((proxyId) => {
      const off = [
        ...path.carrierIds,
        ...(proxyId === null ? [] : [proxyId]),
      ].find(
        (id) => profiles.find((entry) => entry.id === id)?.enabled === false,
      );
      const shown = {
        ...path,
        proxyId,
        poolId,
        params: {},
        message: "",
        sourceAddress: null,
        connectMillis: 0,
        failingProxyId: null,
      };
      if (off !== undefined)
        return {
          ...shown,
          success: false,
          code: "PROXY_UNAVAILABLE",
          message: "The proxy is disabled.",
          failingProxyId: off,
        };
      if (poolId !== null && proxyId === null)
        return {
          ...shown,
          success: false,
          code: "PROXY_UNAVAILABLE",
          message: "The proxy is disabled.",
        };
      const address =
        egresses.find((egress) => egress.id === path.egressId)?.sourceAddress ??
        "192.0.2.21";
      return {
        ...shown,
        success: true,
        code:
          proxyId === null
            ? "CONNECTED"
            : target
              ? "FORWARDED"
              : ["WIRE_GUARD", "SSH"].includes(
                    profiles.find((entry) => entry.id === proxyId)?.kind ?? "",
                  )
                ? "CONNECTED"
                : "REACHABLE",
        sourceAddress: `${address}:40000`,
        connectMillis: 8.4,
      };
    }),
  );
}
// Whatever the editors ask for, answered at once from the fixture.
const client = new Client({
  url: "http://fixture.invalid/graphql",
  exchanges: [
    () => (operations) =>
      pipe(
        operations,
        mergeMap((operation) => {
          const definition = operation.query.definitions.find(
            (entry) => entry.kind === "OperationDefinition",
          );
          const name =
            definition?.kind === "OperationDefinition"
              ? (definition.name?.value ?? "")
              : "";
          const flow = {
            ...flowFor(initial, false),
            consumers: consumersFor(initial),
            proxies: profiles,
            proxyPools: pools,
            egresses,
          };
          return fromValue({
            operation,
            data:
              name === "ProxyProfiles"
                ? { proxyProfiles: profiles }
                : name === "Networking" || name === "DraftRoute"
                  ? data
                  : name === "NetworkFlow" || name === "NetworkFlowUpdates"
                    ? { networkFlow: flow }
                    : name === "VpnProxyOrigins"
                      ? // No VPN account is linked.
                        { vpnProviderAccounts: [], vpnProxyLinks: [] }
                      : name === "TestVia"
                        ? {
                            testVia: testVia(
                              operation.variables as TestVariables,
                            ),
                          }
                        : {},
            stale: false,
            hasNext: false,
          });
        }),
      ),
  ],
});
const action: NetworkingAction = async () => null;
const width = Number(new URLSearchParams(location.search).get("width") ?? 1400);
// With `?touch`, the flow is drawn as it is at touch width.
const touch = new URLSearchParams(location.search).has("touch");
function Fixture() {
  const [route, setRoute] = useState(initial);
  const [down, setDown] = useState(false);
  const [editing, setEditing] = useState<FlowTarget | null>(null);
  const consumers = consumersFor(route);
  const flow = plannedFlow(flowFor(route, down), consumers);
  return (
    <MemoryRouter>
      <main
        className="bg-wv-bg text-wv-primary"
        style={{
          padding: 16,
          maxWidth: width,
          margin: "auto",
          display: "grid",
          gap: 16,
        }}
      >
        <button onClick={() => setDown(!down)}>Toggle all down</button>
        {touch ? (
          <TouchFlow
            flow={flow}
            egresses={egresses}
            profiles={profiles}
            pools={pools}
            consumers={consumers}
            onEdit={setEditing}
            publicLookup
          />
        ) : (
          <NetworkFlow
            flow={flow}
            egresses={egresses}
            profiles={profiles}
            pools={pools}
            consumers={consumers}
            onEdit={setEditing}
            traffic
            trace
          />
        )}
        <FlowEditor
          target={editing}
          onClose={() => setEditing(null)}
          data={data}
          egresses={egresses}
          consumers={consumers}
          flow={flow}
          action={action}
          busy={false}
          proxyEditor={(id, onClose) => (
            <ProxyEditorFor
              key={id}
              id={id}
              onClose={onClose}
              onChanged={() => {}}
            />
          )}
        />
        <RouteEditor
          value={route}
          onChange={setRoute}
          egresses={egresses}
          profiles={profiles}
          pools={pools}
          cap={50}
          status={flow.legs.filter((leg) => leg.consumer === "server:1")}
        />
        <output aria-label="Route weights">
          {route.legs.map((l) => l.weight).join(",")}
        </output>
      </main>
    </MemoryRouter>
  );
}
// Torrents on: the editors show their torrent parts, as they did before those parts asked.
const torrentsOn = {
  torrents: "on",
  torrentPresence: {
    available: true,
    enabled: true,
    jobs: false,
    running: false,
    windingDown: false,
    windDown: null,
  },
} as NextData;
createRoot(document.getElementById("root")!).render(
  <TranslateContext.Provider
    value={{
      t: (key, values) => translateDictionary(en, key, values),
      uiLanguage: "eng",
      selectedLanguage: { code: "eng", label: "English" },
      setLanguagePreference: () => {},
    }}
  >
    <Provider value={client}>
      <DnsReads>
        <Fixture />
      </DnsReads>
    </Provider>
  </TranslateContext.Provider>,
);

/* Holds the DNS profile reads as NextDataProvider does, for the editors that offer them, with torrents on. */
function DnsReads({ children }: { children: ReactNode }) {
  return (
    <NextDataContext.Provider
      value={{ ...torrentsOn, ...useDnsProfileReads() } as NextData}
    >
      {children}
    </NextDataContext.Provider>
  );
}
