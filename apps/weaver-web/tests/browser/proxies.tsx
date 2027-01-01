// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { StrictMode, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router";
import { Client, Provider, fetchExchange } from "urql";
import { TranslateContext } from "@/lib/context/translate-context";
import en from "@/lib/i18n/locales/en";
import { PasswordManagersKeptOut } from "@/lib/password-manager";
import type { ProxyKind } from "@/lib/proxies";
import {
  NextDataContext,
  useDnsProfileReads,
  type NextData,
} from "@/next/data/next-data";
import type { NetworkingData } from "@/next/features/networking/data";
import { PoolsPage } from "@/next/features/networking/PoolsPage";
import { RoutesPage } from "@/next/features/networking/RoutesPage";
import { nextEn } from "@/next/i18n/en";
import { ProxiesPanel } from "@/next/pages/settings/panels/ProxiesPanel";
import { SettingsShellProvider } from "@/next/pages/settings/framework";
import { SearchRegistry } from "@/next/pages/settings/search";
import "@/next/fonts.css";
import "@/next/theme.css";

/* The fixture's daemon: the proxies it holds, secrets included, and every save it was sent. */

const SECRETS = [
  "username",
  "password",
  "privateKey",
  "passphrase",
  "presharedKey",
] as const;
type Stored = {
  id: number;
  name: string;
  kind: ProxyKind;
  enabled: boolean;
  host: string;
  port: number;
  dnsServers: string[];
  dnsProfileId: number;
  tunnelAddresses: string[];
  peerPublicKey: string | null;
  mtu: number;
  keepaliveSeconds: number | null;
  timeoutSeconds: number;
  hostKeyFingerprint: string | null;
  natpmp: boolean;
  forwardedPort: number | null;
  secrets: Partial<Record<(typeof SECRETS)[number], string>>;
};
const stored = (
  id: number,
  name: string,
  kind: ProxyKind,
  port: number,
  extra: Partial<Stored> = {},
): Stored => ({
  id,
  name,
  kind,
  enabled: true,
  host: `${name.toLowerCase()}.fixture.invalid`,
  port,
  dnsServers: [],
  dnsProfileId: 0,
  tunnelAddresses: [],
  peerPublicKey: null,
  mtu: 1280,
  keepaliveSeconds: 25,
  timeoutSeconds: 30,
  hostKeyFingerprint: null,
  natpmp: false,
  forwardedPort: null,
  i2p: null,
  secrets: {},
  ...extra,
});
const profiles: Stored[] = [
  stored(1, "Amsterdam", "WIRE_GUARD", 51820, {
    tunnelAddresses: ["10.0.0.1/32"],
    peerPublicKey: `${"p".repeat(43)}=`,
    secrets: { privateKey: `${"k".repeat(43)}=` },
  }),
  stored(2, "Seedbox", "SSH", 22, {
    secrets: { username: "operator", privateKey: "fixture-ed25519-key" },
  }),
  stored(3, "Relay", "SOCKS5", 1080, {
    secrets: { username: "relay-user", password: "relay-password" },
  }),
];
const requests: { name: string; variables: Record<string, unknown> }[] = [];
/** The proxy the default outbound route goes through. */
let routed = 1;

const view = (profile: Stored) => {
  const { secrets, ...shown } = profile;
  return {
    ...shown,
    tunnelPublicKey: null,
    hasUsername: secrets.username !== undefined,
    hasPassword: secrets.password !== undefined,
    hasPrivateKey: secrets.privateKey !== undefined,
    hasPassphrase: secrets.passphrase !== undefined,
    hasPresharedKey: secrets.presharedKey !== undefined,
  };
};

function graphql(name: string, variables: Record<string, unknown>) {
  if (name !== "ProxyProfiles")
    requests.push({ name, variables: structuredClone(variables) });
  if (name === "SaveProxyProfile") {
    const input = variables.input as Record<string, unknown>;
    const existing = profiles.find((profile) => profile.id === variables.id);
    const secrets = { ...existing?.secrets };
    // Absent keeps what is stored, null removes it, and a value replaces it.
    for (const key of SECRETS) {
      if (input[key] === null || input[key] === "") delete secrets[key];
      else if (typeof input[key] === "string") secrets[key] = input[key];
    }
    // As the daemon does: SSH is refused a password, and holds none.
    if (
      input.kind === "SSH" &&
      typeof input.password === "string" &&
      input.password !== ""
    ) {
      return {
        errors: [
          {
            message:
              "SSH requires an Ed25519 or ML-DSA private key and takes no password",
          },
        ],
      };
    }
    const saved: Stored = {
      id:
        existing?.id ??
        Math.max(0, ...profiles.map((profile) => profile.id)) + 1,
      name: input.name as string,
      kind: input.kind as ProxyKind,
      enabled: input.enabled as boolean,
      host: input.host as string,
      port: input.port as number,
      dnsServers: input.dnsServers as string[],
      dnsProfileId:
        (input.dnsProfileId as number | undefined) ??
        existing?.dnsProfileId ??
        0,
      tunnelAddresses: input.tunnelAddresses as string[],
      peerPublicKey: input.peerPublicKey as string | null,
      mtu: input.mtu as number,
      keepaliveSeconds: input.keepaliveSeconds as number,
      timeoutSeconds: input.timeoutSeconds as number,
      hostKeyFingerprint: existing?.hostKeyFingerprint ?? null,
      natpmp: input.natpmp as boolean,
      forwardedPort: input.forwardedPort as number | null,
      secrets,
    };
    if (existing) Object.assign(existing, saved);
    else profiles.push(saved);
    return { data: { saveProxyProfile: { id: saved.id } } };
  }
  if (name === "Networking" || name === "DraftRoute")
    return {
      data: {
        ...pools,
        egressInterfaces: egresses,
        proxyProfiles: profiles.map(view),
      },
    };
  if (name === "TestVia") return testVia(variables);
  // As `dnsProfiles(kind:)` answers: System, then a route profile a proxy never offers, or a proxy name profile.
  if (name === "DnsProfileChoices") {
    return {
      data: {
        dnsProfiles: [
          {
            id: 0,
            name: "System",
            who: "SYSTEM",
            trust: "AS_SENT",
            systemFallback: false,
          },
          {
            id: 3,
            name: "Checked",
            who: "WEAVER",
            trust: "VALIDATE",
            systemFallback: false,
          },
        ],
      },
    };
  }
  if (name === "DnsProfileNames") {
    return {
      data: {
        dnsProfiles: [
          { id: 0, name: "System" },
          { id: 6, name: "Proxy names" },
        ],
      },
    };
  }
  // No VPN account is linked, so no proxy came from one.
  if (name === "VpnProxyOrigins") {
    return { data: { vpnProviderAccounts: [], vpnProxyLinks: [] } };
  }
  if (name === "RouteNames") {
    return {
      data: {
        networkFlow: { consumers: [{ key: "outbound", name: "outbound" }] },
        servers: [],
        rssFeeds: [],
        proxyProfiles: profiles.map(({ id, name }) => ({ id, name })),
        proxyPools: pools.proxyPools.map(({ id, name }) => ({ id, name })),
      },
    };
  }
  if (name === "DeleteProxyProfile") {
    const id = variables.id as number;
    // As the daemon does: a proxy in use stays until the operator says what takes its place.
    const pooled = pools.proxyPools.filter((pool) =>
      pool.memberIds.includes(id),
    );
    const routes = routed === id ? ["outbound"] : [];
    const next = variables.replaceWith as number | null | undefined;
    if (!next && !variables.takeOut) {
      if (pooled.length > 0)
        return refusal("PROXY_IN_POOL", {
          pools: pooled.map((pool) => pool.id),
          routes,
        });
      if (routes.length > 0) return refusal("PROXY_IN_USE", { routes });
    }
    if (!next && routes.length > 0)
      return refusal("PROXY_LAST_ON_ROUTE", { routes });
    for (const pool of pooled)
      pool.memberIds = pool.memberIds.flatMap((member) =>
        member !== id ? [member] : next ? [next] : [],
      );
    if (routes.length > 0 && next) routed = next;
    profiles.splice(
      profiles.findIndex((profile) => profile.id === id),
      1,
    );
    return { data: { deleteProxyProfile: true } };
  }
  // With `?choicesfail` what a proxy may be replaced with cannot be read the first time.
  if (name === "ProxyChoices" && query.has("choicesfail")) {
    const asked = requests.filter((request) => request.name === name).length;
    if (asked <= 1) return refusal("DATABASE_UNAVAILABLE");
  }
  return { data: { proxyProfiles: profiles.map(view) } };
}

/*
 * A test through a drafted route, as the daemon runs one: every path the route
 * has, once each, with every proxy under test on top. Seedbox never answers,
 * so whatever it carries or is fails at it.
 */
const egress = (id: number, name: string, enabled: boolean) => ({
  id,
  name,
  bindingKind: "SYSTEM",
  interfaceName: null,
  sourceAddress: null,
  enabled,
  downloadBps: null,
  uploadBps: null,
  health: "UP",
  reason: null,
});
const egresses = [
  egress(4, "Backup", false),
  egress(0, "System", true),
  egress(5, "Fiber", true),
];
const SILENT = 2;
/* The daemon allows 64 results; this one allows three, or `?limit`, so a test can reach the limit. */
const resultLimit = () => Number(query.get("limit") ?? 3);
type RungInput = { proxy?: number; pool?: number; chain?: number[] };
type LegInput = {
  egressId: number;
  path: {
    direct?: boolean;
    ladder?: { directFallback: boolean; rungs: RungInput[] };
  };
};
const members = (pool: number) =>
  pools.proxyPools.find((candidate) => candidate.id === pool)?.memberIds ?? [];
const refusal = (code: string, params: Record<string, unknown> = {}) => ({
  errors: [{ message: code, extensions: { code, params } }],
});
function testVia(variables: Record<string, unknown>) {
  const legs = (variables.route as { legs: LegInput[] }).legs;
  const subject = variables.subject as { proxy?: number; pool?: number } | null;
  const target = variables.target as { host: string; port: number } | null;
  if (!subject && !target) return refusal("TEST_TARGET_REQUIRED");
  const tested =
    subject?.proxy !== undefined
      ? [subject.proxy]
      : subject?.pool !== undefined
        ? members(subject.pool)
        : [];
  const seen = new Set<string>();
  const paths = legs.flatMap((leg, index) => {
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
  if (paths.some((path) => path.carrierIds.some((id) => tested.includes(id))))
    return refusal("TEST_SUBJECT_IN_ROUTE");
  // A pool given somewhere to go carries it through the member it picks: here, its first that answers.
  const poolId = subject?.pool !== undefined && target ? subject.pool : null;
  const onTop: (number | null)[] =
    poolId !== null
      ? [tested.find((id) => id !== SILENT) ?? null]
      : subject
        ? tested
        : [null];
  if (paths.length * (subject ? tested.length : 1) > resultLimit())
    return refusal("TEST_PATH_COUNT", { limit: resultLimit() });
  return {
    data: {
      testVia: paths.flatMap((path) =>
        onTop.map((proxyId) => {
          const shown = {
            ...path,
            proxyId,
            poolId,
            failingProxyId: null,
            sourceAddress: null,
            connectMillis: 0,
            params: {},
            message: "",
            resolution: null,
          };
          const silent = path.carrierIds.includes(SILENT) || proxyId === SILENT;
          if (silent || (poolId !== null && proxyId === null)) {
            return {
              ...shown,
              success: false,
              code: "TIMED_OUT",
              params: { seconds: 10 },
              message: "No answer within 10 seconds.",
              failingProxyId: silent ? SILENT : null,
            };
          }
          const kind = profiles.find((profile) => profile.id === proxyId)?.kind;
          const code = target
            ? proxyId === null
              ? "CONNECTED"
              : "FORWARDED"
            : kind === "SSH" || kind === "WIRE_GUARD"
              ? "CONNECTED"
              : "REACHABLE";
          // Given a host, a path says how it was resolved: by DNS servers asked through the proxy on top, else by this machine.
          const resolution = target && {
            host: target.host,
            resolvedBy: proxyId === null ? "HOST" : "PROXY_SERVERS",
            proxyId,
            dnsServers: proxyId === null ? [] : ["192.0.2.53"],
            wire: proxyId === null ? null : "TLS",
            answeredBy: proxyId === null ? null : "192.0.2.53",
            trust: proxyId === null ? null : "VALIDATED",
            addresses: ["192.0.2.80", "192.0.2.81"],
            cached: false,
            connectedAddress: "192.0.2.81",
            error: null,
          };
          return {
            ...shown,
            success: true,
            code,
            sourceAddress: "192.0.2.10:40000",
            connectMillis: 12.5,
            resolution,
          };
        }),
      ),
    },
  };
}
/* Every pool save the pools page sends, as it sends it. */
const poolSaves: Record<string, unknown>[] = [];
const fixture = { profiles, requests, poolSaves, changes: 0 };
const panel = (
  <ProxiesPanel
    onChanged={() => {
      fixture.changes += 1;
    }}
  />
);
/* With `?pools` the table sits where the app shows it, under the pools that group its proxies. */
const pools = {
  egressInterfaces: [],
  proxyProfiles: profiles.map(view),
  proxyPools: [
    { id: 1, name: "Exits", kind: "SOCKS5", memberIds: [3], enabled: true },
  ],
  discoverNetworkInterfaces: [],
  servers: [],
  rssFeeds: [],
  platformNetworking: {
    platform: "fixture",
    egressBindingKinds: ["SYSTEM"],
    sourceAddressHint: null,
    container: false,
    bridgeNetworkSuspected: false,
    notes: [],
  },
} as unknown as NetworkingData;
/* With `?routes` it is the routes table instead, over one server that goes direct. */
const consumers = [
  {
    key: "server:1",
    id: 1,
    name: "news.fixture.invalid",
    kind: "SERVER" as const,
    cap: 20,
    route: null,
  },
];
const query = new URLSearchParams(window.location.search);
const screen = query.has("pools") ? (
  <PoolsPage
    data={pools}
    action={async (_document, variables) => {
      poolSaves.push(structuredClone(variables));
      return null;
    }}
    busy={false}
    proxies={panel}
  />
) : query.has("routes") ? (
  <RoutesPage
    data={{
      ...pools,
      proxyProfiles: [
        ...pools.proxyProfiles,
        view(
          stored(4, "Paris", "WIRE_GUARD", 51820),
        ) as NetworkingData["proxyProfiles"][number],
      ],
    }}
    consumers={consumers}
    flow={{ legs: [], pools: [] }}
    action={async () => null}
    busy={false}
  />
) : (
  panel
);
Object.assign(window, { proxiesFixture: fixture });

const client = new Client({
  url: "/graphql",
  exchanges: [fetchExchange],
  preferGetMethod: false,
});
const originalFetch = window.fetch.bind(window);
window.fetch = async (request, init) => {
  if (new URL(String(request), document.baseURI).pathname !== "/graphql")
    return originalFetch(request, init);
  const body = JSON.parse(String(init?.body));
  return Response.json(graphql(body.operationName, body.variables));
};
const dictionary: Record<string, string> = { ...en, ...nextEn };
const shell = {
  search: "",
  actionsRef: { current: null },
  setFlags: () => {},
  controlsHost: document.getElementById("controls"),
  registry: new SearchRegistry(),
};
createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <Provider value={client}>
      <TranslateContext.Provider
        value={{
          t: (key, values) =>
            Object.entries(values ?? {}).reduce(
              (text, [name, value]) =>
                text.replaceAll(`{{${name}}}`, String(value)),
              dictionary[key] ?? key,
            ),
          uiLanguage: "eng",
          selectedLanguage: { code: "eng", label: "English" },
          setLanguagePreference: () => {},
        }}
      >
        <MemoryRouter>
          <SettingsShellProvider {...shell}>
            <main className="mx-auto flex max-w-[1400px] flex-col p-8">
              <DnsReads>
                <PasswordManagersKeptOut value>
                  {screen}
                </PasswordManagersKeptOut>
              </DnsReads>
            </main>
          </SettingsShellProvider>
        </MemoryRouter>
      </TranslateContext.Provider>
    </Provider>
  </StrictMode>,
);

/* Holds the DNS profile reads as NextDataProvider does, for the editors that offer them. */
function DnsReads({ children }: { children: ReactNode }) {
  return (
    <NextDataContext.Provider value={useDnsProfileReads() as NextData}>
      {children}
    </NextDataContext.Provider>
  );
}
