// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { createRoot } from "react-dom/client";
import { MemoryRouter, useLocation, useRoutes } from "react-router";
import { Client, Provider } from "urql";
import { fromValue, mergeMap, pipe } from "wonka";
import { TranslateContext } from "@/lib/context/translate-context";
import en from "@/lib/i18n/locales/en";
import type { Egress, EgressQuota, QuotaState } from "@/lib/networking";
import {
  NextDataContext,
  type NextData,
  type ProviderHealth,
} from "@/next/data/next-data";
import type {
  NetworkingAction,
  NetworkingData,
} from "@/next/features/networking/data";
import { EgressPage } from "@/next/features/networking/EgressPage";
import { SpeedLimitControl } from "@/next/features/SpeedLimitDialog";
import { nextEn } from "@/next/i18n/en";
import {
  SettingsShellProvider,
  type PanelFlags,
} from "@/next/pages/settings/framework";
import { SearchRegistry } from "@/next/pages/settings/search";
import { SETTINGS_REDIRECTS } from "@/next/pages/settings/redirects";
import { AttentionBlock, ProvidersBlock } from "@/next/shell/rail-blocks";
import "@/next/fonts.css";
import "@/next/theme.css";

const MIB = 1024 ** 2;
const GIB = 1024 ** 3;
const TIB = 1024 ** 4;
// The period every capped egress is in: October, resetting at midnight UTC on the first.
const periodStart = Date.UTC(2026, 9, 1);
const periodEnd = Date.UTC(2026, 10, 1);
const windowStart = periodStart;
const windowEnd = periodEnd;
const caps = (rest: Partial<EgressQuota>): EgressQuota => ({
  downloadBytes: null,
  uploadSoftBytes: null,
  uploadTrickleBps: 2048 * 1024,
  uploadHardBytes: null,
  period: "MONTHLY",
  resetTimeMinutesLocal: 0,
  weeklyResetWeekday: "MON",
  monthlyResetDay: 1,
  ...rest,
});
const spent = (
  usedBytes: number,
  capBytes: number | null,
  state: QuotaState = "NORMAL",
) => ({
  usedBytes,
  remainingBytes: capBytes === null ? null : Math.max(0, capBytes - usedBytes),
  state,
});
const egress = (id: number, name: string, rest: Partial<Egress>): Egress => ({
  id,
  name,
  bindingKind: "SOURCE_ADDRESS",
  interfaceName: null,
  sourceAddress: `192.0.2.${10 + id}`,
  addresses: [],
  enabled: true,
  downloadBps: null,
  uploadBps: null,
  health: "UP",
  reasons: [],
  quota: caps({}),
  quotaUsage: {
    down: spent(0, null),
    up: spent(0, null),
    state: "NORMAL",
    periodStartEpochMs: null,
    periodEndEpochMs: null,
    timezone: { name: "UTC", offsetSeconds: 0 },
  },
  ...rest,
});
// System last, as a daemon may list it; the table puts it first.
const egresses: Egress[] = [
  egress(1, "WAN Fiber", {
    uploadBps: 5 * MIB,
    quota: caps({ downloadBytes: TIB }),
    quotaUsage: {
      down: spent(400 * GIB, TIB),
      up: spent(30 * GIB, null),
      state: "NORMAL",
      periodStartEpochMs: periodStart,
      periodEndEpochMs: periodEnd,
      timezone: { name: "UTC", offsetSeconds: 0 },
    },
  }),
  egress(2, "LTE standby", {
    downloadBps: 2 * MIB,
    quota: caps({ downloadBytes: 20 * GIB, uploadHardBytes: 2 * GIB }),
    quotaUsage: {
      down: spent(20 * GIB, 20 * GIB, "STOPPED"),
      up: spent(GIB, 2 * GIB),
      state: "STOPPED",
      periodStartEpochMs: periodStart,
      periodEndEpochMs: periodEnd,
      timezone: { name: "UTC", offsetSeconds: 0 },
    },
    health: "DOWN",
    reasons: [{ code: "QUOTA_REACHED", message: "Quota reached" }],
  }),
  egress(0, "System", { bindingKind: "SYSTEM", sourceAddress: null }),
];
const data: NetworkingData = {
  egressInterfaces: egresses,
  proxyProfiles: [],
  proxyPools: [],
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

const saved: { name: string; variables: Record<string, unknown> }[] = [];
const action: NetworkingAction = async (document, variables) => {
  const definition = document.definitions.find(
    (entry) => entry.kind === "OperationDefinition",
  );
  saved.push({
    name:
      definition?.kind === "OperationDefinition"
        ? (definition.name?.value ?? "")
        : "",
    variables,
  });
  return null;
};
// The global limits the daemon holds, one per direction, and every write the page sends through the client.
let bandwidth: {
  downloadBps: number | null;
  uploadBps: number | null;
  split: { usenetPct: number } | null;
} = {
  downloadBps: 25 * MIB,
  uploadBps: null,
  split: null,
};
// What the daemon holds each side to: the split's shares of the download limit, or the whole limit each with no split.
const splitState = () => {
  const cap = bandwidth.downloadBps;
  const share = (pct: number) =>
    cap === null ? null : bandwidth.split ? Math.round((cap * pct) / 100) : cap;
  const usenet = bandwidth.split?.usenetPct ?? 100;
  return {
    inForce: bandwidth.split,
    needsDownloadLimit: cap === null,
    usenetBps: share(usenet),
    torrentBps: share(bandwidth.split ? 100 - usenet : 100),
  };
};
const sent: { name: string; variables: Record<string, unknown> }[] = [];
const actionsRef: { current: { save: () => void; revert: () => void } | null } =
  { current: null };
Object.assign(window, {
  egressQuotaFixture: { saved, sent, actions: actionsRef },
});

// The page's reads and the limits' save, answered at once from the fixture.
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
          if (operation.kind === "mutation")
            sent.push({
              name,
              variables: operation.variables as Record<string, unknown>,
            });
          if (name === "SetBandwidth")
            bandwidth = (operation.variables as { input: typeof bandwidth })
              .input;
          const answer =
            name === "EgressQuotas"
              ? { egressInterfaces: egresses }
              : name === "EgressLimits"
                ? {
                    // `egresses=one` leaves System alone.
                    egressInterfaces:
                      new URLSearchParams(location.search).get("egresses") ===
                      "one"
                        ? egresses.filter((egress) => egress.id === 0)
                        : egresses,
                  }
                : name === "Bandwidth"
                  ? { networking: { bandwidth } }
                  : name === "BandwidthSplit"
                    ? { networking: { bandwidthSplit: splitState() } }
                    : name === "SetBandwidth"
                      ? { setBandwidth: bandwidth }
                      : name === "SetEgressQuota"
                        ? {
                            setEgressQuota: {
                              id: (operation.variables as { id: number }).id,
                            },
                          }
                        : name === "UpdateEgress"
                          ? {
                              updateEgressInterface: {
                                id: (operation.variables as { id: number }).id,
                              },
                            }
                          : {};
          return fromValue({
            operation,
            data: answer,
            stale: false,
            hasNext: false,
          });
        }),
      ),
  ],
});

// What the rail reads while the metered egress has spent its allowance.
const blockedBy = (windowEndsAtEpochMs: number | null): NextData => ({
  version: "fixture",
  update: undefined,
  speed: 0,
  peakSpeed: 0,
  isPaused: false,
  pausedClasses: [],
  resumeAt: null,
  speedLimit: 0,
  downloadBlock: {
    kind: "EGRESS_QUOTA",
    egressId: 2,
    egressName: "LTE standby",
    usedBytes: 20 * GIB,
    limitBytes: 20 * GIB,
    remainingBytes: 0,
    windowStartsAtEpochMs: windowStart,
    windowEndsAtEpochMs,
    timezone: { name: "UTC", offsetSeconds: 0 },
    scheduledSpeedLimit: null,
    speedLimitInForce: null,
    speedLimitBySchedule: false,
  },
  queue: {} as NextData["queue"],
  categories: [],
  refreshCategories: () => {},
  historyCount: 0,
  refreshHistoryCount: () => {},
  providers: [],
  providersLoaded: true,
  holdoffs: [],
  connection: { status: "connected", isDisconnected: false, isPolling: false },
  torrents: "on",
  torrentPresence: {
    available: true,
    enabled: true,
    jobs: false,
    running: false,
    windingDown: false,
    windDown: null,
  },
  diskVolumes: [],
});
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

const query = new URLSearchParams(location.search);
const screen = query.get("screen") ?? "egress";
const dictionary = { ...en, ...nextEn } as Record<string, string>;
const status = document.getElementById("status")!;
const shell = {
  search: query.get("search") ?? "",
  actionsRef,
  controlsHost: document.getElementById("controls"),
  registry: new SearchRegistry(),
  setFlags: (flags: PanelFlags) => {
    status.textContent =
      `${flags.dirty ? "dirty" : "clean"} ${typeof flags.status === "string" ? flags.status : ""}`.trim();
  },
};

/** Where a settings address lands once the route table has had its say. */
function Landed() {
  return <output aria-label="Landed at">{useLocation().pathname}</output>;
}

function Redirects() {
  return useRoutes([
    {
      path: "settings",
      children: [
        ...SETTINGS_REDIRECTS,
        { path: ":panel/*", element: <Landed /> },
      ],
    },
  ]);
}

// Six servers, listed in configured order with their active connections; one carries a cause line.
const provider = (
  host: string,
  connectionsActive: number,
  rest: Partial<ProviderHealth> = {},
): ProviderHealth => ({
  host,
  port: 563,
  label: host,
  tier: "BACKUP",
  state: "HEALTHY",
  activity: connectionsActive ? "DOWNLOADING" : "IDLE",
  activityUntilEpochMs: null,
  connectionsOpen: connectionsActive,
  connectionsBusy: connectionsActive,
  connectionsActive,
  connectionsMax: 20,
  connectionsConfigured: 20,
  capacityPenaltyUntilEpochMs: null,
  measuredLatencyMs: null,
  bodyLatencyMs: null,
  bodyTransferMs: null,
  bodyLatencyBand: null,
  bodyPipelineDepth: 1,
  bodyPipeliningPinnedSequential: false,
  successCount: 0,
  failureCount: 0,
  consecutiveFailures: 0,
  prematureDeaths: 0,
  ...rest,
});
const providers = [
  provider("idle-a.example", 0),
  provider("busy-3.example", 3),
  provider("idle-b.example", 0, { connectionsOpen: 2 }),
  provider("busy-12.example", 12),
  provider("degraded-1.example", 1, { activity: "DEGRADED" }),
  provider("busy-7.example", 7),
];

function Fixture() {
  if (screen === "providers") {
    // `count` keeps the first that many servers.
    const count = Number(query.get("count") ?? providers.length);
    return (
      <NextDataContext.Provider
        value={{
          ...blockedBy(null),
          providers: providers.slice(0, count),
          providersLoaded: true,
        }}
      >
        <aside style={{ width: 300 }}>
          <ProvidersBlock />
        </aside>
      </NextDataContext.Provider>
    );
  }
  if (screen === "banner" || screen === "banner-open-ended") {
    const block = blockedBy(screen === "banner" ? windowEnd : null);
    return (
      <NextDataContext.Provider value={block}>
        <aside style={{ width: 300 }}>
          <AttentionBlock />
        </aside>
      </NextDataContext.Provider>
    );
  }
  if (screen === "redirect") return <Redirects />;
  if (screen === "limits") {
    // The queue header's button, with nothing holding downloads back; `torrents=off` turns torrents off.
    const idle = blockedBy(null);
    const off = query.get("torrents") === "off";
    return (
      <NextDataContext.Provider
        value={{
          ...idle,
          ...(off
            ? {
                torrents: "off",
                torrentPresence: {
                  ...idle.torrentPresence,
                  enabled: false,
                },
              }
            : {}),
          speedLimit: null,
          downloadBlock: { ...idle.downloadBlock, kind: "NONE" },
        }}
      >
        <SpeedLimitControl />
      </NextDataContext.Provider>
    );
  }
  return (
    <NextDataContext.Provider value={torrentsOn}>
      <EgressPage
        data={data}
        egresses={egresses}
        action={action}
        busy={false}
      />
    </NextDataContext.Provider>
  );
}

createRoot(document.getElementById("root")!).render(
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
      <MemoryRouter initialEntries={[query.get("from") ?? "/"]}>
        <SettingsShellProvider {...shell}>
          <main className="mx-auto max-w-[1400px] p-8">
            <Fixture />
          </main>
        </SettingsShellProvider>
      </MemoryRouter>
    </TranslateContext.Provider>
  </Provider>,
);
