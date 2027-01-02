// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useMemo, useState, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter, Route, Routes } from "react-router";
import { Client, CombinedError, Provider, type OperationResult } from "urql";
import {
  filter,
  fromValue,
  make,
  mergeMap,
  pipe,
  share,
  takeUntil,
} from "wonka";
import { startAndroidBridge } from "@/lib/android-bridge";
import { TranslateContext } from "@/lib/context/translate-context";
import en from "@/lib/i18n/locales/en";
import {
  NextDataContext,
  type NextData,
  type ProviderHealth,
} from "@/next/data/next-data";
import {
  torrentsStateFrom,
  type TorrentPresence,
} from "@/next/data/torrents-shown";
import { nextEn } from "@/next/i18n/en";
import { MonitoringRoute } from "@/next/pages/monitoring/dashboards";
import "@/next/fonts.css";
import "@/next/theme.css";

// As the app starts it: it does nothing where the page has no Android app.
startAndroidBridge();

// The dashboard Monitoring opens on.
const start =
  new URLSearchParams(location.search).get("dashboard") ?? "integrity";
const presence: TorrentPresence = {
  available: true,
  enabled: true,
  jobs: false,
  running: false,
  windingDown: false,
  windDown: null,
};
// With `?full`, the overview reads as a busy server's: two providers at
// work, two disks on long paths, a queue, 30 days of use and a speed that
// moves every two seconds.
const full = new URLSearchParams(location.search).has("full");
// With `?paused` too, every one of that queue's jobs is paused.
const paused = new URLSearchParams(location.search).has("paused");
const GB = 1024 ** 3;
const MB = 1024 ** 2;
const dayKey = (date: Date) =>
  `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, "0")}-${String(date.getDate()).padStart(2, "0")}`;
const totals = (bytes: number) => ({
  bytes,
  articlesTried: Math.round(bytes / 750_000),
  articlesSucceeded: Math.round(bytes / 750_000),
  downSeconds: 0,
  bytesUploaded: 0,
  events: 0,
  durationMs: 0,
});
const days = Array.from({ length: 30 }, (_, index) => {
  const date = new Date();
  date.setDate(date.getDate() - (29 - index));
  return {
    day: dayKey(date),
    ...totals(Math.round((40 + ((index * 37) % 90)) * GB)),
  };
});
const usageHistory = {
  today: days[29].day,
  todayStartEpochSec: Math.floor(new Date().setHours(0, 0, 0, 0) / 1000),
  total: {
    kind: "SERVER",
    id: "all",
    today: totals(86.2 * GB),
    week: totals(612.4 * GB),
    month: totals(2.31 * 1024 * GB),
    allTime: totals(48.7 * 1024 * GB),
    days,
  },
  finishedToday: { complete: 12, partial: 1, failed: 1 },
};
const configuredStorage = [
  {
    labels: ["Downloads", "Complete"],
    path: "/mnt/storage/media-library/usenet/downloads/complete/television-series",
    error: null,
    drive: "/mnt/storage",
    capacityCaveat: null,
    capacity: {
      totalBytes: 7.3 * 1024 * GB,
      usedBytes: 5.1 * 1024 * GB,
      freeBytes: 2.2 * 1024 * GB,
    },
  },
  {
    labels: ["Intermediate"],
    path: "/var/lib/weaver/scratch/intermediate-downloads/in-progress-articles",
    error: null,
    drive: "/var/lib/weaver",
    capacityCaveat: null,
    capacity: {
      totalBytes: 480 * GB,
      usedBytes: 131 * GB,
      freeBytes: 349 * GB,
    },
  },
];
const provider = (
  host: string,
  tier: string,
  open: number,
  busy: number,
  max: number,
): ProviderHealth => ({
  host,
  port: 563,
  label: host,
  tier,
  state: "HEALTHY",
  activity: "DOWNLOADING",
  activityUntilEpochMs: null,
  connectionsOpen: open,
  connectionsBusy: busy,
  connectionsActive: busy,
  connectionsMax: max,
  connectionsConfigured: max,
  capacityPenaltyUntilEpochMs: null,
  measuredLatencyMs: 38,
  bodyLatencyMs: 41,
  bodyTransferMs: 12,
  bodyLatencyBand: null,
  bodyPipelineDepth: 2,
  bodyPipeliningPinnedSequential: false,
  successCount: 182_000,
  failureCount: 140,
  consecutiveFailures: 0,
  prematureDeaths: 0,
  serverId: tier === "PRIMARY" ? 1 : 2,
  stateSinceEpochMs: Date.UTC(2026, 0, 5, 12),
  pinnedAddress: null,
});
const providers = [
  provider("news.primary-provider.example", "PRIMARY", 30, 27, 30),
  provider("eu.backup-block-account.example", "BACKUP", 12, 4, 20),
];
// A minute of readings, rising as the queue gets going.
const SPEEDS = Array.from(
  { length: 30 },
  (_, index) => (18 + Math.min(13, index * 0.9) + ((index * 7) % 5) * 0.6) * MB,
);
const queuePage = {
  items: [],
  totalCount: 6,
  categoryCounts: [],
  protocolCounts: [],
  stateCounts: paused
    ? [{ state: "PAUSED", count: 6 }]
    : [
        { state: "DOWNLOADING", count: 2 },
        { state: "QUEUED", count: 4 },
      ],
  remainingBytes: paused ? 0 : 24 * GB,
  etaTotalBytes: paused ? 0 : 31 * GB,
  etaDownloadedBytes: 7 * GB,
  etaThrough: [],
  latestCursor: "0",
};

const asked: string[] = [];
Object.assign(window, { monitoringFixture: { asked } });

// Every dashboard's read is answered at once, with nothing recorded; a
// subscription stays open and pushes nothing.
const client = new Client({
  url: "http://fixture.invalid/graphql",
  exchanges: [
    () => (operations) => {
      // A read torn down before its answer gets none, as with a fetch.
      const shared = pipe(operations, share);
      return pipe(
        shared,
        filter((operation) => operation.kind !== "teardown"),
        mergeMap((operation) => {
          const definition = operation.query.definitions.find(
            (entry) => entry.kind === "OperationDefinition",
          );
          const name =
            definition?.kind === "OperationDefinition"
              ? (definition.name?.value ?? "")
              : "";
          if (operation.kind === "subscription")
            return full && name === "QueuePageUpdates"
              ? make<OperationResult>((observer) => {
                  observer.next({
                    operation,
                    data: { queuePageUpdates: queuePage },
                    stale: false,
                    hasNext: true,
                  });
                  return () => {};
                })
              : make<OperationResult>(() => () => {});
          asked.push(name);
          const teardown = pipe(
            shared,
            filter(
              (next) => next.kind === "teardown" && next.key === operation.key,
            ),
          );
          if (name === "Networking" || name === "NetworkFlow") {
            return pipe(
              fromValue({
                operation,
                error: new CombinedError({
                  graphQLErrors: [{ message: "forbidden" }],
                }),
              } as OperationResult),
              takeUntil(teardown),
            );
          }
          const data =
            name === "SystemInfo" ||
            name === "StorageVolumes" ||
            name === "MonitoringCompute"
              ? {
                  systemInfo: {
                    configuredStorage: full ? configuredStorage : [],
                    uptimeSeconds: 0,
                    version: "0.0.0",
                    compute: null,
                  },
                }
              : full && name === "OverviewUsage"
                ? { usageHistory }
                : full && name === "QueuePage"
                  ? { queuePage }
                  : {};
          // Answered a moment later, as a fetch is.
          return pipe(
            make<OperationResult>((observer) => {
              const timer = setTimeout(() => {
                observer.next({
                  operation,
                  data,
                  stale: false,
                  hasNext: false,
                });
                observer.complete();
              }, 5);
              return () => clearTimeout(timer);
            }),
            takeUntil(teardown),
          );
        }),
      );
    },
  ],
});

// The shell's data, as it reads with this presence and an empty queue.
const nextData: NextData = {
  version: "0.0.0",
  update: undefined,
  speed: 0,
  peakSpeed: 0,
  isPaused: false,
  pausedClasses: [],
  torrents: torrentsStateFrom(presence),
  torrentPresence: presence,
  scriptsOffered: true,
  crossSeedInBuild: true,
  crossSeeding: "ON",
  refreshCrossSeeding: () => {},
  searchInBuild: true,
  rssInBuild: true,
  i2pBrowsingInBuild: true,
  i2pBrowsing: "OFF",
  refreshI2pBrowsing: () => {},
  resumeAt: null,
  speedLimit: null,
  downloadBlock: {
    kind: "NONE",
    egressId: null,
    egressName: null,
    usedBytes: 0,
    limitBytes: 0,
    remainingBytes: 0,
    windowStartsAtEpochMs: null,
    windowEndsAtEpochMs: null,
    timezone: { name: null, offsetSeconds: 0 },
    scheduledSpeedLimit: null,
    speedLimitInForce: null,
    speedLimitBySchedule: false,
  },
  queue: {
    summary: { totalItems: 0, queuedItems: 0, activeItems: 0, pausedItems: 0 },
    stateCounts: [],
    categories: [],
    totalCount: 0,
    isLoading: false,
    error: null,
    refresh: () => {},
  },
  categories: [],
  refreshCategories: () => {},
  historyCount: 0,
  refreshHistoryCount: () => {},
  providers: [],
  providersLoaded: true,
  holdoffs: [],
  diskVolumes: [],
  connection: { status: "connected", isDisconnected: false, isPolling: false },
};

/** The shell's data, moving every two seconds with `?full`. */
function Data({ children }: { children: ReactNode }) {
  const [tick, setTick] = useState(0);
  useEffect(() => {
    if (!full) return;
    const timer = window.setInterval(() => setTick((n) => n + 1), 2000);
    return () => window.clearInterval(timer);
  }, []);
  const value = useMemo<NextData>(
    () =>
      full
        ? {
            ...nextData,
            speed: SPEEDS[Math.min(tick, SPEEDS.length - 1)],
            peakSpeed: Math.max(...SPEEDS.slice(0, tick + 1)),
            providers,
            queue: {
              ...nextData.queue,
              summary: {
                totalItems: 6,
                queuedItems: 4,
                activeItems: 2,
                pausedItems: 0,
              },
              totalCount: 6,
            },
          }
        : nextData,
    [tick],
  );
  return (
    <NextDataContext.Provider value={value}>
      {children}
    </NextDataContext.Provider>
  );
}

const dictionary = { ...en, ...nextEn } as Record<string, string>;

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
      <MemoryRouter initialEntries={[`/monitoring/${start}`]}>
        <Data>
          <Routes>
            <Route
              path="/monitoring/:dashboard?"
              element={<MonitoringRoute />}
            />
          </Routes>
        </Data>
      </MemoryRouter>
    </TranslateContext.Provider>
  </Provider>,
);
