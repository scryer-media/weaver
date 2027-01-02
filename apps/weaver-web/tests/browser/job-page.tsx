// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { createRoot } from "react-dom/client";
import { createBrowserRouter } from "react-router";
import { RouterProvider } from "react-router/dom";
import { Client, Provider, type OperationResult } from "urql";
import { empty, fromValue, make, mergeMap, pipe } from "wonka";
import { applyAppearance, readEntryAppearance } from "@/lib/appearance";
import { TranslateContext } from "@/lib/context/translate-context";
import { translateDictionary } from "@/lib/i18n";
import en from "@/lib/i18n/locales/en";
import type { GraphqlJobData } from "@/lib/job-types";
import type { Egress, NetworkRoute } from "@/lib/networking";
import type { ProxyProfile } from "@/lib/proxies";
import { NextDataContext, type NextData } from "@/next/data/next-data";
import { nextEn } from "@/next/i18n/en";
import { DownloadsPage } from "@/next/pages/DownloadsPage";
import { HistoryPage } from "@/next/pages/HistoryPage";
import { JobDetailPage } from "@/next/pages/JobDetailPage";
import "@/next/fonts.css";
import "@/next/theme.css";

/*
 * The job page on synthetic data, as the app draws it: Downloads and History
 * with the job's pane beside or over them, and the job's own screen. One
 * download is running, one finished, one just finished and still answered
 * from the queue, and any other id is no job at all.
 * `?path=` opens a screen, `?job=` a list's pane, and `?held` keeps the
 * job's snapshot from arriving, so it stays loading.
 * `?mode=LIGHT` draws the light palette. Nothing leaves the page.
 */

const query = new URLSearchParams(location.search);
applyAppearance({
  ...readEntryAppearance(),
  mode: query.get("mode") === "LIGHT" ? "LIGHT" : "DARK",
  progressColors: [],
});

const GB = 1024 ** 3;
const now = Date.now();
const LIVE = 7;
const DONE = 12;
const JUST_DONE = 13;

// A download well on its way: two servers serving it, its recovery set skipped so far.
const liveTotal = 30.8 * GB;
const liveDone = 25.5 * GB;
const live = {
  id: LIVE,
  name: "Big.Buck.Bunny.2160p60.HDR.x265",
  protocol: "NZB",
  displayTitle: "Big Buck Bunny 2160p60",
  originalTitle: "Big.Buck.Bunny.2160p60.HDR.x265",
  status: "DOWNLOADING",
  downloadWait: null,
  downloadWaitReason: null,
  downloadWaitServers: [],
  downloadWaitDetail: null,
  downloadRetryAtEpochMs: null,
  progressPercent: (liveDone / liveTotal) * 100,
  totalBytes: liveTotal,
  downloadedBytes: liveDone,
  optionalRecoveryBytes: 1.6 * GB,
  optionalRecoveryDownloadedBytes: 0,
  remainingBytes: liveTotal - liveDone,
  wantedBytes: liveTotal,
  phaseProgress: [
    {
      phase: "DOWNLOADING",
      completedBytes: liveDone,
      totalBytes: liveTotal,
      progressPercent: (liveDone / liveTotal) * 100,
      rateBps: 48_600_000,
      estimatedRemainingMs: 117_000,
      startedAtEpochMs: now - 562_000,
      updatedAtEpochMs: now,
    },
  ],
  failedBytes: 0,
  health: 1000,
  hasPassword: false,
  category: "Films",
  tags: [],
  metadata: [],
  outcome: null,
  error: null,
  outputDir: null,
  createdAt: new Date(now - 570_000).toISOString(),
};

// A finished download: verified, unpacked and moved, four films delivered.
const doneTotal = 6.0 * GB;
const doneStart = now - 3_600_000;
const done = {
  id: DONE,
  name: "Sintel.2010.2160p.Open.Movie",
  protocol: "NZB",
  displayTitle: "Sintel 2160p",
  originalTitle: "Sintel.2010.2160p.Open.Movie",
  status: "COMPLETE",
  progressPercent: 100,
  totalBytes: doneTotal,
  downloadedBytes: doneTotal,
  optionalRecoveryBytes: 0.4 * GB,
  optionalRecoveryDownloadedBytes: 0.1 * GB,
  failedBytes: 0,
  health: 1000,
  hasPassword: false,
  category: "Films",
  tags: [],
  outputDir: "/storage/Download/Weaver/Films/Sintel 2160p",
  createdAt: new Date(doneStart).toISOString(),
  completedAt: new Date(doneStart + 168_000).toISOString(),
  deleteOperation: null,
  metadata: [],
  outcome: "COMPLETE",
  error: null,
  failedForMemory: false,
  archivedAt: null,
};

const span = (from: number, to: number | null) => ({
  startedAt: from,
  endedAt: to,
  state: to === null ? "RUNNING" : "COMPLETE",
  label: null,
});
const snapshots: Record<number, unknown> = {
  [LIVE]: {
    queueItem: live,
    historyItem: null,
    jobTimeline: {
      startedAt: now - 570_000,
      endedAt: null,
      outcome: null,
      lanes: [
        {
          stage: "PENDING_DOWNLOAD",
          spans: [span(now - 570_000, now - 562_000)],
        },
        { stage: "DOWNLOADING", spans: [span(now - 562_000, null)] },
        { stage: "VERIFYING", spans: [] },
        { stage: "EXTRACTING", spans: [] },
      ],
      extractionGroups: [],
    },
    jobEvents: [
      {
        kind: "JOB_CREATED",
        jobId: LIVE,
        fileId: null,
        message: "Added from Big.Buck.Bunny.2160p60.HDR.x265.nzb",
        timestamp: now - 570_000,
        cursor: "1",
      },
      {
        kind: "DOWNLOAD_STARTED",
        jobId: LIVE,
        fileId: null,
        message: "Downloading 61 files from 2 servers",
        timestamp: now - 562_000,
        cursor: "2",
      },
    ],
    jobEventCount: 2,
    serverAttribution: [
      {
        serverId: 1,
        serverHost: "news.primary.example",
        articles: 31_204,
        wireBytes: 21.9 * GB,
      },
      {
        serverId: 2,
        serverHost: "news.backup.example",
        articles: 5_118,
        wireBytes: 3.6 * GB,
      },
    ],
    downloadSummary: null,
  },
  [DONE]: {
    queueItem: null,
    historyItem: done,
    jobTimeline: {
      startedAt: doneStart,
      endedAt: doneStart + 168_000,
      outcome: "COMPLETE",
      lanes: [
        {
          stage: "PENDING_DOWNLOAD",
          spans: [span(doneStart, doneStart + 4_000)],
        },
        {
          stage: "DOWNLOADING",
          spans: [span(doneStart + 4_000, doneStart + 128_000)],
        },
        {
          stage: "VERIFYING",
          spans: [span(doneStart + 128_000, doneStart + 141_000)],
        },
        {
          stage: "EXTRACTING",
          spans: [span(doneStart + 141_000, doneStart + 166_000)],
        },
        {
          stage: "FINAL_MOVE",
          spans: [span(doneStart + 166_000, doneStart + 168_000)],
        },
      ],
      extractionGroups: [],
    },
    jobEvents: [
      {
        kind: "JOB_COMPLETED",
        jobId: DONE,
        fileId: null,
        message: "Verified, extracted and moved 4 files",
        timestamp: doneStart + 168_000,
        cursor: "9",
      },
    ],
    jobEventCount: 1,
    serverAttribution: [
      {
        serverId: 1,
        serverHost: "news.primary.example",
        articles: 8_640,
        wireBytes: 6.0 * GB,
      },
    ],
    downloadSummary: null,
  },
};
// The queue's record of a job that just ended: it names no finish time.
const { completedAt: _, ...ended } = done;
snapshots[JUST_DONE] = {
  ...(snapshots[DONE] as object),
  queueItem: { ...ended, id: JUST_DONE, status: "COMPLETED" },
  historyItem: null,
};
const doneFiles = [
  ["Sintel 2160p.mkv", 4.6],
  ["Sintel 2160p.en.srt", 0.0001],
  ["Sintel 2160p.nfo", 0.00001],
  ["Sintel making of 1080p.mkv", 1.3],
].map(([name, size]) => ({
  name: String(name),
  path: `${done.outputDir}/${name}`,
  sizeBytes: Number(size) * GB,
}));
const filesOf = (id: number) => ({
  jobOutputFiles:
    id === DONE
      ? {
          outputDir: done.outputDir,
          files: doneFiles,
          totalBytes: doneFiles.reduce((sum, file) => sum + file.sizeBytes, 0),
          totalCount: doneFiles.length,
          archived: false,
          nextCursor: null,
        }
      : {
          outputDir: null,
          files: [],
          totalBytes: 0,
          totalCount: 0,
          archived: false,
          nextCursor: null,
        },
});

// The routes the servers leave on: the primary through a WireGuard proxy, the backup direct.
const egresses: Egress[] = [
  {
    id: 0,
    name: "System",
    addresses: ["192.0.2.21"],
    bindingKind: "SYSTEM",
    interfaceName: null,
    sourceAddress: null,
    enabled: true,
    downloadBps: null,
    uploadBps: null,
    health: "UP",
    reason: null,
  },
];
const proxies: ProxyProfile[] = [
  {
    id: 1,
    name: "Amsterdam",
    kind: "WIRE_GUARD",
    enabled: true,
    host: "amsterdam.fixture.invalid",
    port: 51820,
    dnsServers: [],
    tunnelAddresses: ["10.0.0.1/32"],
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
    hasPrivateKey: true,
    hasPassphrase: false,
    hasPresharedKey: false,
  },
];
const viaProxy: NetworkRoute = {
  failover: "HOLD",
  legs: [
    {
      egressId: 0,
      weight: 100,
      path: {
        kind: "LADDER",
        directFallback: false,
        rungs: [{ kind: "PROXY", proxyId: 1, poolId: null, chainIds: [] }],
      },
    },
  ],
};
const direct: NetworkRoute = {
  failover: "REDISTRIBUTE",
  legs: [{ egressId: 0, weight: 100, path: { kind: "DIRECT" } } as never],
};
const leg = (
  consumer: string,
  route: NetworkRoute,
  open: number,
  bytesPerSecond: number,
) => ({
  ...route.legs[0]!,
  consumer,
  consumerKind: "SERVER",
  position: 0,
  target: open,
  open,
  opening: 0,
  state: "UP",
  reason: null,
  pinnedAddress: null,
  sourceAddress: "192.0.2.21:45123",
  bytesPerSecond,
  selectedRung: route === viaProxy ? 0 : null,
  selectedProxyId: route === viaProxy ? 1 : null,
});
const networkFlow = {
  sampledAt: Math.floor(now / 1000),
  consumers: [
    {
      key: "server:1",
      id: 1,
      name: "news.primary.example",
      kind: "SERVER",
      cap: 40,
      route: viaProxy,
    },
    {
      key: "server:2",
      id: 2,
      name: "news.backup.example",
      kind: "SERVER",
      cap: 10,
      route: direct,
    },
  ],
  proxies,
  proxyPools: [],
  egresses,
  legs: [
    leg("server:1", viaProxy, 40, 41_800_000),
    leg("server:2", direct, 10, 6_800_000),
  ],
  pools: [],
};
const networking = {
  egressInterfaces: egresses,
  proxyProfiles: proxies,
  proxyPools: [],
  discoverNetworkInterfaces: [],
  platformNetworking: {
    operatingSystem: "UNKNOWN",
    egressBindingKinds: ["SYSTEM"],
    sourceAddressHint: null,
    container: false,
    bridgeNetworkSuspected: false,
    notes: [],
  },
  servers: [],
  rssFeeds: [],
};

// Downloads lists the running job ahead of two queued ones, History the finished one.
const queued = (id: number, title: string, gb: number): GraphqlJobData => ({
  id,
  name: title.replaceAll(" ", "."),
  displayTitle: title,
  originalTitle: title.replaceAll(" ", "."),
  status: "QUEUED",
  progressPercent: 0,
  totalBytes: gb * GB,
  downloadedBytes: 0,
  optionalRecoveryBytes: 0,
  optionalRecoveryDownloadedBytes: 0,
  phaseProgress: [],
  failedBytes: 0,
  health: 1000,
  hasPassword: false,
  category: "Films",
  metadata: [],
  protocol: "USENET",
  priority: "NORMAL",
  tags: [],
});
const queueItems: GraphqlJobData[] = [
  {
    ...queued(LIVE, live.displayTitle, 30.8),
    status: "DOWNLOADING",
    progressPercent: live.progressPercent,
    downloadedBytes: liveDone,
    phaseProgress: live.phaseProgress,
  } as GraphqlJobData,
  queued(8, "Tears of Steel 2160p", 6.3),
  queued(9, "Cosmos Laundromat 1080p", 2.1),
];
const queuePage = {
  items: queueItems,
  totalCount: queueItems.length,
  categoryCounts: [],
  protocolCounts: [{ protocol: "USENET", count: queueItems.length }],
  stateCounts: [],
  remainingBytes: queueItems.reduce(
    (sum, job) => sum + job.totalBytes - job.downloadedBytes,
    0,
  ),
  etaTotalBytes: 0,
  etaDownloadedBytes: 0,
  etaThrough: [],
  latestCursor: "3",
};
const historyRow = {
  id: DONE,
  name: done.name,
  protocol: "USENET",
  displayTitle: done.displayTitle,
  originalTitle: done.originalTitle,
  status: "COMPLETE",
  error: null,
  totalBytes: doneTotal,
  downloadedBytes: doneTotal,
  health: 1000,
  hasPassword: false,
  category: "Films",
  tags: [],
  createdAt: done.createdAt,
  completedAt: done.completedAt,
  archivedAt: null,
  deleteOperation: null,
};

const answers: Record<string, unknown> = {
  QueuePage: { queuePage },
  NextHistoryPage: {
    historyPage: {
      items: [historyRow],
      totalCount: 1,
      counts: { all: 1, success: 1, failure: 0 },
      categoryCounts: [],
      protocolCounts: [{ protocol: "USENET", count: 1 }],
    },
  },
  NextHistorySample: { historyPage: { items: [] } },
  StorageVolumes: { systemInfo: { configuredStorage: [] } },
  DuplicateSnapshot: { duplicateSnapshot: null },
  Networking: networking,
  NetworkFlow: { networkFlow },
  VpnProxyOrigins: { vpnProviderAccounts: [], vpnProxyLinks: [] },
};

const asked: string[] = [];
Object.assign(window, { jobPageFixture: { asked } });
declare global {
  interface Window {
    jobPageFixture?: unknown;
  }
}
const held = query.has("held");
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
          if (operation.kind === "teardown") return empty;
          asked.push(name);
          const id = Number(
            (operation.variables as Record<string, unknown>)?.id ??
              (operation.variables as Record<string, unknown>)?.jobId,
          );
          const data =
            name === "Job"
              ? { jobDetailSnapshot: snapshots[id] ?? null }
              : name === "JobDetailUpdates"
                ? snapshots[id]
                  ? { jobDetailUpdates: snapshots[id] }
                  : undefined
                : name === "JobOutputFiles"
                  ? filesOf(id)
                  : name === "QueuePageUpdates"
                    ? { queuePageUpdates: queuePage }
                    : name === "NetworkFlowUpdates"
                      ? { networkFlow }
                      : answers[name];
          // A held snapshot never comes; the job's stream says nothing until it does.
          if (
            (held && (name === "Job" || name === "JobDetailUpdates")) ||
            data === undefined
          )
            return operation.kind === "subscription" || name === "Job"
              ? make<OperationResult>(() => () => {})
              : fromValue({
                  operation,
                  data: undefined,
                  stale: false,
                  hasNext: false,
                } as OperationResult);
          return fromValue({
            operation,
            data,
            stale: false,
            hasNext: operation.kind === "subscription",
          } as OperationResult);
        }),
      ),
  ],
});

const nextData: NextData = {
  version: "0.17.9",
  update: undefined,
  speed: 48_600_000,
  peakSpeed: 52_000_000,
  isPaused: false,
  pausedClasses: [],
  torrents: "off",
  torrentPresence: {
    available: true,
    enabled: false,
    jobs: false,
    running: false,
    windingDown: false,
    windDown: null,
  },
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
    summary: {
      totalItems: queueItems.length,
      queuedItems: 2,
      activeItems: 1,
      pausedItems: 0,
    },
    stateCounts: [],
    categories: [],
    totalCount: queueItems.length,
    isLoading: false,
    error: null,
    refresh: () => {},
  },
  categories: [],
  refreshCategories: () => {},
  historyCount: 1,
  refreshHistoryCount: () => {},
  providers: [],
  providersLoaded: true,
  holdoffs: [],
  diskVolumes: [],
  connection: { status: "connected", isDisconnected: false, isPolling: false },
};

const router = createBrowserRouter(
  [
    { index: true, element: <DownloadsPage /> },
    { path: "history", element: <HistoryPage /> },
    { path: "jobs/:id", element: <JobDetailPage /> },
  ],
  { basename: "/tests/browser/job-page.html" },
);
// `?path=/jobs/7` opens a screen the way a link in the app would.
const start = query.get("path");
if (start) void router.navigate(start, { replace: true });
Object.assign(window.jobPageFixture as object, {
  navigate: (path: string) => void router.navigate(path),
});

createRoot(document.getElementById("root")!).render(
  <Provider value={client}>
    <TranslateContext.Provider
      value={{
        t: (key, values) =>
          translateDictionary(
            { ...en, ...nextEn } as Record<string, string>,
            key,
            values,
          ),
        uiLanguage: "eng",
        selectedLanguage: { code: "eng", label: "English" },
        setLanguagePreference: () => {},
      }}
    >
      <NextDataContext.Provider value={nextData}>
        <RouterProvider router={router} />
      </NextDataContext.Provider>
    </TranslateContext.Provider>
  </Provider>,
);
