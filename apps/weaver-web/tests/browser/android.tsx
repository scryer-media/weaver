// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The setup code leaves the address before anything else reads it, as in the app.
import "@/lib/setup-fragment";
import { useState } from "react";
import { createRoot } from "react-dom/client";
import { createBrowserRouter } from "react-router";
import { RouterProvider } from "react-router/dom";
import { Client, CombinedError, Provider, type OperationResult } from "urql";
import { empty, fromValue, make, mergeMap, pipe } from "wonka";
import { androidApp, startAndroidBridge } from "@/lib/android-bridge";
import {
  holdKeyboardUntilEnter,
  keepFocusOnRemoval,
  returnToKeptFocus,
  steerRemoteArrows,
} from "@/lib/android-focus";
import { applyAppearance, readEntryAppearance } from "@/lib/appearance";
import { TranslateContext } from "@/lib/context/translate-context";
import { translateDictionary } from "@/lib/i18n";
import { noteAuthStatus } from "@/lib/login-required";
import type { PairedDevicePlatform, PairingAnswer } from "@/lib/pairing";
import en from "@/lib/i18n/locales/en";
import type { GraphqlJobData } from "@/lib/job-types";
import type { TorrentData } from "@/lib/torrents";
import { useTouchLayout } from "@/next/components/use-touch-layout";
import {
  NextDataContext,
  useDnsProfileReads,
  type NextData,
} from "@/next/data/next-data";
import type { QueueStateCount } from "@/next/data/queue-page";
import { nextEn } from "@/next/i18n/en";
import { AnalyzerPage } from "@/next/pages/AnalyzerPage";
import { DownloadsPage } from "@/next/pages/DownloadsPage";
import { HistoryPage } from "@/next/pages/HistoryPage";
import { JobDetailPage } from "@/next/pages/JobDetailPage";
import { LogsPage } from "@/next/pages/LogsPage";
import { OauthConsentPage } from "@/next/pages/OauthConsentPage";
import { MorePage } from "@/next/pages/MorePage";
import PairPage from "@/next/pages/PairPage";
import { MonitoringRoute } from "@/next/pages/monitoring/dashboards";
import { SettingsPage } from "@/next/pages/settings/SettingsPage";
import SetupPage from "@/next/pages/SetupPage";
import { FirstRunGate } from "@/next/features/FirstRunGate";
import { LinkPage } from "@/next/pages/TvLinkPage";
import { SystemInfoPage } from "@/next/pages/SystemInfoPage";
import { applyTvViewport } from "@/next/shell/shell-layout";
import {
  failedJob,
  tvHistory,
  tvOutputFiles,
  tvPeers,
  tvQueue,
  tvSnapshot,
  tvStateCounts,
  tvTorrentFiles,
  tvTorrents,
} from "./tv-jobs";
import { rulesAnswer } from "./rules-api";
import { applyRss, tvNetworkFlow, tvNetworking, tvRss } from "./tv-settings";
import "@/next/fonts.css";
import "@/next/theme.css";

/*
 * The whole interface as the Android app's WebView shows it, on synthetic
 * data: every screen under one browser router, the bridge started as the app
 * starts it, and a daemon that answers each read with an empty or small
 * result. `?tv-jobs` gives it one job of every kind, in the queue and in
 * history, torrents included; `?tv-settings` a network and RSS feeds;
 * `?no-history` leaves history empty, and `?just-ended` calls a finished job
 * a queue item still, as the server may. Nothing leaves the page.
 */

const query = new URLSearchParams(location.search);
Object.assign(window, {
  androidFixture: {
    sent: [] as { name: string; variables: unknown }[],
    asked: [] as string[],
    form: null as string | null,
  },
});
const fixture = (
  window as unknown as {
    androidFixture: {
      sent: { name: string; variables: unknown }[];
      asked: string[];
      form: string | null;
    };
  }
).androidFixture;

applyAppearance({ ...readEntryAppearance(), progressColors: [] });
startAndroidBridge();
applyTvViewport();
if (androidApp() === "tv") {
  keepFocusOnRemoval();
  steerRemoteArrows();
  holdKeyboardUntilEnter();
  returnToKeptFocus();
}
fixture.form = androidApp();

// The app's own window, as the daemon tells it, with `device` set.
if (query.has("device"))
  noteAuthStatus({ enabled: false, authenticated: true, deviceSession: true });

// Pairing as the daemon holds it, for the test to change.
const devices = {
  enabled: query.has("allowed"),
  paired: [
    {
      id: 7,
      platform: "ANDROID_PHONE" as PairedDevicePlatform,
      lastSeenAt: Date.now(),
    },
    {
      id: 8,
      platform: "MAC" as PairedDevicePlatform,
      lastSeenAt: Date.now() - 86_400_000,
    },
  ],
  apps: [
    {
      grantId: 3,
      clientName: "Scryer",
      redirectHost: "scryer.lan",
      scope: "control",
      linkedAt: 0,
      lastUsedAt: 0,
    },
  ],
  pairing: {
    code: "K7P2XQ",
    expiresAt: Date.now() + 232_000,
    pausedUntil: null,
  } as PairingAnswer,
};
Object.assign(fixture, { devices });
const deviceMutations: Record<string, (variables: never) => unknown> = {
  SetOtherDevices: ({ enabled }: { enabled: boolean }) => {
    devices.enabled = enabled;
    return { setOtherDevices: { enabled } };
  },
  RemovePairedDevice: ({ id }: { id: number }) => {
    devices.paired = devices.paired.filter((device) => device.id !== id);
    return { removePairedDevice: true };
  },
  RevokeOauthApp: ({ grantId }: { grantId: number }) => {
    devices.apps = devices.apps.filter((app) => app.grantId !== grantId);
    return { revokeOauthApp: true };
  },
  OpenPairing: () => ({ openPairing: { ...devices.pairing } }),
  ClosePairing: () => ({ closePairing: true }),
};

const TV_JOBS = query.has("tv-jobs");
const TV_SETTINGS = query.has("tv-settings");
const JOB_COUNT = Number(query.get("jobs") ?? "6");
const jobs: GraphqlJobData[] = Array.from(
  { length: JOB_COUNT },
  (_, index) => ({
    id: index + 1,
    name: `Fixture.Release.${index + 1}.1080p`,
    displayTitle: `Fixture Release ${index + 1}`,
    originalTitle: `Fixture.Release.${index + 1}.1080p`,
    status: index === 0 ? "DOWNLOADING" : "QUEUED",
    progressPercent: index === 0 ? 42 : 0,
    totalBytes: 4_000_000_000,
    downloadedBytes: index === 0 ? 1_680_000_000 : 0,
    optionalRecoveryBytes: 0,
    optionalRecoveryDownloadedBytes: 0,
    phaseProgress: [],
    failedBytes: 0,
    health: 1000,
    hasPassword: false,
    category: null,
    metadata: [],
    protocol: "USENET",
    priority: "NORMAL",
    tags: [],
  }),
);
const pageOf = (items: GraphqlJobData[]) => ({
  items,
  totalCount: items.length,
  categoryCounts: [],
  protocolCounts: [{ protocol: "USENET", count: items.length }],
  stateCounts: [] as QueueStateCount[],
  remainingBytes: 0,
  etaTotalBytes: 0,
  etaDownloadedBytes: 0,
  etaThrough: [],
  latestCursor: String(items.length),
});
let queuePage = TV_JOBS
  ? {
      ...pageOf(tvQueue),
      stateCounts: tvStateCounts,
      remainingBytes: 2_800_000_000,
    }
  : pageOf(jobs);
// Every follower of the queue hears a change the test makes, as from the daemon.
const queueFollowers = new Set<(page: typeof queuePage) => void>();
Object.assign(fixture, {
  removeJob: (id: number) => {
    queuePage = pageOf(queuePage.items.filter((job) => job.id !== id));
    for (const follower of queueFollowers) follower(queuePage);
  },
  editJob: (id: number, fields: Partial<GraphqlJobData>) => {
    queuePage = pageOf(
      queuePage.items.map((job) =>
        job.id === id ? { ...job, ...fields } : job,
      ),
    );
    for (const follower of queueFollowers) follower(queuePage);
  },
  noDamage: () => {
    failedJob.damaged = 0;
  },
  // The queue with nothing left to fetch, its jobs in these states.
  nothingLeft: (stateCounts: QueueStateCount[]) => {
    queuePage = { ...queuePage, stateCounts, remainingBytes: 0 };
    for (const follower of queueFollowers) follower(queuePage);
  },
  torrent: (id: number) => tvTorrents.find((torrent) => torrent.id === id),
  editTorrent: (id: number, fields: Partial<TorrentData>) =>
    Object.assign(
      tvTorrents.find((torrent) => torrent.id === id)!,
      fields,
    ),
  // The row is drawn anew among the paused ones, as after a pause.
  pauseJob: (id: number) => {
    const moved = queuePage.items.filter((job) => job.id === id);
    queuePage = pageOf([
      ...queuePage.items.filter((job) => job.id !== id),
      ...moved.map((job) => ({ ...job, status: "PAUSED" as const })),
    ]);
    for (const follower of queueFollowers) follower(queuePage);
  },
  appearance: (mode: "SYSTEM" | "LIGHT" | "DARK") =>
    applyAppearance({ ...readEntryAppearance(), mode, progressColors: [] }),
});

// The General panel's settings, so its controls are live rather than waiting.
const settings = {
  dataDir: "/data",
  intermediateDir: "",
  completeDir: "",
  cleanupAfterExtract: true,
  deleteFailedJobFiles: true,
  historyRetentionDays: 90,
  maxRetries: 3,
  propagationDelaySecs: 0,
  maxConcurrentNzbs: 10,
  enableSrrdbLookup: false,
  duplicatePolicy: {
    strictActiveOrSuccess: "BLOCK",
    strictFailedOrCancelled: "WARN",
    articleLayoutActiveOrSuccess: "PAUSE",
    articleLayoutFailedOrCancelled: "WARN",
    articleSet: "WARN",
    normalizedName: "WARN",
  },
};
const hardwareOption = (profile: string, threads: number) => ({
  profile,
  sevenzDecodeMemoryBytes: threads * 256 * 1024 ** 2,
  decodeThreads: threads,
  extractThreads: threads,
  maxConcurrentDownloads: null,
});

const NO_HISTORY = {
  items: [],
  totalCount: 0,
  counts: { all: 0, success: 0, failure: 0 },
  categoryCounts: [],
  protocolCounts: [],
};
const historyItem = (id: number, name: string, state: string) => ({
  id,
  name,
  protocol: "USENET",
  displayTitle: name,
  originalTitle: name,
  status: state,
  error: state === "FAILED" ? "3 articles missing, not enough recovery" : null,
  totalBytes: 1024 ** 3,
  downloadedBytes: 1024 ** 3,
  health: 1000,
  hasPassword: false,
  category: null,
  tags: [],
  createdAt: "2026-12-15T10:00:00Z",
  completedAt: "2026-12-15T10:05:00Z",
  archivedAt: null,
  deleteOperation: null,
});

const scriptSetup = {
  scriptDirectory: "/data/scripts",
  executionEnabled: false,
  concurrency: 32,
  terminationGraceSeconds: 10,
  pythonInterpreter: "/usr/bin/python3",
  powershellInterpreter: null,
  batchInterpreter: null,
  goInterpreter: null,
};
/** A toolchain the daemon offers to install. */
const scriptRuntime = (runtime: "PYTHON" | "GO") => ({
  runtime,
  state: "NOT_INSTALLED",
  version: null,
  lineState: null,
  received: null,
  total: null,
  error: null,
  autoUpdate: false,
  availableSafe: null,
  availableUnsafe: null,
  offered: [],
  checking: false,
  checkError: null,
});
// SMB shares: one saved, and what a test says of the network. A share the page
// adds or removes is there, or gone, at the next read.
let smbShares = [
  {
    id: 4,
    name: "Tower media",
    host: "tower.lan",
    port: 445,
    share: "media",
    username: "weaver",
    domain: "",
    hasPassword: true,
    requireEncryption: true,
    verifyUploads: true,
  },
];
const shareRoutes = () => ({
  networkFlow: {
    consumers: smbShares.map(({ id, name }) => ({ id, name, kind: "SHARE" })),
  },
});
const shareFollowers = new Set<() => void>();
const smbServer = (id: number, name: string, address: string) => ({
  id,
  addresses: [address],
  port: 445,
  name,
  workgroup: null,
  domain: null,
  via: ["MDNS"],
});
const smbSearch = (state: "RUNNING" | "DONE") => ({
  state,
  outcome: state === "DONE" ? "OK" : null,
  dropped: 0,
  servers: [
    smbServer(1, "NAS", "192.0.2.20"),
    smbServer(2, "LIVINGROOM-PC", "192.0.2.31"),
    smbServer(3, "Backup box", "192.0.2.40"),
  ],
});
const inherited = { state: "INHERIT", value: null };
const smbCategories = [
  {
    id: 7,
    name: "tv",
    destDir: null,
    aliases: "series",
    torrentRoute: false,
    unpack: null,
    contentLayout: null,
    incompleteDir: null,
    incompleteOff: false,
    uploadCap: inherited,
    seeding: {
      ratioGoal: inherited,
      seedTimeGoalMinutes: inherited,
      inactiveGoalMinutes: inherited,
      mode: inherited,
      action: inherited,
    },
    shareDest: { shareId: 4, folder: "tv" },
  },
];

const answers: Record<string, unknown> = {
  get SmbShares() {
    return { smbShares };
  },
  get SmbShareNames() {
    return { smbShares: smbShares.map(({ id, name }) => ({ id, name })) };
  },
  OauthClient: { oauthClient: { name: "Another app" } },
  AddSmbShare: { addSmbShare: { id: 9 } },
  UpdateSmbShare: { updateSmbShare: { id: 4 } },
  DeleteSmbShare: { deleteSmbShare: true },
  TestSmbShare: {
    testSmbShare: {
      outcome: "OK",
      freeBytes: 3 * 1024 ** 4,
      totalBytes: 8 * 1024 ** 4,
    },
  },
  FindSmbServers: { findSmbServers: smbSearch("RUNNING") },
  SmbServerSearch: { smbServerSearch: smbSearch("RUNNING") },
  CategoryEditor: { categories: smbCategories },
  UpdateCategory: { updateCategory: smbCategories[0] },
  SmbHostShares: {
    smbHostShares: {
      outcome: "OK",
      shares: ["media", "downloads", "backups", "public"],
    },
  },
  NextHistoryPage: {
    historyPage: query.has("no-history")
      ? NO_HISTORY
      : {
          items: TV_JOBS
            ? tvHistory
            : [
                historyItem(901, "Finished.Release.2026", "COMPLETE"),
                historyItem(902, "Broken.Release.2026", "FAILED"),
              ],
          totalCount: 2,
          counts: { all: 2, success: 1, failure: 1 },
          categoryCounts: [],
          protocolCounts: [{ protocol: "USENET", count: 2 }],
        },
  },
  NextHistorySample: { historyPage: { items: [] } },
  get QueuePage() {
    return { queuePage };
  },
  StorageVolumes: { systemInfo: { configuredStorage: [] } },
  Settings: { settings, globalState: null },
  ArchivePasswordSettings: {
    archivePasswordSettings: { hasPasswords: false, passwordFile: null },
  },
  HardwareProfile: {
    hardwareProfile: {
      selected: "BALANCED",
      active: "BALANCED",
      scheduled: null,
      recommended: "BALANCED",
      available: ["EFFICIENT", "BALANCED", "PERFORMANCE"],
      options: [
        hardwareOption("EFFICIENT", 2),
        hardwareOption("BALANCED", 4),
        hardwareOption("PERFORMANCE", 8),
      ],
      detected: { memoryBytes: 8 * 1024 ** 3, cores: 4 },
    },
  },
  FirstRunSetup: { firstRunSetup: { pending: true } },
  SaveFirstRunTorrents: { updateSettings: { torrent: { enabled: true } } },
  get OtherDevices() {
    return {
      otherDevices: { enabled: devices.enabled, devices: devices.paired },
    };
  },
  get OauthConnectedApps() {
    return { oauthConnectedApps: devices.apps };
  },
  Servers: {
    servers: query.has("tv-settings")
      ? [
          {
            id: 1,
            host: "news.example.com",
            port: 563,
            tls: true,
            connections: 20,
            active: true,
            supportsPipelining: true,
            priority: 0,
            backfill: false,
            retentionDays: 0,
            maxDownloadSpeed: 0,
          },
        ]
      : [],
  },
  FirstRunConnections: { proxyProfiles: [] },
  Categories: { categories: [] },
  SystemInfo: {
    systemInfo: {
      version: "0.0.0",
      uptimeSeconds: 60,
      deployment: "fixture",
      operatingSystem: "fixture",
      architecture: "aarch64",
      databaseEngine: "SQLITE",
      compute: {
        physicalCores: 4,
        logicalCores: 4,
        cgroupLimit: null,
        decoderTier: "NEON",
        simdFeatures: [],
        kernels: [],
      },
      memory: {
        totalBytes: 8 * 1024 ** 3,
        availableAtStartupBytes: 4 * 1024 ** 3,
        cgroupLimitBytes: null,
        effectiveLimitBytes: 8 * 1024 ** 3,
      },
      primaryStorage: {
        storageClass: "SSD",
        filesystem: "ext4",
        startupRandomReadIops: 90_000,
      },
      volumes: [],
      configuredStorage: [],
    },
  },
  FirstRunScripts: {
    postProcessingSettings: scriptSetup,
    scriptRuntimes: [scriptRuntime("PYTHON"), scriptRuntime("GO")],
  },
  SetPostProcessingSettings: { setPostProcessingSettings: scriptSetup },
  UnacceptableExtensions: {
    postProcessingSettings: {
      unacceptableExtensions: ["exe"],
      unwantedExtensionAction: "FAIL_JOB",
    },
  },
};

// What a test has an operation answer instead: other data, or a refusal by its code.
const refusals: Record<string, string> = {};
const given = new Set<string>();
Object.assign(fixture, {
  answer: (name: string, data: unknown) => {
    delete refusals[name];
    given.add(name);
    Object.defineProperty(answers, name, { value: data, configurable: true });
  },
  /** Another device adds a share of this name. */
  shareAdded: (name: string) => {
    smbShares = [...smbShares, { ...smbShares[0]!, id: 12, name }];
    for (const follower of shareFollowers) follower();
  },
  refuse: (name: string, code: string) => {
    refusals[name] = code;
  },
  finishSmbSearch: () => {
    answers.SmbServerSearch = { smbServerSearch: smbSearch("DONE") };
  },
});
if (TV_SETTINGS) {
  answers.WebhookEventFacts = {
    webhookEventFacts: [{ event: "JOB_FINISHED", facts: [] }],
  };
  answers.WebhookRoutes = {
    webhookRoutes: [{ kind: "DEFAULT", feedId: null, feedName: null }],
  };
  answers.SecretNames = { secrets: [] };
  answers.Networking = tvNetworking;
  answers.NetworkFlow = { networkFlow: tvNetworkFlow };
  answers.SpeedTest = {
    bandwidthProviders: [
      {
        id: "speed",
        name: "Speed",
        host: "speed.example.com",
        needsServer: false,
      },
    ],
    speedTestRuns: [],
  };
  Object.defineProperty(answers, "RssSettings", {
    get: tvRss,
    configurable: true,
  });
}
/** What a read of one job is answered, with `?tv-jobs`. */
function jobAnswer(name: string, { id, jobId }: Record<string, unknown>) {
  if (!TV_JOBS) return undefined;
  const job = Number(id ?? jobId);
  if (name === "TvJob" || name === "JobDetail") {
    const snapshot = tvSnapshot(queuePage.items, job);
    return {
      jobDetailSnapshot: query.has("just-ended")
        ? {
            ...snapshot,
            queueItem: snapshot.queueItem ?? snapshot.historyItem,
            historyItem: null,
          }
        : snapshot,
    };
  }
  if (name === "JobOutputFiles") return { jobOutputFiles: tvOutputFiles(job) };
  if (name === "TorrentPeers")
    return { torrent: { id: job, peerConnections: tvPeers } };
  return undefined;
}

/** What a subscription is first told, with `?tv-jobs` or `?tv-settings`. */
function firstUpdate(name: string, { id }: Record<string, unknown>) {
  if (TV_SETTINGS && name === "NetworkFlowUpdates")
    return { networkFlow: tvNetworkFlow };
  if (!TV_JOBS) return undefined;
  if (name === "TorrentSummaryUpdates")
    return {
      torrentRowUpdates: {
        fullUpdate: true,
        torrents: tvTorrents,
        removedIds: [],
      },
    };
  if (name === "TorrentUpdates" || name === "TorrentReason")
    return {
      torrentUpdates: tvTorrents.find((torrent) => torrent.id === id) ?? null,
    };
  if (name === "TorrentFileUpdates") {
    const items = tvTorrentFiles(Number(id));
    return {
      torrentFileUpdates: { items, totalCount: items.length, nextCursor: null },
    };
  }
  return undefined;
}

/** What a change that went through leaves behind. */
function applied(name: string, variables: Record<string, unknown>) {
  if (name === "AddSmbShare") {
    const { password: _, ...input } = variables.input as Omit<
      (typeof smbShares)[number],
      "id" | "hasPassword"
    > & { password?: string };
    smbShares = [...smbShares, { ...input, id: 9, hasPassword: true }];
  } else if (name === "MoveJobToTop") {
    queuePage = pageOf([
      ...queuePage.items.filter((job) => job.id === variables.id),
      ...queuePage.items.filter((job) => job.id !== variables.id),
    ]);
    for (const follower of queueFollowers) follower(queuePage);
  } else if (name === "DeleteSmbShare") {
    smbShares = smbShares.filter(({ id }) => id !== variables.id);
  }
}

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
          if (operation.kind !== "teardown") fixture.asked.push(name);
          if (operation.kind === "teardown") return empty;
          if (operation.kind === "subscription")
            return make<OperationResult>((observer) => {
              const first = firstUpdate(
                name,
                operation.variables as Record<string, unknown>,
              );
              if (first !== undefined)
                queueMicrotask(() =>
                  observer.next({
                    operation,
                    data: first,
                    stale: false,
                    hasNext: true,
                  }),
                );
              if (name === "SmbShareRoutes") {
                const follower = () =>
                  observer.next({
                    operation,
                    data: shareRoutes(),
                    stale: false,
                    hasNext: true,
                  });
                shareFollowers.add(follower);
                queueMicrotask(follower);
                return () => shareFollowers.delete(follower);
              }
              if (name !== "QueuePageUpdates") return () => {};
              const follower = (page: typeof queuePage) =>
                observer.next({
                  operation,
                  data: { queuePageUpdates: page },
                  stale: false,
                  hasNext: true,
                });
              queueFollowers.add(follower);
              queueMicrotask(() => follower(queuePage));
              return () => queueFollowers.delete(follower);
            });
          if (operation.kind === "mutation")
            fixture.sent.push({ name, variables: operation.variables });
          const refused = refusals[name];
          if (refused !== undefined)
            return fromValue({
              operation,
              error: new CombinedError({
                graphQLErrors: [
                  { message: "refused", extensions: { code: refused } },
                ],
              }),
              stale: false,
              hasNext: false,
            } as OperationResult);
          if (operation.kind === "mutation")
            applied(name, operation.variables as Record<string, unknown>);
          return fromValue({
            operation,
            data: given.has(name)
              ? answers[name]
              : (deviceMutations[name]?.(operation.variables as never) ??
                applyRss(name, operation.variables) ??
                (TV_SETTINGS
                  ? rulesAnswer(name, operation.variables)
                  : undefined) ??
                jobAnswer(
                  name,
                  operation.variables as Record<string, unknown>,
                ) ??
                answers[name]),
            stale: false,
            hasNext: false,
          } as OperationResult);
        }),
      ),
  ],
});

const nextData: NextData = {
  version: "0.17.9",
  update: undefined,
  speed: 0,
  peakSpeed: 0,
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
  // `?scripts=off` is a server that offers none.
  scriptsOffered: query.get("scripts") !== "off",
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
      totalItems: queuePage.totalCount,
      queuedItems: jobs.length - 1,
      activeItems: 1,
      pausedItems: 0,
    },
    stateCounts: queuePage.stateCounts,
    categories: [],
    totalCount: jobs.length,
    isLoading: false,
    error: null,
    refresh: () => {},
  },
  categories: query.has("categories")
    ? [{ ...smbCategories[0], name: "linux" }]
    : [],
  refreshCategories: () => {},
  historyCount: 0,
  refreshHistoryCount: () => {},
  providers: [],
  providersLoaded: true,
  holdoffs: [],
  diskVolumes: [],
  connection: { status: "connected", isDisconnected: false, isPolling: false },
};

const basename = "/tests/browser/android.html";
const router = createBrowserRouter(
  [
    { index: true, element: <DownloadsPage /> },
    { path: "link", element: <LinkPage /> },
    { path: "oauth/authorize", element: <OauthConsentPage /> },
    { path: "history", element: <HistoryPage /> },
    { path: "jobs/:id", element: <JobDetailPage /> },
    { path: "monitoring/:dashboard?", element: <MonitoringRoute /> },
    { path: "system-info", element: <SystemInfoPage /> },
    { path: "logs", element: <LogsPage /> },
    { path: "more/:group?", element: <MorePage /> },
    { path: "tools/analyzer", element: <AnalyzerPage /> },
    {
      path: "settings",
      children: [
        { index: true, element: <SettingsPage /> },
        { path: ":panel/*", element: <SettingsPage /> },
      ],
    },
  ],
  { basename },
);

// A screen is opened by path from the test, as a link in the rail would open it.
Object.assign(fixture, {
  navigate: (path: string) => void router.navigate(path),
});

/** The touch layout as the hook and as the variant see it, for the test to compare. */
function TouchProbe() {
  const touch = useTouchLayout();
  return (
    <span
      data-testid="touch-probe"
      data-touch={String(touch)}
      className="block wv-touch:hidden"
    />
  );
}

function Root() {
  const [torrents, setTorrents] = useState<"on" | "off" | "unknown">(
    TV_JOBS ? "on" : "off",
  );
  const [downloadBlock, setBlock] = useState(nextData.downloadBlock);
  const dnsProfiles = useDnsProfileReads();
  // A hold on every download, as the daemon reports one: "WIFI", "SERVER_QUOTA".
  const holdDownloads = (kind: NextData["downloadBlock"]["kind"]) =>
    setBlock({ ...nextData.downloadBlock, kind });
  Object.assign(fixture, { setTorrents, holdDownloads });
  if (query.get("screen") === "setup")
    return (
      <SetupPage
        environment={{
          // An address the app pins, as it does on the device.
          bindEditable: false,
          deployment: "android",
          authenticatedAccess: true,
          codeRequired: true,
        }}
      />
    );
  if (query.get("screen") === "first-run")
    return (
      <FirstRunGate>
        <span data-testid="fixture-app" />
      </FirstRunGate>
    );
  if (query.get("screen") === "pair")
    return (
      <PairPage
        onSignIn={
          query.has("login")
            ? () => Object.assign(fixture, { signingIn: true })
            : undefined
        }
      />
    );
  return (
    <NextDataContext.Provider
      value={{
        ...nextData,
        ...dnsProfiles,
        downloadBlock,
        torrents,
        torrentPresence:
          torrents === "unknown"
            ? undefined
            : { ...nextData.torrentPresence!, enabled: torrents === "on" },
      }}
    >
      <RouterProvider router={router} />
    </NextDataContext.Provider>
  );
}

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
      <TouchProbe />
      <Root />
    </TranslateContext.Provider>
  </Provider>,
);
