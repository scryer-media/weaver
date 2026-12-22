// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The setup code leaves the address before anything else reads it, as in the app.
import "@/lib/setup-fragment";
import { useState } from "react";
import { createRoot } from "react-dom/client";
import { createBrowserRouter, Navigate } from "react-router";
import { RouterProvider } from "react-router/dom";
import { Client, Provider, type OperationResult } from "urql";
import { empty, fromValue, make, mergeMap, pipe } from "wonka";
import { androidApp, startAndroidBridge } from "@/lib/android-bridge";
import {
  holdKeyboardUntilEnter,
  keepFocusOnRemoval,
  steerRemoteArrows,
} from "@/lib/android-focus";
import { applyAppearance, readEntryAppearance } from "@/lib/appearance";
import { TranslateContext } from "@/lib/context/translate-context";
import { translateDictionary } from "@/lib/i18n";
import { noteAuthStatus } from "@/lib/login-required";
import type { PairedDevicePlatform, PairingAnswer } from "@/lib/pairing";
import en from "@/lib/i18n/locales/en";
import type { GraphqlJobData } from "@/lib/job-types";
import { useTouchLayout } from "@/next/components/use-touch-layout";
import { NextDataContext, type NextData } from "@/next/data/next-data";
import { nextEn } from "@/next/i18n/en";
import { AnalyzerPage } from "@/next/pages/AnalyzerPage";
import { DownloadsPage } from "@/next/pages/DownloadsPage";
import { HistoryPage } from "@/next/pages/HistoryPage";
import { JobDetailPage } from "@/next/pages/JobDetailPage";
import { LogsPage } from "@/next/pages/LogsPage";
import { MorePage } from "@/next/pages/MorePage";
import PairPage from "@/next/pages/PairPage";
import { MonitoringRoute } from "@/next/pages/monitoring/dashboards";
import { SettingsPage } from "@/next/pages/settings/SettingsPage";
import SetupPage from "@/next/pages/SetupPage";
import { FirstRunGate } from "@/next/features/FirstRunSetup";
import { SystemInfoPage } from "@/next/pages/SystemInfoPage";
import "@/next/fonts.css";
import "@/next/theme.css";

/*
 * The whole interface as the Android app's WebView shows it, on synthetic
 * data: every screen under one browser router, the bridge started as the app
 * starts it, and a daemon that answers each read with an empty or small
 * result. Nothing leaves the page.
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
if (androidApp() === "tv") {
  keepFocusOnRemoval();
  steerRemoteArrows();
  holdKeyboardUntilEnter();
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
  stateCounts: [],
  remainingBytes: 0,
  etaTotalBytes: 0,
  etaDownloadedBytes: 0,
  etaThrough: [],
  latestCursor: String(items.length),
});
let queuePage = pageOf(jobs);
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
  // The row is drawn anew among the paused ones, as after a pause.
  pauseJob: (id: number) => {
    const moved = queuePage.items.filter((job) => job.id === id);
    queuePage = pageOf([
      ...queuePage.items.filter((job) => job.id !== id),
      ...moved.map((job) => ({ ...job, status: "PAUSED" as const })),
    ]);
    for (const follower of queueFollowers) follower(queuePage);
  },
  appearance: (mode: "LIGHT" | "DARK") =>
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

const answers: Record<string, unknown> = {
  NextHistoryPage: {
    historyPage: {
      items: [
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
  get OtherDevices() {
    return {
      otherDevices: { enabled: devices.enabled, devices: devices.paired },
    };
  },
  get OauthConnectedApps() {
    return { oauthConnectedApps: devices.apps };
  },
  Servers: { servers: [] },
  UnacceptableExtensions: {
    postProcessingSettings: {
      unacceptableExtensions: ["exe"],
      unwantedExtensionAction: "FAIL_JOB",
    },
  },
};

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
          return fromValue({
            operation,
            data:
              deviceMutations[name]?.(operation.variables as never) ??
              answers[name],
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
    timezoneName: "",
    scheduledSpeedLimit: null,
    speedLimitInForce: null,
    speedLimitBySchedule: false,
  },
  queue: {
    summary: {
      totalItems: jobs.length,
      queuedItems: jobs.length - 1,
      activeItems: 1,
      pausedItems: 0,
    },
    stateCounts: [],
    categories: [],
    totalCount: jobs.length,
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

const basename = "/tests/browser/android.html";
const router = createBrowserRouter(
  [
    { index: true, element: <DownloadsPage /> },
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
        { index: true, element: <Navigate to="general" replace /> },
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
  const [torrents, setTorrents] = useState<"on" | "off" | "unknown">("off");
  const [downloadBlock, setBlock] = useState(nextData.downloadBlock);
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
