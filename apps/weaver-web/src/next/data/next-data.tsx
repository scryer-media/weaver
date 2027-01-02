// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { JobProtocol } from "@/lib/job-types";
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
  use,
  type ReactNode,
} from "react";
import { useQuery, useSubscription } from "urql";
import type { DocumentNode } from "graphql";
import {
  isSocketDown,
  needsPolling,
  useGraphqlConnectionState,
  type GraphqlConnectionStatus,
} from "@/graphql/client";
import {
  DNS_PROFILE_CHOICES_QUERY,
  DNS_PROFILE_NAMES_QUERY,
} from "@/graphql/dns";
import { I2P_BROWSING_ENABLED_QUERY } from "@/graphql/i2p";
import type { DnsProfileChoice, DnsProfileName } from "@/lib/dns";
import {
  CATEGORIES_QUERY,
  HISTORY_JOBS_COUNT_QUERY,
  LIVE_METRICS_QUERY,
  LIVE_METRICS_SUBSCRIPTION,
  SERVER_HEALTH_QUERY,
  UPDATE_STATUS_QUERY,
  UPDATE_STATUS_SUBSCRIPTION,
  VERSION_QUERY,
} from "@/graphql/queries";
import {
  releaseNotification,
  type UpdateStatus,
} from "@/next/features/updates/update-notification";
import { androidApp } from "@/lib/android-bridge";
import { useReconnectPolling } from "@/lib/hooks/use-reconnect-polling";
import { useTranslate } from "@/lib/context/translate-context";
import {
  LiveJobDownloadRatesProvider,
  type DownloadBlockState,
  type DiskVolume,
} from "@/lib/context/live-data-context";
import type { JobDownloadRate } from "@/lib/live-job-download-rates";
import { noteDismissedConfirmations } from "./confirm-once";
import { formatRate } from "./format";
import { scriptsOffered, type ScriptOffer } from "./scripts-offered";
import { sameItems, shallowEqual, useSettled } from "./settled";
import {
  torrentsStateFrom,
  type TorrentPresence,
  type TorrentsState,
} from "./torrents-shown";
import {
  postingStateFrom,
  type PostingState,
  type UploadPresence,
} from "./posting-shown";
import {
  withLiveConnections,
  type ProviderConnections,
} from "./provider-connections";
import type { ProviderState } from "../i18n/labels";
import { useHistoryLiveRefresh } from "./use-history-live-refresh";
import { useLiveQueue, type LiveQueue } from "./use-live-queue";
import { usePageVisible, useVisibleInterval } from "./timers";
import {
  partPresence,
  partsInBuild,
  type PartPresence,
  type PartsAnswer,
} from "./parts-in-build";

/**
 * Everything the Next chrome needs, resolved once above the router.
 *
 * The rail carries live values on every screen — download and history counts,
 * throughput, provider load, attention items — so these queries belong to the
 * shell rather than to whichever page happens to be mounted. Pages read the
 * same context instead of opening a second subscription for the same data.
 */

/** How long a news server takes to answer. */
export type LatencyBand = "GOOD" | "MODERATE" | "SLOW";

export interface ProviderHealth {
  host: string;
  port: number;
  label: string;
  /** `PRIMARY` for the first configured server, `BACKUP` for the rest. */
  tier: "PRIMARY" | "BACKUP";
  state: ProviderState;
  /**
   * What the pool is doing with this server right now: `downloading`, `idle`,
   * `preparing`, `over_limit`, `cooling_down`, `degraded` or `disabled`. The
   * rail leads with this rather than with a connection fraction, which reads
   * as a fault whenever the daemon is deliberately holding back.
   */
  activity:
    | "DOWNLOADING"
    | "IDLE"
    | "PREPARING"
    | "OVER_LIMIT"
    | "COOLING_DOWN"
    | "DEGRADED"
    | "DISABLED";
  /** When the current activity is expected to end, when the daemon knows. */
  activityUntilEpochMs: number | null;
  connectionsOpen: number;
  connectionsBusy: number;
  connectionsActive: number;
  connectionsMax: number;
  connectionsConfigured: number;
  capacityPenaltyUntilEpochMs: number | null;
  /** The round trip last timed on this server; null until one has been. */
  measuredLatencyMs: number | null;
  bodyLatencyMs: number | null;
  bodyTransferMs: number | null;
  bodyLatencyBand: LatencyBand | null;
  /** How many BODYs the lanes keep in flight on this server; 1 is sequential. */
  bodyPipelineDepth: number;
  /** The lanes proved pipelining does not pay here, whatever the depth says. */
  bodyPipeliningPinnedSequential: boolean;
  successCount: number;
  failureCount: number;
  consecutiveFailures: number;
  prematureDeaths: number;
  /** Out of use: switched off by a fault, or a transport cooldown still running. */
  down?: boolean;
  /** The saved server id the data-used ledger counts it under. */
  serverId?: number | null;
  /** When the server was first seen in its current state, epoch ms. */
  stateSinceEpochMs?: number | null;
  /** The resolved address new connections dial, once a race has picked one. */
  pinnedAddress: string | null;
}

interface ProviderHoldoff {
  label: string;
  untilEpochMs: number;
}

interface LiveMetricsSnapshot {
  metrics: { currentDownloadSpeed: number };
  globalState: {
    isPaused: boolean;
    pausedClasses?: JobProtocol[];
    speedLimitBytesPerSec: number | null;
    resumeAtEpochMs?: number | null;
    classResumes?: { class: JobProtocol; resumeAtEpochMs: number }[];
    downloadBlock: DownloadBlockState & { diskVolumes?: DiskVolume[] };
  };
  providerHoldoffs?: ProviderHoldoff[];
  providerConnections?: ProviderConnections[];
  /** Per-job download rates on the same tick as the speed; only the push carries them. */
  jobDownloadRates?: JobDownloadRate[];
  torrents?: TorrentPresence;
  /** What every torrent downloads and uploads, added up; `speed` is Usenet's alone. */
  torrentRates?: { downloadBps: number; uploadBps: number };
  uploads?: UploadPresence;
}

/** A category as it is configured, not as the queue happens to use it. */
export interface ConfiguredCategory {
  id: number;
  name: string;
  destDir: string | null;
}

export interface NextData {
  version: string;
  /** A newer release to advertise, once one has both a version and a page to open. */
  update: { version: string; url: string } | undefined;
  speed: number;
  /** Highest speed seen since the tab opened; the rail and stat strip both note it. */
  peakSpeed: number;
  /** What every torrent downloads, added up, in bytes a second. */
  torrentDownSpeed: number;
  /** What every torrent uploads, added up, in bytes a second. */
  torrentUpSpeed: number;
  isPaused: boolean;
  /** The classes of job held paused as a whole, as `TORRENT`. */
  pausedClasses: readonly JobProtocol[];
  /**
   * Whether torrent things show. Read through `useTorrentsShown` or
   * `TorrentsOnly`, never here, so every screen hides the same things the
   * same way.
   */
  torrents: TorrentsState;
  /**
   * Whether torrents are on and the torrents there are; undefined until known.
   * Screens read it through `useTorrentAddsOffered`; only the Torrents panel
   * reads it here.
   */
  torrentPresence: TorrentPresence | undefined;
  /**
   * Whether posting things show. Read through `usePostingShown`, never
   * here.
   */
  posting: PostingState;
  /** Whether posting is on and the upload jobs there are; undefined until known. */
  uploadPresence: UploadPresence | undefined;
  /**
   * Whether the server offers scripts. Read through `useScriptsOffered`,
   * never here.
   */
  scriptsOffered: boolean;
  /**
   * Whether the server's build has cross-seeding. Read through
   * `useCrossSeedInBuild`, never here.
   */
  crossSeedInBuild: boolean;
  /**
   * Whether cross-seeding is on. Read through `useCrossSeedingOn` and
   * `useCrossSeedingPresence`, never here.
   */
  crossSeeding: PartPresence;
  /** Re-read whether cross-seeding is on after the setting is saved. */
  refreshCrossSeeding: () => void;
  /**
   * Whether the server's build has search sources. Read through
   * `useSearchInBuild` and `useCrossSeedSearchOn`, never here.
   */
  searchInBuild: boolean;
  /**
   * Whether the server's build has RSS feeds. Read through `useRssInBuild`,
   * never here.
   */
  rssInBuild: boolean;
  /**
   * Whether the server's build can browse I2P sites. Read through
   * `useI2pBrowsingInBuild`, never here.
   */
  i2pBrowsingInBuild: boolean;
  /**
   * Whether I2P sites can be browsed. Read through `useI2pBrowsingPresence`,
   * never here.
   */
  i2pBrowsing: PartPresence;
  /** Re-read whether I2P sites can be browsed after the setting is saved. */
  refreshI2pBrowsing: () => void;
  /** When a timed pause resumes on its own, in epoch milliseconds; null when none is set. */
  resumeAt: number | null;
  /** When the timed pause of every torrent lifts, in epoch milliseconds; null when none is set. */
  torrentsResumeAt: number | null;
  /** The configured download limit in bytes per second; null is no limit, and 0 lets nothing through. */
  speedLimit: number | null;
  downloadBlock: DownloadBlockState;
  /**
   * The destination volumes a download waits on or still writes to, each
   * with whether it is slow, its write rate and the bytes waiting for it;
   * empty while none is. Queue rows name theirs by label.
   */
  diskVolumes: readonly DiskVolume[];
  queue: LiveQueue;
  /**
   * The categories a person configured, in the order the daemon returns them.
   *
   * Deliberately not `queue.categories`, which is the set of categories the
   * jobs in the queue happen to carry: a configured category with nothing in
   * it right now is still a category you can filter by, and an empty rail is
   * not the same statement as "you have no categories".
   */
  categories: ConfiguredCategory[];
  /** Re-read the categories after a change made elsewhere in the interface. */
  refreshCategories: () => void;
  /** The saved DNS profiles a route can follow, and the System profile; undefined until read. */
  dnsRouteProfiles: DnsProfileChoice[] | undefined;
  /** The saved DNS profiles' names, for finding proxies; undefined until read. */
  dnsProfileNames: DnsProfileName[] | undefined;
  /** An editor shows the profiles: read them once, or again if the last read failed. */
  wantDnsProfiles: (read: DnsProfileRead) => void;
  /** Re-read the DNS profiles after one is saved or deleted. */
  refreshDnsProfiles: () => void;
  historyCount: number;
  /** Re-read the history count after a change made elsewhere in the interface. */
  refreshHistoryCount: () => void;
  providers: ProviderHealth[];
  /**
   * Whether `providers` is an answer. It is also empty before server health
   * first returns and while a read is failing, and neither of those says
   * that nothing is configured.
   */
  providersLoaded: boolean;
  holdoffs: ProviderHoldoff[];
  connection: {
    status: GraphqlConnectionStatus;
    isDisconnected: boolean;
    isPolling: boolean;
  };
}

const DEFAULT_DOWNLOAD_BLOCK: DownloadBlockState = {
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
};

const EMPTY_CATEGORIES: ConfiguredCategory[] = [];
const NO_DISK_VOLUMES: readonly DiskVolume[] = [];
const NO_CLASSES: readonly JobProtocol[] = [];
const sameClasses = (left: readonly string[], right: readonly string[]) =>
  left.length === right.length &&
  left.every((held, index) => held === right[index]);

function samePresence(
  left: TorrentPresence | UploadPresence | undefined,
  right: TorrentPresence | UploadPresence | undefined,
): boolean {
  return (
    left === right ||
    (left !== undefined && right !== undefined && shallowEqual(left, right))
  );
}
const EMPTY_PROVIDERS: ProviderHealth[] = [];
const EMPTY_HOLDOFFS: ProviderHoldoff[] = [];

/**
 * The whole value, new on every render of the provider, so its reader renders
 * in the provider's own pass each time: the queue's time-left estimate samples
 * on every render it gets and settles with the time between them. Exported so
 * a fixture can hand a screen the data it reads without the live streams.
 */
export const NextDataContext = createContext<NextData | null>(null);

/**
 * The provider's value, read a slice at a time.
 *
 * The speed moves several times a second and almost nothing else does, but a
 * context renders every reader again whenever its value changes: the rail, the
 * page and every panel under it redrew on each speed tick for a figure most of
 * them never show. The provider publishes here instead, and a reader renders
 * again only when what it asked for changes.
 */
interface NextDataStore {
  get: () => NextData;
  set: (data: NextData) => void;
  subscribe: (listener: () => void) => () => void;
}

function createNextDataStore(initial: NextData): NextDataStore {
  let data = initial;
  const listeners = new Set<() => void>();
  return {
    get: () => data,
    set: (next) => {
      if (next === data) {
        return;
      }
      data = next;
      for (const listener of listeners) {
        listener();
      }
    },
    subscribe: (listener) => {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
  };
}

const NextDataStoreContext = createContext<NextDataStore | null>(null);
const subscribeNowhere = () => () => {};

/**
 * The whole value, or only the named keys. Named, the caller renders again only
 * when one of them changes, not on every speed tick.
 */
export function useNextData(): NextData;
export function useNextData<K extends keyof NextData>(
  ...keys: K[]
): Pick<NextData, K>;
export function useNextData<K extends keyof NextData>(
  ...keys: K[]
): NextData | Pick<NextData, K> {
  const whole = keys.length === 0;
  const data = whole ? use(NextDataContext) : null;
  const picked = useNextDataSelector<Pick<NextData, K> | null>(
    (next) => (whole ? null : pick(next, keys)),
    samePick,
  );
  if (!whole) {
    return picked!;
  }
  if (!data) {
    throw new Error("useNextData must be used inside NextDataProvider");
  }
  return data;
}

function samePick<T extends object>(left: T | null, right: T | null): boolean {
  return (
    left === right ||
    (left !== null && right !== null && shallowEqual(left, right))
  );
}

/**
 * One figure worked out from the data, such as a count; the caller renders
 * again only when `isEqual` says it changed.
 */
export function useNextDataSelector<T>(
  select: (data: NextData) => T,
  isEqual: (left: T, right: T) => boolean = Object.is,
): T {
  const store = useContext(NextDataStoreContext);
  // Read only without a provider: under one, this context changes on every
  // render of it, and a slice reader is not to render with it.
  const fixture = store === null ? use(NextDataContext) : null;
  // The last answer, handed back while a new one is equal to it, so a reader
  // whose slice did not change sees the same value and does not render.
  const last = useRef<{ value: T } | null>(null);
  const getSnapshot = () => {
    const data = store?.get() ?? fixture;
    if (!data) {
      throw new Error("useNextData must be used inside NextDataProvider");
    }
    const value = select(data);
    if (last.current !== null && isEqual(last.current.value, value)) {
      return last.current.value;
    }
    last.current = { value };
    return value;
  };
  return useSyncExternalStore(
    store?.subscribe ?? subscribeNowhere,
    getSnapshot,
  );
}

function pick<K extends keyof NextData>(
  data: NextData,
  keys: readonly K[],
): Pick<NextData, K> {
  const picked = {} as Pick<NextData, K>;
  for (const key of keys) {
    picked[key] = data[key];
  }
  return picked;
}

/** The two reads of the saved DNS profiles: what a route editor offers, and the names a proxy editor offers. */
export type DnsProfileRead = "ROUTE" | "PROXY_NAME";

/**
 * One read of the saved DNS profiles, shared by every editor that offers them.
 * Like the categories it is read once and again after a change made here, but
 * only from the first editor that asks, so a screen without one sends nothing.
 * A failed read is not kept: the next editor that opens asks again.
 */
function useWantedProfiles<T>(query: DocumentNode) {
  const [wanted, setWanted] = useState(false);
  const [{ data, fetching }, reexecute] = useQuery<{ dnsProfiles: T[] }>({
    query,
    pause: !wanted,
  });
  const state = useRef({ wanted, failed: false });
  useLayoutEffect(() => {
    state.current = {
      wanted,
      failed: wanted && !fetching && data === undefined,
    };
  }, [data, fetching, wanted]);
  const want = useCallback(() => {
    if (!state.current.wanted) {
      state.current = { wanted: true, failed: false };
      setWanted(true);
    } else if (state.current.failed) {
      state.current = { wanted: true, failed: false };
      reexecute({ requestPolicy: "network-only" });
    }
  }, [reexecute]);
  const refresh = useCallback(() => {
    if (state.current.wanted) {
      reexecute({ requestPolicy: "network-only" });
    }
  }, [reexecute]);
  return { profiles: data?.dnsProfiles, want, refresh };
}

/**
 * The DNS profile reads the provider holds. Exported so a fixture that renders
 * an editor without the whole provider holds them the same way.
 */
export function useDnsProfileReads(): Pick<
  NextData,
  | "dnsRouteProfiles"
  | "dnsProfileNames"
  | "wantDnsProfiles"
  | "refreshDnsProfiles"
> {
  const route = useWantedProfiles<DnsProfileChoice>(DNS_PROFILE_CHOICES_QUERY);
  const names = useWantedProfiles<DnsProfileName>(DNS_PROFILE_NAMES_QUERY);
  const { want: wantRoute, refresh: refreshRoute } = route;
  const { want: wantNames, refresh: refreshNames } = names;
  const wantDnsProfiles = useCallback(
    (read: DnsProfileRead) => (read === "ROUTE" ? wantRoute() : wantNames()),
    [wantNames, wantRoute],
  );
  const refreshDnsProfiles = useCallback(() => {
    refreshRoute();
    refreshNames();
  }, [refreshNames, refreshRoute]);
  return {
    dnsRouteProfiles: route.profiles,
    dnsProfileNames: names.profiles,
    wantDnsProfiles,
    refreshDnsProfiles,
  };
}

export function NextDataProvider({ children }: { children: ReactNode }) {
  const connectionState = useGraphqlConnectionState();
  const socketDown = isSocketDown(connectionState.status);
  const queue = useLiveQueue();

  const [{ data: versionData }, reexecuteVersion] = useQuery<
    {
      version: string;
      dismissedConfirmations: string[] | null;
      scriptOffer: ScriptOffer;
    } & PartsAnswer
  >({
    query: VERSION_QUERY,
  });
  // The confirmations kept dismissed come with the version, once.
  useEffect(() => {
    noteDismissedConfirmations(versionData?.dismissedConfirmations);
  }, [versionData]);
  const scriptsShown = scriptsOffered(versionData?.scriptOffer);
  // As with scripts, an answer not here yet takes nothing away.
  const { crossSeedInBuild, searchInBuild, rssInBuild, i2pBrowsingInBuild } =
    partsInBuild(versionData);
  const crossSeeding = partPresence(
    crossSeedInBuild,
    versionData?.settings.torrent.crossSeedEnabled,
  );
  const refreshCrossSeeding = useCallback(
    () => reexecuteVersion({ requestPolicy: "network-only" }),
    [reexecuteVersion],
  );
  const [{ data: browsingData }, reexecuteBrowsing] = useQuery<{
    i2pBrowsing: { enabled: boolean };
  }>({
    query: I2P_BROWSING_ENABLED_QUERY,
    // Asked once the version has said the build has it.
    pause: versionData === undefined || !i2pBrowsingInBuild,
  });
  const i2pBrowsing = partPresence(
    i2pBrowsingInBuild,
    browsingData?.i2pBrowsing.enabled,
  );
  const refreshI2pBrowsing = useCallback(
    () => reexecuteBrowsing({ requestPolicy: "network-only" }),
    [reexecuteBrowsing],
  );
  const [{ data: updateStatusData }] = useQuery<{ updateStatus: UpdateStatus }>(
    {
      query: UPDATE_STATUS_QUERY,
    },
  );
  const [{ data: updateStatusLive }] = useSubscription<{
    updateStatusUpdates: UpdateStatus;
  }>({
    query: UPDATE_STATUS_SUBSCRIPTION,
    pause: socketDown,
  });
  const [{ data: historyCountData }, reexecuteHistoryCount] = useQuery<{
    all: number;
  }>({
    query: HISTORY_JOBS_COUNT_QUERY,
  });
  const [{ data: categoryData }, reexecuteCategories] = useQuery<{
    categories: ConfiguredCategory[];
  }>({
    query: CATEGORIES_QUERY,
  });
  const {
    dnsRouteProfiles,
    dnsProfileNames,
    wantDnsProfiles,
    refreshDnsProfiles,
  } = useDnsProfileReads();
  const [{ data: providerData }, reexecuteProviders] = useQuery<{
    serverHealth: ProviderHealth[];
  }>({ query: SERVER_HEALTH_QUERY });
  const [
    { data: metricsQueryData, error: metricsQueryError },
    reexecuteMetrics,
  ] = useQuery<LiveMetricsSnapshot>({
    query: LIVE_METRICS_QUERY,
  });
  const [{ data: metricsSubscriptionData, error: metricsSubscriptionError }] =
    useSubscription<{
      systemMetricsUpdates: LiveMetricsSnapshot;
    }>({ query: LIVE_METRICS_SUBSCRIPTION });

  const [polledMetrics, setPolledMetrics] = useState<
    LiveMetricsSnapshot | undefined
  >();
  const reconnectPolling = useReconnectPolling<LiveMetricsSnapshot>({
    enabled: needsPolling(connectionState),
    query: LIVE_METRICS_QUERY,
    onData: setPolledMetrics,
  });

  useEffect(() => {
    if (
      connectionState.status === "connected" &&
      metricsSubscriptionData?.systemMetricsUpdates
    ) {
      setPolledMetrics(undefined);
    }
  }, [connectionState.status, metricsSubscriptionData]);

  // The history count follows history itself: a job reaching an outcome or a
  // row leaving it is a reason to count again, whichever screen is open.
  // Removals are counted even while a delete runs, so the rail falls with it.
  const refreshHistoryCount = useCallback(
    () => reexecuteHistoryCount({ requestPolicy: "network-only" }),
    [reexecuteHistoryCount],
  );
  useHistoryLiveRefresh({ refresh: refreshHistoryCount, deletesActive: false });

  // Server health has no subscription; the queue's own refresh cadence is the
  // right beat for it, so re-read it whenever the queue's shape changes.
  const queueShape = `${queue.summary.totalItems}:${queue.summary.activeItems}`;
  useEffect(() => {
    void reexecuteProviders({ requestPolicy: "network-only" });
    void reexecuteHistoryCount({ requestPolicy: "network-only" });
  }, [queueShape, reexecuteHistoryCount, reexecuteProviders]);

  // Providers drift on their own (latency, holdoffs) even with a still queue.
  useVisibleInterval(() => {
    void reexecuteProviders({ requestPolicy: "network-only" });
  }, 10_000);

  const snapshot =
    polledMetrics ??
    (connectionState.status === "connected" && !metricsSubscriptionError
      ? metricsSubscriptionData?.systemMetricsUpdates
      : undefined) ??
    metricsQueryData;

  useEffect(() => {
    if (!metricsSubscriptionError) {
      return;
    }
    void reexecuteMetrics({ requestPolicy: "network-only" });
  }, [metricsSubscriptionError, reexecuteMetrics]);

  // Whether torrent things show rides on the live metrics: read with them,
  // pushed when it changes, and polled with them while the socket is down.
  // A failed read is unknown, never off; it is read again once the tab is
  // shown.
  const torrentPresence = useSettled(snapshot?.torrents, samePresence);
  const torrents = torrentsStateFrom(torrentPresence);
  // Posting rides the same reading, and is unknown, never off, the same way.
  const uploadPresence = useSettled(snapshot?.uploads, samePresence);
  const posting = postingStateFrom(uploadPresence);
  const pageVisible = usePageVisible();
  useEffect(() => {
    if (pageVisible && torrentPresence === undefined && metricsQueryError) {
      void reexecuteMetrics({ requestPolicy: "network-only" });
    }
  }, [pageVisible, torrentPresence, metricsQueryError, reexecuteMetrics]);

  const speed = snapshot?.metrics?.currentDownloadSpeed ?? 0;
  const torrentDownSpeed = snapshot?.torrentRates?.downloadBps ?? 0;
  const torrentUpSpeed = snapshot?.torrentRates?.uploadBps ?? 0;
  // Raised while rendering, so the published peak never trails the speed.
  const [peakSpeed, setPeakSpeed] = useState(0);
  if (speed > peakSpeed) {
    setPeakSpeed(speed);
  }

  const globalState = snapshot?.globalState;
  // The disk volumes' figures move on pushes while a download waits on one;
  // they are settled apart, so the block itself stays the same object
  // meanwhile.
  const pushedBlock = globalState?.downloadBlock;
  const blockOnly = useMemo(() => {
    if (!pushedBlock) return DEFAULT_DOWNLOAD_BLOCK;
    const { diskVolumes: _disks, ...block } = pushedBlock;
    return block;
  }, [pushedBlock]);
  const downloadBlock = useSettled(blockOnly, shallowEqual);
  const diskVolumes = useSettled(
    pushedBlock?.diskVolumes ?? NO_DISK_VOLUMES,
    sameItems,
  );
  const isPaused = globalState?.isPaused ?? false;
  const pausedClasses = useSettled(
    globalState?.pausedClasses ?? NO_CLASSES,
    sameClasses,
  );
  const resumeAt = globalState?.resumeAtEpochMs ?? null;
  const torrentsResumeAt =
    globalState?.classResumes?.find((resume) => resume.class === "TORRENT")
      ?.resumeAtEpochMs ?? null;
  const speedLimit = globalState?.speedLimitBytesPerSec ?? null;
  const categories = categoryData?.categories ?? EMPTY_CATEGORIES;
  const refreshCategories = useCallback(
    () => reexecuteCategories({ requestPolicy: "network-only" }),
    [reexecuteCategories],
  );
  // Health is re-read on a slow beat; the counts on the meters follow the
  // metrics stream instead, so they move as the pool opens connections.
  const liveConnections = snapshot?.providerConnections;
  const providers = useSettled(
    useMemo(
      () =>
        withLiveConnections(
          providerData?.serverHealth ?? EMPTY_PROVIDERS,
          liveConnections,
        ),
      [providerData, liveConnections],
    ),
    sameItems,
  );
  const providersLoaded = providerData !== undefined;
  const holdoffs = useSettled(
    snapshot?.providerHoldoffs ?? EMPTY_HOLDOFFS,
    sameItems,
  );
  const version = versionData?.version ?? "";
  const update = useMemo(
    () =>
      releaseNotification(
        updateStatusLive?.updateStatusUpdates ?? updateStatusData?.updateStatus,
        androidApp() !== null,
      ),
    [updateStatusData?.updateStatus, updateStatusLive?.updateStatusUpdates],
  );

  useDocumentTitle(speed, isPaused);
  const historyCount = historyCountData?.all ?? 0;
  const isPolling = reconnectPolling.isPolling;
  const connection = useMemo(
    () => ({
      status: connectionState.status,
      isDisconnected: socketDown,
      isPolling,
    }),
    [connectionState.status, isPolling, socketDown],
  );

  const value = useMemo<NextData>(
    () => ({
      version,
      update,
      speed,
      peakSpeed,
      torrentDownSpeed,
      torrentUpSpeed,
      isPaused,
      pausedClasses,
      torrents,
      torrentPresence,
      posting,
      uploadPresence,
      scriptsOffered: scriptsShown,
      crossSeedInBuild,
      crossSeeding,
      refreshCrossSeeding,
      searchInBuild,
      rssInBuild,
      i2pBrowsingInBuild,
      i2pBrowsing,
      refreshI2pBrowsing,
      resumeAt,
      torrentsResumeAt,
      speedLimit,
      downloadBlock,
      diskVolumes,
      queue,
      categories,
      refreshCategories,
      dnsRouteProfiles,
      dnsProfileNames,
      wantDnsProfiles,
      refreshDnsProfiles,
      historyCount,
      refreshHistoryCount,
      providers,
      providersLoaded,
      holdoffs,
      connection,
    }),
    [
      categories,
      connection,
      dnsProfileNames,
      dnsRouteProfiles,
      downloadBlock,
      diskVolumes,
      historyCount,
      holdoffs,
      isPaused,
      peakSpeed,
      providers,
      providersLoaded,
      queue,
      refreshCategories,
      refreshDnsProfiles,
      resumeAt,
      torrentsResumeAt,
      refreshHistoryCount,
      speed,
      speedLimit,
      torrentDownSpeed,
      torrentUpSpeed,
      torrents,
      torrentPresence,
      posting,
      uploadPresence,
      scriptsShown,
      crossSeedInBuild,
      crossSeeding,
      refreshCrossSeeding,
      searchInBuild,
      rssInBuild,
      i2pBrowsingInBuild,
      i2pBrowsing,
      refreshI2pBrowsing,
      pausedClasses,
      update,
      version,
      wantDnsProfiles,
    ],
  );

  const [store] = useState(() => createNextDataStore(value));
  useLayoutEffect(() => {
    store.set(value);
  }, [store, value]);
  const live = useFreshCopy(value);

  return (
    <NextDataStoreContext.Provider value={store}>
      <NextDataContext value={live}>
        <LiveJobDownloadRatesProvider rates={snapshot?.jobDownloadRates}>
          {children}
        </LiveJobDownloadRatesProvider>
      </NextDataContext>
    </NextDataStoreContext.Provider>
  );
}

/** A copy of `value` made on every render of its caller. */
function useFreshCopy<T extends object>(value: T): T {
  // A new one on every call is the point: compiled, it would be made once.
  "use no memo";
  return { ...value };
}

/** How long the tab title holds one speed before it takes the next. */
const TITLE_HOLD_MS = 2500;

/**
 * The browser tab says what weaver is doing: the download speed while it
 * fetches, "Paused" while everything is held. A speed that moves every second
 * would make the tab flicker, so a new figure waits out the last one; a change
 * of state — pausing, going idle — shows at once.
 */
function useDocumentTitle(speed: number, isPaused: boolean) {
  const t = useTranslate();
  const lastUpdate = useRef(0);
  useEffect(() => {
    const title = isPaused
      ? t("next.title.paused")
      : speed > 0
        ? t("next.title.speed", { speed: formatRate(speed) })
        : "Weaver";
    const apply = () => {
      lastUpdate.current = Date.now();
      document.title = title;
    };
    // A held figure is applied once the hold runs out rather than dropped, or a
    // speed that then stays put would never reach the tab.
    const wait =
      speed > 0 && !isPaused
        ? lastUpdate.current + TITLE_HOLD_MS - Date.now()
        : 0;
    if (wait <= 0) {
      apply();
      return;
    }
    const timer = window.setTimeout(apply, wait);
    return () => window.clearTimeout(timer);
  }, [isPaused, speed, t]);

  useEffect(
    () => () => {
      document.title = "Weaver";
    },
    [],
  );
}
