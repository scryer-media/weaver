// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  createContext,
  useContext,
  useLayoutEffect,
  useMemo,
  useState,
  useSyncExternalStore,
  type ReactNode,
} from "react";
import type { JobData } from "@/lib/job-types";
import type { LocalTimeZone } from "@/lib/networking";
import type { GraphqlConnectionStatus } from "@/graphql/client";
import {
  createLiveJobDownloadRatesStore,
  type JobDownloadRate,
  type LiveJobDownloadRate,
  type LiveJobDownloadRatesStore,
} from "@/lib/live-job-download-rates";

export interface LiveConnectionState {
  status: GraphqlConnectionStatus;
  /** The socket is down, for any reason, and data is polled instead. */
  isDisconnected: boolean;
  isPolling: boolean;
}

/**
 * A destination volume a download waits on or still writes to. A slow one is
 * one dispatch keeps waiting on for its write buffer.
 */
export interface DiskVolume {
  label: string;
  /** Downloads keep waiting on it. */
  slow: boolean;
  /** Measured write rate; 0 until one is measured. */
  writeRateBytesPerSec: number;
  /** Bytes in memory waiting for its writer, from every download. */
  waitingBytes: number;
}

/** Why the schedule holds every new download. */
export type ScheduleHoldReason =
  | "INITIAL_REPLAY"
  | "STATE_UNAVAILABLE"
  | "ACTION_FAILED"
  | "EVALUATION_FAILED";

export interface DownloadBlockState {
  kind:
    | "NONE"
    | "MANUAL_PAUSE"
    | "SPEED_TEST"
    | "SCHEDULED"
    | "EGRESS_QUOTA"
    | "SERVER_QUOTA"
    | "WIFI";
  /** The egress whose download quota is holding downloads, while one is. */
  egressId?: number | null;
  egressName?: string | null;
  usedBytes: number;
  limitBytes: number;
  remainingBytes: number;
  windowStartsAtEpochMs?: number | null;
  windowEndsAtEpochMs?: number | null;
  timezone: LocalTimeZone;
  /** The rate a schedule rule holds downloads to, while one does; null is no limit. */
  scheduledSpeedLimit: number | null;
  /** The download limit in force: the tighter of the configured and scheduled ones; null is no limit. */
  speedLimitInForce: number | null;
  /** Whether a schedule window sets the limit in force, even to unlimited. */
  speedLimitBySchedule: boolean;
  /** Why a schedule rule is holding new downloads, while one is. */
  scheduleHoldReason?: ScheduleHoldReason | null;
  /** When a timed pause lifts by itself; null for a pause held until resumed. */
  resumeAtEpochMs?: number | null;
}

export interface LiveData {
  jobs: JobData[];
  speed: number;
  isPaused: boolean;
  downloadBlock: DownloadBlockState;
  connection: LiveConnectionState;
}

interface LiveJobsStore {
  getJob: (jobId: number) => JobData | null;
  setJobs: (jobs: JobData[]) => void;
  subscribe: (listener: () => void) => () => void;
}

const EMPTY_JOBS: JobData[] = [];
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
const DEFAULT_CONNECTION: LiveConnectionState = {
  status: "connecting",
  isDisconnected: false,
  isPolling: false,
};

function createLiveJobsStore(
  initialJobs: JobData[] = EMPTY_JOBS,
): LiveJobsStore {
  let jobs = initialJobs;
  let jobsById = new Map(initialJobs.map((job) => [job.id, job] as const));
  const listeners = new Set<() => void>();

  return {
    getJob: (jobId) => jobsById.get(jobId) ?? null,
    setJobs: (nextJobs) => {
      if (jobs === nextJobs) {
        return;
      }

      jobs = nextJobs;
      jobsById = new Map(nextJobs.map((job) => [job.id, job] as const));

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

const LiveJobsStoreContext = createContext<LiveJobsStore>(
  createLiveJobsStore(),
);
const LiveJobDownloadRatesStoreContext =
  createContext<LiveJobDownloadRatesStore>(createLiveJobDownloadRatesStore());
const LiveJobsContext = createContext<JobData[]>(EMPTY_JOBS);
const LiveSpeedContext = createContext(0);
const LivePauseStateContext = createContext(false);
const LiveDownloadBlockContext = createContext<DownloadBlockState>(
  DEFAULT_DOWNLOAD_BLOCK,
);
const LiveConnectionContext =
  createContext<LiveConnectionState>(DEFAULT_CONNECTION);

export function LiveDataProvider({
  jobs,
  speed,
  isPaused,
  downloadBlock,
  connection,
  jobDownloadRates,
  children,
}: LiveData & {
  /**
   * Per-job download rates from the same push as `speed`. Leave undefined
   * when the snapshot in hand did not carry them (polled fallback), so rows
   * fall back to the rate on their queue item.
   */
  jobDownloadRates?: readonly JobDownloadRate[];
  children: ReactNode;
}) {
  const [jobsStore] = useState(() => createLiveJobsStore(jobs));

  useLayoutEffect(() => {
    jobsStore.setJobs(jobs);
  }, [jobs, jobsStore]);

  return (
    <LiveJobsStoreContext.Provider value={jobsStore}>
      <LiveJobDownloadRatesProvider rates={jobDownloadRates}>
        <LiveJobsContext.Provider value={jobs}>
          <LiveSpeedContext.Provider value={speed}>
            <LivePauseStateContext.Provider value={isPaused}>
              <LiveDownloadBlockContext.Provider value={downloadBlock}>
                <LiveConnectionContext.Provider value={connection}>
                  {children}
                </LiveConnectionContext.Provider>
              </LiveDownloadBlockContext.Provider>
            </LivePauseStateContext.Provider>
          </LiveSpeedContext.Provider>
        </LiveJobsContext.Provider>
      </LiveJobDownloadRatesProvider>
    </LiveJobsStoreContext.Provider>
  );
}

/**
 * Feeds `useLiveJobDownloadRate`. Pass undefined while the snapshot in hand
 * did not carry per-job rates, so rows fall back to their queue item's rate.
 */
export function LiveJobDownloadRatesProvider({
  rates,
  children,
}: {
  rates: readonly JobDownloadRate[] | undefined;
  children: ReactNode;
}) {
  const [ratesStore] = useState(() => createLiveJobDownloadRatesStore());

  useLayoutEffect(() => {
    ratesStore.setRates(rates);
  }, [rates, ratesStore]);

  return (
    <LiveJobDownloadRatesStoreContext.Provider value={ratesStore}>
      {children}
    </LiveJobDownloadRatesStoreContext.Provider>
  );
}

export function useLiveJobs(): JobData[] {
  return useContext(LiveJobsContext);
}

export function useLiveJob(jobId: number | null | undefined): JobData | null {
  const jobsStore = useContext(LiveJobsStoreContext);

  return useSyncExternalStore(
    jobsStore.subscribe,
    () => (Number.isFinite(jobId) ? jobsStore.getJob(jobId as number) : null),
    () => null,
  );
}

export function useLiveSpeed(): number {
  return useContext(LiveSpeedContext);
}

/**
 * The job's download rate from the same push, and the same server tick, as
 * `useLiveSpeed`; `fallback` while the push in hand carries no rates, and 0
 * when it carries none for this job. Re-renders only when the figure changes.
 */
export function useLiveJobDownloadRate(
  jobId: number | null | undefined,
  fallback: number,
): number {
  const ratesStore = useContext(LiveJobDownloadRatesStoreContext);
  const read = () => resolveRate(ratesStore.getRate(jobId), fallback);

  return useSyncExternalStore(ratesStore.subscribe, read, () => fallback);
}

function resolveRate(live: LiveJobDownloadRate, fallback: number): number {
  return live === undefined ? fallback : (live ?? 0);
}

export function useLivePaused(): boolean {
  return useContext(LivePauseStateContext);
}

export function useLiveDownloadBlock(): DownloadBlockState {
  return useContext(LiveDownloadBlockContext);
}

export function useLiveConnection(): LiveConnectionState {
  return useContext(LiveConnectionContext);
}

export function useLiveData(): LiveData {
  const jobs = useLiveJobs();
  const speed = useLiveSpeed();
  const isPaused = useLivePaused();
  const downloadBlock = useLiveDownloadBlock();
  const connection = useLiveConnection();

  return useMemo(
    () => ({
      jobs,
      speed,
      isPaused,
      downloadBlock,
      connection,
    }),
    [connection, downloadBlock, isPaused, jobs, speed],
  );
}
