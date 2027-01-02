// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { GraphqlJobData, JobPhase } from "@/lib/job-types";
import type { TorrentData, TorrentPeerData } from "@/lib/torrents";
import type { QueueStateCount } from "@/next/data/queue-page";

/*
 * What the TV app's screens are tested on: a queue of one download being
 * repaired, one downloading, a torrent downloading and one seeding, and a
 * finished and a failed download in history.
 */

const GB = 1024 ** 3;

export const REPAIRING = 1;
export const DOWNLOADING = 2;
export const LEECHING = 3;
export const SEEDING = 4;
export const DONE = 901;
export const FAILED = 902;
/** A finished torrent, and a download that was sent to a share. */
export const SENT = 903;

const phase = (
  name: JobPhase,
  percent: number,
  total: number,
  rateBps: number,
) => ({
  phase: name,
  completedBytes: (percent / 100) * total,
  totalBytes: total,
  progressPercent: percent,
  rateBps,
  estimatedRemainingMs: 125_000,
  startedAtEpochMs: Date.now() - 600_000,
  updatedAtEpochMs: Date.now(),
});

const queued = (
  id: number,
  name: string,
  fields: Partial<GraphqlJobData>,
): GraphqlJobData =>
  ({
    id,
    name,
    displayTitle: name,
    originalTitle: name,
    status: "DOWNLOADING",
    progressPercent: 0,
    totalBytes: 4 * GB,
    downloadedBytes: 0,
    optionalRecoveryBytes: 0,
    optionalRecoveryDownloadedBytes: 0,
    phaseProgress: [],
    failedBytes: 0,
    health: 1000,
    hasPassword: false,
    category: "linux",
    metadata: [],
    protocol: "NZB",
    priority: "NORMAL",
    tags: [],
    createdAt: new Date().toISOString(),
    ...fields,
  }) as GraphqlJobData;

export const tvQueue: GraphqlJobData[] = [
  queued(REPAIRING, "debian-12.8.0-amd64-DVD-1", {
    status: "REPAIRING",
    progressPercent: 100,
    totalBytes: 3.7 * GB,
    downloadedBytes: 3.7 * GB,
    failedBytes: 0.02 * GB,
    health: 994,
    optionalRecoveryBytes: 0.4 * GB,
    optionalRecoveryDownloadedBytes: 0.1 * GB,
    phaseProgress: [
      phase("DOWNLOADING", 100, 3.7 * GB, 0),
      phase("REPAIRING", 38, 3.7 * GB, 90_000_000),
      phase("EXTRACTING", 12, 3.7 * GB, 60_000_000),
    ],
  }),
  queued(DOWNLOADING, "ubuntu-24.04.1-desktop-amd64", {
    progressPercent: 62,
    totalBytes: 6.1 * GB,
    downloadedBytes: 3.78 * GB,
    phaseProgress: [
      phase("DOWNLOADING", 62, 6.1 * GB, 48_600_000),
      phase("EXTRACTING", 41, 6.1 * GB, 60_000_000),
    ],
  }),
  queued(LEECHING, "archlinux-2026.12.01-x86_64", {
    protocol: "TORRENT",
    progressPercent: 71,
    totalBytes: 1.2 * GB,
    downloadedBytes: 0.85 * GB,
  }),
  queued(SEEDING, "fedora-workstation-43-x86_64", {
    protocol: "TORRENT",
    status: "SEEDING",
    progressPercent: 100,
    totalBytes: 2.3 * GB,
    downloadedBytes: 2.3 * GB,
  }),
];

const inherit = { state: "INHERIT", value: null } as const;
const inherited = {
  ratioGoal: inherit,
  seedTimeGoalMinutes: inherit,
  inactiveGoalMinutes: inherit,
  mode: inherit,
  action: inherit,
  seedTimeCounting: inherit,
};

const torrent = (
  id: number,
  name: string,
  fields: Partial<TorrentData>,
): TorrentData =>
  ({
    id,
    name,
    infohashV1: "00".repeat(20),
    infohashV2: null,
    state: "DOWNLOADING",
    stateReason: null,
    stateDetail: null,
    routeReason: null,
    category: "linux",
    private: false,
    forced: false,
    progress: 0.71,
    totalBytes: 1.2 * GB,
    haveBytes: 0.85 * GB,
    uploadedBytes: 0.2 * GB,
    downloadedBytes: 0.85 * GB,
    ratio: 0.23,
    downloadBps: 12_000_000,
    uploadBps: 800_000,
    uploadLimitBps: null,
    downloadLimitBps: null,
    etaSeconds: 31,
    connectedPeers: 32,
    connectedSeeds: 20,
    connectedLeechers: 12,
    maxPeers: 50,
    swarmSeeds: 112,
    swarmLeechers: 20,
    reannounceSeconds: 600,
    activeSeconds: 3600,
    seedingSeconds: 0,
    consecutiveSeedingSeconds: 0,
    downloadAvgBps: 0,
    uploadAvgBps: 0,
    wastedBytes: 0,
    lastSeenCompleteAt: null,
    pieceCount: 1200,
    pieceSize: 1024 ** 2,
    piecesHave: 850,
    createdBy: null,
    metainfoCreatedAt: null,
    comment: null,
    addedAt: new Date().toISOString(),
    completedAt: null,
    savePath: "/storage/Download/Weaver/linux",
    unpack: false,
    unpackOverride: null,
    unpacking: null,
    seedingGoalLeft: null,
    routeKey: "direct",
    routeConsumerKind: "TORRENT_DEFAULT",
    routeConsumerId: 0,
    seedingOverride: inherited,
    seedingPolicy: {
      ratioGoal: 2,
      seedTimeGoalMinutes: null,
      inactiveGoalMinutes: null,
      mode: "ANY",
      action: "STOP",
      seedTimeCounting: "CUMULATIVE",
      uploadCap: null,
      levels: {
        ratioGoal: "GLOBAL",
        seedTimeGoalMinutes: "GLOBAL",
        inactiveGoalMinutes: "GLOBAL",
        mode: "GLOBAL",
        action: "GLOBAL",
        seedTimeCounting: "GLOBAL",
        uploadCap: "GLOBAL",
      },
    },
    trackerRuleName: null,
    sequential: false,
    firstLastPieceFirst: false,
    trackers: [
      {
        tier: 0,
        // What stands in for a passkey here must never be drawn.
        url: "https://tracker.fixture.invalid:8443/fixturepasskey/announce",
        source: "TORRENT",
        resolvedBy: null,
        status: "WORKING",
        updating: false,
        message: null,
        i2pCause: null,
        seeders: 112,
        leechers: 20,
        announcedPeers: 50,
        lastAnnounceAt: new Date().toISOString(),
        nextAnnounceAt: new Date(Date.now() + 1_700_000).toISOString(),
      },
      {
        tier: 1,
        url: "udp://backup.fixture.invalid:6969/announce",
        source: "TORRENT",
        resolvedBy: null,
        status: "UNREACHABLE",
        updating: false,
        message: null,
        i2pCause: null,
        seeders: null,
        leechers: null,
        announcedPeers: null,
        lastAnnounceAt: null,
        nextAnnounceAt: null,
      },
    ],
    ...fields,
  }) as TorrentData;

export const tvTorrents: TorrentData[] = [
  torrent(LEECHING, "archlinux-2026.12.01-x86_64", {}),
  torrent(SEEDING, "fedora-workstation-43-x86_64", {
    state: "SEEDING",
    progress: 1,
    totalBytes: 2.3 * GB,
    haveBytes: 2.3 * GB,
    uploadedBytes: 3.2 * GB,
    downloadedBytes: 2.3 * GB,
    ratio: 1.4,
    downloadBps: 0,
    uploadBps: 4_200_000,
    etaSeconds: null,
    seedingSeconds: 93_600,
    seedingGoalLeft: "ratio 0.60 to go",
    completedAt: new Date().toISOString(),
  }),
];

export const tvPeers: TorrentPeerData[] = Array.from(
  { length: 32 },
  (_, index) => ({
    address: `192.0.2.${index + 1}:51413`,
    client: "Fixture 1.0",
    connection: index % 2 === 0 ? "TCP" : "UTP",
    progress: 1 - index / 40,
    downloadBps: (32 - index) * 40_000,
    uploadBps: index * 1_000,
  }),
);

export const tvTorrentFiles = (id: number) =>
  Array.from({ length: 3 }, (_, index) => ({
    index,
    path: `${id === LEECHING ? "archlinux" : "fedora"}/part-${index + 1}.iso`,
    length: 0.4 * GB,
    selected: true,
    priority: "NORMAL",
    progress: id === SEEDING || index === 0 ? 1 : 0.5,
  }));

const ended = (
  id: number,
  name: string,
  status: string,
  fields: Record<string, unknown> = {},
) => ({
  ...queued(id, name, {}),
  status,
  progressPercent: 100,
  downloadedBytes: 4 * GB,
  outcome: status,
  error: null,
  outputDir: `/storage/Download/Weaver/linux/${name}`,
  outputShare: null,
  failedForMemory: false,
  archivedAt: null,
  deleteOperation: null,
  createdAt: "2026-12-15T10:00:00Z",
  completedAt: "2026-12-15T10:05:00Z",
  ...fields,
});

export const tvHistory = [
  ended(DONE, "mint-22.1-cinnamon-64bit", "COMPLETE"),
  ended(FAILED, "opensuse-leap-16.0-x86_64", "FAILED", {
    error: "3 articles missing, not enough recovery",
    outputDir: null,
    health: 942,
    failedBytes: 0.2 * GB,
    progressPercent: 94,
  }),
  ended(SENT, "alpine-3.23-x86_64", "COMPLETE", {
    outputShare: {
      host: "nas.lan",
      port: 1445,
      share: "media",
      path: "linux/alpine",
    },
  }),
];

const timeline = (job: { id: number }) => {
  const from = Date.parse("2026-12-15T10:00:00Z");
  const over = job.id >= DONE;
  return {
    startedAt: from,
    endedAt: over ? from + 300_000 : null,
    outcome: over ? "COMPLETE" : null,
    lanes: [
      {
        stage: "DOWNLOADING",
        spans: [
          {
            startedAt: from,
            endedAt: over ? from + 240_000 : null,
            state: over ? "COMPLETE" : "RUNNING",
            label: null,
          },
        ],
      },
    ],
    extractionGroups: [],
  };
};

/** The failed job's damaged blocks, for a test to change. */
export const failedJob = { damaged: 58 };

/** What the daemon says of one job, with `queue` as it is now. */
export function tvSnapshot(queue: readonly GraphqlJobData[], id: number) {
  const queueItem = queue.find((job) => job.id === id) ?? null;
  const historyItem = tvHistory.find((job) => job.id === id) ?? null;
  const job = queueItem ?? historyItem;
  return {
    queueItem:
      queueItem === null
        ? null
        : {
            outcome: null,
            error: null,
            outputDir: null,
            outputShare: null,
            ...queueItem,
          },
    historyItem,
    jobTimeline: job === null ? null : timeline(job),
    downloadSummary:
      id === FAILED
        ? {
            recovery: [
              {
                sets: [
                  { blocksReachable: 40, damagedSlices: failedJob.damaged },
                ],
              },
            ],
            post: { missingArticles: 3 },
          }
        : null,
  };
}

export function tvOutputFiles(id: number) {
  const job = tvHistory.find((entry) => entry.id === id);
  // What a job sent to a share is listed under its folder there.
  const folder = job?.outputShare?.path ?? job?.outputDir ?? null;
  const files =
    folder === null
      ? []
      : ["disc 1.iso", "SHA256SUMS", "docs/readme.txt"].map((path, index) => ({
          name: path.split("/").at(-1)!,
          path: `${folder}/${path}`,
          sizeBytes: index === 0 ? 3.9 * GB : 2_048,
        }));
  return {
    outputDir: folder,
    files,
    totalBytes: files.reduce((sum, file) => sum + file.sizeBytes, 0),
    totalCount: files.length,
    archived: false,
    onShare: job?.outputShare != null,
    nextCursor: null,
  };
}

export const tvStateCounts: QueueStateCount[] = [
  { state: "REPAIRING", count: 1 },
  { state: "DOWNLOADING", count: 2 },
  { state: "SEEDING", count: 1 },
];
