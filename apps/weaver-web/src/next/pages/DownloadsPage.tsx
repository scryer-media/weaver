// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { picked as onPicked } from "../data/named";
import { useShortPhone } from "@/lib/android-layout";
import {
  memo,
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
  type DragEvent,
} from "react";
import {
  androidOpenPending,
  androidOpenRefused,
  subscribeAndroidOpen,
  takeAndroidOpen,
} from "@/lib/android-bridge";
import {
  useClient,
  useMutation,
  useQuery,
  useSubscription,
  type TypedDocumentNode,
} from "urql";
import {
  CANCEL_JOB_MUTATION,
  CANCEL_JOB_POST_PROCESSING_MUTATION,
  CANCEL_QUEUE_ITEMS_MUTATION,
  HISTORY_FACADE_EVENTS_SUBSCRIPTION,
  PAUSE_ALL_MUTATION,
  PAUSE_JOB_MUTATION,
  PAUSE_QUEUE_ITEMS_MUTATION,
  PAUSE_CLASS_MUTATION,
  RECHECK_TORRENT_MUTATION,
  RESUME_ALL_MUTATION,
  RESUME_JOB_MUTATION,
  RESUME_QUEUE_ITEMS_MUTATION,
  RESUME_CLASS_MUTATION,
  SEARCH_CROSS_SEEDS_NOW_MUTATION,
  SET_QUEUE_ITEMS_CATEGORY_MUTATION,
  SET_QUEUE_ITEMS_PRIORITY_MUTATION,
  STORAGE_VOLUMES_QUERY,
  MOVE_JOB_TO_TOP_MUTATION,
} from "@/graphql/queries";
import {
  formatJobReleaseName,
  type JobData,
  type JobPriority,
  type JobProtocol,
} from "@/lib/job-types";
import { copyText } from "@/lib/clipboard";
import { cn } from "@/lib/utils";
import { usePageVisible } from "@/lib/page-visible";
import { useNow } from "../data/clock";
import {
  formatEtaFromRemainingBytes,
  useStableEtaSpeed,
} from "@/lib/hooks/use-stable-queue-eta";
import { useTranslate } from "@/lib/context/translate-context";
import { oidcReasonText } from "@/lib/oidc";
import { refusalCode } from "@/lib/refusal";
import { statusToken, type JobStatus } from "@/lib/status-tokens";
import {
  crossSeedSearchNowKey,
  type CrossSeedSearchNow,
} from "@/lib/cross-seeds";
import {
  showsSeeding,
  torrentErrorText,
  torrentStateLabelKey,
  type TorrentSummaryData,
} from "@/lib/torrents";
import {
  BulkBar,
  BulkButton,
  BulkCluster,
  BulkMenu,
} from "../components/BulkBar";
import { EmptyState, MetricCell, SectionHeader } from "../components/chrome";
import { ConfirmDialog } from "../components/ConfirmDialog";
import { useContextMenu, type MenuPoint } from "../components/ContextMenu";
import { CheckRow } from "../features/networking/presentation";
import {
  CheckBox,
  PrimaryButton,
  SecondaryButton,
  TextField,
} from "../components/controls";
import { Icon } from "../components/icons";
import { Menu, MenuItem } from "../components/Menu";
import { Pagination } from "../components/Pagination";
import { StorageMounts, type StorageVolume } from "../components/storage";
import { Tabs } from "../components/Tabs";
import { useNextData } from "../data/next-data";
import { useCrossSeedSearchOn } from "../data/use-cross-seeding";
import { useScriptsOffered } from "../data/use-scripts-offered";
import { shareWait } from "../data/wait-reason";
import { testIds, torrentIds as torrentTestIds } from "../testids";
import {
  sameElements,
  sameEntries,
  sameItems,
  shallowEqual,
  useSettled,
} from "../data/settled";
import {
  batchTarget,
  conflictCount,
  departedId,
  diskPace,
  etaById as etaByIdFrom,
  groupCounts as groupCountsFrom,
  nothingDownloading,
  queuePageInput,
  queueSelection,
  slowDiskRate,
  queueLeft,
  tabCounts as tabCountsFrom,
  withoutIds,
  type QueueBatchTarget,
  type QueueEventSummary,
  type QueueSort,
  type QueueTab,
} from "../data/queue-page";
import { useQueuePage } from "../data/use-live-queue";
import {
  EM_DASH,
  formatDayClock,
  formatSize,
  splitSpeed,
} from "../data/format";
import { ratePhase } from "../data/phase-bars";
import {
  categoryFacets,
  countsByFacet,
  NO_FACETS,
  toggleFacet,
  type CategoryEntry,
} from "../data/categories";
import {
  DOWNLOAD_GROUP_LABEL,
  DOWNLOAD_GROUP_NOTE,
  DOWNLOAD_GROUP_ORDER,
  diskDetail,
  downloadGroup,
  useStatusLabel,
  type DownloadGroup,
} from "../data/status";
import { countLabel } from "../i18n/labels";
import { NextShell } from "../shell/NextShell";
import { useReport } from "../shell/use-report";
import { PhoneChips, PhoneSortChip } from "../components/phone-chips";
import { Dialog } from "../components/Dialog";
import {
  PhoneIconButton,
  PhoneSelectedCount,
  PhoneTopBar,
} from "../shell/PhoneShell";
import { usePhone } from "../components/use-phone";
import { useTouchLayout } from "../components/use-touch-layout";
import { DownloadCard } from "./downloads/DownloadCard";
import { JobDetail } from "./JobDetailPage";
import { useJobPane } from "../components/use-job-pane";
import { useOidcReason } from "../components/use-oidc-reason";
import { useJobPanes } from "../components/use-panes";
import { HoldStrip } from "../components/HoldStrip";
import { PanelFrame } from "../shell/PhoneShell";
import {
  AttentionBlock,
  CategoryListBlock,
  ProtocolFilterBlock,
  TagFilterBlock,
  ProvidersBlock,
  type ProtocolFacet,
} from "../shell/rail-blocks";
import { AddNzbDialog } from "../features/AddNzbDialog";
import { ScheduleSeedingNote } from "../features/torrents/ScheduleSeedingNote";
import {
  PAUSE_FOR_OPTIONS,
  QueuePhoneControls,
  type PhonePause,
} from "../features/QueuePhoneControls";
import {
  FilesMissingDialog,
  isFilesMissing,
  stillFilesMissing,
} from "../features/torrents/FilesMissingDialog";
import { TorrentRemoveDialog } from "../features/torrents/TorrentRemoveDialog";
import { copyMagnetLinks } from "../features/torrents/copy-magnet";
import { useTorrentReason } from "../features/torrents/use-torrent-reason";
import { useTorrentSummaries } from "../data/use-torrents";
import {
  useTorrentAddsOffered,
  useTorrentsShown,
} from "../data/use-torrents-shown";
import {
  SpeedLimitControl,
  useSpeedLimitInForce,
} from "../features/SpeedLimitDialog";
import { DownloadInspector } from "./downloads/DownloadInspector";
import { DownloadRow } from "./downloads/DownloadRow";
import { QueueEtaContext } from "./downloads/queue-eta";
import { queueRowMenu, queueSelectionMenu } from "./downloads/queue-menu";
import {
  TvDownloadLine,
  TvNoDownloads,
  TvQueueControls,
} from "./downloads/TvDownloads";
import { tvRowEntries, tvRowNote } from "./downloads/tv-row";
import { onTv } from "../components/tv-frame";
import {
  isPageIndex,
  leaveFromRow,
  TvEmpty,
  TvList,
  TvPager,
  TvPanel,
  TvTabs,
  useKeptState,
  useReturnToRow,
} from "../components/tv-page";

/** All, then the state tabs; All is no state filter. */
type TabId = "all" | QueueTab;
const TAB_IDS: Record<TabId, true> = {
  all: true,
  downloading: true,
  seeding: true,
  queued: true,
  paused: true,
};
const isTabId = (kept: unknown): kept is TabId =>
  typeof kept === "string" && Object.hasOwn(TAB_IDS, kept);
type SortId = QueueSort;

/** Each sort and the key of its label. */
const SORT_OPTIONS: { value: SortId; label: string }[] = [
  { value: "priority", label: "table.priority" },
  { value: "name", label: "table.name" },
  { value: "size", label: "table.size" },
  { value: "progress", label: "table.progress" },
  { value: "eta", label: "next.common.timeLeft" },
];

const PAGE_SIZES = [25, 50, 100] as const;

/** The bulk edits a report names, each with its `.one`/`.other` and `Partial` keys. */
type BulkReport = "paused" | "resumed" | "priority" | "category" | "cancelled";

/** The statuses a global pause or a download block holds back. */
const HELD_BACK_STATUSES = new Set(["DOWNLOADING", "QUEUED", "PROPAGATING"]);
const NO_ETAS: ReadonlyMap<number, string> = new Map();
const NO_IDS: readonly number[] = [];

/** What a batch mutation answers. */
interface BatchResult {
  matched: number;
  applied: number;
  refused: { id: number; code: string; message: string }[];
}

function sortJobs(
  jobs: readonly JobData[],
  sort: SortId,
  etaById: ReadonlyMap<number, string> | null,
): readonly JobData[] {
  // The daemon sorts the page; within a section only time left needs ranking,
  // and its order is queue order, which the page already holds.
  if (sort !== "eta") {
    return jobs;
  }
  // Rows without an estimate sort last.
  const rank = new Map(
    [...(etaById ?? NO_ETAS).keys()].map((id, index) => [id, index]),
  );
  return [...jobs].sort(
    (left, right) =>
      (rank.get(left.id) ?? Number.MAX_SAFE_INTEGER) -
      (rank.get(right.id) ?? Number.MAX_SAFE_INTEGER),
  );
}

/** What one pause control reads and names: Weaver's, or every torrent's. */
type PauseTarget = {
  pause: string;
  resume: string;
  /** The countdown while a timed pause runs, with `{{time}}`. */
  resumingIn: string;
  testIds: { pause: string; resume: string; resumeTimed: string };
};

const WEAVER_PAUSE: PauseTarget = {
  pause: "next.downloads.pauseAll",
  resume: "next.downloads.resumeAll",
  resumingIn: "next.downloads.resumingIn",
  testIds: {
    pause: testIds.queuePauseAll,
    resume: testIds.queueResumeAll,
    resumeTimed: testIds.queueResumeTimed,
  },
};

const TORRENTS_PAUSE: PauseTarget = {
  pause: "next.downloads.pauseTorrents",
  resume: "next.downloads.resumeTorrents",
  resumingIn: "next.downloads.torrentsResumingIn",
  testIds: {
    pause: torrentTestIds.pauseTorrents,
    resume: torrentTestIds.resumeTorrents,
    resumeTimed: torrentTestIds.resumeTorrentsTimed,
  },
};

/** A pause, split with a menu of timed pauses that resume on their own. */
function PauseControl({
  target,
  paused,
  resumeAt,
  onPause,
  onResume,
}: {
  target: PauseTarget;
  paused: boolean;
  resumeAt: number | null;
  /** Pause now; with seconds, resume on its own after them. */
  onPause: (resumeAfterSecs?: number) => void;
  onResume: () => void;
}) {
  const t = useTranslate();
  const [open, setOpen] = useState(false);

  if (paused && resumeAt !== null) {
    return (
      <TimedResumeButton
        resumeAt={resumeAt}
        countdownKey={target.resumingIn}
        testId={target.testIds.resumeTimed}
        onResume={onResume}
      />
    );
  }
  if (paused) {
    return (
      <button
        type="button"
        data-testid={target.testIds.resume}
        onClick={onResume}
        className={PAUSED_BUTTON}
      >
        <Icon
          name="resume"
          size={14}
          className="-ml-[2px] mr-[7px] flex-none"
        />
        {t(target.resume)}
      </button>
    );
  }

  return (
    <div className="relative flex">
      <SecondaryButton
        icon="pause"
        onClick={() => onPause()}
        testId={target.testIds.pause}
      >
        {t(target.pause)}
      </SecondaryButton>
      <button
        type="button"
        data-wv-menu-trigger=""
        aria-haspopup="menu"
        aria-expanded={open}
        aria-label={`${t(target.pause)}: ${t("next.downloads.pauseForMenu")}`}
        onClick={() => setOpen((previous) => !previous)}
        className="-ml-px flex h-[34px] cursor-pointer items-center border border-wv-control bg-wv-button px-[9px] text-wv-fg hover:border-wv-control-hover hover:bg-wv-button-hover"
      >
        <Icon name="dropdown" size={14} />
      </button>
      <Menu
        open={open}
        onDismiss={() => setOpen(false)}
        label={t("next.downloads.pauseForMenu")}
        className="top-[38px] right-0 w-[164px]"
      >
        {PAUSE_FOR_OPTIONS.map((option) => (
          <MenuItem
            key={option.seconds}
            onSelect={() => {
              setOpen(false);
              onPause(option.seconds);
            }}
          >
            {t(option.label)}
          </MenuItem>
        ))}
      </Menu>
    </div>
  );
}

/** A paused queue's resume button: warning yellow, with the ping the update notice uses. */
const PAUSED_BUTTON =
  "wv-ping flex h-[34px] cursor-pointer items-center whitespace-nowrap bg-wv-warn px-[14px] text-[13px] font-medium text-wv-on-warn [--wv-ping-color:var(--color-wv-warn)] hover:bg-wv-warn-hover";

/** Whole minutes left as HH:MM, rounded up so it never reads 00:00 while still paused. */
function formatResumeCountdown(msLeft: number): string {
  const minutes = Math.max(0, Math.ceil(msLeft / 60_000));
  return `${String(Math.floor(minutes / 60)).padStart(2, "0")}:${String(minutes % 60).padStart(2, "0")}`;
}

/**
 * A timed pause: the countdown to the automatic resume, which reads
 * "Resume now" while hovered or focused. Both labels share one grid cell so
 * the button keeps its width when the text swaps.
 */
function TimedResumeButton({
  resumeAt,
  countdownKey,
  testId,
  onResume,
}: {
  resumeAt: number;
  countdownKey: string;
  testId: string;
  onResume: () => void;
}) {
  const t = useTranslate();
  // The countdown stops ticking while the tab is hidden.
  const now = useNow(1000, usePageVisible());
  const countdown = t(countdownKey, {
    time: formatResumeCountdown(resumeAt - now),
  });
  const resumeNow = t("next.downloads.resumeNow");

  return (
    <button
      type="button"
      data-testid={testId}
      onClick={onResume}
      aria-label={`${resumeNow} (${countdown})`}
      className={cn("group", PAUSED_BUTTON)}
    >
      <Icon name="resume" size={14} className="-ml-[2px] mr-[7px] flex-none" />
      <span className="grid">
        <span className="col-start-1 row-start-1 tabular-nums group-hover:invisible group-focus-visible:invisible">
          {countdown}
        </span>
        <span className="invisible col-start-1 row-start-1 group-hover:visible group-focus-visible:visible">
          {resumeNow}
        </span>
      </span>
    </button>
  );
}

export function DownloadsPage() {
  const {
    queue,
    categories: configured,
    speed,
    isPaused,
    pausedClasses,
    resumeAt,
    torrentsResumeAt,
    downloadBlock,
    diskVolumes,
    torrentDownSpeed,
  } = useNextData();
  // The ETA's cap; 0 is none.
  const speedLimit = useSpeedLimitInForce().inForce ?? 0;
  const statusLabel = useStatusLabel();
  const t = useTranslate();
  const torrentsOn = useTorrentsShown();
  const scripts = useScriptsOffered();
  const crossSeedSearch = useCrossSeedSearchOn();
  // The empty text and the drop hint ask for torrents only while torrents are on.
  const torrentAdds = useTorrentAddsOffered();

  const [facets, setFacets] = useState<ReadonlySet<string>>(NO_FACETS);
  const [pickedProtocol, setProtocol] = useState<ProtocolFacet>(null);
  // The protocol filter is torrent-only: while it is hidden it filters nothing.
  const protocol = torrentsOn ? pickedProtocol : null;
  const [tag, setTag] = useState<string | null>(null);
  const [pickedTab, setTab] = useKeptState<TabId>("tab", "all", isTabId);
  // The Seeding tab is torrent-only: while it is hidden the list falls back to All.
  const tab: TabId = !torrentsOn && pickedTab === "seeding" ? "all" : pickedTab;
  const [sort, setSort] = useState<SortId>("priority");
  const [query, setQuery] = useState("");
  const [pageIndex, setPageIndex] = useKeptState("page", 0, isPageIndex);
  const [pageSize, setPageSize] = useState<number>(50);
  const [selectedId, setSelectedId] = useState<number | null>(null);
  const [sortOpen, setSortOpen] = useState(false);
  const [uploadOpen, setUploadOpen] = useState(false);
  // NZBs dropped on the list, handed to the dialog so it opens with them staged.
  const [droppedFiles, setDroppedFiles] = useState<readonly File[] | null>(
    null,
  );
  // A link the Android or desktop app handed over, for the dialog's link field.
  const [handedLink, setHandedLink] = useState<string | null>(null);
  // What the Android or desktop app hands over opens the Add dialog, one dialog's worth at
  // a time; anything more waits until it closes. The person still confirms.
  const handedOver = useSyncExternalStore(
    subscribeAndroidOpen,
    androidOpenPending,
    () => 0,
  );
  useEffect(() => {
    if (handedOver === 0 || uploadOpen) return;
    const { files, link } = takeAndroidOpen();
    setDroppedFiles(files.length > 0 ? files : null);
    setHandedLink(link);
    setUploadOpen(true);
  }, [handedOver, uploadOpen]);
  const [dropping, setDropping] = useState(false);
  // dragenter and dragleave fire for every child the pointer crosses, so the
  // highlight tracks how deep inside the pane the drag is, not the last event.
  const dragDepth = useRef(0);
  // Cancelling is not instant; hide the row until the daemon's next page drops it.
  const [removedIds, setRemovedIds] = useState<ReadonlySet<number>>(
    () => new Set(),
  );
  // Ticked for a bulk action; separate from the one row the inspector shows.
  const [picked, setPicked] = useState<ReadonlySet<number>>(() => new Set());
  // Every job the filters match, on every page, rather than the ticked rows.
  const [allMatching, setAllMatching] = useState(false);
  const [bulkBusy, setBulkBusy] = useState(false);
  const [confirmCancel, setConfirmCancel] = useState(false);
  // The bulk cancel's choice to delete the files of its torrents too.
  const [cancelDeletesTorrentFiles, setCancelDeletesTorrentFiles] =
    useState(false);
  // The one row whose cancel button is waiting on confirmation.
  const [confirmRowCancel, setConfirmRowCancel] = useState<number | null>(null);
  // The one torrent whose remove is waiting on confirmation.
  const [removeTorrentId, setRemoveTorrentId] = useState<number | null>(null);
  // The torrent whose Resume found its files missing.
  const [filesMissingId, setFilesMissingId] = useState<number | null>(null);
  const [, recheckTorrent] = useMutation(RECHECK_TORRENT_MUTATION);
  // A selection batch the daemon refused because the queue moved since the
  // operator confirmed it: the count it matches now, and the batch to run again.
  const [reconfirm, setReconfirm] = useState<{
    matched: number;
    run: () => void;
  } | null>(null);
  // Why a sign-in with the provider ended, for a browser already signed in.
  const signInReason = useOidcReason();
  const [report, setReport, reportId] = useReport(
    signInReason === null ? null : oidcReasonText(t, signInReason),
  );
  // What was handed over past what may wait for the Add dialog is refused.
  const handOversRefused = useSyncExternalStore(
    subscribeAndroidOpen,
    androidOpenRefused,
    () => 0,
  );
  const refusalsReported = useRef(handOversRefused);
  useEffect(() => {
    if (refusalsReported.current === handOversRefused) return;
    refusalsReported.current = handOversRefused;
    setReport(t("next.addNzb.tooManyWaiting"));
  }, [handOversRefused, setReport, t]);

  const client = useClient();

  const [, pauseAll] = useMutation(PAUSE_ALL_MUTATION);
  const [, resumeAll] = useMutation(RESUME_ALL_MUTATION);
  const [, pauseClass] = useMutation(PAUSE_CLASS_MUTATION);
  const [, resumeClass] = useMutation(RESUME_CLASS_MUTATION);
  const torrentsPaused = pausedClasses.includes("TORRENT");
  const [, pauseJob] = useMutation(PAUSE_JOB_MUTATION);
  const [, resumeJob] = useMutation(RESUME_JOB_MUTATION);
  const [, cancelJob] = useMutation<{ cancelJob: boolean }>(
    CANCEL_JOB_MUTATION,
  );
  const [, moveToTop] = useMutation(MOVE_JOB_TO_TOP_MUTATION);
  const [, searchCrossSeedsNow] = useMutation<{
    searchCrossSeedsNow: CrossSeedSearchNow;
  }>(SEARCH_CROSS_SEEDS_NOW_MUTATION);
  const [, cancelPostProcessing] = useMutation(
    CANCEL_JOB_POST_PROCESSING_MUTATION,
  );
  const tv = onTv();
  // The TV shows no disk's room here.
  const [{ data: systemInfo }] = useQuery<{
    systemInfo: { configuredStorage: StorageVolume[] };
  }>({ query: STORAGE_VOLUMES_QUERY, pause: tv });

  const selection = useMemo(
    () =>
      queueSelection({
        tab: tab === "all" ? null : tab,
        facets,
        query,
        protocol,
        tag,
      }),
    [facets, protocol, query, tab, tag],
  );
  const input = useMemo(
    () => queuePageInput(selection, sort, pageIndex, pageSize),
    [pageIndex, pageSize, selection, sort],
  );
  const page = useQueuePage(input);
  const pageCount = Math.max(1, Math.ceil(page.totalCount / pageSize));

  // A queue that shrinks can leave the page index past the end. The page
  // shown is the last one there is, judged only on the asked page's own
  // count; the index follows after the render, never during it.
  const settled = !page.isLoading && !page.stale;
  const clampedPage = settled ? Math.min(pageIndex, pageCount - 1) : pageIndex;
  useEffect(() => {
    if (clampedPage !== pageIndex) setPageIndex(clampedPage);
  }, [clampedPage, pageIndex, setPageIndex]);
  const showingStale = page.stale || clampedPage !== pageIndex;

  /** A new filter, sort or page size starts again at the first page, with nothing ticked. */
  const reset = (change: () => void) => {
    change();
    setPageIndex(0);
    setPicked(new Set());
    setAllMatching(false);
  };

  const jobs = useMemo(
    () => page.jobs.filter((job) => !removedIds.has(job.id)),
    [page.jobs, removedIds],
  );

  // Only the torrents on the page are followed.
  const torrentIds = useMemo(
    () => jobs.filter((job) => job.protocol === "TORRENT").map((job) => job.id),
    [jobs],
  );
  const torrents = useTorrentSummaries(torrentIds);
  const seedingColumn =
    torrentsOn &&
    [...torrents.values()].some((torrent) => showsSeeding(torrent));
  // The row handlers read a job's protocol by id, so they keep their identity while the rows move.
  const jobsRef = useRef(jobs);
  const torrentsRef = useRef(torrents);
  useLayoutEffect(() => {
    jobsRef.current = jobs;
    torrentsRef.current = torrents;
  });
  const isTorrent = useCallback(
    (id: number) =>
      jobsRef.current.find((job) => job.id === id)?.protocol === "TORRENT",
    [],
  );

  // The time-left speed samples the bytes the estimate counts across the whole
  // queue, which the daemon totals; the page holds only its own rows.
  const etaSample = useMemo(
    () =>
      page.etaTotalBytes > page.etaDownloadedBytes
        ? [
            {
              id: 0,
              status: "DOWNLOADING" as const,
              totalBytes: page.etaTotalBytes,
              downloadedBytes: page.etaDownloadedBytes,
              remainingBytes: page.etaTotalBytes - page.etaDownloadedBytes,
            },
          ]
        : [],
    [page.etaDownloadedBytes, page.etaTotalBytes],
  );
  const idle = useMemo(
    () => nothingDownloading(page.stateCounts),
    [page.stateCounts],
  );
  const diskRate = useMemo(() => slowDiskRate(diskVolumes), [diskVolumes]);
  const etaConditions = useMemo(
    () => ({ paused: isPaused, speedLimit, idle, diskRate }),
    [isPaused, speedLimit, idle, diskRate],
  );
  const etaSpeed = useStableEtaSpeed(etaSample, speed, etaConditions);
  // A row a slow disk holds back runs at that disk's rate, not the download speed.
  const pace = useMemo(() => diskPace(jobs, diskVolumes), [jobs, diskVolumes]);
  const estimates = useMemo(
    () =>
      etaByIdFrom(page.etaThrough, etaSpeed, formatEtaFromRemainingBytes, pace),
    [etaSpeed, page.etaThrough, pace],
  );
  // Kept while every estimate reads the same, so the rows' time-left text is
  // drawn again only when some of it changes.
  const etaById = useSettled(estimates, sameEntries);

  const categories = useSettled(
    useMemo<CategoryEntry[]>(
      () =>
        categoryFacets({
          configured,
          counts: countsByFacet(page.categoryCounts),
          extras: queue.categories,
        }),
      [configured, page.categoryCounts, queue.categories],
    ),
    sameItems,
  );

  const protocolCounts = useSettled(
    useMemo(() => {
      const count = (protocol: JobProtocol) =>
        page.protocolCounts.find((entry) => entry.protocol === protocol)
          ?.count ?? 0;
      const torrents = count("TORRENT");
      const usenet = count("NZB");
      return { ALL: torrents + usenet, TORRENT: torrents, NZB: usenet };
    }, [page.protocolCounts]),
    shallowEqual,
  );

  const grouped = useMemo(() => {
    const buckets = new Map<DownloadGroup, JobData[]>();
    for (const group of DOWNLOAD_GROUP_ORDER) {
      buckets.set(group, []);
    }
    for (const job of jobs) {
      buckets.get(downloadGroup(job.status))!.push(job);
    }
    return buckets;
  }, [jobs]);

  const tabCounts = useSettled(
    useMemo(() => tabCountsFrom(page.stateCounts), [page.stateCounts]),
    shallowEqual,
  );
  // Each section's header counts its jobs across every page.
  const groupCounts = useSettled(
    useMemo(() => groupCountsFrom(page.stateCounts), [page.stateCounts]),
    shallowEqual,
  );
  // The section tick boxes read the groups and the ticks on screen through
  // these, so a box keeps its handler while the rows under it move.
  const groupedRef = useRef(grouped);
  const pickedRef = useRef(picked);
  useLayoutEffect(() => {
    groupedRef.current = grouped;
    pickedRef.current = picked;
  });

  const visibleGroups = DOWNLOAD_GROUP_ORDER.filter(
    (group) => grouped.get(group)!.length > 0,
  );
  // The cards in the order they are drawn, for the job beside them on a
  // tablet; nothing is sorted for it anywhere else.
  const jobPanes = useJobPanes();
  const etaSort = sort === "eta" ? etaById : null;
  const listedIds = useMemo(
    () =>
      jobPanes
        ? DOWNLOAD_GROUP_ORDER.flatMap((group) =>
            sortJobs(grouped.get(group)!, sort, etaSort).map((job) => job.id),
          )
        : NO_IDS,
    [jobPanes, grouped, sort, etaSort],
  );
  // Rows that came, not a failed or outdated answer, say which jobs are listed.
  const pane = useJobPane(
    listedIds,
    !page.isLoading && page.error === null && !page.stale,
  );

  const selected = jobs.find((job) => job.id === selectedId) ?? null;
  // A second click on the row that is open closes its inspector.
  const toggleSelected = useCallback(
    (id: number) => setSelectedId((current) => (current === id ? null : id)),
    [],
  );

  // Ticks hold across pages. A ticked download leaves the selection only when
  // it leaves the queue: finished, failed or removed.
  const dropDeparted = useCallback(
    (previous: unknown, response: { queueEvents: QueueEventSummary }) => {
      const id = departedId(response.queueEvents);
      if (id !== null) setPicked((current) => withoutIds(current, [id]));
      return previous;
    },
    [],
  );
  useSubscription({ query: HISTORY_FACADE_EVENTS_SUBSCRIPTION }, dropDeparted);

  const togglePicked = useCallback((id: number) => {
    setAllMatching(false);
    setPicked((current) => {
      const next = new Set(current);
      if (next.has(id)) {
        next.delete(id);
      } else {
        next.add(id);
      }
      return next;
    });
  }, []);

  /** Tick or untick a whole section, both ways, like select-all on a page. */
  const toggleGroup = useCallback((group: DownloadGroup) => {
    const rows = groupedRef.current.get(group) ?? [];
    const allPicked = rows.every((job) => pickedRef.current.has(job.id));
    setAllMatching(false);
    setPicked((current) => {
      const next = new Set(current);
      for (const job of rows) {
        if (allPicked) {
          next.delete(job.id);
        } else {
          next.add(job.id);
        }
      }
      return next;
    });
  }, []);

  const clearPicked = () => {
    setPicked(new Set());
    setAllMatching(false);
  };

  const refreshQueue = page.refresh;
  const pickedCount = allMatching ? page.totalCount : picked.size;
  // Every row on the page is ticked and more match than are ticked.
  const canSelectAllMatching =
    !allMatching &&
    !showingStale &&
    jobs.length > 0 &&
    jobs.every((job) => picked.has(job.id)) &&
    page.totalCount > picked.size;

  const bulkReport = (kind: BulkReport, total: number, refused: number) =>
    refused === 0
      ? countLabel(t, `next.downloads.bulk.${kind}`, total)
      : t(`next.downloads.bulk.${kind}Partial`, {
          done: total - refused,
          total,
          refused,
        });

  /**
   * One batch for the whole selection: the ticked rows by id, or every job
   * the filters match by the filters themselves, with the count the operator
   * saw. The ids it carried out leave the selection, and so do those the
   * queue no longer holds; the rest stay ticked, and the report says how many
   * went through. A request error is named only when nothing did. When the
   * queue moved under a selection, nothing is done and the operator is asked
   * again with the count it matches now.
   */
  const runBatch = async (
    kind: BulkReport,
    mutation: TypedDocumentNode<
      Record<string, BatchResult>,
      Record<string, unknown>
    >,
    field: string,
    extra: Record<string, unknown> = {},
    before?: (target: QueueBatchTarget) => void,
    confirmed: number = page.totalCount,
  ): Promise<ReadonlySet<number> | null> => {
    const target = batchTarget(allMatching, picked, selection, confirmed);
    setBulkBusy(true);
    before?.(target);
    const result = await client
      .mutation(mutation, { target, ...extra })
      .toPromise();
    setBulkBusy(false);
    const answer = result.data?.[field];
    if (!answer) {
      const matched =
        "selection" in target ? conflictCount(result.error) : null;
      if (matched !== null) {
        setReconfirm({
          matched,
          run: () =>
            void runBatch(kind, mutation, field, extra, before, matched),
        });
        refreshQueue();
        return null;
      }
      setReport(
        t("next.downloads.bulk.failed", {
          message: result.error?.message ?? "",
        }),
      );
      refreshQueue();
      return null;
    }
    const refused = new Set(
      answer.refused
        .filter((entry) => refusalCode(entry.code) !== "NOT_FOUND")
        .map((entry) => entry.id),
    );
    if ("ids" in target) {
      setPicked(
        (current) => new Set([...current].filter((id) => refused.has(id))),
      );
    } else {
      setPicked(new Set());
    }
    setAllMatching(false);
    setReport(bulkReport(kind, answer.matched, answer.refused.length));
    refreshQueue();
    return refused;
  };

  const pausePicked = () =>
    runBatch("paused", PAUSE_QUEUE_ITEMS_MUTATION, "pauseQueueItems");
  const resumePicked = () =>
    runBatch("resumed", RESUME_QUEUE_ITEMS_MUTATION, "resumeQueueItems");
  const setPickedPriority = (priority: JobPriority) =>
    runBatch(
      "priority",
      SET_QUEUE_ITEMS_PRIORITY_MUTATION,
      "setQueueItemsPriority",
      { priority },
    );
  const setPickedCategory = (category: string) =>
    runBatch(
      "category",
      SET_QUEUE_ITEMS_CATEGORY_MUTATION,
      "setQueueItemsCategory",
      { category },
    );

  const closeConfirmCancel = () => {
    setConfirmCancel(false);
    setCancelDeletesTorrentFiles(false);
  };
  // The selection may hold a torrent: every match is selected, or a ticked
  // row is a torrent or is on another page.
  const pickedMayHoldTorrents = (() => {
    if (!confirmCancel || !torrentsOn) return false;
    if (allMatching) return true;
    const protocolOnPage = new Map(jobs.map((job) => [job.id, job.protocol]));
    return [...picked].some((id) => {
      const protocol = protocolOnPage.get(id);
      return protocol === undefined || protocol === "TORRENT";
    });
  })();

  // Ticked rows leave the list the moment the cancel is sent, and any the
  // daemon refuses come back once it answers.
  const cancelPicked = async () => {
    let hidden: number[] = [];
    const refused = await runBatch(
      "cancelled",
      CANCEL_QUEUE_ITEMS_MUTATION,
      "cancelQueueItems",
      { deleteTorrentFiles: cancelDeletesTorrentFiles },
      (target) => {
        if ("ids" in target) {
          hidden = target.ids;
          setRemovedIds((current) => new Set([...current, ...target.ids]));
          setSelectedId((current) =>
            current !== null && target.ids.includes(current) ? null : current,
          );
        }
      },
    );
    const back = refused === null ? new Set(hidden) : refused;
    if (back.size > 0) {
      setRemovedIds(
        (current) => new Set([...current].filter((id) => !back.has(id))),
      );
    }
    closeConfirmCancel();
  };

  const priorityOptions: { value: JobPriority; label: string }[] = [
    { value: "HIGH", label: t("upload.priorityHigh") },
    { value: "NORMAL", label: t("upload.priorityNormal") },
    { value: "LOW", label: t("upload.priorityLow") },
  ];

  const categoryOptions = [
    { value: "", label: t("next.categories.uncategorised") },
    ...configured.map((category) => ({
      value: category.name,
      label: category.name,
    })),
  ];

  // One set of actions, shown in the tab row where it fits and in its own bar where it does not.
  const bulkActions = (
    <>
      {canSelectAllMatching ? (
        <BulkButton disabled={bulkBusy} onClick={() => setAllMatching(true)}>
          {t("next.downloads.selectAllMatching", { count: page.totalCount })}
        </BulkButton>
      ) : null}
      <BulkButton
        icon="pause"
        disabled={bulkBusy}
        onClick={() => void pausePicked()}
      >
        {t("action.pause")}
      </BulkButton>
      <BulkButton
        icon="resume"
        disabled={bulkBusy}
        onClick={() => void resumePicked()}
      >
        {t("action.resume")}
      </BulkButton>
      <BulkMenu
        icon="priority"
        label={t("next.downloads.setPriority")}
        disabled={bulkBusy}
        options={priorityOptions}
        onSelect={onPicked(
          priorityOptions,
          (value) => void setPickedPriority(value),
        )}
      >
        {t("table.priority")}
      </BulkMenu>
      <BulkMenu
        icon="categories"
        label={t("next.downloads.setCategory")}
        disabled={bulkBusy}
        options={categoryOptions}
        onSelect={(value) => void setPickedCategory(value)}
      >
        {t("table.category")}
      </BulkMenu>
      {/* Every match holds no ids to read links for; it copies ticked rows only. */}
      {torrentsOn && !allMatching ? (
        <BulkButton
          icon="copy"
          testId={torrentTestIds.bulkCopyMagnet}
          onClick={() =>
            void copyMagnetLinks(client, [...picked], t).then((outcome) =>
              setReport(outcome.message),
            )
          }
        >
          {t("next.torrent.copyMagnet")}
        </BulkButton>
      ) : null}
      <BulkButton
        icon="cancelDownload"
        tone="danger"
        disabled={bulkBusy}
        onClick={() => setConfirmCancel(true)}
      >
        {t("action.cancel")}
      </BulkButton>
    </>
  );

  const remainingBytes = page.remainingBytes;

  const volumes = systemInfo?.systemInfo?.configuredStorage ?? [];

  const handleRemoved = useCallback((id: number) => {
    setRemovedIds((current) => new Set(current).add(id));
    setSelectedId((current) => (current === id ? null : current));
  }, []);

  const pauseRow = useCallback(
    (id: number, paused: boolean) => {
      const wasMissing =
        !paused && isFilesMissing(torrentsRef.current.get(id)?.state);
      void (paused ? pauseJob({ id }) : resumeJob({ id })).then(
        async (result) => {
          if (result.error) setReport(torrentErrorText(result.error));
          refreshQueue();
          if (
            !result.error &&
            wasMissing &&
            (await stillFilesMissing(client, id))
          )
            setFilesMissingId(id);
        },
      );
    },
    [client, pauseJob, refreshQueue, resumeJob, setReport],
  );
  const askCancelRow = useCallback(
    (id: number) =>
      isTorrent(id) ? setRemoveTorrentId(id) : setConfirmRowCancel(id),
    [isTorrent],
  );

  // Like the bulk cancel: the row leaves the moment the cancel is sent and
  // comes back if the daemon refuses it.
  const cancelRow = async () => {
    const id = confirmRowCancel;
    setConfirmRowCancel(null);
    if (id === null) {
      return;
    }
    handleRemoved(id);
    const result = await cancelJob({ id });
    if (result.error || result.data?.cancelJob !== true) {
      setRemovedIds((current) => {
        const next = new Set(current);
        next.delete(id);
        return next;
      });
      setReport(result.error?.message ?? t("next.inspector.removeFailed"));
    }
    refreshQueue();
  };
  const rowCancelJob =
    confirmRowCancel === null
      ? null
      : (jobs.find((job) => job.id === confirmRowCancel) ?? null);

  /** A row's own change of priority or category; what is ticked stays as it is. */
  const updateRow = async (
    id: number,
    kind: BulkReport,
    mutation: TypedDocumentNode<
      Record<string, BatchResult>,
      Record<string, unknown>
    >,
    field: string,
    extra: Record<string, unknown>,
  ) => {
    const result = await client
      .mutation(mutation, { target: { ids: [id] }, ...extra })
      .toPromise();
    const answer = result.data?.[field];
    setReport(
      answer
        ? bulkReport(kind, answer.matched, answer.refused.length)
        : t("next.downloads.bulk.failed", {
            message: result.error?.message ?? "",
          }),
    );
    refreshQueue();
  };

  const contextMenu = useContextMenu();
  // The TV app's panel of one row's actions, and its question before a recheck.
  const [panelId, setPanelId] = useState<number | null>(null);
  const closePanel = useCallback(() => setPanelId(null), []);
  const [recheckId, setRecheckId] = useState<number | null>(null);
  const copyMagnets = (ids: readonly number[]) =>
    void copyMagnetLinks(client, ids, t).then((outcome) =>
      setReport(outcome.message),
    );

  const openSelectionMenu = (at: MenuPoint) =>
    contextMenu.open({
      at,
      label: t("bulk.selected", { count: pickedCount }),
      heading: t("bulk.selected", { count: pickedCount }),
      entries: queueSelectionMenu(
        { busy: bulkBusy, copyMagnet: torrentsOn && !allMatching },
        { priorities: priorityOptions, categories: categoryOptions },
        {
          pause: t("action.pause"),
          resume: t("action.resume"),
          priority: t("table.priority"),
          category: t("table.category"),
          copyMagnet: t("next.torrent.copyMagnet"),
          cancel: t("next.downloads.cancelTitle"),
        },
        {
          onPause: () => void pausePicked(),
          onResume: () => void resumePicked(),
          onPriority: (priority) => void setPickedPriority(priority),
          onCategory: (category) => void setPickedCategory(category),
          onCopyMagnet: () => copyMagnets([...picked]),
          onCancel: () => setConfirmCancel(true),
        },
      ),
    });

  /** What can be done with one row: its menu, and its panel in the TV app. */
  const rowEntries = (job: JobData) => {
    const { id } = job;
    const name = formatJobReleaseName(job);
    const summary = torrents.get(id);
    return queueRowMenu(
      {
        paused: statusToken(job.status) === "paused",
        torrent: job.protocol === "TORRENT",
        torrentsOn,
        whole: summary !== undefined && showsSeeding(summary),
        crossSeedSearch,
        // Only while scripts run: a job waiting for a script slot reports itself as queued.
        postProcessing: scripts && job.status === "POST_PROCESSING",
        category: job.category ?? "",
      },
      { priorities: priorityOptions, categories: categoryOptions },
      {
        pause: t("action.pause"),
        resume: t("action.resume"),
        top: t("next.inspector.topOfQueue"),
        priority: t("table.priority"),
        category: t("table.category"),
        open: t("next.menu.open"),
        copyName: t("next.menu.copyName"),
        copyMagnet: t("next.torrent.copyMagnet"),
        searchCrossSeeds: t("next.crossSeed.search"),
        stopScripts: t("next.inspector.stopScripts"),
        cancel: t("next.job.cancelTitle"),
      },
      {
        onPause: () => pauseRow(id, true),
        onResume: () => pauseRow(id, false),
        onTop: () =>
          void moveToTop({ id }).then((result) => {
            if (result.error) setReport(torrentErrorText(result.error));
            refreshQueue();
          }),
        onPriority: (priority) =>
          void updateRow(
            id,
            "priority",
            SET_QUEUE_ITEMS_PRIORITY_MUTATION,
            "setQueueItemsPriority",
            { priority },
          ),
        onCategory: (category) =>
          void updateRow(
            id,
            "category",
            SET_QUEUE_ITEMS_CATEGORY_MUTATION,
            "setQueueItemsCategory",
            { category },
          ),
        onOpen: () => pane.open(id),
        onCopyName: () =>
          void copyText(name).then((taken) =>
            setReport(
              t(taken ? "next.menu.nameCopied" : "next.menu.copyFailed"),
            ),
          ),
        onCopyMagnet: () => copyMagnets([id]),
        onSearchCrossSeeds: () =>
          void searchCrossSeedsNow({ jobId: id }).then((result) => {
            const answer = result.data?.searchCrossSeedsNow;
            if (result.error) setReport(torrentErrorText(result.error));
            else if (answer) setReport(t(crossSeedSearchNowKey(answer)));
          }),
        onStopScripts: () =>
          void cancelPostProcessing({ jobId: id }).then((result) => {
            if (result.error) setReport(result.error.message);
          }),
        onCancel: () => askCancelRow(id),
      },
    );
  };

  const openRowMenu = (job: JobData, at: MenuPoint) => {
    const name = formatJobReleaseName(job);
    contextMenu.open({
      at,
      label: t("next.menu.actionsFor", { name }),
      heading: name,
      entries: rowEntries(job),
    });
  };

  /** The menu of a right-clicked row: the selection's when the row is one of several ticked. */
  const openMenu = (id: number, at: MenuPoint) => {
    // Every match is the selection on whichever page the row is drawn.
    if (allMatching || (picked.has(id) && picked.size > 1)) {
      openSelectionMenu(at);
      return;
    }
    const job = jobs.find((candidate) => candidate.id === id);
    if (job) openRowMenu(job, at);
  };
  // The rows get one callback that never changes; it reads the page as last drawn.
  const openMenuRef = useRef(openMenu);
  useLayoutEffect(() => {
    openMenuRef.current = openMenu;
  });
  const onRowMenu = useCallback(
    (id: number, at: MenuPoint) => openMenuRef.current(id, at),
    [],
  );

  // An egress or a provider quota stops every download that would otherwise
  // be fetching, whatever its own status says; so does pausing everything.
  const blocked =
    downloadBlock.kind === "EGRESS_QUOTA" ||
    downloadBlock.kind === "SERVER_QUOTA";
  const blockEta =
    downloadBlock.kind === "SERVER_QUOTA"
      ? t("jobs.serverQuotaEta")
      : t("jobs.egressQuotaEta", {
          resetAt: formatDayClock(downloadBlock.windowEndsAtEpochMs),
        });
  const blockLabel =
    downloadBlock.kind === "SERVER_QUOTA"
      ? t("jobs.serverQuotaBadge")
      : t("jobs.egressQuotaBadge");

  // A speed test, and a device off Wi-Fi, hold the queue apart from a pause.
  const offWifi = downloadBlock.kind === "WIFI";
  const heldBy =
    downloadBlock.kind === "SPEED_TEST"
      ? t("jobs.speedTestBadge")
      : offWifi
        ? t("jobs.wifiBadge")
        : t("next.downloads.waitPaused");
  // Resuming does not bring Wi-Fi back, so the control offers the pause.
  const weaverPaused = isPaused && !offWifi;

  /** What stands in for time left while a download is held; null when it is not. */
  const heldValue = useCallback(
    (job: JobData): string | null => {
      if (statusToken(job.status) === "paused")
        return offWifi ? heldBy : t("next.downloads.waitPaused");
      if (HELD_BACK_STATUSES.has(job.status)) {
        if (blocked) return blockEta;
        if (isPaused) return heldBy;
        // The torrents' own hold reads on its rows as the queue's pause does.
        if (torrentsPaused && job.protocol === "TORRENT")
          return t("next.downloads.waitPaused");
      }
      return null;
    },
    [blockEta, blocked, heldBy, isPaused, offWifi, t, torrentsPaused],
  );
  const holdValue = useCallback(
    (job: JobData): string | null =>
      blocked && HELD_BACK_STATUSES.has(job.status) ? blockLabel : null,
    [blockLabel, blocked],
  );
  /** What the download is doing with its disk, in full; null when the row shows nothing of it. */
  const diskValue = useCallback(
    (job: JobData): string | null => diskDetail(t, job, diskVolumes),
    [t, diskVolumes],
  );

  // A phone held sideways has the pager at the end of the list, not under it.
  const shortPhone = useShortPhone();
  // A phone has the add button over the list; a tablet has Add in its rail.
  const phone = usePhone();
  // In the touch layout the queue is cards, the tabs are chips at the top of
  // the list, and the pager ends the list.
  const touch = useTouchLayout();
  const [searchShown, setSearchShown] = useState(false);
  // The top bar folds to one line once the list scrolls.
  const [scrolled, setScrolled] = useState(false);
  const [phoneMenu, setPhoneMenu] = useState<"sort" | "priority" | null>(null);
  const [selectionSheet, setSelectionSheet] = useState(false);
  const pagerAtEnd = touch || shortPhone;
  const pager = (
    <Pagination
      pageIndex={clampedPage}
      pageCount={pageCount}
      onPage={(next) =>
        setPageIndex(Math.max(0, Math.min(pageCount - 1, next)))
      }
      pageSize={pageSize}
      pageSizes={PAGE_SIZES}
      onPageSize={(next) => reset(() => setPageSize(next))}
      total={page.totalCount}
    />
  );

  const queueTabs = [
    {
      id: "all" as const,
      label: t("history.filterAll"),
      count: tabCounts.all,
    },
    {
      id: "downloading" as const,
      label: t("next.downloads.tabDownloading"),
      count: tabCounts.downloading,
    },
    ...(torrentsOn
      ? [
          {
            id: "seeding" as const,
            label: t("next.downloads.tabSeeding"),
            count: tabCounts.seeding,
          },
        ]
      : []),
    {
      id: "queued" as const,
      label: t("status.queued"),
      count: tabCounts.queued,
    },
    {
      id: "paused" as const,
      label: t("status.paused"),
      count: tabCounts.paused,
    },
  ];
  const sortLabel = t(
    SORT_OPTIONS.find((option) => option.value === sort)!.label,
  );
  const left = queueLeft(page.stateCounts, remainingBytes);
  const leftText = (bytesLeft: (size: string) => string) => {
    if (left.kind !== "bytes" && page.isLoading)
      return t("next.downloads.fetchingQueue");
    switch (left.kind) {
      case "bytes":
        return bytesLeft(formatSize(left.bytes));
      case "clear":
        return t("next.downloads.queueClear");
      case "paused":
        return t("status.paused");
      case "stalled":
        return t("status.stalled");
      case "working":
        return t("next.downloads.leftShort", { size: formatSize(0) });
    }
  };
  const leftLine = leftText(
    (size) =>
      `${t("next.downloads.leftShort", { size })} · ${formatEtaFromRemainingBytes(remainingBytes, etaSpeed)}`,
  );
  const phoneSpeed = splitSpeed(
    (weaverPaused ? 0 : speed) + (torrentsOn ? torrentDownSpeed : 0),
  );

  /** What a row's actions ask, whatever draws the rows. */
  const rowDialogs = (
    <>
      <ConfirmDialog
        open={confirmRowCancel !== null}
        title={t("next.job.cancelTitle")}
        note={rowCancelJob ? formatJobReleaseName(rowCancelJob) : undefined}
        destructive
        body={t("next.job.cancelBody")}
        confirmLabel={t("next.job.cancelTitle")}
        dismissLabel={t("next.downloads.keepDownloading")}
        onConfirm={() => void cancelRow()}
        onDismiss={() => setConfirmRowCancel(null)}
      />

      <FilesMissingDialog
        open={filesMissingId !== null}
        note={(() => {
          const job = jobs.find((candidate) => candidate.id === filesMissingId);
          return job ? formatJobReleaseName(job) : undefined;
        })()}
        onDismiss={() => setFilesMissingId(null)}
        onRecheck={() => {
          const id = filesMissingId;
          setFilesMissingId(null);
          if (id === null) return;
          void recheckTorrent({ id }).then((result) => {
            if (result.error) setReport(torrentErrorText(result.error));
            refreshQueue();
          });
        }}
        other={{
          label: t("next.inspector.openDetail"),
          onConfirm: () => {
            const id = filesMissingId;
            if (id === null) return;
            setFilesMissingId(null);
            pane.open(id);
          },
        }}
      />

      <TorrentRemoveDialog
        id={removeTorrentId}
        goalLeft={
          removeTorrentId === null
            ? null
            : (torrents.get(removeTorrentId)?.seedingGoalLeft ?? null)
        }
        name={(() => {
          const job = jobs.find(
            (candidate) => candidate.id === removeTorrentId,
          );
          return job ? formatJobReleaseName(job) : undefined;
        })()}
        onRemoved={(id) => {
          setRemoveTorrentId(null);
          handleRemoved(id);
          refreshQueue();
        }}
        onFailed={(message) => {
          setRemoveTorrentId(null);
          setReport(message);
        }}
        onDismiss={() => setRemoveTorrentId(null)}
      />

      <AddNzbDialog
        open={uploadOpen}
        initialFiles={droppedFiles}
        initialLink={handedLink}
        onClose={() => {
          setUploadOpen(false);
          setDroppedFiles(null);
          setHandedLink(null);
        }}
      />
    </>
  );

  const showRow = useCallback((id: number) => setPanelId(id), []);
  const panelJob = jobs.find((job) => job.id === panelId) ?? null;
  const panelReason = useTorrentReason(
    panelJob?.protocol === "TORRENT" ? panelJob.id : null,
  );
  useReturnToRow(tv && jobs.length > 0);
  if (tv) {
    const listed = DOWNLOAD_GROUP_ORDER.flatMap((group) =>
      sortJobs(grouped.get(group)!, sort, etaSort),
    );
    const empty = queue.summary.totalItems === 0 && jobs.length === 0;
    return (
      <NextShell
        title={t("next.nav.downloads")}
        tvControls={
          <TvQueueControls
            paused={weaverPaused}
            onPause={() => void (weaverPaused ? resumeAll({}) : pauseAll({}))}
          />
        }
        beforeContent={
          <TvTabs
            testId="queue"
            tabs={queueTabs}
            active={tab}
            onSelect={(next) => reset(() => setTab(next))}
          />
        }
        afterContent={
          empty ? undefined : (
            <TvPager
              pageIndex={clampedPage}
              pageCount={pageCount}
              pageSize={pageSize}
              total={page.totalCount}
              onPage={setPageIndex}
            >
              <span className="text-wv-muted">{leftLine}</span>
            </TvPager>
          )
        }
        statusNoteId={reportId}
        statusNote={report ?? undefined}
      >
        {!page.isLoading && empty ? (
          <TvNoDownloads />
        ) : (
          <TvList>
            {listed.length === 0 ? (
              <TvEmpty>
                {t(
                  page.isLoading
                    ? "next.common.loading"
                    : "next.downloads.noMatchTitle",
                )}
              </TvEmpty>
            ) : (
              <QueueEtaContext value={etaById}>
                {listed.map((job) => {
                  const torrent = torrents.get(job.id);
                  return (
                    <TvDownloadLine
                      key={job.id}
                      job={job}
                      statusLabel={statusLabel}
                      held={heldValue(job)}
                      hold={shareWait(t, job) ?? holdValue(job)}
                      seeding={
                        torrent !== undefined && showsSeeding(torrent)
                          ? torrent
                          : null
                      }
                      onSelect={showRow}
                    />
                  );
                })}
              </QueueEtaContext>
            )}
          </TvList>
        )}
        <TvPanel
          request={
            panelJob === null
              ? null
              : {
                  title: formatJobReleaseName(panelJob),
                  note: tvRowNote(t, panelJob, torrents.get(panelJob.id)),
                  reason: panelReason ?? shareWait(t, panelJob) ?? undefined,
                  openLabel: t("next.job.details"),
                  onOpen: () => {
                    leaveFromRow(torrentTestIds.queueRow(panelJob.id));
                    pane.open(panelJob.id);
                  },
                  entries: tvRowEntries(
                    rowEntries(panelJob),
                    panelJob.protocol === "TORRENT"
                      ? {
                          recheck: t("next.torrent.recheck"),
                          onRecheck: () => setRecheckId(panelJob.id),
                          remove: t("next.common.remove"),
                        }
                      : null,
                  ),
                }
          }
          onClose={closePanel}
        />
        {rowDialogs}
        <ConfirmDialog
          open={recheckId !== null}
          title={t("next.torrent.recheck")}
          body={t("next.torrent.recheckBody")}
          confirmLabel={t("next.torrent.recheck")}
          onConfirm={() => {
            const id = recheckId;
            setRecheckId(null);
            if (id === null) return;
            void recheckTorrent({ id }).then((result) => {
              if (result.error) setReport(torrentErrorText(result.error));
              refreshQueue();
            });
          }}
          onDismiss={() => setRecheckId(null)}
        />
      </NextShell>
    );
  }

  return (
    <NextShell
      title={t("next.nav.downloads")}
      aside={
        pane.openId === null ? undefined : (
          <JobDetail
            key={pane.openId}
            jobId={pane.openId}
            Frame={PanelFrame}
            beside={pane.panes}
            onBack={pane.close}
            onGone={pane.onGone}
          />
        )
      }
      asideOnly={!pane.panes}
      onAdd={() => setUploadOpen(true)}
      phoneBar={
        pickedCount > 0 ? (
          <PhoneTopBar
            overflow={false}
            actions={
              <>
                <PhoneIconButton
                  icon="pause"
                  label={t("action.pause")}
                  disabled={bulkBusy}
                  onClick={() => void pausePicked()}
                />
                <div className="relative">
                  <PhoneIconButton
                    icon="priority"
                    label={t("next.downloads.setPriority")}
                    disabled={bulkBusy}
                    aria-haspopup="menu"
                    aria-expanded={phoneMenu === "priority"}
                    data-wv-menu-trigger=""
                    onClick={() =>
                      setPhoneMenu(phoneMenu === "priority" ? null : "priority")
                    }
                  />
                  <Menu
                    open={phoneMenu === "priority"}
                    onDismiss={() => setPhoneMenu(null)}
                    label={t("next.downloads.setPriority")}
                    className="top-12 right-0 w-[200px]"
                  >
                    {priorityOptions.map((option) => (
                      <MenuItem
                        key={option.value}
                        onSelect={() => {
                          setPhoneMenu(null);
                          void setPickedPriority(option.value);
                        }}
                      >
                        {option.label}
                      </MenuItem>
                    ))}
                  </Menu>
                </div>
                <PhoneIconButton
                  icon="cancelDownload"
                  label={t("action.cancel")}
                  tone="danger"
                  disabled={bulkBusy}
                  onClick={() => setConfirmCancel(true)}
                />
                <PhoneIconButton
                  icon="moreActions"
                  label={t("next.common.moreActions")}
                  onClick={() => setSelectionSheet(true)}
                />
              </>
            }
          >
            <div className="flex min-w-0 flex-1 items-center gap-1">
              <PhoneIconButton
                icon="close"
                label={t("next.common.clear")}
                onClick={clearPicked}
              />
              <PhoneSelectedCount
                label={t("bulk.selected", { count: pickedCount })}
                count={pickedCount}
              />
            </div>
          </PhoneTopBar>
        ) : (
          <PhoneTopBar
            actions={
              <>
                <PhoneIconButton
                  icon={weaverPaused ? "resume" : "pause"}
                  label={t(
                    weaverPaused ? WEAVER_PAUSE.resume : WEAVER_PAUSE.pause,
                  )}
                  tone={weaverPaused ? "warn" : "fg"}
                  onClick={() =>
                    void (weaverPaused ? resumeAll({}) : pauseAll({}))
                  }
                  testId={
                    weaverPaused
                      ? WEAVER_PAUSE.testIds.resume
                      : WEAVER_PAUSE.testIds.pause
                  }
                />
                <PhoneIconButton
                  icon="search"
                  label={t("next.downloads.search")}
                  aria-expanded={searchShown || query !== ""}
                  onClick={() => {
                    if (searchShown || query !== "") {
                      reset(() => setQuery(""));
                      setSearchShown(false);
                    } else {
                      setSearchShown(true);
                    }
                  }}
                  testId={testIds.queueSearchOpen}
                />
              </>
            }
          >
            <h1
              aria-label={`${t("next.nav.downloads")}, ${phoneSpeed.value} ${phoneSpeed.unit}`}
              className={cn(
                "m-0 flex min-w-0 flex-1",
                scrolled
                  ? "items-baseline gap-3"
                  : "flex-col items-start gap-px",
              )}
            >
              <span
                className={cn(
                  "font-wv-mono font-semibold tracking-[-0.02em] whitespace-nowrap",
                  scrolled
                    ? "text-[20px] leading-[26px]"
                    : "text-[27px] leading-[30px]",
                )}
              >
                {phoneSpeed.value}
                <span className="ml-[7px] text-[14px] font-normal tracking-normal text-wv-muted">
                  {phoneSpeed.unit}
                </span>
              </span>
              <span className="min-w-0 truncate font-wv-mono text-[13px] leading-[17px] text-wv-muted">
                {leftLine}
              </span>
            </h1>
          </PhoneTopBar>
        )
      }
      // On a phone the queue gets the screen: the controls wait behind one
      // button, which shows a hold or an active search while they are away.
      controlsFlyout={{
        flag:
          isPaused || (torrentsOn && torrentsPaused)
            ? "warn"
            : query !== ""
              ? "accent"
              : undefined,
        content: (close) => (
          <QueuePhoneControls
            query={query}
            onQuery={(next) => reset(() => setQuery(next))}
            pauses={[
              {
                key: "weaver",
                pauseLabel: t(WEAVER_PAUSE.pause),
                resumeLabel: t(WEAVER_PAUSE.resume),
                resumingInKey: WEAVER_PAUSE.resumingIn,
                paused: weaverPaused,
                resumeAt,
                onPause: (resumeAfterSecs) =>
                  void pauseAll({ resumeAfterSecs }),
                onResume: () => void resumeAll({}),
              } satisfies PhonePause,
              ...(torrentsOn
                ? [
                    {
                      key: "torrents",
                      pauseLabel: t(TORRENTS_PAUSE.pause),
                      resumeLabel: t(TORRENTS_PAUSE.resume),
                      resumingInKey: TORRENTS_PAUSE.resumingIn,
                      paused: torrentsPaused,
                      resumeAt: torrentsResumeAt,
                      onPause: (resumeAfterSecs?: number) =>
                        void pauseClass({ class: "TORRENT", resumeAfterSecs }),
                      onResume: () => void resumeClass({ class: "TORRENT" }),
                    } satisfies PhonePause,
                  ]
                : []),
            ]}
            note={
              torrentsOn ? <ScheduleSeedingNote torrents={torrents} /> : null
            }
            onAdd={() => setUploadOpen(true)}
            close={close}
          />
        ),
      }}
      controls={
        <>
          <TextField
            label={t("next.downloads.search")}
            placeholder={t("next.downloads.search")}
            mono={false}
            value={query}
            onChange={(next) => reset(() => setQuery(next))}
            // Below sm the search takes what the controls row leaves; between sm
            // and lg it narrows so the header's controls keep to one line.
            className="w-auto min-w-0 flex-[1_1_132px] sm:w-[160px] sm:flex-none lg:w-[224px]"
          />
          <PauseControl
            target={WEAVER_PAUSE}
            paused={weaverPaused}
            resumeAt={resumeAt}
            onPause={(resumeAfterSecs) => void pauseAll({ resumeAfterSecs })}
            onResume={() => void resumeAll({})}
          />
          {torrentsOn ? (
            <>
              <ScheduleSeedingNote torrents={torrents} />
              <PauseControl
                target={TORRENTS_PAUSE}
                paused={torrentsPaused}
                resumeAt={torrentsResumeAt}
                onPause={(resumeAfterSecs) =>
                  void pauseClass({ class: "TORRENT", resumeAfterSecs })
                }
                onResume={() => void resumeClass({ class: "TORRENT" })}
              />
            </>
          ) : null}
          <SpeedLimitControl />
          <PrimaryButton
            icon="add"
            onClick={() => setUploadOpen(true)}
            testId={torrentTestIds.addOpen}
          >
            {t("next.addNzb.title")}
          </PrimaryButton>
        </>
      }
      railMiddle={
        <>
          {/* A provider the daemon is holding back is the usual reason a queue
              looks stalled, so Downloads says so rather than leaving it to the
              diagnostic screens. The block draws nothing when all is well. */}
          <AttentionBlock />
          {torrentsOn ? (
            <ProtocolFilterBlock
              counts={protocolCounts}
              selected={protocol}
              onSelect={(facet) => reset(() => setProtocol(facet))}
            />
          ) : null}
          <CategoryListBlock
            items={categories}
            selected={facets}
            onToggle={(key) =>
              reset(() => setFacets((current) => toggleFacet(current, key)))
            }
            onClear={() => reset(() => setFacets(NO_FACETS))}
          />
          <TagFilterBlock
            selected={tag}
            onSelect={(next) => reset(() => setTag(next))}
          />
        </>
      }
      railFooter={<ProvidersBlock />}
      beforeContent={
        <>
          {/* The time to finish and the disks give way to the queue on a touch screen. */}
          <div className="wv-summary flex flex-none border-b border-wv-hairline bg-wv-app wv-touch:hidden">
            <MetricCell
              eyebrow={t("next.downloads.completeIn")}
              value={
                remainingBytes > 0
                  ? formatEtaFromRemainingBytes(remainingBytes, etaSpeed)
                  : EM_DASH
              }
              note={leftText((size) =>
                t("next.downloads.leftToFetch", { size }),
              )}
            />
            <StorageMounts
              volumes={volumes}
              className="flex-1 border-t border-wv-hairline px-4 py-4 sm:px-6 lg:border-t-0"
            />
          </div>

          <Tabs
            className="wv-touch:hidden"
            tabs={queueTabs}
            active={tab}
            onSelect={(next) => reset(() => setTab(next))}
            testId="queue"
            center={
              pickedCount === 0 ? undefined : (
                <BulkCluster count={pickedCount} onClear={clearPicked}>
                  {bulkActions}
                </BulkCluster>
              )
            }
            right={
              <div className="relative">
                <button
                  type="button"
                  data-wv-menu-trigger=""
                  aria-haspopup="menu"
                  aria-expanded={sortOpen}
                  aria-label={`${t("next.downloads.sortBy")} ${t(
                    SORT_OPTIONS.find((option) => option.value === sort)!.label,
                  )}`}
                  onClick={() => setSortOpen((previous) => !previous)}
                  // On a phone the tabs keep the row, and sort is one icon at its end.
                  className="flex items-center gap-[6px] font-wv-mono text-[11.5px] text-wv-muted hover:text-wv-fg max-sm:-mr-2 max-sm:size-11 max-sm:justify-center max-sm:border-l max-sm:border-wv-hairline"
                >
                  <Icon name="priority" size={17} className="sm:hidden" />
                  <span className="max-sm:hidden">
                    {t("next.downloads.sortBy")}
                  </span>
                  <span className="font-semibold text-wv-fg max-sm:hidden">
                    {t(
                      SORT_OPTIONS.find((option) => option.value === sort)!
                        .label,
                    )}
                  </span>
                  <Icon name="dropdown" size={12} className="max-sm:hidden" />
                </button>
                <Menu
                  open={sortOpen}
                  onDismiss={() => setSortOpen(false)}
                  label={t("next.downloads.sortMenu")}
                  className="top-[26px] right-0 w-[164px] max-sm:top-[44px] max-sm:right-[-8px]"
                >
                  {SORT_OPTIONS.map((option) => (
                    <MenuItem
                      key={option.value}
                      selected={option.value === sort}
                      onSelect={() => {
                        reset(() => setSort(option.value));
                        setSortOpen(false);
                      }}
                    >
                      {t(option.label)}
                    </MenuItem>
                  ))}
                </Menu>
              </div>
            }
          />

          {/* From xl the actions sit in the tab row instead; below it there is no room. */}
          {touch && (searchShown || query !== "") ? (
            <div className="flex-none bg-wv-chrome px-4 pb-3">
              <TextField
                label={t("next.downloads.search")}
                placeholder={t("next.downloads.search")}
                mono={false}
                autoFocus
                value={query}
                onChange={(next) => reset(() => setQuery(next))}
                className="w-full"
              />
            </div>
          ) : null}
          {pickedCount === 0 || touch ? null : (
            <BulkBar
              count={pickedCount}
              onClear={clearPicked}
              className="xl:hidden"
            >
              {bulkActions}
            </BulkBar>
          )}
        </>
      }
      afterContent={pagerAtEnd ? undefined : pager}
      statusNoteId={reportId}
      statusNote={report ?? undefined}
      statusRight={
        pageCount > 1
          ? t("next.downloads.showingPage", {
              shown: jobs.length,
              total: page.totalCount,
            })
          : t("next.downloads.shown", {
              shown: jobs.length,
              total: queue.summary.totalItems,
            })
      }
      // The list and the inspector are side by side only where both fit; below
      // that the inspector becomes a panel under the list rather than squeezing
      // the release names it exists to explain.
      contentClassName="flex-col xl:flex-row"
    >
      <div
        className="relative flex min-h-0 flex-1 flex-col"
        onDragEnter={(event) => {
          if (!carriesFiles(event)) return;
          event.preventDefault();
          dragDepth.current += 1;
          setDropping(true);
        }}
        onDragOver={(event) => {
          if (!carriesFiles(event)) return;
          event.preventDefault();
          event.dataTransfer.dropEffect = "copy";
        }}
        onDragLeave={(event) => {
          if (!carriesFiles(event)) return;
          dragDepth.current = Math.max(0, dragDepth.current - 1);
          if (dragDepth.current === 0) setDropping(false);
        }}
        onDrop={(event) => {
          if (!carriesFiles(event)) return;
          event.preventDefault();
          dragDepth.current = 0;
          setDropping(false);
          const files = Array.from(event.dataTransfer.files);
          if (files.length === 0) return;
          setDroppedFiles(files);
          setUploadOpen(true);
        }}
      >
        {/* The rows lay out by the list's own width, which the inspector beside it takes from. */}
        <div
          aria-busy={showingStale}
          onScroll={
            touch
              ? (event) => {
                  const next = event.currentTarget.scrollTop > 24;
                  if (next !== scrolled) setScrolled(next);
                }
              : undefined
          }
          className={cn(
            "@container flex min-h-0 flex-1 flex-col overflow-y-auto",
            touch ? "gap-2 px-3 pb-24" : "bg-wv-list",
            showingStale && "opacity-60",
          )}
        >
          <HoldStrip />
          {touch ? (
            <PhoneChips
              name="queue"
              tabs={queueTabs}
              active={tab}
              onSelect={(next) => reset(() => setTab(next))}
              sort={
                <PhoneSortChip
                  open={phoneMenu === "sort"}
                  onOpen={(open) => setPhoneMenu(open ? "sort" : null)}
                  label={`${t("next.downloads.sortBy")} ${sortLabel}`}
                  menuLabel={t("next.downloads.sortMenu")}
                  options={SORT_OPTIONS.map((option) => ({
                    value: option.value,
                    label: t(option.label),
                  }))}
                  selected={sort}
                  onSelect={(next) => {
                    reset(() => setSort(next));
                    setPhoneMenu(null);
                  }}
                />
              }
            />
          ) : null}
          {page.isLoading ? (
            <EmptyState loading title={t("next.common.loading")} />
          ) : queue.summary.totalItems === 0 && jobs.length === 0 ? (
            <EmptyState
              centered
              testId={testIds.queueEmpty}
              title={t("next.downloads.emptyTitle")}
              action={
                <PrimaryButton icon="add" onClick={() => setUploadOpen(true)}>
                  {t("next.addNzb.title")}
                </PrimaryButton>
              }
            />
          ) : jobs.length === 0 ? (
            <EmptyState title={t("next.downloads.noMatchTitle")} />
          ) : (
            <QueueEtaContext value={etaById}>
              {visibleGroups.map((group) => (
                <QueueGroup
                  key={group}
                  group={group}
                  count={groupCounts[group]}
                  rows={grouped.get(group)!}
                  sort={sort}
                  etaById={sort === "eta" ? etaById : null}
                  selectedId={touch ? pane.openId : selectedId}
                  picked={picked}
                  onToggleGroup={toggleGroup}
                  onSelect={toggleSelected}
                  onOpen={pane.open}
                  onPick={togglePicked}
                  statusLabel={statusLabel}
                  onPause={pauseRow}
                  onCancel={askCancelRow}
                  onMenu={onRowMenu}
                  torrents={torrents}
                  seedingColumn={seedingColumn}
                  offWifi={offWifi}
                  heldOf={heldValue}
                  holdOf={holdValue}
                  diskOf={diskValue}
                  phone={touch}
                />
              ))}
            </QueueEtaContext>
          )}
          {pagerAtEnd &&
          // Cards draw the pager only when the list can have pages.
          !(touch && page.totalCount <= Math.min(...PAGE_SIZES)) ? (
            <div className={cn("mt-auto flex-none", touch && "-mx-3")}>
              {pager}
            </div>
          ) : null}
        </div>
        {dropping ? (
          <div className="pointer-events-none absolute inset-0 flex items-center justify-center border border-dashed border-wv-accent bg-wv-selected">
            <span className="text-[13px] font-medium text-wv-strong">
              {t(
                torrentAdds
                  ? "next.downloads.dropHint"
                  : "next.downloads.dropHintNzb",
              )}
            </span>
          </div>
        ) : null}
      </div>

      {phone && pickedCount === 0 ? (
        <button
          type="button"
          aria-label={t("next.addNzb.title")}
          data-testid={torrentTestIds.addOpen}
          onClick={() => setUploadOpen(true)}
          className="absolute right-4 bottom-4 z-10 flex size-[60px] cursor-pointer items-center justify-center rounded-wv-fab bg-wv-accent text-wv-on-accent shadow-wv-float"
        >
          <Icon name="add" size={28} />
        </button>
      ) : null}

      {touch ? (
        <Dialog
          open={selectionSheet}
          title={t("bulk.selected", { count: pickedCount })}
          onDismiss={() => setSelectionSheet(false)}
        >
          <div
            className="flex flex-col gap-2 px-4 pb-3 [&_button]:w-full [&_button]:justify-start"
            onClick={(event) => {
              // A plain action closes the sheet; a menu stays open to be chosen from.
              const button = (event.target as HTMLElement).closest("button");
              if (button && button.getAttribute("aria-haspopup") === null)
                setSelectionSheet(false);
            }}
          >
            {bulkActions}
          </div>
        </Dialog>
      ) : null}

      {selected === null ? null : (
        <DownloadInspector
          key={selected.id}
          job={selected}
          eta={heldValue(selected) ?? etaById.get(selected.id) ?? EM_DASH}
          rate={ratePhase(selected.phaseProgress)?.rateBps ?? 0}
          torrent={torrents.get(selected.id) ?? null}
          onRemoved={handleRemoved}
          onClose={() => setSelectedId(null)}
        />
      )}

      {contextMenu.menu}

      <ConfirmDialog
        open={confirmCancel}
        title={t("next.downloads.cancelTitle")}
        note={t("bulk.selected", { count: pickedCount })}
        busy={bulkBusy}
        destructive
        body={
          pickedMayHoldTorrents ? (
            <div className="flex flex-col gap-[12px]">
              <span>{t("confirm.cancelSelectedMessage")}</span>
              <CheckRow
                checked={cancelDeletesTorrentFiles}
                onChange={setCancelDeletesTorrentFiles}
                label={t("next.downloads.cancelDeleteTorrentFiles")}
                testId={torrentTestIds.bulkCancelDeleteFiles}
              />
            </div>
          ) : (
            t("confirm.cancelSelectedMessage")
          )
        }
        confirmLabel={t("next.downloads.cancelTitle")}
        dismissLabel={t("next.downloads.keepDownloading")}
        onConfirm={() => void cancelPicked()}
        onDismiss={closeConfirmCancel}
      />

      <ConfirmDialog
        open={reconfirm !== null}
        title={t("next.downloads.selectionChanged")}
        busy={bulkBusy}
        body={t("bulk.selected", { count: reconfirm?.matched ?? 0 })}
        confirmLabel={t("action.apply")}
        onConfirm={() => {
          const run = reconfirm?.run;
          setReconfirm(null);
          run?.();
        }}
        onDismiss={() => setReconfirm(null)}
      />

      {rowDialogs}
    </NextShell>
  );
}

/** Whether every prop is the same, the rows compared one by one. */
function sameGroupProps(
  left: QueueGroupProps,
  right: QueueGroupProps,
): boolean {
  return (Object.keys(right) as (keyof QueueGroupProps)[]).every((key) =>
    key === "rows"
      ? sameElements(left.rows, right.rows)
      : Object.is(left[key], right[key]),
  );
}

interface QueueGroupProps {
  group: DownloadGroup;
  /** The section's jobs across every page. */
  count: number;
  /** In queue order; sorted here. */
  rows: readonly JobData[];
  sort: SortId;
  /** Time left by id, in the order the sort ranks by, while that is the sort. */
  etaById: ReadonlyMap<number, string> | null;
  selectedId: number | null;
  picked: ReadonlySet<number>;
  onToggleGroup: (group: DownloadGroup) => void;
  onSelect: (id: number) => void;
  /** Open a job's own screen, the one the inspector's detail link goes to. */
  onOpen: (id: number) => void;
  onPick: (id: number) => void;
  statusLabel: (status: JobStatus) => string;
  onPause: (id: number, paused: boolean) => void;
  onCancel: (id: number) => void;
  /** Open the menu of a row, or of the selection it is in, at a point. */
  onMenu: (id: number, at: MenuPoint) => void;
  /** The device's Wi-Fi holds the whole queue, so no resume moves its rows. */
  offWifi: boolean;
  heldOf: (job: JobData) => string | null;
  holdOf: (job: JobData) => string | null;
  /** What the download is doing with its disk, in full, while the row shows it. */
  diskOf: (job: JobData) => string | null;
  torrents: ReadonlyMap<number, TorrentSummaryData>;
  seedingColumn: boolean;
  /** Draw cards with no heading, for a phone. */
  phone: boolean;
}

/**
 * One section of the queue. A progress event replaces one job's object and
 * leaves the rest as they were, so a section whose rows are all the same
 * objects in the same order is not drawn again.
 */
const QueueGroup = memo(function QueueGroup({
  group,
  count,
  rows,
  sort,
  etaById,
  selectedId,
  picked,
  onToggleGroup,
  onSelect,
  onOpen,
  onPick,
  statusLabel,
  onPause,
  onCancel,
  onMenu,
  offWifi,
  heldOf,
  holdOf,
  diskOf,
  torrents,
  seedingColumn,
  phone,
}: QueueGroupProps) {
  const t = useTranslate();
  const sorted = sortJobs(rows, sort, etaById);
  const stateLabel = (torrent: TorrentSummaryData | undefined) => {
    const key = torrentStateLabelKey(torrent?.state);
    return key ? t(key) : null;
  };
  if (phone) {
    const selecting = picked.size > 0;
    return (
      <>
        {sorted.map((job) => {
          const disk = diskOf(job);
          return (
            <DownloadCard
              key={job.id}
              job={job}
              picked={picked.has(job.id)}
              open={selectedId === job.id}
              selecting={selecting}
              onPick={onPick}
              onOpen={onOpen}
              onPause={onPause}
              onMenu={onMenu}
              statusLabel={statusLabel}
              held={heldOf(job)}
              hold={
                stateLabel(torrents.get(job.id)) ??
                holdOf(job) ??
                (disk ? t("next.status.diskShort") : null)
              }
              seeding={seedingOf(torrents.get(job.id))}
              statusTitle={
                job.status === "PROPAGATING" &&
                job.downloadRetryAtEpochMs != null
                  ? t("next.status.propagationUntil", {
                      time: new Date(
                        job.downloadRetryAtEpochMs,
                      ).toLocaleString(),
                    })
                  : (disk ?? undefined)
              }
            />
          );
        })}
      </>
    );
  }
  return (
    <section className="flex flex-none flex-col">
      <SectionHeader
        lead={
          <CheckBox
            label={t("next.downloads.selectGroup", {
              group: t(DOWNLOAD_GROUP_LABEL[group]),
            })}
            checked={rows.every((job) => picked.has(job.id))}
            onChange={() => onToggleGroup(group)}
            className="wv-hit [--wv-hit-b:8px] [--wv-hit-t:8px]"
          />
        }
        label={t(DOWNLOAD_GROUP_LABEL[group])}
        count={count}
        note={
          DOWNLOAD_GROUP_NOTE[group] === null
            ? undefined
            : offWifi && group === "paused"
              ? t("next.attention.waitingForWifi")
              : t(DOWNLOAD_GROUP_NOTE[group])
        }
      />
      {sorted.map((job) => {
        const disk = diskOf(job);
        return (
          <DownloadRow
            key={job.id}
            job={job}
            selected={job.id === selectedId}
            onSelect={onSelect}
            onOpen={onOpen}
            picked={picked.has(job.id)}
            onPick={onPick}
            statusLabel={statusLabel}
            onPause={onPause}
            onCancel={onCancel}
            onMenu={onMenu}
            held={heldOf(job)}
            hold={
              stateLabel(torrents.get(job.id)) ??
              holdOf(job) ??
              (disk ? t("next.status.diskShort") : null)
            }
            seeding={seedingOf(torrents.get(job.id))}
            seedingColumn={seedingColumn}
            statusTitle={
              job.status === "PROPAGATING" && job.downloadRetryAtEpochMs != null
                ? t("next.status.propagationUntil", {
                    time: new Date(job.downloadRetryAtEpochMs).toLocaleString(),
                  })
                : (disk ?? undefined)
            }
          />
        );
      })}
    </section>
  );
}, sameGroupProps);

/** A torrent's figures for the seeding column, while it seeds or has stopped. */
function seedingOf(
  torrent: TorrentSummaryData | undefined,
): TorrentSummaryData | null {
  return torrent && showsSeeding(torrent) ? torrent : null;
}

/** Whether a drag is carrying files from the desktop, not text or a link from the page. */
function carriesFiles(event: DragEvent): boolean {
  return Array.from(event.dataTransfer.types).includes("Files");
}
