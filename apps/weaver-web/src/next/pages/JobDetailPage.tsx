// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ComponentType,
  type ReactNode,
} from "react";
import { JobScriptResults } from "@/next/components/JobScriptResults";
import { Link, useLocation, useNavigate, useParams } from "react-router";
import { useClient, useMutation, useQuery, useSubscription } from "urql";
import {
  ACCEPT_HISTORY_DELETE_MUTATION,
  CANCEL_JOB_MUTATION,
  CANCEL_JOB_POST_PROCESSING_MUTATION,
  DUPLICATE_SNAPSHOT_QUERY,
  FORGET_DUPLICATE_IDENTITY_MUTATION,
  JOB_DETAIL_UPDATES_SUBSCRIPTION,
  JOB_EVENTS_BEFORE_QUERY,
  JOB_OUTPUT_FILES_PAGE_QUERY,
  JOB_OUTPUT_FILES_QUERY,
  JOB_QUERY,
  TV_JOB_QUERY,
  TV_JOB_UPDATES_SUBSCRIPTION,
  MOVE_JOB_TO_TOP_MUTATION,
  PAUSE_JOB_MUTATION,
  RECHECK_TORRENT_MUTATION,
  REDOWNLOAD_JOB_MUTATION,
  RENAME_TORRENT_MUTATION,
  RENAME_TORRENT_ROOT_FOLDER_MUTATION,
  REPROCESS_JOB_MUTATION,
  RERUN_POST_PROCESSING_MUTATION,
  RESUME_JOB_MUTATION,
  SET_QUEUE_ITEMS_CATEGORY_MUTATION,
  SET_TORRENT_FORCED_MUTATION,
  SET_TORRENT_LOCATION_MUTATION,
} from "@/graphql/queries";
import { authHeaders } from "@/graphql/client";
import { copyText } from "@/lib/clipboard";
import {
  criticalHealthMilli,
  HEALTH_TONE_CLASS,
  healthTone,
} from "@/lib/health-tone";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import {
  openUrlAsDownload,
  readDownloadErrorMessage,
  saveResponseAsDownload,
} from "@/lib/download";
import { refusalMessage } from "@/lib/refusal";
import {
  normalizeGraphqlTimestamp,
  normalizeJobData,
  type GraphqlJobData,
  type JobData,
} from "@/lib/job-types";
import { jobFailureText, sentFile, shareLocation } from "@/lib/smb-shares";
import { statusToken } from "@/lib/status-tokens";
import { cn } from "@/lib/utils";
import { torrentStateLabelKey } from "@/lib/torrents";
import {
  Bar,
  DetailBlock,
  EmptyState,
  Eyebrow,
  Field,
  MetricCell,
  MetricStrip,
  PanelGrid,
  Square,
  StateChip,
} from "../components/chrome";
import { ConfirmDialog } from "../components/ConfirmDialog";
import { RecordEditor } from "../components/RecordEditor";
import { ArchivePasswordDialog } from "../components/ArchivePassword";
import {
  DangerButton,
  PrimaryButton,
  SecondaryButton,
} from "../components/controls";
import { Icon, type IconName } from "../components/icons";
import { Menu } from "../components/Menu";
import { TagEditor } from "../components/Tags";
import { PhaseBars, useJobProgress } from "../components/PhaseBars";
import { GridRow } from "../components/rows";
import { Waterfall } from "../components/Waterfall";
import {
  EM_DASH,
  formatClockSeconds,
  formatCount,
  formatDate,
  formatDuration,
  formatRate,
  formatSize,
  formatSpan,
} from "../data/format";
import { useNow } from "../data/clock";
import { statusColor, WV } from "../data/palette";
import { ratePhase } from "../data/phase-bars";
import type {
  DuplicateLifecycle,
  SemanticCandidateState,
  SemanticPromotionState,
  SemanticTerminalCause,
} from "../features/duplicates/duplicate-presentation";
import { eventTone, useStatusLabel, type EventKind } from "../data/status";
import {
  buildTimelineView,
  downloadingMs,
  type JobTimelineData,
} from "../data/timeline";
import { useNextData } from "../data/next-data";
import { useScriptsOffered } from "../data/use-scripts-offered";
import { useSharedStructure } from "../data/share";
import { usePageVisible } from "../data/timers";
import { countLabel } from "../i18n/labels";
import { NextShell, type NextShellProps } from "../shell/NextShell";
import { useReport } from "../shell/use-report";
import {
  PhoneBackButton,
  PhoneIconButton,
  PhoneTopBar,
  usePhoneBack,
} from "../shell/PhoneShell";
import { usePhone } from "../components/use-phone";
import { useTouchLayout } from "../components/use-touch-layout";
import {
  describeFailedArchive,
  describeArchiveHistory,
  rowOperationKind,
} from "../data/history-archive";
import { useArchiveHistory } from "../data/use-archive-history";
import {
  extendKept,
  LIST_PAGE_SIZE,
  prependOlder,
  showsMore,
} from "../data/list-pages";
import { jobIds, testIds, torrentIds, tvIds } from "@/next/testids";
import { SupportReportActions } from "../features/SupportReportActions";
import {
  FilesMissingDialog,
  isFilesMissing,
  stillFilesMissing,
} from "../features/torrents/FilesMissingDialog";
import {
  copySupportReport,
  downloadSupportReportJson,
  useJobSupportReport,
} from "../data/support-report";
import { useTorrentRouteName } from "../features/torrents/route-name";
import { TorrentDetail, useTorrent } from "../features/torrents/TorrentDetail";
import { onTv } from "../components/tv-frame";
import { TvAction, TvEmpty } from "../components/tv-page";
import { TvJobDetail, TvJobFrame } from "./TvJobDetail";
import { tvView } from "./tv-job-view";
import { TorrentRemoveDialog } from "../features/torrents/TorrentRemoveDialog";
import { DownloadSummaryPanel } from "../components/DownloadSummary";
import { JobRouteFlow } from "../features/networking/JobRouteFlow";
import { JobOutputFiles, type OutputFile } from "./JobOutputFiles";
import { ProxyEditorFor } from "./settings/panels/ProxiesPanel";
import type { DownloadSummaryData } from "../data/download-summary";

/**
 * One job, end to end.
 *
 * The screen is a single scroller of blocks — what happened, how long each
 * stage took, what came out, what the engine said, and how the download
 * itself went — because a job is a story with an order, and tabs would
 * let you miss the part that explains the part you are looking at.
 *
 * It reads `jobDetailSnapshot`, which answers for a queued job and a finished
 * one alike, so the same screen serves a download in flight and an entry in
 * history without branching into two pages.
 */

// A log needs its clock and its message; the machine-readable kind is what a
// narrow screen can do without, so its tone moves onto the message instead.
const EVENT_COLUMNS = {
  base: "56px minmax(0, 1fr)",
  sm: "64px minmax(120px, 210px) minmax(0, 1fr)",
};

const EVENT_TONE_CLASS = {
  bad: "text-wv-error",
  good: "text-wv-ok",
  note: "text-wv-info",
  plain: "text-wv-muted",
} as const;

/**
 * Provider bars by rank, not by identity: the same hues the category rotation
 * uses, in contribution order. A provider keeps its colour for as long as it
 * keeps its place, which is what the eye actually tracks down a short list.
 */
const PROVIDER_COLORS = [
  WV.accent,
  WV.info,
  WV.violet,
  WV.green,
  WV.gold,
] as const;

interface JobEvent {
  kind: EventKind;
  fileId: string | null;
  message: string;
  timestamp: number;
  /** Where the log pages back from: `jobEvents(before:)`. */
  cursor?: string | null;
}

/** One provider's share of a job, as the engine attributed it. */
interface ServerContribution {
  serverId: number;
  /** Null once the server has been removed from the configuration. */
  serverHost: string | null;
  articles: number;
  wireBytes: number;
}

interface JobSnapshot {
  queueItem?: GraphqlJobData | null;
  historyItem?: GraphqlJobData | null;
  jobTimeline?: JobTimelineData | null;
  /** The newest events, oldest first: one page. */
  jobEvents?: JobEvent[];
  /** Every event the job has, however many `jobEvents` holds. */
  jobEventCount?: number;
  serverAttribution?: ServerContribution[];
  /** Null while queued, and for an entry from before it was kept. */
  downloadSummary?: DownloadSummaryData | null;
}

/** One page of a job's output files, with the totals of all of them. */
interface OutputFilesPage {
  outputDir: string | null;
  files: OutputFile[];
  totalBytes: number;
  totalCount: number;
  /** The entry was archived; the list is the record kept of its files. */
  archived: boolean;
  /** The files are the ones the job sent to an SMB share, listed under `outputDir` there. */
  onShare: boolean;
  nextCursor: string | null;
}

/** The files loaded past the first page, and the page they continue. */
interface MoreFiles {
  first: OutputFilesPage;
  files: OutputFile[];
  nextCursor: string | null;
}

/** The log once older events were asked for: every event kept, oldest first. */
interface PagedEvents {
  kept: JobEvent[];
  /** An older page came back empty. */
  exhausted: boolean;
}

interface DuplicateSnapshot {
  lifecycle: DuplicateLifecycle | null;
  normalizedName: string | null;
  semantic: {
    groupId: number | null;
    normalizedKey: string | null;
    score: number | null;
    state: SemanticCandidateState | null;
    terminalCause: SemanticTerminalCause | null;
    promotionState: SemanticPromotionState | null;
  } | null;
}

/** What the progress clock holds before the snapshot arrives. */
const NO_JOB: Pick<JobData, "id" | "status" | "phaseProgress"> = {
  id: -1,
  status: "QUEUED",
  phaseProgress: [],
};

/** `SOME_EVENT_KIND` is the engine's word; the log shows it as it is. */
function sentenceCase(value: string): string {
  const text = value.replace(/_/g, " ").toLowerCase();
  return text.charAt(0).toUpperCase() + text.slice(1);
}

/** A header action that, below sm, is an entry in the More menu instead of a button. */
const MORE_BELOW_SM = "hidden sm:flex";

interface MoreAction {
  label: string;
  /** The icon of the same action's button, where that has one. */
  icon?: IconName;
  disabled: boolean;
  onSelect: () => void;
  testId?: string;
}

const MORE_MENU_WIDTH = 240;

/**
 * Below sm the header keeps only the job's main actions as buttons; the rest,
 * support report included, are entries here. From sm up this draws nothing and
 * every action is its own button again.
 */
function HeaderMoreMenu({
  jobId,
  onReport,
  leading,
  trailing,
  inBar = false,
}: {
  jobId: number;
  onReport: (message: string) => void;
  /** Drawn as the phone top bar's icon button rather than a labelled one. */
  inBar?: boolean;
  /** Entries ahead of the support report's two. */
  leading: MoreAction[];
  /** Entries after them. */
  trailing: MoreAction[];
}) {
  const t = useTranslate();
  const [open, setOpen] = useState(false);
  // The menu opens towards whichever side of the trigger has room for it.
  const [alignLeft, setAlignLeft] = useState(false);
  const { busy, fetchReport } = useJobSupportReport(jobId);
  const close = useCallback(() => setOpen(false), []);
  const label = t("next.common.moreActions");

  const actions: MoreAction[] = [
    ...leading,
    {
      label: t("next.support.copyReport"),
      disabled: busy,
      onSelect: () => {
        void (async () => {
          try {
            const report = await fetchReport();
            onReport(
              (await copySupportReport(report))
                ? t("next.support.copied")
                : t("next.support.copyBlocked"),
            );
          } catch {
            onReport(t("next.support.failed"));
          }
        })();
      },
    },
    {
      label: t("next.support.downloadJson"),
      disabled: busy,
      onSelect: () => {
        void (async () => {
          try {
            await downloadSupportReportJson(await fetchReport(), jobId);
            onReport(t("next.support.saved"));
          } catch {
            onReport(t("next.support.failed"));
          }
        })();
      },
    },
    ...trailing,
  ];

  return (
    <div className={inBar ? "relative" : "relative sm:hidden"}>
      {inBar ? (
        <PhoneIconButton
          icon="moreActions"
          label={label}
          data-wv-menu-trigger=""
          aria-haspopup="menu"
          aria-expanded={open}
          onClick={() => {
            setAlignLeft(false);
            setOpen((previous) => !previous);
          }}
        />
      ) : (
        <button
          type="button"
          data-wv-menu-trigger=""
          aria-haspopup="menu"
          aria-expanded={open}
          title={label}
          onClick={(event) => {
            const rect = event.currentTarget.getBoundingClientRect();
            setAlignLeft(rect.left + MORE_MENU_WIDTH <= window.innerWidth - 16);
            setOpen((previous) => !previous);
          }}
          className="flex h-8 cursor-pointer items-center justify-center gap-[6px] border border-wv-control bg-wv-button px-3 text-[12.5px] font-medium whitespace-nowrap text-wv-fg hover:border-wv-control-hover hover:bg-wv-button-hover"
        >
          {label}
          <Icon name="dropdown" size={12} className="flex-none" />
        </button>
      )}
      <Menu
        open={open}
        onDismiss={close}
        label={label}
        className={cn(
          inBar ? "top-[52px]" : "top-[36px]",
          alignLeft ? "left-0" : "right-0",
        )}
        style={{ width: MORE_MENU_WIDTH }}
      >
        {actions.map((action) => (
          <button
            key={action.label}
            type="button"
            role="menuitem"
            data-testid={action.testId}
            disabled={action.disabled}
            onClick={() => {
              setOpen(false);
              action.onSelect();
            }}
            className={cn(
              "flex items-center gap-[10px] px-3 py-[9px] text-left text-[12.5px] wv-touch:min-h-12 wv-touch:px-4 wv-touch:text-[14px]",
              action.disabled
                ? "cursor-default text-wv-disabled"
                : "cursor-pointer text-wv-secondary hover:bg-wv-menu-hover",
            )}
          >
            <span className="flex w-[15px] flex-none justify-center">
              {action.icon === undefined ? null : (
                <Icon name={action.icon} size={15} />
              )}
            </span>
            {action.label}
          </button>
        ))}
      </Menu>
    </div>
  );
}

/** The control under a list that loads its next page. */
function ShowMore({
  label,
  testId,
  disabled,
  onClick,
}: {
  label: string;
  testId: string;
  disabled: boolean;
  onClick: () => void;
}) {
  return (
    <div className="flex justify-center border-t border-wv-hairline pt-[9px]">
      <SecondaryButton
        size="compact"
        testId={testId}
        disabled={disabled}
        onClick={onClick}
      >
        {label}
      </SecondaryButton>
    </div>
  );
}

/**
 * The job's own NZB, fetched rather than linked: the endpoint wants the
 * session's auth header, which a plain anchor cannot carry. Answers with the
 * line the status bar reports.
 */
async function saveJobNzb(
  t: Translate,
  jobId: number,
  title: string,
): Promise<string> {
  try {
    const response = await fetch(
      new URL(`api/jobs/${jobId}/nzb`, document.baseURI).href,
      {
        headers: authHeaders(),
        credentials: "same-origin",
      },
    );
    if (!response.ok) {
      throw new Error(
        await readDownloadErrorMessage(response, t("next.job.nzbFailed")),
      );
    }
    await saveResponseAsDownload(response, `${title}.nzb`);
    return t("next.job.nzbSaved", { name: title });
  } catch (error) {
    return error instanceof Error ? error.message : t("next.job.nzbFailed");
  }
}

export function JobDetailPage() {
  const { id } = useParams();
  // Reset retained results and destructive confirmations on job navigation.
  return <JobDetail key={id} jobId={Number(id)} />;
}

/**
 * One job's screen, for the job `jobId` names. `Frame` draws what is around
 * it, the app's shell by default; it is handed the bars, the notes and the
 * content, as `NextShell` takes them.
 */
export function JobDetail({
  jobId,
  Frame = NextShell,
  beside = false,
  onBack,
  onGone,
}: {
  jobId: number;
  Frame?: ComponentType<NextShellProps>;
  /** Drawn beside its list on a tablet, so its header has no Back. */
  beside?: boolean;
  /** What Back does in place of leaving the screen. */
  onBack?: () => void;
  /** Called once the job is deleted or removed, in place of leaving for its list. */
  onGone?: () => void;
}) {
  const t = useTranslate();
  // The phone's own bars: the top bar's menu and the foot strip.
  const phone = usePhone();
  // The content drawn for a finger: cards, the title on its own lines.
  const touch = useTouchLayout();
  // A tablet's header holds the title and the two main actions.
  const tablet = touch && !phone;
  // The TV app's own page: fewer figures, and actions for a remote.
  const tv = onTv();
  const goBack = usePhoneBack();
  const navigate = useNavigate();
  const location = useLocation();
  const active = useRef(false);
  useEffect(() => {
    active.current = true;
    return () => {
      active.current = false;
    };
  }, []);
  const statusLabel = useStatusLabel();
  const { connection } = useNextData("connection");
  const variables = useMemo(() => ({ id: jobId }), [jobId]);

  const [{ data, fetching }, refetch] = useQuery<{
    jobDetailSnapshot: JobSnapshot | null;
  }>({
    query: tv ? TV_JOB_QUERY : JOB_QUERY,
    variables,
    pause: !Number.isFinite(jobId),
  });
  // A background tab holds the last snapshot; on return the subscription
  // starts again and its first push is the job as it is now.
  const visible = usePageVisible();
  const [{ data: live }] = useSubscription<{ jobDetailUpdates: JobSnapshot }>({
    query: tv ? TV_JOB_UPDATES_SUBSCRIPTION : JOB_DETAIL_UPDATES_SUBSCRIPTION,
    variables,
    pause: connection.isDisconnected || !Number.isFinite(jobId) || !visible,
  });
  const client = useClient();
  const filesVariables = useMemo(
    () => ({ jobId, first: LIST_PAGE_SIZE }),
    [jobId],
  );
  const [{ data: filesData }, refetchFiles] = useQuery<{
    jobOutputFiles: OutputFilesPage | null;
  }>({
    query: JOB_OUTPUT_FILES_QUERY,
    variables: filesVariables,
    pause: !Number.isFinite(jobId),
  });
  // Pages past the first load only when asked for; a fresh first page
  // drops them.
  const [moreFiles, setMoreFiles] = useState<MoreFiles | null>(null);
  const [pagedEvents, setPagedEvents] = useState<PagedEvents | null>(null);
  const [loadingMore, setLoadingMore] = useState<"files" | "events" | null>(
    null,
  );

  const [, redownloadJob] = useMutation(REDOWNLOAD_JOB_MUTATION);
  const [retryAction, setRetryAction] = useState<
    "redownload" | "reprocess" | "retryNoLimit" | null
  >(null);
  const [, rerunPostProcessing] = useMutation(RERUN_POST_PROCESSING_MUTATION);
  const [, reprocessJob] = useMutation(REPROCESS_JOB_MUTATION);
  const [, acceptHistoryDelete] = useMutation(ACCEPT_HISTORY_DELETE_MUTATION);
  const requestArchiveHistory = useArchiveHistory();
  const [, forgetDuplicateIdentity] = useMutation(
    FORGET_DUPLICATE_IDENTITY_MUTATION,
  );
  const [, moveToTop] = useMutation(MOVE_JOB_TO_TOP_MUTATION);
  const [, pauseJob] = useMutation(PAUSE_JOB_MUTATION);
  const [, resumeJob] = useMutation(RESUME_JOB_MUTATION);
  const [, cancelJob] = useMutation(CANCEL_JOB_MUTATION);
  const [, cancelPostProcessing] = useMutation(
    CANCEL_JOB_POST_PROCESSING_MUTATION,
  );
  const [, setTorrentForced] = useMutation(SET_TORRENT_FORCED_MUTATION);
  const [, recheckTorrent] = useMutation(RECHECK_TORRENT_MUTATION);
  const [, setTorrentLocation] = useMutation(SET_TORRENT_LOCATION_MUTATION);
  const [, renameTorrent] = useMutation(RENAME_TORRENT_MUTATION);
  const [, renameTorrentRootFolder] = useMutation(
    RENAME_TORRENT_ROOT_FOLDER_MUTATION,
  );
  const [, setJobsCategory] = useMutation<{
    setQueueItemsCategory: {
      refused: { id: number; code: string; message: string }[];
    };
  }>(SET_QUEUE_ITEMS_CATEGORY_MUTATION);
  // A torrent's category is its job's: the empty string takes it out of its
  // own, and a refusal of the one job is the failure, by its code.
  const setTorrentCategory = async (id: number, category: string) => {
    const result = await setJobsCategory({ target: { ids: [id] }, category });
    const refused = result.data?.setQueueItemsCategory.refused[0];
    if (result.error || !refused) return result;
    return {
      error: {
        message: refusalMessage(t, {
          message: refused.message,
          graphQLErrors: [
            { message: refused.message, extensions: { code: refused.code } },
          ],
        }),
      },
    };
  };
  const [removingTorrent, setRemovingTorrent] = useState(false);
  // The draft of the torrent's location or category while its editor is open.
  const [torrentEdit, setTorrentEdit] = useState<{
    kind: "move" | "category";
    value: string;
  } | null>(null);
  // The draft of the name the torrent is shown by and of its own folder's
  // name while the rename editor is open.
  const [renaming, setRenaming] = useState<{
    name: string;
    folder: string;
  } | null>(null);
  const { categories } = useNextData("categories");
  const scripts = useScriptsOffered();

  const [confirm, setConfirm] = useState<
    | "delete"
    | "deleteAll"
    | "archive"
    | "cancel"
    | "forget"
    | "recheck"
    | "filesMissing"
    | null
  >(null);
  const [report, setReport, reportId] = useReport();
  const [busy, setBusy] = useState(false);

  // Every push carries the whole job again; the parts that did not move keep
  // their identity, so the blocks drawn from them are left alone.
  const snapshot = useSharedStructure(
    live?.jobDetailUpdates ?? data?.jobDetailSnapshot ?? null,
  );
  const inQueue = Boolean(snapshot?.queueItem);
  const raw = snapshot?.queueItem ?? snapshot?.historyItem ?? null;
  const job = useMemo(() => (raw ? normalizeJobData(raw) : null), [raw]);
  const progress = useJobProgress(job ?? NO_JOB);
  const isTorrent = job?.protocol === "TORRENT";
  // Posts, articles, providers, PAR2 recovery and NZB duplicate identity
  // belong to a usenet job only; every other kind of job leaves them out.
  const usenet = job !== null && (job.protocol ?? "NZB") === "NZB";
  const { torrent } = useTorrent(jobId, isTorrent);
  const routeName = useTorrentRouteName(
    tv ? (torrent?.routeKey ?? null) : null,
  );
  // Asked for once the job is known to be usenet: nothing else has one.
  const [{ data: duplicateData }, refetchDuplicate] = useQuery<{
    duplicateSnapshot: DuplicateSnapshot | null;
  }>({
    query: DUPLICATE_SNAPSHOT_QUERY,
    variables,
    pause: !Number.isFinite(jobId) || !usenet || tv,
  });
  const stateKey = torrentStateLabelKey(torrent?.state);
  // The output folder fills in as the job moves through post-processing and
  // settles when it finishes, so the listing is re-read on each status change
  // rather than kept from the page's first render.
  const jobStatus = job?.status;
  const listedStatus = useRef(jobStatus);
  useEffect(() => {
    const previous = listedStatus.current;
    listedStatus.current = jobStatus;
    // The first status is the one the initial listing was read under.
    if (
      previous !== undefined &&
      jobStatus !== undefined &&
      previous !== jobStatus
    ) {
      refetchFiles({ requestPolicy: "network-only" });
    }
  }, [jobStatus, refetchFiles]);
  // An entry is archived in the background; the listing is read again once,
  // when the pushed entry first says it was archived. Undefined until the job
  // is known, so the first snapshot is not taken for a change.
  const archivedAt = job ? (job.archivedAt ?? null) : undefined;
  const listedArchivedAt = useRef(archivedAt);
  useEffect(() => {
    const previous = listedArchivedAt.current;
    listedArchivedAt.current = archivedAt;
    if (previous === null && archivedAt != null) {
      refetchFiles({ requestPolicy: "network-only" });
    }
  }, [archivedAt, refetchFiles]);
  // A history operation the entry waits on, or the archive that last failed for it.
  const operation =
    !inQueue && job ? rowOperationKind(job.deleteOperation) : null;
  // The snapshot carries the newest page of the log. Once older pages were
  // read, every event seen is kept, so the newest page moving on leaves no
  // gap between what was read and what arrives. A snapshot that moved past
  // the kept events altogether (a burst, or a tab in the background) would
  // leave a hole, so the log drops back to the snapshot and pages from there.
  const liveEvents = snapshot?.jobEvents;
  useEffect(() => {
    if (!liveEvents) return;
    setPagedEvents((paged) => {
      if (!paged) return paged;
      const kept = extendKept(paged.kept, liveEvents);
      if (kept === null) return null;
      return kept === paged.kept ? paged : { ...paged, kept };
    });
  }, [liveEvents]);
  const keptEvents = useMemo(
    () =>
      (pagedEvents ? extendKept(pagedEvents.kept, liveEvents ?? []) : null) ??
      liveEvents ??
      [],
    [liveEvents, pagedEvents],
  );
  // The engine appends; the log reads newest first, like every other log here.
  const events = useMemo(() => [...keptEvents].reverse(), [keptEvents]);
  const eventTotal = Math.max(snapshot?.jobEventCount ?? 0, events.length);
  // Shares are of the payload that *was* attributed, not of the job's bytes:
  // an article whose serving provider could not be named is left out of the
  // ledger rather than charged to the wrong one, so these add to 100% of a
  // total that can be smaller than the download. Ordered and measured by
  // payload, which is the question the panel answers.
  const providers = useMemo(() => {
    const credited = (snapshot?.serverAttribution ?? []).filter(
      (entry) => entry.articles > 0,
    );
    const attributed = credited.reduce(
      (sum, entry) => sum + entry.wireBytes,
      0,
    );
    return credited
      .slice()
      .sort(
        (left, right) =>
          right.wireBytes - left.wireBytes || left.serverId - right.serverId,
      )
      .map((entry) => ({
        ...entry,
        share: attributed > 0 ? (entry.wireBytes / attributed) * 100 : 0,
      }));
  }, [snapshot?.serverAttribution]);
  // A running job's window keeps growing, so the axis has to move with it; a
  // finished one is fixed and needs no clock at all.
  const now = useNow(1000, inQueue);
  const timeline = useMemo(
    () =>
      buildTimelineView(
        t,
        snapshot?.jobTimeline,
        now,
        job?.status === "PROPAGATING",
      ),
    [job?.status, now, snapshot?.jobTimeline, t],
  );

  // The server leaves weaver's own marker files out of the listing and its
  // totals. Pages read past the first belong to the first they continue.
  const firstFiles = filesData?.jobOutputFiles ?? null;
  const more = moreFiles && moreFiles.first === firstFiles ? moreFiles : null;
  const filesShare = firstFiles?.onShare ? (job?.outputShare ?? null) : null;
  const files = useMemo(() => {
    const listed = [...(firstFiles?.files ?? []), ...(more?.files ?? [])];
    const folder = firstFiles?.outputDir;
    return filesShare && folder
      ? listed.map((file) => sentFile(filesShare, folder, file))
      : listed;
  }, [firstFiles, more, filesShare]);
  const nextFilesCursor = more
    ? more.nextCursor
    : (firstFiles?.nextCursor ?? null);
  const fileTotal = Math.max(firstFiles?.totalCount ?? 0, files.length);
  const entryArchived = firstFiles?.archived ?? false;
  // An archive removes nothing from a share.
  const filesRemoved = entryArchived && !firstFiles?.onShare;
  const outputDir = job?.outputShare
    ? shareLocation(job.outputShare)
    : firstFiles?.outputDir || job?.outputDir || null;
  const duplicate = duplicateData?.duplicateSnapshot ?? null;

  // A tablet's Back: none beside the list, the pane's own where it covers
  // the list, the screen's otherwise.
  const backControl = beside ? null : onBack === undefined ? (
    <PhoneBackButton />
  ) : (
    <PhoneIconButton
      icon="back"
      label={t("next.firstRun.back")}
      onClick={onBack}
      testId={testIds.shellBack}
    />
  );
  // While the job loads, the title and its state line are quiet bars of
  // their own heights, so nothing moves when the job arrives.
  const placeholderLines = (
    <>
      <span className="my-[4px] h-[20px] w-[min(60%,320px)] rounded-[6px] bg-wv-card-line" />
      <span className="my-[5px] h-[10px] w-[min(35%,180px)] rounded-[5px] bg-wv-card-line" />
    </>
  );
  const plainBar = (loading: boolean) =>
    phone ? (
      loading ? (
        <PhoneTopBar back>
          <div className="min-w-0 flex-1" />
        </PhoneTopBar>
      ) : undefined
    ) : tablet ? (
      <header
        className={cn(
          "flex min-h-[76px] flex-none items-center gap-2 bg-wv-chrome pt-[env(safe-area-inset-top)] pr-2",
          beside ? "pl-6" : "pl-1",
        )}
      >
        {backControl}
        {loading ? (
          <div
            aria-hidden="true"
            className="flex min-w-0 flex-1 flex-col gap-[3px] py-2"
          >
            {placeholderLines}
          </div>
        ) : null}
      </header>
    ) : undefined;

  if (tv && !job) {
    const missing = !Number.isFinite(jobId) || !fetching;
    return (
      <TvJobFrame
        place={location.pathname === "/history" ? "/history" : "/"}
        kind={`#${jobId}`}
        title={t("next.job.title")}
      >
        <TvEmpty>
          {t(missing ? "next.job.missingTitle" : "next.common.loading")}
          {missing ? (
            <TvAction testId={tvIds.back} onClick={goBack}>
              {t("next.firstRun.back")}
            </TvAction>
          ) : null}
        </TvEmpty>
      </TvJobFrame>
    );
  }

  if (!Number.isFinite(jobId) || (!job && !fetching)) {
    if (touch) {
      // Beside its list the list is the way back; over it, Back returns to
      // the list it covers, named; on its own screen the bar's Back does.
      const list =
        beside || onBack === undefined
          ? null
          : location.pathname === "/history"
            ? t("next.nav.history")
            : t("next.nav.downloads");
      return (
        <Frame
          title={t("next.job.title")}
          note={`#${jobId}`}
          phoneBar={beside ? <span /> : plainBar(false)}
        >
          <div className="flex min-h-0 flex-1 flex-col overflow-y-auto bg-wv-app">
            <EmptyState
              centered
              title={t("next.job.missingTitle")}
              action={
                list === null ? undefined : (
                  <SecondaryButton icon="back" onClick={onBack}>
                    {list}
                  </SecondaryButton>
                )
              }
            />
          </div>
        </Frame>
      );
    }
    return (
      <Frame title={t("next.job.title")} note={`#${jobId}`}>
        <div className="flex min-h-0 flex-1 flex-col overflow-y-auto bg-wv-list">
          <EmptyState title={t("next.job.missingTitle")} />
          <div className="px-4 sm:px-6">
            <SecondaryButton icon="back" onClick={() => navigate("/history")}>
              {t("next.job.backToHistory")}
            </SecondaryButton>
          </div>
        </div>
      </Frame>
    );
  }

  if (!job) {
    if (touch) {
      // Quiet: the bars hold their place and the progress card its spot,
      // with no words that the job would replace.
      return (
        <Frame
          title={t("next.job.title")}
          note={`#${jobId}`}
          phoneBar={plainBar(true)}
        >
          <div
            role="status"
            aria-busy="true"
            className="flex min-h-0 flex-1 flex-col overflow-y-auto bg-wv-app pt-1 pb-4"
          >
            <span className="sr-only">{t("next.common.loading")}</span>
            {tablet ? null : (
              <div
                aria-hidden="true"
                className="flex flex-none flex-col gap-[6px] px-7 pt-[6px] pb-4"
              >
                {placeholderLines}
              </div>
            )}
            <div className="mx-3 mb-2 h-[132px] flex-none rounded-wv-card bg-wv-card" />
          </div>
        </Frame>
      );
    }
    return (
      <Frame title={t("next.job.title")} note={`#${jobId}`}>
        <div className="flex min-h-0 flex-1 flex-col overflow-y-auto bg-wv-list">
          <EmptyState loading title={t("next.common.loading")} />
        </div>
      </Frame>
    );
  }

  const token = statusToken(job.status);
  // A job that delivered in part reads as failed in its status; its outcome
  // says it moved the files it had whole.
  const partial = job.outcome === "PARTIAL";
  const failed = token === "failed" && !partial;
  const done = token === "completed";
  // Weaver holds a finished job in its queue for a while before history takes
  // it, so whether the job is over comes from its status, not from where the
  // snapshot found it: pausing or cancelling a finished job means nothing.
  const terminal = done || failed || partial;
  // A job that just ended is still answered from the queue, which keeps no
  // finish time; its timeline does.
  const completedAt =
    job.completedAt ??
    (terminal
      ? normalizeGraphqlTimestamp(snapshot?.jobTimeline?.endedAt)
      : null);
  const color = statusColor(progress.status);
  const percent = job.progress * 100;
  const savedBytes = Math.max(
    0,
    job.optionalRecoveryBytes - job.optionalRecoveryDownloadedBytes,
  );
  // The payload is what the download is out to bring, so a clean post fills
  // it whatever recovery stayed held back, while queued and once ended.
  const payload =
    job.wantedBytes && job.wantedBytes > 0
      ? {
          done:
            job.wantedBytes -
            Math.min(job.remainingBytes ?? 0, job.wantedBytes),
          total: job.wantedBytes,
        }
      : {
          done: job.downloadedBytes,
          total: Math.max(0, job.totalBytes - savedBytes),
        };
  const phase = ratePhase(job.phaseProgress);
  const stageIds = new Set(timeline?.stages.map((stage) => stage.id) ?? []);
  const verified = stageIds.has("VERIFYING");
  const repaired = stageIds.has("REPAIRING");
  const elapsedMs =
    job.createdAt && completedAt && completedAt >= job.createdAt
      ? completedAt - job.createdAt
      : null;
  const downloadMs = downloadingMs(snapshot?.jobTimeline);

  const outcome = partial
    ? t("next.job.outcomePartial")
    : failed
      ? t("next.job.outcomeFailed")
      : done
        ? isTorrent
          ? t("next.job.outcomeTorrent")
          : repaired
            ? t("next.job.outcomeRepaired")
            : t("next.job.outcomeVerified")
        : t("next.job.outcomeRunning", {
            status: statusLabel(progress.status),
            percent: Math.round(percent),
          });

  const statusSentence = partial
    ? t("next.job.deliveredInPart", {
        time: formatClockSeconds(completedAt),
        reason: jobFailureText(t, job) || t("next.job.partialReason"),
      })
    : failed
      ? t("next.job.stopped", {
          time: formatClockSeconds(completedAt),
          reason: jobFailureText(t, job) || t("next.job.stoppedReason"),
        })
      : done && isTorrent
        ? // A torrent finishes when its last piece checks out and then seeds
          // for days: its own completion date, with no pipeline after it.
          t("next.job.finished", {
            time: formatDate(
              normalizeGraphqlTimestamp(torrent?.completedAt) ?? completedAt,
            ),
          })
        : done
          ? [
              t("next.job.finished", {
                time: formatClockSeconds(completedAt),
              }),
              elapsedMs === null
                ? null
                : t("next.job.endToEnd", { span: formatSpan(elapsedMs) }),
              repaired
                ? t("next.job.repairedBeforeMoving")
                : verified
                  ? t("next.job.verifiedWithoutRepair")
                  : null,
            ]
              .filter(Boolean)
              .join(" · ")
          : [
              t("next.job.started", {
                time: formatClockSeconds(job.createdAt),
              }),
              phase?.rateBps ? formatRate(phase.rateBps) : null,
              phase?.estimatedRemainingMs
                ? t("next.job.remaining", {
                    duration: formatDuration(phase.estimatedRemainingMs / 1000),
                  })
                : null,
            ]
              .filter(Boolean)
              .join(" · ");

  const run = async (
    label: string,
    action: () => Promise<{ error?: unknown }>,
  ) => {
    setBusy(true);
    const result = await action();
    setBusy(false);
    setReport(
      result.error
        ? String((result.error as { message?: string }).message ?? result.error)
        : label,
    );
    void refetch({ requestPolicy: "network-only" });
  };

  // Only the names it saves under, so a push that moves the job's figures
  // leaves the header's buttons alone.
  const { originalTitle, name, displayTitle } = job;
  const downloadNzb = async () => {
    const title = originalTitle.trim() || name || displayTitle;
    setBusy(true);
    const saved = await saveJobNzb(t, job.id, title);
    setBusy(false);
    setReport(saved);
  };

  /**
   * An output file, fetched by navigation so the browser streams it straight
   * to disk: these run to gigabytes, which is no size to hold in a blob.
   */
  const downloadOutputFile = (file: OutputFile) => {
    const url = new URL(`api/jobs/${jobId}/output-file`, document.baseURI);
    url.searchParams.set("path", file.path);
    openUrlAsDownload(url.href);
    setReport(t("next.job.fileSaving", { name: file.name }));
  };

  // The entry stays; it is queued to be archived. The page reads the entry
  // again so the pending archive shows; the push says when it is archived.
  const archiveEntry = async () => {
    setBusy(true);
    const { results, refused } = await requestArchiveHistory([jobId]);
    setBusy(false);
    setReport(refused ?? describeArchiveHistory(t, results));
    void refetch({ requestPolicy: "network-only" });
  };

  const copyLog = () => {
    const text = events
      .map(
        (event) =>
          `${formatClockSeconds(event.timestamp)}  ${event.kind.padEnd(32)}  ${event.message}`,
      )
      .join("\n");
    void copyText(text).then((taken) =>
      setReport(
        taken
          ? countLabel(t, "next.job.copiedEvents", events.length)
          : t("next.system.copyFailed"),
      ),
    );
  };

  // The next page of files, after the last one loaded.
  const loadMoreFiles = async () => {
    if (!firstFiles || !nextFilesCursor) return;
    setLoadingMore("files");
    const result = await client
      .query<{
        jobOutputFiles: Pick<OutputFilesPage, "files" | "nextCursor"> | null;
      }>(
        JOB_OUTPUT_FILES_PAGE_QUERY,
        { jobId, first: LIST_PAGE_SIZE, after: nextFilesCursor },
        { requestPolicy: "network-only" },
      )
      .toPromise();
    if (!active.current) return;
    setLoadingMore(null);
    const page = result.data?.jobOutputFiles;
    if (result.error) setReport(result.error.message);
    if (!page) return;
    setMoreFiles((previous) => {
      const held =
        previous && previous.first === firstFiles ? previous.files : [];
      return {
        first: firstFiles,
        files: [...held, ...page.files],
        nextCursor: page.nextCursor,
      };
    });
  };

  // The page of events before the oldest one loaded.
  const loadOlderEvents = async () => {
    const shown = keptEvents;
    const oldest = shown[0]?.cursor;
    if (!oldest) return;
    setLoadingMore("events");
    const result = await client
      .query<{ jobEvents: JobEvent[] }>(
        JOB_EVENTS_BEFORE_QUERY,
        { jobId, before: oldest, limit: LIST_PAGE_SIZE },
        { requestPolicy: "network-only" },
      )
      .toPromise();
    if (!active.current) return;
    setLoadingMore(null);
    const older = result.data?.jobEvents;
    if (result.error) setReport(result.error.message);
    if (!older) return;
    // The page goes in front of the events shown when it was asked for; the
    // snapshot extends them on each render, or replaces them if it moved past.
    setPagedEvents({
      kept: prependOlder(shown, older),
      exhausted: older.length === 0,
    });
  };

  // The header's actions that, below sm, move into the More menu: what a phone
  // reaches for rarely. Each keeps its button at sm and up.
  const rerunScripts = () => {
    void run(t("next.job.report.rerunning"), () =>
      rerunPostProcessing({ jobId: job.id }),
    );
  };
  const openRename = () =>
    setRenaming({
      name: torrent?.name ?? "",
      folder: torrent?.rootFolder ?? "",
    });
  const toggleForced = () => {
    const forced = !(torrent?.forced ?? false);
    void run(t(forced ? "next.torrent.forced" : "next.torrent.unforced"), () =>
      setTorrentForced({ id: job.id, forced }),
    );
  };
  const leadingMore: MoreAction[] = isTorrent
    ? []
    : [
        {
          label: t("next.job.downloadNzb"),
          icon: "downloadFile",
          disabled: busy,
          onSelect: () => void downloadNzb(),
        },
      ];
  const rerunMore: MoreAction[] = scripts
    ? [
        {
          label: t("next.completed.rerunScripts"),
          icon: "postProcessing",
          disabled: busy,
          onSelect: rerunScripts,
        },
      ]
    : [];
  const trailingMore: MoreAction[] =
    isTorrent && inQueue
      ? [
          {
            label: torrent?.forced
              ? t("next.torrent.unforce")
              : t("next.torrent.force"),
            disabled: busy || torrent === null,
            testId: torrent?.forced
              ? torrentIds.jobUnforce
              : torrentIds.jobForce,
            onSelect: toggleForced,
          },
          {
            label: t("next.torrent.recheck"),
            icon: "refresh",
            disabled: busy || torrent === null,
            onSelect: () => setConfirm("recheck"),
          },
          {
            label: t("next.torrent.move"),
            disabled: busy || torrent === null,
            onSelect: () =>
              setTorrentEdit({ kind: "move", value: torrent?.savePath ?? "" }),
          },
          {
            label: t("next.torrent.rename"),
            disabled: busy || torrent === null,
            testId: torrentIds.jobRename,
            onSelect: openRename,
          },
          {
            label: t("next.categories.category"),
            disabled: busy || torrent === null,
            onSelect: () =>
              setTorrentEdit({
                kind: "category",
                value: torrent?.category ?? "",
              }),
          },
        ]
      : inQueue && !terminal
        ? rerunMore
        : [
            ...rerunMore,
            ...(isTorrent
              ? []
              : [
                  {
                    label: t("next.job.reprocess"),
                    icon: "reprocess" as const,
                    disabled: busy,
                    onSelect: () => setRetryAction("reprocess"),
                  },
                ]),
            ...(job.failedForMemory
              ? [
                  {
                    label: t("next.job.retryNoLimit"),
                    icon: "reprocess" as const,
                    disabled: busy,
                    onSelect: () => setRetryAction("retryNoLimit"),
                  },
                ]
              : []),
          ];

  const stateChip = (
    <StateChip
      label={
        stateKey
          ? t(stateKey)
          : partial
            ? t("next.job.partial")
            : statusLabel(progress.status)
      }
      tone={failed || partial ? "bad" : "ok"}
    />
  );
  const actions = (
    <>
      {!usenet ? null : (
        <SecondaryButton
          icon="downloadFile"
          size="compact"
          disabled={busy}
          className={MORE_BELOW_SM}
          onClick={() => {
            void downloadNzb();
          }}
        >
          {t("next.job.downloadNzb")}
        </SecondaryButton>
      )}
      <SupportReportActions
        jobId={job.id}
        size="compact"
        onReport={setReport}
        wrapperClassName={MORE_BELOW_SM}
      />
      {/* Only while scripts run: a job waiting for a script slot reports itself as queued. */}
      {scripts && job.status === "POST_PROCESSING" ? (
        <SecondaryButton
          icon="stopScripts"
          size="compact"
          disabled={busy}
          onClick={() => {
            void run(t("next.job.report.stoppedScripts"), () =>
              cancelPostProcessing({ jobId: job.id }),
            );
          }}
        >
          {t("next.inspector.stopScripts")}
        </SecondaryButton>
      ) : null}
      {isTorrent && inQueue ? (
        <>
          <SecondaryButton
            icon={token === "paused" ? "resume" : "pause"}
            size="compact"
            disabled={busy}
            testId={
              token === "paused" ? torrentIds.jobResume : torrentIds.jobPause
            }
            onClick={() => {
              const wasMissing =
                token === "paused" && isFilesMissing(torrent?.state);
              void run(
                token === "paused"
                  ? t("next.job.report.resumed")
                  : t("next.job.report.paused"),
                () =>
                  token === "paused"
                    ? resumeJob({ id: job.id })
                    : pauseJob({ id: job.id }),
              ).then(async () => {
                if (wasMissing && (await stillFilesMissing(client, job.id)))
                  setConfirm("filesMissing");
              });
            }}
          >
            {token === "paused" ? t("action.resume") : t("action.pause")}
          </SecondaryButton>
          <SecondaryButton
            size="compact"
            disabled={busy || torrent === null}
            testId={
              torrent?.forced ? torrentIds.jobUnforce : torrentIds.jobForce
            }
            className={MORE_BELOW_SM}
            onClick={toggleForced}
          >
            {torrent?.forced
              ? t("next.torrent.unforce")
              : t("next.torrent.force")}
          </SecondaryButton>
          <SecondaryButton
            icon="refresh"
            size="compact"
            disabled={busy || torrent === null}
            className={MORE_BELOW_SM}
            onClick={() => setConfirm("recheck")}
          >
            {t("next.torrent.recheck")}
          </SecondaryButton>
          <SecondaryButton
            size="compact"
            disabled={busy || torrent === null}
            className={MORE_BELOW_SM}
            onClick={() =>
              setTorrentEdit({
                kind: "move",
                value: torrent?.savePath ?? "",
              })
            }
          >
            {t("next.torrent.move")}
          </SecondaryButton>
          <SecondaryButton
            size="compact"
            disabled={busy || torrent === null}
            testId={torrentIds.jobRename}
            className={MORE_BELOW_SM}
            onClick={openRename}
          >
            {t("next.torrent.rename")}
          </SecondaryButton>
          <SecondaryButton
            size="compact"
            disabled={busy || torrent === null}
            className={MORE_BELOW_SM}
            onClick={() =>
              setTorrentEdit({
                kind: "category",
                value: torrent?.category ?? "",
              })
            }
          >
            {t("next.categories.category")}
          </SecondaryButton>
          <DangerButton
            icon="remove"
            size="compact"
            disabled={busy}
            onClick={() => setRemovingTorrent(true)}
            testId={torrentIds.jobRemove}
          >
            {t("next.common.remove")}
          </DangerButton>
        </>
      ) : inQueue && !terminal ? (
        <>
          <SecondaryButton
            icon={token === "paused" ? "resume" : "pause"}
            size="compact"
            disabled={busy}
            onClick={() => {
              void run(
                token === "paused"
                  ? t("next.job.report.resumed")
                  : t("next.job.report.paused"),
                () =>
                  token === "paused"
                    ? resumeJob({ id: job.id })
                    : pauseJob({ id: job.id }),
              );
            }}
          >
            {token === "paused" ? t("action.resume") : t("action.pause")}
          </SecondaryButton>
          {scripts ? (
            <SecondaryButton
              icon="postProcessing"
              size="compact"
              disabled={busy}
              className={MORE_BELOW_SM}
              onClick={rerunScripts}
            >
              {t("next.completed.rerunScripts")}
            </SecondaryButton>
          ) : null}
          <DangerButton
            icon="cancelDownload"
            size="compact"
            disabled={busy}
            onClick={() => setConfirm("cancel")}
          >
            {t("action.cancel")}
          </DangerButton>
        </>
      ) : (
        <>
          {!usenet ? null : (
            <SecondaryButton
              icon="redownload"
              size="compact"
              disabled={busy}
              onClick={() => {
                setRetryAction("redownload");
              }}
            >
              {t("next.completed.redownload")}
            </SecondaryButton>
          )}
          {scripts ? (
            <SecondaryButton
              icon="postProcessing"
              size="compact"
              disabled={busy}
              className={MORE_BELOW_SM}
              onClick={rerunScripts}
            >
              {t("next.completed.rerunScripts")}
            </SecondaryButton>
          ) : null}
          {!usenet ? null : (
            <SecondaryButton
              icon="reprocess"
              size="compact"
              disabled={busy}
              className={MORE_BELOW_SM}
              onClick={() => {
                setRetryAction("reprocess");
              }}
            >
              {t("next.job.reprocess")}
            </SecondaryButton>
          )}
          {usenet && job.failedForMemory ? (
            <SecondaryButton
              icon="reprocess"
              size="compact"
              disabled={busy}
              className={MORE_BELOW_SM}
              onClick={() => {
                setRetryAction("retryNoLimit");
              }}
            >
              {t("next.job.retryNoLimit")}
            </SecondaryButton>
          ) : null}
          {inQueue ? null : job.archivedAt ? (
            <span
              data-testid={jobIds.jobArchived}
              className="font-wv-mono text-[10.5px] tracking-[0.06em] text-wv-faint uppercase"
            >
              {t("next.historyArchive.mark")}
            </span>
          ) : (
            <>
              {operation === "archiveFailed" && job.deleteOperation ? (
                <span className="font-wv-mono text-[10.5px] tracking-[0.06em] text-wv-error-text uppercase">
                  {describeFailedArchive(t, {
                    ...job.deleteOperation,
                    action: "ARCHIVE",
                  })}
                </span>
              ) : null}
              <DangerButton
                icon="remove"
                size="compact"
                disabled={
                  busy || (operation !== null && operation !== "archiveFailed")
                }
                testId={jobIds.jobArchive}
                onClick={() => setConfirm("archive")}
              >
                {operation === "archiving"
                  ? t("next.historyArchive.pending")
                  : t("next.historyArchive.action")}
              </DangerButton>
            </>
          )}
          <DangerButton
            icon="remove"
            size="compact"
            disabled={busy}
            onClick={() => setConfirm("delete")}
          >
            {t("next.job.deleteSaveFiles")}
          </DangerButton>
          <DangerButton
            icon="remove"
            size="compact"
            solid
            disabled={busy}
            onClick={() => setConfirm("deleteAll")}
          >
            {t("action.delete")}
          </DangerButton>
        </>
      )}
      {phone ? null : (
        <HeaderMoreMenu
          jobId={job.id}
          onReport={setReport}
          leading={leadingMore}
          trailing={trailingMore}
        />
      )}
    </>
  );
  const jobTitle = job.displayTitle || job.name;

  // At phone width the foot holds two buttons: the way to end the job,
  // outlined, and its main action, filled. Every other action is in the
  // overflow menu.
  const pauseResume = () => {
    const wasMissing =
      isTorrent && token === "paused" && isFilesMissing(torrent?.state);
    void run(
      token === "paused"
        ? t("next.job.report.resumed")
        : t("next.job.report.paused"),
      () =>
        token === "paused"
          ? resumeJob({ id: job.id })
          : pauseJob({ id: job.id }),
    ).then(async () => {
      if (wasMissing && (await stillFilesMissing(client, job.id)))
        setConfirm("filesMissing");
    });
  };
  const stopScripts: MoreAction[] =
    scripts && job.status === "POST_PROCESSING"
      ? [
          {
            label: t("next.inspector.stopScripts"),
            icon: "stopScripts",
            disabled: busy,
            onSelect: () => {
              void run(t("next.job.report.stoppedScripts"), () =>
                cancelPostProcessing({ jobId: job.id }),
              );
            },
          },
        ]
      : [];
  const running = inQueue && (isTorrent || !terminal);
  // A finished job's main action: fetching it again, or for a torrent,
  // running its scripts again. A torrent has none where there are no scripts.
  const finishedMain: MoreAction | null = usenet
    ? {
        label: t("next.completed.redownload"),
        disabled: busy,
        onSelect: () => setRetryAction("redownload"),
      }
    : (rerunMore[0] ?? null);
  const archiveFailedNote =
    operation === "archiveFailed" && job.deleteOperation
      ? describeFailedArchive(t, { ...job.deleteOperation, action: "ARCHIVE" })
      : null;
  const phoneTrailing: MoreAction[] = running
    ? [...stopScripts, ...trailingMore]
    : [
        ...stopScripts,
        ...trailingMore.filter(
          (action) => action.label !== finishedMain?.label,
        ),
        ...(inQueue || job.archivedAt
          ? []
          : [
              {
                label:
                  operation === "archiving"
                    ? t("next.historyArchive.pending")
                    : t("next.historyArchive.action"),
                icon: "remove" as const,
                disabled:
                  busy || (operation !== null && operation !== "archiveFailed"),
                testId: jobIds.jobArchive,
                onSelect: () => setConfirm("archive"),
              },
            ]),
        {
          label: t("next.job.deleteSaveFiles"),
          icon: "remove",
          disabled: busy,
          onSelect: () => setConfirm("delete"),
        },
      ];
  const endActions = (endClass: string, mainClass: string) =>
    running ? (
      <>
        {isTorrent ? (
          <DangerButton
            icon="remove"
            disabled={busy}
            className={endClass}
            onClick={() => setRemovingTorrent(true)}
            testId={torrentIds.jobRemove}
          >
            {t("next.common.remove")}
          </DangerButton>
        ) : (
          <DangerButton
            disabled={busy}
            className={endClass}
            onClick={() => setConfirm("cancel")}
          >
            {t("action.cancel")}
          </DangerButton>
        )}
        <PrimaryButton
          icon={token === "paused" ? "resume" : "pause"}
          disabled={busy}
          className={mainClass}
          testId={
            isTorrent
              ? token === "paused"
                ? torrentIds.jobResume
                : torrentIds.jobPause
              : undefined
          }
          onClick={pauseResume}
        >
          {token === "paused" ? t("action.resume") : t("action.pause")}
        </PrimaryButton>
      </>
    ) : (
      <>
        <DangerButton
          icon="remove"
          disabled={busy}
          className={endClass}
          onClick={() => setConfirm("deleteAll")}
        >
          {t("action.delete")}
        </DangerButton>
        {finishedMain === null ? null : (
          <PrimaryButton
            icon={usenet ? "redownload" : "postProcessing"}
            disabled={finishedMain.disabled}
            className={mainClass}
            onClick={finishedMain.onSelect}
          >
            {finishedMain.label}
          </PrimaryButton>
        )}
      </>
    );
  const phoneStrip = (
    <div className="flex flex-none items-center gap-2 border-t border-wv-hairline bg-wv-chrome px-3 pt-3 pb-[max(12px,env(safe-area-inset-bottom))] [&>*]:h-12 [&>*]:min-w-0 [&>*]:rounded-wv-button">
      {endActions("flex-1", "flex-[2]")}
    </div>
  );

  const statusLine = (
    <div className="flex min-w-0 flex-wrap items-center gap-x-[7px] font-wv-mono text-[13.5px] leading-5">
      <Square color={color} size={8} />
      <span
        className={cn(failed || partial ? "text-wv-error-text" : "text-wv-fg")}
      >
        {stateKey
          ? t(stateKey)
          : partial
            ? t("next.job.partial")
            : statusLabel(progress.status)}
      </span>
      {[
        t(isTorrent ? "next.protocol.torrent" : "next.protocol.usenet"),
        job.category,
        !inQueue && job.archivedAt ? t("next.historyArchive.mark") : null,
      ]
        .filter((part): part is string => !!part)
        .map((part) => (
          <span key={part} className="text-wv-muted">
            {`· ${part}`}
          </span>
        ))}
    </div>
  );

  const filesBlock = (
    <JobOutputFiles
      files={files}
      fileTotal={fileTotal}
      totalBytes={firstFiles?.totalBytes ?? 0}
      outputDir={outputDir}
      archived={filesRemoved}
      onShare={firstFiles?.onShare ?? false}
      touch={touch}
      more={
        showsMore(fileTotal, files.length, nextFilesCursor !== null) ? (
          <ShowMore
            label={t("next.job.showMore")}
            testId={jobIds.jobFilesShowMore}
            disabled={loadingMore !== null}
            onClick={() => {
              void loadMoreFiles();
            }}
          />
        ) : null
      }
      onDownload={downloadOutputFile}
      onReport={setReport}
    />
  );
  const routeFlow =
    usenet || torrent !== null ? (
      <JobRouteFlow
        routes={
          torrent !== null
            ? [
                {
                  kind: torrent.routeConsumerKind,
                  id: torrent.routeConsumerId,
                },
              ]
            : providers.map((provider) => ({
                kind: "SERVER" as const,
                id: provider.serverId,
              }))
        }
        title={job.displayTitle || job.name}
        onReport={setReport}
        proxyEditor={(proxyId, onClose, onChanged) => (
          <ProxyEditorFor
            key={proxyId}
            id={proxyId}
            onClose={onClose}
            onChanged={onChanged}
          />
        )}
      />
    ) : null;
  // The figures under the progress: what came down, its integrity and the
  // recovery set for usenet, the rate, and a torrent's upload.
  const figureCount = 1 + (usenet ? 2 : 0) + (isTorrent ? 2 : 1);

  /** What the actions ask, whatever draws them. */
  const dialogs = (
    <>
      {(["delete", "deleteAll"] as const).map((kind) => {
        const deleteFiles = kind === "deleteAll";
        const title = deleteFiles
          ? t("next.job.deleteAllTitle")
          : t("next.job.deleteTitle");
        return (
          <ConfirmDialog
            key={kind}
            open={confirm === kind}
            title={title}
            note={job.displayTitle || job.name}
            busy={busy}
            confirmLabel={
              deleteFiles ? t("action.delete") : t("next.job.deleteSaveFiles")
            }
            solid={deleteFiles}
            body={
              deleteFiles
                ? t("next.job.deleteAllBody")
                : t("next.job.deleteBody")
            }
            onDismiss={() => setConfirm(null)}
            onConfirm={() => {
              setConfirm(null);
              void run(t("next.job.report.removed"), async () => {
                const result = await acceptHistoryDelete({
                  input: { mode: "IDS", ids: [job.id], deleteFiles },
                });
                if (!result.error && active.current) {
                  if (onGone) onGone();
                  else navigate("/history");
                }
                return result;
              });
            }}
          />
        );
      })}

      <ConfirmDialog
        open={confirm === "archive"}
        testId={testIds.dialog("archiveHistory")}
        title={t("next.historyArchive.title")}
        note={job.displayTitle || job.name}
        busy={busy}
        confirmLabel={t("next.historyArchive.action")}
        body={t("next.historyArchive.jobBody")}
        onDismiss={() => setConfirm(null)}
        onConfirm={() => {
          setConfirm(null);
          void archiveEntry();
        }}
      />

      {retryAction ? (
        <ArchivePasswordDialog
          title={t(
            retryAction === "redownload"
              ? "next.completed.redownload"
              : retryAction === "retryNoLimit"
                ? "next.job.retryNoLimit"
                : "next.job.reprocess",
          )}
          busy={busy}
          onDismiss={() => setRetryAction(null)}
          onConfirm={(password) => {
            setRetryAction(null);
            void run(
              t(
                retryAction === "redownload"
                  ? "next.job.report.requeued"
                  : "next.job.report.reprocessing",
              ),
              () =>
                retryAction === "redownload"
                  ? redownloadJob({ id: job.id, password })
                  : reprocessJob({
                      id: job.id,
                      password,
                      noMemoryLimit: retryAction === "retryNoLimit",
                    }),
            );
          }}
        />
      ) : null}
      <ConfirmDialog
        open={confirm === "cancel"}
        title={t("next.job.cancelTitle")}
        note={job.displayTitle || job.name}
        busy={busy}
        confirmLabel={t("next.job.cancelTitle")}
        body={t("next.job.cancelBody")}
        onDismiss={() => setConfirm(null)}
        onConfirm={() => {
          setConfirm(null);
          void run(t("next.job.report.cancelled"), () =>
            cancelJob({ id: job.id }),
          );
        }}
      />

      <ConfirmDialog
        open={confirm === "forget"}
        title={t("next.job.forgetIdentity")}
        note={duplicate?.normalizedName ?? undefined}
        busy={busy}
        confirmLabel={t("next.job.forgetIdentity")}
        body={t("next.job.forgetBody")}
        onDismiss={() => setConfirm(null)}
        onConfirm={() => {
          setConfirm(null);
          void run(t("next.job.report.forgotten"), async () => {
            const result = await forgetDuplicateIdentity({ id: job.id });
            void refetchDuplicate({ requestPolicy: "network-only" });
            return result;
          });
        }}
      />
      <FilesMissingDialog
        open={confirm === "filesMissing"}
        note={job.displayTitle || job.name}
        busy={busy}
        onDismiss={() => setConfirm(null)}
        onRecheck={() => {
          setConfirm(null);
          void run(t("next.torrent.rechecking"), () =>
            recheckTorrent({ id: job.id }),
          );
        }}
        other={{
          label: t("next.torrent.move"),
          onConfirm: () => {
            setConfirm(null);
            setTorrentEdit({ kind: "move", value: torrent?.savePath ?? "" });
          },
        }}
      />
      <ConfirmDialog
        open={confirm === "recheck"}
        title={t("next.torrent.recheck")}
        note={job.displayTitle || job.name}
        busy={busy}
        confirmLabel={t("next.torrent.recheck")}
        body={t("next.torrent.recheckBody")}
        onDismiss={() => setConfirm(null)}
        onConfirm={() => {
          setConfirm(null);
          void run(t("next.torrent.rechecking"), () =>
            recheckTorrent({ id: job.id }),
          );
        }}
      />
      <RecordEditor
        open={torrentEdit !== null}
        title={
          torrentEdit?.kind === "move"
            ? t("next.torrent.move")
            : t("next.categories.category")
        }
        note={job.displayTitle || job.name}
        busy={busy}
        saveDisabled={
          torrentEdit?.kind === "move" && torrentEdit.value.trim() === ""
        }
        sections={
          torrentEdit === null
            ? []
            : [
                {
                  id: torrentEdit.kind,
                  title:
                    torrentEdit.kind === "move"
                      ? t("next.torrent.savePath")
                      : t("next.categories.category"),
                  fields: [
                    torrentEdit.kind === "move"
                      ? {
                          id: "location",
                          label: t("next.torrent.savePath"),
                          control: {
                            kind: "path" as const,
                            value: torrentEdit.value,
                            onChange: (value: string) =>
                              setTorrentEdit({ kind: "move", value }),
                          },
                        }
                      : {
                          id: "category",
                          label: t("next.categories.category"),
                          control: {
                            kind: "select" as const,
                            value: torrentEdit.value,
                            options: [
                              {
                                value: "",
                                label: t("next.torrent.noCategory"),
                              },
                              ...categories.map((category) => ({
                                value: category.name,
                                label: category.name,
                              })),
                            ],
                            onChange: (value: string) =>
                              setTorrentEdit({ kind: "category", value }),
                          },
                        },
                  ],
                },
              ]
        }
        onDismiss={() => setTorrentEdit(null)}
        onSave={() => {
          if (torrentEdit === null) return;
          const { kind, value } = torrentEdit;
          setTorrentEdit(null);
          void run(
            kind === "move"
              ? t("next.torrent.moved")
              : t("next.torrent.categoryChanged"),
            () =>
              kind === "move"
                ? setTorrentLocation({ id: job.id, path: value.trim() })
                : setTorrentCategory(job.id, value),
          );
        }}
      />
      <RecordEditor
        open={renaming !== null}
        title={t("next.torrent.rename")}
        note={job.displayTitle || job.name}
        busy={busy}
        saveDisabled={
          renaming === null ||
          renaming.name.trim() === "" ||
          (torrent?.rootFolder != null && renaming.folder.trim() === "")
        }
        extraActions={
          <SecondaryButton
            testId={torrentIds.restoreName}
            disabled={
              renaming === null ||
              torrent === null ||
              renaming.name === torrent.originalName
            }
            onClick={() =>
              setRenaming((draft) =>
                draft && torrent
                  ? { ...draft, name: torrent.originalName }
                  : draft,
              )
            }
            className="mr-auto"
          >
            {t("next.torrent.useOriginalName")}
          </SecondaryButton>
        }
        sections={
          renaming === null || torrent === null
            ? []
            : [
                {
                  id: "rename",
                  title: t("next.torrent.rename"),
                  fields: [
                    {
                      id: "name",
                      label: t("table.name"),
                      under:
                        renaming.name.trim() === torrent.originalName
                          ? undefined
                          : t("next.torrent.originalName", {
                              name: torrent.originalName,
                            }),
                      control: {
                        kind: "text" as const,
                        value: renaming.name,
                        onChange: (name: string) =>
                          setRenaming((draft) =>
                            draft ? { ...draft, name } : draft,
                          ),
                      },
                    },
                    ...(torrent.rootFolder === null
                      ? []
                      : [
                          {
                            id: "folder",
                            label: t("next.torrent.folder"),
                            control: {
                              kind: "text" as const,
                              value: renaming.folder,
                              mono: true,
                              onChange: (folder: string) =>
                                setRenaming((draft) =>
                                  draft ? { ...draft, folder } : draft,
                                ),
                            },
                          },
                        ]),
                  ],
                },
              ]
        }
        onDismiss={() => setRenaming(null)}
        onSave={() => {
          if (renaming === null || torrent === null) return;
          const name = renaming.name.trim();
          const folder = renaming.folder.trim();
          const { name: shown, rootFolder } = torrent;
          setRenaming(null);
          void run(t("next.torrent.renamed"), async () => {
            if (name !== shown) {
              const result = await renameTorrent({ id: job.id, name });
              if (result.error) return result;
            }
            if (rootFolder !== null && folder !== rootFolder) {
              return renameTorrentRootFolder({ id: job.id, name: folder });
            }
            return {};
          });
        }}
      />
      <TorrentRemoveDialog
        id={removingTorrent ? job.id : null}
        name={job.displayTitle || job.name}
        goalLeft={torrent?.seedingGoalLeft ?? null}
        onRemoved={() => {
          setRemovingTorrent(false);
          if (onGone) onGone();
          else navigate("/");
        }}
        onFailed={(message) => {
          setRemovingTorrent(false);
          setReport(message);
        }}
        onDismiss={() => setRemovingTorrent(false)}
      />
    </>
  );

  if (tv) {
    const view = tvView({
      t,
      job,
      torrent,
      routeName,
      // The server may still call a job that has just ended a queue item.
      inQueue: running,
      finished: !running,
      state: {
        label: stateKey
          ? t(stateKey)
          : partial
            ? t("next.job.partial")
            : statusLabel(progress.status),
        color: failed || partial ? WV.error : color,
      },
      cause:
        failed || partial
          ? jobFailureText(t, job) ||
            t(partial ? "next.job.partialReason" : "next.job.stoppedReason")
          : null,
      bars: progress.bars,
      payload,
      phase,
      completedAt,
      elapsedMs,
      downloadMs,
      repaired,
      fileCount: fileTotal,
      outputDir,
      summary: snapshot?.downloadSummary ?? null,
      actions: running
        ? [
            {
              id: "pause",
              label: t(token === "paused" ? "action.resume" : "action.pause"),
              icon: token === "paused" ? "resume" : "pause",
              disabled: busy,
              onSelect: pauseResume,
            },
            ...stopScripts.map((action) => ({
              ...action,
              id: "stop-scripts",
              icon: "stopScripts" as const,
            })),
            ...(torrent !== null && torrent.progress >= 1
              ? []
              : [
                  {
                    id: "top",
                    label: t("next.inspector.topOfQueue"),
                    icon: "topOfQueue" as const,
                    disabled: busy,
                    onSelect: () =>
                      void run(t("next.inspector.topOfQueue"), () =>
                        moveToTop({ id: job.id }),
                      ),
                  },
                ]),
            isTorrent
              ? {
                  id: "remove",
                  label: t("next.common.remove"),
                  icon: "remove",
                  danger: true,
                  disabled: busy,
                  onSelect: () => setRemovingTorrent(true),
                }
              : {
                  id: "cancel",
                  label: t("next.job.cancelTitle"),
                  icon: "cancelDownload",
                  danger: true,
                  disabled: busy,
                  onSelect: () => setConfirm("cancel"),
                },
          ]
        : [
            ...(usenet && (failed || partial)
              ? [
                  {
                    id: "redownload",
                    label: t("next.completed.redownload"),
                    icon: "redownload" as const,
                    disabled: busy,
                    onSelect: () => setRetryAction("redownload"),
                  },
                  {
                    id: "reprocess",
                    label: t(
                      job.failedForMemory
                        ? "next.job.retryNoLimit"
                        : "next.job.reprocess",
                    ),
                    icon: "reprocess" as const,
                    disabled: busy,
                    onSelect: () =>
                      setRetryAction(
                        job.failedForMemory ? "retryNoLimit" : "reprocess",
                      ),
                  },
                ]
              : []),
            {
              id: "delete",
              label: t("next.job.deleteTitle"),
              icon: "remove",
              danger: true,
              disabled: busy,
              onSelect: () => setConfirm("delete"),
            },
          ],
    });
    return (
      <TvJobDetail
        view={view}
        torrent={inQueue ? torrent : null}
        files={files}
        outputDir={outputDir}
        fileTotal={fileTotal}
        openable={
          !job.outputShare &&
          (!running || (torrent !== null && torrent.progress >= 1))
        }
        archived={filesRemoved}
        onMoreFiles={
          showsMore(fileTotal, files.length, nextFilesCursor !== null) &&
          loadingMore === null
            ? () => void loadMoreFiles()
            : null
        }
        onBack={goBack}
        onReport={setReport}
        note={report ?? undefined}
        noteId={reportId}
        dialogs={dialogs}
      />
    );
  }

  // A tablet's header: Back where the list is not beside it, the title and
  // the state, the way to end the job and its main action, and the menu.
  const tabletBar = (
    <header
      className={cn(
        "flex min-h-[76px] flex-none items-center gap-2 bg-wv-chrome pt-[env(safe-area-inset-top)] pr-2",
        beside ? "pl-6" : "pl-1",
      )}
    >
      {backControl}
      <div className="flex min-w-0 flex-1 flex-col gap-[3px] py-2">
        <h1 className="m-0 line-clamp-2 font-wv-title text-[22px] leading-7 font-semibold tracking-[-0.02em] [overflow-wrap:anywhere]">
          {jobTitle}
        </h1>
        {statusLine}
      </div>
      <div className="flex flex-none items-center gap-2 [&>*]:h-[46px] [&>*]:rounded-wv-button">
        {endActions("px-5", "px-5")}
      </div>
      <HeaderMoreMenu
        jobId={job.id}
        onReport={setReport}
        leading={leadingMore}
        trailing={phoneTrailing}
        inBar
      />
    </header>
  );

  return (
    <Frame
      title={jobTitle}
      phoneBar={
        tablet ? (
          tabletBar
        ) : (
          // The title is under the bar, whole; the bar holds Back and the menu.
          <PhoneTopBar
            back
            actions={
              <HeaderMoreMenu
                jobId={job.id}
                onReport={setReport}
                leading={leadingMore}
                trailing={phoneTrailing}
                inBar
              />
            }
          >
            <div className="min-w-0 flex-1" />
          </PhoneTopBar>
        )
      }
      afterContent={phone ? phoneStrip : undefined}
      header={
        <header className="flex flex-none flex-wrap items-center gap-[14px] border-b border-wv-line-strong bg-wv-chrome pt-2 pr-4 pb-[11px] pl-4 sm:py-[11px] sm:pr-[22px] sm:pl-12 wv-rail:pl-[22px]">
          {/* Below sm the back link and the state share the drawer button's
              row and the title takes the whole line under them. */}
          <div className="flex min-w-0 flex-[1_1_260px] items-center gap-[11px] max-sm:basis-full max-sm:flex-wrap max-sm:gap-y-1">
            <Link
              to={inQueue ? "/" : "/history"}
              className="flex flex-none items-center gap-[5px] font-wv-mono text-[11.5px] text-wv-muted hover:text-wv-fg max-sm:h-10 max-sm:pl-8"
            >
              <Icon name="back" size={13} />
              {inQueue ? t("next.nav.downloads") : t("next.nav.history")}
            </Link>
            <span aria-hidden="true" className="flex-none text-wv-dim">
              /
            </span>
            <h1 className="min-w-0 truncate font-wv-title text-[15px] font-semibold tracking-[-0.01em] max-sm:order-last max-sm:basis-full">
              {job.displayTitle || job.name}
            </h1>
            {stateChip}
          </div>
          <div className="flex min-w-0 flex-wrap items-center gap-2">
            {actions}
          </div>
        </header>
      }
      statusNoteId={reportId}
      statusNote={
        touch
          ? (report ?? undefined)
          : (report ?? (
              <span className="flex min-w-0 items-center gap-[7px]">
                <Square color={color} size={6} />
                <span className="truncate">{outcome}</span>
                {outputDir ? (
                  <>
                    <span
                      aria-hidden="true"
                      className="flex-none text-wv-inert"
                    >
                      |
                    </span>
                    <span className="min-w-0 truncate">{outputDir}</span>
                  </>
                ) : null}
              </span>
            ))
      }
      statusRight={t("next.job.statusId", { id: job.id })}
    >
      <div className="flex min-h-0 flex-1 flex-col overflow-y-auto bg-wv-list wv-touch:bg-wv-app wv-touch:pt-1 wv-touch:pb-4">
        {touch && !tablet ? (
          <div className="flex flex-none flex-col gap-[6px] px-7 pt-1 pb-4">
            <h1 className="m-0 font-wv-title text-[24px] leading-[30px] font-semibold tracking-[-0.02em] [overflow-wrap:anywhere]">
              {jobTitle}
            </h1>
            {statusLine}
            {archiveFailedNote === null ? null : (
              <span className="text-[13px] text-wv-error-text">
                {archiveFailedNote}
              </span>
            )}
          </div>
        ) : null}
        <div className="flex flex-none flex-col gap-[14px] border-b border-wv-line-strong px-4 sm:px-[22px] pt-[18px] pb-5 wv-touch:mx-3 wv-touch:mb-2 wv-touch:rounded-wv-card wv-touch:border-b-0 wv-touch:bg-wv-card wv-touch:pt-[14px] wv-touch:pb-4">
          {touch && job.name === jobTitle ? null : (
            <div className="font-wv-mono text-[11.5px] leading-[1.5] break-all text-wv-muted">
              {job.name}
            </div>
          )}
          <PhaseBars
            job={job}
            view={progress}
            height={16}
            decimals={1}
            barClassName="min-w-0 flex-1"
            percentClassName="text-[13px] font-medium text-wv-fg"
            percentTestId={jobIds.jobProgress}
          />
          {/* A failure's reason reads as an error on a phone. */}
          <div
            className={cn(
              "font-wv-mono text-[11.5px] text-wv-muted",
              touch && "text-[12.5px] leading-[18px] [overflow-wrap:anywhere]",
              touch && (failed || partial) && "text-wv-error-text",
            )}
          >
            {statusSentence}
          </div>
        </div>

        {/* On touch a finished job's files come first, a live one's after its figures. */}
        {touch && terminal ? filesBlock : null}

        <JobFigures touch={touch} count={figureCount}>
          <JobFigure
            touch={touch}
            eyebrow={t("next.job.downloaded")}
            value={formatSize(job.downloadedBytes)}
            unit={
              touch
                ? t("next.completed.ofTotal", {
                    total: formatSize(job.totalBytes),
                  })
                : undefined
            }
            note={
              touch
                ? undefined
                : t(usenet ? "next.job.ofPosted" : "next.job.ofTotal", {
                    size: formatSize(job.totalBytes),
                  })
            }
          />
          {/* PAR2 repair is a usenet job's; a torrent piece that fails its
              hash is fetched again and counted as wasted. */}
          {usenet ? (
            <JobFigure
              touch={touch}
              eyebrow={t("next.job.integrity")}
              value={
                verified || terminal
                  ? `${(job.health / 10).toFixed(1)}%`
                  : EM_DASH
              }
              valueClassName={
                !verified && !terminal
                  ? "text-wv-muted"
                  : HEALTH_TONE_CLASS[
                      healthTone(
                        job.health,
                        criticalHealthMilli(
                          job.totalBytes,
                          job.optionalRecoveryBytes,
                        ),
                      )
                    ]
              }
              note={
                verified || terminal
                  ? job.failedBytes > 0
                    ? t("next.job.neverRecovered", {
                        size: formatSize(job.failedBytes),
                      })
                    : t("next.job.noDamage")
                  : touch
                    ? undefined
                    : t("next.job.verifiesAfter")
              }
            />
          ) : null}
          {/* A torrent has no download phases: its own reading, the average
              over its time active once it ends, its rate while it runs. */}
          {isTorrent ? (
            <>
              <JobFigure
                touch={touch}
                eyebrow={
                  terminal
                    ? t("next.job.averageDownloadSpeed")
                    : t("next.job.currentRate")
                }
                value={
                  torrent === null
                    ? EM_DASH
                    : formatRate(
                        terminal ? torrent.downloadAvgBps : torrent.downloadBps,
                      )
                }
              />
              {/* It uploads for as long as it is held, so the average reads at any point. */}
              <JobFigure
                touch={touch}
                eyebrow={t("next.job.averageUploadSpeed")}
                value={
                  torrent === null ? EM_DASH : formatRate(torrent.uploadAvgBps)
                }
              />
            </>
          ) : (
            <JobFigure
              touch={touch}
              eyebrow={
                terminal
                  ? t("next.job.averageDownloadSpeed")
                  : t("next.job.currentRate")
              }
              value={
                terminal
                  ? downloadMs !== null
                    ? formatRate(job.downloadedBytes / (downloadMs / 1000))
                    : EM_DASH
                  : phase?.rateBps
                    ? formatRate(phase.rateBps)
                    : EM_DASH
              }
              note={
                terminal
                  ? downloadMs !== null
                    ? t("next.job.overDownloading", {
                        span: formatSpan(downloadMs),
                      })
                    : undefined
                  : touch
                    ? undefined
                    : phase
                      ? t(`next.job.while.${phase.phase}`)
                      : t("next.job.thisPhase")
              }
            />
          )}
          {/* Only a usenet job has a recovery set to fetch or skip. */}
          {!usenet ? null : (
            <JobFigure
              touch={touch}
              eyebrow={
                job.optionalRecoveryDownloadedBytes > 0
                  ? t("next.job.recovery")
                  : t("next.job.saved")
              }
              value={
                job.optionalRecoveryBytes === 0
                  ? EM_DASH
                  : job.optionalRecoveryDownloadedBytes > 0
                    ? formatSize(job.optionalRecoveryDownloadedBytes)
                    : formatSize(savedBytes)
              }
              valueClassName={
                job.optionalRecoveryBytes === 0
                  ? "text-wv-muted"
                  : job.optionalRecoveryDownloadedBytes > 0
                    ? undefined
                    : "text-wv-ok"
              }
              unit={
                touch && job.optionalRecoveryDownloadedBytes > 0
                  ? t("next.completed.ofTotal", {
                      total: formatSize(job.optionalRecoveryBytes),
                    })
                  : undefined
              }
              note={
                touch
                  ? undefined
                  : job.optionalRecoveryBytes === 0
                    ? t("next.job.noSetPosted")
                    : job.optionalRecoveryDownloadedBytes > 0
                      ? t("next.job.ofFetched", {
                          size: formatSize(job.optionalRecoveryBytes),
                        })
                      : t("next.job.setSkipped")
              }
            />
          )}
        </JobFigures>

        {touch && !terminal ? filesBlock : null}

        {torrent ? (
          <TorrentDetail torrent={torrent} onReport={setReport} />
        ) : null}

        {/* The stage waterfall and its wait for the first stage are the
            usenet pipeline's; another job shows only stages it recorded. */}
        {usenet || timeline ? (
          <DetailBlock
            id="pipeline"
            title={t("next.job.pipeline")}
            note={timeline?.note}
            bodyClassName="gap-0"
          >
            {timeline ? (
              <Waterfall
                stages={timeline.stages}
                members={timeline.members}
                ticks={timeline.ticks}
                window={timeline.window}
                total={timeline.total}
              />
            ) : (
              <span className="text-[12.5px] text-wv-muted">
                {touch ? t("next.job.none") : t("next.job.noStages")}
              </span>
            )}
          </DetailBlock>
        ) : null}

        {touch ? null : filesBlock}

        <DetailBlock
          id="log"
          title={t("next.job.eventLog")}
          note={countLabel(t, "next.job.eventCount", eventTotal)}
          right={
            events.length === 0 ? undefined : (
              <button
                type="button"
                onClick={copyLog}
                title={
                  events.length < eventTotal
                    ? countLabel(
                        t,
                        "next.job.copyLoadedEvents",
                        events.length,
                        {
                          count: formatCount(events.length),
                        },
                      )
                    : undefined
                }
                className="cursor-pointer text-wv-dim hover:text-wv-fg"
              >
                {t("next.job.copyAsText")}
              </button>
            )
          }
        >
          {events.length === 0 ? (
            <span className="text-[12.5px] text-wv-muted">
              {touch ? t("next.job.none") : t("next.job.noEvents")}
            </span>
          ) : (
            <>
              {events.map((event) => (
                <GridRow
                  key={
                    event.cursor ??
                    `${event.timestamp}-${event.kind}-${event.fileId ?? ""}-${event.message}`
                  }
                  columns={EVENT_COLUMNS}
                  className="items-baseline border-t border-wv-hairline py-[7px]"
                >
                  <span className="font-wv-mono text-[11px] text-wv-disabled">
                    {formatClockSeconds(event.timestamp)}
                  </span>
                  <span
                    className={`hidden truncate font-wv-mono text-[11px] sm:block ${EVENT_TONE_CLASS[eventTone(event.kind)]}`}
                  >
                    {event.kind}
                  </span>
                  <span
                    className={`min-w-0 text-[12.5px] sm:text-wv-tertiary ${EVENT_TONE_CLASS[eventTone(event.kind)]}`}
                  >
                    {event.message}
                  </span>
                </GridRow>
              ))}
              {showsMore(
                eventTotal,
                events.length,
                !(pagedEvents?.exhausted ?? false),
              ) ? (
                <ShowMore
                  label={t("next.job.showMore")}
                  testId={jobIds.jobEventsShowMore}
                  disabled={loadingMore !== null}
                  onClick={() => {
                    void loadOlderEvents();
                  }}
                />
              ) : null}
            </>
          )}
        </DetailBlock>

        {scripts ? (
          <JobScriptResults key={`${job.id}-${job.status}`} jobId={job.id} />
        ) : null}

        {/* On touch each route is a card across the page's width. */}
        {touch ? routeFlow : null}

        <PanelGrid>
          {/* The routes the job leaves on, live: a torrent's own route, or
              the servers that served a usenet job (every server's before
              one has). Drawn once the torrent says which route it is on. */}
          {touch ? null : routeFlow}
          {/* Posts, articles and newsgroups, and the NZB duplicate record:
              a usenet job's only. The posts' summary is kept once the job
              has one; until then the route above stands in its place. */}
          {usenet ? (
            <>
              {snapshot?.downloadSummary ? (
                <DownloadSummaryPanel
                  inQueue={inQueue}
                  summary={snapshot.downloadSummary}
                />
              ) : null}

              <DetailBlock
                id="identity"
                title={t("next.job.duplicateIdentity")}
                tone="panel"
                bodyClassName="gap-[9px]"
              >
                <Field
                  variant="inline"
                  label={t("next.job.lifecycle")}
                  value={
                    duplicate?.lifecycle
                      ? sentenceCase(duplicate.lifecycle)
                      : EM_DASH
                  }
                />
                <Field
                  variant="inline"
                  label={t("next.job.normalised")}
                  value={duplicate?.normalizedName || EM_DASH}
                  title={duplicate?.normalizedName ?? undefined}
                />
                <Field
                  variant="inline"
                  label={t("next.job.group")}
                  value={
                    duplicate?.semantic?.state
                      ? `${sentenceCase(duplicate.semantic.state)}${
                          duplicate.semantic.score === null
                            ? ""
                            : ` · ${Math.round(duplicate.semantic.score * 100)}%`
                        }`
                      : t("next.job.noGroup")
                  }
                />
                <DangerButton
                  icon="forget"
                  className="mt-1 h-[30px] w-full"
                  disabled={busy || !duplicate}
                  onClick={() => setConfirm("forget")}
                >
                  {t("next.job.forgetIdentity")}
                </DangerButton>
              </DetailBlock>
            </>
          ) : null}

          <DetailBlock
            id="metadata"
            title={t("next.job.metadata")}
            tone="panel"
            bodyClassName="gap-[11px]"
          >
            <Field
              variant="stacked"
              label={t("next.job.jobId")}
              value={String(job.id)}
            />
            <Field
              variant="stacked"
              label={
                isTorrent
                  ? t("next.job.originalTorrentName")
                  : t("next.job.originalTitle")
              }
              value={job.originalTitle || job.name}
            />
            <Field
              variant="stacked"
              label={t("table.category")}
              value={job.category || t("next.categories.uncategorised")}
            />
            <Field
              variant="stacked"
              label={t("next.tags.title")}
              value={<TagEditor jobId={job.id} tags={job.tags ?? []} />}
            />
            {job.metadata.map((entry) => (
              <Field
                key={entry.key}
                variant="stacked"
                label={sentenceCase(entry.key)}
                value={entry.value}
              />
            ))}
          </DetailBlock>

          {/*
            The prototype's last panel. It lists only the providers that served
            something: the ledger omits a provider that contributed nothing
            rather than carrying it at zero, so "this backup went untouched" is
            read from its absence here, not from a row. Only a usenet job has
            providers.
          */}
          {!usenet ? null : (
            <DetailBlock
              id="providers"
              title={t("next.job.providersUsed")}
              tone="panel"
              bodyClassName="gap-[11px]"
            >
              {providers.length === 0 ? (
                <div className="text-[12.5px] leading-[1.5] text-wv-muted">
                  {touch ? t("next.job.none") : t("next.job.providersEmpty")}
                </div>
              ) : (
                providers.map((provider, index) => (
                  <ShareRow
                    key={provider.serverId}
                    label={
                      provider.serverHost ??
                      t("next.job.serverId", { id: provider.serverId })
                    }
                    title={countLabel(
                      t,
                      "next.job.articles",
                      provider.articles,
                      {
                        count: provider.articles.toLocaleString(),
                      },
                    )}
                    note={`${formatSize(provider.wireBytes)} · ${Math.round(provider.share)}%`}
                    percent={provider.share}
                    color={PROVIDER_COLORS[index % PROVIDER_COLORS.length]}
                  />
                ))
              )}
            </DetailBlock>
          )}

          {/* Payload against recovery set and unrecovered bytes: a usenet
              job's. Anything else would show the payload alone, which the
              strip at the top already says. */}
          {usenet ? (
            <DetailBlock
              id="recovery"
              title={t("next.job.bytes")}
              tone="panel"
              bodyClassName="gap-[11px]"
            >
              <ShareRow
                label={t("next.job.payload")}
                note={t("next.job.sizeOf", {
                  done: formatSize(payload.done),
                  total: formatSize(payload.total),
                })}
                percent={
                  payload.total > 0 ? (payload.done / payload.total) * 100 : 0
                }
                color={color}
              />
              <>
                <ShareRow
                  label={t("next.job.recoverySet")}
                  note={
                    job.optionalRecoveryBytes === 0
                      ? t("next.job.nonePosted")
                      : t("next.job.sizeOf", {
                          done: formatSize(job.optionalRecoveryDownloadedBytes),
                          total: formatSize(job.optionalRecoveryBytes),
                        })
                  }
                  percent={
                    job.optionalRecoveryBytes > 0
                      ? (job.optionalRecoveryDownloadedBytes /
                          job.optionalRecoveryBytes) *
                        100
                      : 0
                  }
                  color={WV.info}
                />
                <ShareRow
                  label={t("next.job.unrecovered")}
                  note={
                    job.failedBytes > 0
                      ? formatSize(job.failedBytes)
                      : t("next.job.none")
                  }
                  percent={
                    job.totalBytes > 0
                      ? (job.failedBytes / job.totalBytes) * 100
                      : 0
                  }
                  color={WV.error}
                />
              </>
            </DetailBlock>
          ) : null}
        </PanelGrid>
      </div>

      {dialogs}
    </Frame>
  );
}

// The touch figures' columns by how many there are: four across from where
// each keeps the desktop strip's 168px, three from where each keeps the same,
// and two by two below, a lone last one taking the whole row.
const TOUCH_FIGURE_COLUMNS: Record<number, string> = {
  3: "grid-cols-2 [&>:last-child]:col-span-2 @min-[31.5rem]:grid-cols-3 @min-[31.5rem]:[&>:last-child]:col-span-1",
  4: "grid-cols-2 @min-[42rem]:grid-cols-4",
};

/**
 * The job's figures under its progress. On touch they are one card, laid out
 * by the width the page gives them rather than the window's, since a pane is
 * narrower than the window.
 */
function JobFigures({
  touch,
  count,
  children,
}: {
  touch: boolean;
  count: number;
  children: ReactNode;
}) {
  if (!touch) return <MetricStrip min={168}>{children}</MetricStrip>;
  return (
    <div className="@container mx-3 mb-2 flex-none">
      <div
        className={cn(
          "grid gap-px overflow-hidden rounded-wv-card bg-wv-card-line",
          TOUCH_FIGURE_COLUMNS[count] ?? "grid-cols-2",
        )}
      >
        {children}
      </div>
    </div>
  );
}

/**
 * One of the job's figures. On touch nothing is cut: the second part takes
 * its own line where the cell is too narrow for both, and the note wraps.
 */
function JobFigure({
  touch,
  eyebrow,
  value,
  unit,
  note,
  valueClassName,
}: {
  touch: boolean;
  eyebrow: string;
  value: ReactNode;
  unit?: ReactNode;
  note?: ReactNode;
  valueClassName?: string;
}) {
  if (!touch) {
    return (
      <MetricCell
        variant="stat"
        eyebrow={eyebrow}
        value={value}
        unit={unit}
        note={note}
        valueClassName={valueClassName}
      />
    );
  }
  return (
    <div className="flex min-w-0 flex-col gap-[7px] bg-wv-card px-4 py-[14px]">
      <Eyebrow tone="rail">{eyebrow}</Eyebrow>
      <div className="flex min-w-0 flex-wrap items-baseline gap-x-1.5 gap-y-1">
        <span
          className={cn(
            "min-w-0 text-[21px] leading-none font-semibold tracking-[-0.02em] [overflow-wrap:anywhere]",
            valueClassName ?? "text-wv-fg",
          )}
        >
          {value}
        </span>
        {unit === undefined ? null : (
          <span className="text-[12px] whitespace-nowrap text-wv-muted">
            {unit}
          </span>
        )}
      </div>
      {note === undefined ? null : (
        <div className="font-wv-mono text-[10.5px] leading-[1.4] [overflow-wrap:anywhere] text-wv-faint">
          {note}
        </div>
      )}
    </div>
  );
}

/** One labelled bar in the bytes panel: a name, what it came to, and its share. */
function ShareRow({
  label,
  note,
  percent,
  color,
  title,
}: {
  label: string;
  note: string;
  percent: number;
  color: string;
  /** Hover detail for a label that stands for more than it can show. */
  title?: string;
}) {
  return (
    <div className="flex min-w-0 flex-col gap-[5px]">
      <div className="flex items-baseline justify-between gap-[10px] text-[12.5px]">
        <span className="truncate text-wv-tertiary" title={title ?? label}>
          {label}
        </span>
        <span className="flex-none font-wv-mono text-[11px] text-wv-muted">
          {note}
        </span>
      </div>
      <Bar percent={percent} color={color} />
    </div>
  );
}
