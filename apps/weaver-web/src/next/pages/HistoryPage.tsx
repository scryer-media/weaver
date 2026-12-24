// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useShortPhone } from "@/lib/android-layout";
import {
  memo,
  useCallback,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { useNavigate, useSearchParams } from "react-router";
import { useMutation, useQuery } from "urql";
import {
  REDOWNLOAD_JOB_MUTATION,
  REPROCESS_JOB_MUTATION,
  RERUN_POST_PROCESSING_MUTATION,
  STORAGE_VOLUMES_QUERY,
} from "@/graphql/queries";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import {
  formatJobReleaseName,
  normalizeGraphqlTimestamp,
  type JobProtocol,
} from "@/lib/job-types";
import { copyText } from "@/lib/clipboard";
import { saveBlobAsDownload } from "@/lib/download";
import { jobFailureText, type ShareSendFailure } from "@/lib/smb-shares";
import { cn } from "@/lib/utils";
import { statusToken } from "@/lib/status-tokens";
import {
  EmptyState,
  MetricCell,
  MetricStrip,
  ProtocolTag,
  SectionHeader,
  Square,
} from "../components/chrome";
import { BulkBar, BulkButton, BulkCluster } from "../components/BulkBar";
import { ConfirmDialog } from "../components/ConfirmDialog";
import { useContextMenu, type MenuPoint } from "../components/ContextMenu";
import { ArchivePasswordDialog } from "../components/ArchivePassword";
import { Pagination } from "../components/Pagination";
import { PhonePanel, PhoneRow, PhoneSearch } from "../components/phone-panel";
import { CheckBox, SecondaryButton, TextField } from "../components/controls";
import { Icon } from "../components/icons";
import { Menu, MenuItem } from "../components/Menu";
import { GridHeader, GridRow, RowIconButton } from "../components/rows";
import {
  StorageMounts,
  storageMounts,
  type StorageVolume,
} from "../components/storage";
import { Tabs } from "../components/Tabs";
import { GroupHeading } from "../components/cards";
import { Dialog } from "../components/Dialog";
import {
  CHIP_IDLE,
  PhoneChips,
  PhoneSortChip,
} from "../components/phone-chips";
import { useHoldToPick } from "../components/use-hold-to-pick";
import { useJobPane } from "../components/use-job-pane";
import { useJobPanes } from "../components/use-panes";
import { HoldStrip } from "../components/HoldStrip";
import { PanelFrame } from "../shell/PhoneShell";
import { JobDetail } from "./JobDetailPage";
import { useTouchLayout } from "../components/use-touch-layout";
import {
  PhoneIconButton,
  PhoneSelectedCount,
  PhoneTopBar,
} from "../shell/PhoneShell";
import { useStartOfToday } from "../data/clock";
import {
  NEXT_HISTORY_PAGE_QUERY,
  NEXT_HISTORY_SAMPLE_QUERY,
} from "../data/queries";
import { useDebouncedValue } from "../data/timers";
import {
  EM_DASH,
  formatClock,
  formatCount,
  formatDayLabel,
  formatElapsed,
  formatSize,
  formatWhen,
  splitSpeed,
  startOfDay,
} from "../data/format";
import { statusColor, WV } from "../data/palette";
import { onTv } from "../components/tv";
import {
  isPageIndex,
  leaveFromRow,
  TvEmpty,
  TvLine,
  TvList,
  TvPager,
  TvTabs,
  useKeptState,
  useReturnToRow,
} from "../components/tv-page";
import { countLabel } from "../i18n/labels";
import { useStatusLabel } from "../data/status";
import { jobIds, testIds } from "@/next/testids";
import { NextShell, RailBlock } from "../shell/NextShell";
import { useReport } from "../shell/use-report";
import {
  CategoryListBlock,
  ProtocolFilterBlock,
  TagFilterBlock,
  type ProtocolFacet,
} from "../shell/rail-blocks";
import { useScriptsOffered } from "../data/use-scripts-offered";
import { useTorrentsShown } from "../data/use-torrents-shown";
import { TagChips } from "../components/Tags";
import {
  categoryFacets,
  countsByFacet,
  facetsToCategories,
  NO_FACETS,
  toggleFacet,
} from "../data/categories";
import { useNextData } from "../data/next-data";
import { describeDeleteProgress } from "../data/history-deletes";
import { useHistoryDeletes } from "../data/use-history-deletes";
import {
  describeFailedArchive,
  describeArchiveHistory,
  rowDeletes,
  rowOperationKind,
  rowArchives,
  type HistoryRowOperation,
} from "../data/history-archive";
import {
  historyRowMenu,
  historySelectionMenu,
  type HistoryMenuLabels,
} from "../data/history-menu";
import { useArchiveHistory } from "../data/use-archive-history";
import { useHistoryLiveRefresh } from "../data/use-history-live-refresh";

/**
 * Completed — the archive of finished work.
 *
 * Everything the screen filters, sorts and pages by is server-side: history is
 * the one list weaver never holds in the client, so the search box, the tab
 * bar, the sort trigger and the pagination bar all feed `historyPage` rather
 * than a local filter chain. Day groups are built from the page that comes
 * back, which is why a group disappears when its rows are not on this page.
 *
 * Two outcomes only, per the handoff: Complete and Failed. A repaired job is
 * Complete — what par2 had to do about it belongs in the job's own event log,
 * not in a status someone has to interpret from a list.
 */

/** The row tracks, shared by the column header and every row. */
// Release and outcome are what this screen is for, so they are the two that
// never drop; size joins them once there is room, and the finished-at stack
// last, at the width the handoff was drawn for. The row's own two actions
// sit before the open mark at every width.
const COLUMNS = {
  base: "26px minmax(0, 1fr) 76px 58px 14px",
  sm: "26px minmax(0, 2fr) minmax(96px, 1fr) 64px 58px 14px",
  lg: "26px minmax(0, 2.4fr) minmax(112px, 1.1fr) 64px 84px 58px 14px",
};
const PAGE_SIZES = [25, 50, 100] as const;
const NO_IDS: readonly number[] = [];
/** Deep enough to cover a busy day, cheap enough to ask for on every visit. */
const SAMPLE_SIZE = 200;
// A tag change answers with JobTag rows; refetch the page when one lands.
const TAG_CONTEXT = { additionalTypenames: ["JobTag"] };
/** Typing is one search once the keys stop, not one per key. */
const SEARCH_SETTLE_MS = 300;
const NO_COUNTS = { all: 0, success: 0, failure: 0 };
const NO_VOLUMES: StorageVolume[] = [];

const TAB_IDS = ["all", "success", "failure"] as const;
type TabId = (typeof TAB_IDS)[number];
const isTabId = (kept: unknown): kept is TabId =>
  TAB_IDS.some((id) => id === kept);
type SortId = "newest" | "largest" | "integrity";

const SORT_OPTIONS: {
  value: SortId;
  /** Translation key. */
  label: string;
  field: string;
  direction: "ASC" | "DESC";
}[] = [
  {
    value: "newest",
    label: "next.completed.sort.newest",
    field: "COMPLETED_AT",
    direction: "DESC",
  },
  {
    value: "largest",
    label: "next.completed.sort.largest",
    field: "SIZE",
    direction: "DESC",
  },
  {
    value: "integrity",
    label: "next.completed.sort.integrity",
    field: "HEALTH",
    direction: "ASC",
  },
];

const TAB_STATUS: Record<TabId, "ALL" | "SUCCESS" | "FAILURE"> = {
  all: "ALL",
  success: "SUCCESS",
  failure: "FAILURE",
};

interface HistoryRow {
  id: number;
  name: string;
  protocol?: JobProtocol;
  displayTitle: string;
  originalTitle: string;
  status: string;
  error: string | null;
  failure: ShareSendFailure | null;
  totalBytes: number;
  downloadedBytes: number;
  health: number;
  hasPassword: boolean;
  category: string | null;
  tags?: string[];
  createdAt: string | number | null;
  completedAt: string | number | null;
  /** When the entry was archived, or null while it is not. */
  archivedAt: string | number | null;
  deleteOperation: HistoryRowOperation | null;
}

/** What a confirm dialog acts on, and the note it shows for them. */
interface ConfirmTargets {
  ids: number[];
  note: string;
}

/** The entries a redownload or a reprocess waits on a password for. */
interface RetryTargets {
  action: "redownload" | "reprocess";
  ids: readonly number[];
}

interface HistoryPageResponse {
  historyPage: {
    items: HistoryRow[];
    totalCount: number;
    counts: { all: number; success: number; failure: number };
    categoryCounts: { category: string; count: number }[];
    protocolCounts: { protocol: JobProtocol; count: number }[];
  };
}

type HistorySampleRow = Pick<
  HistoryRow,
  "id" | "totalBytes" | "downloadedBytes" | "createdAt" | "completedAt"
>;

interface HistorySampleResponse {
  historyPage: { items: HistorySampleRow[] };
}

interface DayGroup {
  key: number;
  label: string;
  rows: HistoryRow[];
  bytes: number;
}

function millis(value: string | number | null): number | null {
  return normalizeGraphqlTimestamp(value);
}

/** How long the job took, start to finish, or null when either end is missing. */
function elapsedMs(
  row: Pick<HistoryRow, "createdAt" | "completedAt">,
): number | null {
  const started = millis(row.createdAt);
  const finished = millis(row.completedAt);
  if (started === null || finished === null || finished < started) {
    return null;
  }
  return finished - started;
}

function groupByDay(t: Translate, rows: readonly HistoryRow[]): DayGroup[] {
  const groups = new Map<number, DayGroup>();
  for (const row of rows) {
    const finished = millis(row.completedAt);
    const key = finished === null ? 0 : startOfDay(finished);
    const group = groups.get(key);
    if (group) {
      group.rows.push(row);
      group.bytes += row.totalBytes;
    } else {
      groups.set(key, {
        key,
        label:
          finished === null
            ? t("next.day.undated")
            : formatDayLabel(t, finished),
        rows: [row],
        bytes: row.totalBytes,
      });
    }
  }
  return [...groups.values()];
}

function csvCell(value: string | number): string {
  const text = String(value);
  return /["\n,]/.test(text) ? `"${text.replaceAll('"', '""')}"` : text;
}

export function HistoryPage() {
  const t = useTranslate();
  const navigate = useNavigate();
  const statusLabel = useStatusLabel();
  const { categories: configured, refreshHistoryCount } = useNextData(
    "categories",
    "refreshHistoryCount",
  );

  const [tab, setTab] = useKeptState<TabId>("tab", "all", isTabId);
  const [sort, setSort] = useState<SortId>("newest");
  const [sortOpen, setSortOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [pageIndex, setPageIndex] = useKeptState("page", 0, isPageIndex);
  const [pageSize, setPageSize] = useState<number>(50);
  const [picked, setPicked] = useState<ReadonlySet<number>>(() => new Set());
  const [facets, setFacets] = useState<ReadonlySet<string>>(NO_FACETS);
  const [tag, setTag] = useState<string | null>(null);
  const torrentsOn = useTorrentsShown();
  const scripts = useScriptsOffered();
  const [pickedProtocol, setProtocol] = useState<ProtocolFacet>(null);
  // The protocol filter is torrent-only: while it is hidden it filters nothing.
  const protocol = torrentsOn ? pickedProtocol : null;
  // The entries a confirm dialog acts on: the picked ones, or one row's own.
  const [confirmDelete, setConfirmDelete] = useState<ConfirmTargets | null>(
    null,
  );
  const [confirmArchive, setConfirmArchive] = useState<ConfirmTargets | null>(
    null,
  );
  const [archiveError, setArchiveError] = useState<string | null>(null);
  const [retry, setRetry] = useState<RetryTargets | null>(null);
  const [report, setReport, reportId] = useReport();
  const [busy, setBusy] = useState(false);
  const [deleteError, setDeleteError] = useState<string | null>(null);
  const midnight = useStartOfToday();
  // The TV app's lines open their job, and focus comes back to the line.
  const tv = onTv();
  const goTo = useNavigate();
  const openLine = useCallback(
    (id: number) => {
      leaveFromRow(testIds.historyRow(id));
      void goTo(`/jobs/${id}`);
    },
    [goTo],
  );
  // `?since=<epoch seconds>` keeps only jobs finished from then on; the
  // Overview's finished-today count links here with today's midnight.
  const [searchParams, setSearchParams] = useSearchParams();
  const sinceParam = Number(searchParams.get("since"));
  const since =
    Number.isFinite(sinceParam) && sinceParam > 0
      ? Math.floor(sinceParam)
      : null;
  const clearSince = useCallback(() => {
    setPageIndex(0);
    setSearchParams((previous) => {
      const next = new URLSearchParams(previous);
      next.delete("since");
      return next;
    });
  }, [setPageIndex, setSearchParams]);
  const search = useDebouncedValue(query.trim(), SEARCH_SETTLE_MS);
  // A new search starts from its first page, once it is the search in force.
  const [searchedFor, setSearchedFor] = useState(search);
  if (searchedFor !== search) {
    setSearchedFor(search);
    setPageIndex(0);
  }

  const sortOption = SORT_OPTIONS.find((option) => option.value === sort)!;
  const categories = useMemo(() => facetsToCategories(facets), [facets]);
  const input = useMemo(
    () => ({
      pageIndex,
      pageSize,
      search: search === "" ? undefined : search,
      status: TAB_STATUS[tab],
      categories,
      sortField: sortOption.field,
      sortDirection: sortOption.direction,
      completedSinceEpochSec: since ?? undefined,
      tag: tag ?? undefined,
      protocol: protocol ?? undefined,
    }),
    [
      categories,
      pageIndex,
      pageSize,
      protocol,
      search,
      since,
      sortOption.direction,
      sortOption.field,
      tab,
      tag,
    ],
  );

  const [{ data, fetching, error: pageError }, reexecute] =
    useQuery<HistoryPageResponse>({
      query: NEXT_HISTORY_PAGE_QUERY,
      variables: { input },
      context: TAG_CONTEXT,
    });
  // The strip's own numbers — today's jobs and what they averaged — need rows
  // the current page may not hold, so they come from a shallow newest-first
  // window rather than from whatever happens to be on screen.
  const [{ data: sampleData }, reexecuteSample] =
    useQuery<HistorySampleResponse>({
      query: NEXT_HISTORY_SAMPLE_QUERY,
      variables: {
        input: {
          pageIndex: 0,
          pageSize: SAMPLE_SIZE,
          status: "ALL",
          categories,
          sortField: "COMPLETED_AT",
          sortDirection: "DESC",
          tag: tag ?? undefined,
          protocol: protocol ?? undefined,
        },
      },
      context: TAG_CONTEXT,
      // The TV app draws none of its figures.
      pause: tv,
    });
  const [{ data: systemInfo }] = useQuery<{
    systemInfo: { configuredStorage: StorageVolume[] };
  }>({ query: STORAGE_VOLUMES_QUERY, pause: tv });

  const [, redownloadJob] = useMutation(REDOWNLOAD_JOB_MUTATION);
  const [, reprocessJob] = useMutation(REPROCESS_JOB_MUTATION);
  const [, rerunPostProcessing] = useMutation(RERUN_POST_PROCESSING_MUTATION);
  const requestArchiveHistory = useArchiveHistory();

  const page = data?.historyPage;
  const pageRows = useMemo(() => page?.items ?? [], [page?.items]);
  const counts = page?.counts ?? NO_COUNTS;
  const totalCount = page?.totalCount ?? 0;
  const pageCount = Math.max(1, Math.ceil(totalCount / pageSize));

  // A filter that shrinks the set can leave the page index past the end.
  const clampedPage =
    page === undefined ? pageIndex : Math.min(pageIndex, pageCount - 1);
  if (clampedPage !== pageIndex) {
    setPageIndex(clampedPage);
  }

  // The rail counts the same history, so whatever made this page read again
  // (a drained delete, a bulk action) has changed its count too.
  const refresh = useCallback(() => {
    void reexecute({ requestPolicy: "network-only" });
    void reexecuteSample({ requestPolicy: "network-only" });
    refreshHistoryCount();
  }, [reexecute, reexecuteSample, refreshHistoryCount]);

  // Deletes run as background operations: rows handed to one stay on the page,
  // locked, until the last operation drains and the page is fetched again.
  const deletes = useHistoryDeletes({ rows: pageRows, onDrained: refresh });
  const refreshDeletes = deletes.refresh;
  const refreshLive = useCallback(() => {
    refresh();
    refreshDeletes();
  }, [refresh, refreshDeletes]);
  useHistoryLiveRefresh({
    refresh: refreshLive,
    deletesActive: deletes.active,
  });
  const rows = deletes.rows;
  useReturnToRow(tv && rows.length > 0);
  const lockedIds = useMemo(
    () =>
      new Set(
        rows.filter((row) => row.deleteOperation?.locked).map((row) => row.id),
      ),
    [rows],
  );
  if ([...picked].some((id) => lockedIds.has(id))) {
    setPicked(new Set([...picked].filter((id) => !lockedIds.has(id))));
  }

  const days = useMemo(() => groupByDay(t, rows), [rows, t]);

  const reset = (change: () => void) => {
    change();
    setPageIndex(0);
  };

  const sample = useMemo(
    () => sampleData?.historyPage?.items ?? [],
    [sampleData?.historyPage?.items],
  );
  const metrics = useMemo(() => {
    const today = sample.filter(
      (row) => (millis(row.completedAt) ?? 0) >= midnight,
    );
    const timed = (today.length > 0 ? today : sample).filter(
      (row) => elapsedMs(row) !== null,
    );
    const bytes = timed.reduce(
      (total, row) => total + (row.downloadedBytes || row.totalBytes),
      0,
    );
    const seconds =
      timed.reduce((total, row) => total + (elapsedMs(row) ?? 0), 0) / 1000;
    return {
      todayCount: today.length,
      todayBytes: today.reduce((total, row) => total + row.totalBytes, 0),
      rate: seconds > 0 ? bytes / seconds : 0,
      rateScope: today.length > 0 ? "today" : "recent",
      timedCount: timed.length,
      capped: sample.length >= SAMPLE_SIZE,
    };
  }, [midnight, sample]);

  // The counts come from the daemon, not from this page: history is paginated
  // on the server, so the rows on hand are neither the whole set to count nor
  // the whole set of categories to offer. Counting them here would both
  // understate every number and make the categories you are not looking at
  // disappear the moment you picked one.
  const facetItems = useMemo(
    () =>
      categoryFacets({
        configured,
        counts: page ? countsByFacet(page.categoryCounts) : undefined,
      }),
    [configured, page],
  );

  const protocolCounts = useMemo(() => {
    const count = (protocol: JobProtocol) =>
      page?.protocolCounts.find((entry) => entry.protocol === protocol)
        ?.count ?? 0;
    const torrents = count("TORRENT");
    const usenet = count("NZB");
    return { ALL: torrents + usenet, TORRENT: torrents, NZB: usenet };
  }, [page]);

  const volumes = systemInfo?.systemInfo?.configuredStorage ?? NO_VOLUMES;
  const mounts = storageMounts(volumes);
  const freeAcross = mounts.reduce(
    (total, mount) => total + (mount.capacity?.freeBytes ?? 0),
    0,
  );

  // A row already being deleted cannot be picked, so select-all passes over it.
  const selectable = rows.filter((row) => !lockedIds.has(row.id));
  const pickedOnPage = selectable.filter((row) => picked.has(row.id));
  const allPicked =
    selectable.length > 0 && pickedOnPage.length === selectable.length;

  const togglePicked = (id: number) => {
    setPicked((current) => {
      const next = new Set(current);
      if (next.has(id)) {
        next.delete(id);
      } else {
        next.add(id);
      }
      return next;
    });
  };

  // Select-all is scoped to the page you are looking at, both ways.
  const toggleAll = () => {
    setPicked((current) => {
      const next = new Set(current);
      for (const row of selectable) {
        if (allPicked) {
          next.delete(row.id);
        } else {
          next.add(row.id);
        }
      }
      return next;
    });
  };

  // The bulk actions and a row's own run this, with the picked ids or the row's.
  const runOnEntries = async (
    ids: readonly number[],
    kind: "requeued" | "rerun",
    run: (id: number) => Promise<{ error?: unknown }>,
  ) => {
    setBusy(true);
    const results = await Promise.all(ids.map((id) => run(id)));
    const failures = results.filter((result) => result.error).length;
    setBusy(false);
    const ran = new Set(ids);
    setPicked((current) => new Set([...current].filter((id) => !ran.has(id))));
    setReport(
      failures === 0
        ? countLabel(t, `next.completed.bulk.${kind}`, ids.length, {
            count: formatCount(ids.length),
          })
        : t(`next.completed.bulk.${kind}Partial`, {
            done: formatCount(ids.length - failures),
            total: formatCount(ids.length),
            refused: formatCount(failures),
          }),
    );
    refresh();
  };

  // The bulk delete and a row's own run this, with the picked ids or the row's.
  const deleteEntries = async (
    ids: readonly number[],
    deleteFiles: boolean,
  ) => {
    setDeleteError(null);
    const error = await deletes.accept([...ids], deleteFiles);
    if (error !== null) {
      setDeleteError(error);
      return;
    }
    setConfirmDelete(null);
    setReport(null);
    setPicked(
      (current) => new Set([...current].filter((id) => !ids.includes(id))),
    );
  };

  // An entry already archived is not offered for archiving again.
  const archivedIds = useMemo(
    () =>
      new Set(
        rows.filter((row) => row.archivedAt !== null).map((row) => row.id),
      ),
    [rows],
  );
  const archivableIds = [...picked].filter((id) => !archivedIds.has(id));

  // The bulk archive and a row's own run this, with the picked ids or the row's.
  const archiveEntries = async (ids: readonly number[]) => {
    setArchiveError(null);
    setBusy(true);
    const { results, refused } = await requestArchiveHistory(ids);
    setBusy(false);
    if (refused !== null && results.length === 0) {
      setArchiveError(refused);
      return;
    }
    setConfirmArchive(null);
    // Answered entries leave the selection; entries no call answered for
    // stay picked, so they can be sent again.
    const answered = new Set(results.map((result) => result.id));
    setPicked(
      (current) => new Set([...current].filter((id) => !answered.has(id))),
    );
    const summary = describeArchiveHistory(t, results, ids.length);
    setReport(refused === null ? summary : `${summary} · ${refused}`);
    refresh();
  };

  const actionsBusy = busy || deletes.accepting;

  const askDelete = (ids: number[], note: string) => {
    setDeleteError(null);
    setConfirmDelete({ ids, note });
  };
  const askArchive = (ids: number[], note: string) => {
    setArchiveError(null);
    setConfirmArchive({ ids, note });
  };
  const rerunScripts = (ids: readonly number[]) =>
    void runOnEntries(ids, "rerun", (id) => rerunPostProcessing({ jobId: id }));

  // What the bulk bar's buttons do, and the menu of the picked rows with them.
  const onPicked = {
    redownload: () => setRetry({ action: "redownload", ids: [...picked] }),
    reprocess: () => setRetry({ action: "reprocess", ids: [...picked] }),
    rerunScripts: () => rerunScripts([...picked]),
    archive: () =>
      askArchive(
        archivableIds,
        t("bulk.selected", { count: archivableIds.length }),
      ),
    delete: () =>
      askDelete([...picked], t("bulk.selected", { count: picked.size })),
  };

  // One set of actions, shown in the tab row where it fits and in its own bar where it does not.
  const retryActions = (
    <>
      <BulkButton
        icon="redownload"
        disabled={actionsBusy}
        onClick={onPicked.redownload}
      >
        {t("next.completed.redownload")}
      </BulkButton>
      <BulkButton
        icon="reprocess"
        disabled={actionsBusy}
        onClick={onPicked.reprocess}
      >
        {t("next.job.reprocess")}
      </BulkButton>
      {scripts ? (
        <BulkButton
          icon="postProcessing"
          disabled={actionsBusy}
          onClick={onPicked.rerunScripts}
        >
          {t("next.completed.rerunScripts")}
        </BulkButton>
      ) : null}
    </>
  );
  const bulkActions = (
    <>
      {retryActions}
      <BulkButton
        icon="remove"
        tone="danger"
        testId={jobIds.historyArchive}
        disabled={actionsBusy || archivableIds.length === 0}
        onClick={onPicked.archive}
      >
        {t("next.historyArchive.action")}
      </BulkButton>
      <BulkButton
        icon="remove"
        tone="danger"
        disabled={actionsBusy}
        onClick={onPicked.delete}
      >
        {t("action.delete")}
      </BulkButton>
    </>
  );

  const exportList = () => {
    const header = [
      "release",
      "outcome",
      "category",
      "size_bytes",
      "integrity_percent",
      "finished",
      "elapsed_seconds",
      "error",
    ];
    const lines = rows.map((row) => {
      const finished = millis(row.completedAt);
      const elapsed = elapsedMs(row);
      return [
        row.name,
        statusToken(row.status) === "failed" ? "failed" : "complete",
        row.category ?? "",
        row.totalBytes,
        (row.health / 10).toFixed(1),
        finished === null ? "" : new Date(finished).toISOString(),
        elapsed === null ? "" : Math.round(elapsed / 1000),
        row.error ?? "",
      ]
        .map(csvCell)
        .join(",");
    });
    const stamp = new Date().toISOString().slice(0, 10);
    void saveBlobAsDownload(
      new Blob([[header.join(","), ...lines].join("\n")], {
        type: "text/csv;charset=utf-8",
      }),
      `weaver-history-${stamp}.csv`,
    ).then(
      () =>
        setReport(
          countLabel(t, "next.completed.exported", rows.length, {
            count: formatCount(rows.length),
          }),
        ),
      (error: unknown) =>
        setReport(error instanceof Error ? error.message : String(error)),
    );
  };

  const rate = splitSpeed(metrics.rate);

  // A phone held sideways has the pager at the end of the list, not under it.
  const shortPhone = useShortPhone();
  // In the touch layout the list is cards under chips, and the pager ends it.
  const touch = useTouchLayout();
  const [phoneMenu, setPhoneMenu] = useState<"sort" | null>(null);
  const [selectionSheet, setSelectionSheet] = useState(false);
  const pagerAtEnd = touch || shortPhone;
  // Cards draw the pager only when the list can have pages.
  const pagerShown = !(touch && totalCount <= Math.min(...PAGE_SIZES));
  // The rows in the order they are drawn, for the job beside them on a tablet.
  const jobPanes = useJobPanes();
  const listedIds = useMemo(
    () =>
      jobPanes ? days.flatMap((day) => day.rows.map((row) => row.id)) : NO_IDS,
    [jobPanes, days],
  );
  // Rows that came, not a failed answer, say which jobs are listed.
  const pane = useJobPane(
    listedIds,
    !fetching && data !== undefined && pageError === undefined,
  );

  const contextMenu = useContextMenu();
  const openRowMenu = (id: number, at: MenuPoint) => {
    const row = rows.find((entry) => entry.id === id);
    if (row === undefined) return;
    const labels: HistoryMenuLabels = {
      open: t("next.menu.open"),
      redownload: t("next.completed.redownload"),
      reprocess: t("next.job.reprocess"),
      rerunScripts: t("next.completed.rerunScripts"),
      copyName: t("next.menu.copyName"),
      archive: t("next.historyArchive.action"),
      delete: t("action.delete"),
    };
    // A picked row among others stands for all of them; any other row for itself.
    if (picked.size > 1 && picked.has(id)) {
      contextMenu.open({
        at,
        label: t("bulk.selected", { count: picked.size }),
        heading: t("bulk.selected", { count: picked.size }),
        entries: historySelectionMenu(
          { archives: archivableIds.length > 0, scripts, busy: actionsBusy },
          labels,
          onPicked,
        ),
      });
      return;
    }
    const name = formatJobReleaseName(row);
    contextMenu.open({
      at,
      label: t("next.menu.actionsFor", { name }),
      heading: name,
      entries: historyRowMenu(
        {
          locked: lockedIds.has(id),
          usenet: (row.protocol ?? "NZB") === "NZB",
          archives: rowArchives(row),
          deletes: rowDeletes(row),
          scripts,
          busy: actionsBusy,
        },
        labels,
        {
          open: () => (touch ? pane.open(id) : void navigate(`/jobs/${id}`)),
          redownload: () => setRetry({ action: "redownload", ids: [id] }),
          reprocess: () => setRetry({ action: "reprocess", ids: [id] }),
          rerunScripts: () => rerunScripts([id]),
          copyName: () =>
            void copyText(name).then((taken) =>
              setReport(
                t(taken ? "next.menu.nameCopied" : "next.menu.copyFailed"),
              ),
            ),
          archive: () => askArchive([id], name),
          delete: () => askDelete([id], name),
        },
      ),
    });
  };
  // The cards reach the menu through this, so they keep one handler while the
  // rows and the ticks under it move.
  const openRowMenuRef = useRef(openRowMenu);
  useLayoutEffect(() => {
    openRowMenuRef.current = openRowMenu;
  });
  const onCardMenu = useCallback(
    (id: number, at: MenuPoint) => openRowMenuRef.current(id, at),
    [],
  );
  const tabs = [
    { id: "all" as const, label: t("history.filterAll"), count: counts.all },
    {
      id: "success" as const,
      label: t("next.completed.complete"),
      count: counts.success,
    },
    {
      id: "failure" as const,
      label: t("status.failed"),
      count: counts.failure,
    },
  ];
  const sinceNote =
    since === null
      ? null
      : t("next.completed.since", { time: formatClock(since * 1000) });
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
      total={totalCount}
    />
  );

  if (tv) {
    return (
      <NextShell
        title={t("next.nav.history")}
        beforeContent={
          <TvTabs
            testId="history"
            tabs={tabs}
            active={tab}
            onSelect={(next) => reset(() => setTab(next))}
          />
        }
        afterContent={
          <TvPager
            pageIndex={clampedPage}
            pageCount={pageCount}
            pageSize={pageSize}
            total={totalCount}
            onPage={setPageIndex}
          />
        }
        statusNote={report ?? undefined}
        statusNoteId={reportId}
      >
        <TvList>
          {rows.length === 0 ? (
            <TvEmpty>
              {/* "nothing finished yet" is written to follow a figure. */}
              <p className="first-letter:uppercase">
                {pageError?.message ??
                  t(
                    fetching
                      ? "next.common.loading"
                      : counts.all === 0
                        ? "next.completed.nothingFinished"
                        : "next.downloads.noMatchTitle",
                  )}
              </p>
            </TvEmpty>
          ) : (
            rows.map((row) => (
              <TvHistoryLine key={row.id} row={row} onSelect={openLine} />
            ))
          )}
        </TvList>
      </NextShell>
    );
  }

  return (
    <NextShell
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
      title={t("next.nav.history")}
      phoneBar={
        picked.size > 0 ? (
          <PhoneTopBar
            overflow={false}
            actions={
              <>
                <PhoneIconButton
                  icon="archive"
                  label={t("next.historyArchive.action")}
                  tone="danger"
                  disabled={actionsBusy || archivableIds.length === 0}
                  testId={jobIds.historyArchive}
                  onClick={onPicked.archive}
                />
                <PhoneIconButton
                  icon="remove"
                  label={t("action.delete")}
                  tone="danger"
                  disabled={actionsBusy}
                  onClick={onPicked.delete}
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
                onClick={() => setPicked(new Set())}
              />
              <PhoneSelectedCount
                label={t("bulk.selected", { count: picked.size })}
                count={picked.size}
              />
            </div>
          </PhoneTopBar>
        ) : undefined
      }
      note={countLabel(t, "next.completed.kept", counts.all, {
        count: formatCount(counts.all),
      })}
      // On a phone the list gets the screen; filter and export wait in the panel.
      controlsFlyout={{
        flag: query !== "" ? "accent" : undefined,
        content: (close) => (
          <PhonePanel>
            <PhoneSearch
              label={t("next.completed.filterLabel")}
              placeholder={t("next.completed.filterPlaceholder")}
              value={query}
              onChange={setQuery}
              onDone={close}
            />
            <PhoneRow
              icon="downloadFile"
              label={t("next.completed.export")}
              disabled={rows.length === 0}
              onClick={() => {
                close();
                exportList();
              }}
            />
          </PhonePanel>
        ),
      }}
      controls={
        <>
          <TextField
            label={t("next.completed.filterLabel")}
            placeholder={t("next.completed.filterPlaceholder")}
            mono={false}
            value={query}
            onChange={setQuery}
            className="w-[118px] min-w-[80px] sm:w-[172px] sm:min-w-[96px]"
          />
          <SecondaryButton
            icon="downloadFile"
            onClick={exportList}
            disabled={rows.length === 0}
          >
            {t("next.completed.export")}
          </SecondaryButton>
        </>
      }
      railMiddle={
        <>
          {torrentsOn ? (
            <ProtocolFilterBlock
              counts={protocolCounts}
              selected={protocol}
              onSelect={(facet) => reset(() => setProtocol(facet))}
            />
          ) : null}
          <CategoryListBlock
            items={facetItems}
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
      railFooter={
        <RailBlock eyebrow={t("next.completed.storage")}>
          <StorageMounts volumes={volumes} layout="stack" />
        </RailBlock>
      }
      beforeContent={
        <>
          {/* The day's figures give way to the list on a touch screen. */}
          <MetricStrip className="wv-summary wv-touch:hidden">
            <MetricCell
              variant="strip"
              eyebrow={t("next.day.today")}
              value={
                metrics.capped && metrics.todayCount >= SAMPLE_SIZE
                  ? `${SAMPLE_SIZE}+`
                  : formatCount(metrics.todayCount)
              }
              unit={countLabel(
                t,
                "next.completed.jobsUnit",
                metrics.todayCount,
              )}
              note={t("next.completed.downloaded", {
                size: formatSize(metrics.todayBytes),
              })}
            />
            <MetricCell
              variant="strip"
              eyebrow={t("next.completed.complete")}
              value={formatCount(counts.success)}
              unit={t("next.completed.ofTotal", {
                total: formatCount(counts.all),
              })}
            />
            <MetricCell
              variant="strip"
              eyebrow={t("status.failed")}
              value={formatCount(counts.failure)}
              unit={t("next.completed.ofTotal", {
                total: formatCount(counts.all),
              })}
              valueClassName={counts.failure > 0 ? "text-wv-error" : undefined}
            />
            <MetricCell
              variant="strip"
              eyebrow={t("next.completed.avgThroughput")}
              value={metrics.rate > 0 ? rate.value : EM_DASH}
              unit={metrics.rate > 0 ? rate.unit : undefined}
              note={
                metrics.rate <= 0
                  ? t("next.completed.nothingFinished")
                  : metrics.rateScope === "today"
                    ? t("next.completed.rateToday")
                    : countLabel(
                        t,
                        "next.completed.rateRecent",
                        metrics.timedCount,
                      )
              }
            />
          </MetricStrip>

          {touch ? null : (
            <>
              <Tabs
                tabs={tabs}
                active={tab}
                onSelect={(next) => reset(() => setTab(next))}
                center={
                  picked.size === 0 ? undefined : (
                    <BulkCluster
                      count={picked.size}
                      onClear={() => setPicked(new Set())}
                    >
                      {bulkActions}
                    </BulkCluster>
                  )
                }
                right={
                  <div className="relative flex items-center gap-4">
                    {since === null ? null : (
                      <span className="flex items-center gap-2 font-wv-mono text-[11px] text-wv-secondary">
                        {t("next.completed.since", {
                          time: formatClock(since * 1000),
                        })}
                        <button
                          type="button"
                          onClick={clearSince}
                          className="cursor-pointer text-wv-muted hover:text-wv-fg"
                        >
                          {t("next.completed.showAll")}
                        </button>
                      </span>
                    )}
                    <button
                      type="button"
                      data-wv-menu-trigger=""
                      aria-haspopup="menu"
                      aria-expanded={sortOpen}
                      onClick={() => setSortOpen((previous) => !previous)}
                      className="flex cursor-pointer items-center gap-[7px] font-wv-mono text-[11px] text-wv-muted hover:text-wv-fg"
                    >
                      {t(sortOption.label)}
                      <Icon
                        name="dropdown"
                        size={12}
                        className="text-wv-disabled"
                      />
                    </button>
                    <Menu
                      open={sortOpen}
                      onDismiss={() => setSortOpen(false)}
                      label={t("next.completed.sortMenu")}
                      className="top-[26px] right-0 w-[196px]"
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
              {picked.size === 0 ? null : (
                <BulkBar
                  count={picked.size}
                  onClear={() => setPicked(new Set())}
                  className="xl:hidden"
                >
                  {bulkActions}
                </BulkBar>
              )}

              <GridHeader
                columns={COLUMNS}
                cells={[
                  <CheckBox
                    key="all"
                    label={t("next.completed.selectPage")}
                    checked={allPicked}
                    onChange={toggleAll}
                    className="wv-hit [--wv-hit-b:8px] [--wv-hit-t:8px]"
                  />,
                  t("next.completed.release"),
                  t("next.completed.outcome"),
                  <span key="size" className="block text-right">
                    {t("table.size")}
                  </span>,
                  <span key="done" className="block text-right">
                    {t("next.completed.done")}
                  </span>,
                  "",
                  "",
                ]}
                cellClassNames={[
                  undefined,
                  undefined,
                  undefined,
                  "hidden sm:block",
                  "hidden lg:block",
                ]}
              />
            </>
          )}
        </>
      }
      afterContent={pagerAtEnd ? undefined : pager}
      statusNoteId={reportId}
      statusNote={
        deletes.active
          ? describeDeleteProgress(t, deletes.progress)
          : (report ?? undefined)
      }
      statusRight={
        mounts.length === 0
          ? undefined
          : mounts.length === 1
            ? t("next.completed.freeOn", {
                size: formatSize(freeAcross),
                volume: mounts[0].label,
              })
            : t("next.completed.freeAcross", {
                size: formatSize(freeAcross),
                count: mounts.length,
              })
      }
    >
      <div
        className={cn(
          "flex min-h-0 flex-1 flex-col overflow-y-auto",
          touch ? "gap-2 px-3 pb-4" : "bg-wv-list",
        )}
      >
        <HoldStrip />
        {touch ? (
          <PhoneChips
            name="history"
            tabs={tabs}
            active={tab}
            onSelect={(next) => reset(() => setTab(next))}
            lead={
              sinceNote === null ? null : (
                <button
                  type="button"
                  aria-label={`${sinceNote}, ${t("next.completed.showAll")}`}
                  onClick={clearSince}
                  className={cn(CHIP_IDLE, "text-wv-fg")}
                >
                  {sinceNote}
                  <Icon name="close" size={14} className="text-wv-muted" />
                </button>
              )
            }
            sort={
              <PhoneSortChip
                open={phoneMenu === "sort"}
                onOpen={(open) => setPhoneMenu(open ? "sort" : null)}
                label={t(sortOption.label)}
                menuLabel={t("next.completed.sortMenu")}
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
        {rows.length === 0 ? (
          <EmptyState
            loading={fetching}
            title={
              fetching
                ? t("next.common.loading")
                : t("next.downloads.noMatchTitle")
            }
            body={
              fetching
                ? t("next.completed.loadingBody")
                : t("next.completed.noMatchBody")
            }
          />
        ) : (
          days.map((day) =>
            touch ? (
              <section key={day.key} className="flex flex-none flex-col gap-2">
                <div className="-mx-3">
                  <GroupHeading
                    aside={`${countLabel(t, "next.completed.items", day.rows.length)} · ${t("next.completed.dayTotal", { size: formatSize(day.bytes) })}`}
                  >
                    {day.label}
                  </GroupHeading>
                </div>
                {day.rows.map((row) => (
                  <HistoryCard
                    key={row.id}
                    row={row}
                    picked={picked.has(row.id)}
                    open={pane.openId === row.id}
                    selecting={picked.size > 0}
                    locked={lockedIds.has(row.id)}
                    onPick={togglePicked}
                    onOpen={pane.open}
                    onMenu={onCardMenu}
                  />
                ))}
              </section>
            ) : (
              <section key={day.key} className="flex flex-none flex-col">
                <SectionHeader
                  label={day.label}
                  count={countLabel(t, "next.completed.items", day.rows.length)}
                  note={t("next.completed.dayTotal", {
                    size: formatSize(day.bytes),
                  })}
                />
                {day.rows.map((row) => {
                  const token = statusToken(row.status);
                  const failed = token === "failed";
                  const operation = rowOperationKind(row.deleteOperation);
                  const pending =
                    operation === "deleting" || operation === "archiving";
                  const archiveFailed =
                    operation === "archiveFailed" && row.deleteOperation
                      ? describeFailedArchive(t, row.deleteOperation)
                      : null;
                  const locked = lockedIds.has(row.id);
                  const finished = millis(row.completedAt);
                  const elapsed = elapsedMs(row);
                  return (
                    <GridRow
                      key={row.id}
                      testId={testIds.historyRow(row.id)}
                      columns={COLUMNS}
                      selected={picked.has(row.id)}
                      onClick={() => navigate(`/jobs/${row.id}`)}
                      onMenu={(at) => openRowMenu(row.id, at)}
                      title={[
                        formatJobReleaseName(row),
                        jobFailureText(t, row),
                        archiveFailed,
                      ]
                        .filter(Boolean)
                        .join("\n")}
                      className={cn(
                        "border-b border-wv-hairline px-4 sm:px-[22px] py-[11px]",
                        locked && "opacity-60",
                      )}
                    >
                      <CheckBox
                        label={t("next.common.selectItem", {
                          name: formatJobReleaseName(row),
                        })}
                        checked={picked.has(row.id)}
                        disabled={locked}
                        onChange={() => togglePicked(row.id)}
                        className="wv-hit"
                      />
                      <div className="flex min-w-0 items-center gap-[7px]">
                        <ProtocolTag protocol={row.protocol} />
                        <div className="min-w-0 truncate font-wv-mono text-[12.5px] text-wv-fg">
                          {formatJobReleaseName(row)}
                          {row.hasPassword ? (
                            <Icon
                              name="lock"
                              size={11}
                              className="ml-[6px] inline-block align-[-1px] text-wv-muted"
                            />
                          ) : null}
                          {row.archivedAt !== null ? (
                            <span
                              data-testid={jobIds.historyArchived(row.id)}
                              className="ml-[8px] font-wv-mono text-[10.5px] tracking-[0.06em] text-wv-faint uppercase"
                            >
                              {t("next.historyArchive.mark")}
                            </span>
                          ) : archiveFailed !== null ? (
                            <span className="ml-[8px] font-wv-mono text-[10.5px] tracking-[0.06em] text-wv-error-text uppercase">
                              {archiveFailed}
                            </span>
                          ) : null}
                        </div>
                        <TagChips
                          tags={row.tags}
                          className="flex-none flex-nowrap"
                        />
                      </div>
                      <div className="flex min-w-0 items-center gap-[7px]">
                        <Square
                          color={pending ? WV.idle : failed ? WV.error : WV.ok}
                        />
                        <span className="truncate text-[12.5px] text-wv-secondary">
                          {operation === "deleting"
                            ? t("next.completed.deleting")
                            : operation === "archiving"
                              ? t("next.historyArchive.pending")
                              : token === "completed"
                                ? t("next.completed.complete")
                                : failed
                                  ? t("status.failed")
                                  : statusLabel(row.status)}
                        </span>
                      </div>
                      <div className="hidden text-right font-wv-mono text-[12.5px] text-wv-secondary sm:block">
                        {formatSize(row.totalBytes)}
                      </div>
                      <div className="hidden min-w-0 flex-col items-end gap-1 lg:flex">
                        <span className="font-wv-mono text-[11.5px] whitespace-nowrap text-wv-secondary">
                          {formatClock(finished)}
                        </span>
                        <span className="font-wv-mono text-[10.5px] whitespace-nowrap text-wv-faint">
                          {elapsed === null
                            ? EM_DASH
                            : t("next.completed.took", {
                                span: formatElapsed(elapsed),
                              })}
                        </span>
                      </div>
                      <div className="flex items-center justify-end gap-0.5">
                        {rowArchives(row) ? (
                          <RowIconButton
                            icon="archive"
                            label={t("next.historyArchive.action")}
                            danger
                            disabled={actionsBusy}
                            testId={jobIds.historyRowArchive(row.id)}
                            onClick={() =>
                              askArchive([row.id], formatJobReleaseName(row))
                            }
                          />
                        ) : null}
                        {rowDeletes(row) ? (
                          <RowIconButton
                            icon="remove"
                            label={t("action.delete")}
                            danger
                            disabled={actionsBusy}
                            testId={jobIds.historyRowDelete(row.id)}
                            onClick={() =>
                              askDelete([row.id], formatJobReleaseName(row))
                            }
                          />
                        ) : null}
                      </div>
                      <div className="flex justify-end text-wv-dim">
                        <Icon name="open" size={14} />
                      </div>
                    </GridRow>
                  );
                })}
              </section>
            ),
          )
        )}
        {pagerAtEnd && pagerShown ? (
          <div className={cn("mt-auto flex-none", touch && "-mx-3")}>
            {pager}
          </div>
        ) : null}
      </div>

      {touch ? (
        <Dialog
          open={selectionSheet}
          title={t("bulk.selected", { count: picked.size })}
          onDismiss={() => setSelectionSheet(false)}
        >
          <div
            className="flex flex-col gap-2 px-4 pb-3 [&_button]:w-full [&_button]:justify-start"
            onClick={(event) => {
              if ((event.target as HTMLElement).closest("button"))
                setSelectionSheet(false);
            }}
          >
            <BulkButton
              icon="ticked"
              disabled={selectable.length === 0 || allPicked}
              onClick={toggleAll}
            >
              {t("next.completed.selectPage")}
            </BulkButton>
            {retryActions}
          </div>
        </Dialog>
      ) : null}

      {retry ? (
        <ArchivePasswordDialog
          title={t(
            retry.action === "redownload"
              ? "next.completed.redownload"
              : "next.job.reprocess",
          )}
          busy={actionsBusy}
          onDismiss={() => setRetry(null)}
          onConfirm={(password) => {
            setRetry(null);
            // An entry handed to a delete or an archive meanwhile is left out.
            void runOnEntries(
              retry.ids.filter((id) => !lockedIds.has(id)),
              "requeued",
              (id) =>
                retry.action === "redownload"
                  ? redownloadJob({ id, password })
                  : reprocessJob({ id, password }),
            );
          }}
        />
      ) : null}
      <ConfirmDialog
        open={confirmDelete !== null}
        title={t("action.delete")}
        note={confirmDelete?.note}
        busy={actionsBusy}
        body={
          <>
            {t("next.completed.deleteBody")}
            {deleteError === null ? null : (
              <span className="mt-3 block text-wv-error-text">
                {deleteError}
              </span>
            )}
          </>
        }
        alternative={{
          label: t("next.job.deleteSaveFiles"),
          onConfirm: () => void deleteEntries(confirmDelete?.ids ?? [], false),
        }}
        confirmLabel={t("action.delete")}
        onConfirm={() => void deleteEntries(confirmDelete?.ids ?? [], true)}
        onDismiss={() => setConfirmDelete(null)}
      />
      <ConfirmDialog
        open={confirmArchive !== null}
        testId={testIds.dialog("archiveHistory")}
        title={t("next.historyArchive.title")}
        note={confirmArchive?.note}
        busy={actionsBusy}
        body={
          <>
            {confirmArchive?.ids.length === 1
              ? t("next.historyArchive.jobBody")
              : t("next.historyArchive.body")}
            {archiveError === null ? null : (
              <span className="mt-3 block text-wv-error-text">
                {archiveError}
              </span>
            )}
          </>
        }
        confirmLabel={t("next.historyArchive.action")}
        onConfirm={() => void archiveEntries(confirmArchive?.ids ?? [])}
        onDismiss={() => setConfirmArchive(null)}
      />
      {contextMenu.menu}
    </NextShell>
  );
}

/** One finished job in the TV app: its name, how it ended, its size and when. */
const TvHistoryLine = memo(function TvHistoryLine({
  row,
  onSelect,
}: {
  row: HistoryRow;
  onSelect: (id: number) => void;
}) {
  const t = useTranslate();
  const statusLabel = useStatusLabel();
  const name = formatJobReleaseName(row);
  const token = statusToken(row.status);
  const operation = rowOperationKind(row.deleteOperation);
  const pending = operation === "deleting" || operation === "archiving";
  const label =
    operation === "deleting"
      ? t("next.completed.deleting")
      : operation === "archiving"
        ? t("next.historyArchive.pending")
        : token === "completed"
          ? t("next.completed.complete")
          : token === "failed"
            ? t("status.failed")
            : statusLabel(row.status);
  return (
    <TvLine
      testId={testIds.historyRow(row.id)}
      className="h-15 text-[length:calc(var(--spacing)*4.5)]"
      aria-label={`${name}, ${label}`}
      onSelect={() => onSelect(row.id)}
    >
      <span className="min-w-0 flex-1 truncate text-wv-strong">{name}</span>
      <span
        className="w-32 flex-none truncate text-right font-semibold"
        style={{ color: pending ? WV.idle : statusColor(row.status) }}
      >
        {label}
      </span>
      <span className="w-23 flex-none text-right text-[length:calc(var(--spacing)*3.75)] whitespace-nowrap text-wv-muted">
        {formatSize(row.totalBytes)}
      </span>
      <span className="w-33 flex-none text-right text-[length:calc(var(--spacing)*3.75)] whitespace-nowrap text-wv-muted">
        {formatWhen(millis(row.completedAt))}
      </span>
    </TvLine>
  );
});

/**
 * One finished job at phone width: its name, its outcome with its size and
 * finish time, and the reason a failure gave.
 *
 * A tap opens the job. Pressing and holding picks the card, and while any
 * card is picked a tap picks or unpicks instead. The checkbox takes the
 * right end while selecting; otherwise it stays in the page for a keyboard
 * or screen reader, out of sight until it takes focus.
 */
const HistoryCard = memo(function HistoryCard({
  row,
  picked,
  open,
  selecting,
  locked,
  onPick,
  onOpen,
  onMenu,
}: {
  row: HistoryRow;
  picked: boolean;
  /** The job open beside the list on a tablet. */
  open: boolean;
  selecting: boolean;
  /** Handed to a delete or an archive: shown, not picked. */
  locked: boolean;
  onPick: (id: number) => void;
  onOpen: (id: number) => void;
  /** A mouse's right click on the card. */
  onMenu: (id: number, at: MenuPoint) => void;
}) {
  const t = useTranslate();
  const statusLabel = useStatusLabel();
  const touch = useHoldToPick({
    id: row.id,
    selecting,
    onPick: locked ? noPick : onPick,
    onOpen,
    onMenu,
  });
  const name = formatJobReleaseName(row);
  const token = statusToken(row.status);
  const failed = token === "failed";
  const operation = rowOperationKind(row.deleteOperation);
  const pending = operation === "deleting" || operation === "archiving";
  const archiveFailed =
    operation === "archiveFailed" && row.deleteOperation
      ? describeFailedArchive(t, row.deleteOperation)
      : null;
  const failure = failed ? jobFailureText(t, row) : null;
  const elapsed = elapsedMs(row);
  return (
    <div
      data-testid={testIds.historyRow(row.id)}
      aria-current={open ? "true" : undefined}
      {...touch}
      className={cn(
        "flex flex-none cursor-pointer items-center gap-1 rounded-wv-card py-[14px] pr-1 pl-4 select-none [-webkit-touch-callout:none]",
        picked || open
          ? "bg-wv-card-picked shadow-[inset_0_0_0_1.5px_var(--color-wv-chosen-line)]"
          : "bg-wv-card",
        locked && "opacity-60",
      )}
    >
      <div className="flex min-w-0 flex-1 flex-col gap-[6px]">
        <div className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1">
          <span className="line-clamp-2 min-w-0 text-[15px] leading-[21px] font-medium tracking-[-0.005em] [overflow-wrap:anywhere] text-wv-fg">
            {name}
            {row.hasPassword ? (
              <Icon
                name="lock"
                size={13}
                className="ml-[6px] inline-block align-[-1px] text-wv-muted"
              />
            ) : null}
          </span>
          <TagChips tags={row.tags} />
        </div>
        <div className="flex min-w-0 items-center gap-[9px] text-[13px] leading-[18px] whitespace-nowrap text-wv-secondary">
          <ProtocolTag protocol={row.protocol} />
          <Square
            color={pending ? WV.idle : failed ? WV.error : WV.ok}
            size={8}
          />
          <span className="min-w-0 truncate">
            {operation === "deleting"
              ? t("next.completed.deleting")
              : operation === "archiving"
                ? t("next.historyArchive.pending")
                : token === "completed"
                  ? t("next.completed.complete")
                  : failed
                    ? t("status.failed")
                    : statusLabel(row.status)}
          </span>
          <span className="ml-auto flex-none font-wv-mono text-[12.5px] text-wv-muted">
            {[
              formatSize(row.totalBytes),
              formatClock(millis(row.completedAt)),
              // A run that rounds to no time says nothing on a card.
              elapsed === null || elapsed < 500 ? null : formatElapsed(elapsed),
            ]
              .filter((part) => part !== null)
              .join(" · ")}
          </span>
        </div>
        {row.archivedAt !== null ? (
          <span
            data-testid={jobIds.historyArchived(row.id)}
            className="font-wv-mono text-[11px] tracking-[0.06em] text-wv-faint uppercase"
          >
            {t("next.historyArchive.mark")}
          </span>
        ) : archiveFailed !== null ? (
          <span className="text-[12.5px] leading-[18px] text-wv-error-text">
            {archiveFailed}
          </span>
        ) : null}
        {failure ? (
          <span className="line-clamp-2 text-[12.5px] leading-[18px] [overflow-wrap:anywhere] text-wv-error-text">
            {failure}
          </span>
        ) : null}
      </div>
      <span
        onPointerDown={(event) => {
          // A right click here is still the card's.
          if (event.button === 0) event.stopPropagation();
        }}
        onClick={(event) => event.stopPropagation()}
        className={cn(
          "flex flex-none items-center justify-center",
          selecting
            ? "size-12"
            : "sr-only has-[:focus-visible]:not-sr-only has-[:focus-visible]:size-12",
        )}
      >
        <CheckBox
          label={t("next.common.selectItem", { name })}
          checked={picked}
          disabled={locked}
          onChange={() => onPick(row.id)}
          className="wv-hit"
        />
      </span>
      {selecting ? null : (
        <span
          aria-hidden="true"
          className="flex size-11 flex-none items-center justify-center text-wv-dim"
        >
          <Icon name="open" size={18} />
        </span>
      )}
    </div>
  );
});

function noPick() {}
