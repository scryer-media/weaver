// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { PostingErrorCode } from "./codes";
import {
  useCallback,
  useEffect,
  useMemo,
  useState,
  type KeyboardEvent,
  type ReactNode,
} from "react";
import { useSearchParams } from "react-router";
import { useQuery } from "urql";
import { UPLOAD_JOBS_QUERY } from "@/graphql/posting";
import { useTranslate } from "@/lib/context/translate-context";
import { postingIds } from "@/next/testids";
import { EmptyState, SectionHeader } from "../../components/chrome";
import {
  formatEtaFromRemainingBytes,
  useStableEtaSpeed,
} from "@/lib/hooks/use-stable-queue-eta";
import { SecondaryButton, Select } from "../../components/controls";
import { Bar } from "../../components/chrome";
import { Tabs } from "../../components/Tabs";
import { Card, RecordCard, RecordStatus } from "../../components/cards";
import { Cell, GridHeader, GridRow } from "../../components/rows";
import { useTouchLayout } from "../../components/use-touch-layout";
import { WV } from "../../data/palette";
import { formatSize } from "../../data/format";
import { chainedAfters } from "../../data/list-pages";
import {
  POSTING_PAGE_SIZE,
  UPLOAD_FILTERS,
  uploadFilterQuery,
  uploadStatusKey,
  type UploadFilter,
  type UploadJobStatus,
  type UploadKind,
  UPLOAD_JOB_PARAM,
} from "./data";
import { createRefreshFanout, type RefreshFanout } from "./upload-refresh";
import { postingRefusal } from "./refusal";
import { useUploadRefresh } from "./use-upload-refresh";

/** How often a shown page is read again, while a run is under way and the tab is visible. */
export const POSTING_LIST_REFRESH_MS = 3_000;

interface PostingJobRow {
  id: number;
  kind: UploadKind;
  name: string;
  status: UploadJobStatus;
  createdAt: string | null;
  totalBytes: number;
  totalArticles: number;
  postedArticles: number;
  errorCode: PostingErrorCode | null;
  progress: {
    phase: UploadJobStatus;
    postedArticles: number;
    hashedPieces: number | null;
  } | null;
  torrent: { totalPieces: number } | null;
}

/**
 * How far a job has come, in its own units: posted of all articles for a
 * Usenet post, hashed of all pieces for a torrent while it hashes. A torrent
 * job that is not hashing has made all of its pieces or none.
 */
function progressUnits(job: PostingJobRow): { done: number; total: number } {
  if (job.kind === "TORRENT") {
    const total = job.torrent?.totalPieces ?? 0;
    const hashed = job.progress?.hashedPieces;
    return {
      done: hashed ?? (job.status === "CREATED" ? total : 0),
      total,
    };
  }
  return {
    done: job.progress?.postedArticles ?? job.postedArticles,
    total: job.totalArticles,
  };
}

/** The statuses in which a job's units move. */
const MOVING: ReadonlySet<UploadJobStatus> = new Set(["PREPARING", "POSTING"]);

/**
 * A job's bar, percentage and time left. The time left eases as the
 * download queue's does: the same estimator, fed this job's units.
 */
function useUploadProgress(job: PostingJobRow, status: UploadJobStatus) {
  const { done, total } = progressUnits(job);
  const finished = status === "POSTED" || status === "CREATED";
  const percent = finished ? 100 : total > 0 ? (done / total) * 100 : 0;
  const moving = MOVING.has(status) && total > 0 && done < total;
  const speed = useStableEtaSpeed(
    moving
      ? [
          {
            id: job.id,
            status: "DOWNLOADING",
            totalBytes: total,
            downloadedBytes: done,
            remainingBytes: total - done,
          },
        ]
      : [],
    0,
    { paused: !moving, speedLimit: 0 },
  );
  const eta =
    moving && speed > 0
      ? formatEtaFromRemainingBytes(total - done, speed)
      : null;
  return { percent, eta };
}

function ProgressBar({ percent, color }: { percent: number; color: string }) {
  return (
    <span className="flex min-w-0 flex-1 items-center gap-3">
      <Bar
        percent={percent}
        color={color}
        height={10}
        className="min-w-0 flex-1"
      />
      <span
        data-testid={postingIds.rowPercent}
        className="w-[34px] flex-none font-wv-mono text-[11.5px] text-wv-muted"
      >
        {Math.floor(percent)}%
      </span>
    </span>
  );
}

/** One upload job, as a grid row or, on touch, a card. */
function PostingJobEntry({
  job,
  touch,
}: {
  job: PostingJobRow;
  touch: boolean;
}) {
  const t = useTranslate();
  const [params, setParams] = useSearchParams();
  const selected = params.get(UPLOAD_JOB_PARAM) === String(job.id);
  const status = job.progress?.phase ?? job.status;
  const { percent, eta } = useUploadProgress(job, status);
  const color = STATUS_COLOR[status] ?? WV.idle;
  // A second click on the open row closes its inspector.
  const open = () =>
    setParams((current) => {
      const next = new URLSearchParams(current);
      if (selected) next.delete(UPLOAD_JOB_PARAM);
      else next.set(UPLOAD_JOB_PARAM, String(job.id));
      return next;
    });
  if (touch) {
    return (
      <RecordCard
        opens
        model={{
          name: job.name,
          mark: "next",
          status: (
            <RecordStatus color={color}>
              <span data-testid={postingIds.rowStatus(status)}>
                {t(uploadStatusKey(job.kind, status))}
              </span>
            </RecordStatus>
          ),
          lines: [
            <ProgressBar key="bar" percent={percent} color={color} />,
            <span key="facts">
              {[
                t(`next.posting.kind.${job.kind}`),
                eta,
                formatSize(job.totalBytes),
              ]
                .filter(Boolean)
                .join(" · ")}
            </span>,
          ],
        }}
        rowProps={{
          role: "button",
          tabIndex: 0,
          "data-testid": postingIds.row(job.id),
          onClick: open,
          onKeyDown: (event: KeyboardEvent) => {
            if (event.key === "Enter" || event.key === " ") {
              event.preventDefault();
              open();
            }
          },
        }}
      />
    );
  }
  return (
    <GridRow
      columns={COLUMNS}
      selected={selected}
      onClick={open}
      className="h-10 border-b border-wv-hairline px-4 sm:px-[22px]"
      testId={postingIds.row(job.id)}
    >
      <Cell title={job.name}>{job.name}</Cell>
      <Cell mono>{t(`next.posting.kind.${job.kind}`)}</Cell>
      <Cell mono testId={postingIds.rowStatus(status)}>
        {t(uploadStatusKey(job.kind, status))}
      </Cell>
      <Cell>
        <ProgressBar percent={percent} color={color} />
      </Cell>
      <Cell mono testId={postingIds.rowEta}>
        {eta ?? ""}
      </Cell>
      <Cell mono>{formatSize(job.totalBytes)}</Cell>
    </GridRow>
  );
}

interface PostingJobsData {
  uploadJobs: { items: PostingJobRow[]; nextAfter: number | null };
}

const COLUMNS = "minmax(0, 1.6fr) 90px 120px minmax(160px, 1fr) 100px 100px";

/** The colour of a job's status square on a touch card. */
const STATUS_COLOR: Record<UploadJobStatus, string> = {
  QUEUED: WV.idle,
  PREPARING: WV.info,
  POSTING: WV.accent,
  CHECKING: WV.info,
  PAUSED: WV.idle,
  HELD: WV.warn,
  POSTED: WV.accent,
  CREATED: WV.accent,
  FAILED: WV.error,
  CANCELLED: WV.idle,
};

/** One page of upload jobs: read when it opens, then whenever the list refreshes. */
function PostingJobsPage({
  index,
  after,
  status,
  last,
  onMore,
  onNext,
  refresh,
  emptyAction,
}: {
  /** The page's place in the list, from 0. */
  index: number;
  after: number | null;
  status: UploadFilter | null;
  /** The newest page loaded so far: it offers the next. */
  last: boolean;
  onMore: () => void;
  /** Where the page after this one starts, each time this page is read. */
  onNext: (index: number, after: number | null) => void;
  /** The list's one refresh; this page reads again each time it runs. */
  refresh: RefreshFanout;
  /** What the empty list offers to start one. */
  emptyAction?: ReactNode;
}) {
  const t = useTranslate();
  const touch = useTouchLayout();
  const [{ data, fetching, error }, reexecute] = useQuery<PostingJobsData>({
    query: UPLOAD_JOBS_QUERY,
    variables: {
      first: POSTING_PAGE_SIZE,
      after,
      ...uploadFilterQuery(status),
    },
    // A cached page is shown at once and read again as the section opens.
    requestPolicy: "cache-and-network",
  });
  useEffect(
    () => refresh.add(() => reexecute({ requestPolicy: "network-only" })),
    [refresh, reexecute],
  );
  const items = data?.uploadJobs.items ?? [];
  const nextAfter = data?.uploadJobs.nextAfter ?? null;
  useEffect(() => {
    if (data) onNext(index, nextAfter);
  }, [data, index, nextAfter, onNext]);
  if (error && !data) {
    return (
      <EmptyState
        title={t("next.posting.listFailed")}
        body={postingRefusal(t, error)}
      />
    );
  }
  if (!data) {
    return after === null ? (
      <EmptyState loading={fetching} title={t("next.common.loading")} />
    ) : null;
  }
  if (items.length === 0 && after === null) {
    return (
      <EmptyState
        centered
        title={t("next.posting.emptyTitle")}
        action={emptyAction}
      />
    );
  }
  return (
    <>
      {items.map((job) => (
        <PostingJobEntry key={job.id} job={job} touch={touch} />
      ))}
      {last && nextAfter !== null ? (
        <div className="flex justify-center px-4 py-4">
          <SecondaryButton onClick={onMore} testId={postingIds.loadMore}>
            {t("next.posting.loadMore")}
          </SecondaryButton>
        </div>
      ) : null}
    </>
  );
}

/** The list's status filter: every status, or one. */
export function PostingStatusFilter({
  value,
  onChange,
}: {
  value: UploadFilter | null;
  onChange: (next: UploadFilter | null) => void;
}) {
  const t = useTranslate();
  return (
    <Select
      value={value ?? ""}
      options={[
        { value: "", label: t("next.posting.allStatuses") },
        ...UPLOAD_FILTERS.map((status) => ({
          value: status,
          label: t(`next.posting.status.${status}`),
        })),
      ]}
      onChange={(next) => onChange(next === "" ? null : (next as UploadFilter))}
      label={t("next.posting.statusFilter")}
      testId={postingIds.statusFilter}
    />
  );
}

/** The upload jobs of `status`, newest first, a page at a time. */
export function PostingJobsList({
  status,
  onStatus,
  emptyAction,
}: {
  status: UploadFilter | null;
  onStatus: (next: UploadFilter | null) => void;
  /** What the empty list offers to start one: the new-job buttons this key may use. */
  emptyAction?: ReactNode;
}) {
  const t = useTranslate();
  const touch = useTouchLayout();
  // How many pages are open, and where the page after each one starts as
  // that page last read it. Each page starts where the one before it ends
  // now, so a job added or removed above it moves it along and the list
  // stays whole, each job once. A new filter starts again from the first page.
  const [loaded, setLoaded] = useState<{
    status: UploadFilter | null;
    pages: number;
    nexts: (number | null)[];
  }>({ status, pages: 1, nexts: [] });
  const current =
    loaded.status === status ? loaded : { status, pages: 1, nexts: [] };
  const afters = chainedAfters(current.pages, current.nexts);
  const onNext = useCallback(
    (index: number, next: number | null) =>
      setLoaded((was) => {
        const open =
          was.status === status ? was : { status, pages: 1, nexts: [] };
        if (open === was && was.nexts[index] === next) return was;
        const nexts = [...open.nexts];
        nexts[index] = next;
        return { ...open, nexts };
      }),
    [status],
  );
  // One timer and one listener for the whole list. Each loaded page is its own
  // query (its own `after`), so a refresh reads each loaded page once.
  const refresh = useMemo(() => createRefreshFanout(), []);
  useUploadRefresh(refresh.run, POSTING_LIST_REFRESH_MS);
  const pages = afters.map((after, index) => (
    <PostingJobsPage
      key={`${status ?? ""}:${index}`}
      after={after}
      status={status}
      last={index === afters.length - 1}
      onMore={() =>
        setLoaded({
          status,
          pages: afters.length + 1,
          nexts: current.nexts,
        })
      }
      index={index}
      onNext={onNext}
      refresh={refresh}
      emptyAction={emptyAction}
    />
  ));
  if (touch) {
    return (
      <div className="flex min-h-0 flex-1 flex-col overflow-y-auto pb-3">
        <SectionHeader label={t("next.posting.jobs")} sticky={false} />
        <Card className="[&>*:last-child]:border-b-0">{pages}</Card>
      </div>
    );
  }
  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
      {/* The statuses as tabs above the list, as the queue has them; a
          narrow window takes the same choice as one select. */}
      <Tabs
        className="max-lg:hidden"
        tabs={[
          { id: "ALL", label: t("next.posting.allStatuses") },
          ...UPLOAD_FILTERS.map((id) => ({
            id,
            label: t(`next.posting.status.${id}`),
          })),
        ]}
        active={status ?? "ALL"}
        onSelect={(next) => onStatus(next === "ALL" ? null : next)}
        testId={postingIds.statusTabs}
      />
      <div className="flex h-11 flex-none items-center border-b border-wv-hairline px-4 sm:px-6 lg:hidden">
        <PostingStatusFilter value={status} onChange={onStatus} />
      </div>
      <GridHeader
        columns={COLUMNS}
        cells={[
          t("next.posting.name"),
          t("next.posting.kindColumn"),
          t("next.posting.statusColumn"),
          t("next.posting.progressColumn"),
          t("next.common.timeLeft"),
          t("next.posting.size"),
        ]}
      />
      {pages}
    </div>
  );
}
