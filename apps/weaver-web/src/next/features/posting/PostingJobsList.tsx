// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useMemo, useState, type KeyboardEvent } from "react";
import { useNavigate } from "react-router";
import { useQuery } from "urql";
import { UPLOAD_JOBS_QUERY } from "@/graphql/posting";
import { useTranslate } from "@/lib/context/translate-context";
import { postingIds } from "@/next/testids";
import { EmptyState, SectionHeader } from "../../components/chrome";
import {
  PrimaryButton,
  SecondaryButton,
  Select,
} from "../../components/controls";
import { Card, RecordCard, RecordStatus } from "../../components/cards";
import { Cell, GridHeader, GridRow } from "../../components/rows";
import { useTouchLayout } from "../../components/use-touch-layout";
import { WV } from "../../data/palette";
import { formatCount, formatSize } from "../../data/format";
import {
  POSTING_PAGE_SIZE,
  POSTING_STATUSES,
  uploadStatusKey,
  type UploadJobStatus,
  type UploadKind,
} from "./data";
import { createRefreshFanout, type RefreshFanout } from "./upload-refresh";
import { postingRefusal } from "./refusal";
import { useUploadRefresh } from "./use-upload-refresh";

/** How often a shown page is read again, while a run is under way and the tab is visible. */
export const POSTING_LIST_REFRESH_MS = 10_000;

interface PostingJobRow {
  id: number;
  kind: UploadKind;
  name: string;
  status: UploadJobStatus;
  createdAt: string | null;
  totalBytes: number;
  totalArticles: number;
  postedArticles: number;
  errorCode: string | null;
  progress: {
    phase: UploadJobStatus;
    postedArticles: number;
    hashedPieces: number | null;
  } | null;
  torrent: { totalPieces: number } | null;
}

/**
 * How far a job has come: posted of all articles for a Usenet post, hashed
 * of all pieces for a torrent while it hashes. A torrent job that is not
 * hashing shows only its piece count.
 */
function progressText(job: PostingJobRow): string {
  if (job.kind === "TORRENT") {
    const total = job.torrent?.totalPieces ?? 0;
    const hashed = job.progress?.hashedPieces;
    return hashed == null
      ? formatCount(total)
      : `${formatCount(hashed)} / ${formatCount(total)}`;
  }
  const posted = job.progress?.postedArticles ?? job.postedArticles;
  return `${formatCount(posted)} / ${formatCount(job.totalArticles)}`;
}

interface PostingJobsData {
  uploadJobs: { items: PostingJobRow[]; nextAfter: number | null };
}

const COLUMNS = "minmax(0, 1.6fr) 90px 120px 140px 110px";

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
  after,
  status,
  last,
  onMore,
  refresh,
  onAdd,
}: {
  after: number | null;
  status: UploadJobStatus | null;
  /** The newest page loaded so far: it offers the next. */
  last: boolean;
  onMore: (after: number) => void;
  /** The list's one refresh; this page reads again each time it runs. */
  refresh: RefreshFanout;
  /** Opens a new job; absent where this key may not make one. */
  onAdd?: () => void;
}) {
  const t = useTranslate();
  const navigate = useNavigate();
  const touch = useTouchLayout();
  const [{ data, fetching, error }, reexecute] = useQuery<PostingJobsData>({
    query: UPLOAD_JOBS_QUERY,
    variables: { first: POSTING_PAGE_SIZE, after, status },
    // A cached page is shown at once and read again as the section opens.
    requestPolicy: "cache-and-network",
  });
  useEffect(
    () => refresh.add(() => reexecute({ requestPolicy: "network-only" })),
    [refresh, reexecute],
  );
  const items = data?.uploadJobs.items ?? [];
  const nextAfter = data?.uploadJobs.nextAfter ?? null;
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
      <EmptyState loading={fetching} title={t("next.common.loading")} body="" />
    ) : null;
  }
  if (items.length === 0 && after === null) {
    return (
      <EmptyState
        centered
        title={t("next.posting.emptyTitle")}
        body={t("next.posting.emptyBody")}
        action={
          onAdd ? (
            <PrimaryButton
              icon="add"
              onClick={onAdd}
              testId={postingIds.emptyAdd}
            >
              {t("next.addNzb.title")}
            </PrimaryButton>
          ) : undefined
        }
      />
    );
  }
  return (
    <>
      {items.map((job) => {
        const status = job.progress?.phase ?? job.status;
        const open = () => void navigate(`/upload/${job.id}`);
        if (touch) {
          return (
            <RecordCard
              key={job.id}
              opens
              model={{
                name: job.name,
                mark: "next",
                status: (
                  <RecordStatus color={STATUS_COLOR[status] ?? WV.idle}>
                    <span data-testid={postingIds.rowStatus(status)}>
                      {t(uploadStatusKey(job.kind, status))}
                    </span>
                  </RecordStatus>
                ),
                lines: [
                  <span key="facts">
                    {t(`next.posting.kind.${job.kind}`)} ·{" "}
                    <span data-testid={postingIds.rowPosted}>
                      {progressText(job)}
                    </span>{" "}
                    · {formatSize(job.totalBytes)}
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
            key={job.id}
            columns={COLUMNS}
            onClick={open}
            className="h-10 border-b border-wv-hairline px-4 sm:px-[22px]"
            testId={postingIds.row(job.id)}
          >
            <Cell title={job.name}>{job.name}</Cell>
            <Cell mono>{t(`next.posting.kind.${job.kind}`)}</Cell>
            <Cell mono testId={postingIds.rowStatus(status)}>
              {t(uploadStatusKey(job.kind, status))}
            </Cell>
            <Cell mono testId={postingIds.rowPosted}>
              {progressText(job)}
            </Cell>
            <Cell mono>{formatSize(job.totalBytes)}</Cell>
          </GridRow>
        );
      })}
      {last && nextAfter !== null ? (
        <div className="flex justify-center px-4 py-4">
          <SecondaryButton
            onClick={() => onMore(nextAfter)}
            testId={postingIds.loadMore}
          >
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
  value: UploadJobStatus | null;
  onChange: (next: UploadJobStatus | null) => void;
}) {
  const t = useTranslate();
  return (
    <Select
      value={value ?? ""}
      options={[
        { value: "", label: t("next.posting.allStatuses") },
        ...POSTING_STATUSES.map((status) => ({
          value: status,
          label: t(`next.posting.status.${status}`),
        })),
      ]}
      onChange={(next) =>
        onChange(next === "" ? null : (next as UploadJobStatus))
      }
      label={t("next.posting.statusFilter")}
      testId={postingIds.statusFilter}
    />
  );
}

/** The upload jobs of `status`, newest first, a page at a time. */
export function PostingJobsList({
  status,
  onAdd,
}: {
  status: UploadJobStatus | null;
  /** Opens a new job, offered while the list is empty; absent where this key may not make one. */
  onAdd?: () => void;
}) {
  const t = useTranslate();
  const touch = useTouchLayout();
  // The `after` of each page loaded: the first page has none. A new filter
  // starts again from the first page.
  const [loaded, setLoaded] = useState<{
    status: UploadJobStatus | null;
    afters: (number | null)[];
  }>({ status, afters: [null] });
  const afters = loaded.status === status ? loaded.afters : [null];
  // One timer and one listener for the whole list. Each loaded page is its own
  // query (its own `after`), so a refresh reads each loaded page once.
  const refresh = useMemo(() => createRefreshFanout(), []);
  useUploadRefresh(refresh.run, POSTING_LIST_REFRESH_MS);
  const pages = afters.map((after, index) => (
    <PostingJobsPage
      key={`${status ?? ""}:${after ?? "first"}`}
      after={after}
      status={status}
      last={index === afters.length - 1}
      onMore={(next) => setLoaded({ status, afters: [...afters, next] })}
      refresh={refresh}
      onAdd={onAdd}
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
      <SectionHeader label={t("next.posting.jobs")} sticky={false} />
      <GridHeader
        columns={COLUMNS}
        cells={[
          t("next.posting.name"),
          t("next.posting.kindColumn"),
          t("next.posting.statusColumn"),
          t("next.posting.progressColumn"),
          t("next.posting.size"),
        ]}
      />
      {pages}
    </div>
  );
}
