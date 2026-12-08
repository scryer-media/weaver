// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useNavigate } from "react-router";
import { useQuery } from "urql";
import { POSTING_JOBS_QUERY } from "@/graphql/posting";
import { useTranslate } from "@/lib/context/translate-context";
import { EmptyState, SectionHeader } from "../../components/chrome";
import { SecondaryButton, Select } from "../../components/controls";
import { Cell, GridHeader, GridRow } from "../../components/rows";
import { formatCount, formatSize } from "../../data/format";
import { useVisibleInterval } from "../../data/timers";
import {
  POSTING_PAGE_SIZE,
  POSTING_STATUSES,
  type PostingJobStatus,
} from "./data";
import { postingRefusal } from "./refusal";

/** How often a shown page is read again, while the tab is visible. */
export const POSTING_LIST_REFRESH_MS = 10_000;

interface PostingJobRow {
  id: number;
  name: string;
  status: PostingJobStatus;
  createdAt: string | null;
  totalBytes: number;
  totalArticles: number;
  postedArticles: number;
  errorCode: string | null;
  progress: { phase: PostingJobStatus; postedArticles: number } | null;
}

interface PostingJobsData {
  postingJobs: { items: PostingJobRow[]; nextAfter: number | null };
}

const COLUMNS = "minmax(0, 1.6fr) 120px 140px 110px";

/**
 * One page of posting jobs, read again on its own beat while the tab is
 * visible: a hidden tab is not polled, and is read once when it shows again.
 */
function PostingJobsPage({
  after,
  status,
  last,
  onMore,
}: {
  after: number | null;
  status: PostingJobStatus | null;
  /** The newest page loaded so far: it offers the next. */
  last: boolean;
  onMore: (after: number) => void;
}) {
  const t = useTranslate();
  const navigate = useNavigate();
  const [{ data, fetching, error }, reexecute] = useQuery<PostingJobsData>({
    query: POSTING_JOBS_QUERY,
    variables: { first: POSTING_PAGE_SIZE, after, status },
  });
  useVisibleInterval(
    () => void reexecute({ requestPolicy: "network-only" }),
    POSTING_LIST_REFRESH_MS,
  );
  const items = data?.postingJobs.items ?? [];
  const nextAfter = data?.postingJobs.nextAfter ?? null;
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
        title={t("next.posting.emptyTitle")}
        body={t("next.posting.emptyBody")}
      />
    );
  }
  return (
    <>
      {items.map((job) => {
        const posted = job.progress?.postedArticles ?? job.postedArticles;
        const status = job.progress?.phase ?? job.status;
        return (
          <GridRow
            key={job.id}
            columns={COLUMNS}
            onClick={() => void navigate(`/post/${job.id}`)}
            className="h-10 border-b border-wv-hairline px-4 sm:px-[22px]"
          >
            <Cell title={job.name}>{job.name}</Cell>
            <Cell mono>{t(`next.posting.status.${status}`)}</Cell>
            <Cell mono>
              {`${formatCount(posted)} / ${formatCount(job.totalArticles)}`}
            </Cell>
            <Cell mono>{formatSize(job.totalBytes)}</Cell>
          </GridRow>
        );
      })}
      {last && nextAfter !== null ? (
        <div className="flex justify-center px-4 py-4">
          <SecondaryButton onClick={() => onMore(nextAfter)}>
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
  value: PostingJobStatus | null;
  onChange: (next: PostingJobStatus | null) => void;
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
        onChange(next === "" ? null : (next as PostingJobStatus))
      }
      label={t("next.posting.statusFilter")}
    />
  );
}

/** The posting jobs of `status`, newest first, a page at a time. */
export function PostingJobsList({
  status,
}: {
  status: PostingJobStatus | null;
}) {
  const t = useTranslate();
  // The `after` of each page loaded: the first page has none. A new filter
  // starts again from the first page.
  const [loaded, setLoaded] = useState<{
    status: PostingJobStatus | null;
    afters: (number | null)[];
  }>({ status, afters: [null] });
  const afters = loaded.status === status ? loaded.afters : [null];
  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
      <SectionHeader label={t("next.posting.jobs")} sticky={false} />
      <GridHeader
        columns={COLUMNS}
        cells={[
          t("next.posting.name"),
          t("next.posting.statusColumn"),
          t("next.posting.articles"),
          t("next.posting.size"),
        ]}
      />
      {afters.map((after, index) => (
        <PostingJobsPage
          key={`${status ?? ""}:${after ?? "first"}`}
          after={after}
          status={status}
          last={index === afters.length - 1}
          onMore={(next) => setLoaded({ status, afters: [...afters, next] })}
        />
      ))}
    </div>
  );
}
