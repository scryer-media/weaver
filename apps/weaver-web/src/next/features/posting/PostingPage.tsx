// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import {
  Navigate,
  useNavigate,
  useParams,
  useSearchParams,
} from "react-router";
import { useQuery } from "urql";
import { POSTING_CALLER_SCOPE_QUERY } from "@/graphql/posting";
import { useTranslate } from "@/lib/context/translate-context";
import { Tabs } from "../../components/Tabs";
import { SecondaryButton } from "../../components/controls";
import {
  PostingOnly,
  usePostingAddsOffered,
} from "../../data/use-posting-shown";
import { NextShell } from "../../shell/NextShell";
import { NextRouteFallback } from "../../shell/route-states";
import type { UploadJobStatus } from "./data";
import { NewPostingJob } from "./NewPostingJob";
import { PostingJobDetail } from "./PostingJobDetail";
import { PostingJobsList, PostingStatusFilter } from "./PostingJobsList";
import { PostingLayers } from "./PostingLayers";

type PostingTab = "jobs" | "new" | "settings";

// Until the server has said whether posting is on, the screen waits.
const pending = <NextRouteFallback />;

/**
 * The tabs the Upload screen offers: the jobs always, a new job only while
 * posting is on, and the saved defaults and profiles only to an admin key.
 */
export function postingTabs(
  addsOffered: boolean,
  admin: boolean,
): PostingTab[] {
  return [
    "jobs",
    ...(addsOffered ? (["new"] as const) : []),
    ...(admin ? (["settings"] as const) : []),
  ];
}

function PostingScreen() {
  const t = useTranslate();
  const [params, setParams] = useSearchParams();
  const addsOffered = usePostingAddsOffered();
  const [{ data: scope }] = useQuery<{ callerScope: string }>({
    query: POSTING_CALLER_SCOPE_QUERY,
  });
  const tabs = postingTabs(addsOffered, scope?.callerScope === "ADMIN");
  const asked = params.get("tab") as PostingTab | null;
  const active: PostingTab = asked && tabs.includes(asked) ? asked : "jobs";
  const [status, setStatus] = useState<UploadJobStatus | null>(null);
  const select = (tab: PostingTab) =>
    setParams(
      (next) => {
        if (tab === "jobs") next.delete("tab");
        else next.set("tab", tab);
        return next;
      },
      { replace: true },
    );
  return (
    <NextShell title={t("next.nav.upload")} note={t("next.posting.note")}>
      <Tabs
        tabs={tabs.map((id) => ({ id, label: t(`next.posting.tab.${id}`) }))}
        active={active}
        onSelect={select}
        right={
          active === "jobs" ? (
            <PostingStatusFilter value={status} onChange={setStatus} />
          ) : undefined
        }
      />
      {active === "new" ? (
        <NewPostingJob />
      ) : active === "settings" ? (
        <PostingLayers />
      ) : (
        <PostingJobsList status={status} />
      )}
    </NextShell>
  );
}

/** The Upload screen, there only while posting things show. */
export function PostingRoute() {
  return (
    <PostingOnly fallback={<Navigate to="/" replace />} pending={pending}>
      <PostingScreen />
    </PostingOnly>
  );
}

function PostingJobScreen() {
  const t = useTranslate();
  const navigate = useNavigate();
  const { id } = useParams();
  const jobId = Number(id);
  return (
    <NextShell
      title={t("next.nav.upload")}
      controls={
        <SecondaryButton icon="back" onClick={() => void navigate("/upload")}>
          {t("next.posting.backToJobs")}
        </SecondaryButton>
      }
    >
      {Number.isInteger(jobId) && jobId > 0 ? (
        <PostingJobDetail key={jobId} id={jobId} />
      ) : (
        <Navigate to="/upload" replace />
      )}
    </NextShell>
  );
}

/** One upload job's screen, there only while posting things show. */
export function PostingJobRoute() {
  return (
    <PostingOnly fallback={<Navigate to="/" replace />} pending={pending}>
      <PostingJobScreen />
    </PostingOnly>
  );
}
