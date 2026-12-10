// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import {
  Navigate,
  useNavigate,
  useParams,
  useSearchParams,
} from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
import { Tabs } from "../../components/Tabs";
import { SecondaryButton } from "../../components/controls";
import {
  PostingOnly,
  usePostingAddsOffered,
} from "../../data/use-posting-shown";
import { NextShell } from "../../shell/NextShell";
import { postingIds } from "@/next/testids";
import { NextRouteFallback } from "../../shell/route-states";
import { postingTabs, type PostingTab, type UploadJobStatus } from "./data";
import { NewPostingJob } from "./NewPostingJob";
import { PostingJobDetail } from "./PostingJobDetail";
import { PostingJobsList, PostingStatusFilter } from "./PostingJobsList";
import { PostingLayers } from "./PostingLayers";
import { usePostingAbilities } from "./use-posting-abilities";

// Until the server has said whether posting is on, the screen waits.
const pending = <NextRouteFallback />;

function PostingScreen() {
  const t = useTranslate();
  const [params, setParams] = useSearchParams();
  const addsOffered = usePostingAddsOffered();
  const abilities = usePostingAbilities();
  const tabs = postingTabs(addsOffered, abilities);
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
        testId={postingIds.tabs}
        right={
          active === "jobs" ? (
            <PostingStatusFilter value={status} onChange={setStatus} />
          ) : undefined
        }
      />
      {active === "new" ? (
        <NewPostingJob admin={abilities.admin} />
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
