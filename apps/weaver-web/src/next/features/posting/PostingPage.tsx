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
import { useTouchLayout } from "../../components/use-touch-layout";
import {
  PrimaryButton,
  Segmented,
  SecondaryButton,
} from "../../components/controls";
import { UploadOnly, useUploadAddsOffered } from "../../data/use-posting-shown";
import { NextShell } from "../../shell/NextShell";
import { postingIds } from "@/next/testids";
import { NextRouteFallback } from "../../shell/route-states";
import {
  offeredKinds,
  postingTabs,
  type PostingTab,
  type UploadJobStatus,
  type UploadKind,
} from "./data";
import { NewPostingJob } from "./NewPostingJob";
import { NewTorrentJob } from "./NewTorrentJob";
import { PostingJobDetail } from "./PostingJobDetail";
import { PostingJobsList, PostingStatusFilter } from "./PostingJobsList";
import { PostingLayers } from "./PostingLayers";
import { usePostingAbilities } from "./use-posting-abilities";

// Until the server has said whether posting and torrents are on, the screen waits.
const pending = <NextRouteFallback />;

function PostingScreen() {
  const t = useTranslate();
  const touch = useTouchLayout();
  const [params, setParams] = useSearchParams();
  const addsOffered = useUploadAddsOffered();
  const abilities = usePostingAbilities();
  const tabs = postingTabs(addsOffered, abilities);
  const kinds = offeredKinds(addsOffered);
  const [chosenKind, setKind] = useState<UploadKind | null>(null);
  const kind =
    chosenKind !== null && kinds.includes(chosenKind) ? chosenKind : kinds[0];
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
    <NextShell
      title={t("next.nav.upload")}
      note={t("next.posting.note")}
      controls={
        tabs.includes("new") ? (
          <PrimaryButton
            icon="add"
            onClick={() => select("new")}
            testId={postingIds.addOpen}
          >
            {t("next.addNzb.title")}
          </PrimaryButton>
        ) : undefined
      }
    >
      {/* The shell lays its content out in a row; the tabs sit above theirs. */}
      <div className="flex min-h-0 min-w-0 flex-1 flex-col">
        <Tabs
          tabs={tabs.map((id) => ({ id, label: t(`next.posting.tab.${id}`) }))}
          active={active}
          onSelect={select}
          testId={postingIds.tabs}
          right={
            active === "jobs" && !touch ? (
              <PostingStatusFilter value={status} onChange={setStatus} />
            ) : undefined
          }
        />
        {active === "new" ? (
          <>
            {kinds.length > 1 ? (
              <div className="flex border-b border-wv-hairline px-4 py-3 sm:px-[22px]">
                <Segmented<UploadKind>
                  value={kind ?? "USENET"}
                  options={kinds.map((value) => ({
                    value,
                    label: t(`next.posting.kind.${value}`),
                  }))}
                  onChange={setKind}
                  label={t("next.posting.kindChoice")}
                />
              </div>
            ) : null}
            {kind === "TORRENT" ? (
              <NewTorrentJob />
            ) : (
              <NewPostingJob admin={abilities.admin} />
            )}
          </>
        ) : active === "settings" ? (
          <PostingLayers />
        ) : (
          <>
            {touch ? (
              <div className="flex px-3 pt-3 [&>*]:flex-1">
                <PostingStatusFilter value={status} onChange={setStatus} />
              </div>
            ) : null}
            <PostingJobsList status={status} />
          </>
        )}
      </div>
    </NextShell>
  );
}

/** The Upload screen, there only while the Upload section shows. */
export function PostingRoute() {
  return (
    <UploadOnly fallback={<Navigate to="/" replace />} pending={pending}>
      <PostingScreen />
    </UploadOnly>
  );
}

function PostingJobScreen() {
  const t = useTranslate();
  const navigate = useNavigate();
  const touch = useTouchLayout();
  const { id } = useParams();
  const jobId = Number(id);
  return (
    <NextShell
      title={t("next.nav.upload")}
      // On a touch screen the top bar's back arrow goes to the jobs.
      controls={
        touch ? undefined : (
          <SecondaryButton icon="back" onClick={() => void navigate("/upload")}>
            {t("next.posting.backToJobs")}
          </SecondaryButton>
        )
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

/** One upload job's screen, there only while the Upload section shows. */
export function PostingJobRoute() {
  return (
    <UploadOnly fallback={<Navigate to="/" replace />} pending={pending}>
      <PostingJobScreen />
    </UploadOnly>
  );
}
