// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type ReactNode } from "react";
import { Navigate, useNavigate, useParams } from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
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

/** The Defaults and profiles button and the Add, each where this key may use it. */
function PostingActions({
  add,
  defaults,
}: {
  add: boolean;
  defaults: boolean;
}) {
  const t = useTranslate();
  const navigate = useNavigate();
  return (
    <>
      {defaults ? (
        <SecondaryButton
          icon="settings"
          onClick={() => void navigate("/upload/defaults")}
          testId={postingIds.defaultsOpen}
        >
          {t("next.posting.tab.settings")}
        </SecondaryButton>
      ) : null}
      {add ? (
        <PrimaryButton
          icon="add"
          onClick={() => void navigate("/upload/new")}
          testId={postingIds.addOpen}
        >
          {t("next.addNzb.title")}
        </PrimaryButton>
      ) : null}
    </>
  );
}

function PostingScreen() {
  const t = useTranslate();
  const navigate = useNavigate();
  const touch = useTouchLayout();
  const views = postingTabs(useUploadAddsOffered(), usePostingAbilities());
  const add = views.includes("new");
  const defaults = views.includes("settings");
  const [status, setStatus] = useState<UploadJobStatus | null>(null);
  return (
    <NextShell
      title={t("next.nav.upload")}
      note={t("next.posting.note")}
      controls={
        touch ? undefined : (
          <>
            <PostingStatusFilter value={status} onChange={setStatus} />
            <PostingActions add={add} defaults={defaults} />
          </>
        )
      }
    >
      <div className="flex min-h-0 min-w-0 flex-1 flex-col">
        {touch ? (
          <div className="flex flex-wrap gap-2 px-3 pt-3 [&>*:first-child]:flex-1">
            <PostingStatusFilter value={status} onChange={setStatus} />
            <PostingActions add={add} defaults={defaults} />
          </div>
        ) : null}
        <PostingJobsList
          status={status}
          onAdd={add ? () => void navigate("/upload/new") : undefined}
        />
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

/** A page under the Upload screen, with its way back to the jobs. */
function PostingSubScreen({ children }: { children: ReactNode }) {
  const t = useTranslate();
  const navigate = useNavigate();
  const touch = useTouchLayout();
  return (
    <NextShell
      title={t("next.nav.upload")}
      // On a touch screen the top bar's back arrow goes to the jobs.
      controls={
        touch ? undefined : (
          <SecondaryButton
            icon="back"
            onClick={() => void navigate("/upload")}
            testId={postingIds.back}
          >
            {t("next.posting.backToJobs")}
          </SecondaryButton>
        )
      }
    >
      <div className="flex min-h-0 min-w-0 flex-1 flex-col">{children}</div>
    </NextShell>
  );
}

function NewUploadScreen() {
  const t = useTranslate();
  const addsOffered = useUploadAddsOffered();
  const abilities = usePostingAbilities();
  const kinds = offeredKinds(addsOffered);
  const [chosenKind, setKind] = useState<UploadKind | null>(null);
  if (!postingTabs(addsOffered, abilities).includes("new")) {
    return <Navigate to="/upload" replace />;
  }
  const kind =
    chosenKind !== null && kinds.includes(chosenKind) ? chosenKind : kinds[0];
  return (
    <PostingSubScreen>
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
    </PostingSubScreen>
  );
}

/** The new-upload page, there only while the Upload section shows. */
export function NewUploadRoute() {
  return (
    <UploadOnly fallback={<Navigate to="/" replace />} pending={pending}>
      <NewUploadScreen />
    </UploadOnly>
  );
}

function PostingDefaultsScreen() {
  const views = postingTabs(useUploadAddsOffered(), usePostingAbilities());
  if (!views.includes("settings")) return <Navigate to="/upload" replace />;
  return (
    <PostingSubScreen>
      <PostingLayers />
    </PostingSubScreen>
  );
}

/** The saved defaults and profiles, there only while the Upload section shows. */
export function PostingDefaultsRoute() {
  return (
    <UploadOnly fallback={<Navigate to="/" replace />} pending={pending}>
      <PostingDefaultsScreen />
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
