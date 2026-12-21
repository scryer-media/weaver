// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback, useState, type ReactNode } from "react";
import {
  Navigate,
  useLocation,
  useNavigate,
  useParams,
  useSearchParams,
} from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
import { useTouchLayout } from "../../components/use-touch-layout";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import { Icon } from "../../components/icons";
import { Menu, MenuItem } from "../../components/Menu";
import { uploadsAvailable } from "../../data/posting-shown";
import {
  UploadOnly,
  useUploadAddsOffered,
  useUploadPresence,
} from "../../data/use-posting-shown";
import { NextShell } from "../../shell/NextShell";
import { postingIds } from "@/next/testids";
import { NextRouteFallback } from "../../shell/route-states";
import {
  listedJobKinds,
  newJobKinds,
  UPLOAD_JOB_PARAM,
  uploadJobPath,
  type UploadFilter,
  type UploadKind,
} from "./data";
import { NewPostingJob } from "./NewPostingJob";
import { NewTorrentJob } from "./NewTorrentJob";
import { PostingInspector } from "./PostingInspector";
import { PostingJobsList, PostingStatusFilter } from "./PostingJobsList";
import { PostingLayers } from "./PostingLayers";
import { usePostingAbilities } from "./use-posting-abilities";
import { usePostingOptIn, usePostingOptOut } from "./use-posting-opt-in";

// Until the server has said whether posting and torrents are on, the screen waits.
const pending = <NextRouteFallback />;

/** The route segment of each kind of new job. */
const KIND_PATH: Record<UploadKind, "usenet" | "torrent"> = {
  USENET: "usenet",
  TORRENT: "torrent",
};

const KIND_ADD_LABEL: Record<UploadKind, string> = {
  USENET: "next.posting.addUsenet",
  TORRENT: "next.posting.addTorrent",
};

const newJobPath = (kind: UploadKind) => `/upload/new/${KIND_PATH[kind]}`;

/** The title bar's Upload: a menu of the kinds of new job this key may make. */
function UploadMenu({
  kinds,
  onStart,
}: {
  kinds: UploadKind[];
  onStart: (kind: UploadKind) => void;
}) {
  const t = useTranslate();
  const [open, setOpen] = useState(false);
  const close = useCallback(() => setOpen(false), []);
  return (
    <div className="relative flex">
      <button
        type="button"
        data-wv-menu-trigger=""
        aria-haspopup="menu"
        aria-expanded={open}
        data-testid={postingIds.addOpen}
        onClick={() => setOpen((previous) => !previous)}
        className="flex h-[34px] cursor-pointer items-center whitespace-nowrap bg-wv-accent px-4 text-[13px] font-medium text-wv-on-accent hover:bg-wv-accent-hover"
      >
        <Icon name="add" size={14} className="-ml-[2px] mr-[7px] flex-none" />
        {t("next.posting.upload")}
        <Icon
          name="dropdown"
          size={14}
          className="ml-[7px] -mr-[4px] flex-none"
        />
      </button>
      <Menu
        open={open}
        onDismiss={close}
        label={t("next.posting.upload")}
        className="top-[38px] right-0 w-[164px]"
        testId={postingIds.addMenu}
      >
        {kinds.map((kind) => (
          <MenuItem
            key={kind}
            action
            onSelect={() => {
              setOpen(false);
              onStart(kind);
            }}
            testId={postingIds.addKind(KIND_PATH[kind])}
          >
            {t(`next.posting.kind.${kind}`)}
          </MenuItem>
        ))}
      </Menu>
    </div>
  );
}

/** The Defaults and profiles button and the Upload menu, each where this key may use it. */
function PostingActions({
  kinds,
  defaults,
  onStart,
}: {
  kinds: UploadKind[];
  defaults: boolean;
  onStart: (kind: UploadKind) => void;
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
      {kinds.length > 0 ? <UploadMenu kinds={kinds} onStart={onStart} /> : null}
    </>
  );
}

/** The empty list's way to start: one button for each kind of new job. */
function EmptyAdds({
  kinds,
  onStart,
}: {
  kinds: UploadKind[];
  onStart: (kind: UploadKind) => void;
}) {
  const t = useTranslate();
  if (kinds.length === 0) return null;
  return (
    <div className="flex flex-wrap justify-center gap-3">
      {kinds.map((kind) => (
        <PrimaryButton
          key={kind}
          icon="add"
          onClick={() => onStart(kind)}
          testId={postingIds.emptyAdd(KIND_PATH[kind])}
        >
          {t(KIND_ADD_LABEL[kind])}
        </PrimaryButton>
      ))}
    </div>
  );
}

function PostingScreen() {
  const t = useTranslate();
  const touch = useTouchLayout();
  const navigate = useNavigate();
  const abilities = usePostingAbilities();
  const kinds = listedJobKinds(
    useUploadAddsOffered(),
    abilities,
    uploadsAvailable(useUploadPresence()),
  );
  const defaults = abilities.admin;
  const optIn = usePostingOptIn();
  // Usenet asks to turn posting on first, while it is off.
  const start = (kind: UploadKind) => {
    if (kind !== "USENET") {
      void navigate(newJobPath(kind));
      return;
    }
    // Straight to the form once posting is on, before the server's state
    // reaches this page.
    optIn.ask(
      () =>
        void navigate(newJobPath(kind), {
          state: { postingOn: true } satisfies NewJobState,
        }),
    );
  };
  const [status, setStatus] = useState<UploadFilter | null>(null);
  const [params, setParams] = useSearchParams();
  const raw = params.get(UPLOAD_JOB_PARAM);
  const openId = raw !== null && /^\d+$/.test(raw) ? Number(raw) : null;
  const close = useCallback(
    () =>
      setParams((current) => {
        const next = new URLSearchParams(current);
        next.delete(UPLOAD_JOB_PARAM);
        return next;
      }),
    [setParams],
  );
  return (
    <NextShell
      title={t("next.nav.upload")}
      // Side by side only where both fit; below that the inspector sits under the list.
      contentClassName="flex-col xl:flex-row"
      controls={
        touch ? undefined : (
          <PostingActions kinds={kinds} defaults={defaults} onStart={start} />
        )
      }
    >
      <div className="flex min-h-0 min-w-0 flex-1 flex-col">
        {touch ? (
          <div className="flex flex-wrap gap-2 px-3 pt-3 [&>*:first-child]:flex-1">
            <PostingStatusFilter value={status} onChange={setStatus} />
            <PostingActions kinds={kinds} defaults={defaults} onStart={start} />
          </div>
        ) : null}
        <PostingJobsList
          status={status}
          onStatus={setStatus}
          emptyAction={<EmptyAdds kinds={kinds} onStart={start} />}
        />
      </div>
      {openId === null ? null : (
        <PostingInspector key={openId} id={openId} onClose={close} />
      )}
      {optIn.dialog}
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

/** Set when the Upload screen has just turned posting on to open this form. */
interface NewJobState {
  postingOn?: boolean;
}

function NewUploadScreen() {
  const abilities = usePostingAbilities();
  const offered = useUploadAddsOffered();
  const turnedOn = (useLocation().state as NewJobState | null)?.postingOn;
  const kinds = newJobKinds(
    { ...offered, usenet: offered.usenet || turnedOn === true },
    abilities,
  );
  const { kind: segment } = useParams();
  if (abilities.pending) return pending;
  const kind = kinds.find((each) => KIND_PATH[each] === segment);
  if (kind === undefined) return <Navigate to="/upload" replace />;
  return (
    <PostingSubScreen>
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

/** While Usenet uploads are on, the way to turn them off. */
function PostingOptOutBar() {
  const t = useTranslate();
  const enabled = useUploadPresence()?.enabled === true;
  const optOut = usePostingOptOut();
  if (!enabled) return null;
  return (
    <div className="flex justify-end border-b border-wv-hairline px-4 py-3 sm:px-[22px]">
      <SecondaryButton onClick={optOut.ask} testId={postingIds.optOut}>
        {t("next.posting.optOut.button")}
      </SecondaryButton>
      {optOut.dialog}
    </div>
  );
}

function PostingDefaultsScreen() {
  if (!usePostingAbilities().admin) return <Navigate to="/upload" replace />;
  return (
    <PostingSubScreen>
      <PostingOptOutBar />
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

/** An older link to a job's own page: the list with that job's inspector open. */
function PostingJobRedirect() {
  const { id } = useParams();
  const jobId = Number(id);
  return (
    <Navigate
      to={
        Number.isInteger(jobId) && jobId > 0 ? uploadJobPath(jobId) : "/upload"
      }
      replace
    />
  );
}

/** One upload job's screen, there only while the Upload section shows. */
export function PostingJobRoute() {
  return (
    <UploadOnly fallback={<Navigate to="/" replace />} pending={pending}>
      <PostingJobRedirect />
    </UploadOnly>
  );
}
