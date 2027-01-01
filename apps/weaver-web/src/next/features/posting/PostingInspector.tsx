// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type {
  PostingErrorCode,
  PostingFailureReason,
  PostingStage,
} from "./codes";
import {
  useEffect,
  useRef,
  useState,
  type ChangeEvent,
  type ReactNode,
} from "react";
import { Link } from "react-router";
import { useBackDismiss } from "@/lib/android-back";
import { anyDialogOpen } from "@/next/components/Dialog";
import { Icon } from "@/next/components/icons";
import { WV } from "../../data/palette";
import { useMutation, useQuery } from "urql";
import { authHeaders, fetchWithSessionRetry } from "@/graphql/client";
import {
  ADD_TRACKER_TORRENT_OPERATION,
  CANCEL_UPLOAD_JOB_MUTATION,
  PAUSE_UPLOAD_JOB_MUTATION,
  REMOVE_UPLOAD_JOB_MUTATION,
  RESUME_UPLOAD_JOB_MUTATION,
  UPLOAD_JOB_QUERY,
} from "@/graphql/posting";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import {
  readDownloadErrorMessage,
  saveResponseAsDownload,
} from "@/lib/download";
import { postingIds, testIds } from "@/next/testids";
import { postingRefusal } from "./refusal";
import { usePostingAbilities } from "./use-posting-abilities";
import { uploadsAvailable } from "../../data/posting-shown";
import {
  useUploadAddsOffered,
  useUploadPresence,
} from "../../data/use-posting-shown";
import { useUploadRefresh } from "./use-upload-refresh";
import { Bar, Eyebrow } from "../../components/chrome";
import { JobPassword } from "./ArchivePassword";
import { ConfirmDialog } from "../../components/ConfirmDialog";
import { DangerButton, SecondaryButton } from "../../components/controls";
import { knownLabel } from "../../i18n/labels";
import {
  EM_DASH,
  formatCount,
  formatDuration,
  formatSize,
} from "../../data/format";
import {
  postingCancellable,
  postingChangesItself,
  postingPausable,
  postingRemovable,
  postingResumable,
  postingRouteText,
  postingSettled,
  uploadNzbPath,
  type PostingServerRoute,
  uploadStatusKey,
  uploadTorrentPath,
  type TorrentCreateFormat,
  type UploadJobStatus,
  type UploadKind,
} from "./data";

/** How often a job whose status can move by itself is read again, while the tab is visible. */
export const POSTING_DETAIL_REFRESH_MS = 2_000;

interface PostingJobDetailData {
  uploadJob: {
    id: number;
    kind: UploadKind;
    name: string;
    status: UploadJobStatus;
    createdAt: string | null;
    startedAt: string | null;
    settledAt: string | null;
    profileName: string | null;
    baseDir: string;
    totalBytes: number;
    totalArticles: number;
    postedArticles: number;
    /** Distinct articles a server accepted, as the job's last run ended. */
    acceptedArticles: number;
    failedTries: number;
    reposts: number;
    elapsedMs: number;
    errorCode: PostingErrorCode | null;
    errorText: string | null;
    /** A failed job's stable reason beside its code. */
    errorReason: PostingFailureReason | null;
    /** The last try of the part a failed job did not deliver. */
    failedTry: FailedTry | null;
    nzbLength: number | null;
    /** A failed job's NZB, of only the articles accepted before it failed. */
    nzbIncomplete: boolean;
    tags: string[];
    /** Its 7z archive is encrypted with a password. */
    hasArchivePassword: boolean;
    /** Its NZB carries the password; null when it has none. */
    passwordInNzb: boolean | null;
    /** The servers it posts to by the saved settings now; null once it has settled. */
    postingServers: PostingServerRoute[] | null;
    progress: {
      phase: UploadJobStatus;
      postedArticles: number;
      sentArticles: number;
      checkedArticles: number;
      bytes: number;
      failedTries: number;
      reposts: number;
      elapsedMs: number;
      hashedPieces: number | null;
      hold: PostingHold | null;
    } | null;
    torrent: UploadTorrent | null;
  } | null;
}

/** A torrent job's options and, once made, what it made. */
interface UploadTorrent {
  sourcePath: string;
  format: TorrentCreateFormat;
  pieceLength: number;
  totalPieces: number;
  private: boolean;
  startSeeding: boolean;
  comment: string | null;
  source: string | null;
  /** Whole for a key that may change jobs; scheme, host and port otherwise. */
  trackers: string[][];
  webSeeds: string[];
  infoHashV1: string | null;
  infoHashV2: string | null;
  torrentLength: number | null;
  seedJobId: number | null;
}

type TrackerTorrentOutcome = "REPLACED" | "ALREADY_SEEDING";

/** The made .torrent, fetched with the session's auth header like the NZB. */
async function saveJobTorrent(
  t: Translate,
  id: number,
  name: string,
): Promise<string | null> {
  try {
    const response = await fetch(
      new URL(uploadTorrentPath(id), document.baseURI).href,
      { headers: authHeaders(), credentials: "same-origin" },
    );
    if (!response.ok) {
      throw new Error(
        await readDownloadErrorMessage(
          response,
          t("next.posting.torrentFileFailed"),
        ),
      );
    }
    await saveResponseAsDownload(response, `${name}.torrent`);
    return null;
  } catch (error) {
    return error instanceof Error
      ? error.message
      : t("next.posting.torrentFileFailed");
  }
}

/**
 * A tracker's copy of the made torrent, sent as a multipart upload: the
 * outcome in words, or the refusal.
 */
async function addTrackerTorrent(
  t: Translate,
  id: number,
  file: File,
): Promise<string> {
  const form = new FormData();
  form.append(
    "operations",
    JSON.stringify({
      query: ADD_TRACKER_TORRENT_OPERATION,
      variables: { id, torrent: null },
    }),
  );
  form.append("map", JSON.stringify({ "0": ["variables.torrent"] }));
  form.append("0", file, file.name);
  try {
    const response = await fetchWithSessionRetry(
      new URL("graphql", document.baseURI).href,
      {
        method: "POST",
        headers: authHeaders(),
        body: form,
        credentials: "same-origin",
      },
    );
    const payload = (await response.json().catch(() => undefined)) as
      | {
          data?: {
            addTrackerTorrent?: { outcome: TrackerTorrentOutcome } | null;
          };
          errors?: { message: string }[];
        }
      | undefined;
    const refusal = payload?.errors?.find((entry) => entry.message)?.message;
    if (refusal) return refusal;
    const outcome = payload?.data?.addTrackerTorrent?.outcome;
    return outcome
      ? t(`next.posting.trackerOutcome.${outcome}`)
      : t("next.posting.trackerTorrentFailed");
  } catch (error) {
    return error instanceof Error
      ? error.message
      : t("next.posting.trackerTorrentFailed");
  }
}

/** A made torrent's rows: its options, its hashes and the trackers it names. */
function torrentRows(t: Translate, torrent: UploadTorrent): [string, string][] {
  const yesNo = (value: boolean) =>
    value ? t("next.common.yes") : t("next.common.no");
  return [
    [t("next.posting.torrent.source"), torrent.sourcePath],
    [
      t("next.posting.torrent.format"),
      t(`next.posting.torrentFormat.${torrent.format}`),
    ],
    [t("next.posting.torrent.pieceSize"), formatSize(torrent.pieceLength)],
    [t("next.posting.torrent.pieces"), formatCount(torrent.totalPieces)],
    [t("next.posting.torrent.private"), yesNo(torrent.private)],
    [t("next.posting.torrent.startSeeding"), yesNo(torrent.startSeeding)],
    [
      t("next.posting.torrent.trackers"),
      torrent.trackers.length
        ? torrent.trackers.map((tier) => tier.join(", ")).join(" | ")
        : EM_DASH,
    ],
    [
      t("next.posting.torrent.webSeeds"),
      torrent.webSeeds.length ? torrent.webSeeds.join(", ") : EM_DASH,
    ],
    [t("next.posting.torrent.comment"), torrent.comment ?? EM_DASH],
    [t("next.posting.torrent.infoSource"), torrent.source ?? EM_DASH],
    [t("next.posting.torrent.infoHashV1"), torrent.infoHashV1 ?? EM_DASH],
    [t("next.posting.torrent.infoHashV2"), torrent.infoHashV2 ?? EM_DASH],
  ];
}

/** Why a running job sends nothing now; read live, never a status. */
type PostingHoldCode =
  | "POSTING_HELD_UPLOAD_QUOTA"
  | "POSTING_HELD_UPLOAD_LIMIT_ZERO"
  | "POSTING_HELD_ROUTE_DOWN"
  | "POSTING_HELD_SERVER_UNREACHABLE"
  | "POSTING_HELD_SERVER_BACKING_OFF"
  | "POSTING_HELD_CONNECTIONS_BUSY"
  | "POSTING_HELD_SERVER_BUSY"
  | "POSTING_HELD_SERVER_REFUSED"
  | "POSTING_HELD_NOT_PERMITTED";

interface PostingHold {
  code: PostingHoldCode;
  egress: string | null;
}

interface FailedTry {
  server: string | null;
  /** Null, with `sends` and `messageIds`, for a try of no article. */
  messageId: string | null;
  stage: PostingStage;
  replyCode: number | null;
  replyText: string | null;
  sends: number | null;
  messageIds: number | null;
}

/** Job error codes with words of their own; others show the error text alone. */
const POSTING_ERROR_CODES: ReadonlySet<PostingErrorCode> =
  new Set<PostingErrorCode>([
    "POSTING_SERVER_REFUSED",
    "POSTING_NOT_PERMITTED",
  ]);

const POSTING_FAILURE_REASONS: ReadonlySet<PostingFailureReason> =
  new Set<PostingFailureReason>([
    "REJECTED",
    "CHECK_NEVER_FOUND",
    "RESENDS_EXHAUSTED",
    "SERVER_ERRORS_EXHAUSTED",
    "LOST_SENDS_EXHAUSTED",
    "INPUT_CHANGED",
    "INPUT_UNREADABLE",
  ]);

const POSTING_STAGES: ReadonlySet<PostingStage> = new Set<PostingStage>([
  "DIAL",
  "LOGIN",
  "AT_POST",
  "SENDING",
  "AWAITING_REPLY",
  "CHECK",
]);

/** A code in words when it has them, else the code itself. */
function codeText<Code extends string>(
  known: ReadonlySet<Code>,
  code: Code,
  words: (code: Code) => string,
): string {
  return known.has(code) ? words(code) : code;
}

/**
 * The rows of a failed part's last try. A try of no article (a server's
 * refusal) has no Message-ID, sends or Message-IDs rows.
 */
function failedTryRows(
  t: Translate,
  last: FailedTry,
): [string, string, string][] {
  const reply =
    last.replyCode === null
      ? EM_DASH
      : `${last.replyCode}${last.replyText ? ` ${last.replyText}` : ""}`;
  const rows: [string, string, string][] = [
    [
      postingIds.lastTry("server"),
      t("next.posting.lastTry.server"),
      last.server ?? EM_DASH,
    ],
  ];
  if (last.messageId !== null) {
    rows.push([
      postingIds.lastTry("message-id"),
      t("next.posting.lastTry.messageId"),
      last.messageId,
    ]);
  }
  rows.push(
    [
      postingIds.lastTryStage(last.stage),
      t("next.posting.lastTry.stage"),
      codeText(POSTING_STAGES, last.stage, (stage) =>
        t(`next.posting.stage.${stage}`),
      ),
    ],
    [postingIds.lastTry("reply"), t("next.posting.lastTry.reply"), reply],
  );
  if (last.sends !== null) {
    rows.push([
      postingIds.lastTry("sends"),
      t("next.posting.lastTry.sends"),
      formatCount(last.sends),
    ]);
  }
  if (last.messageIds !== null) {
    rows.push([
      postingIds.lastTry("message-ids"),
      t("next.posting.lastTry.messageIds"),
      formatCount(last.messageIds),
    ]);
  }
  return rows;
}

const HOLD_LABELS: Record<PostingHoldCode, string> = {
  POSTING_HELD_UPLOAD_QUOTA: "next.posting.hold.POSTING_HELD_UPLOAD_QUOTA",
  POSTING_HELD_UPLOAD_LIMIT_ZERO:
    "next.posting.hold.POSTING_HELD_UPLOAD_LIMIT_ZERO",
  POSTING_HELD_ROUTE_DOWN: "next.posting.hold.POSTING_HELD_ROUTE_DOWN",
  POSTING_HELD_SERVER_UNREACHABLE:
    "next.posting.hold.POSTING_HELD_SERVER_UNREACHABLE",
  POSTING_HELD_SERVER_BACKING_OFF:
    "next.posting.hold.POSTING_HELD_SERVER_BACKING_OFF",
  POSTING_HELD_CONNECTIONS_BUSY:
    "next.posting.hold.POSTING_HELD_CONNECTIONS_BUSY",
  POSTING_HELD_SERVER_BUSY: "next.posting.hold.POSTING_HELD_SERVER_BUSY",
  POSTING_HELD_SERVER_REFUSED: "next.posting.hold.POSTING_HELD_SERVER_REFUSED",
  POSTING_HELD_NOT_PERMITTED: "next.posting.hold.POSTING_HELD_NOT_PERMITTED",
};

/** The hold in words, with the egress that holds it when there is one. */
function holdText(t: Translate, hold: PostingHold): string {
  const reason = knownLabel(t, HOLD_LABELS, hold.code);
  return hold.egress ? `${reason} (${hold.egress})` : reason;
}

/**
 * The job's NZB, fetched rather than linked: the route wants the session's
 * auth header, which a plain anchor cannot carry. A failed job's NZB is
 * saved under the `.failed.nzb` name the route gives it.
 */
async function saveJobNzb(
  t: Translate,
  id: number,
  name: string,
  incomplete: boolean,
): Promise<string | null> {
  try {
    const response = await fetch(
      new URL(uploadNzbPath(id), document.baseURI).href,
      { headers: authHeaders(), credentials: "same-origin" },
    );
    if (!response.ok) {
      throw new Error(
        await readDownloadErrorMessage(response, t("next.posting.nzbFailed")),
      );
    }
    const file = `${name}${incomplete ? ".failed.nzb" : ".nzb"}`;
    await saveResponseAsDownload(response, file);
    return null;
  } catch (error) {
    return error instanceof Error ? error.message : t("next.posting.nzbFailed");
  }
}

/** A label and its value, as the download inspector lays them out. */
function Field({
  label,
  value,
  testId,
  tone = "text-wv-fg",
}: {
  label: string;
  value: ReactNode;
  testId?: string;
  tone?: string;
}) {
  return (
    <div className="flex gap-3">
      <span className="w-[104px] flex-none text-[12.5px] text-wv-muted">
        {label}
      </span>
      <span
        data-testid={testId}
        className={`min-w-0 flex-1 text-[12.5px] leading-[1.35] [overflow-wrap:anywhere] ${tone}`}
      >
        {value}
      </span>
    </div>
  );
}

function Section({ title, children }: { title?: string; children: ReactNode }) {
  return (
    <div className="flex flex-none flex-col gap-[9px] border-b border-wv-hairline px-5 py-[18px]">
      {title ? <Eyebrow tone="rail">{title}</Eyebrow> : null}
      {children}
    </div>
  );
}

/**
 * One upload job beside the list, as the download queue's inspector: where
 * it stands, what it has done, and what can be done to it.
 */
export function PostingInspector({
  id,
  onClose,
}: {
  id: number;
  /** Closes the inspector: its close button, Escape, or the job removed. */
  onClose: () => void;
}) {
  const t = useTranslate();
  const onCloseRef = useRef(onClose);
  useEffect(() => {
    onCloseRef.current = onClose;
  });
  // Escape closes the inspector, unless a dialog, a menu or a field takes it.
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key !== "Escape" || event.defaultPrevented) return;
      if (anyDialogOpen()) return;
      const target = event.target as HTMLElement | null;
      if (
        target?.isContentEditable ||
        target?.closest("input, textarea, select")
      )
        return;
      onCloseRef.current();
    };
    document.addEventListener("keydown", onKeyDown);
    return () => document.removeEventListener("keydown", onKeyDown);
  }, []);
  // In the Android app Back closes it too.
  useBackDismiss(true, () => onCloseRef.current());
  const [{ data, error, fetching }, reexecute] = useQuery<PostingJobDetailData>(
    { query: UPLOAD_JOB_QUERY, variables: { id } },
  );
  const [, pause] = useMutation(PAUSE_UPLOAD_JOB_MUTATION);
  const [, resume] = useMutation(RESUME_UPLOAD_JOB_MUTATION);
  const [, cancel] = useMutation(CANCEL_UPLOAD_JOB_MUTATION);
  const [, remove] = useMutation(REMOVE_UPLOAD_JOB_MUTATION);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);
  const [confirming, setConfirming] = useState<"cancel" | "remove" | null>(
    null,
  );
  const { control, admin } = usePostingAbilities();
  const torrentsOn = useUploadAddsOffered().torrent;
  const uploads = uploadsAvailable(useUploadPresence());
  const trackerFile = useRef<HTMLInputElement>(null);

  const job = data?.uploadJob ?? null;
  // Only this job. Polled while its status can move by itself; otherwise
  // read once on each upload presence change and on return to the tab, and
  // after an action taken here. A job gone by then shows as not found.
  useUploadRefresh(
    () => void reexecute({ requestPolicy: "network-only" }),
    POSTING_DETAIL_REFRESH_MS,
    job !== null && postingChangesItself(job.status),
  );

  const frame = (children: ReactNode) => (
    <aside
      data-testid={postingIds.inspector}
      className="flex max-h-[46vh] min-h-0 w-full flex-none flex-col border-t border-wv-line-strong bg-wv-input xl:max-h-none xl:w-[344px] xl:border-t-0 xl:border-l"
    >
      {children}
    </aside>
  );
  const closeButton = (
    <button
      type="button"
      onClick={onClose}
      data-testid={postingIds.inspectorClose}
      aria-label={t("next.networking.close")}
      title={t("next.networking.close")}
      className="flex size-7 flex-none cursor-pointer items-center justify-center text-wv-muted hover:text-wv-fg"
    >
      <Icon name="close" size={16} />
    </button>
  );
  if (!job) {
    return frame(
      <div className="flex flex-col gap-3 px-5 py-[22px]">
        <div className="-mt-[5px] -mr-[9px] flex items-center justify-between">
          <Eyebrow tone="rail">{t("next.inspector.selected")}</Eyebrow>
          {closeButton}
        </div>
        <div className="text-[12.5px] text-wv-muted">
          {error && !data
            ? postingRefusal(t, error)
            : !data
              ? fetching
                ? t("next.common.loading")
                : ""
              : t("next.posting.jobGone")}
        </div>
      </div>,
    );
  }

  const act = async (
    run: (variables: { id: number }) => Promise<{
      error?: Parameters<typeof postingRefusal>[1];
    }>,
    after?: () => void,
  ) => {
    setBusy(true);
    setNotice(null);
    const result = await run({ id });
    setBusy(false);
    if (result.error) {
      setNotice(postingRefusal(t, result.error));
      return;
    }
    if (after) after();
    else void reexecute({ requestPolicy: "network-only" });
  };

  const progress = job.progress;
  const status = progress?.phase ?? job.status;
  const statusLabel = t(uploadStatusKey(job.kind, status));
  const torrent = job.kind === "TORRENT" ? job.torrent : null;
  const rows: [string, string, string][] = torrent
    ? [
        [
          postingIds.field("status"),
          t("next.posting.statusColumn"),
          statusLabel,
        ],
        [
          postingIds.field("hashed"),
          t("next.posting.hashedPieces"),
          progress?.hashedPieces != null
            ? `${formatCount(progress.hashedPieces)} / ${formatCount(torrent.totalPieces)}`
            : formatCount(torrent.totalPieces),
        ],
        [
          postingIds.field("size"),
          t("next.posting.size"),
          formatSize(job.totalBytes),
        ],
        [
          postingIds.field("elapsed"),
          t("next.posting.elapsed"),
          formatDuration((progress?.elapsedMs ?? job.elapsedMs) / 1000),
        ],
        [
          postingIds.field("tags"),
          t("next.tags.title"),
          job.tags.length ? job.tags.join(", ") : EM_DASH,
        ],
      ]
    : [
        [
          postingIds.field("status"),
          t("next.posting.statusColumn"),
          statusLabel,
        ],
        ...(progress?.hold
          ? ([
              [
                postingIds.jobHold(progress.hold.code),
                t("next.posting.heldBy"),
                holdText(t, progress.hold),
              ],
            ] as [string, string, string][])
          : []),
        [
          postingIds.field("posted"),
          t("next.posting.postedArticles"),
          `${formatCount(progress?.postedArticles ?? job.postedArticles)} / ${formatCount(job.totalArticles)}`,
        ],
        ...(progress
          ? ([
              [
                postingIds.field("sent"),
                t("next.posting.sentArticles"),
                formatCount(progress.sentArticles),
              ],
              [
                postingIds.field("checked"),
                t("next.posting.checkedArticles"),
                formatCount(progress.checkedArticles),
              ],
              [
                postingIds.field("bytes"),
                t("next.posting.sentBytes"),
                formatSize(progress.bytes),
              ],
            ] as [string, string, string][])
          : postingSettled(job.status)
            ? ([
                [
                  postingIds.field("sent"),
                  t("next.posting.sentArticles"),
                  formatCount(job.acceptedArticles),
                ],
              ] as [string, string, string][])
            : []),
        [
          postingIds.field("size"),
          t("next.posting.size"),
          formatSize(job.totalBytes),
        ],
        [
          postingIds.field("failed-tries"),
          t("next.posting.failedTries"),
          formatCount(progress?.failedTries ?? job.failedTries),
        ],
        [
          postingIds.field("reposts"),
          t("next.posting.reposts"),
          formatCount(progress?.reposts ?? job.reposts),
        ],
        [
          postingIds.field("elapsed"),
          t("next.posting.elapsed"),
          formatDuration((progress?.elapsedMs ?? job.elapsedMs) / 1000),
        ],
        [
          postingIds.field("profile"),
          t("next.posting.profile"),
          job.profileName ?? EM_DASH,
        ],
        [postingIds.field("base-dir"), t("next.posting.baseDir"), job.baseDir],
        [
          postingIds.field("tags"),
          t("next.tags.title"),
          job.tags.length ? job.tags.join(", ") : EM_DASH,
        ],
      ];
  // A torrent job resumes only while torrents are on: the server refuses it otherwise.
  const resumable =
    uploads &&
    postingResumable(job.status) &&
    (job.kind !== "TORRENT" || torrentsOn);

  const done =
    status === "POSTED" || status === "CREATED"
      ? 100
      : torrent
        ? progress?.hashedPieces != null && torrent.totalPieces > 0
          ? (progress.hashedPieces / torrent.totalPieces) * 100
          : 0
        : job.totalArticles > 0
          ? ((progress?.postedArticles ?? job.postedArticles) /
              job.totalArticles) *
            100
          : 0;
  const color = status === "FAILED" ? WV.error : WV.accent;
  const full = "w-full justify-center";

  return frame(
    <>
      <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
        <div className="flex flex-none flex-col gap-3 border-b border-wv-hairline px-5 py-[22px]">
          <div className="-mt-[5px] -mr-[9px] flex items-center justify-between">
            <Eyebrow tone="rail">{t("next.inspector.selected")}</Eyebrow>
            {closeButton}
          </div>
          <div className="font-wv-title text-[15px] leading-[1.35] font-semibold tracking-[-0.01em] [overflow-wrap:anywhere] text-wv-strong">
            {job.name}
          </div>
          <div
            className="mt-1 flex items-center gap-3"
            data-testid={postingIds.jobStatus(status)}
          >
            <Bar
              percent={done}
              color={color}
              height={16}
              className="flex-1"
              label={statusLabel}
            />
            <span className="w-[34px] flex-none text-right font-wv-mono text-[11.5px] text-wv-secondary">
              {Math.floor(done)}%
            </span>
          </div>
        </div>

        {job.errorCode ? (
          <Section title={t("next.posting.error")}>
            <span
              className="font-wv-mono text-[11.5px] text-wv-faint"
              data-testid={postingIds.errorCode(job.errorCode)}
            >
              {job.errorCode}
            </span>
            {POSTING_ERROR_CODES.has(job.errorCode) ? (
              <p className="text-[12.5px] text-wv-error-text">
                {t(`next.posting.errorCode.${job.errorCode}`)}
              </p>
            ) : null}
            {job.errorReason ? (
              <p
                className="text-[12.5px] text-wv-error-text"
                data-reason={job.errorReason}
                data-testid={postingIds.errorReason(job.errorReason)}
              >
                {codeText(POSTING_FAILURE_REASONS, job.errorReason, (reason) =>
                  t(`next.posting.reason.${reason}`),
                )}
              </p>
            ) : null}
            <p
              className="text-[12.5px] [overflow-wrap:anywhere] text-wv-error-text"
              data-testid={postingIds.errorText}
            >
              {job.errorText ?? job.errorCode}
            </p>
          </Section>
        ) : null}

        <Section>
          {rows.map(([testId, label, value]) => (
            <Field key={label} label={label} value={value} testId={testId} />
          ))}
        </Section>

        {job.hasArchivePassword ? (
          <Section>
            <Field
              label={t("next.posting.archivePassword")}
              value={<JobPassword id={job.id} admin={admin} />}
            />
            <Field
              label={t("next.posting.passwordInNzbShort")}
              value={
                job.passwordInNzb ? t("next.common.yes") : t("next.common.no")
              }
              testId={postingIds.jobPasswordPlace}
            />
          </Section>
        ) : null}

        {job.failedTry ? (
          <Section title={t("next.posting.lastTry")}>
            {failedTryRows(t, job.failedTry).map(([testId, label, value]) => (
              <Field key={label} label={label} value={value} testId={testId} />
            ))}
          </Section>
        ) : null}

        {torrent ? (
          <Section title={t("next.posting.torrent.title")}>
            {torrentRows(t, torrent).map(([label, value]) => (
              <Field key={label} label={label} value={value} />
            ))}
            {torrent.seedJobId !== null ? (
              <Field
                label={t("next.posting.torrent.seeding")}
                value={
                  <Link
                    to={`/jobs/${torrent.seedJobId}`}
                    className="text-wv-accent hover:text-wv-accent-hover"
                  >
                    {t("next.posting.openTorrent")}
                  </Link>
                }
              />
            ) : null}
          </Section>
        ) : null}

        {job.postingServers ? (
          <Section title={t("next.providers.servers")}>
            {job.postingServers.length ? (
              job.postingServers.map((server) => (
                <Field
                  key={server.serverId}
                  label={server.host}
                  value={
                    server.mayPost
                      ? postingRouteText(t, server)
                      : t("next.posting.serverPostingDisabled")
                  }
                />
              ))
            ) : (
              <p className="text-[12.5px] text-wv-muted">
                {t("next.posting.noPostingServers")}
              </p>
            )}
          </Section>
        ) : null}
      </div>

      <div className="flex flex-none flex-col gap-[10px] border-t border-wv-hairline px-5 py-[18px]">
        {notice === null ? null : (
          <div role="status" className="text-[12px] text-wv-muted">
            {notice}
          </div>
        )}
        {control && (postingPausable(job.status) || resumable) ? (
          <div className="flex flex-wrap gap-[10px]">
            {postingPausable(job.status) ? (
              <SecondaryButton
                icon="pause"
                className="flex-auto justify-center"
                disabled={busy}
                onClick={() => void act(pause)}
                testId={postingIds.jobPause}
              >
                {t("action.pause")}
              </SecondaryButton>
            ) : null}
            {resumable ? (
              <SecondaryButton
                icon="resume"
                className="flex-auto justify-center"
                disabled={busy}
                onClick={() => void act(resume)}
                testId={postingIds.jobResume}
              >
                {t("action.resume")}
              </SecondaryButton>
            ) : null}
          </div>
        ) : null}
        {job.nzbLength !== null &&
        (job.status === "POSTED" || job.nzbIncomplete) ? (
          <SecondaryButton
            icon="downloadFile"
            className={full}
            disabled={busy}
            onClick={() =>
              void saveJobNzb(t, job.id, job.name, job.nzbIncomplete).then(
                setNotice,
              )
            }
            testId={postingIds.jobNzb}
          >
            {job.nzbIncomplete
              ? t("next.posting.downloadFailedNzb")
              : t("next.posting.downloadNzb")}
          </SecondaryButton>
        ) : null}
        {control && job.status === "CREATED" && torrent ? (
          <SecondaryButton
            testId={testIds.tableAction("torrent-download")}
            icon="downloadFile"
            className={full}
            disabled={busy}
            onClick={() =>
              void saveJobTorrent(t, job.id, job.name).then(setNotice)
            }
          >
            {t("next.posting.downloadTorrent")}
          </SecondaryButton>
        ) : null}
        {control && job.status === "CREATED" && torrent ? (
          <>
            <input
              ref={trackerFile}
              type="file"
              accept=".torrent,application/x-bittorrent"
              className="hidden"
              onChange={(event: ChangeEvent<HTMLInputElement>) => {
                const file = event.target.files?.[0];
                event.target.value = "";
                if (!file) return;
                setBusy(true);
                setNotice(null);
                void addTrackerTorrent(t, job.id, file).then((said) => {
                  setBusy(false);
                  setNotice(said);
                  void reexecute({ requestPolicy: "network-only" });
                });
              }}
            />
            <SecondaryButton
              icon="chooseFile"
              className={full}
              disabled={busy || !torrentsOn}
              onClick={() => trackerFile.current?.click()}
            >
              {t("next.posting.addTrackerTorrent")}
            </SecondaryButton>
          </>
        ) : null}
        {control && postingCancellable(job.status) ? (
          <DangerButton
            icon="cancelDownload"
            className={full}
            disabled={busy}
            onClick={() => setConfirming("cancel")}
            testId={postingIds.jobCancel}
          >
            {t("action.cancel")}
          </DangerButton>
        ) : null}
        {control && postingRemovable(job.status) ? (
          <DangerButton
            icon="remove"
            className={full}
            disabled={busy}
            onClick={() => setConfirming("remove")}
            testId={postingIds.jobRemove}
          >
            {t("next.posting.remove")}
          </DangerButton>
        ) : null}
      </div>

      <ConfirmDialog
        open={confirming === "cancel"}
        testId={testIds.dialog(postingIds.cancelDialog)}
        title={t("next.posting.cancelJob")}
        note={job.name}
        busy={busy}
        destructive
        confirmLabel={t("next.posting.cancelJob")}
        dismissLabel={t("next.posting.keepJob")}
        body={t("next.posting.cancelBody", { name: job.name })}
        onConfirm={() => void act(cancel).then(() => setConfirming(null))}
        onDismiss={() => setConfirming(null)}
      />
      <ConfirmDialog
        open={confirming === "remove"}
        testId={testIds.dialog(postingIds.removeDialog)}
        title={t("next.posting.remove")}
        note={job.name}
        busy={busy}
        destructive
        confirmLabel={t("next.posting.remove")}
        body={t("next.posting.removeBody", { name: job.name })}
        onConfirm={() =>
          void act(remove, () => onCloseRef.current()).then(() =>
            setConfirming(null),
          )
        }
        onDismiss={() => setConfirming(null)}
      />
    </>,
  );
}
