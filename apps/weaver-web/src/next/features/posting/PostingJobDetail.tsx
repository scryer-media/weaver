// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState } from "react";
import { useNavigate } from "react-router";
import { useMutation, useQuery } from "urql";
import { authHeaders } from "@/graphql/client";
import {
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
import { PostingServers } from "./PostingServers";
import { postingRefusal } from "./refusal";
import { usePostingAbilities } from "./use-posting-abilities";
import { useUploadRefresh } from "./use-upload-refresh";
import {
  DetailBlock,
  EmptyState,
  KeyValueRow,
  StateChip,
} from "../../components/chrome";
import { ConfirmDialog } from "../../components/ConfirmDialog";
import { SecondaryButton } from "../../components/controls";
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
  postingSettled,
  uploadNzbPath,
  type PostingServerRoute,
  type UploadJobStatus,
} from "./data";

/** How often a job whose status can move by itself is read again, while the tab is visible. */
export const POSTING_DETAIL_REFRESH_MS = 2_000;

interface PostingJobDetailData {
  uploadJob: {
    id: number;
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
    errorCode: string | null;
    errorText: string | null;
    /** A failed job's stable reason beside its code. */
    errorReason: string | null;
    /** The last try of the part a failed job did not deliver. */
    failedTry: FailedTry | null;
    nzbLength: number | null;
    /** A failed job's NZB, of only the articles accepted before it failed. */
    nzbIncomplete: boolean;
    tags: string[];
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
      hold: PostingHold | null;
    } | null;
  } | null;
}

/** Why a running job sends nothing now; read live, never a status. */
interface PostingHold {
  code: string;
  egress: string | null;
}

interface FailedTry {
  server: string | null;
  /** Null, with `sends` and `messageIds`, for a try of no article. */
  messageId: string | null;
  stage: string;
  replyCode: number | null;
  replyText: string | null;
  sends: number | null;
  messageIds: number | null;
}

/** Job error codes with words of their own; others show the error text alone. */
const POSTING_ERROR_CODES = new Set([
  "POSTING_SERVER_REFUSED",
  "POSTING_NOT_PERMITTED",
]);

const POSTING_FAILURE_REASONS = new Set([
  "REJECTED",
  "CHECK_NEVER_FOUND",
  "RESENDS_EXHAUSTED",
  "SERVER_ERRORS_EXHAUSTED",
  "LOST_SENDS_EXHAUSTED",
  "INPUT_CHANGED",
  "INPUT_UNREADABLE",
]);

const POSTING_STAGES = new Set([
  "DIAL",
  "LOGIN",
  "AT_POST",
  "SENDING",
  "AWAITING_REPLY",
  "CHECK",
]);

/** A code in words when it has them, else the code itself. */
function codeText(
  known: Set<string>,
  code: string,
  words: (code: string) => string,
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

const POSTING_HOLD_CODES = new Set([
  "POSTING_HELD_UPLOAD_QUOTA",
  "POSTING_HELD_UPLOAD_LIMIT_ZERO",
  "POSTING_HELD_ROUTE_DOWN",
  "POSTING_HELD_SERVER_UNREACHABLE",
  "POSTING_HELD_SERVER_BACKING_OFF",
  "POSTING_HELD_CONNECTIONS_BUSY",
  "POSTING_HELD_NOT_PERMITTED",
  "POSTING_HELD_SERVER_REFUSED",
  "POSTING_HELD_SERVER_BUSY",
]);

/** The hold in words, with the egress that holds it when there is one. */
function holdText(t: Translate, hold: PostingHold): string {
  const reason = POSTING_HOLD_CODES.has(hold.code)
    ? t(`next.posting.hold.${hold.code}`)
    : hold.code;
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
): Promise<string> {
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
    return t("next.posting.nzbSaved", { name });
  } catch (error) {
    return error instanceof Error ? error.message : t("next.posting.nzbFailed");
  }
}

/** One upload job: where it stands, what it has done, and what can be done to it. */
export function PostingJobDetail({ id }: { id: number }) {
  const t = useTranslate();
  const navigate = useNavigate();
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
  const { control } = usePostingAbilities();

  const job = data?.uploadJob ?? null;
  // Only this job. Polled while its status can move by itself; otherwise
  // read once on each upload presence change and on return to the tab, and
  // after an action taken here. A job gone by then shows as not found.
  useUploadRefresh(
    () => void reexecute({ requestPolicy: "network-only" }),
    POSTING_DETAIL_REFRESH_MS,
    job !== null && postingChangesItself(job.status),
  );

  if (error && !data) {
    return (
      <EmptyState
        title={t("next.posting.jobFailed")}
        body={postingRefusal(t, error)}
      />
    );
  }
  if (!data) {
    return (
      <EmptyState loading={fetching} title={t("next.common.loading")} body="" />
    );
  }
  if (!job) {
    return (
      <EmptyState
        title={t("next.posting.jobGone")}
        body={t("next.posting.jobGoneBody")}
      />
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
  const rows: [string, string, string][] = [
    [
      postingIds.field("status"),
      t("next.posting.statusColumn"),
      t(`next.posting.status.${status}`),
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

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
      <DetailBlock
        title={job.name}
        right={
          <StateChip
            label={t(`next.posting.status.${status}`)}
            tone={status === "FAILED" ? "bad" : "ok"}
            testId={postingIds.jobStatus(status)}
          />
        }
      >
        <div className="flex flex-wrap gap-2">
          {control && postingPausable(job.status) ? (
            <SecondaryButton
              icon="pause"
              disabled={busy}
              onClick={() => void act(pause)}
              testId={postingIds.jobPause}
            >
              {t("action.pause")}
            </SecondaryButton>
          ) : null}
          {control && postingResumable(job.status) ? (
            <SecondaryButton
              icon="resume"
              disabled={busy}
              onClick={() => void act(resume)}
              testId={postingIds.jobResume}
            >
              {t("action.resume")}
            </SecondaryButton>
          ) : null}
          {control && postingCancellable(job.status) ? (
            <SecondaryButton
              icon="cancelDownload"
              disabled={busy}
              onClick={() => setConfirming("cancel")}
              testId={postingIds.jobCancel}
            >
              {t("action.cancel")}
            </SecondaryButton>
          ) : null}
          {job.nzbLength !== null &&
          (job.status === "POSTED" || job.nzbIncomplete) ? (
            <SecondaryButton
              icon="downloadFile"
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
          {control && postingRemovable(job.status) ? (
            <SecondaryButton
              icon="remove"
              disabled={busy}
              onClick={() => setConfirming("remove")}
              testId={postingIds.jobRemove}
            >
              {t("next.posting.remove")}
            </SecondaryButton>
          ) : null}
        </div>
        {notice ? (
          <p role="status" className="pt-3 text-[12.5px] text-wv-muted">
            {notice}
          </p>
        ) : null}
      </DetailBlock>
      {job.errorCode ? (
        <DetailBlock
          title={t("next.posting.error")}
          note={
            <span data-testid={postingIds.errorCode(job.errorCode)}>
              {job.errorCode}
            </span>
          }
        >
          {POSTING_ERROR_CODES.has(job.errorCode) ? (
            <p className="text-[13px] text-wv-error-text">
              {t(`next.posting.errorCode.${job.errorCode}`)}
            </p>
          ) : null}
          {job.errorReason ? (
            <p
              className="text-[13px] text-wv-error-text"
              data-reason={job.errorReason}
              data-testid={postingIds.errorReason(job.errorReason)}
            >
              {codeText(POSTING_FAILURE_REASONS, job.errorReason, (reason) =>
                t(`next.posting.reason.${reason}`),
              )}
            </p>
          ) : null}
          <p
            className="text-[13px] text-wv-error-text"
            data-testid={postingIds.errorText}
          >
            {job.errorText ?? job.errorCode}
          </p>
        </DetailBlock>
      ) : null}
      {job.failedTry ? (
        <DetailBlock title={t("next.posting.lastTry")}>
          {failedTryRows(t, job.failedTry).map(([testId, label, value]) => (
            <KeyValueRow
              key={label}
              label={label}
              value={value}
              testId={testId}
            />
          ))}
        </DetailBlock>
      ) : null}
      <DetailBlock title={t("next.posting.progress")}>
        {rows.map(([testId, label, value]) => (
          <KeyValueRow
            key={label}
            label={label}
            value={value}
            testId={testId}
          />
        ))}
      </DetailBlock>
      {job.postingServers ? (
        <PostingServers servers={job.postingServers} />
      ) : null}

      <ConfirmDialog
        open={confirming === "cancel"}
        testId={testIds.dialog(postingIds.cancelDialog)}
        title={t("next.posting.cancelJob")}
        note={job.name}
        busy={busy}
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
        confirmLabel={t("next.posting.remove")}
        body={t("next.posting.removeBody", { name: job.name })}
        onConfirm={() =>
          void act(remove, () => void navigate("/upload")).then(() =>
            setConfirming(null),
          )
        }
        onDismiss={() => setConfirming(null)}
      />
    </div>
  );
}
