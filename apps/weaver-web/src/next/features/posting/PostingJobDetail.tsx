// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState, type ChangeEvent } from "react";
import { Link, useNavigate } from "react-router";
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
import { postingRefusal } from "./refusal";
import { usePostingAbilities } from "./use-posting-abilities";
import { useUploadAddsOffered } from "../../data/use-posting-shown";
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
  uploadNzbPath,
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
    failedTries: number;
    reposts: number;
    elapsedMs: number;
    errorCode: string | null;
    errorText: string | null;
    nzbLength: number | null;
    /** A failed job's NZB, of only the articles accepted before it failed. */
    nzbIncomplete: boolean;
    tags: string[];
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
): Promise<string> {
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
    return t("next.posting.torrentFileSaved", { name });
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
interface PostingHold {
  code: string;
  egress: string | null;
}

const POSTING_HOLD_CODES = new Set([
  "POSTING_HELD_UPLOAD_QUOTA",
  "POSTING_HELD_UPLOAD_LIMIT_ZERO",
  "POSTING_HELD_ROUTE_DOWN",
  "POSTING_HELD_SERVER_UNREACHABLE",
  "POSTING_HELD_CONNECTIONS_BUSY",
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
  const torrentsOn = useUploadAddsOffered().torrent;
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
  const statusLabel = t(uploadStatusKey(job.kind, status));
  const torrent = job.kind === "TORRENT" ? job.torrent : null;
  const rows: [string, string][] = torrent
    ? [
        [t("next.posting.statusColumn"), statusLabel],
        [
          t("next.posting.hashedPieces"),
          progress?.hashedPieces != null
            ? `${formatCount(progress.hashedPieces)} / ${formatCount(torrent.totalPieces)}`
            : formatCount(torrent.totalPieces),
        ],
        [t("next.posting.size"), formatSize(job.totalBytes)],
        [
          t("next.posting.elapsed"),
          formatDuration((progress?.elapsedMs ?? job.elapsedMs) / 1000),
        ],
        [t("next.tags.title"), job.tags.length ? job.tags.join(", ") : EM_DASH],
      ]
    : [
        [t("next.posting.statusColumn"), statusLabel],
        ...(progress?.hold
          ? ([[t("next.posting.heldBy"), holdText(t, progress.hold)]] as [
              string,
              string,
            ][])
          : []),
        [
          t("next.posting.postedArticles"),
          `${formatCount(progress?.postedArticles ?? job.postedArticles)} / ${formatCount(job.totalArticles)}`,
        ],
        ...(progress
          ? ([
              [
                t("next.posting.sentArticles"),
                formatCount(progress.sentArticles),
              ],
              [
                t("next.posting.checkedArticles"),
                formatCount(progress.checkedArticles),
              ],
              [t("next.posting.sentBytes"), formatSize(progress.bytes)],
            ] as [string, string][])
          : []),
        [t("next.posting.size"), formatSize(job.totalBytes)],
        [
          t("next.posting.failedTries"),
          formatCount(progress?.failedTries ?? job.failedTries),
        ],
        [
          t("next.posting.reposts"),
          formatCount(progress?.reposts ?? job.reposts),
        ],
        [
          t("next.posting.elapsed"),
          formatDuration((progress?.elapsedMs ?? job.elapsedMs) / 1000),
        ],
        [t("next.posting.profile"), job.profileName ?? EM_DASH],
        [t("next.posting.baseDir"), job.baseDir],
        [t("next.tags.title"), job.tags.length ? job.tags.join(", ") : EM_DASH],
      ];
  // A torrent job resumes only while torrents are on: the server refuses it otherwise.
  const resumable =
    postingResumable(job.status) && (job.kind !== "TORRENT" || torrentsOn);

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
      <DetailBlock
        title={job.name}
        right={
          <StateChip
            label={statusLabel}
            tone={status === "FAILED" ? "bad" : "ok"}
          />
        }
      >
        <div className="flex flex-wrap gap-2">
          {control && postingPausable(job.status) ? (
            <SecondaryButton
              icon="pause"
              disabled={busy}
              onClick={() => void act(pause)}
            >
              {t("action.pause")}
            </SecondaryButton>
          ) : null}
          {control && resumable ? (
            <SecondaryButton
              icon="resume"
              disabled={busy}
              onClick={() => void act(resume)}
            >
              {t("action.resume")}
            </SecondaryButton>
          ) : null}
          {control && postingCancellable(job.status) ? (
            <SecondaryButton
              icon="cancelDownload"
              disabled={busy}
              onClick={() => setConfirming("cancel")}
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
            >
              {job.nzbIncomplete
                ? t("next.posting.downloadFailedNzb")
                : t("next.posting.downloadNzb")}
            </SecondaryButton>
          ) : null}
          {control && job.status === "CREATED" && torrent ? (
            <SecondaryButton
              icon="downloadFile"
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
                disabled={busy || !torrentsOn}
                onClick={() => trackerFile.current?.click()}
              >
                {t("next.posting.addTrackerTorrent")}
              </SecondaryButton>
            </>
          ) : null}
          {control && postingRemovable(job.status) ? (
            <SecondaryButton
              icon="remove"
              disabled={busy}
              onClick={() => setConfirming("remove")}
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
        <DetailBlock title={t("next.posting.error")} note={job.errorCode}>
          <p className="text-[13px] text-wv-error-text">
            {job.errorText ?? job.errorCode}
          </p>
        </DetailBlock>
      ) : null}
      <DetailBlock title={t("next.posting.progress")}>
        {rows.map(([label, value]) => (
          <KeyValueRow key={label} label={label} value={value} />
        ))}
      </DetailBlock>
      {torrent ? (
        <DetailBlock title={t("next.posting.torrent.title")}>
          {torrentRows(t, torrent).map(([label, value]) => (
            <KeyValueRow key={label} label={label} value={value} />
          ))}
          {torrent.seedJobId !== null ? (
            <KeyValueRow
              label={t("next.posting.torrent.seeding")}
              value={
                <Link to={`/jobs/${torrent.seedJobId}`}>
                  {t("next.posting.openTorrent")}
                </Link>
              }
            />
          ) : null}
        </DetailBlock>
      ) : null}

      <ConfirmDialog
        open={confirming === "cancel"}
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
