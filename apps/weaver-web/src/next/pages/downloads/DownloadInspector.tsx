// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { isOneOf } from "../../data/named";
import { useEffect, useRef, useState, type ReactNode } from "react";
import { Link, useNavigate } from "react-router";
import { useClient, useMutation, useQuery } from "urql";
import {
  CANCEL_JOB_MUTATION,
  CANCEL_JOB_POST_PROCESSING_MUTATION,
  JOB_OUTPUT_FILES_INSPECTOR_QUERY,
  PAUSE_JOB_MUTATION,
  RECHECK_TORRENT_MUTATION,
  RESUME_JOB_MUTATION,
  SET_TORRENT_FORCED_MUTATION,
  SET_TORRENT_SUPER_SEEDING_MUTATION,
  MOVE_JOB_TO_TOP_MUTATION,
  UPDATE_JOBS_MUTATION,
} from "@/graphql/queries";
import { useBackDismiss } from "@/lib/android-back";
import { useTranslate } from "@/lib/context/translate-context";
import {
  criticalHealthMilli,
  HEALTH_TONE_CLASS,
  healthTone,
} from "@/lib/health-tone";
import {
  JOB_PRIORITIES,
  type JobPriority,
  type JobData,
} from "@/lib/job-types";
import { statusToken } from "@/lib/status-tokens";
import {
  torrentErrorText,
  torrentStateLabelKey,
  type TorrentSummaryData,
} from "@/lib/torrents";
import { pathBelow } from "@/lib/path-below";
import { Eyebrow } from "@/next/components/chrome";
import { ConfirmDialog } from "@/next/components/ConfirmDialog";
import { anyDialogOpen } from "@/next/components/Dialog";
import { useConfirmOnce } from "@/next/components/ConfirmOnce";
import {
  DangerButton,
  SecondaryButton,
  Select,
  Toggle,
} from "@/next/components/controls";
import { Icon } from "@/next/components/icons";
import { PathText } from "@/next/components/PathText";
import { PhaseBars, useJobProgress } from "@/next/components/PhaseBars";
import {
  EM_DASH,
  formatCount,
  formatDuration,
  formatRate,
  formatSize,
} from "@/next/data/format";
import { CONFIRM_ONCE } from "@/next/data/confirm-once";
import { LIST_PAGE_SIZE } from "@/next/data/list-pages";
import { useNextData } from "@/next/data/next-data";
import { useScriptsOffered } from "@/next/data/use-scripts-offered";
import { statusDetail, useStatusLabel } from "@/next/data/status";
import { SupportReportActions } from "@/next/features/SupportReportActions";
import {
  FilesMissingDialog,
  isFilesMissing,
  stillFilesMissing,
} from "@/next/features/torrents/FilesMissingDialog";
import { TorrentRemoveDialog } from "@/next/features/torrents/TorrentRemoveDialog";
import { copyMagnetLinks } from "@/next/features/torrents/copy-magnet";
import { torrentIds } from "@/next/testids";

interface OutputFile {
  name: string;
  path: string;
  sizeBytes: number;
}

interface OutputFilesResponse {
  jobOutputFiles: {
    outputDir: string | null;
    files: OutputFile[];
    totalCount: number;
  } | null;
}

/** Priority rides in the job's metadata; anything unset or unknown is Normal. */
function jobPriority(job: JobData): JobPriority {
  const raw = job.metadata
    .find((entry) => entry.key === "priority")
    ?.value?.toUpperCase();
  return isOneOf(JOB_PRIORITIES, raw) ? raw : "NORMAL";
}

function EditField({
  label,
  children,
}: {
  label: string;
  children: ReactNode;
}) {
  return (
    <div className="flex items-center gap-3">
      <span className="w-[104px] flex-none text-[12.5px] text-wv-muted">
        {label}
      </span>
      <div className="min-w-0 flex-1">{children}</div>
    </div>
  );
}

function Field({
  label,
  value,
  title,
  tone = "text-wv-fg",
  wrap = false,
}: {
  label: string;
  value: string;
  title?: string;
  tone?: string;
  /** Break a long value over lines instead of cutting it off. */
  wrap?: boolean;
}) {
  return (
    <div className="flex gap-3">
      <span className="w-[104px] flex-none text-[12.5px] text-wv-muted">
        {label}
      </span>
      <span
        title={title ?? value}
        className={`min-w-0 flex-1 text-[12.5px] ${wrap ? "leading-[1.35] [overflow-wrap:anywhere]" : "truncate"} ${tone}`}
      >
        {value}
      </span>
    </div>
  );
}

/** `value / goal`, or the value alone when there is no goal. */
function againstGoal(value: string, goal: string | null): string {
  return goal === null ? value : `${value} / ${goal}`;
}

/**
 * A usenet job's own figures: what came of what was posted, and its
 * integrity once its checks have read it.
 */
function UsenetFields({
  job,
  rate,
  eta,
}: {
  job: JobData;
  rate: number;
  eta: string;
}) {
  const t = useTranslate();
  const token = statusToken(job.status);
  // Damage is known once the job is past its download.
  const checked =
    token !== "downloading" && token !== "queued" && token !== "paused";
  const integrity = !checked
    ? { value: t("next.job.verifiesAfter"), tone: "text-wv-muted" }
    : {
        value: `${(job.health / 10).toFixed(1)}% — ${
          job.failedBytes > 0
            ? t("next.job.neverRecovered", {
                size: formatSize(job.failedBytes),
              })
            : t("next.job.noDamage")
        }`,
        tone: HEALTH_TONE_CLASS[
          healthTone(
            job.health,
            criticalHealthMilli(job.totalBytes, job.optionalRecoveryBytes),
          )
        ],
      };
  return (
    <>
      <Field
        label={t("next.job.downloaded")}
        value={`${formatSize(job.downloadedBytes)} ${t("next.job.ofPosted", { size: formatSize(job.totalBytes) })}`}
      />
      <Field
        label={t("next.job.integrity")}
        value={integrity.value}
        tone={integrity.tone}
      />
      <Field
        label={t("next.inspector.rate")}
        value={rate > 0 ? formatRate(rate) : EM_DASH}
      />
      <Field label={t("next.common.timeLeft")} value={eta} />
    </>
  );
}

/**
 * A torrent's own figures: both directions of its rate, and once it is
 * whole, its ratio and seeding time against the goals it seeds to.
 */
function TorrentFields({
  job,
  torrent,
  rate,
  eta,
}: {
  job: JobData;
  torrent: TorrentSummaryData | null;
  rate: number;
  eta: string;
}) {
  const t = useTranslate();
  const whole = job.progress >= 1;
  const upload = torrent?.uploadBps ?? 0;
  const rates = [
    rate > 0 ? `↓ ${formatRate(rate)}` : null,
    upload > 0 ? `↑ ${formatRate(upload)}` : null,
  ].filter((part) => part !== null);
  const policy = torrent?.seedingPolicy;
  const seeded =
    torrent === null
      ? 0
      : policy?.seedTimeCounting === "CONSECUTIVE"
        ? torrent.consecutiveSeedingSeconds
        : torrent.seedingSeconds;
  return (
    <>
      {whole ? null : (
        <Field
          label={t("next.job.downloaded")}
          value={`${formatSize(job.downloadedBytes)} ${t("next.job.ofTotal", { size: formatSize(job.totalBytes) })}`}
        />
      )}
      <Field
        label={t("next.inspector.rate")}
        value={rates.length > 0 ? rates.join(" · ") : EM_DASH}
      />
      {whole ? null : <Field label={t("next.common.timeLeft")} value={eta} />}
      {torrent === null ? null : (
        <Field
          label={t("next.torrent.shareRatio")}
          value={againstGoal(
            torrent.ratio.toFixed(2),
            policy?.ratioGoal == null ? null : policy.ratioGoal.toFixed(2),
          )}
        />
      )}
      {torrent === null || !whole ? null : (
        <Field
          label={t("next.inspector.seedingTime")}
          value={againstGoal(
            formatDuration(seeded),
            policy?.seedTimeGoalMinutes == null
              ? null
              : formatDuration(policy.seedTimeGoalMinutes * 60),
          )}
        />
      )}
    </>
  );
}

/**
 * The 344px inspector.
 *
 * It scrolls on its own and pins the action block below that scroller, so the
 * three buttons stay reachable however long the file list gets.
 */
export function DownloadInspector({
  job,
  eta,
  rate,
  torrent = null,
  onRemoved,
  onClose,
}: {
  job: JobData;
  eta: string;
  rate: number;
  /** The torrent behind a torrent job, once it has been read. */
  torrent?: TorrentSummaryData | null;
  onRemoved: (id: number) => void;
  /** Closes the inspector: its close button, or Escape. */
  onClose: () => void;
}) {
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
  const isTorrent = job.protocol === "TORRENT";
  const scripts = useScriptsOffered();
  const t = useTranslate();
  const statusLabel = useStatusLabel();
  // One page: the job's own screen pages through the rest.
  const [{ data }] = useQuery<OutputFilesResponse>({
    query: JOB_OUTPUT_FILES_INSPECTOR_QUERY,
    variables: { jobId: job.id, first: LIST_PAGE_SIZE },
  });
  const [, pauseJob] = useMutation(PAUSE_JOB_MUTATION);
  const [, resumeJob] = useMutation(RESUME_JOB_MUTATION);
  const [cancelState, cancelJob] = useMutation(CANCEL_JOB_MUTATION);
  const [, updateJobs] = useMutation(UPDATE_JOBS_MUTATION);
  const [, moveToTop] = useMutation(MOVE_JOB_TO_TOP_MUTATION);
  const [stopState, cancelPostProcessing] = useMutation(
    CANCEL_JOB_POST_PROCESSING_MUTATION,
  );
  const [forceState, setTorrentForced] = useMutation(
    SET_TORRENT_FORCED_MUTATION,
  );
  const [superSeedState, setTorrentSuperSeeding] = useMutation(
    SET_TORRENT_SUPER_SEEDING_MUTATION,
  );
  const superSeedConfirm = useConfirmOnce({
    id: CONFIRM_ONCE.superSeeding,
    title: t("next.torrent.superSeeding"),
    body: t("next.torrent.superSeedingConfirm"),
  });
  const [removingTorrent, setRemovingTorrent] = useState(false);
  // A usenet job's removal waits on this confirmation.
  const [confirmingRemove, setConfirmingRemove] = useState(false);
  const [, recheckTorrent] = useMutation(RECHECK_TORRENT_MUTATION);
  const [filesMissing, setFilesMissing] = useState(false);
  const navigate = useNavigate();
  const client = useClient();
  const { categories, queue, diskVolumes } = useNextData(
    "categories",
    "queue",
    "diskVolumes",
  );
  // What was just picked, shown until the queue carries it back; the daemon's
  // answer can take a refresh to arrive, and a select that snaps back to the
  // old value in the meantime reads as a refusal.
  const [pending, setPending] = useState<{
    priority?: JobPriority;
    category?: string;
  }>({});
  const [notice, setNotice] = useState<string | null>(null);
  const [failure, setFailure] = useState<string | null>(null);

  const priority = pending.priority ?? jobPriority(job);
  const category = pending.category ?? (job.category || "");
  if (pending.priority !== undefined && pending.priority === jobPriority(job)) {
    setPending(({ priority: _settled, ...rest }) => rest);
  }
  if (
    pending.category !== undefined &&
    pending.category === (job.category || "")
  ) {
    setPending(({ category: _settled, ...rest }) => rest);
  }

  const edit = (change: { priority?: JobPriority; category?: string }) => {
    setPending((current) => ({ ...current, ...change }));
    setFailure(null);
    void updateJobs({ ids: [job.id], ...change }).then((result) => {
      if (result.error) {
        setPending((current) => {
          const next = { ...current };
          for (const key of Object.keys(change) as (keyof typeof change)[]) {
            delete next[key];
          }
          return next;
        });
        setFailure(torrentErrorText(result.error));
        return;
      }
      queue.refresh();
    });
  };

  /** An action's answer: the daemon's refusal, or a fresh queue. */
  const settle = (result: {
    error?: Parameters<typeof torrentErrorText>[0];
  }) => {
    if (result.error) {
      setFailure(torrentErrorText(result.error));
      return;
    }
    queue.refresh();
  };

  const priorityOptions: { value: JobPriority; label: string }[] = [
    { value: "HIGH", label: t("upload.priorityHigh") },
    { value: "NORMAL", label: t("upload.priorityNormal") },
    { value: "LOW", label: t("upload.priorityLow") },
  ];

  const categoryOptions = [
    { value: "", label: t("next.categories.uncategorised") },
    ...categories.map((entry) => ({ value: entry.name, label: entry.name })),
    // A category that has since been removed from settings is still the job's.
    ...(category !== "" && !categories.some((entry) => entry.name === category)
      ? [{ value: category, label: category }]
      : []),
  ];

  const token = statusToken(job.status);
  const progress = useJobProgress(job);
  const files = data?.jobOutputFiles?.files ?? [];
  const fileTotal = data?.jobOutputFiles?.totalCount ?? 0;
  // Only a phase with a bar is one the inspector says the job is in.
  const detail = statusDetail(
    t,
    job,
    progress.bars.find((bar) => bar.phase === progress.status) ??
      progress.bars.at(-1) ??
      null,
    progress.status,
    diskVolumes,
  );
  const isPaused = token === "paused";
  const stateKey = torrentStateLabelKey(torrent?.state);

  return (
    <aside className="flex max-h-[46vh] min-h-0 w-full flex-none flex-col border-t border-wv-line-strong bg-wv-input xl:max-h-none xl:w-[344px] xl:border-t-0 xl:border-l">
      <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
        <div className="flex flex-none flex-col gap-3 border-b border-wv-hairline px-5 py-[22px]">
          <div className="-mt-[5px] -mr-[9px] flex items-center justify-between">
            <Eyebrow tone="rail">{t("next.inspector.selected")}</Eyebrow>
            <button
              type="button"
              onClick={onClose}
              data-testid={torrentIds.inspectorClose}
              aria-label={t("next.networking.close")}
              title={t("next.networking.close")}
              className="flex size-7 flex-none cursor-pointer items-center justify-center text-wv-muted hover:text-wv-fg"
            >
              <Icon name="close" size={16} />
            </button>
          </div>
          <div className="font-wv-title text-[15px] leading-[1.35] font-semibold tracking-[-0.01em] text-wv-strong">
            {job.displayTitle || job.name}
          </div>
          <div className="font-wv-mono text-[11px] leading-[1.5] break-all text-wv-faint">
            {job.name}
          </div>
          <PhaseBars
            job={job}
            view={progress}
            height={16}
            className="mt-1"
            barClassName="flex-1"
            percentClassName="w-[34px] text-right text-[11.5px] text-wv-secondary"
          />
          {/* The inspector is a summary; the whole story lives on the job's own screen. */}
          <Link
            to={`/jobs/${job.id}`}
            data-testid={torrentIds.inspectorOpenDetail}
            className="flex items-center gap-[3px] font-wv-mono text-[11.5px] text-wv-accent hover:text-wv-accent-hover"
          >
            {t("next.inspector.openDetail")}
            <Icon name="open" size={13} />
          </Link>
        </div>

        <div className="flex flex-none flex-col gap-[9px] border-b border-wv-hairline px-5 py-[18px]">
          <Field
            label={t("table.status")}
            value={[
              statusLabel(progress.status),
              stateKey ? t(stateKey) : null,
              detail,
            ]
              .filter((part) => part)
              .join(" — ")}
          />
          <EditField label={t("table.category")}>
            <Select
              label={t("table.category")}
              value={category}
              options={categoryOptions}
              onChange={(next) => edit({ category: next })}
              className="h-[30px] w-full min-w-0 text-[12.5px]"
            />
          </EditField>
          {isTorrent ? (
            <EditField label={t("next.torrent.force")}>
              <Toggle
                label={t("next.torrent.force")}
                checked={torrent?.forced ?? false}
                disabled={torrent === null || forceState.fetching}
                onChange={(forced) => {
                  setFailure(null);
                  void setTorrentForced({ id: job.id, forced }).then(settle);
                }}
              />
            </EditField>
          ) : (
            <EditField label={t("table.priority")}>
              <Select
                label={t("table.priority")}
                value={priority}
                options={priorityOptions}
                onChange={(next) => edit({ priority: next })}
                className="h-[30px] w-full min-w-0 text-[12.5px]"
              />
            </EditField>
          )}
          {/* Offered once it seeds or has completed, and while it is on. */}
          {torrent !== null &&
          (torrent.superSeeding ||
            torrent.state === "SEEDING" ||
            torrent.completedAt !== null) ? (
            <EditField label={t("next.torrent.superSeeding")}>
              <Toggle
                label={t("next.torrent.superSeeding")}
                checked={torrent.superSeeding}
                disabled={superSeedState.fetching}
                testId={torrentIds.inspectorSuperSeeding}
                onChange={(superSeeding) => {
                  const apply = () => {
                    setFailure(null);
                    void setTorrentSuperSeeding({
                      id: job.id,
                      superSeeding,
                    }).then(settle);
                  };
                  // Turning it off asks nothing.
                  if (superSeeding) {
                    superSeedConfirm.ask(apply);
                  } else {
                    apply();
                  }
                }}
              />
            </EditField>
          ) : null}
          {failure === null ? null : (
            <div className="text-[12px] text-wv-error-text">{failure}</div>
          )}
          <Field
            label={t("next.inspector.totalSize")}
            value={formatSize(job.totalBytes)}
          />
          {isTorrent ? (
            <TorrentFields job={job} torrent={torrent} rate={rate} eta={eta} />
          ) : (
            <UsenetFields job={job} rate={rate} eta={eta} />
          )}
          <Field
            label={t("next.inspector.destination")}
            value={data?.jobOutputFiles?.outputDir || EM_DASH}
            wrap
          />
        </div>

        <div className="flex flex-none flex-col gap-[13px] px-5 py-[18px]">
          <Eyebrow tone="rail">{t("next.common.files")}</Eyebrow>
          {files.length === 0 ? (
            <div className="text-[12.5px] text-wv-muted">
              {t("next.inspector.noFiles")}
            </div>
          ) : (
            <>
              {files.map((file) => (
                <div key={file.path} className="flex items-baseline gap-3">
                  <span
                    title={file.path}
                    className="min-w-0 flex-1 text-[12.5px] leading-[1.35] text-wv-secondary [overflow-wrap:anywhere]"
                  >
                    <PathText
                      path={pathBelow(
                        data?.jobOutputFiles?.outputDir ?? null,
                        file,
                      )}
                    />
                  </span>
                  <span className="flex-none font-wv-mono text-[11.5px] text-wv-muted">
                    {formatSize(file.sizeBytes)}
                  </span>
                </div>
              ))}
              {fileTotal > files.length ? (
                <Link
                  to={`/jobs/${job.id}`}
                  title={t("next.inspector.openDetail")}
                  className="font-wv-mono text-[11.5px] text-wv-accent hover:text-wv-accent-hover"
                >
                  {t("next.inspector.filesShown", {
                    shown: formatCount(files.length),
                    count: formatCount(fileTotal),
                  })}
                </Link>
              ) : null}
            </>
          )}
        </div>
      </div>

      <div className="flex flex-none flex-col gap-[10px] border-t border-wv-hairline px-5 py-[18px]">
        <div className="flex flex-col gap-[10px]">
          <SupportReportActions
            jobId={job.id}
            onReport={setNotice}
            className="h-auto min-h-[34px] min-w-0 w-full justify-center py-2 whitespace-normal [overflow-wrap:anywhere]"
          />
        </div>
        {notice === null ? null : (
          <div className="text-[12px] text-wv-muted">{notice}</div>
        )}
        <div className="flex flex-wrap gap-[10px]">
          <SecondaryButton
            icon={isPaused ? "resume" : "pause"}
            className="flex-auto justify-center"
            onClick={() => {
              setFailure(null);
              const wasMissing = isPaused && isFilesMissing(torrent?.state);
              void (
                isPaused ? resumeJob({ id: job.id }) : pauseJob({ id: job.id })
              ).then(async (result) => {
                settle(result);
                if (
                  !result.error &&
                  wasMissing &&
                  (await stillFilesMissing(client, job.id))
                )
                  setFilesMissing(true);
              });
            }}
          >
            {isPaused ? t("action.resume") : t("action.pause")}
          </SecondaryButton>
          <SecondaryButton
            icon="topOfQueue"
            className="flex-auto justify-center"
            onClick={() => {
              setFailure(null);
              void moveToTop({ id: job.id }).then(settle);
            }}
          >
            {t("next.inspector.topOfQueue")}
          </SecondaryButton>
        </div>
        {isTorrent ? (
          <SecondaryButton
            icon="copy"
            className="w-full justify-center"
            testId={torrentIds.inspectorCopyMagnet}
            onClick={() => {
              setFailure(null);
              setNotice(null);
              void copyMagnetLinks(client, [job.id], t).then((outcome) => {
                if (outcome.copied) {
                  setNotice(outcome.message);
                } else {
                  setFailure(outcome.message);
                }
              });
            }}
          >
            {t("next.torrent.copyMagnet")}
          </SecondaryButton>
        ) : null}
        {/* Only while scripts run: a job waiting for a script slot reports itself as queued. */}
        {scripts && job.status === "POST_PROCESSING" ? (
          <SecondaryButton
            icon="stopScripts"
            className="w-full justify-center"
            disabled={stopState.fetching}
            onClick={() => {
              setFailure(null);
              void cancelPostProcessing({ jobId: job.id }).then((result) => {
                if (result.error) {
                  setFailure(result.error.message);
                }
              });
            }}
          >
            {t("next.inspector.stopScripts")}
          </SecondaryButton>
        ) : null}
        <DangerButton
          icon="cancelDownload"
          className="w-full justify-center"
          disabled={cancelState.fetching}
          testId={torrentIds.inspectorRemove}
          onClick={() => {
            setFailure(null);
            if (isTorrent) {
              setRemovingTorrent(true);
              return;
            }
            setConfirmingRemove(true);
          }}
        >
          {t("next.inspector.removeDownload")}
        </DangerButton>
      </div>
      {superSeedConfirm.dialog}
      <ConfirmDialog
        open={confirmingRemove}
        title={t("next.job.cancelTitle")}
        note={job.displayTitle || job.name}
        destructive
        busy={cancelState.fetching}
        body={t("next.job.cancelBody")}
        confirmLabel={t("next.job.cancelTitle")}
        dismissLabel={t("next.downloads.keepDownloading")}
        onConfirm={() => {
          // The row leaves the queue only once the daemon has accepted the removal.
          void cancelJob({ id: job.id }).then((result) => {
            setConfirmingRemove(false);
            if (result.error || result.data?.cancelJob !== true) {
              setFailure(
                result.error?.message ?? t("next.inspector.removeFailed"),
              );
              return;
            }
            onRemoved(job.id);
          });
        }}
        onDismiss={() => setConfirmingRemove(false)}
      />
      <FilesMissingDialog
        open={filesMissing}
        note={job.displayTitle || job.name}
        onDismiss={() => setFilesMissing(false)}
        onRecheck={() => {
          setFilesMissing(false);
          setFailure(null);
          void recheckTorrent({ id: job.id }).then(settle);
        }}
        other={{
          label: t("next.inspector.openDetail"),
          onConfirm: () => void navigate(`/jobs/${job.id}`),
        }}
      />
      <TorrentRemoveDialog
        id={removingTorrent ? job.id : null}
        name={job.displayTitle || job.name}
        goalLeft={torrent?.seedingGoalLeft ?? null}
        onRemoved={(id) => {
          setRemovingTorrent(false);
          onRemoved(id);
          queue.refresh();
        }}
        onFailed={(message) => {
          setRemovingTorrent(false);
          setFailure(message);
        }}
        onDismiss={() => setRemovingTorrent(false)}
      />
    </aside>
  );
}
