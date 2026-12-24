// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { memo, useContext, type ReactNode } from "react";
import { useNavigate } from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
import { formatJobReleaseName, type JobData } from "@/lib/job-types";
import { formatPairCode, pairLink } from "@/lib/pairing";
import { isActiveStatus, statusToken } from "@/lib/status-tokens";
import type { TorrentSummaryData } from "@/lib/torrents";
import { cn } from "@/lib/utils";
import { useJobProgress } from "@/next/components/PhaseBars";
import {
  storageMounts,
  type StorageMount,
  type StorageVolume,
} from "@/next/components/storage";
import { STRIP, TvAction, TvBar, TvLine } from "@/next/components/tv-page";
import { formatRate, formatSize } from "@/next/data/format";
import { statusColor, WV } from "@/next/data/palette";
import { useDownloadRate } from "@/next/data/use-download-rate";
import {
  useSpeedLimitDialog,
  useSpeedLimitInForce,
} from "@/next/features/SpeedLimitDialog";
import { settingsIds, testIds, torrentIds, tvIds } from "@/next/testids";
import { BlankTile, QrTile } from "../settings/panels/TvPairing";
import { AllowOtherDevices } from "../settings/panels/AllowOtherDevices";
import { useLinkPairing } from "../settings/panels/use-link-pairing";
import { useHeldRate } from "./DownloadRow";
import { QueueEtaContext } from "./queue-eta";

/** The TV app's Downloads: the queue as lines a remote goes down. */

const TEXT_SMALL = "text-[length:calc(var(--spacing)*3.75)]";

/** With no more downloads than this, the page has room for its figures over the list. */
export const FIGURES_WITH_AT_MOST = 4;

/** Pause and the speed limit, in the title bar. */
export function TvQueueControls({
  paused,
  onPause,
}: {
  paused: boolean;
  onPause: () => void;
}) {
  const t = useTranslate();
  const { openDialog, dialog } = useSpeedLimitDialog();
  const { inForce } = useSpeedLimitInForce();
  return (
    <>
      <TvAction
        icon={paused ? "resume" : "pause"}
        tone={paused ? "warn" : "plain"}
        testId={paused ? testIds.queueResumeAll : testIds.queuePauseAll}
        onClick={onPause}
      >
        {t(paused ? "action.resume" : "action.pause")}
      </TvAction>
      <TvAction
        icon="bandwidth"
        tone={inForce === null ? "plain" : "warn"}
        testId={tvIds.speedLimit}
        onClick={openDialog}
      >
        {inForce === null ? t("settings.unlimited") : formatRate(inForce)}
      </TvAction>
      {dialog}
    </>
  );
}

/** When the queue is done, while there is an estimate, and what each disk has free. */
export function TvFigures({
  completeIn,
  volumes,
}: {
  completeIn: string | null;
  volumes: readonly StorageVolume[];
}) {
  const t = useTranslate();
  const mounts = storageMounts(volumes)
    .filter(
      (
        mount,
      ): mount is StorageMount & {
        capacity: NonNullable<StorageMount["capacity"]>;
      } => mount.capacity !== null,
    )
    .slice(0, 3);
  if (completeIn === null && mounts.length === 0) return null;
  return (
    <div
      data-testid={tvIds.figures}
      className={cn(
        "flex flex-none gap-6 border-b border-wv-card-line bg-wv-card py-3.5",
        STRIP,
      )}
    >
      {completeIn === null ? null : (
        <Figure label={t("next.downloads.completeIn")}>{completeIn}</Figure>
      )}
      {mounts.map((mount) => (
        <Figure key={mount.key} label={mount.label}>
          {formatSize(mount.capacity.freeBytes)}
          <span className="ml-3.5 text-[length:calc(var(--spacing)*4)] font-normal text-wv-muted">
            {t("next.vpn.flagFree")}
          </span>
        </Figure>
      ))}
    </div>
  );
}

function Figure({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="min-w-0 flex-1">
      <div className={cn("truncate text-wv-muted", TEXT_SMALL)}>{label}</div>
      <div className="truncate text-[length:calc(var(--spacing)*6)] leading-[1.4] font-semibold">
        {children}
      </div>
    </div>
  );
}

/** One download: what it is, how far it is, and what it does now. */
export const TvDownloadLine = memo(function TvDownloadLine({
  job,
  statusLabel,
  held,
  hold,
  seeding,
  onSelect,
}: {
  job: JobData;
  statusLabel: (status: string) => string;
  /** What stands in for the time left while the download is held. */
  held: string | null;
  /** Why the download is held back despite its status, in a word. */
  hold: string | null;
  /** The ratio and upload of a torrent that seeds. */
  seeding: TorrentSummaryData | null;
  onSelect: (id: number) => void;
}) {
  const t = useTranslate();
  const progress = useJobProgress(job);
  const liveRate = useDownloadRate(job);
  const rate = useHeldRate(
    held === null ? liveRate : 0,
    held === null &&
      job.protocol !== "TORRENT" &&
      isActiveStatus(progress.status)
      ? progress.status
      : null,
  );
  const name = formatJobReleaseName(job);
  const color = statusColor(progress.status);
  const torrent = job.protocol === "TORRENT";
  const download = progress.bars.find((bar) => bar.phase === "DOWNLOADING");
  // The work after the download that the label names, or else the latest.
  const later =
    progress.bars.find(
      (bar) => bar.phase === progress.status && bar.phase !== "DOWNLOADING",
    ) ?? progress.bars.filter((bar) => bar.phase !== "DOWNLOADING").at(-1);
  const percent =
    progress.status === "COMPLETE" || seeding !== null
      ? 100
      : (download?.progressPercent ?? job.progress * 100);
  return (
    <TvLine
      testId={torrentIds.queueRow(job.id)}
      aria-label={`${name}, ${statusLabel(progress.status)}`}
      onSelect={() => onSelect(job.id)}
    >
      <span
        data-testid={torrentIds.queueRowProtocol(torrent ? "TORRENT" : "NZB")}
        className="w-11 flex-none text-[length:calc(var(--spacing)*3.25)] font-semibold tracking-[0.04em] text-wv-muted"
      >
        {t(torrent ? "next.protocol.torrentTag" : "next.protocol.nzbTag")}
      </span>
      <span className="flex min-w-0 flex-1 flex-col gap-2">
        <span
          data-testid={torrentIds.queueRowName}
          className="truncate leading-[1.2] text-wv-strong"
        >
          {name}
        </span>
        <TvBar percent={percent} color={color} className="h-1.25" />
      </span>
      <span className="w-13 flex-none text-right font-semibold tabular-nums">
        {Math.floor(percent)}%
      </span>
      <span
        className={cn(
          "w-20 flex-none text-right whitespace-nowrap text-wv-muted",
          TEXT_SMALL,
        )}
      >
        {formatSize(job.totalBytes)}
      </span>
      {/* A long status takes the room of the figure beside it. */}
      <span className="flex w-70.5 flex-none items-center gap-4.5">
        <span
          className={cn(
            "min-w-0 flex-1 truncate text-right whitespace-nowrap text-wv-muted tabular-nums",
            TEXT_SMALL,
          )}
        >
          {hold !== null ? (
            <span style={{ color: WV.warn }}>{hold}</span>
          ) : seeding !== null ? (
            <span data-testid={torrentIds.queueRowSeeding}>
              {`${seeding.ratio.toFixed(2)} · ${formatRate(seeding.uploadBps)}`}
            </span>
          ) : rate > 0 ? (
            formatRate(rate)
          ) : statusToken(job.status) === "paused" ? null : later !==
            undefined ? (
            `${Math.floor(later.progressPercent)}%`
          ) : (
            <Wait id={job.id} held={held} />
          )}
        </span>
        <span
          data-testid={torrentIds.queueRowStatus(progress.status)}
          className="max-w-full min-w-32 flex-none truncate text-right font-semibold"
          style={{ color }}
        >
          {statusLabel(progress.status)}
        </span>
      </span>
    </TvLine>
  );
});

/** The time left; drawn on its own as the estimate moves. */
function Wait({ id, held }: { id: number; held: string | null }) {
  const etaById = useContext(QueueEtaContext);
  return held ?? etaById.get(id) ?? null;
}

/** An empty queue offers the way to add to it from another device. */
export function TvNoDownloads() {
  const t = useTranslate();
  const navigate = useNavigate();
  const { view, access, allow } = useLinkPairing(true);
  const open = view?.kind === "open" ? view : null;
  return (
    <div
      data-testid={testIds.queueEmpty}
      className={cn(
        "flex min-h-0 flex-1 items-center justify-center gap-11 border-t border-wv-card-line bg-wv-list pb-4.5",
        STRIP,
      )}
    >
      {view === null ? null : open === null ? (
        <BlankTile className="size-55" />
      ) : (
        <QrTile
          link={pairLink(open.address, open.code)}
          className="size-55 p-4"
        />
      )}
      <div className="flex min-w-0 flex-col items-start gap-5">
        <h2 className="font-wv-title text-[length:calc(var(--spacing)*7)] font-semibold text-wv-strong">
          {t("next.downloads.emptyTitle")}
        </h2>
        {open === null ? null : (
          <div>
            <div className={cn("text-wv-muted", TEXT_SMALL)}>
              {t("next.pair.code")}
            </div>
            <div
              data-testid={settingsIds.devicesCode}
              className="text-[length:calc(var(--spacing)*8.5)] leading-[1.3] font-semibold tracking-[0.12em] text-wv-strong"
            >
              {formatPairCode(open.code).replace("-", " ")}
            </div>
          </div>
        )}
        <AllowOtherDevices access={access} allow={allow} />
        {access === "on" || access === "unknown" ? (
          <TvAction
            icon="linkDevice"
            testId={tvIds.emptyLink}
            onClick={() => navigate("/link")}
          >
            {t("next.nav.linkDevice")}
          </TvAction>
        ) : null}
      </div>
    </div>
  );
}
