// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { memo } from "react";
import { Link } from "react-router";
import { cn } from "@/lib/utils";
import { useTranslate } from "@/lib/context/translate-context";
import { formatJobReleaseName, type JobData } from "@/lib/job-types";
import type { TorrentSummaryData } from "@/lib/torrents";
import {
  isActiveStatus,
  statusToken,
  type JobStatus,
} from "@/lib/status-tokens";
import { Square } from "@/next/components/chrome";
import type { MenuPoint } from "@/next/components/ContextMenu";
import { CheckBox } from "@/next/components/controls";
import { Icon } from "@/next/components/icons";
import { useHoldToPick } from "@/next/components/use-hold-to-pick";
import { PhaseBars, useJobProgress } from "@/next/components/PhaseBars";
import { RateCounter } from "@/next/components/RateCounter";
import { TagChips } from "@/next/components/Tags";
import { EM_DASH, formatSize } from "@/next/data/format";
import { statusColor, WV } from "@/next/data/palette";
import { useDownloadRate } from "@/next/data/use-download-rate";
import { torrentIds } from "@/next/testids";
import { RowWait, SeedingBars, useHeldRate } from "./DownloadRow";

/**
 * One download at phone width: its name, a status line, and its bars.
 *
 * A tap opens the download's screen. Pressing and holding picks the card,
 * and while any card is picked a tap picks or unpicks instead. The checkbox
 * stays in the page for a keyboard or screen reader, out of sight until it
 * takes focus or a selection is under way.
 */
export const DownloadCard = memo(function DownloadCard({
  job,
  picked,
  open = false,
  selecting,
  onPick,
  onOpen,
  onPause,
  onMenu,
  statusLabel,
  held,
  hold,
  statusTitle,
  seeding = null,
}: {
  job: JobData;
  picked: boolean;
  /** The job open beside the list on a tablet. */
  open?: boolean;
  /** Some card is picked, so a tap picks rather than opens. */
  selecting: boolean;
  onPick: (id: number) => void;
  onOpen: (id: number) => void;
  onPause: (id: number, paused: boolean) => void;
  /** Open the card's menu at a point, for a mouse's right click. */
  onMenu: (id: number, at: MenuPoint) => void;
  statusLabel: (status: JobStatus) => string;
  held: string | null;
  hold: string | null;
  statusTitle?: string;
  seeding?: TorrentSummaryData | null;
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
  const isPaused = statusToken(job.status) === "paused";
  const touch = useHoldToPick({
    id: job.id,
    selecting,
    onPick,
    onOpen,
    onMenu,
  });
  return (
    <div
      data-testid={torrentIds.queueRow(job.id)}
      aria-current={open ? "true" : undefined}
      {...touch}
      className={cn(
        "flex flex-none cursor-pointer items-center gap-1 rounded-wv-card py-[14px] pr-1 pl-4 select-none [-webkit-touch-callout:none]",
        picked || open
          ? "bg-wv-card-picked shadow-[inset_0_0_0_1.5px_var(--color-wv-chosen-line)]"
          : "bg-wv-card",
      )}
    >
      <div className="flex min-w-0 flex-1 flex-col gap-2 pb-[2px]">
        <div className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1">
          <Link
            to={`/jobs/${job.id}`}
            data-testid={torrentIds.queueRowName}
            onClick={(event) => {
              // The card answers the tap itself, so a hold or a pick does not
              // also open the download.
              event.preventDefault();
            }}
            onKeyDown={(event) => {
              if (event.key === "Enter") {
                event.preventDefault();
                event.stopPropagation();
                if (selecting) onPick(job.id);
                else onOpen(job.id);
              }
            }}
            className="line-clamp-2 min-w-0 text-[15px] leading-[21px] font-medium tracking-[-0.005em] [overflow-wrap:anywhere] text-wv-fg"
          >
            {name}
          </Link>
          <TagChips tags={job.tags} />
        </div>
        <div
          className="flex min-w-0 items-center gap-[9px] text-[13px] leading-[18px] whitespace-nowrap text-wv-secondary"
          title={statusTitle}
        >
          <span
            data-testid={torrentIds.queueRowProtocol(
              job.protocol === "TORRENT" ? "TORRENT" : "NZB",
            )}
            className="sr-only"
          >
            {job.protocol === "TORRENT"
              ? t("next.protocol.torrent")
              : t("next.protocol.usenet")}
          </span>
          <Square color={statusColor(progress.status)} size={8} />
          <span
            data-testid={torrentIds.queueRowStatus(progress.status)}
            className="min-w-0 truncate"
          >
            {statusLabel(progress.status)}
          </span>
          {hold !== null ? (
            <span
              className="truncate font-wv-mono text-[11px] tracking-[0.08em] uppercase"
              style={{ color: WV.warn }}
            >
              {hold}
            </span>
          ) : rate > 0 ? (
            <RateCounter
              arrow="down"
              rate={rate}
              title={t("next.torrent.downloadSpeed")}
              className="justify-start text-wv-accent"
            />
          ) : null}
          {seeding === null ? null : (
            <span
              data-testid={torrentIds.queueRowSeeding}
              title={t("next.torrent.seedingCell")}
              className="inline-flex items-baseline gap-2 tabular-nums"
            >
              {seeding.ratio.toFixed(2)}
              <RateCounter
                arrow="up"
                rate={seeding.uploadBps}
                title={t("next.torrent.uploadSpeed")}
              />
            </span>
          )}
          <span className="ml-auto flex-none text-wv-muted">
            {formatSize(job.totalBytes)}
            {isPaused ? null : <CardWait id={job.id} held={held} />}
          </span>
        </div>
        {seeding === null ? (
          <PhaseBars
            job={job}
            view={progress}
            height={10}
            barClassName="min-w-0 flex-1"
            percentClassName="sr-only"
            className="mt-[2px] flex-col"
          />
        ) : (
          <SeedingBars torrent={seeding} />
        )}
      </div>
      {/* The right end holds the pause button, or the box while selecting,
          so nothing moves when a selection starts. Outside a selection the
          box stays for a keyboard or screen reader. */}
      <span
        onPointerDown={(event) => event.stopPropagation()}
        onClick={(event) => event.stopPropagation()}
        className={cn(
          "flex flex-none items-center justify-center",
          selecting
            ? "size-12 self-center"
            : "sr-only has-[:focus-visible]:not-sr-only has-[:focus-visible]:size-12 has-[:focus-visible]:self-center",
        )}
      >
        <CheckBox
          label={t("next.common.selectItem", { name })}
          checked={picked}
          onChange={() => onPick(job.id)}
          className="wv-hit"
        />
      </span>
      {selecting ? null : (
        <button
          type="button"
          aria-label={`${isPaused ? t("action.resume") : t("action.pause")} ${name}`}
          data-testid={
            isPaused ? torrentIds.queueRowResume : torrentIds.queueRowPause
          }
          onPointerDown={(event) => event.stopPropagation()}
          onClick={(event) => {
            event.stopPropagation();
            onPause(job.id, !isPaused);
          }}
          className="flex size-12 flex-none cursor-pointer items-center justify-center self-center rounded-wv-control text-wv-muted"
        >
          <Icon name={isPaused ? "resume" : "pause"} size={24} />
        </button>
      )}
    </div>
  );
});

/** The time left after the size, as ` · 13m`; nothing while there is none. */
function CardWait({ id, held }: { id: number; held: string | null }) {
  return (
    <span className="before:content-['_·_'] has-[>span]:hidden">
      <RowWait id={id} held={held} fallback={EM_DASH} />
    </span>
  );
}
