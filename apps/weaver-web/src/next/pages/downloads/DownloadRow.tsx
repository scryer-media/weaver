// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { memo, useCallback, useContext, useMemo, useRef } from "react";
import { cn } from "@/lib/utils";
import { useTranslate } from "@/lib/context/translate-context";
import { formatJobReleaseName, type JobData } from "@/lib/job-types";
import { seedingGoalProgress, type TorrentSummaryData } from "@/lib/torrents";
import {
  isActiveStatus,
  statusToken,
  type JobStatus,
} from "@/lib/status-tokens";
import { Bar, Square } from "@/next/components/chrome";
import type { MenuPoint } from "@/next/components/ContextMenu";
import { CheckBox } from "@/next/components/controls";
import { PhaseBars, useJobProgress } from "@/next/components/PhaseBars";
import { RateCounter } from "@/next/components/RateCounter";
import { ListRow, RowIconButton, ValueCell } from "@/next/components/rows";
import { TagChips } from "@/next/components/Tags";
import { EM_DASH, formatSize } from "@/next/data/format";

import { statusColor, WV } from "@/next/data/palette";
import { useDownloadRate } from "@/next/data/use-download-rate";
import { torrentIds } from "@/next/testids";
import { QueueEtaContext } from "./queue-eta";

/**
 * One queue row.
 *
 * Its own component because a row keeps time: the phase bars and the status
 * label each wait out a brief change before they show it, and that clock
 * belongs to the row rather than to the page that lists them.
 */
export const DownloadRow = memo(function DownloadRow({
  job,
  selected,
  onSelect,
  onOpen,
  picked,
  onPick,
  statusLabel,
  held,
  hold,
  statusTitle,
  onPause,
  onCancel,
  onMenu,
  seeding = null,
  seedingColumn = false,
}: {
  job: JobData;
  selected: boolean;
  onSelect: (id: number) => void;
  /** Open the job's own screen; a double click on the row does. */
  onOpen: (id: number) => void;
  /** Ticked for a bulk action. */
  picked: boolean;
  onPick: (id: number) => void;
  statusLabel: (status: JobStatus) => string;
  /** What stands in for time left while the download is held; null to show its estimate. */
  held: string | null;
  /** Why the download is held back despite its status, in a word: `ISP cap`. */
  hold: string | null;
  /** A longer account of the wait, shown on hover. */
  statusTitle?: string;
  /** Pause the download, or resume it when `paused` is false. */
  onPause: (id: number, paused: boolean) => void;
  /** Ask to cancel the download; the page confirms first. */
  onCancel: (id: number) => void;
  /** Open the row's menu at a point. */
  onMenu: (id: number, at: MenuPoint) => void;
  /** A seeding or stopped torrent's ratio and upload rate. */
  seeding?: TorrentSummaryData | null;
  /** Whether the queue draws the seeding column, so a row without figures keeps it empty. */
  seedingColumn?: boolean;
}) {
  const t = useTranslate();
  const progress = useJobProgress(job);
  const liveRate = useDownloadRate(job);
  // A held download moves nothing, whatever the last rate the daemon sent.
  // A torrent's zero is its swarm gone quiet, so it shows as it comes.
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
  // The phase the label names, or failing that the last one with a bar; a
  // phase still settling is not what the row says it is doing.
  const phase =
    progress.bars.find((bar) => bar.phase === progress.status) ??
    progress.bars.at(-1) ??
    null;
  const progressText =
    phase && progress.status !== "QUEUED"
      ? `${Math.round(phase.progressPercent)}%`
      : EM_DASH;
  const lead = useMemo(
    () => (
      <CheckBox
        label={t("next.common.selectItem", { name })}
        checked={picked}
        onChange={() => onPick(job.id)}
        className="wv-hit max-sm:mt-[7px] max-sm:self-start"
      />
    ),
    [job.id, name, onPick, picked, t],
  );
  const openMenu = useCallback(
    (at: MenuPoint) => onMenu(job.id, at),
    [job.id, onMenu],
  );

  return (
    <ListRow
      markSelection
      selected={selected}
      picked={picked}
      onClick={() => onSelect(job.id)}
      onDoubleClick={() => onOpen(job.id)}
      onMenu={openMenu}
      title={name}
      testId={torrentIds.queueRow(job.id)}
      lead={lead}
      className={PHONE_ROW}
      rightClassName="max-sm:contents"
      left={
        // The name is never cut short. Where the list is wide the bars are a
        // column beside it, so the row is a single line, but only while the
        // whole name fits there; one that does not sends the bars under it,
        // and one longer than the row wraps.
        <div className="flex min-w-0 flex-[1_1_240px] flex-wrap items-center gap-x-5 gap-y-[9px] max-sm:contents">
          <div className="flex min-w-0 flex-wrap items-center gap-x-3 gap-y-1 max-sm:py-1 sm:contents">
            <span
              data-testid={torrentIds.queueRowName}
              className="max-w-full min-w-0 flex-[1_1_auto] text-[13.5px] font-medium tracking-[-0.005em] [overflow-wrap:anywhere] text-wv-fg"
            >
              {name}
            </span>
            <TagChips tags={job.tags} />
          </div>
          {seeding === null ? (
            <PhaseBars
              job={job}
              view={progress}
              height={10}
              // 49 whole cells of the 7px period a 10px bar takes, or 28 in a
              // column that is not yet as wide as that; a cap off that multiple
              // leaves dead track before the percentage.
              barClassName={ROW_BAR}
              percentClassName={ROW_PERCENT}
              className={ROW_BARS}
            />
          ) : (
            <SeedingBars torrent={seeding} />
          )}
        </div>
      }
      right={
        // Below sm the figures are a line of their own under the bar, and the
        // two buttons sit beside the name; from sm up the line drops out and
        // they all sit in the row's cluster.
        <>
          <div className={PHONE_FIGURES}>
            <span
              data-testid={torrentIds.queueRowProtocol(
                job.protocol === "TORRENT" ? "TORRENT" : "NZB",
              )}
              className="min-w-[56px] truncate text-[12.5px] text-wv-secondary max-sm:hidden"
            >
              {job.protocol === "TORRENT"
                ? t("next.protocol.torrent")
                : t("next.protocol.usenet")}
            </span>
            <div
              className="flex min-w-0 items-center gap-[9px] max-sm:mr-auto sm:min-w-[96px]"
              title={statusTitle}
            >
              <Square color={statusColor(progress.status)} />
              <span className="flex min-w-0 flex-wrap items-baseline gap-x-2 sm:flex-col sm:flex-nowrap sm:items-stretch">
                <span
                  data-testid={torrentIds.queueRowStatus(progress.status)}
                  className="truncate text-[12.5px] text-wv-secondary"
                >
                  {statusLabel(progress.status)}
                </span>
                {hold !== null ? (
                  <span
                    className="truncate font-wv-mono text-[10px] tracking-[0.08em] uppercase"
                    style={{ color: WV.warn }}
                  >
                    {hold}
                  </span>
                ) : rate > 0 ? (
                  <RateCounter
                    arrow="down"
                    rate={rate}
                    title={t("next.torrent.downloadSpeed")}
                    className="justify-start"
                  />
                ) : null}
              </span>
            </div>
            {seedingColumn ? (
              // Fixed in width, ratio and rate each in its own right-aligned slot,
              // so the columns after it hold still as the numbers change.
              <ValueCell
                width={0}
                className="flex-none tabular-nums sm:w-[18ch]"
              >
                {seeding === null ? null : (
                  <span
                    data-testid={torrentIds.queueRowSeeding}
                    title={t("next.torrent.seedingCell")}
                    className="inline-flex items-baseline"
                  >
                    <span className="inline-block text-right sm:w-[6ch]">
                      {seeding.ratio.toFixed(2)}
                    </span>
                    <RateCounter
                      arrow="up"
                      rate={seeding.uploadBps}
                      title={t("next.torrent.uploadSpeed")}
                      className="ml-[2ch]"
                    />
                  </span>
                )}
              </ValueCell>
            ) : null}
            <ValueCell width={0} className="sm:min-w-[62px]!">
              {formatSize(job.totalBytes)}
            </ValueCell>
            <ValueCell
              width={0}
              // A paused row's status already says so.
              className={cn(
                "max-sm:has-[>span]:hidden sm:min-w-[62px]!",
                isPaused && "max-sm:hidden",
              )}
            >
              <RowWait id={job.id} held={held} fallback={progressText} />
            </ValueCell>
          </div>
          <RowActions
            id={job.id}
            paused={isPaused}
            onPause={onPause}
            onCancel={onCancel}
          />
        </>
      }
    />
  );
});

// A phone's row is three lines: the name with its buttons, the bars, and the
// figures. The row's parts are the grid's own cells there, so the buttons,
// last in the row, can share the first line.
const PHONE_ROW =
  "max-sm:grid max-sm:grid-cols-[auto_minmax(0,1fr)_auto] max-sm:gap-x-3 max-sm:gap-y-[5px] max-sm:py-[9px] max-sm:pr-4 max-sm:pl-[13px]";
const PHONE_LINE = "max-sm:col-span-2 max-sm:col-start-2";
const PHONE_FIGURES = `flex min-w-0 items-center gap-x-4 max-sm:row-start-3 sm:contents ${PHONE_LINE}`;

const ROW_BAR = "max-w-[343px] min-w-[56px] flex-1";
const ROW_PERCENT = "w-[34px] max-sm:text-right text-[11.5px] text-wv-muted";
const ROW_BARS =
  "max-sm:col-span-2 max-sm:col-start-2 max-sm:row-start-2 basis-full @6xl:flex-[0_0_242px] @min-[100rem]:flex-[0_0_389px]";

/**
 * A seeding torrent's bars, in place of its download's. The download is done,
 * so its bar turns gray, and the ratio goal fills over it in blue. A seed-time
 * goal gets a bar of its own below, counting the seconds its terms count.
 * The percentage is how far toward each goal, and each goal bar is named;
 * with no ratio goal the gray bar stays whole and unnamed.
 */
export const SeedingBars = memo(function SeedingBars({
  torrent,
}: {
  torrent: TorrentSummaryData;
}) {
  const t = useTranslate();
  const goals = seedingGoalProgress(torrent);
  const lines = [
    {
      key: "ratio",
      percent: goals.ratio,
      name: t("next.torrentDash.ratio"),
      label: t("next.seeding.ratioGoal"),
    },
    ...(goals.seedTime === null
      ? []
      : [
          {
            key: "seedTime",
            percent: goals.seedTime,
            name: t("next.torrentDash.seedTime"),
            label: t("next.seeding.seedTimeGoal"),
          },
        ]),
  ];
  // Every goal bar is named, and the name column is as wide as the longest
  // name either goal has, so bars end together from row to row.
  const nameWidth = Math.max(
    [...t("next.torrentDash.ratio")].length,
    [...t("next.torrentDash.seedTime")].length,
  );
  return (
    <div
      data-testid={torrentIds.queueRowSeedingBars}
      className={`flex min-w-0 flex-col gap-[7px] ${ROW_BARS}`}
    >
      {lines.map((line) => (
        <div key={line.key} className="flex min-w-0 items-center gap-3">
          <div className={`relative ${ROW_BAR}`}>
            {line.key === "ratio" ? (
              <Bar percent={100} color={WV.inert} height={10} />
            ) : null}
            {line.percent === null ? null : (
              <Bar
                percent={line.percent}
                color={WV.info}
                height={10}
                label={line.label}
                className={
                  line.key === "ratio" ? "absolute inset-0" : undefined
                }
                // Over the gray bar, only the goal's cells draw; the track is the gray bar's.
                style={
                  line.key === "ratio" ? { backgroundImage: "none" } : undefined
                }
              />
            )}
          </div>
          <span
            aria-hidden="true"
            className={`flex-none font-wv-mono ${ROW_PERCENT}`}
          >
            {Math.floor(line.percent ?? 100)}%
          </span>
          <span
            aria-hidden="true"
            data-testid={torrentIds.queueRowSeedingGoal}
            className="min-w-0 flex-none truncate font-wv-mono text-[11px] text-wv-faint"
            style={{ width: `${nameWidth}ch` }}
          >
            {/* The gray bar with no ratio goal over it is the download, not a goal. */}
            {line.percent === null ? "" : line.name}
          </span>
        </div>
      ))}
    </div>
  );
});

/**
 * The last column: a hold, the time left, or failing both the phase's progress.
 *
 * A queued row's estimate counts everything ahead of it, so it moves with every
 * progress event in the queue; this text redraws on its own, not the row.
 */
export const RowWait = memo(function RowWait({
  id,
  held,
  fallback,
}: {
  id: number;
  held: string | null;
  fallback: string;
}) {
  const etaById = useContext(QueueEtaContext);
  const wait = held ?? etaById.get(id);
  // On a phone the bar's percentage is just above, so it is not said twice.
  return wait ?? <span className="max-sm:hidden">{fallback}</span>;
});

/** Pause or resume, and cancel; the same two buttons whatever else on the row moves. */
const RowActions = memo(function RowActions({
  id,
  paused,
  onPause,
  onCancel,
}: {
  id: number;
  paused: boolean;
  onPause: (id: number, paused: boolean) => void;
  onCancel: (id: number) => void;
}) {
  const t = useTranslate();
  return (
    <div className="wv-hit-pack -mx-[6px] flex max-sm:col-start-3 max-sm:row-start-1 max-sm:self-start flex-none items-center gap-0.5 [--wv-hit-gap:1px]">
      <RowIconButton
        icon={paused ? "resume" : "pause"}
        label={paused ? t("action.resume") : t("action.pause")}
        onClick={() => onPause(id, !paused)}
        testId={paused ? torrentIds.queueRowResume : torrentIds.queueRowPause}
      />
      <RowIconButton
        icon="cancelDownload"
        label={t("next.job.cancelTitle")}
        danger
        onClick={() => onCancel(id)}
      />
    </div>
  );
});

/**
 * The rate an active row shows. A rate-limited job waits between articles,
 * and the ticks it spends waiting carry no rate; the row keeps the last one
 * it had while it stays in the same status, so its speed line stays put. A
 * new status starts from its own rate, never one carried over from the last.
 */
export function useHeldRate(
  rate: number,
  activeStatus: JobStatus | null,
): number {
  const last = useRef<{ status: JobStatus | null; rate: number }>({
    status: null,
    rate: 0,
  });
  if (activeStatus === null) {
    last.current = { status: null, rate: 0 };
    return rate;
  }
  if (last.current.status !== activeStatus) {
    last.current = { status: activeStatus, rate: 0 };
  }
  if (rate > 0) {
    last.current.rate = rate;
  }
  return last.current.rate;
}
