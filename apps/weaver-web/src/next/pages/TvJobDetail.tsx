// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState, type ReactNode, type Ref } from "react";
import { openWithAndroid } from "@/lib/android-bridge";
import { useBackDismiss } from "@/lib/android-back";
import { useTranslate } from "@/lib/context/translate-context";
import { seedingGoalProgress, type TorrentData } from "@/lib/torrents";
import { cn } from "@/lib/utils";
import { Icon, type IconName } from "../components/icons";
import { STRIP } from "../components/tv-frame";
import { pathBelow } from "@/lib/path-below";
import { PathText } from "../components/PathText";
import {
  TvAction,
  TvBar,
  TvCaption,
  TvFacts,
  TvFooter,
  TvLine,
  TvWorkBars,
  useTvPageFocus,
  type TvFact,
  type TvWork,
} from "../components/tv-page";
import {
  EM_DASH,
  formatCount,
  formatDuration,
  formatRate,
  formatSize,
} from "../data/format";
import { WV } from "../data/palette";
import { useTorrentFilePage } from "../features/torrents/TorrentDetail";
import { NextShell } from "../shell/NextShell";
import type { TvPlace } from "../shell/TvShell";
import { jobIds, testIds, tvIds } from "../testids";
import type { OutputFile } from "./JobOutputFiles";
import { TvSwarm } from "./TvSwarm";

/** The TV app's page of one job: its figures, its files and its actions. */

const TEXT_SMALL = "text-[length:calc(var(--spacing)*3.75)]";

export interface TvJobAction {
  id: string;
  label: string;
  icon?: IconName;
  danger?: boolean;
  disabled?: boolean;
  onSelect: () => void;
}

/** The figure a page leads with, and what it says of it. */
export interface TvJobLead {
  value: string;
  of: string;
  /** What is left, at the line's end. */
  left: string | null;
}

export interface TvJobView {
  place: TvPlace;
  /** What it is and where it stands: `NZB · Downloads`. */
  kind: string;
  state: { label: string; color: string };
  title: string;
  lead: TvJobLead | null;
  /** Why the job ended as it did, when it did not end well. */
  cause: string | null;
  /** Why a torrent is in its state, while there is something to say of it. */
  reason: string | null;
  /** One bar across the page, for a job with one kind of work. */
  bar: { percent: number; color: string } | null;
  work: readonly TvWork[];
  facts: readonly TvFact[];
  location: string | null;
  actions: readonly TvJobAction[];
}

/** A page of one job: its title, what `children` holds in a scrolling area, and its actions. */
export function TvJobFrame({
  place,
  kind,
  state,
  title,
  footer,
  note,
  noteId,
  children,
}: {
  place: TvPlace;
  kind: string;
  state?: { label: string; color: string };
  title: string;
  footer?: ReactNode;
  note?: string;
  noteId?: number;
  children: ReactNode;
}) {
  return (
    <NextShell
      title={title}
      tvPlace={place}
      statusNote={note}
      statusNoteId={noteId}
      header={
        <header
          data-tv-header=""
          className={cn(
            "flex flex-none flex-col gap-1 border-b border-wv-line-strong bg-wv-chrome pt-4.5 pb-3",
            STRIP,
          )}
        >
          <div className={cn("flex gap-3 text-wv-muted", TEXT_SMALL)}>
            {kind}
            {state === undefined ? null : (
              <span
                data-testid={tvIds.state}
                className="font-semibold"
                style={{ color: state.color }}
              >
                {state.label}
              </span>
            )}
          </div>
          <h1 className="truncate font-wv-title text-[length:calc(var(--spacing)*7.5)] leading-[1.25] font-semibold text-wv-strong">
            {title}
          </h1>
        </header>
      }
      afterContent={footer}
    >
      {/* Its own stop for the remote while it scrolls, as it may hold no control. */}
      <div
        data-testid={tvIds.page}
        className="flex min-h-0 min-w-0 flex-1 flex-col overflow-y-auto bg-wv-list"
      >
        {children}
      </div>
    </NextShell>
  );
}

export function TvJobDetail({
  view,
  torrent,
  files,
  outputDir,
  fileTotal,
  openable,
  archived,
  onMoreFiles,
  onBack,
  onReport,
  note,
  noteId,
  dialogs,
}: {
  view: TvJobView;
  torrent: TorrentData | null;
  files: readonly OutputFile[];
  /** The job's folder, which its files are named from. */
  outputDir: string | null;
  fileTotal: number;
  /** Whether the files are whole and on this machine, where another app can open them. */
  openable: boolean;
  /** The files are only a record of what was there. */
  archived: boolean;
  /** Loads the next page of files, while there is one. */
  onMoreFiles: (() => void) | null;
  onBack: () => void;
  onReport: (message: string) => void;
  note?: string;
  noteId?: number;
  dialogs: ReactNode;
}) {
  const t = useTranslate();
  const [swarm, setSwarm] = useState<"unseen" | "open" | "left">("unseen");
  const closeSwarm = () => setSwarm("left");
  useBackDismiss(swarm === "open", closeSwarm);
  if (swarm === "open" && torrent !== null) {
    return (
      <TvSwarm
        torrent={torrent}
        place={view.place}
        state={view.state}
        title={view.title}
        onBack={closeSwarm}
        onReport={onReport}
        note={note}
        noteId={noteId}
      />
    );
  }
  const leading = view.actions.filter((action) => !action.danger);
  const ending = view.actions.filter((action) => action.danger);
  const finished = view.place === "/history";
  // A torrent's own files say how far each is; once it is complete, what it
  // delivered is listed instead, as those can be opened.
  const downloading = torrent !== null && torrent.progress < 1;
  return (
    <TvJobFrame
      place={view.place}
      kind={view.kind}
      state={view.state}
      title={view.title}
      note={note}
      noteId={noteId}
      footer={
        <TvFooter>
          <Actions
            actions={leading}
            swarm={torrent === null ? null : () => setSwarm("open")}
            fromSwarm={swarm === "left"}
            onBack={finished ? onBack : null}
          />
          <span className="flex-1" />
          {ending.map((action) => (
            <ActionButton key={action.id} action={action} />
          ))}
        </TvFooter>
      }
    >
      {view.cause === null ? null : (
        <div
          role="alert"
          className={cn(
            "flex flex-none items-center gap-4 border-b border-wv-error bg-wv-card py-4 text-[length:calc(var(--spacing)*5)] font-semibold",
            STRIP,
          )}
        >
          <span className="min-w-0 [overflow-wrap:anywhere]">{view.cause}</span>
        </div>
      )}
      {view.reason === null ? null : (
        <div
          data-testid={tvIds.reason}
          className={cn(
            "flex-none border-b border-wv-card-line bg-wv-card py-3 text-[length:calc(var(--spacing)*4.5)] [overflow-wrap:anywhere] text-wv-fg",
            STRIP,
          )}
        >
          {view.reason}
        </div>
      )}
      {view.lead === null &&
      view.bar === null &&
      view.work.length === 0 ? null : (
        <div className={cn("flex flex-none flex-col gap-3.5 py-4", STRIP)}>
          {view.lead === null ? null : (
            <div className="flex items-baseline gap-3.5 text-[length:calc(var(--spacing)*4.5)] text-wv-muted">
              <span
                data-testid={tvIds.lead}
                className="text-[length:calc(var(--spacing)*13)] leading-none font-semibold text-wv-strong tabular-nums"
              >
                {view.lead.value}
              </span>
              <span>{view.lead.of}</span>
              <span className="ml-auto">{view.lead.left}</span>
            </div>
          )}
          {view.bar === null ? null : (
            <TvBar
              percent={view.bar.percent}
              color={view.bar.color}
              className="h-2"
            />
          )}
          {view.work.length === 0 ? null : <TvWorkBars work={view.work} />}
        </div>
      )}
      <TvFacts facts={view.facts} />
      {view.location === null ? null : (
        <div
          className={cn(
            "flex-none border-t border-wv-card-line bg-wv-card py-3.5",
            STRIP,
          )}
        >
          <div className="text-[length:calc(var(--spacing)*3.5)] text-wv-muted">
            {t("next.job.location")}
          </div>
          <div
            data-testid={tvIds.location}
            className="text-[length:calc(var(--spacing)*4.5)] [overflow-wrap:anywhere]"
          >
            <PathText path={view.location} />
          </div>
        </div>
      )}
      <div className="flex-none border-t border-wv-card-line">
        {downloading ? (
          <TorrentFiles id={torrent.id} />
        ) : (
          <OutputFiles
            files={files}
            outputDir={outputDir}
            fileTotal={fileTotal}
            openable={openable}
            archived={archived}
            onMore={onMoreFiles}
            onReport={onReport}
          />
        )}
      </div>
      {dialogs}
    </TvJobFrame>
  );
}

function ActionButton({
  ref,
  action,
}: {
  ref?: Ref<HTMLButtonElement>;
  action: TvJobAction;
}) {
  return (
    <TvAction
      ref={ref}
      icon={action.icon}
      tone={action.danger ? "danger" : "plain"}
      disabled={action.disabled}
      testId={tvIds.action(action.id)}
      onClick={action.onSelect}
    >
      {action.label}
    </TvAction>
  );
}

/**
 * The actions at the start of the foot; the page opens on the first, or on the
 * way to the swarm when it was just left.
 */
function Actions({
  actions,
  swarm,
  fromSwarm,
  onBack,
}: {
  actions: readonly TvJobAction[];
  swarm: (() => void) | null;
  fromSwarm: boolean;
  onBack: (() => void) | null;
}) {
  const t = useTranslate();
  const first = useRef<HTMLButtonElement>(null);
  useTvPageFocus(first);
  return (
    <>
      {actions.map((action, index) => (
        <ActionButton
          key={action.id}
          ref={index === 0 && !fromSwarm ? first : undefined}
          action={action}
        />
      ))}
      {swarm === null ? null : (
        <TvAction
          ref={actions.length === 0 || fromSwarm ? first : undefined}
          testId={tvIds.swarm}
          onClick={swarm}
        >
          {t("next.torrent.trackersAndPeers")}
        </TvAction>
      )}
      {onBack === null ? null : (
        <TvAction
          ref={actions.length === 0 && swarm === null ? first : undefined}
          testId={tvIds.back}
          onClick={onBack}
        >
          {t("next.firstRun.back")}
        </TvAction>
      )}
    </>
  );
}

/** What the job delivered. A line opens its file in the app the device has for it. */
function OutputFiles({
  files,
  outputDir,
  fileTotal,
  openable,
  archived,
  onMore,
  onReport,
}: {
  files: readonly OutputFile[];
  outputDir: string | null;
  fileTotal: number;
  openable: boolean;
  archived: boolean;
  onMore: (() => void) | null;
  onReport: (message: string) => void;
}) {
  const t = useTranslate();
  const open = (file: OutputFile) => {
    openWithAndroid(file.path).catch((error: unknown) =>
      onReport(error instanceof Error ? error.message : String(error)),
    );
  };
  const opens = openable && !archived;
  return (
    <>
      {files.map((file, index) => (
        <TvLine
          key={file.path}
          testId={tvIds.file(index)}
          className="group h-auto min-h-14.5 py-3"
          aria-label={
            opens ? t("next.job.openFileTitle", { name: file.name }) : undefined
          }
          onSelect={opens ? () => open(file) : undefined}
        >
          <span className="min-w-0 flex-1">
            <PathText path={pathBelow(outputDir, file)} />
          </span>
          <span
            className={cn(
              "w-22.5 flex-none text-right text-wv-muted",
              TEXT_SMALL,
            )}
          >
            {formatSize(file.sizeBytes)}
          </span>
          {archived ? (
            <span
              data-testid={jobIds.jobFileArchived}
              className="w-27.5 flex-none text-right text-wv-muted"
            >
              {t("next.job.fileRemoved")}
            </span>
          ) : opens ? (
            <span className="invisible flex w-27.5 flex-none items-center justify-end gap-2 font-semibold text-wv-accent group-focus:visible">
              <Icon name="resume" size={20} className="flex-none" />
              {t("next.menu.open")}
            </span>
          ) : null}
        </TvLine>
      ))}
      {onMore === null ? null : (
        <TvLine
          testId={jobIds.jobFilesShowMore}
          className="h-14.5 font-semibold"
          onSelect={onMore}
        >
          {t("next.job.showMore")}
          <span className="ml-auto font-normal text-wv-muted">
            {t("next.job.sizeOf", {
              done: formatCount(files.length),
              total: formatCount(fileTotal),
            })}
          </span>
        </TvLine>
      )}
    </>
  );
}

/** A downloading torrent's files, a page at a time, each with how far it is. */
function TorrentFiles({ id }: { id: number }) {
  const t = useTranslate();
  // Where each page up to the one shown starts.
  const [starts, setStarts] = useState<readonly (string | null)[]>([null]);
  const held = useTorrentFilePage(id, starts[starts.length - 1]);
  if (held === null) return null;
  const { items, totalCount, nextCursor } = held.page;
  return (
    <>
      {starts.length > 1 || nextCursor !== null ? (
        <TvCaption>
          <span className="flex-1">
            {`${t("next.common.files")} ${formatCount(totalCount)}`}
          </span>
          <TvAction
            className="h-11"
            disabled={starts.length === 1 || !held.current}
            testId={testIds.paginationPrevious}
            onClick={() => setStarts(starts.slice(0, -1))}
          >
            {t("action.previous")}
          </TvAction>
          <TvAction
            className="h-11"
            disabled={nextCursor === null || !held.current}
            testId={testIds.paginationNext}
            onClick={() => setStarts([...starts, nextCursor])}
          >
            {t("action.next")}
          </TvAction>
        </TvCaption>
      ) : null}
      {items.map((file) => (
        <TvLine
          key={file.index}
          testId={tvIds.file(file.index)}
          className="h-11.5"
        >
          <span
            className={cn(
              "min-w-0 flex-1 truncate",
              !file.selected && "text-wv-muted",
            )}
          >
            {file.path}
          </span>
          <span
            className={cn(
              "w-22.5 flex-none text-right text-wv-muted",
              TEXT_SMALL,
            )}
          >
            {formatSize(file.length)}
          </span>
          <span
            className="w-27.5 flex-none truncate text-right"
            style={
              file.selected && file.progress >= 1 ? { color: WV.ok } : undefined
            }
          >
            {!file.selected
              ? t("next.torrent.priority.IGNORED")
              : file.progress >= 1
                ? t("next.completed.complete")
                : `${Math.floor(file.progress * 100)}%`}
          </span>
        </TvLine>
      ))}
    </>
  );
}

/** A torrent's figures: what it moves while it downloads, what it gave back once it seeds. */
export function torrentFacts(
  t: ReturnType<typeof useTranslate>,
  torrent: TorrentData,
  added: string,
  routeName: string | null,
): TvFact[] {
  const of = (total: number | null) =>
    total === null
      ? undefined
      : t("next.completed.ofTotal", { total: formatCount(total) });
  const down: TvFact = {
    id: "down",
    label: t("next.networking.speed.downSwitch"),
    value: formatRate(torrent.downloadBps),
  };
  const up: TvFact = {
    id: "up",
    label: t("next.networking.speed.upSwitch"),
    value: formatRate(torrent.uploadBps),
  };
  const uploaded: TvFact = {
    id: "uploaded",
    label: t("next.torrent.uploaded"),
    value: formatSize(torrent.uploadedBytes),
  };
  const peers: TvFact = {
    id: "peers",
    label: t("next.torrent.peers"),
    value: formatCount(torrent.connectedPeers),
  };
  const seeds: TvFact = {
    id: "seeds",
    label: t("next.torrent.seeds"),
    value: formatCount(torrent.connectedSeeds),
    of: of(torrent.swarmSeeds),
  };
  const route: TvFact = {
    id: "route",
    label: t("next.torrent.route"),
    value: routeName ?? EM_DASH,
  };
  const addedOn: TvFact = {
    id: "added",
    label: t("next.i2p.nameAdd"),
    value: added,
  };
  return torrent.progress < 1
    ? [
        down,
        up,
        peers,
        seeds,
        {
          id: "ratio",
          label: t("next.torrentDash.ratio"),
          value: torrent.ratio.toFixed(2),
        },
        uploaded,
        route,
        addedOn,
      ]
    : [
        up,
        uploaded,
        {
          id: "downloaded",
          label: t("next.job.downloaded"),
          value: formatSize(torrent.downloadedBytes),
        },
        peers,
        seeds,
        route,
        {
          id: "private",
          label: t("next.torrent.private"),
          value: t(torrent.private ? "next.common.yes" : "next.common.no"),
        },
        addedOn,
      ];
}

/** What a seeding torrent's page leads with: its ratio, its goal and how long it seeds. */
export function seedingLead(
  t: ReturnType<typeof useTranslate>,
  torrent: TorrentData,
): { lead: TvJobLead; bar: number | null } {
  const { ratioGoal } = torrent.seedingPolicy;
  return {
    lead: {
      value: torrent.ratio.toFixed(2),
      of:
        ratioGoal === null
          ? t("next.torrentDash.ratio")
          : `${t("next.torrentDash.ratio")} · ${t("next.seeding.ratioGoal")} ${ratioGoal.toFixed(2)}`,
      left: `${t("next.downloads.tabSeeding")} ${formatDuration(torrent.seedingSeconds)}`,
    },
    bar: seedingGoalProgress({
      ...torrent,
      superSeeding: false,
    }).ratio,
  };
}
