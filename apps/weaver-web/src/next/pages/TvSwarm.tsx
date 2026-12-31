// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useState } from "react";
import { useMutation } from "urql";
import { REANNOUNCE_TORRENT_MUTATION } from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { normalizeGraphqlTimestamp } from "@/lib/job-types";
import { trackerHost } from "@/lib/tracker-hosts";
import {
  torrentErrorText,
  trackerMessage,
  type TorrentData,
  type TrackerStatus,
} from "@/lib/torrents";
import { cn } from "@/lib/utils";
import {
  TvAction,
  TvCaption,
  TvEmpty,
  TvFooter,
  TvLine,
  useTvPageFocus,
} from "../components/tv-page";
import {
  EM_DASH,
  formatCount,
  formatDuration,
  formatRate,
} from "../data/format";
import { WV } from "../data/palette";
import { useNow } from "../data/clock";
import {
  PEER_PAGE_SIZE,
  peerPage,
  peerPageCount,
  peerSortFor,
  peersOfPage,
  sortPeers,
} from "../features/torrents/peers";
import { useTorrentPeers } from "../features/torrents/TorrentDetail";
import { countLabel } from "../i18n/labels";
import type { TvPlace } from "../shell/TvShell";
import { testIds, tvIds } from "../testids";
import { TvJobFrame } from "./TvJobDetail";

const TEXT_SMALL = "text-[length:calc(var(--spacing)*3.75)]";
const CELL = cn("flex-none text-right tabular-nums text-wv-muted", TEXT_SMALL);

function trackerColor(status: TrackerStatus): string {
  switch (status) {
    case "WORKING":
      return WV.ok;
    case "NOT_WORKING":
    case "TRACKER_ERROR":
    case "UNREACHABLE":
      return WV.error;
    case "NOT_CONTACTED":
    case "DISABLED":
    case "UNSUPPORTED":
      return WV.idle;
  }
}

/** The TV app's page of a torrent's trackers and the peers it is connected to. */
export function TvSwarm({
  torrent,
  place,
  state,
  title,
  onBack,
  onReport,
  note,
  noteId,
}: {
  torrent: TorrentData;
  place: TvPlace;
  state: { label: string; color: string };
  title: string;
  onBack: () => void;
  onReport: (message: string) => void;
  note?: string;
  noteId?: number;
}) {
  const t = useTranslate();
  // The lines of trackers and peers hold no control.
  const first = useRef<HTMLButtonElement>(null);
  useTvPageFocus(first);
  const now = useNow(1000, true);
  const [{ fetching }, reannounce] = useMutation(REANNOUNCE_TORRENT_MUTATION);
  const { peers } = useTorrentPeers(torrent);
  const sorted = sortPeers(peers, peerSortFor(torrent));
  const [asked, setAsked] = useState(0);
  const page = peerPage(asked, sorted.length);
  const pageCount = peerPageCount(sorted.length);
  return (
    <TvJobFrame
      place={place}
      kind={`${t("next.protocol.torrent")} · ${t("next.torrent.trackersAndPeers")}`}
      state={state}
      title={title}
      note={note}
      noteId={noteId}
      footer={
        <TvFooter>
          <TvAction testId={tvIds.back} onClick={onBack}>
            {t("next.firstRun.back")}
          </TvAction>
          <TvAction
            ref={first}
            className="ml-auto"
            disabled={fetching}
            testId={tvIds.reannounce}
            onClick={() =>
              void reannounce({ id: torrent.id }).then((result) => {
                if (result.error) onReport(torrentErrorText(result.error));
              })
            }
          >
            {t("next.torrent.reannounce")}
          </TvAction>
        </TvFooter>
      }
    >
      <TvCaption>
        <span className="flex-1">{t("next.torrent.trackers")}</span>
        <span className="w-32 truncate text-right">
          {t("next.torrent.reannounceIn")}
        </span>
        <span className="w-17.5 text-right">{t("next.torrent.seeds")}</span>
        <span className="w-21.5 text-right">{t("next.torrent.peers")}</span>
      </TvCaption>
      {torrent.trackers.length === 0 ? (
        <TvEmpty captioned>{t("next.torrentDash.noTracker")}</TvEmpty>
      ) : null}
      {torrent.trackers.map((tracker, index) => {
        const { status, updating } = tracker;
        const next = normalizeGraphqlTimestamp(tracker.nextAnnounceAt);
        const message = trackerMessage(t, tracker);
        return (
          <TvLine
            // Its address may carry a passkey, so its place names it.
            key={index}
            testId={tvIds.tracker(index)}
            className="h-auto min-h-12.5 py-1.5"
          >
            <span className="min-w-0 flex-1">
              <span className="block truncate">
                {trackerHost(tracker.url) ?? EM_DASH}
              </span>
              {message ? (
                <span
                  data-testid={tvIds.trackerMessage(index)}
                  className={cn(
                    "line-clamp-2 [overflow-wrap:anywhere] text-wv-muted",
                    TEXT_SMALL,
                  )}
                >
                  {message}
                </span>
              ) : null}
            </span>
            <span
              className="w-35 flex-none truncate font-semibold"
              style={{ color: updating ? WV.info : trackerColor(status) }}
            >
              {t(`next.torrent.tracker.${updating ? "UPDATING" : status}`)}
            </span>
            <span className={cn("w-32", CELL)}>
              {next !== null && next > now
                ? formatDuration((next - now) / 1000)
                : EM_DASH}
            </span>
            <span className={cn("w-17.5", CELL)}>
              {tracker.seeders === null
                ? EM_DASH
                : formatCount(tracker.seeders)}
            </span>
            <span className={cn("w-17.5", CELL)}>
              {tracker.leechers === null
                ? EM_DASH
                : formatCount(tracker.leechers)}
            </span>
          </TvLine>
        );
      })}
      <TvCaption>
        <span className="flex-1">
          {`${t("next.torrent.peers")} ${formatCount(sorted.length)}`}
        </span>
        {pageCount > 1 ? (
          <>
            <TvAction
              className="h-11"
              disabled={page === 0}
              testId={testIds.paginationPrevious}
              onClick={() => setAsked(page - 1)}
            >
              {t("action.previous")}
            </TvAction>
            <TvAction
              className="h-11"
              disabled={page + 1 >= pageCount}
              testId={testIds.paginationNext}
              onClick={() => setAsked(page + 1)}
            >
              {t("action.next")}
            </TvAction>
          </>
        ) : null}
        <span className="w-14 text-right">{t("table.progress")}</span>
        <span className="w-23 truncate text-right">
          {t("next.networking.speed.downSwitch")}
        </span>
        <span className="w-27 truncate text-right">
          {t("next.networking.speed.upSwitch")}
        </span>
      </TvCaption>
      {sorted.length === 0 ? (
        <TvEmpty captioned>
          {countLabel(t, "next.torrent.peerCount", 0)}
        </TvEmpty>
      ) : null}
      {peersOfPage(sorted, page).map((peer, index) => (
        <TvLine
          key={peer.address}
          testId={tvIds.peer(page * PEER_PAGE_SIZE + index)}
          className="h-11.5"
        >
          <span className="w-60 flex-none truncate">{peer.address}</span>
          <span
            className={cn("min-w-0 flex-1 truncate text-wv-muted", TEXT_SMALL)}
          >
            {peer.client || EM_DASH}
          </span>
          <span className={cn("w-14", CELL)}>
            {Math.floor(peer.progress * 100)}%
          </span>
          <span className={cn("w-23", CELL)}>
            {formatRate(peer.downloadBps)}
          </span>
          <span className={cn("w-23", CELL)}>{formatRate(peer.uploadBps)}</span>
        </TvLine>
      ))}
    </TvJobFrame>
  );
}
