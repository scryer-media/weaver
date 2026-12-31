// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import {
  routeReasonText,
  statedReasonText,
  type TorrentData,
  type TorrentReason,
  type TorrentTrackerData,
} from "../../../lib/torrents.ts";
import {
  crossSeedLinkKey,
  crossSeedOriginKey,
} from "../../../lib/cross-seeds.ts";
import { normalizeGraphqlTimestamp } from "../../../lib/job-types.ts";
import {
  EM_DASH,
  formatDate,
  formatDuration,
  formatRate,
  formatSize,
} from "../../data/format.ts";

/** One row of a torrent's general sections; a wide one spans the whole row. */
export interface TorrentField {
  /** Which row it is, whatever its caption reads. */
  key: string;
  label: string;
  value: string;
  wide?: boolean;
}

/** The scheduled interval includes any tracker minimum or failure backoff. */
export function trackerInterval(
  tracker: Pick<TorrentTrackerData, "lastAnnounceAt" | "nextAnnounceAt">,
): string | null {
  const last = normalizeGraphqlTimestamp(tracker.lastAnnounceAt);
  const next = normalizeGraphqlTimestamp(tracker.nextAnnounceAt);
  return last !== null && next !== null && next > last
    ? formatDuration((next - last) / 1000)
    : null;
}

const seconds = (value: number | null) =>
  value === null ? EM_DASH : formatDuration(value);
const text = (value: string | null) =>
  value === null || value === "" ? EM_DASH : value;
/** A `DateTime` as the views show a date. */
const date = (value: string | null) =>
  formatDate(normalizeGraphqlTimestamp(value));

/** Why the torrent is in its state: its route's reason while the route holds it, else the reason the server states, else the server's free words. */
export function transferNote(
  t: Translate,
  torrent: TorrentReason,
): string | undefined {
  if (torrent.routeReason !== null)
    return routeReasonText(t, torrent.routeReason);
  if (torrent.stateReason !== null)
    return statedReasonText(t, torrent.stateReason);
  return torrent.stateDetail ?? undefined;
}

/** The Transfer section, in qBittorrent's order. */
export function transferFields(
  t: Translate,
  torrent: TorrentData,
): TorrentField[] {
  const total = (count: number, total: number | null) =>
    t("next.torrent.totalValue", {
      count,
      total: total === null ? EM_DASH : String(total),
    });
  const speed = (rate: number, average: number) =>
    t("next.torrent.averageValue", {
      rate: formatRate(rate),
      average: formatRate(average),
    });
  return [
    {
      key: "timeActive",
      label: t("next.torrent.timeActive"),
      // qBittorrent reads "4m39s (seeded for 3m10s)"; the current unbroken
      // run follows the seeding it is part of.
      value:
        torrent.seedingSeconds > 0
          ? t("next.torrent.timeActiveSeeded", {
              active: formatDuration(torrent.activeSeconds),
              seeded: formatDuration(torrent.seedingSeconds),
              run: formatDuration(torrent.consecutiveSeedingSeconds),
            })
          : formatDuration(torrent.activeSeconds),
    },
    {
      key: "eta",
      label: t("next.torrent.eta"),
      value: seconds(torrent.etaSeconds),
    },
    {
      key: "connections",
      label: t("next.torrent.connections"),
      value: t("next.torrent.connectionsValue", {
        count: torrent.connectedPeers,
        max: torrent.maxPeers,
      }),
    },
    {
      key: "downloaded",
      label: t("next.job.downloaded"),
      value: formatSize(torrent.downloadedBytes),
    },
    {
      key: "uploaded",
      label: t("next.torrent.uploaded"),
      value: formatSize(torrent.uploadedBytes),
    },
    {
      key: "seeds",
      label: t("next.torrent.seeds"),
      value: total(torrent.connectedSeeds, torrent.swarmSeeds),
    },
    {
      key: "downloadSpeed",
      label: t("next.torrent.downloadSpeed"),
      value: speed(torrent.downloadBps, torrent.downloadAvgBps),
    },
    {
      key: "uploadSpeed",
      label: t("next.torrent.uploadSpeed"),
      value: speed(torrent.uploadBps, torrent.uploadAvgBps),
    },
    {
      key: "peers",
      label: t("next.torrent.peers"),
      value: total(torrent.connectedLeechers, torrent.swarmLeechers),
    },
    {
      key: "wasted",
      label: t("next.torrent.wasted"),
      value: formatSize(torrent.wastedBytes),
    },
    {
      key: "shareRatio",
      label: t("next.torrent.shareRatio"),
      value: torrent.ratio.toFixed(2),
    },
    {
      key: "reannounceIn",
      label: t("next.torrent.reannounceIn"),
      value: seconds(torrent.reannounceSeconds),
    },
    {
      key: "lastSeenComplete",
      label: t("next.torrent.lastSeenComplete"),
      value: date(torrent.lastSeenCompleteAt),
    },
  ];
}

/** The Information section, in qBittorrent's order, with the route and unpacking after it; a field this torrent has no value for is left out. */
export function informationFields(
  t: Translate,
  torrent: TorrentData,
  /** The name of the route it takes; null while there is none known. */
  routeName: string | null,
): TorrentField[] {
  return allInformationFields(t, torrent, routeName).filter(
    (field) => field.value !== EM_DASH,
  );
}

function allInformationFields(
  t: Translate,
  torrent: TorrentData,
  routeName: string | null,
): TorrentField[] {
  const pieces =
    torrent.pieceCount === null || torrent.pieceSize === null
      ? EM_DASH
      : t("next.torrent.piecesValue", {
          count: torrent.pieceCount,
          size: formatSize(torrent.pieceSize),
          have: torrent.piecesHave ?? 0,
        });
  return [
    {
      key: "totalSize",
      label: t("next.inspector.totalSize"),
      value: formatSize(torrent.totalBytes),
    },
    { key: "pieces", label: t("next.torrent.pieces"), value: pieces },
    {
      key: "createdBy",
      label: t("next.torrent.createdBy"),
      value: text(torrent.createdBy),
    },
    {
      key: "addedOn",
      label: t("next.torrent.addedOn"),
      value: date(torrent.addedAt),
    },
    {
      key: "completedOn",
      label: t("next.torrent.completedOn"),
      value: date(torrent.completedAt),
    },
    {
      key: "createdOn",
      label: t("next.torrent.createdOn"),
      value: date(torrent.metainfoCreatedAt),
    },
    {
      key: "private",
      label: t("next.torrent.private"),
      value: t(torrent.private ? "next.common.yes" : "next.common.no"),
    },
    {
      key: "route",
      label: t("next.torrent.route"),
      value: text(routeName),
    },
    {
      key: "unpack",
      label: t("next.torrents.unpack"),
      value: t(torrent.unpack ? "next.common.on" : "next.common.off"),
    },
    {
      key: "crossSeedOrigin",
      label: t("next.crossSeed.origin"),
      value:
        torrent.crossSeedOrigin === null
          ? EM_DASH
          : t(crossSeedOriginKey(torrent.crossSeedOrigin)),
    },
    {
      key: "crossSeedLink",
      label: t("next.crossSeed.linkKind"),
      value:
        torrent.crossSeedLink === null
          ? EM_DASH
          : t(crossSeedLinkKey(torrent.crossSeedLink)),
    },
    {
      key: "infoHashV1",
      label: t("next.torrent.infoHashV1"),
      value: text(torrent.infohashV1),
      wide: true,
    },
    {
      key: "infoHashV2",
      label: t("next.torrent.infoHashV2"),
      value: text(torrent.infohashV2),
      wide: true,
    },
    {
      key: "savePath",
      label: t("next.torrent.savePath"),
      value: text(torrent.savePath),
      wide: true,
    },
    {
      key: "comment",
      label: t("next.torrent.comment"),
      value: text(torrent.comment),
      wide: true,
    },
  ];
}
