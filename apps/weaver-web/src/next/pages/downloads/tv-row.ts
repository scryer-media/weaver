// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import type { JobData } from "@/lib/job-types";
import { showsSeeding, type TorrentSummaryData } from "@/lib/torrents";
import type { ContextMenuEntry } from "@/next/components/ContextMenu";
import { formatSize } from "@/next/data/format";

/** The row menu's entries the TV app's panel leaves out: its first line opens the job, and a remote has no clipboard. */
const LEFT_OUT: ReadonlySet<string> = new Set([
  "open",
  "copy-name",
  "copy-magnet",
  "priority",
]);

/**
 * The TV app's panel of a row, from the row's menu. A torrent's has its recheck
 * before its category, and its last line is named as on the torrent's page.
 */
export function tvRowEntries(
  entries: readonly ContextMenuEntry[],
  torrent: { recheck: string; onRecheck: () => void; remove: string } | null,
): ContextMenuEntry[] {
  return entries.flatMap((entry): ContextMenuEntry[] => {
    if (entry.kind === "separator" || LEFT_OUT.has(entry.id)) return [];
    if (torrent === null) return [entry];
    if (entry.id === "category")
      return [
        {
          kind: "action",
          id: "recheck",
          label: torrent.recheck,
          icon: "refresh",
          onSelect: torrent.onRecheck,
        },
        entry,
      ];
    return entry.id === "cancel" && entry.kind === "action"
      ? [{ ...entry, label: torrent.remove, icon: "remove" }]
      : [entry];
  });
}

/** What a row is, over its name: `NZB · 6.1 GB`. */
export function tvRowNote(
  t: Translate,
  job: Pick<JobData, "protocol" | "totalBytes">,
  torrent: TorrentSummaryData | undefined,
): string {
  const size = formatSize(job.totalBytes);
  if (job.protocol !== "TORRENT")
    return `${t("next.protocol.nzbTag")} · ${size}`;
  const kind = `${t("next.protocol.torrent")} · ${size}`;
  return torrent !== undefined && showsSeeding(torrent)
    ? `${kind} · ${t("next.torrentDash.ratio")} ${torrent.ratio.toFixed(2)}`
    : kind;
}
