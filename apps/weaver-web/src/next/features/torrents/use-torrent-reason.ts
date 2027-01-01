// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useSubscription } from "urql";
import { TORRENT_REASON_SUBSCRIPTION } from "@/graphql/queries";
import { useTranslate } from "@/lib/context/translate-context";
import { usePageVisible } from "@/lib/page-visible";
import type { TorrentReason } from "@/lib/torrents";
import { useNextData } from "../../data/next-data";
import { transferNote } from "./general";

/** Why the torrent `id` is in its state, kept as it moves; undefined with nothing to say or no `id`. */
export function useTorrentReason(id: number | null): string | undefined {
  const t = useTranslate();
  const { connection } = useNextData("connection");
  const visible = usePageVisible();
  const [{ data }] = useSubscription<{
    torrentUpdates: (TorrentReason & { id: number }) | null;
  }>({
    query: TORRENT_REASON_SUBSCRIPTION,
    variables: { id },
    pause: id === null || !visible || connection.isDisconnected,
  });
  const torrent = data?.torrentUpdates;
  // What was last heard may be of the torrent asked about before.
  return torrent != null && torrent.id === id
    ? transferNote(t, torrent)
    : undefined;
}
