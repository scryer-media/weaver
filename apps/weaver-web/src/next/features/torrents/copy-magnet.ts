// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Client } from "urql";
import { QUEUE_MAGNET_LINKS_QUERY } from "@/graphql/queries";
import type { Translate } from "@/lib/context/translate-context";
import { copyText } from "@/lib/clipboard";
import {
  copyPendingText,
  joinMagnetLinks,
  type MagnetLinks,
  type MagnetLinksAnswer,
} from "@/next/data/magnet-links";
import { countLabel } from "@/next/i18n/labels";

/** What copying the magnet links of a selection came to, said to the operator. */
export interface MagnetCopied {
  copied: boolean;
  message: string;
}

/**
 * Copy the magnet links of the queue items `ids`, one per line: one read of
 * them all, begun and handed to the clipboard within the click, so a browser
 * that wants the click's activation still has it. Usenet jobs are skipped.
 */
export async function copyMagnetLinks(
  client: Client,
  ids: readonly number[],
  t: Translate,
): Promise<MagnetCopied> {
  const links: Promise<MagnetLinks> = client
    .query<MagnetLinksAnswer>(
      QUEUE_MAGNET_LINKS_QUERY,
      { ids: [...ids] },
      { requestPolicy: "network-only" },
    )
    .toPromise()
    .then((result) => {
      if (result.error || !result.data) {
        throw result.error ?? new Error("no answer");
      }
      return joinMagnetLinks(result.data);
    });
  const copied = await copyPendingText(
    links.then((found) => found.text),
    copyText,
  );
  const found = await links.catch(() => null);
  if (found !== null && found.count === 0) {
    return { copied: false, message: t("next.torrent.noMagnet") };
  }
  if (!copied || found === null) {
    return { copied: false, message: t("next.torrent.copyMagnetFailed") };
  }
  return {
    copied: true,
    message: countLabel(t, "next.torrent.copiedMagnet", found.count),
  };
}
