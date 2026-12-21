// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** The answer to the magnet links of a selection of queue items. */
export interface MagnetLinksAnswer {
  queueItems?: ReadonlyArray<{
    torrent: { magnetLink: string } | null;
  } | null> | null;
}

/** The links of a selection, one per line, and how many there are. */
export interface MagnetLinks {
  text: string;
  count: number;
}

/**
 * The magnet links of the torrents in `answer`, one per line, as
 * qBittorrent's Copy > Magnet link joins them. A usenet job, which has no
 * torrent, is skipped.
 */
export function joinMagnetLinks(answer: MagnetLinksAnswer): MagnetLinks {
  const links = (answer.queueItems ?? []).flatMap((item) =>
    item?.torrent ? [item.torrent.magnetLink] : [],
  );
  return { text: links.join("\n"), count: links.length };
}

/**
 * Put the text `pending` comes to on the clipboard; resolves false when it
 * fails, comes to nothing, or no path takes it.
 *
 * The clipboard is written at once, with the text still to come, where the
 * browser takes a `ClipboardItem` built from a promise: Safari refuses a
 * write made after the click's await. Elsewhere the text is awaited and
 * handed to `fallback`.
 */
export async function copyPendingText(
  pending: Promise<string>,
  fallback: (text: string) => Promise<boolean>,
): Promise<boolean> {
  const clipboard =
    typeof navigator === "undefined" ? undefined : navigator.clipboard;
  const Item = typeof ClipboardItem === "undefined" ? undefined : ClipboardItem;
  if (Item && clipboard && typeof clipboard.write === "function") {
    const blob = pending.then((text) => {
      if (text === "") throw new Error("nothing to copy");
      return new Blob([text], { type: "text/plain" });
    });
    // A write refused before it reads the text leaves this rejection unheard.
    blob.catch(() => undefined);
    try {
      await clipboard.write([new Item({ "text/plain": blob })]);
      return true;
    } catch {
      // Refused, or nothing came: the text below says which.
    }
  }
  let text: string;
  try {
    text = await pending;
  } catch {
    return false;
  }
  return text === "" ? false : fallback(text);
}
