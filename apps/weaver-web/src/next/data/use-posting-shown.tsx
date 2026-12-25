// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useNextDataSelector } from "./next-data";
import {
  postingAddsOffered,
  postingShown,
  uploadsAvailable,
  type UploadPresence,
} from "./posting-shown";
import { torrentAddsOffered } from "./torrents-shown";

/**
 * Whether posting things show: while posting is on or any upload job is
 * left, and only once the server has said, so nothing posting-only flashes
 * in while it is read.
 *
 * The one way any screen asks. It reads the shell's live metrics, so a caller
 * adds no request of its own.
 */
export function usePostingShown(): boolean {
  return useNextDataSelector((data) => postingShown(data.posting));
}

/**
 * Which new upload jobs a screen offers: a Usenet post while posting is on,
 * a torrent while torrents are on and the server has uploads.
 */
export function useUploadAddsOffered(): { usenet: boolean; torrent: boolean } {
  const usenet = useNextDataSelector((data) =>
    postingAddsOffered(data.uploadPresence),
  );
  const torrent = useNextDataSelector(
    (data) =>
      uploadsAvailable(data.uploadPresence) &&
      torrentAddsOffered(data.torrentPresence),
  );
  return { usenet, torrent };
}

/** What the server said of its uploads; undefined until it has. */
export function useUploadPresence(): UploadPresence | undefined {
  return useNextDataSelector((data) => data.uploadPresence);
}
