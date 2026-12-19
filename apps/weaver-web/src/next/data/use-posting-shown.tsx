// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { useNextDataSelector } from "./next-data";
import {
  postingAddsOffered,
  postingShown,
  postingView,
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
 * Whether the Upload section shows: while posting or torrents are on, or any
 * upload job is left, and only once the server has said.
 */
export function useUploadShown(): boolean {
  return useNextDataSelector((data) => postingShown(data.upload));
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

/**
 * Its children while the Upload section shows, `fallback` once it is known
 * not to, and `pending` until that is known. An Upload screen passes a
 * redirect as `fallback` and the route's loading state as `pending`.
 */
export function UploadOnly({
  children,
  fallback = null,
  pending = null,
}: {
  children: ReactNode;
  fallback?: ReactNode;
  pending?: ReactNode;
}) {
  return postingView(
    useNextDataSelector((data) => data.upload),
    children,
    fallback,
    pending,
  );
}
