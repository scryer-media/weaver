// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { useNextDataSelector } from "./next-data";
import { postingAddsOffered, postingShown, postingView } from "./posting-shown";

/**
 * Whether posting things show: while posting is on or any posting job is
 * left, and only once the server has said, so nothing posting-only flashes
 * in while it is read.
 *
 * The one way any screen asks. It reads the shell's live metrics, so a caller
 * adds no request of its own.
 */
export function usePostingShown(): boolean {
  return useNextDataSelector((data) => postingShown(data.posting));
}

/** Whether a screen offers to make a posting job: only while posting is on. */
export function usePostingAddsOffered(): boolean {
  return useNextDataSelector((data) =>
    postingAddsOffered(data.postingPresence),
  );
}

/**
 * Its children while posting things show, `fallback` once they are known not
 * to, and `pending` until that is known. A posting-only screen passes a
 * redirect as `fallback` and the route's loading state as `pending`.
 */
export function PostingOnly({
  children,
  fallback = null,
  pending = null,
}: {
  children: ReactNode;
  fallback?: ReactNode;
  pending?: ReactNode;
}) {
  return postingView(
    useNextDataSelector((data) => data.posting),
    children,
    fallback,
    pending,
  );
}
