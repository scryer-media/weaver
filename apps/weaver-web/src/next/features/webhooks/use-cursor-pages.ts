// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback, useEffect, useRef, useState } from "react";
import type { FailedRequest } from "@/lib/refusal";
import type { WebhookResult } from "./types";

interface CursorPage<T> {
  rows: readonly T[];
  /** Where the next page starts, or null on the last. */
  next: number | null;
}

export interface CursorPages<T> {
  /** The rows on screen; null until the first page lands. */
  rows: readonly T[] | null;
  error: FailedRequest | null;
  onPrevious: (() => void) | null;
  onNext: (() => void) | null;
  /** Whether there is another page either way. */
  paged: boolean;
  /** Reads the page on screen again. */
  refresh: () => void;
  /** Changes the rows on screen to what the server answered a change of one with. */
  update: (change: (row: T) => T) => void;
}

/**
 * A list read a page at a time, each page found by where the one before it
 * ended. A new `read` starts over at the first page; null reads nothing. Only
 * the newest request lands, and the rows on screen stay until it does.
 */
export function useCursorPages<T>(
  read:
    ((cursor: number | null) => Promise<WebhookResult<CursorPage<T>>>) | null,
): CursorPages<T> {
  const [page, setPage] = useState<CursorPage<T> | null>(null);
  const [error, setError] = useState<FailedRequest | null>(null);
  const [loading, setLoading] = useState(false);
  // Where each page reached so far starts, up to the one on screen.
  const [starts, setStarts] = useState<readonly (number | null)[]>([null]);
  const requestRef = useRef(0);
  // The path of the request under way, or null.
  const readingRef = useRef<readonly (number | null)[] | null>(null);

  const show = useCallback(
    async (asked: readonly (number | null)[]) => {
      if (read === null) return;
      let path = asked;
      const request = ++requestRef.current;
      readingRef.current = path;
      setLoading(true);
      let result = await read(path[path.length - 1] ?? null);
      // The rows of a last page can all be gone since it was reached.
      while (
        request === requestRef.current &&
        result.ok &&
        result.data.rows.length === 0 &&
        path.length > 1
      ) {
        path = path.slice(0, -1);
        result = await read(path[path.length - 1] ?? null);
      }
      if (request !== requestRef.current) return;
      readingRef.current = null;
      setLoading(false);
      if (!result.ok) {
        // Rows of another list, or of before the failure, do not stand in for it.
        setPage(null);
        setStarts(path);
        setError(result.error);
        return;
      }
      setError(null);
      setPage(result.data);
      setStarts(path);
    },
    [read],
  );

  useEffect(() => {
    void show([null]);
    return () => {
      requestRef.current += 1;
    };
  }, [show]);

  const next = page?.next ?? null;
  return {
    rows: page?.rows ?? null,
    error,
    onPrevious:
      loading || starts.length < 2
        ? null
        : () => void show(starts.slice(0, -1)),
    onNext:
      loading || next === null ? null : () => void show([...starts, next]),
    paged: starts.length > 1 || next !== null,
    refresh: () => void show(starts),
    update: (change) => {
      setPage((held) =>
        held === null ? null : { ...held, rows: held.rows.map(change) },
      );
      // What is being read may have been read before the change.
      if (readingRef.current !== null) void show(readingRef.current);
    },
  };
}
