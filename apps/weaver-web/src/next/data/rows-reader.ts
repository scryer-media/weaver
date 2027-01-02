// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  heldPage,
  withNextPage,
  type Answer,
  type Held,
  type Page,
  type RequestFailure,
} from "./rules.ts";

/** What a list read page by page shows. */
export type RowsShown<Row, Cursor> = {
  /** Null until the first page is there. */
  held: Held<Row, Cursor> | null;
  loading: boolean;
  failure: RequestFailure | null;
};

export const NO_ROWS = { held: null, loading: true, failure: null } as const;

export type ReadRows<Row, Cursor> = (
  cursor: Cursor | null,
) => Promise<Answer<Page<Row, Cursor>>>;

/** How what is held and a fresh read come together. */
export type ReadRowsAgain<Row, Cursor> = (
  held: Held<Row, Cursor>,
  read: ReadRows<Row, Cursor>,
) => Promise<Answer<Held<Row, Cursor>>>;

export interface RowsReader<Row, Cursor> {
  /** Reads what is held again, unless a read is under way. */
  refresh(read: ReadRows<Row, Cursor>, again: ReadRowsAgain<Row, Cursor>): void;
  /** Reads the next page, in place of a refresh under way. */
  more(read: ReadRows<Row, Cursor>): void;
  /** Drops the answer of the read under way. */
  stop(): void;
}

/** Reads a list one request at a time, and tells `show` of each change. */
export function createRowsReader<Row, Cursor>(
  show: (shown: RowsShown<Row, Cursor>) => void,
): RowsReader<Row, Cursor> {
  let shown: RowsShown<Row, Cursor> = NO_ROWS;
  let reading = false;
  // Only the newest request may land.
  let request = 0;

  const change = (next: RowsShown<Row, Cursor>) => {
    shown = next;
    show(next);
  };
  const land = async (asked: Promise<Answer<Held<Row, Cursor>>>) => {
    const mine = ++request;
    reading = true;
    try {
      const answer = await asked;
      if (mine !== request) {
        return;
      }
      change(
        answer.ok
          ? { held: answer.value, loading: false, failure: null }
          : { ...shown, loading: false, failure: answer.failure },
      );
    } finally {
      if (mine === request) {
        reading = false;
      }
    }
  };
  const first = async (read: ReadRows<Row, Cursor>) => {
    const answer = await read(null);
    return answer.ok
      ? { ok: true as const, value: heldPage(answer.value) }
      : answer;
  };
  const under = async (
    held: Held<Row, Cursor>,
    read: ReadRows<Row, Cursor>,
  ) => {
    const answer = await read(held.next);
    return answer.ok
      ? { ok: true as const, value: withNextPage(held, answer.value) }
      : answer;
  };

  return {
    refresh(read, again) {
      if (!reading) {
        const { held } = shown;
        void land(held === null ? first(read) : again(held, read));
      }
    },
    more(read) {
      const { held } = shown;
      if (held !== null && held.next !== null) {
        change({ ...shown, loading: true });
        void land(under(held, read));
      }
    },
    stop() {
      request += 1;
      reading = false;
    },
  };
}
