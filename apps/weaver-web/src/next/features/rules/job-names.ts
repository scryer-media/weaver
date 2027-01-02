// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Answer } from "../../data/rules.ts";

/** Most jobs named by one request. */
const NAMES_AT_ONCE = 100;
/** Jobs whose names are kept beside those last asked for. */
export const NAMES_KEPT = 1_000;

/**
 * The names of the jobs asked for; each is asked for once while it is kept.
 * Those asked for longest ago go first, and the ones last asked for stay
 * however many they are. `show` is told the names held when some are added.
 */
export function createJobNames(
  read: (
    ids: readonly string[],
  ) => Promise<Answer<ReadonlyMap<string, string>>>,
  show: (names: ReadonlyMap<string, string>) => void,
): (jobIds: readonly string[]) => Promise<void> {
  // Null while it is asked for, or when no job has the id. Asked for longest
  // ago first.
  const held = new Map<string, string | null>();
  return async (jobIds) => {
    const wanted = [...new Set(jobIds)];
    const missing = wanted.filter((id) => !held.has(id));
    for (const id of wanted) {
      const name = held.get(id) ?? null;
      held.delete(id);
      held.set(id, name);
    }
    const most = Math.max(NAMES_KEPT, wanted.length);
    for (const id of held.keys()) {
      if (held.size <= most) {
        break;
      }
      held.delete(id);
    }
    for (let at = 0; at < missing.length; at += NAMES_AT_ONCE) {
      const ids = missing.slice(at, at + NAMES_AT_ONCE);
      const answer = await read(ids);
      // One that went meanwhile is asked for again when it is wanted.
      const waiting = ids.filter((id) => held.get(id) === null);
      if (answer.ok) {
        for (const id of waiting) {
          held.set(id, answer.value.get(id) ?? null);
        }
        show(
          new Map(
            [...held].flatMap(([id, name]) =>
              name === null ? [] : [[id, name] as const],
            ),
          ),
        );
      } else {
        waiting.forEach((id) => held.delete(id));
      }
    }
  };
}
