// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * The pairing code handed over in the address the TV's QR code opens,
 * `/pair#pair=K7P2XQ`.
 *
 * It is taken out of the address before anything else on the page runs, held
 * here, and read into the pair page's field; the pair request is the only
 * place it goes.
 */

const PREFIX = "#pair=";
const FRAGMENT = /^#pair=([A-Za-z0-9-]{1,16})$/;

let held: string | null = null;

/**
 * Takes the code out of `location`'s fragment, replacing the history entry
 * with the same address minus the fragment. A fragment of any other shape is
 * left alone.
 */
export function capturePairFragment(
  location: Pick<Location, "hash" | "pathname" | "search">,
  history: Pick<History, "replaceState" | "state">,
): void {
  if (!location.hash.startsWith(PREFIX)) return;
  const match = FRAGMENT.exec(location.hash);
  history.replaceState(
    history.state,
    "",
    `${location.pathname}${location.search}`,
  );
  if (match) held = match[1]!;
}

/**
 * The handed-over code, for the page that reads it as it mounts. It is let go
 * after the current task, so a page mounted later starts empty; calls in the
 * same task (a development double render) see the same code.
 */
export function claimPairCode(): string | null {
  const code = held;
  if (code !== null)
    queueMicrotask(() => {
      held = null;
    });
  return code;
}

if (typeof window !== "undefined" && typeof window.location !== "undefined")
  capturePairFragment(window.location, window.history);
