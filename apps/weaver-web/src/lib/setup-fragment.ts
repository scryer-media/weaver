// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * The one-time setup code handed over in the address, `/#setup-code=K7PM-2XQR`.
 *
 * The Android app opens a new install that way so the code need not be typed
 * with a remote. The code is taken out of the address before anything else on
 * the page runs, held here, and read once into the setup form; the setup
 * request is the only place it goes.
 */

const FRAGMENT = /^#setup-code=([A-Za-z0-9-]{1,32})$/;

let held: string | null = null;

/**
 * Takes the code out of `location`'s fragment, replacing the history entry
 * with the same address minus the fragment. A fragment of any other shape is
 * left alone.
 */
export function captureSetupFragment(
  location: Pick<Location, "hash" | "pathname" | "search">,
  history: Pick<History, "replaceState" | "state">,
): void {
  if (!location.hash.startsWith("#setup-code=")) return;
  const match = FRAGMENT.exec(location.hash);
  history.replaceState(
    history.state,
    "",
    `${location.pathname}${location.search}`,
  );
  if (match) held = match[1]!;
}

/**
 * The handed-over code, for the form that reads it as it mounts. It is let go
 * after the current task, so a form mounted later starts empty; calls in the
 * same task (a development double render) see the same code.
 */
export function claimSetupCode(): string | null {
  const code = held;
  if (code !== null)
    queueMicrotask(() => {
      held = null;
    });
  return code;
}

if (typeof window !== "undefined" && typeof window.location !== "undefined")
  captureSetupFragment(window.location, window.history);
