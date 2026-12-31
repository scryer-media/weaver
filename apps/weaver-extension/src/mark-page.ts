// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { api } from "./browser.ts";
import type { SiteCalls } from "./catching.ts";

/** Runs in the site of the linked Weaver, and marks the pages that are its. */

async function markPage(): Promise<void> {
  // Null is that the background failed at it.
  const answer: SiteCalls["mark"]["answer"] | null =
    await api.runtime.sendMessage({ name: "mark", ask: null });
  switch (answer?.kind) {
    case "linked":
      document.documentElement.setAttribute(
        "data-weaver-extension",
        answer.version,
      );
      return;
    case "notLinked":
    case undefined:
      return;
  }
}

// No answer is no mark.
markPage().catch(() => undefined);
