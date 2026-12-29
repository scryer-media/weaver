// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useSyncExternalStore } from "react";
import {
  EXTENSION_ATTRIBUTE,
  readBrowserExtension,
  type BrowserExtension,
} from "@/lib/browser-extension";

function subscribe(changed: () => void): () => void {
  const observer = new MutationObserver(changed);
  observer.observe(document.documentElement, {
    attributeFilter: [EXTENSION_ATTRIBUTE],
  });
  return () => observer.disconnect();
}

const mark = () => document.documentElement.getAttribute(EXTENSION_ATTRIBUTE);

/** Whether this browser has the extension linked to this Weaver, as it changes. */
export function useBrowserExtension(): BrowserExtension {
  return readBrowserExtension(useSyncExternalStore(subscribe, mark));
}
