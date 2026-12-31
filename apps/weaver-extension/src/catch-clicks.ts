// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { api } from "./browser.ts";
import {
  decideClick,
  type CatchingChanged,
  type SiteCalls,
} from "./catching.ts";

/** Runs in every I2P site. It holds one thing: whether clicks are caught. */

let inEffect = false;

function call<K extends keyof SiteCalls>(
  name: K,
  ask: SiteCalls[K]["ask"],
): Promise<SiteCalls[K]["answer"]> {
  return api.runtime.sendMessage({ name, ask });
}

async function learn(): Promise<void> {
  inEffect = (await call("catching", null)) === true;
}

/** The link a click is on or inside of, also within a shadow tree. */
function linkOf(event: MouseEvent): HTMLAnchorElement | null {
  const link = event
    .composedPath()
    .find((at) => at instanceof HTMLAnchorElement && at.hasAttribute("href"));
  return link instanceof HTMLAnchorElement ? link : null;
}

document.addEventListener(
  "click",
  (event) => {
    // Gone once the extension is reloaded or removed: nothing would answer.
    if (!inEffect || api.runtime?.id === undefined) return;
    const link = linkOf(event);
    const decision = decideClick(
      {
        trusted: event.isTrusted,
        button: event.button,
        ctrl: event.ctrlKey,
        meta: event.metaKey,
        shift: event.shiftKey,
        alt: event.altKey,
        href: link?.href ?? null,
      },
      inEffect,
    );
    if (decision.kind === "ignore") return;
    event.preventDefault();
    const text = (link?.textContent ?? "").slice(0, 1000);
    void call("caught", { url: decision.url, text });
  },
  { capture: true },
);

api.runtime.onMessage.addListener((changed: CatchingChanged) => {
  inEffect = changed.inEffect;
});

// A page kept for "back" was told nothing while it was away.
window.addEventListener("pageshow", ({ persisted }) => {
  if (persisted) void learn();
});

void learn();
