// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { BrowsingState } from "./browsing.ts";
import { catchingState, type CatchingState } from "./catching.ts";
import type { LimitFault } from "./limit.ts";
import type { PageLink } from "./links.ts";
import type { QueueGlance } from "./operations.ts";
import type { HeldSend } from "./sends.ts";
import type { Answer, Failure } from "./weaver.ts";

/** What the popup shows, from what is stored and what Weaver last said. */

export type PageLinks =
  | { kind: "loading" }
  | { kind: "failed" }
  | { kind: "ready"; links: PageLink[] };

/** What is open in the queue's section. */
export type Panel = "none" | "limit" | "pause";

export type QueueFault =
  /** Weaver did not do what it was asked. */
  | { kind: "call"; why: Failure }
  /** What was typed is no limit. */
  | { kind: "limit"; fault: LimitFault };

export interface PopupHeld {
  /** The linked Weaver's address. */
  base: string | null;
  linkEnded: boolean;
  browsing: BrowsingState | null;
  /** What browsing is being switched to. */
  turning: boolean | null;
  catchClicks: boolean | null;
  sends: HeldSend[];
  queue: Answer<QueueGlance> | null;
  /** Why the last change asked for was not made. */
  fault: QueueFault | null;
  panel: Panel;
  /** Weaver is being asked for a change. */
  acting: boolean;
  /** Null while the links are not looked at. */
  links: PageLinks | null;
}

export type QueueView =
  | { kind: "loading" }
  | { kind: "failed"; why: Failure }
  | {
      kind: "ready";
      glance: QueueGlance;
      fault: QueueFault | null;
      panel: Panel;
      acting: boolean;
    };

export type WeaverView =
  | { kind: "notLinked"; ended: boolean }
  | { kind: "linked"; host: string; queue: QueueView };

export interface PopupView {
  browsing: { state: BrowsingState | null; on: boolean };
  catching: CatchingState;
  weaver: WeaverView;
  sends: HeldSend[];
  links: PageLinks | null;
}

function browsingOn(state: BrowsingState | null): boolean {
  switch (state?.kind) {
    case undefined:
    case "off":
    case "notConfigured":
      return false;
    case "browsingOff":
    case "notListening":
    case "on":
    case "loginRefused":
    case "controlledElsewhere":
      return true;
  }
}

function queueView({ queue, fault, panel, acting }: PopupHeld): QueueView {
  if (queue === null) return { kind: "loading" };
  if (queue.kind !== "ok") return { kind: "failed", why: queue };
  const glance = queue.data;
  // There is no pausing what is paused.
  const open = panel === "pause" && glance.paused ? "none" : panel;
  return { kind: "ready", glance, fault, panel: open, acting };
}

export function popupView(held: PopupHeld): PopupView {
  const { base, browsing } = held;
  return {
    browsing: { state: browsing, on: held.turning ?? browsingOn(browsing) },
    catching: catchingState(base !== null, held.catchClicks),
    weaver:
      base === null
        ? { kind: "notLinked", ended: held.linkEnded }
        : { kind: "linked", host: new URL(base).host, queue: queueView(held) },
    sends: held.sends,
    links: base === null ? null : held.links,
  };
}
