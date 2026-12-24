// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { formatSpan } from "./format.ts";
import {
  QUEUE_EVENTS,
  type QueueEvent,
  type ScriptKind,
} from "./script-instances.ts";

/** What started a script run. */
export type ScriptTrigger =
  | { kind: Exclude<ScriptKind, "QUEUE"> }
  | { kind: "QUEUE"; event: QueueEvent | null }
  /** A queue event this page does not know, as the daemon named it. */
  | { kind: "UNKNOWN_QUEUE_EVENT"; named: string }
  /** A trigger this page does not know, as the daemon named it. */
  | { kind: "UNKNOWN"; named: string };

/**
 * Reads what started a run.
 *
 * `event` is the trigger as the daemon stores it: `post_processing`, or a kind
 * and what it was for, as in `queue:NZB_ADDED`. The id after a feed or a
 * schedule tells a reader nothing and is dropped.
 */
export function readTrigger(run: {
  kind: ScriptKind;
  event: string;
}): ScriptTrigger {
  switch (run.kind) {
    case "QUEUE": {
      const named = run.event.split(":").slice(1).join(":");
      const event = QUEUE_EVENTS.find((known) => known === named) ?? null;
      return event === null && named !== ""
        ? { kind: "UNKNOWN_QUEUE_EVENT", named }
        : { kind: "QUEUE", event };
    }
    case "POST_PROCESSING":
    case "SCAN":
    case "SCHEDULER":
    case "FEED":
    case "RULE":
      return { kind: run.kind };
    default:
      run.kind satisfies never;
      return { kind: "UNKNOWN", named: run.event };
  }
}

/** A trigger in words. A queue event keeps its name. */
export function triggerLabel(t: Translate, trigger: ScriptTrigger): string {
  switch (trigger.kind) {
    case "POST_PROCESSING":
      return t("next.postProcessing.kindPostProcessing");
    case "QUEUE":
      return trigger.event === null
        ? t("next.postProcessing.kindQueue")
        : `${t("next.postProcessing.kindQueue")} · ${trigger.event}`;
    case "UNKNOWN_QUEUE_EVENT":
      return `${t("next.postProcessing.kindQueue")} · ${trigger.named}`;
    case "SCAN":
      return t("next.postProcessing.kindScan");
    case "FEED":
      return t("next.postProcessing.kindFeed");
    case "SCHEDULER":
      return t("next.schedules.schedule");
    case "RULE":
      return t("next.postProcessing.kindRule");
    case "UNKNOWN":
      return trigger.named;
    default: {
      const unhandled: never = trigger;
      return unhandled;
    }
  }
}

/** How long a run took: `240 ms` under a second, then `1.5s`, `2m 05s`. */
export function formatRunDuration(milliseconds: number): string {
  return milliseconds >= 0 && milliseconds < 1000
    ? `${Math.round(milliseconds)} ms`
    : formatSpan(milliseconds);
}
