// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import type { UnknownName } from "../features/rules/builder-model";
import { unknownLabel } from "../i18n/labels.ts";
import { formatSpan } from "./format.ts";
import { isOneOf } from "./named.ts";
import {
  QUEUE_EVENTS,
  readScriptKind,
  SCRIPT_ADAPTERS,
  type QueueEvent,
  type ScriptAdapterName,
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
  kind: string;
  event: string;
}): ScriptTrigger {
  const kind = readScriptKind(run.kind);
  switch (kind) {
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
      return { kind };
    case null:
      return { kind: "UNKNOWN", named: run.event };
    default:
      return kind satisfies never;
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

/** How a run can end, in the order the tabs list them. */
export const SCRIPT_STATUSES = [
  "SUCCEEDED",
  "WARNING",
  "FAILED",
  "TIMED_OUT",
  "INTERRUPTED",
  "SKIPPED",
  "CANCELLED",
] as const;

export type ScriptStatus = (typeof SCRIPT_STATUSES)[number];

/** How a run ended. */
export type ScriptOutcome =
  | { kind: "KNOWN"; status: ScriptStatus }
  /** A way of ending this page does not know, as the daemon named it. */
  | { kind: "UNKNOWN"; named: string };

/** Reads how a run ended. */
export function readOutcome(named: string): ScriptOutcome {
  const status = SCRIPT_STATUSES.find((known) => known === named);
  return status === undefined
    ? { kind: "UNKNOWN", named }
    : { kind: "KNOWN", status };
}

/** How a run ended, as the daemon names it. */
export function outcomeName(outcome: ScriptOutcome): string {
  switch (outcome.kind) {
    case "KNOWN":
      return outcome.status;
    case "UNKNOWN":
      return outcome.named;
    default:
      return outcome satisfies never;
  }
}

/**
 * Why a run was not sandboxed, and whether that marks the run: one the host
 * failed to sandbox.
 */
const UNCONFINED_MARKED = {
  NOT_LINUX: false,
  KERNEL_TOO_OLD: true,
  DISABLED: true,
  REFUSED: true,
  TURNED_OFF: false,
} as const;

export type ScriptUnconfinedCause = keyof typeof UNCONFINED_MARKED;

/** A cause as the daemon named it, one this page does not know included. */
export type NamedUnconfinedCause = ScriptUnconfinedCause | UnknownName;

function isUnconfinedCause(named: string): named is ScriptUnconfinedCause {
  return Object.hasOwn(UNCONFINED_MARKED, named);
}

function isUnknownCause(named: string): named is UnknownName {
  return named !== "" && !isUnconfinedCause(named);
}

/** Reads why a run was not sandboxed; null for one that was. */
export function readUnconfinedCause(
  named: string | null,
): NamedUnconfinedCause | null {
  return named !== null && (isUnconfinedCause(named) || isUnknownCause(named))
    ? named
    : null;
}

/** Whether a run is marked as unconfined. A cause this page does not know marks nothing. */
export function isMarkedUnconfined(run: {
  unconfinedCause: NamedUnconfinedCause | null;
}): boolean {
  return (
    run.unconfinedCause !== null &&
    isUnconfinedCause(run.unconfinedCause) &&
    UNCONFINED_MARKED[run.unconfinedCause]
  );
}

/** What the script was written for. */
export type ScriptAdapter =
  | { kind: ScriptAdapterName }
  /** One this page does not know, as the daemon named it. */
  | { kind: "UNKNOWN"; named: string };

export function readAdapter(named: string): ScriptAdapter {
  return isOneOf(SCRIPT_ADAPTERS, named)
    ? { kind: named }
    : { kind: "UNKNOWN", named };
}

export function adapterLabel(t: Translate, adapter: ScriptAdapter): string {
  switch (adapter.kind) {
    case "SABNZBD":
      return "SABnzbd";
    case "NZBGET":
      return "NZBGet";
    case "UNKNOWN":
      return unknownLabel(t, adapter.named);
    default:
      return adapter satisfies never;
  }
}

/** How long a run took: `240 ms` under a second, then `1.5s`, `2m 05s`. */
export function formatRunDuration(milliseconds: number): string {
  return milliseconds >= 0 && milliseconds < 1000
    ? `${Math.round(milliseconds)} ms`
    : formatSpan(milliseconds);
}
