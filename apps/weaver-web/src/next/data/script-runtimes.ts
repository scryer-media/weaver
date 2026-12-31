// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";

/** The Python and Go toolchains the daemon installs for scripts. */

export type ScriptRuntimeName = "PYTHON" | "GO";

export type ScriptRuntimeState =
  | "UNSUPPORTED"
  | "UNAVAILABLE"
  | "NOT_INSTALLED"
  | "INSTALLING"
  | "INSTALLED"
  | "FAILED";

export type ScriptRuntimeLineState =
  "UNCHECKED" | "LISTED" | "NO_LONGER_LISTED";

export type ScriptRuntimeErrorCode =
  | "ROUTE_FAILED"
  | "HTTP_STATUS"
  | "TOO_LARGE"
  | "BROKEN_OFF"
  | "STALLED"
  | "LISTING_UNREADABLE"
  | "NO_RELEASE"
  | "LINE_NOT_LISTED"
  | "LENGTH_MISMATCH"
  | "HASH_MISMATCH"
  | "ARCHIVE_UNSAFE"
  | "ARCHIVE_UNREADABLE"
  | "DISK_FAILED";

/** What each cause reads as: some differ only in how the daemon found out. */
const ERROR_KEYS: Record<ScriptRuntimeErrorCode, string> = {
  ROUTE_FAILED: "next.scriptRuntime.error.unreachable",
  HTTP_STATUS: "next.scriptRuntime.error.hostError",
  TOO_LARGE: "next.scriptRuntime.error.tooLarge",
  BROKEN_OFF: "next.scriptRuntime.error.brokenOff",
  STALLED: "next.scriptRuntime.error.stalled",
  LISTING_UNREADABLE: "next.scriptRuntime.error.listing",
  NO_RELEASE: "next.scriptRuntime.error.noRelease",
  LINE_NOT_LISTED: "next.scriptRuntime.error.notOffered",
  LENGTH_MISMATCH: "next.scriptRuntime.error.mismatch",
  HASH_MISMATCH: "next.scriptRuntime.error.mismatch",
  ARCHIVE_UNSAFE: "next.scriptRuntime.error.archive",
  ARCHIVE_UNREADABLE: "next.scriptRuntime.error.archive",
  DISK_FAILED: "next.scriptRuntime.error.disk",
};

export interface ScriptRuntimeError {
  code: ScriptRuntimeErrorCode;
  message: string;
}

export interface ScriptRuntimeLine {
  major: number;
  minor: number;
}

export interface ScriptRuntimeOffer {
  line: ScriptRuntimeLine;
  version: string;
}

export interface ScriptRuntime {
  runtime: ScriptRuntimeName;
  state: ScriptRuntimeState;
  /** The version in use, during an install or upgrade too. */
  version: string | null;
  /** Where the installed line stands, null without one. */
  lineState: ScriptRuntimeLineState | null;
  received: number | null;
  total: number | null;
  error: ScriptRuntimeError | null;
  autoUpdate: boolean;
  availableSafe: string | null;
  availableUnsafe: string | null;
  /** Newest first. */
  offered: ScriptRuntimeOffer[];
  checking: boolean;
  checkError: ScriptRuntimeError | null;
}

export function runtimeErrorText(
  t: Translate,
  error: ScriptRuntimeError,
): string {
  return t(ERROR_KEYS[error.code]);
}

export function lineLabel(line: ScriptRuntimeLine): string {
  return `${line.major}.${line.minor}`;
}

/**
 * A version as the operator reads it: without the publisher's build, unless
 * that is all it differs by from `installed`.
 */
export function versionLabel(version: string, installed?: string): string {
  const [number = version] = version.split("+");
  return number === installed?.split("+")[0] ? version : number;
}

/** The installed line, when its publisher no longer updates it. */
export function runtimeDroppedLine(runtime: ScriptRuntime): string | null {
  return runtime.lineState === "NO_LONGER_LISTED" && runtime.version !== null
    ? runtime.version.split(".").slice(0, 2).join(".")
    : null;
}

/** Whether the daemon can install this toolchain on its machine. */
export function runtimeOffered(runtime: ScriptRuntime): boolean {
  switch (runtime.state) {
    case "UNSUPPORTED":
    case "UNAVAILABLE":
      return false;
    case "NOT_INSTALLED":
    case "INSTALLING":
    case "INSTALLED":
    case "FAILED":
      return true;
  }
}

/** Whether something is under way that ends by itself. */
export function runtimeMoving(runtime: ScriptRuntime): boolean {
  return runtime.state === "INSTALLING" || runtime.checking;
}

/** How much of the archive has arrived, null until its size is known. */
export function runtimeProgress(runtime: ScriptRuntime): number | null {
  if (runtime.state !== "INSTALLING" || !runtime.total) return null;
  return Math.min(1, (runtime.received ?? 0) / runtime.total);
}

/**
 * The versions there is a button for: a later line always, and a later patch
 * unless the daemon installs those by itself.
 */
export function runtimeUpgrades(runtime: ScriptRuntime): string[] {
  if (runtime.version === null || runtime.state === "INSTALLING") return [];
  return [
    runtime.autoUpdate ? null : runtime.availableSafe,
    runtime.availableUnsafe,
  ].filter((version) => version !== null);
}
