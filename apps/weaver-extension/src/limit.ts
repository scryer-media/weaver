// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** The download limit, as it is typed and as Weaver is told of it. */

const MEGA = 1_000_000;

/** The largest whole number a GraphQL `Int` is sure to carry. */
export const MAX_LIMIT_BPS = 2_147_483_647;

export type LimitEdit =
  { kind: "limit"; bytesPerSecond: number } | { kind: "none" };

export type LimitFault = "required" | "invalid" | "tooLarge";

export type LimitCheck = LimitEdit | { kind: "fault"; fault: LimitFault };

/** What was typed, in MB/s. 0 is a limit too: it lets nothing through. */
export function checkLimit(typed: string): LimitCheck {
  const words = typed.trim().replace(",", ".");
  if (words === "") return { kind: "fault", fault: "required" };
  if (!/^(?:\d+\.?\d*|\.\d+)$/.test(words)) {
    return { kind: "fault", fault: "invalid" };
  }
  const value = Number(words);
  const bytesPerSecond = Math.round(value * MEGA);
  if (bytesPerSecond > MAX_LIMIT_BPS) {
    return { kind: "fault", fault: "tooLarge" };
  }
  // Less than a byte is not the same as nothing.
  if (bytesPerSecond === 0 && value > 0) {
    return { kind: "fault", fault: "invalid" };
  }
  return { kind: "limit", bytesPerSecond };
}

/** A limit as the field holds it. */
export function limitField(bytesPerSecond: number | null): string {
  return bytesPerSecond === null ? "" : String(bytesPerSecond / MEGA);
}

/** The download limit alone: Weaver keeps the upload limit it is not sent. */
export function bandwidthInput(edit: LimitEdit): {
  downloadBps: number | null;
} {
  switch (edit.kind) {
    case "limit":
      return { downloadBps: edit.bytesPerSecond };
    case "none":
      return { downloadBps: null };
  }
}
