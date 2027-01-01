// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import {
  refusalCodeOf,
  refusalMessage,
  type FailedRequest,
  type RefusalCode,
} from "../../../lib/refusal.ts";

/** The posting refusals said in the interface's own words; the rest keep the daemon's. */
const WORDED = new Set<RefusalCode>([
  "POSTING_DISABLED",
  "POSTING_PASSWORD_NEEDS_KEY",
]);

/** The `reason`s, given beside the code, said in the interface's own words. */
const WORDED_REASONS = new Set([
  "I2P_UDP_UNSUPPORTED",
  // An archive password refused.
  "EMPTY",
  "TOO_LONG",
  "CONTROL_CHARACTER",
  "NEEDS_7Z",
]);

/** A refused posting request as a sentence, chosen by its `reason`, else its `code`. */
export function postingRefusal(t: Translate, error: FailedRequest): string {
  const reason = error.graphQLErrors[0]?.extensions?.reason;
  if (typeof reason === "string" && WORDED_REASONS.has(reason))
    return t(`next.posting.refusal.${reason}`);
  const code = refusalCodeOf(error);
  return code !== null && WORDED.has(code)
    ? t(`next.posting.refusal.${code}`)
    : refusalMessage(t, error);
}
