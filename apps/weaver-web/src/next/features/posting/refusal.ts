// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { refusalMessage, type FailedRequest } from "@/lib/refusal";

/** The posting refusals said in the interface's own words; the rest keep the daemon's. */
const WORDED = new Set([
  "POSTING_DISABLED",
  "POSTING_NO_GROUPS",
  "POSTING_NO_FROM",
]);

/** A refused posting request as a sentence, chosen by its `code`. */
export function postingRefusal(t: Translate, error: FailedRequest): string {
  const code = error.graphQLErrors[0]?.extensions?.code;
  return typeof code === "string" && WORDED.has(code)
    ? t(`next.posting.refusal.${code}`)
    : refusalMessage(t, error);
}
