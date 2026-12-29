// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { FailedRequest } from "@/lib/refusal";
import {
  secretTextRefusal,
  type SecretTextReason,
  type SecretTextRefusal,
} from "../secrets/refusal.ts";

/** A refusal the feed editor shows at the field at fault. */
export interface FeedFieldRefusal {
  field: "url" | "password";
  refusal: SecretTextRefusal;
}

/** The part of a feed a refusal says it is about, as the daemon names it. */
const FIELDS = { URL: "url", PASSWORD: "password" } as const;

function fieldOf(
  reason: SecretTextReason,
  name: string | null,
  said: unknown,
): FeedFieldRefusal["field"] {
  if (said === "URL" || said === "PASSWORD") return FIELDS[said];
  switch (reason) {
    case "URL_INVALID":
    case "SECRET_MISPLACED":
    case "I2P_HOST_OFF_I2P":
    case "OTHER_HOST_ON_I2P":
    case "HTTPS_ON_I2P":
      return "url";
    case "SECRET_UNKNOWN":
      return name === null ? "password" : "url";
    case "SECRET_INVALID":
      return "password";
  }
}

/** The field a refused save is about, or null where it is about neither. */
export function feedFieldRefusal(
  error: FailedRequest,
): FeedFieldRefusal | null {
  const refusal = secretTextRefusal(error);
  if (refusal === null) return null;
  const said = error.graphQLErrors[0]?.extensions?.field;
  return { field: fieldOf(refusal.reason, refusal.name, said), refusal };
}
