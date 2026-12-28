// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import type { FailedRequest } from "@/lib/refusal";
import { isOneOf } from "../../data/named.ts";

/** Why a feed is refused for its URL or a secret it links, as the daemon names it. */
export const RSS_FEED_REASONS = [
  "URL_INVALID",
  "SECRET_MISPLACED",
  "SECRET_UNKNOWN",
  "SECRET_INVALID",
] as const;
export type RssFeedReason = (typeof RSS_FEED_REASONS)[number];

/** The code those reasons are given under. */
const REFUSED_AS = "INVALID_INPUT";

/** A refusal the editor shows at the field at fault. */
export interface FeedFieldRefusal {
  field: "url" | "password";
  reason: RssFeedReason;
  /** The secret the URL names, where there is none of that name. */
  name: string | null;
}

/** The part of a feed a refusal says it is about, as the daemon names it. */
const FIELDS = { URL: "url", PASSWORD: "password" } as const;

function fieldOf(
  reason: RssFeedReason,
  name: string | null,
  said: unknown,
): FeedFieldRefusal["field"] {
  if (said === "URL" || said === "PASSWORD") return FIELDS[said];
  switch (reason) {
    case "URL_INVALID":
    case "SECRET_MISPLACED":
      return "url";
    case "SECRET_UNKNOWN":
      return name === null ? "password" : "url";
    case "SECRET_INVALID":
      return "password";
  }
}

/**
 * The field a refused save is about, or null for any other refusal and for a
 * reason this build does not know: `refusalMessage` words those.
 */
export function feedFieldRefusal(
  error: FailedRequest,
): FeedFieldRefusal | null {
  const extensions = error.graphQLErrors[0]?.extensions;
  if (
    extensions?.code !== REFUSED_AS ||
    !isOneOf(RSS_FEED_REASONS, extensions.reason)
  )
    return null;
  const { reason } = extensions;
  const name = typeof extensions.name === "string" ? extensions.name : null;
  return { field: fieldOf(reason, name, extensions.field), reason, name };
}

const REASON_LABELS: Record<RssFeedReason, string> = {
  URL_INVALID: "next.crossSeed.status.BAD_URL",
  SECRET_MISPLACED: "next.rss.reason.SECRET_MISPLACED",
  SECRET_UNKNOWN: "next.webhooks.template.SECRET_UNKNOWN",
  SECRET_INVALID: "next.crossSeed.sourceReason.SECRET_INVALID",
};

export const feedRefusalText = (
  t: Translate,
  { reason, name }: FeedFieldRefusal,
): string =>
  // A picked secret is refused by its id, and no name comes back.
  reason === "SECRET_UNKNOWN" && name === null
    ? t("next.refusal.WEBHOOK_SECRET_UNKNOWN")
    : t(REASON_LABELS[reason], { name: name ?? "" });
