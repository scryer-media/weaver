// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { refusalCode, type FailedRequest } from "../../../lib/refusal.ts";
import { isOneOf } from "../../data/named.ts";
import type { FieldProblem } from "./FieldProblem";

/** Why a text is refused, for the secrets it names or for its host, as the daemon names it. */
export const SECRET_TEXT_REASONS = [
  "URL_INVALID",
  "SECRET_MISPLACED",
  "SECRET_UNKNOWN",
  "SECRET_INVALID",
  "I2P_HOST_OFF_I2P",
  "OTHER_HOST_ON_I2P",
  "HTTPS_ON_I2P",
] as const;
export type SecretTextReason = (typeof SECRET_TEXT_REASONS)[number];

/** The codes a DNS server's URL is refused with, each a reason of its own. */
export const DNS_SECRET_CODES = [
  "PROXY_DNS_URL_SECRET_MISPLACED",
  "PROXY_DNS_URL_SECRET_UNKNOWN",
  "PROXY_DNS_URL_SECRET_INVALID",
] as const;
type DnsSecretCode = (typeof DNS_SECRET_CODES)[number];

const DNS_REASONS: Record<DnsSecretCode, SecretTextReason> = {
  PROXY_DNS_URL_SECRET_MISPLACED: "SECRET_MISPLACED",
  PROXY_DNS_URL_SECRET_UNKNOWN: "SECRET_UNKNOWN",
  PROXY_DNS_URL_SECRET_INVALID: "SECRET_INVALID",
};

/** A refusal shown at the field that holds the text. */
export interface SecretTextRefusal {
  reason: SecretTextReason;
  /** The secret at fault, where the daemon names one. */
  name: string | null;
  /** Where in a URL a secret may stand: a DNS server's takes one in its path alone. */
  allowed: "PATH" | "PATH_AND_QUERY";
}

const nameIn = (values: unknown): string | null => {
  if (typeof values !== "object" || values === null) return null;
  const { name } = values as { name?: unknown };
  return typeof name === "string" ? name : null;
};

/**
 * What a refusal says of the secrets a text names, or null for any other
 * refusal and for a reason this build does not know: `refusalMessage` words
 * those.
 */
export function secretTextRefusal(
  error: FailedRequest,
): SecretTextRefusal | null {
  const extensions = error.graphQLErrors[0]?.extensions;
  if (isOneOf(DNS_SECRET_CODES, extensions?.code))
    return {
      reason: DNS_REASONS[extensions.code],
      name: nameIn(extensions.params),
      allowed: "PATH",
    };
  if (
    // The code those reasons are given under.
    refusalCode(extensions?.code) !== "INVALID_INPUT" ||
    !isOneOf(SECRET_TEXT_REASONS, extensions?.reason)
  )
    return null;
  return {
    reason: extensions.reason,
    name: nameIn(extensions),
    allowed: "PATH_AND_QUERY",
  };
}

function refusalText(
  t: Translate,
  { reason, name, allowed }: SecretTextRefusal,
): string {
  switch (reason) {
    case "URL_INVALID":
      return t("next.crossSeed.status.BAD_URL");
    case "SECRET_MISPLACED":
      return allowed === "PATH"
        ? t("next.refusal.PROXY_DNS_URL_SECRET_MISPLACED")
        : t("next.rss.reason.SECRET_MISPLACED");
    case "SECRET_UNKNOWN":
      // One picked by its id, or gone as the text was saved, has no name.
      return name === null
        ? t("next.refusal.WEBHOOK_SECRET_UNKNOWN")
        : t("next.webhooks.template.SECRET_UNKNOWN", { name });
    case "SECRET_INVALID":
      return name === null
        ? t("next.crossSeed.sourceReason.SECRET_INVALID")
        : t("next.refusal.PROXY_DNS_URL_SECRET_INVALID", { name });
    case "I2P_HOST_OFF_I2P":
      return t("next.crossSeed.status.I2P_HOST_OFF_I2P");
    case "OTHER_HOST_ON_I2P":
      return t("next.crossSeed.status.OTHER_HOST_ON_I2P");
    case "HTTPS_ON_I2P":
      return t("next.crossSeed.status.HTTPS_ON_I2P");
  }
}

/** The refusal as its field shows it. */
export const secretTextProblem = (
  t: Translate,
  refusal: SecretTextRefusal,
): FieldProblem => ({
  code: refusal.reason,
  text: refusalText(t, refusal),
});

/** A refusal of one of a script job's inputs. */
export interface ScriptInputRefusal {
  /** The input at fault, by its name. */
  input: string;
  refusal: SecretTextRefusal;
}

/** The input a refused script job is at fault in, or null where none of `inputs` is. */
export function scriptInputRefusal(
  error: FailedRequest,
  inputs: readonly { name: string }[],
): ScriptInputRefusal | null {
  const refusal = secretTextRefusal(error);
  const input = error.graphQLErrors[0]?.extensions?.input;
  return refusal !== null && inputs.some(({ name }) => name === input)
    ? { input: input as string, refusal }
    : null;
}
