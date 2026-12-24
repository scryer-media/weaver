// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { FailedRequest } from "@/lib/refusal";
import {
  WEBHOOK_HEADER_PROBLEMS,
  WEBHOOK_TEMPLATE_FIELDS,
  WEBHOOK_TEMPLATE_PROBLEMS,
  type WebhookHeaderProblem,
  type WebhookTemplateField,
  type WebhookTemplateProblem,
} from "./types.ts";

/** A refusal the editor shows at the field at fault. */
export type WebhookFieldRefusal =
  | {
      code: "WEBHOOK_TEMPLATE_INVALID";
      field: WebhookTemplateField;
      problem: WebhookTemplateProblem;
    }
  | { code: "WEBHOOK_HEADER_INVALID"; problem: WebhookHeaderProblem };

const oneOf = <T extends string>(
  known: readonly T[],
  value: unknown,
): T | null => known.find((entry) => entry === value) ?? null;

const numberOr = (value: unknown) => (typeof value === "number" ? value : null);
const textOr = (value: unknown) => (typeof value === "string" ? value : null);

/**
 * The field a refused save names, or null for a refusal of the webhook as a
 * whole, and for a field or a reason this build does not know: `refusalMessage`
 * words those.
 */
export function webhookFieldRefusal(
  error: FailedRequest,
): WebhookFieldRefusal | null {
  const extensions = error.graphQLErrors[0]?.extensions;
  const params = extensions?.params;
  if (typeof params !== "object" || params === null) return null;
  const given = params as Record<string, unknown>;
  switch (extensions?.code) {
    case "WEBHOOK_TEMPLATE_INVALID": {
      const field = oneOf(WEBHOOK_TEMPLATE_FIELDS, given.field);
      const code = oneOf(WEBHOOK_TEMPLATE_PROBLEMS, given.code);
      if (field === null || code === null) return null;
      return {
        code: "WEBHOOK_TEMPLATE_INVALID",
        field,
        problem: {
          code,
          offset: numberOr(given.offset),
          limit: numberOr(given.limit),
          filter: textOr(given.filter),
          name: textOr(given.name),
        },
      };
    }
    case "WEBHOOK_HEADER_INVALID": {
      const reason = oneOf(WEBHOOK_HEADER_PROBLEMS, given.reason);
      const index = numberOr(given.index);
      if (reason === null || index === null) return null;
      return {
        code: "WEBHOOK_HEADER_INVALID",
        problem: { index, reason, limit: numberOr(given.limit) },
      };
    }
    default:
      return null;
  }
}
