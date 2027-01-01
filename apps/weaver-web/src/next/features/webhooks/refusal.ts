// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { refusalCodeOf, type FailedRequest } from "../../../lib/refusal.ts";
import { isOneOf } from "../../data/named.ts";
import {
  WEBHOOK_HEADER_PROBLEMS,
  WEBHOOK_SECRET_FIELDS,
  WEBHOOK_TEMPLATE_FIELDS,
  WEBHOOK_TEMPLATE_PROBLEMS,
  type WebhookHeaderProblem,
  type WebhookSecretField,
  type WebhookSecretProblemCode,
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
  | { code: "WEBHOOK_HEADER_INVALID"; problem: WebhookHeaderProblem }
  | { code: WebhookSecretProblemCode; field: WebhookSecretField };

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
  const params = error.graphQLErrors[0]?.extensions?.params;
  if (typeof params !== "object" || params === null) return null;
  const given = params as Record<string, unknown>;
  const refused = refusalCodeOf(error);
  switch (refused) {
    case "WEBHOOK_TEMPLATE_INVALID": {
      const { field, code } = given;
      if (
        !isOneOf(WEBHOOK_TEMPLATE_FIELDS, field) ||
        !isOneOf(WEBHOOK_TEMPLATE_PROBLEMS, code)
      )
        return null;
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
      const { reason } = given;
      const index = numberOr(given.index);
      if (!isOneOf(WEBHOOK_HEADER_PROBLEMS, reason) || index === null)
        return null;
      return {
        code: "WEBHOOK_HEADER_INVALID",
        problem: {
          index,
          reason,
          limit: numberOr(given.limit),
          name: textOr(given.name),
        },
      };
    }
    case "WEBHOOK_SECRET_UNKNOWN":
    case "WEBHOOK_SECRET_UNUSABLE":
      return isOneOf(WEBHOOK_SECRET_FIELDS, given.field)
        ? { code: refused, field: given.field }
        : null;
    default:
      return null;
  }
}
