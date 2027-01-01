// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { refusalKey } from "../../../lib/refusal.ts";
import { isOneOf } from "../../data/named.ts";
import { isQueueEvent, type QueueEvent } from "../../data/script-instances.ts";
import { unknownLabel } from "../../i18n/labels.ts";
import {
  WEBHOOK_FAILURES,
  WEBHOOK_OUTCOMES,
  WEBHOOK_TEMPLATE_PROBLEMS,
  type Named,
  type WebhookContentType,
  type WebhookEvent,
  type WebhookFailure,
  type WebhookHeaderProblem,
  type WebhookHeaderProblemCode,
  type WebhookOutcome,
  type WebhookSecretProblemCode,
  type WebhookTemplateProblem,
  type WebhookTemplateProblemCode,
} from "./types.ts";

/** What each webhook value reads as: its translation key. */

export const CONTENT_TYPE_LABELS: Record<WebhookContentType, string> = {
  JSON: "next.webhooks.contentType.JSON",
  FORM: "next.webhooks.contentType.FORM",
  TEXT: "next.webhooks.contentType.TEXT",
};

const EVENT_LABELS: Record<QueueEvent, string> = {
  JOB_ADDED: "next.webhooks.eventName.JOB_ADDED",
  JOB_DOWNLOADED: "next.webhooks.eventName.JOB_DOWNLOADED",
  JOB_FINISHED: "next.webhooks.eventName.JOB_FINISHED",
  JOB_DELETED: "next.webhooks.eventName.JOB_DELETED",
  URL_COMPLETED: "next.webhooks.eventName.URL_COMPLETED",
  FILE_DOWNLOADED: "next.webhooks.eventName.FILE_DOWNLOADED",
  NZB_ADDED: "next.webhooks.eventName.NZB_ADDED",
  NZB_NAMED: "next.webhooks.eventName.NZB_NAMED",
  NZB_DOWNLOADED: "next.webhooks.eventName.NZB_DOWNLOADED",
  NZB_MARKED: "next.webhooks.eventName.NZB_MARKED",
  NZB_DELETED: "next.webhooks.eventName.NZB_DELETED",
  TORRENT_ADDED: "next.webhooks.eventName.TORRENT_ADDED",
  TORRENT_DOWNLOADED: "next.webhooks.eventName.TORRENT_DOWNLOADED",
  TORRENT_MARKED: "next.webhooks.eventName.TORRENT_MARKED",
  TORRENT_DELETED: "next.webhooks.eventName.TORRENT_DELETED",
  CROSS_SEED_ADDED: "next.webhooks.eventName.CROSS_SEED_ADDED",
  CROSS_SEED_FAILED: "next.webhooks.eventName.CROSS_SEED_FAILED",
  SEEDING_FINISHED: "next.webhooks.eventName.SEEDING_FINISHED",
  SEEDING_STOPPED: "next.webhooks.eventName.SEEDING_STOPPED",
  QUOTA_NORMAL: "next.webhooks.eventName.QUOTA_NORMAL",
  QUOTA_TRICKLE: "next.webhooks.eventName.QUOTA_TRICKLE",
  QUOTA_STOPPED: "next.webhooks.eventName.QUOTA_STOPPED",
  ROUTE_UP: "next.webhooks.eventName.ROUTE_UP",
  ROUTE_DOWN: "next.webhooks.eventName.ROUTE_DOWN",
};

export const OUTCOME_LABELS: Record<WebhookOutcome, string> = {
  WAITING: "next.download.outcome.waiting",
  WAITING_FOR_ROUTE: "next.webhooks.outcome.WAITING_FOR_ROUTE",
  RETRYING: "next.webhooks.outcome.RETRYING",
  DELIVERED: "next.networking.speed.delivered",
  FAILED: "next.scriptRuns.status.failed",
  DROPPED: "next.webhooks.outcome.DROPPED",
};

const FAILURE_LABELS: Record<WebhookFailure, string> = {
  HTTP_STATUS: "next.webhooks.failure.HTTP_STATUS",
  NO_ROUTE: "next.crossSeed.reason.NO_NETWORK",
  ROUTES_CHANGING: "next.crossSeed.status.ROUTES_CHANGING",
  NAME_UNRESOLVED: "next.crossSeed.status.NAME_UNRESOLVED",
  ADDRESS_REFUSED: "next.crossSeed.status.ADDRESS_REFUSED",
  TLS_FAILED: "next.crossSeed.status.TLS_FAILED",
  TIMED_OUT: "next.scriptRuns.status.timedOut",
  CONNECTION_FAILED: "next.crossSeed.status.CONNECTION_FAILED",
  BAD_ADDRESS: "next.webhooks.failure.BAD_ADDRESS",
  I2P_HOST_OFF_I2P: "next.crossSeed.status.I2P_HOST_OFF_I2P",
  OTHER_HOST_ON_I2P: "next.crossSeed.status.OTHER_HOST_ON_I2P",
  HTTPS_ON_I2P: "next.crossSeed.status.HTTPS_ON_I2P",
  MESSAGE_TOO_LONG: "next.webhooks.failure.MESSAGE_TOO_LONG",
  SECRET_SEALED: "next.webhooks.failure.SECRET_SEALED",
  SECRET_UNUSABLE: "next.webhooks.failure.SECRET_UNUSABLE",
  QUEUE_FULL: "next.webhooks.failure.QUEUE_FULL",
  EXPIRED: "next.webhooks.failure.EXPIRED",
  INTERNAL: "next.webhooks.failure.INTERNAL",
};

const TEMPLATE_PROBLEM_LABELS: Record<WebhookTemplateProblemCode, string> = {
  TOO_LONG: "next.webhooks.template.TOO_LONG",
  TOO_MANY_TOKENS: "next.webhooks.template.TOO_MANY_TOKENS",
  TOO_MANY_FILTERS: "next.webhooks.template.TOO_MANY_FILTERS",
  UNMATCHED_OPEN: "next.webhooks.template.UNMATCHED_OPEN",
  UNMATCHED_CLOSE: "next.webhooks.template.UNMATCHED_CLOSE",
  EMPTY_NAME: "next.webhooks.template.EMPTY_NAME",
  BAD_PADDING: "next.webhooks.template.BAD_PADDING",
  PADDING_TOO_WIDE: "next.webhooks.template.PADDING_TOO_WIDE",
  UNKNOWN_FILTER: "next.webhooks.template.UNKNOWN_FILTER",
  BAD_FILTER_ARGUMENT: "next.webhooks.template.BAD_FILTER_ARGUMENT",
  FILTER_ARGUMENT_TOO_LARGE: "next.webhooks.template.FILTER_ARGUMENT_TOO_LARGE",
  JSON_LIST_NOT_LAST: "next.webhooks.template.JSON_LIST_NOT_LAST",
  BAD_GUARD: "next.webhooks.template.BAD_GUARD",
  NESTED_GROUP: "next.webhooks.template.NESTED_GROUP",
  GROUP_ALTERNATIVE: "next.webhooks.template.GROUP_ALTERNATIVE",
  UNKNOWN_NAME: "next.webhooks.template.UNKNOWN_NAME",
  PADDING_ON_LIST: "next.webhooks.template.PADDING_ON_LIST",
  LIST_FILTER_ON_TEXT: "next.webhooks.template.LIST_FILTER_ON_TEXT",
  JSON_LIST_OUTSIDE_JSON: "next.webhooks.template.JSON_LIST_OUTSIDE_JSON",
  SECRET_UNKNOWN: "next.webhooks.template.SECRET_UNKNOWN",
  SECRET_FILTER: "next.webhooks.template.SECRET_FILTER",
};

const HEADER_PROBLEM_LABELS: Record<WebhookHeaderProblemCode, string> = {
  EMPTY_NAME: "next.webhooks.header.EMPTY_NAME",
  NAME_TOO_LONG: "next.webhooks.header.NAME_TOO_LONG",
  NAME_LINE_BREAK: "next.webhooks.header.NAME_LINE_BREAK",
  NAME_NOT_TOKEN: "next.webhooks.header.NAME_NOT_TOKEN",
  SET_BY_SENDER: "next.webhooks.header.SET_BY_SENDER",
  VALUE_TOO_LONG: "next.webhooks.header.VALUE_TOO_LONG",
  VALUE_LINE_BREAK: "next.webhooks.header.VALUE_LINE_BREAK",
  VALUE_NOT_VISIBLE_ASCII: "next.webhooks.header.VALUE_NOT_VISIBLE_ASCII",
  DUPLICATE: "next.webhooks.header.DUPLICATE",
  TOO_MANY: "next.webhooks.header.TOO_MANY",
  VALUE_MISSING: "next.webhooks.header.VALUE_MISSING",
  SECRET_UNKNOWN: "next.webhooks.template.SECRET_UNKNOWN",
};

/** What an event is called; one newer than this page is told as unknown. */
export function eventLabel(t: Translate, event: WebhookEvent): string {
  return isQueueEvent(event) ? t(EVENT_LABELS[event]) : unknownLabel(t, event);
}

/** How a delivery stands. */
export const outcomeLabel = (t: Translate, outcome: Named<WebhookOutcome>) =>
  isOneOf(WEBHOOK_OUTCOMES, outcome)
    ? t(OUTCOME_LABELS[outcome])
    : unknownLabel(t, outcome);

/** Why a delivery failed or waits; an answer with a refusing status names the status. */
export const failureText = (
  t: Translate,
  cause: Named<WebhookFailure>,
  httpStatus: number | null,
) =>
  isOneOf(WEBHOOK_FAILURES, cause)
    ? t(FAILURE_LABELS[cause], { status: httpStatus ?? "" })
    : unknownLabel(t, cause);

/** Why a linked secret keeps the webhook from being saved, where it is linked. */
export const secretProblemText = (
  t: Translate,
  code: WebhookSecretProblemCode,
) => t(refusalKey(code));

/** A secret deleted since its name was read is told without one. */
const secretGone = (
  code: WebhookTemplateProblem["code"] | WebhookHeaderProblemCode,
  name: string | null,
) => code === "SECRET_UNKNOWN" && name === null;

export const templateProblemText = (
  t: Translate,
  { code, limit, filter, name }: WebhookTemplateProblem,
) => {
  if (secretGone(code, name))
    return secretProblemText(t, "WEBHOOK_SECRET_UNKNOWN");
  return isOneOf(WEBHOOK_TEMPLATE_PROBLEMS, code)
    ? t(TEMPLATE_PROBLEM_LABELS[code], {
        limit: limit ?? "",
        filter: filter ?? "",
        name: name ?? "",
      })
    : unknownLabel(t, code);
};

export const headerProblemText = (
  t: Translate,
  { reason, limit, name }: WebhookHeaderProblem,
) =>
  secretGone(reason, name)
    ? secretProblemText(t, "WEBHOOK_SECRET_UNKNOWN")
    : t(HEADER_PROBLEM_LABELS[reason], {
        limit: limit ?? "",
        name: name ?? "",
      });
