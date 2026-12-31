// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { FailedRequest } from "@/lib/refusal";
import type { NamedQueueEvent } from "../../data/script-instances.ts";
import type { SecretRef } from "../../data/secrets.ts";
import type { UnknownName } from "../rules/builder-model";

/**
 * What the server says of webhooks, as the screens read it.
 *
 * Every kind, outcome and refusal here is closed: a new one is added to its
 * list, and the compiler then names each place that has to say something of it.
 * `Named` is one as the server named it: a value this page does not know is
 * kept as it came.
 */
export type Named<T extends string> = T | UnknownName;

/** The events scripts and webhooks share, one this page does not know included. */
export type WebhookEvent = NamedQueueEvent;

export const WEBHOOK_METHODS = ["POST", "PUT", "GET"] as const;
export type WebhookMethod = (typeof WEBHOOK_METHODS)[number];

export const WEBHOOK_CONTENT_TYPES = ["JSON", "FORM", "TEXT"] as const;
export type WebhookContentType = (typeof WEBHOOK_CONTENT_TYPES)[number];

export const WEBHOOK_ROUTE_KINDS = [
  "OUTBOUND",
  "CROSS_SEED_SEARCH",
  "RSS_FEED",
] as const;
export type WebhookRouteKind = (typeof WEBHOOK_ROUTE_KINDS)[number];

/** The saved route a webhook's requests leave on; only a feed's names a feed. */
export interface WebhookRoute {
  kind: Named<WebhookRouteKind>;
  feedId: number | null;
}

/** A route a webhook may use; a feed's carries the feed's name. */
export interface WebhookRouteChoice extends WebhookRoute {
  feedName: string | null;
}

export const WEBHOOK_OUTCOMES = [
  "WAITING",
  "WAITING_FOR_ROUTE",
  "RETRYING",
  "DELIVERED",
  "FAILED",
  "DROPPED",
] as const;
export type WebhookOutcome = (typeof WEBHOOK_OUTCOMES)[number];

export const WEBHOOK_FAILURES = [
  "HTTP_STATUS",
  "NO_ROUTE",
  "ROUTES_CHANGING",
  "NAME_UNRESOLVED",
  "ADDRESS_REFUSED",
  "TLS_FAILED",
  "TIMED_OUT",
  "CONNECTION_FAILED",
  "BAD_ADDRESS",
  "I2P_HOST_OFF_I2P",
  "OTHER_HOST_ON_I2P",
  "HTTPS_ON_I2P",
  "MESSAGE_TOO_LONG",
  "SECRET_SEALED",
  "SECRET_UNUSABLE",
  "QUEUE_FULL",
  "EXPIRED",
  "INTERNAL",
] as const;
export type WebhookFailure = (typeof WEBHOOK_FAILURES)[number];

export interface WebhookRow {
  id: number;
  name: string;
  enabled: boolean;
  /** Scheme, host and port: the rest of an address may hold a secret. */
  destination: string;
  events: readonly WebhookEvent[];
  lastDelivery: {
    outcome: Named<WebhookOutcome>;
    httpStatus: number | null;
    at: number;
  } | null;
}

export interface WebhookPage {
  webhooks: readonly WebhookRow[];
  nextAfter: number | null;
}

/** One webhook as its editor reads it: of a stored secret, only that there is one. */
export interface WebhookDetail {
  id: number;
  name: string;
  enabled: boolean;
  events: readonly WebhookEvent[];
  method: Named<WebhookMethod>;
  /** Null when what is stored does not open with this instance's key. */
  address: string | null;
  route: WebhookRoute;
  contentType: Named<WebhookContentType>;
  /** Null sends the default body. */
  bodyTemplate: string | null;
  headers: readonly { name: string; hasValue: boolean }[];
  username: string | null;
  /** Whether there is one, typed or linked. */
  hasPassword: boolean;
  /** The saved secret it is linked to. */
  passwordSecret: SecretRef | null;
  hasSigningSecret: boolean;
  signingSecret: SecretRef | null;
}

export interface WebhookName {
  id: number;
  name: string;
}

export interface WebhookDelivery {
  id: number;
  at: number;
  event: WebhookEvent;
  outcome: Named<WebhookOutcome>;
  cause: Named<WebhookFailure> | null;
  httpStatus: number | null;
  attempts: number;
  durationMs: number | null;
}

export interface WebhookDeliveryPage {
  deliveries: readonly WebhookDelivery[];
  nextBefore: number | null;
}

export const WEBHOOK_FACT_KINDS = ["TEXT", "LIST"] as const;
export type WebhookFactKind = (typeof WEBHOOK_FACT_KINDS)[number];

export interface WebhookFact {
  name: string;
  kind: Named<WebhookFactKind>;
}

/** An event a webhook may be sent for, and the facts it carries. */
export interface WebhookEventFacts {
  event: WebhookEvent;
  facts: readonly WebhookFact[];
}

export const WEBHOOK_TEST_OUTCOMES = ["DELIVERED", "FAILED"] as const;
export type WebhookTestOutcome = (typeof WEBHOOK_TEST_OUTCOMES)[number];

export interface WebhookTestResult {
  outcome: Named<WebhookTestOutcome>;
  /** Null for one that was delivered. */
  cause: Named<WebhookFailure> | null;
  httpStatus: number | null;
  durationMs: number;
}

/** The two parts of a webhook that may be a template. */
export const WEBHOOK_TEMPLATE_FIELDS = ["ADDRESS", "BODY"] as const;
export type WebhookTemplateField = (typeof WEBHOOK_TEMPLATE_FIELDS)[number];

export const WEBHOOK_TEMPLATE_PROBLEMS = [
  "TOO_LONG",
  "TOO_MANY_TOKENS",
  "TOO_MANY_FILTERS",
  "UNMATCHED_OPEN",
  "UNMATCHED_CLOSE",
  "EMPTY_NAME",
  "BAD_PADDING",
  "PADDING_TOO_WIDE",
  "UNKNOWN_FILTER",
  "BAD_FILTER_ARGUMENT",
  "FILTER_ARGUMENT_TOO_LARGE",
  "JSON_LIST_NOT_LAST",
  "BAD_GUARD",
  "NESTED_GROUP",
  "GROUP_ALTERNATIVE",
  "UNKNOWN_NAME",
  "PADDING_ON_LIST",
  "LIST_FILTER_ON_TEXT",
  "JSON_LIST_OUTSIDE_JSON",
  "SECRET_UNKNOWN",
  "SECRET_FILTER",
] as const;
export type WebhookTemplateProblemCode =
  (typeof WEBHOOK_TEMPLATE_PROBLEMS)[number];

export interface WebhookTemplateProblem {
  code: Named<WebhookTemplateProblemCode>;
  /** Where in the template, in bytes of its UTF-8; null for the template as a whole. */
  offset: number | null;
  limit: number | null;
  filter: string | null;
  name: string | null;
}

export type WebhookPreview =
  | { text: string; problem: null }
  | { text: null; problem: WebhookTemplateProblem };

export const WEBHOOK_HEADER_PROBLEMS = [
  "EMPTY_NAME",
  "NAME_TOO_LONG",
  "NAME_LINE_BREAK",
  "NAME_NOT_TOKEN",
  "SET_BY_SENDER",
  "VALUE_TOO_LONG",
  "VALUE_LINE_BREAK",
  "VALUE_NOT_VISIBLE_ASCII",
  "DUPLICATE",
  "TOO_MANY",
  "VALUE_MISSING",
  "SECRET_UNKNOWN",
] as const;
export type WebhookHeaderProblemCode = (typeof WEBHOOK_HEADER_PROBLEMS)[number];

export interface WebhookHeaderProblem {
  /** The header's place in the list that was sent. */
  index: number;
  reason: WebhookHeaderProblemCode;
  limit: number | null;
  /** The secret named in the value, for one there is none of. */
  name: string | null;
}

/** The parts of a webhook that may link a secret. */
export const WEBHOOK_SECRET_FIELDS = [
  "ADDRESS",
  "HEADER",
  "BODY",
  "PASSWORD",
  "SIGNING_SECRET",
] as const;
export type WebhookSecretField = (typeof WEBHOOK_SECRET_FIELDS)[number];

/** Why a linked secret keeps a webhook from being saved, as its refusal is coded. */
export const WEBHOOK_SECRET_PROBLEMS = [
  "WEBHOOK_SECRET_UNKNOWN",
  "WEBHOOK_SECRET_UNUSABLE",
] as const;
export type WebhookSecretProblemCode = (typeof WEBHOOK_SECRET_PROBLEMS)[number];

/**
 * A webhook as it is saved. A stored secret left out is kept; null clears it.
 * One linked by its id takes the place of either.
 */
export interface WebhookInput {
  name: string;
  enabled: boolean;
  events: readonly WebhookEvent[];
  method: Named<WebhookMethod>;
  address: string;
  route: WebhookRoute;
  contentType: Named<WebhookContentType>;
  bodyTemplate: string | null;
  /** The whole list; a stored header sent without a value keeps the one it has. */
  headers: readonly { name: string; value?: string }[];
  username: string | null;
  password?: string | null;
  passwordSecretId?: string;
  signingSecret?: string | null;
  signingSecretId?: string;
}

/** An answer, or the refusal, worded by `refusalMessage`. */
export type WebhookResult<T> =
  { ok: true; data: T } | { ok: false; error: FailedRequest };

/** Everything the screens ask the server for. */
export interface WebhookApi {
  webhooks(page: {
    limit: number;
    after: number | null;
  }): Promise<WebhookResult<WebhookPage>>;
  /** Null once the webhook is gone. */
  webhook(id: number): Promise<WebhookResult<WebhookDetail | null>>;
  webhookNames(): Promise<WebhookResult<readonly WebhookName[]>>;
  webhookDeliveries(page: {
    webhookId: number;
    limit: number;
    before: number | null;
  }): Promise<WebhookResult<WebhookDeliveryPage>>;
  webhookEventFacts(): Promise<WebhookResult<readonly WebhookEventFacts[]>>;
  webhookRoutes(): Promise<WebhookResult<readonly WebhookRouteChoice[]>>;
  previewWebhookTemplate(preview: {
    field: WebhookTemplateField;
    template: string;
    contentType: Named<WebhookContentType>;
    /** The events the webhook is for: a fact none of them has is unknown. */
    events: readonly WebhookEvent[];
    /** The event whose sample facts fill the template. */
    sample: WebhookEvent;
  }): Promise<WebhookResult<WebhookPreview>>;
  /** A fresh signing secret, which the server keeps nothing of. */
  newWebhookSecret(): Promise<WebhookResult<string>>;
  addWebhook(input: WebhookInput): Promise<WebhookResult<WebhookRow>>;
  updateWebhook(
    id: number,
    input: WebhookInput,
  ): Promise<WebhookResult<WebhookRow>>;
  setWebhookEnabled(
    id: number,
    enabled: boolean,
  ): Promise<WebhookResult<WebhookRow>>;
  removeWebhook(id: number): Promise<WebhookResult<boolean>>;
  testWebhook(
    id: number,
    event: WebhookEvent,
  ): Promise<WebhookResult<WebhookTestResult>>;
}
