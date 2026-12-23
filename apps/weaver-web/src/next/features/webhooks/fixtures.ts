// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { FailedRequest } from "@/lib/refusal";
import { routeOffered } from "./form.ts";
import {
  WEBHOOK_FAILURES,
  type WebhookApi,
  type WebhookDelivery,
  type WebhookDetail,
  type WebhookEvent,
  type WebhookEventFacts,
  type WebhookFact,
  type WebhookFailure,
  type WebhookHeaderProblemCode,
  type WebhookInput,
  type WebhookOutcome,
  type WebhookResult,
  type WebhookRouteChoice,
  type WebhookRow,
  type WebhookTemplateField,
  type WebhookTemplateProblem,
  type WebhookTemplateProblemCode,
  type WebhookTestResult,
} from "./types.ts";

/**
 * A stand-in for the server's webhooks, held in memory: what the screens are
 * built and tested against until the server serves them. It holds one of
 * everything the server can say, and knows no template syntax: a template is
 * refused when it is one of `TEMPLATE_FAULTS`, and filled by plain replacement.
 */

const text = (name: string): WebhookFact => ({ name, kind: "TEXT" });
const list = (name: string): WebhookFact => ({ name, kind: "LIST" });

/** The events and their facts. A function, so that a build that shows no webhooks drops this file. */
function eventFacts(): readonly WebhookEventFacts[] {
  const common = [text("event"), text("time"), text("instance")];
  const job = [
    ...common,
    text("name"),
    text("category"),
    text("size"),
    list("tags"),
  ];
  return [
    {
      event: "JOB_FINISHED",
      facts: [
        ...job,
        text("status"),
        text("reason"),
        text("duration"),
        text("output_folder"),
        list("problems"),
      ],
    },
    { event: "NZB_ADDED", facts: job },
    { event: "JOB_ADDED", facts: job },
    { event: "NZB_DOWNLOADED", facts: job },
    { event: "NZB_DELETED", facts: job },
    { event: "FILE_DOWNLOADED", facts: [...job, text("file")] },
    { event: "URL_COMPLETED", facts: [...common, text("url")] },
    {
      event: "TORRENT_DOWNLOADED",
      facts: [...job, text("info_hash"), text("ratio")],
    },
  ];
}

const ROUTES: readonly WebhookRouteChoice[] = [
  { kind: "OUTBOUND" },
  { kind: "CROSS_SEED_SEARCH" },
  { kind: "RSS_FEED", feedId: 4, feedName: "Linux images" },
  {
    kind: "RSS_FEED",
    feedId: 7,
    feedName:
      "Weekly builds of every architecture from the community mirror network",
  },
];

/** A template the server refuses for each reason it has, and what it says of it. */
export const TEMPLATE_FAULTS: Record<
  WebhookTemplateProblemCode,
  { template: string; problem: Partial<Omit<WebhookTemplateProblem, "code">> }
> = {
  TOO_LONG: { template: "{name} too long", problem: { limit: 65_536 } },
  TOO_MANY_TOKENS: {
    template: "{name}{name} too many",
    problem: { offset: 6, limit: 512 },
  },
  TOO_MANY_FILTERS: {
    template: "{name|lower|lower|lower|lower|lower|lower|lower|lower|lower}",
    problem: { offset: 0, limit: 8 },
  },
  UNMATCHED_OPEN: { template: "Finished: {name", problem: { offset: 10 } },
  UNMATCHED_CLOSE: { template: "Finished: name}", problem: { offset: 14 } },
  EMPTY_NAME: { template: "Finished: {}", problem: { offset: 10 } },
  BAD_PADDING: { template: "{size:wide}", problem: { offset: 6 } },
  PADDING_TOO_WIDE: {
    template: "{size:900}",
    problem: { offset: 6, limit: 240 },
  },
  UNKNOWN_FILTER: {
    template: "{name|shout}",
    problem: { offset: 6, filter: "shout" },
  },
  BAD_FILTER_ARGUMENT: {
    template: "{name|truncate:few}",
    problem: { offset: 15, filter: "truncate" },
  },
  FILTER_ARGUMENT_TOO_LARGE: {
    template: "{name|truncate:99999}",
    problem: { offset: 15, filter: "truncate", limit: 65_536 },
  },
  JSON_LIST_NOT_LAST: {
    template: "{tags|json_list|limit:3}",
    problem: { offset: 6 },
  },
  BAD_GUARD: { template: "{?:none}", problem: { offset: 1 } },
  NESTED_GROUP: {
    template: "{?name:{?size:{size}}}",
    problem: { offset: 7 },
  },
  GROUP_ALTERNATIVE: {
    template: "{?name:{name}|none}",
    problem: { offset: 13 },
  },
  // Past the accents and the emoji a byte is no longer a character.
  UNKNOWN_NAME: {
    template: '{{"text": "Téléchargé 📦 {nom}"}}',
    problem: { offset: 30, name: "nom" },
  },
  PADDING_ON_LIST: { template: "{tags:3}", problem: { offset: 5 } },
  LIST_FILTER_ON_TEXT: {
    template: "{name|join:-}",
    problem: { offset: 6, filter: "join" },
  },
  JSON_LIST_OUTSIDE_JSON: {
    template: "tags={tags|json_list}",
    problem: { offset: 11 },
  },
};

/** A header the server refuses for each reason it has. */
export const HEADER_FAULTS: Record<
  WebhookHeaderProblemCode,
  { name: string; value: string; limit: number | null }
> = {
  EMPTY_NAME: { name: "", value: "value", limit: null },
  NAME_TOO_LONG: { name: "X-Name-Too-Long", value: "value", limit: 128 },
  NAME_LINE_BREAK: { name: "X-Name\nBreak", value: "value", limit: null },
  NAME_NOT_TOKEN: { name: "X Name", value: "value", limit: null },
  SET_BY_SENDER: { name: "Host", value: "value", limit: null },
  VALUE_TOO_LONG: { name: "X-Value", value: "too long", limit: 8192 },
  VALUE_LINE_BREAK: { name: "X-Value", value: "one\ntwo", limit: null },
  VALUE_NOT_VISIBLE_ASCII: { name: "X-Value", value: "café", limit: null },
  DUPLICATE: { name: "X-Twice", value: "value", limit: null },
  TOO_MANY: { name: "X-Too-Many", value: "value", limit: 32 },
};

const templateProblem = (template: string): WebhookTemplateProblem | null => {
  for (const [code, fault] of Object.entries(TEMPLATE_FAULTS)) {
    if (fault.template !== template) continue;
    return {
      code: code as WebhookTemplateProblemCode,
      offset: null,
      limit: null,
      filter: null,
      name: null,
      ...fault.problem,
    };
  }
  return null;
};

const SAMPLE: Record<string, string> = {
  event: "JOB_FINISHED",
  time: "2026-12-23T09:30:00-07:00",
  instance: "Weaver",
  name: "linux-image-26.04-amd64",
  category: "images",
  size: "5368709120",
  tags: "linux, weekly",
  status: "COMPLETE",
  reason: "",
  duration: "312",
  output_folder: "/downloads/complete/linux-image-26.04-amd64",
  problems: "",
  file: "linux-image-26.04-amd64.iso",
  url: "https://example.org/linux.nzb",
  info_hash: "0123456789abcdef0123456789abcdef01234567",
  ratio: "1.25",
};

/** 23 December 2026, 16:30 UTC. */
const NOW = 1_798_043_400_000;
const MINUTE = 60_000;

/** The outcome each cause goes with; the ones a delivery still waits on are not failures yet. */
const CAUSE_OUTCOME: Partial<Record<WebhookFailure, WebhookOutcome>> = {
  NO_ROUTE: "WAITING_FOR_ROUTE",
  ROUTES_CHANGING: "WAITING_FOR_ROUTE",
  TIMED_OUT: "RETRYING",
  QUEUE_FULL: "DROPPED",
};

/** Newest first: one waiting, each cause there is, then deliveries that arrived, to three pages. */
function deliveries(facts: readonly WebhookEventFacts[]): WebhookDelivery[] {
  const first: Omit<WebhookDelivery, "id" | "at" | "event">[] = [
    {
      outcome: "WAITING",
      cause: null,
      httpStatus: null,
      attempts: 0,
      durationMs: null,
    },
    ...WEBHOOK_FAILURES.map((cause) => ({
      outcome: CAUSE_OUTCOME[cause] ?? ("FAILED" as const),
      cause,
      httpStatus: cause === "HTTP_STATUS" ? 503 : null,
      attempts: cause === "QUEUE_FULL" ? 0 : 5,
      durationMs:
        cause === "QUEUE_FULL" ? null : cause === "TIMED_OUT" ? 30_000 : 84,
    })),
  ];
  const arrived = {
    outcome: "DELIVERED" as const,
    cause: null,
    httpStatus: 204,
    attempts: 1,
    durationMs: 141,
  };
  return Array.from({ length: 60 }, (_, index) => ({
    id: 1000 - index,
    at: NOW - index * 7 * MINUTE,
    event: facts[index % facts.length]!.event,
    ...(first[index] ?? arrived),
  }));
}

/** The stored webhooks: of a secret, only that there is one. */
const storedWebhooks = (
  facts: readonly WebhookEventFacts[],
): WebhookDetail[] => [
  {
    id: 1,
    name: "Chat",
    enabled: true,
    events: ["JOB_FINISHED", "FILE_DOWNLOADED", "TORRENT_DOWNLOADED"],
    method: "POST",
    address: "https://chat.example.org/hooks/9f2c?channel={category}",
    route: { kind: "OUTBOUND" },
    contentType: "JSON",
    bodyTemplate: '{{"text": "{name} ({status})"}}',
    headers: [
      { name: "X-Api-Key", hasValue: true },
      { name: "X-Source", hasValue: true },
    ],
    username: "weaver",
    hasPassword: true,
    hasSigningSecret: true,
  },
  {
    id: 2,
    name: "Library refresh",
    enabled: true,
    events: ["JOB_FINISHED"],
    method: "GET",
    address: "http://library.example.org:8096/refresh",
    route: { kind: "RSS_FEED", feedId: 4 },
    contentType: "JSON",
    bodyTemplate: null,
    headers: [],
    username: null,
    hasPassword: false,
    hasSigningSecret: false,
  },
  {
    // Its feed was removed after it was saved.
    id: 3,
    name: "Monitoring",
    enabled: false,
    events: ["NZB_ADDED", "NZB_DELETED"],
    method: "PUT",
    address: "https://monitoring.example.org/events",
    route: { kind: "RSS_FEED", feedId: 99 },
    contentType: "JSON",
    bodyTemplate: null,
    headers: [],
    username: null,
    hasPassword: false,
    hasSigningSecret: false,
  },
  {
    id: 4,
    name: "Notifications for the whole household about every finished download",
    enabled: true,
    events: facts.map(({ event }) => event),
    method: "POST",
    address:
      "https://notifications.a-rather-long-subdomain.example.org/services/incoming/{event}",
    route: { kind: "CROSS_SEED_SEARCH" },
    contentType: "JSON",
    bodyTemplate: null,
    headers: [],
    username: null,
    hasPassword: false,
    hasSigningSecret: true,
  },
];

/** What a test of each webhook answers; any other arrives. */
const TESTS: Record<number, WebhookTestResult> = {
  2: {
    outcome: "FAILED",
    cause: "HTTP_STATUS",
    httpStatus: 503,
    durationMs: 212,
  },
  3: {
    outcome: "FAILED",
    cause: "NO_ROUTE",
    httpStatus: null,
    durationMs: 3,
  },
};

const ok = <T>(data: T): Promise<WebhookResult<T>> =>
  Promise.resolve({ ok: true, data });

/** Each refusal, in the server's words, which show until this interface has its own for the code. */
const REFUSALS = {
  WEBHOOK_NAME_REQUIRED: "Enter a name.",
  WEBHOOK_NO_EVENTS: "Choose at least one event.",
  WEBHOOK_ADDRESS_INVALID: "Enter a valid HTTP or HTTPS address.",
  WEBHOOK_ROUTE_UNKNOWN: "This route no longer exists.",
  WEBHOOK_TEMPLATE_INVALID: "The template is not valid.",
  WEBHOOK_HEADER_INVALID: "A header is not valid.",
  WEBHOOK_SECRET_LENGTH: "The signing secret needs 16 to 512 bytes.",
  WEBHOOK_NOT_FOUND: "This webhook no longer exists.",
} as const;

const refused = (
  code: keyof typeof REFUSALS,
  params?: Record<string, unknown>,
): { ok: false; error: FailedRequest } => ({
  ok: false,
  error: {
    message: REFUSALS[code],
    graphQLErrors: [{ message: REFUSALS[code], extensions: { code, params } }],
  },
});

const destination = (address: string) => {
  const url = new URL(address);
  return `${url.protocol}//${url.host}`;
};

/** The refusal a save meets, or null. */
function refusal(input: WebhookInput) {
  if (input.name === "") return refused("WEBHOOK_NAME_REQUIRED");
  if (input.events.length === 0) return refused("WEBHOOK_NO_EVENTS");
  if (!routeOffered(input.route, ROUTES))
    return refused("WEBHOOK_ROUTE_UNKNOWN");
  const templates: [WebhookTemplateField, string | null][] = [
    ["ADDRESS", input.address],
    ["BODY", input.bodyTemplate],
  ];
  for (const [field, template] of templates) {
    const problem = template === null ? null : templateProblem(template);
    if (problem !== null)
      return refused("WEBHOOK_TEMPLATE_INVALID", { field, ...problem });
  }
  if (!/^https?:\/\/[^/{]/.test(input.address))
    return refused("WEBHOOK_ADDRESS_INVALID");
  for (const [index, header] of input.headers.entries()) {
    for (const [reason, fault] of Object.entries(HEADER_FAULTS)) {
      if (
        header.value !== undefined &&
        header.name === fault.name &&
        header.value === fault.value
      )
        return refused("WEBHOOK_HEADER_INVALID", {
          index,
          reason,
          limit: fault.limit,
        });
    }
  }
  if (
    typeof input.signingSecret === "string" &&
    (input.signingSecret.length < 16 || input.signingSecret.length > 512)
  )
    return refused("WEBHOOK_SECRET_LENGTH", { minimum: 16, maximum: 512 });
  return null;
}

/** A server of its own, holding the webhooks above and what is then done to them. */
export function fixtureWebhookApi(): WebhookApi {
  const facts = eventFacts();
  let stored = storedWebhooks(facts);
  let nextId = 5;
  const log = deliveries(facts);
  const logOf = (id: number) => (id === 1 ? log : []);

  const rowOf = (webhook: WebhookDetail): WebhookRow => {
    const last = logOf(webhook.id)[0];
    return {
      id: webhook.id,
      name: webhook.name,
      enabled: webhook.enabled,
      destination: destination(webhook.address),
      events: webhook.events,
      lastDelivery:
        webhook.id === 2
          ? { outcome: "FAILED", httpStatus: 503, at: NOW - 40 * MINUTE }
          : webhook.id === 4
            ? { outcome: "DELIVERED", httpStatus: 204, at: NOW - 3 * MINUTE }
            : last === undefined
              ? null
              : {
                  outcome: last.outcome,
                  httpStatus: last.httpStatus,
                  at: last.at,
                },
    };
  };

  const keep = (id: number, input: WebhookInput): WebhookRow => {
    const held = stored.find((webhook) => webhook.id === id);
    const has = (edit: string | null | undefined, before = false) =>
      edit === undefined ? before : edit !== null;
    const webhook: WebhookDetail = {
      id,
      name: input.name,
      enabled: input.enabled,
      events: input.events,
      method: input.method,
      address: input.address,
      route: input.route,
      contentType: input.contentType,
      bodyTemplate: input.bodyTemplate,
      headers: input.headers.map(({ name }) => ({ name, hasValue: true })),
      username: input.username,
      hasPassword: has(input.password, held?.hasPassword),
      hasSigningSecret: has(input.signingSecret, held?.hasSigningSecret),
    };
    stored = held
      ? stored.map((entry) => (entry.id === id ? webhook : entry))
      : [...stored, webhook];
    return rowOf(webhook);
  };

  const missing = (id: number) =>
    stored.some((webhook) => webhook.id === id)
      ? null
      : refused("WEBHOOK_NOT_FOUND");

  return {
    webhooks: ({ limit, after }) => {
      const rest = stored.filter((webhook) => webhook.id > (after ?? 0));
      const page = rest.slice(0, limit);
      return ok({
        webhooks: page.map(rowOf),
        nextAfter: rest.length > limit ? page[page.length - 1]!.id : null,
      });
    },
    webhook: (id) => ok(stored.find((webhook) => webhook.id === id) ?? null),
    webhookNames: () => ok(stored.map(({ id, name }) => ({ id, name }))),
    webhookDeliveries: ({ webhookId, limit, before }) => {
      const rest = logOf(webhookId).filter(
        (delivery) => before === null || delivery.id < before,
      );
      const page = rest.slice(0, limit);
      return ok({
        deliveries: page,
        nextBefore: rest.length > limit ? page[page.length - 1]!.id : null,
      });
    },
    webhookEventFacts: () => ok(facts),
    webhookRoutes: () => ok(ROUTES),
    previewWebhookTemplate: ({ template, sample }) => {
      const problem = templateProblem(template);
      if (problem !== null) return ok({ text: null, problem });
      const has = facts.find(({ event }) => event === sample)?.facts;
      return ok({
        text: template.replace(
          /\{\{|\}\}|\{(\w+)\}/g,
          (found, name: string | undefined) =>
            name === undefined
              ? found.slice(1)
              : name === "event"
                ? sample
                : has?.some((fact) => fact.name === name)
                  ? (SAMPLE[name] ?? "")
                  : "",
        ),
        problem: null,
      });
    },
    addWebhook: async (input) => refusal(input) ?? ok(keep(nextId++, input)),
    updateWebhook: async (id, input) =>
      missing(id) ?? refusal(input) ?? ok(keep(id, input)),
    setWebhookEnabled: async (id, enabled) => {
      const webhook = stored.find((entry) => entry.id === id);
      if (webhook === undefined) return refused("WEBHOOK_NOT_FOUND");
      const changed = { ...webhook, enabled };
      stored = stored.map((entry) => (entry.id === id ? changed : entry));
      return ok(rowOf(changed));
    },
    removeWebhook: async (id) => {
      const gone = missing(id);
      stored = stored.filter((webhook) => webhook.id !== id);
      return gone ?? ok(true);
    },
    testWebhook: async (id, _event: WebhookEvent) =>
      missing(id) ??
      ok(
        TESTS[id] ?? {
          outcome: "DELIVERED",
          cause: null,
          httpStatus: 204,
          durationMs: 141,
        },
      ),
  };
}
