// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { readFileSync } from "node:fs";
import {
  buildSchema,
  graphql,
  GraphQLError,
  type GraphQLScalarType,
} from "graphql";
import {
  WEBHOOK_FAILURES,
  type WebhookDelivery,
  type WebhookDetail,
  type WebhookEvent,
  type WebhookEventFacts,
  type WebhookFact,
  type WebhookFailure,
  type WebhookHeaderProblemCode,
  type WebhookInput,
  type WebhookOutcome,
  type WebhookRouteChoice,
  type WebhookRow,
  type WebhookSecretField,
  type WebhookTemplateField,
  type WebhookTemplateProblem,
  type WebhookTemplateProblemCode,
  type WebhookTestResult,
} from "../src/next/features/webhooks/types.ts";
import type { SecretRef } from "../src/next/data/secrets.ts";

/**
 * A server of webhooks for the tests: it answers the screens' own requests
 * against the served schema, so a field or a value the schema does not have
 * fails here. It holds one of everything the server can say, and knows no
 * template syntax: a template is refused when it is one of `TEMPLATE_FAULTS`,
 * and filled by plain replacement.
 */

export const servedSchema = buildSchema(
  readFileSync(
    new URL("../../../api/graphql/schema.graphql", import.meta.url),
    "utf8",
  ),
);

// The daemon's Int answers with 64 bits: a time in milliseconds is one.
(servedSchema.getType("Int") as GraphQLScalarType).coerceOutputValue = (
  value,
) => {
  if (!Number.isSafeInteger(value))
    throw new GraphQLError(`${String(value)} is no integer`);
  return value;
};

const texts = (...names: string[]): WebhookFact[] =>
  names.map((name) => ({ name, kind: "TEXT" }));
const list = (name: string): WebhookFact => ({ name, kind: "LIST" });

const COMMON = texts("event", "time", "delivery_id");
const JOB = [
  ...COMMON,
  ...texts("job_id", "name", "category", "protocol", "size", "downloaded"),
  list("tags"),
];
const TORRENT = texts("info_hash", "tracker", "ratio");
const QUOTA = [...COMMON, ...texts("egress_id", "direction", "state")];
const ROUTE = [...COMMON, ...texts("egress_id", "route_kind", "route_name")];

const CROSS_SEED = texts("source_job_id", "source_kind", "origin", "outcome");

/** The events and their facts, in the server's order. */
const EVENT_FACTS: readonly WebhookEventFacts[] = [
  { event: "FILE_DOWNLOADED", facts: [...JOB, ...TORRENT] },
  {
    event: "URL_COMPLETED",
    facts: [...COMMON, ...texts("url", "status", "category")],
  },
  { event: "NZB_MARKED", facts: [...JOB, ...texts("mark")] },
  { event: "NZB_ADDED", facts: JOB },
  { event: "NZB_DOWNLOADED", facts: JOB },
  { event: "NZB_DELETED", facts: [...JOB, ...texts("reason")] },
  {
    event: "SEEDING_FINISHED",
    facts: [...JOB, ...TORRENT, ...texts("action")],
  },
  { event: "SEEDING_STOPPED", facts: [...JOB, ...TORRENT, ...texts("reason")] },
  { event: "QUOTA_NORMAL", facts: QUOTA },
  { event: "QUOTA_TRICKLE", facts: QUOTA },
  { event: "QUOTA_STOPPED", facts: QUOTA },
  { event: "ROUTE_DOWN", facts: [...ROUTE, ...texts("reason")] },
  { event: "TORRENT_MARKED", facts: [...JOB, ...texts("mark")] },
  { event: "TORRENT_ADDED", facts: [...JOB, ...TORRENT] },
  { event: "TORRENT_DOWNLOADED", facts: [...JOB, ...TORRENT] },
  { event: "TORRENT_DELETED", facts: [...JOB, ...TORRENT, ...texts("reason")] },
  { event: "JOB_ADDED", facts: [...JOB, ...TORRENT] },
  { event: "JOB_DOWNLOADED", facts: [...JOB, ...TORRENT] },
  { event: "JOB_DELETED", facts: [...JOB, ...TORRENT, ...texts("reason")] },
  { event: "ROUTE_UP", facts: ROUTE },
  {
    event: "JOB_FINISHED",
    facts: [
      ...JOB,
      ...TORRENT,
      ...texts("status", "stage", "message", "duration", "output_folder"),
      ...texts("file_count"),
      list("files"),
    ],
  },
  {
    event: "CROSS_SEED_ADDED",
    facts: [...JOB, ...TORRENT, ...CROSS_SEED],
  },
  {
    event: "CROSS_SEED_FAILED",
    facts: [...COMMON, ...texts("info_hash"), ...CROSS_SEED],
  },
];

const ROUTES: readonly WebhookRouteChoice[] = [
  { kind: "OUTBOUND", feedId: null, feedName: null },
  { kind: "CROSS_SEED_SEARCH", feedId: null, feedName: null },
  { kind: "RSS_FEED", feedId: 4, feedName: "Linux images" },
  {
    kind: "RSS_FEED",
    feedId: 7,
    feedName:
      "Weekly builds of every architecture from the community mirror network",
  },
];

/** The saved secrets; the last does not open, and the one before it is no placeholder's. */
export const SECRETS: readonly SecretRef[] = [
  { id: "secret-chat", name: "Chat token" },
  { id: "secret-signing", name: "Signing key" },
  { id: "secret-brace", name: "Odd {name}" },
  { id: "secret-sealed", name: "Sealed" },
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
    template: `{tags${"|limit:1".repeat(9)}}`,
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
    problem: { offset: 6, filter: "truncate" },
  },
  FILTER_ARGUMENT_TOO_LARGE: {
    template: "{name|truncate:99999}",
    problem: { offset: 6, filter: "truncate", limit: 65_536 },
  },
  JSON_LIST_NOT_LAST: {
    template: "{tags|json_list|limit:3}",
    problem: { offset: 6 },
  },
  BAD_GUARD: { template: "{?:none}", problem: { offset: 0 } },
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
  PADDING_ON_LIST: { template: "{tags:3}", problem: { offset: 6 } },
  LIST_FILTER_ON_TEXT: {
    template: "{name|join:-}",
    problem: { offset: 6, filter: "join" },
  },
  JSON_LIST_OUTSIDE_JSON: {
    template: "tags={tags|json_list}",
    problem: { offset: 11 },
  },
  SECRET_UNKNOWN: {
    template: "Key {secret:Gone}",
    problem: { offset: 4, name: "Gone" },
  },
  SECRET_FILTER: {
    template: "{secret:Chat token|limit:1}",
    problem: { offset: 18 },
  },
};

/** A header the server refuses for each reason it has; one without a value has none stored. */
export const HEADER_FAULTS: Record<
  WebhookHeaderProblemCode,
  { name: string; value?: string; limit: number | null; secret?: string }
> = {
  EMPTY_NAME: { name: "", value: "value", limit: null },
  NAME_TOO_LONG: { name: "X-Name-Too-Long", value: "value", limit: 128 },
  NAME_LINE_BREAK: { name: "X-Name\nBreak", value: "value", limit: null },
  NAME_NOT_TOKEN: { name: "X Name", value: "value", limit: null },
  SET_BY_SENDER: { name: "webhook-id", value: "value", limit: null },
  VALUE_TOO_LONG: { name: "X-Value", value: "too long", limit: 8192 },
  VALUE_LINE_BREAK: { name: "X-Value", value: "one\ntwo", limit: null },
  VALUE_NOT_VISIBLE_ASCII: { name: "X-Value", value: "café", limit: null },
  DUPLICATE: { name: "X-Twice", value: "value", limit: null },
  TOO_MANY: { name: "X-Too-Many", value: "value", limit: 32 },
  VALUE_MISSING: { name: "X-Not-Stored", limit: null },
  SECRET_UNKNOWN: {
    name: "X-Secret",
    value: "{secret:Gone}",
    limit: null,
    secret: "Gone",
  },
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
  time: "2026-12-23T09:30:00-07:00",
  delivery_id: "msg_0123456789abcdef0123456789abcdef",
  job_id: "1",
  name: "linux-image-26.04-amd64",
  category: "images",
  protocol: "nzb",
  size: "5368709120",
  downloaded: "5368709120",
  tags: "linux, weekly",
  info_hash: "0123456789abcdef0123456789abcdef01234567",
  tracker: "https://tracker.example.org:443",
  ratio: "1.25",
  status: "complete",
  duration: "312",
  output_folder: "/downloads/complete/linux-image-26.04-amd64",
  file_count: "2",
  files: "linux-image-26.04-amd64.iso, linux-image-26.04-amd64.iso.sha256",
  url: "https://example.org:443",
};

/** 23 December 2026, 9:30 AM in Denver. */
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
function deliveries(): WebhookDelivery[] {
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
    event: EVENT_FACTS[index % EVENT_FACTS.length]!.event,
    ...(first[index] ?? arrived),
  }));
}

interface Stored extends WebhookDetail {
  destination: string;
}

/** The stored webhooks: of a typed secret, only that there is one. */
const storedWebhooks = (): Stored[] => [
  {
    id: 1,
    name: "Chat",
    enabled: true,
    events: ["FILE_DOWNLOADED", "TORRENT_DOWNLOADED", "JOB_FINISHED"],
    method: "POST",
    address: "https://chat.example.org/hooks/9f2c?channel={category}",
    destination: "https://chat.example.org:443",
    route: { kind: "OUTBOUND", feedId: null },
    contentType: "JSON",
    bodyTemplate: '{{"text": "{name} ({status})"}}',
    headers: [
      { name: "X-Api-Key", hasValue: true },
      { name: "X-Source", hasValue: true },
    ],
    username: "weaver",
    hasPassword: true,
    passwordSecret: null,
    hasSigningSecret: true,
    signingSecret: null,
  },
  {
    id: 2,
    name: "Library refresh",
    enabled: true,
    events: ["JOB_FINISHED"],
    method: "GET",
    address: "http://library.example.org:8096/refresh",
    destination: "http://library.example.org:8096",
    route: { kind: "RSS_FEED", feedId: 4 },
    contentType: "JSON",
    bodyTemplate: null,
    headers: [],
    username: null,
    hasPassword: false,
    passwordSecret: null,
    hasSigningSecret: false,
    signingSecret: null,
  },
  {
    // Stored under another key: its address no longer opens.
    id: 3,
    name: "Monitoring",
    enabled: false,
    events: ["NZB_ADDED", "NZB_DELETED"],
    method: "PUT",
    address: null,
    destination: "https://monitoring.example.org:443",
    route: { kind: "CROSS_SEED_SEARCH", feedId: null },
    contentType: "JSON",
    bodyTemplate: null,
    headers: [],
    username: null,
    hasPassword: false,
    passwordSecret: null,
    hasSigningSecret: false,
    signingSecret: null,
  },
  {
    id: 4,
    name: "Notifications for the whole household about every finished download",
    enabled: true,
    events: EVENT_FACTS.map(({ event }) => event),
    method: "POST",
    address:
      "https://notifications.a-rather-long-subdomain.example.org/services/incoming/{event}",
    destination:
      "https://notifications.a-rather-long-subdomain.example.org:443",
    route: { kind: "CROSS_SEED_SEARCH", feedId: null },
    contentType: "JSON",
    bodyTemplate: null,
    headers: [],
    username: null,
    hasPassword: false,
    passwordSecret: null,
    hasSigningSecret: true,
    signingSecret: { id: "secret-signing", name: "Signing key" },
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
    cause: "SECRET_SEALED",
    httpStatus: null,
    durationMs: 0,
  },
};

const refused = (code: string, params: Record<string, unknown> = {}) =>
  new GraphQLError("refused in the server's own words", {
    extensions: { code, params },
  });

/** An address's scheme, host and port, the port always there; null for one that has none of a web address's. */
function destinationOf(address: string): string | null {
  // No template before the path: a brace there is no part of a host.
  const [, scheme, host, port] =
    /^(https?):\/\/([^\s/{}:?#]+)(?::(\d+))?(?:[/?#]|$)/.exec(address) ?? [];
  if (scheme === undefined || host === undefined) return null;
  return `${scheme}://${host}:${port ?? (scheme === "https" ? 443 : 80)}`;
}

/** The bytes of the key a signing secret stands for: base64, padded or not, with or without `whsec_`. */
function signingKey(secret: string): Buffer {
  const encoded = secret.replace(/^whsec_/, "");
  const key = Buffer.from(encoded, "base64");
  // Node reads past what is not base64; the server refuses it.
  const padded = key.toString("base64");
  if (encoded !== padded && encoded !== padded.replace(/=+$/, ""))
    throw refused("WEBHOOK_SECRET_NOT_BASE64");
  return key;
}

/** The saved secret `id` links, or null where none is named; throws where it cannot be linked. */
function secretLinked(
  field: WebhookSecretField,
  id: string | null | undefined,
): SecretRef | null {
  if (id === null || id === undefined) return null;
  const secret = SECRETS.find((entry) => entry.id === id);
  if (secret === undefined) throw refused("WEBHOOK_SECRET_UNKNOWN", { field });
  if (secret.id === "secret-sealed")
    throw refused("WEBHOOK_SECRET_UNUSABLE", { field });
  return secret;
}

/** Throws the refusal a save meets, if any. */
function check(input: WebhookInput, held: Stored | undefined) {
  if (input.name === "") throw refused("WEBHOOK_NAME_REQUIRED");
  if (input.events.length === 0) throw refused("WEBHOOK_NO_EVENTS");
  if (input.events.includes("NZB_NAMED"))
    throw refused("WEBHOOK_EVENT_NOT_OFFERED", { event: "NZB_NAMED" });
  const { kind, feedId = null } = input.route;
  if (!ROUTES.some((route) => route.kind === kind && route.feedId === feedId))
    throw refused("WEBHOOK_ROUTE_UNKNOWN");
  const templates: [WebhookTemplateField, string | null][] = [
    ["ADDRESS", input.address],
    ["BODY", input.bodyTemplate],
  ];
  for (const [field, template] of templates) {
    const problem = template === null ? null : templateProblem(template);
    if (problem !== null)
      throw refused("WEBHOOK_TEMPLATE_INVALID", { field, ...problem });
  }
  if (destinationOf(input.address) === null)
    throw refused("WEBHOOK_ADDRESS_INVALID");
  for (const [index, header] of input.headers.entries()) {
    for (const [reason, fault] of Object.entries(HEADER_FAULTS)) {
      if (header.name !== fault.name || header.value !== fault.value) continue;
      throw refused("WEBHOOK_HEADER_INVALID", {
        index,
        reason,
        limit: fault.limit,
        name: fault.secret ?? null,
      });
    }
    const stored = held?.headers.some(
      ({ name }) => name.toLowerCase() === header.name.toLowerCase(),
    );
    const given =
      header.value === undefined ? stored : header.value.trim() !== "";
    if (!given)
      throw refused("WEBHOOK_HEADER_INVALID", {
        index,
        reason: "VALUE_MISSING",
        limit: null,
        name: null,
      });
  }
  if (typeof input.signingSecret === "string") {
    const { length } = signingKey(input.signingSecret);
    if (length < 16 || length > 512)
      throw refused("WEBHOOK_SECRET_LENGTH", { minimum: 16, maximum: 512 });
  }
}

export interface WebhookRequest {
  query: string;
  operationName: string;
  variables: Record<string, unknown>;
}

/** A server of its own, holding the webhooks above and what is then done to them. */
export function webhookServer() {
  let stored = storedWebhooks();
  let nextId = 5;
  let secretsMade = 0;
  const log = deliveries();
  const logOf = (id: number) => (id === 1 ? log : []);
  const requests: WebhookRequest[] = [];

  const rowOf = ({
    id,
    name,
    enabled,
    destination,
    events,
  }: Stored): WebhookRow => {
    const last =
      id === 2
        ? { outcome: "FAILED", httpStatus: 503, at: NOW - 40 * MINUTE }
        : id === 4
          ? { outcome: "DELIVERED", httpStatus: 204, at: NOW - 3 * MINUTE }
          : (logOf(id)[0] ?? null);
    return {
      id,
      name,
      enabled,
      destination,
      events,
      lastDelivery: last as WebhookRow["lastDelivery"],
    };
  };
  const find = (id: number): Stored => {
    const webhook = stored.find((entry) => entry.id === id);
    if (webhook === undefined) throw refused("WEBHOOK_NOT_FOUND");
    return webhook;
  };
  const keep = (id: number, input: WebhookInput, held?: Stored): WebhookRow => {
    check(input, held);
    const has = (edit: string | null | undefined, before = false) =>
      edit === undefined ? before : edit !== null && edit !== "";
    // A link wins over what is typed, and stays while neither is given.
    const passwordSecret =
      secretLinked("PASSWORD", input.passwordSecretId) ??
      (input.password === undefined ? (held?.passwordSecret ?? null) : null);
    const signingSecret =
      secretLinked("SIGNING_SECRET", input.signingSecretId) ??
      (input.signingSecret === undefined
        ? (held?.signingSecret ?? null)
        : null);
    const webhook: Stored = {
      id,
      name: input.name,
      enabled: input.enabled,
      events: input.events,
      method: input.method,
      address: input.address,
      destination: destinationOf(input.address)!,
      route: input.route,
      contentType: input.contentType,
      bodyTemplate: input.bodyTemplate,
      headers: input.headers.map(({ name }) => ({ name, hasValue: true })),
      username: input.username,
      hasPassword:
        passwordSecret !== null || has(input.password, held?.hasPassword),
      passwordSecret,
      hasSigningSecret:
        signingSecret !== null ||
        has(input.signingSecret, held?.hasSigningSecret),
      signingSecret,
    };
    stored = held
      ? stored.map((entry) => (entry.id === id ? webhook : entry))
      : [...stored, webhook];
    return rowOf(webhook);
  };

  const rootValue = {
    webhooks: ({ limit, after }: { limit: number; after?: number }) => {
      const rest = stored.filter((webhook) => webhook.id > (after ?? 0));
      const page = rest.slice(0, limit);
      return {
        webhooks: page.map(rowOf),
        nextAfter: rest.length > limit ? page[page.length - 1]!.id : null,
      };
    },
    webhook: ({ id }: { id: number }) =>
      stored.find((webhook) => webhook.id === id) ?? null,
    webhookNames: () => stored,
    webhookDeliveries: ({
      webhookId,
      limit,
      before = null,
    }: {
      webhookId: number;
      limit: number;
      before?: number | null;
    }) => {
      const rest = logOf(webhookId).filter(
        (delivery) => before === null || delivery.id < before,
      );
      const page = rest.slice(0, limit);
      return {
        deliveries: page,
        nextBefore: rest.length > limit ? page[page.length - 1]!.id : null,
      };
    },
    webhookEventFacts: () => EVENT_FACTS,
    webhookRoutes: () => ROUTES,
    secrets: () => SECRETS,
    previewWebhookTemplate: ({
      template,
      sample,
    }: {
      template: string;
      sample: WebhookEvent;
    }) => {
      const problem = templateProblem(template);
      if (problem !== null) return { text: null, problem };
      const has = EVENT_FACTS.find(({ event }) => event === sample)?.facts;
      return {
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
      };
    },
    newWebhookSecret: () =>
      `whsec_${Buffer.alloc(32, ++secretsMade).toString("base64")}`,
    addWebhook: ({ input }: { input: WebhookInput }) => keep(nextId++, input),
    updateWebhook: ({ id, input }: { id: number; input: WebhookInput }) =>
      keep(id, input, find(id)),
    setWebhookEnabled: ({ id, enabled }: { id: number; enabled: boolean }) => {
      const changed = { ...find(id), enabled };
      stored = stored.map((entry) => (entry.id === id ? changed : entry));
      return rowOf(changed);
    },
    removeWebhook: ({ id }: { id: number }) => {
      find(id);
      stored = stored.filter((webhook) => webhook.id !== id);
      return true;
    },
    testWebhook: ({ id }: { id: number }): WebhookTestResult => {
      find(id);
      return (
        TESTS[id] ?? {
          outcome: "DELIVERED",
          cause: null,
          httpStatus: 204,
          durationMs: 141,
        }
      );
    },
  };

  return {
    /** Every request answered so far, in order. */
    requests,
    async answer(request: WebhookRequest) {
      requests.push(request);
      const result = await graphql({
        schema: servedSchema,
        rootValue,
        source: request.query,
        operationName: request.operationName,
        variableValues: request.variables,
      });
      return JSON.parse(JSON.stringify(result)) as Record<string, unknown>;
    },
  };
}
