// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  isQueueEvent,
  isTorrentQueueEvent,
  type QueueEvent,
} from "../../data/script-instances.ts";
import type { SecretRef } from "../../data/secrets.ts";
import { withoutTorrentOnly } from "../../data/torrents-shown.ts";
import type {
  Named,
  WebhookContentType,
  WebhookDetail,
  WebhookEvent,
  WebhookEventFacts,
  WebhookFact,
  WebhookHeaderProblem,
  WebhookInput,
  WebhookMethod,
  WebhookRoute,
} from "./types.ts";

export interface HeaderRow {
  /** The row's own, for as long as the editor is open. */
  key: number;
  name: string;
  value: string;
  /** The name a value is stored under; null for a header not saved yet. */
  storedAs: string | null;
}

/** A stored secret in the form: absent keeps it, null clears it, text replaces it. */
export type SecretEdit = string | null | undefined;

/**
 * The password or the signing secret in the form: typed into it, or linked to
 * a saved secret. Until one is chosen, `edit` is what saving does.
 */
export type SecretChoice =
  | { kind: "typed"; edit: SecretEdit }
  | { kind: "choosing"; edit: null | undefined }
  | { kind: "linked"; id: string };

/**
 * What a field nothing is typed into, or linked in, does when saved: a typed
 * secret is kept, and a link, which the field no longer shows, is removed.
 */
const untouched = (stored: SecretRef | null) =>
  stored === null ? undefined : null;

/** The field as a saved webhook fills it. */
const storedChoice = (stored: SecretRef | null): SecretChoice =>
  stored === null
    ? { kind: "typed", edit: undefined }
    : { kind: "linked", id: stored.id };

/** The field switched between a typed secret and a saved one; `stored` is the one it is linked to as saved. */
export const switchedChoice = (
  linked: boolean,
  stored: SecretRef | null,
): SecretChoice => {
  if (!linked) return { kind: "typed", edit: untouched(stored) };
  return stored === null
    ? { kind: "choosing", edit: undefined }
    : { kind: "linked", id: stored.id };
};

/** The field with the saved secret `id` chosen, or none. */
export const linkedChoice = (
  id: string | null,
  stored: SecretRef | null,
): SecretChoice =>
  id === null
    ? { kind: "choosing", edit: untouched(stored) }
    : { kind: "linked", id };

/** The field with `edit` typed into it. */
export const typedChoice = (
  edit: SecretEdit,
  stored: SecretRef | null,
): SecretChoice => ({
  kind: "typed",
  edit: edit === undefined ? untouched(stored) : edit,
});

/** Whether the webhook has the secret once it is saved; `held` is whether it has it now. */
export const choiceHeld = (choice: SecretChoice, held: boolean): boolean =>
  choice.kind === "linked" ||
  typeof choice.edit === "string" ||
  (choice.edit === undefined && held);

export interface WebhookForm {
  name: string;
  enabled: boolean;
  events: readonly WebhookEvent[];
  method: Named<WebhookMethod>;
  address: string;
  route: WebhookRoute;
  body: "DEFAULT" | "TEMPLATE";
  contentType: Named<WebhookContentType>;
  template: string;
  headers: readonly HeaderRow[];
  username: string;
  password: SecretChoice;
  signingSecret: SecretChoice;
}

export const NEW_WEBHOOK: WebhookForm = {
  name: "",
  enabled: true,
  events: [],
  method: "POST",
  address: "",
  route: { kind: "OUTBOUND", feedId: null },
  body: "DEFAULT",
  contentType: "JSON",
  template: "",
  headers: [],
  username: "",
  password: { kind: "typed", edit: undefined },
  signingSecret: { kind: "typed", edit: undefined },
};

export function webhookForm(webhook: WebhookDetail): WebhookForm {
  return {
    name: webhook.name,
    enabled: webhook.enabled,
    events: webhook.events,
    method: webhook.method,
    address: webhook.address ?? "",
    route: webhook.route,
    body: webhook.bodyTemplate === null ? "DEFAULT" : "TEMPLATE",
    contentType: webhook.contentType,
    template: webhook.bodyTemplate ?? "",
    headers: webhook.headers.map(({ name, hasValue }, key) => ({
      key,
      name,
      value: "",
      storedAs: hasValue ? name : null,
    })),
    username: webhook.username ?? "",
    password: storedChoice(webhook.passwordSecret),
    signingSecret: storedChoice(webhook.signingSecret),
  };
}

/** Whether the row's stored value is the one it still stands for: HTTP reads a name without its case. */
export const keepsStoredValue = (row: HeaderRow) =>
  row.storedAs !== null &&
  row.value === "" &&
  row.name.trim().toLowerCase() === row.storedAs.toLowerCase();

/** A stored header given another name, whose value the server cannot carry over to it. */
export const lostStoredValue = (row: HeaderRow) =>
  row.storedAs !== null && row.value === "" && !keepsStoredValue(row);

/**
 * The request header names a row can pick from. Any other can be typed. Not
 * here: the ones the server refuses because it sets them itself (Host,
 * Connection, Upgrade, Transfer-Encoding, Content-Length, Content-Type,
 * webhook-id, webhook-timestamp and webhook-signature), and those that name one
 * request, such as Idempotency-Key, since a webhook sends the same value every
 * time.
 */
export const HEADER_NAMES = [
  "Accept",
  "Accept-Language",
  "Authorization",
  "Cache-Control",
  "Cookie",
  "Origin",
  "Prefer",
  "Referer",
  "User-Agent",
  "X-Access-Token",
  "X-API-Key",
  "X-Auth-Token",
  "X-Requested-With",
] as const;

/**
 * The names `row` can pick: without those of the other
 * rows, and without Authorization where a username or password sets it.
 */
export function offeredHeaderNames(
  row: HeaderRow,
  rows: readonly HeaderRow[],
  basicLogin: boolean,
): string[] {
  const read = (name: string) => name.trim().toLowerCase();
  const taken = new Set(
    rows.filter(({ key }) => key !== row.key).map(({ name }) => read(name)),
  );
  if (basicLogin) taken.add("authorization");
  return HEADER_NAMES.filter((name) => !taken.has(read(name)));
}

/**
 * The first header named without a value, in the words the server refuses one
 * in; null when there is none. A stored value left alone is a value.
 */
export function headerWithoutValue(
  rows: readonly HeaderRow[],
): { key: number; problem: WebhookHeaderProblem } | null {
  const index = filledHeaders(rows).findIndex(
    (row) =>
      row.name.trim() !== "" &&
      row.value.trim() === "" &&
      !keepsStoredValue(row),
  );
  if (index === -1) return null;
  return {
    key: filledHeaders(rows)[index]!.key,
    problem: { index, reason: "VALUE_MISSING", limit: null, name: null },
  };
}

/** The header rows there is something in: these are sent, in this order. */
export const filledHeaders = (rows: readonly HeaderRow[]) =>
  rows.filter(
    (row) =>
      row.name.trim() !== "" || row.value !== "" || row.storedAs !== null,
  );

const passwordInput = (
  choice: SecretChoice,
): Pick<WebhookInput, "password" | "passwordSecretId"> => {
  if (choice.kind === "linked") return { passwordSecretId: choice.id };
  return choice.edit === undefined ? {} : { password: choice.edit };
};

const signingSecretInput = (
  choice: SecretChoice,
): Pick<WebhookInput, "signingSecret" | "signingSecretId"> => {
  if (choice.kind === "linked") return { signingSecretId: choice.id };
  return choice.edit === undefined ? {} : { signingSecret: choice.edit };
};

export function webhookInput(form: WebhookForm): WebhookInput {
  const templated = form.body === "TEMPLATE" && form.method !== "GET";
  return {
    name: form.name.trim(),
    enabled: form.enabled,
    events: form.events,
    method: form.method,
    address: form.address.trim(),
    route: form.route,
    // The default body is JSON whatever the choice was, and a GET has none.
    contentType: templated ? form.contentType : "JSON",
    bodyTemplate: templated ? form.template : null,
    headers: filledHeaders(form.headers).map((row) =>
      keepsStoredValue(row)
        ? { name: row.name.trim() }
        : { name: row.name.trim(), value: row.value },
    ),
    username: form.username === "" ? null : form.username,
    ...passwordInput(form.password),
    ...signingSecretInput(form.signingSecret),
  };
}

/** A route's own key among the choices. */
export const routeKey = ({ kind, feedId }: WebhookRoute): string =>
  feedId === null ? kind : `${kind}:${feedId}`;

/**
 * The events a screen lists: without the torrents' own on a server that has
 * no torrents. One in `kept`, which a webhook is already sent for, stays
 * listed either way.
 */
export function listedEvents(
  offered: readonly WebhookEventFacts[],
  torrentsAvailable: boolean,
  kept: readonly WebhookEvent[],
): WebhookEventFacts[] {
  return withoutTorrentOnly(
    offered,
    torrentsAvailable,
    ({ event }) => isTorrentQueueEvent(event) && !kept.includes(event),
  );
}

/** `event` added to those chosen, or taken out, in the order the server lists them. */
export function toggledEvents(
  chosen: readonly WebhookEvent[],
  event: WebhookEvent,
  on: boolean,
  offered: readonly WebhookEventFacts[],
): WebhookEvent[] {
  return offered
    .map((entry) => entry.event)
    .filter((entry) => (entry === event ? on : chosen.includes(entry)));
}

/** A fact a template may name; one only some of the chosen events have is empty for the others. */
export interface OfferedFact extends WebhookFact {
  everyEvent: boolean;
}

/** The facts any of the chosen events carries, each once, in the order the server lists them. */
export function offeredFacts(
  chosen: readonly WebhookEvent[],
  offered: readonly WebhookEventFacts[],
): OfferedFact[] {
  const facts = new Map<string, { fact: WebhookFact; events: number }>();
  let events = 0;
  for (const entry of offered) {
    if (!chosen.includes(entry.event)) continue;
    events += 1;
    for (const fact of entry.facts) {
      const held = facts.get(fact.name);
      if (held === undefined) facts.set(fact.name, { fact, events: 1 });
      else held.events += 1;
    }
  }
  return [...facts.values()].map((held) => ({
    ...held.fact,
    everyEvent: held.events === events,
  }));
}

/** The headings the events are listed under, in the order shown. */
export const EVENT_GROUPS = [
  "jobs",
  "usenet",
  "torrents",
  "quota",
  "routes",
] as const;
export type EventGroup = (typeof EVENT_GROUPS)[number];

// Each event's heading and its place under it: the order a download goes
// through them. "jobs" holds what a download of either kind raises. A new event
// does not compile until it is given both.
const EVENT_PLACE: Record<QueueEvent, readonly [EventGroup, number]> = {
  JOB_ADDED: ["jobs", 0],
  // Said once what the address held was accepted or refused.
  URL_COMPLETED: ["jobs", 1],
  FILE_DOWNLOADED: ["jobs", 2],
  JOB_DOWNLOADED: ["jobs", 3],
  JOB_FINISHED: ["jobs", 4],
  JOB_DELETED: ["jobs", 5],
  NZB_ADDED: ["usenet", 0],
  NZB_NAMED: ["usenet", 1],
  NZB_DOWNLOADED: ["usenet", 2],
  NZB_MARKED: ["usenet", 3],
  NZB_DELETED: ["usenet", 4],
  TORRENT_ADDED: ["torrents", 0],
  TORRENT_DOWNLOADED: ["torrents", 1],
  TORRENT_MARKED: ["torrents", 2],
  SEEDING_FINISHED: ["torrents", 3],
  SEEDING_STOPPED: ["torrents", 4],
  TORRENT_DELETED: ["torrents", 5],
  CROSS_SEED_ADDED: ["torrents", 6],
  CROSS_SEED_FAILED: ["torrents", 7],
  QUOTA_NORMAL: ["quota", 0],
  QUOTA_TRICKLE: ["quota", 1],
  QUOTA_STOPPED: ["quota", 2],
  ROUTE_UP: ["routes", 0],
  ROUTE_DOWN: ["routes", 1],
};

/**
 * The events offered, in order under their headings; a heading with none is
 * left out. Those this page does not know come last, as the server lists them.
 */
export function groupedEvents(
  offered: readonly WebhookEventFacts[],
): { group: EventGroup | "unknown"; events: WebhookEventFacts[] }[] {
  const placed = offered.flatMap((entry) =>
    isQueueEvent(entry.event)
      ? [{ entry, place: EVENT_PLACE[entry.event] }]
      : [],
  );
  return [
    ...EVENT_GROUPS.map((group) => ({
      group,
      events: placed
        .filter(({ place }) => place[0] === group)
        .sort((a, b) => a.place[1] - b.place[1])
        .map(({ entry }) => entry),
    })),
    {
      group: "unknown" as const,
      events: offered.filter(({ event }) => !isQueueEvent(event)),
    },
  ].filter(({ events }) => events.length > 0);
}
