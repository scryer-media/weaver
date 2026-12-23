// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { isTorrentQueueEvent } from "../../data/script-instances.ts";
import { withoutTorrentOnly } from "../../data/torrents-shown.ts";
import type {
  WebhookContentType,
  WebhookDetail,
  WebhookEvent,
  WebhookEventFacts,
  WebhookFact,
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

export interface WebhookForm {
  name: string;
  enabled: boolean;
  events: readonly WebhookEvent[];
  method: WebhookMethod;
  address: string;
  route: WebhookRoute;
  body: "DEFAULT" | "TEMPLATE";
  contentType: WebhookContentType;
  template: string;
  headers: readonly HeaderRow[];
  username: string;
  password: SecretEdit;
  signingSecret: SecretEdit;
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
  password: undefined,
  signingSecret: undefined,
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
    password: undefined,
    signingSecret: undefined,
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

/** The header rows there is something in: these are sent, in this order. */
export const filledHeaders = (rows: readonly HeaderRow[]) =>
  rows.filter(
    (row) =>
      row.name.trim() !== "" || row.value !== "" || row.storedAs !== null,
  );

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
    ...(form.password === undefined ? {} : { password: form.password }),
    ...(form.signingSecret === undefined
      ? {}
      : { signingSecret: form.signingSecret }),
  };
}

/** A route's own key among the choices. */
export function routeKey(route: WebhookRoute): string {
  switch (route.kind) {
    case "OUTBOUND":
    case "CROSS_SEED_SEARCH":
      return route.kind;
    case "RSS_FEED":
      return `${route.kind}:${route.feedId}`;
  }
}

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
