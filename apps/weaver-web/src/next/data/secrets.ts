// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import type { UnknownName } from "../features/rules/builder-model";
import { unknownLabel } from "../i18n/labels.ts";
import { isOneOf } from "./named.ts";

/**
 * Named secrets: a value kept encrypted under a name, for script jobs,
 * webhooks, search sources, RSS feeds, DNS server lists and the IP filter to
 * link. The daemon never sends a value back, so nothing here holds one beyond
 * what is being typed.
 */

/** A secret as whatever links it shows it. */
export interface SecretRef {
  id: string;
  name: string;
}

export const SECRET_USE_KINDS = [
  "SCRIPT_JOB",
  "WEBHOOK",
  "SEARCH_SOURCE",
  "RSS_FEED",
  "DNS_SERVER_LIST",
  "IP_FILTER",
] as const;
export type SecretUseKind = (typeof SECRET_USE_KINDS)[number];

/** Something that links a secret. Its id is its own among its kind alone. */
export interface SecretUse {
  /** One this page does not know is kept as the daemon named it. */
  kind: SecretUseKind | UnknownName;
  id: string;
  name: string;
}

export interface Secret {
  id: string;
  name: string;
  createdAt: string;
  updatedAt: string;
  /** All that links it, by kind and then by name. */
  uses: readonly SecretUse[];
}

/** What the secret editor holds. The value is write-only: it starts blank. */
export interface SecretForm {
  name: string;
  value: string;
}

export const NEW_SECRET: SecretForm = { name: "", value: "" };

/** The longest name the daemon accepts, in bytes. */
const MAX_NAME_BYTES = 128;

export type SecretChange =
  | { ok: true; name: string | null; value: string | null }
  | { ok: false; problem: string };

/**
 * What to send for the form, or why it cannot be sent, as a translation key.
 *
 * A new secret needs a name and a value. A saved one sends only what changed:
 * its name when it was renamed, and a value only when one was typed, since a
 * blank value field keeps the saved one.
 */
export function secretChange(
  form: SecretForm,
  editing: Secret | null,
): SecretChange {
  const name = form.name.trim();
  if (name === "" || new TextEncoder().encode(name).length > MAX_NAME_BYTES) {
    return { ok: false, problem: "next.secrets.nameInvalid" };
  }
  if (editing === null) {
    return form.value === ""
      ? { ok: false, problem: "next.secrets.valueRequired" }
      : { ok: true, name, value: form.value };
  }
  return {
    ok: true,
    name: name === editing.name ? null : name,
    value: form.value === "" ? null : form.value,
  };
}

const SECRET_USE_KIND_LABELS: Record<SecretUseKind, string> = {
  SCRIPT_JOB: "next.scriptRuns.instance",
  WEBHOOK: "next.webhooks.webhook",
  SEARCH_SOURCE: "next.crossSeed.searchSource",
  RSS_FEED: "next.networking.routes.rssFeed",
  DNS_SERVER_LIST: "next.secrets.dnsServerList",
  IP_FILTER: "next.torrents.blocklistEnabled",
};

/** All that links a secret, each kind ahead of its names, for a table cell. */
export function secretUsesText(t: Translate, secret: Secret): string {
  const byKind = new Map<SecretUse["kind"], string[]>();
  for (const { kind, name } of secret.uses) {
    const names = byKind.get(kind);
    if (names === undefined) byKind.set(kind, [name]);
    else names.push(name);
  }
  return [...byKind]
    .map(([kind, names]) => {
      const label = isOneOf(SECRET_USE_KINDS, kind)
        ? t(SECRET_USE_KIND_LABELS[kind])
        : unknownLabel(t, kind);
      // There is one IP filter, and its kind is all it is called.
      if (kind === "IP_FILTER") return label;
      return `${label}: ${names.join(", ")}`;
    })
    .join(" · ");
}

/** What a text names a secret with; the daemon puts the value in its place. */
export const secretPlaceholder = (name: string): string => `{secret:${name}}`;

/** The secrets a placeholder can name: a brace in a name would end it early. */
export const placeableSecrets = <T extends SecretRef>(
  secrets: readonly T[],
): T[] => secrets.filter(({ name }) => !/[{}]/.test(name));

/** Secrets in the order every list and picker draws them: by name, ignoring case. */
export function sortedSecrets<T extends SecretRef>(secrets: readonly T[]): T[] {
  return [...secrets].sort(
    (left, right) =>
      left.name.localeCompare(right.name, undefined, { sensitivity: "base" }) ||
      left.id.localeCompare(right.id),
  );
}
