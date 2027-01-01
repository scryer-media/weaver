// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { routeInput, type NetworkRoute } from "../../../lib/networking.ts";
import { blockedRouting } from "../../../lib/proxies.ts";
import type { SecretRef } from "../../data/secrets.ts";
import {
  storedChoice,
  untouched,
  type SecretChoice,
} from "../secrets/choice.ts";

export interface MetadataEntry {
  key: string;
  value: string;
}

export const NO_CATEGORY = "";

/** As much of a saved feed as its editor is filled from. */
export interface EditedFeed {
  scriptInstanceIds?: string[];
  name: string;
  url: string;
  enabled: boolean;
  pollIntervalSecs: number;
  username: string | null;
  /** The secret that is the password; null for a typed one, and for none. */
  passwordSecret: SecretRef | null;
  defaultCategory: string | null;
  defaultMetadata: readonly MetadataEntry[];
}

export interface FeedForm {
  scriptInstanceIds: string[];
  name: string;
  url: string;
  enabled: boolean;
  pollIntervalSecs: number;
  username: string;
  password: SecretChoice;
  /** The secret the password is linked to as saved. */
  savedSecret: SecretRef | null;
  defaultCategory: string;
  metadata: string;
  /**
   * A new feed only: save it switched off behind a route nothing can take, so
   * it cannot poll before its route is set under Networking.
   */
  killSwitch: boolean;
  /** A new feed only: the route chosen for it; null leaves it on the default one. */
  route: NetworkRoute | null;
}

export const NEW_FEED: FeedForm = {
  scriptInstanceIds: [],
  name: "",
  url: "",
  enabled: true,
  pollIntervalSecs: 900,
  username: "",
  password: storedChoice(null),
  savedSecret: null,
  defaultCategory: NO_CATEGORY,
  metadata: "",
  killSwitch: false,
  route: null,
};

/** `key = value` per line — the same shape a feed's own metadata is written in. */
export function metadataText(entries: readonly MetadataEntry[]): string {
  return entries.map((entry) => `${entry.key} = ${entry.value}`).join("\n");
}

export function parseMetadata(text: string): MetadataEntry[] {
  return text
    .split(/\r?\n/)
    .map((line) => {
      const separator = line.indexOf("=");
      return separator === -1
        ? { key: line.trim(), value: "" }
        : {
            key: line.slice(0, separator).trim(),
            value: line.slice(separator + 1).trim(),
          };
    })
    .filter((entry) => entry.key !== "");
}

export const feedForm = (feed: EditedFeed): FeedForm => ({
  scriptInstanceIds: feed.scriptInstanceIds ?? [],
  name: feed.name,
  url: feed.url,
  enabled: feed.enabled,
  pollIntervalSecs: feed.pollIntervalSecs,
  username: feed.username ?? "",
  password: storedChoice(feed.passwordSecret),
  savedSecret: feed.passwordSecret,
  defaultCategory: feed.defaultCategory ?? NO_CATEGORY,
  metadata: metadataText(feed.defaultMetadata),
  killSwitch: false,
  route: null,
});

/**
 * What saving does to the password. Neither field keeps what is there, typed
 * or linked, and an empty password removes either.
 */
function passwordInput({
  password: choice,
  savedSecret,
}: FeedForm): { password?: string } | { passwordSecretId?: string } {
  if (choice.kind === "linked")
    return choice.id === savedSecret?.id ? {} : { passwordSecretId: choice.id };
  const typed = choice.edit?.trim();
  if (typed) return { password: typed };
  // Spaces alone are as good as nothing typed.
  const edit = typed === "" ? untouched(savedSecret) : choice.edit;
  return edit === undefined ? {} : { password: "" };
}

/**
 * What the form saves of a feed. The route is left out: a saved feed's is set
 * under Networking, and saving the feed keeps the one it has.
 */
export const feedInput = (form: FeedForm) => ({
  name: form.name.trim(),
  url: form.url.trim(),
  enabled: form.enabled,
  pollIntervalSecs: Math.max(30, Math.round(form.pollIntervalSecs || 900)),
  scriptInstanceIds: form.scriptInstanceIds,
  username: form.username.trim(),
  ...passwordInput(form),
  defaultCategory: form.defaultCategory,
  defaultMetadata: parseMetadata(form.metadata),
});

/** What the form adds: a feed with the route chosen for it, or behind the kill switch. */
export const newFeedInput = (form: FeedForm) =>
  form.killSwitch
    ? { ...feedInput(form), enabled: false, routing: blockedRouting }
    : {
        ...feedInput(form),
        ...(form.route === null ? {} : { route: routeInput(form.route) }),
      };
