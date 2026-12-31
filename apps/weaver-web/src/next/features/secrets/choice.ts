// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { SecretRef } from "../../data/secrets.ts";

/** A stored secret in the form: absent keeps it, null clears it, text replaces it. */
export type SecretEdit = string | null | undefined;

/**
 * A password or another secret in a form: typed into it, or linked to a saved
 * secret. Until one is chosen, `edit` is what saving does.
 */
export type SecretChoice =
  | { kind: "typed"; edit: SecretEdit }
  | { kind: "choosing"; edit: null | undefined }
  | { kind: "linked"; id: string };

/**
 * What a field nothing is typed into, or linked in, does when saved: a typed
 * secret is kept, and a link, which the field no longer shows, is removed.
 */
export const untouched = (stored: SecretRef | null) =>
  stored === null ? undefined : null;

/** The field as what is saved fills it. */
export const storedChoice = (stored: SecretRef | null): SecretChoice =>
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

/** Whether there is a secret once the form is saved; `held` is whether it has it now. */
export const choiceHeld = (choice: SecretChoice, held: boolean): boolean =>
  choice.kind === "linked" ||
  typeof choice.edit === "string" ||
  (choice.edit === undefined && held);
