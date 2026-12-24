// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";

/**
 * Helpers for the phrases a plain key lookup cannot build.
 *
 * Counted phrases take two keys, `<key>.one` and `<key>.other`; languages that
 * do not inflect for number carry the same text in both.
 */

export function countLabel(
  t: Translate,
  key: string,
  count: number,
  values?: Record<string, string | number | boolean | null | undefined>,
): string {
  return t(`${key}.${count === 1 ? "one" : "other"}`, { count, ...values });
}

/**
 * A phrase with one element set inside it, such as a link: the text either side
 * of its `{{slot}}` placeholder, so each language places the element itself.
 */
export function aroundSlot(
  t: Translate,
  key: string,
  slot: string,
  values?: Record<string, string | number | boolean | null | undefined>,
): [string, string] {
  const text = t(key, values);
  const marker = `{{${slot}}}`;
  const at = text.indexOf(marker);
  return at < 0
    ? [text, ""]
    : [text.slice(0, at), text.slice(at + marker.length)];
}

/** How a value of the server's that this page has no label for is told, whatever it is. */
export function unknownLabel(t: Translate, name: string): string {
  return `${t("next.networking.state.unknown")}: ${name}`;
}

/** A value of the server's by its label; one this page has none for is told as unknown. */
export function knownLabel(
  t: Translate,
  labels: Readonly<Record<string, string>>,
  value: string,
): string {
  return Object.hasOwn(labels, value)
    ? t(labels[value]!)
    : unknownLabel(t, value);
}

/** How the pool holds a news server. */
export type ProviderState =
  "healthy" | "degraded" | "cooling_down" | "disabled";

const PROVIDER_STATE_LABELS: Record<ProviderState, string> = {
  healthy: "next.provider.state.healthy",
  degraded: "next.provider.state.degraded",
  cooling_down: "next.provider.state.cooling_down",
  disabled: "next.provider.state.disabled",
};

export function providerStateLabel(t: Translate, state: ProviderState): string {
  return knownLabel(t, PROVIDER_STATE_LABELS, state);
}
