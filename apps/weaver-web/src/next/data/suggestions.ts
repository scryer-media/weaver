// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** What a text field can be filled with, beside anything typed. */
export interface Suggestion {
  value: string;
  /** Said beside it, such as whose address it is; what is typed may match it too. */
  note?: string;
}

/**
 * The suggestions that hold what is typed, in any case. One that is already
 * typed out in full and has no company is none.
 */
export function matchingSuggestions(
  suggestions: readonly Suggestion[],
  typed: string,
): Suggestion[] {
  const text = typed.trim().toLowerCase();
  const matches = suggestions.filter(({ value, note }) =>
    [value, note ?? ""].some((said) => said.toLowerCase().includes(text)),
  );
  return matches.length === 1 && matches[0]!.value === typed ? [] : matches;
}

/** What a key does in a field with `count` suggestions, `active` of them marked. */
export type SuggestionStep =
  { kind: "mark"; index: number } | { kind: "pick"; index: number };

/**
 * The step a key takes, or null for a key left to the field: Enter with none
 * marked, and Tab, which leaves with what is typed. Escape is the menu's own.
 */
export function suggestionStep(
  key: string,
  open: boolean,
  active: number | null,
  count: number,
): SuggestionStep | null {
  if (count === 0) return null;
  const at = open ? active : null;
  switch (key) {
    case "ArrowDown":
      return { kind: "mark", index: at === null ? 0 : (at + 1) % count };
    case "ArrowUp":
      return {
        kind: "mark",
        index: at === null ? count - 1 : (at + count - 1) % count,
      };
    case "Enter":
      return at === null ? null : { kind: "pick", index: at };
    default:
      return null;
  }
}
