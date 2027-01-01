// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** Everything a form is filled in with: fields, switches, choices and the lists that drop down. */
const HELD =
  "input, textarea, select, [aria-checked], [aria-pressed], [role=slider], [aria-haspopup=listbox], [aria-haspopup=menu]";

/** What every field and choice in `form` holds just now, in the order drawn. */
function held(form: HTMLElement): readonly string[] {
  return Array.from(form.querySelectorAll<HTMLElement>(HELD), (part) => {
    if (part instanceof HTMLInputElement)
      return part.type === "checkbox" || part.type === "radio"
        ? String(part.checked)
        : part.value;
    if (
      part instanceof HTMLTextAreaElement ||
      part instanceof HTMLSelectElement
    )
      return part.value;
    return (
      part.getAttribute("aria-checked") ??
      part.getAttribute("aria-pressed") ??
      part.getAttribute("aria-valuenow") ??
      part.textContent
    );
  });
}

/** What comes just before anything a person can change in a form. */
const BEFORE_AN_EDIT = ["keydown", "beforeinput", "click"] as const;

/**
 * Watches `form` for edits. The first press that could change something finds
 * the form as it was filled in, whatever loaded into it until then; it is
 * edited while it holds anything else, and no longer once it is put back.
 */
export function watchEdits(form: HTMLElement): {
  edited: () => boolean;
  stop: () => void;
} {
  let before: readonly string[] | null = null;
  const note = (event: Event) => {
    if (event instanceof KeyboardEvent && event.key.startsWith("Arrow")) return;
    before ??= held(form);
  };
  for (const kind of BEFORE_AN_EDIT)
    form.addEventListener(kind, note, { capture: true });
  return {
    edited: () => {
      if (before === null) return false;
      const now = held(form);
      return (
        now.length !== before.length ||
        now.some((value, index) => value !== before![index])
      );
    },
    stop: () => {
      for (const kind of BEFORE_AN_EDIT)
        form.removeEventListener(kind, note, { capture: true });
    },
  };
}

/** What becomes of a draft when its panel goes to another query. */
export type DraftFate = "kept" | "saved" | "dropped";
