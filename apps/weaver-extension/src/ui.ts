// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { api } from "./api.ts";
import { icon, toIconName } from "./icons.ts";
import { toTextKey } from "./text-keys.ts";
import { text } from "./texts.ts";

/** What the three pages share. */

/** The element of this page with `id`, which its HTML holds. */
export function byId<T extends HTMLElement>(id: string, type: new () => T): T {
  const element = document.getElementById(id);
  if (!(element instanceof type)) throw new Error(`no element ${id}`);
  return element;
}

/**
 * Fill in the page: `data-text` names its words, `data-label` those of a
 * control that shows none, and `data-icon` its icons.
 */
export function fill(): void {
  document.documentElement.lang = api.i18n.getUILanguage();
  const elements = document.querySelectorAll<HTMLElement>(
    "[data-text], [data-label], [data-icon]",
  );
  for (const element of elements) {
    const { dataset } = element;
    const words = toTextKey(dataset.text);
    if (words !== null) element.textContent = text(words);
    const label = toTextKey(dataset.label);
    if (label !== null) name(element, text(label));
    const drawn = toIconName(dataset.icon);
    if (drawn !== null) element.prepend(icon(drawn));
  }
}

/** Name a control that shows no words. */
export function name(element: HTMLElement, words: string): void {
  element.title = words;
  element.setAttribute("aria-label", words);
}

/** Words cut short when they do not fit, and whole when pointed at. */
export function show(element: HTMLElement, words: string): void {
  element.textContent = words;
  element.title = words;
}

/** Run `work` with `button` off until it is done. */
export async function busy(
  button: HTMLButtonElement,
  work: () => Promise<void>,
): Promise<void> {
  const focused = document.activeElement === button;
  button.disabled = true;
  try {
    await work();
  } finally {
    button.disabled = false;
    if (focused) button.focus();
  }
}
