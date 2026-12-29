// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { api } from "./api.ts";
import { text, type TextKey } from "./texts.ts";

/** What the three pages share. */

/** The element of this page with `id`, which its HTML holds. */
export function byId<T extends HTMLElement>(id: string, type: new () => T): T {
  const element = document.getElementById(id);
  if (!(element instanceof type)) throw new Error(`no element ${id}`);
  return element;
}

/** Fill in the words of the page: `data-text` names each. */
export function translate(): void {
  document.documentElement.lang = api.i18n.getUILanguage();
  for (const element of document.querySelectorAll<HTMLElement>("[data-text]")) {
    // The locale test holds every name the pages use.
    element.textContent = text(element.dataset.text as TextKey);
  }
}

/** Run `work` with `button` off until it is done. */
export async function busy(
  button: HTMLButtonElement,
  work: () => Promise<void>,
): Promise<void> {
  button.disabled = true;
  try {
    await work();
  } finally {
    button.disabled = false;
  }
}
