// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import english from "../_locales/en/messages.json" with { type: "json" };

export type TextKey = keyof typeof english;

function isTextKey(name: string): name is TextKey {
  return Object.hasOwn(english, name);
}

/** The one reading of a string's name as a page writes it. */
export function toTextKey(name: string | undefined): TextKey | null {
  return name !== undefined && isTextKey(name) ? name : null;
}
