// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { UnknownName } from "../features/rules/builder-model";

/** Whether `value` is one of `known`. */
export function isOneOf<T extends string>(
  known: readonly T[],
  value: unknown,
): value is T {
  return known.some((entry) => entry === value);
}

/**
 * What a menu or a control does with the option picked: it names one by its
 * text, and `act` is given that option's own value.
 */
export function picked<T extends string>(
  options: readonly { value: T }[],
  act: (value: T) => void,
): (value: string) => void {
  return (value) => {
    const option = options.find((entry) => entry.value === value);
    if (option !== undefined) act(option.value);
  };
}

/**
 * Reads one of an enum's values the server named. A newer server can name one
 * this page does not know: that is kept as it came, to be told as unknown.
 */
export function readNamed<T extends string>(
  known: readonly T[],
  value: string,
): T | UnknownName {
  return isOneOf(known, value) ? value : (value as UnknownName);
}
