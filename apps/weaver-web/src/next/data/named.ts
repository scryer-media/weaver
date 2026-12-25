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
 * Reads one of an enum's values the server named. A newer server can name one
 * this page does not know: that is kept as it came, to be told as unknown.
 */
export function readNamed<T extends string>(
  known: readonly T[],
  value: string,
): T | UnknownName {
  return isOneOf(known, value) ? value : (value as UnknownName);
}
