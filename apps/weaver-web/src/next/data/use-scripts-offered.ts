// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useNextDataSelector } from "./next-data";

/**
 * Whether script things show. The one way any screen asks: it reads what the
 * shell read at start, so a caller adds no request of its own.
 */
export function useScriptsOffered(): boolean {
  return useNextDataSelector((data) => data.scriptsOffered);
}
