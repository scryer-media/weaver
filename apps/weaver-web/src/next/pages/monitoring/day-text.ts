// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { onTv } from "../../components/tv-frame";
import { dayStart } from "../../data/dashboards";
import { formatDayLabel } from "../../data/format";

/** A day of the ledger as it is read: the TV app names it as its other lists do. */
export function dayText(t: Translate, day: string): string {
  const start = onTv() ? dayStart(day) : null;
  return start === null ? day : formatDayLabel(t, start);
}
