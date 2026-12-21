// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { memo } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { testIds } from "@/next/testids";
import { useNextData } from "../data/next-data";
import { WV } from "../data/palette";
import { countLabel } from "../i18n/labels";
import { downloadHoldText } from "../shell/rail-blocks";
import { Square } from "./chrome";
import { useTablet } from "./use-panes";

/**
 * On a tablet, at the head of a list: what holds every download back, and
 * how many downloads wait on it. Nothing while the downloads run.
 */
export const HoldStrip = memo(function HoldStrip() {
  const t = useTranslate();
  const tablet = useTablet();
  const { downloadBlock, isPaused, queue } = useNextData(
    "downloadBlock",
    "isPaused",
    "queue",
  );
  const hold = downloadHoldText(t, downloadBlock, isPaused);
  if (!tablet || hold === null) return null;
  return (
    <div
      role="status"
      data-testid={testIds.holdStrip}
      className="flex min-h-11 flex-none items-center gap-[10px] rounded-wv-card bg-wv-card px-4 py-[10px] font-wv-mono text-[13px] leading-[18px]"
    >
      <Square color={WV.warn} />
      <span className="min-w-0 flex-1 truncate font-medium text-wv-warn">
        {hold}
      </span>
      <span className="flex-none text-wv-muted">
        {countLabel(t, "next.downloads.left", queue.summary.totalItems)}
      </span>
    </div>
  );
});
