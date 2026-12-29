// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { SecondaryButton } from "./controls";

/** Previous and Next under a list whose pages are known only by where the next one starts. */
export function CursorPager({
  range,
  onPrevious,
  onNext,
  testIds,
}: {
  /** What the page shows of the whole, where that is known. */
  range?: ReactNode;
  /** Null when there is no page that way, or one is being read. */
  onPrevious: (() => void) | null;
  onNext: (() => void) | null;
  testIds?: { previous: string; next: string };
}) {
  const t = useTranslate();
  return (
    <>
      {range === undefined ? null : (
        <span className="font-wv-mono text-[11.5px] whitespace-nowrap text-wv-muted">
          {range}
        </span>
      )}
      <SecondaryButton
        size="compact"
        testId={testIds?.previous}
        disabled={onPrevious === null}
        onClick={() => onPrevious?.()}
      >
        {t("action.previous")}
      </SecondaryButton>
      <SecondaryButton
        size="compact"
        testId={testIds?.next}
        disabled={onNext === null}
        onClick={() => onNext?.()}
      >
        {t("action.next")}
      </SecondaryButton>
    </>
  );
}
