// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { SecondaryButton } from "@/next/components/controls";
import { testIds } from "@/next/testids";

/** What stands in for a list without rows: that it is being read, or `empty`. */
export function ListPlaceholder({
  id,
  empty,
  loading,
}: {
  id: string;
  empty: string;
  loading: boolean;
}) {
  const t = useTranslate();
  return (
    <div
      role={loading ? "status" : undefined}
      data-testid={loading ? undefined : testIds.tableEmpty(id)}
      className="px-4 py-5 text-[13px] text-wv-muted sm:px-6"
    >
      {loading ? t("next.common.loading") : empty}
    </div>
  );
}

/** The control under a list that loads its next page. */
export function MoreButton({
  id,
  loading,
  onMore,
}: {
  id: string;
  loading: boolean;
  onMore: () => void;
}) {
  const t = useTranslate();
  return (
    <div className="flex justify-center px-4 py-4">
      <SecondaryButton
        disabled={loading}
        onClick={onMore}
        testId={testIds.field(`${id}-more`)}
      >
        {t("next.job.showMore")}
      </SecondaryButton>
    </div>
  );
}

/** Why something could not be read or done, in place. */
export function FailureLine({ text }: { text: string }) {
  return (
    <div
      role="alert"
      className="px-4 py-[13px] text-[13px] text-wv-error-text sm:px-6"
    >
      {text}
    </div>
  );
}
