// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { lazy, Suspense } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import type { RegoEditorProps } from "./RegoEditor";

const RegoEditor = lazy(() => import("./RegoEditor"));

/** The code editor, fetched when a page first shows it. */
export function LazyRegoEditor(props: RegoEditorProps) {
  const t = useTranslate();
  return (
    <Suspense
      fallback={
        <div
          role="status"
          className="flex min-h-[240px] items-center justify-center border border-wv-control bg-wv-input text-[13px] text-wv-muted"
        >
          {t("next.common.loading")}
        </div>
      }
    >
      <RegoEditor {...props} />
    </Suspense>
  );
}
