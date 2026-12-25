// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { Square } from "../../components/chrome";
import { WV } from "../../data/palette";

/** What a step has saved so far, one row each. */
export function SavedList({ children }: { children: ReactNode }) {
  return (
    <ul className="flex flex-col border border-wv-hairline wv-touch:rounded-wv-control">
      {children}
    </ul>
  );
}

export function SavedRow({
  name,
  detail,
  testId,
}: {
  name: string;
  detail: string;
  testId: string;
}) {
  return (
    <li
      data-testid={testId}
      className="flex items-center gap-3 border-b border-wv-hairline px-3 py-2.5 last:border-b-0"
    >
      <Square color={WV.green} />
      <span className="min-w-0 flex-1 truncate font-wv-mono text-[12px] text-wv-fg">
        {name}
      </span>
      <span className="min-w-0 truncate font-wv-mono text-[11px] text-wv-muted">
        {detail}
      </span>
    </li>
  );
}
