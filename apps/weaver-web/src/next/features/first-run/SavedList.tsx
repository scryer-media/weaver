// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { cn } from "@/lib/utils";
import { Square } from "../../components/chrome";
import { WV } from "../../data/palette";

/** What a step has saved so far, one row each. */
export function SavedList({ children }: { children: ReactNode }) {
  return (
    <ul className="flex flex-col self-stretch border border-wv-hairline wv-touch:rounded-wv-control">
      {children}
    </ul>
  );
}

export function SavedRow({
  name,
  detail,
  onOpen,
  testId,
}: {
  name: string;
  detail: string;
  /** Opens its editor. Without one the row is only shown. */
  onOpen?: () => void;
  testId: string;
}) {
  const row = "flex w-full items-center gap-3 px-3 py-2.5";
  const cells = (
    <>
      <Square color={WV.green} />
      <span className="min-w-0 flex-1 truncate font-wv-mono text-[12px] text-wv-fg">
        {name}
      </span>
      <span className="min-w-0 truncate font-wv-mono text-[11px] text-wv-muted">
        {detail}
      </span>
    </>
  );
  return (
    <li
      data-testid={testId}
      className="border-b border-wv-hairline last:border-b-0"
    >
      {onOpen ? (
        <button
          type="button"
          onClick={onOpen}
          className={cn(
            row,
            "cursor-pointer text-left hover:bg-wv-button-hover wv-touch:min-h-11",
          )}
        >
          {cells}
        </button>
      ) : (
        <div className={row}>{cells}</div>
      )}
    </li>
  );
}
