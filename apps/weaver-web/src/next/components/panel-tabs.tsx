// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { Tabs, type TabDefinition } from "./Tabs";
import { onTv, TV_SCALE } from "./tv-frame";
import { TvTabs } from "./tv-page";

/** The tabs inside a settings panel: the TV app's own there, the filter bar's elsewhere. */
export function PanelTabs<T extends string>({
  tabs,
  active,
  onSelect,
  right,
  testId,
}: {
  tabs: readonly TabDefinition<T>[];
  active: T;
  onSelect: (id: T) => void;
  right?: ReactNode;
  testId: string;
}) {
  if (!onTv()) {
    return (
      <Tabs
        tabs={tabs}
        active={active}
        onSelect={onSelect}
        right={right}
        testId={testId}
      />
    );
  }
  return (
    <div className="flex flex-none items-center border-b border-wv-hairline">
      <div style={TV_SCALE}>
        <TvTabs
          tabs={tabs}
          active={active}
          onSelect={onSelect}
          testId={testId}
        />
      </div>
      {right === undefined ? null : (
        <div className="ml-auto pr-[var(--wv-safe-x)]">{right}</div>
      )}
    </div>
  );
}
