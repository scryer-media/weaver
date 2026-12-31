// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useRef, useSyncExternalStore } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { LoadingMark } from "@/lib/loading-mark";
import { settingsIds, testIds } from "@/next/testids";
import { useSettledFlag } from "../../components/chrome";
import { OptionField, type FieldOption } from "../../components/Combobox";
import { useTouchLayout } from "../../components/use-touch-layout";
import {
  foundItems,
  labelRuns,
  type PanelItem,
  type SearchRegistry,
} from "./search";

/** How many settings the list under the search box names. */
const SHOWN = 10;

/** Room for every one of them and the last row, where the window has it. */
const TALLEST = 600;

function ItemOption({
  item,
  query,
  page,
}: {
  item: PanelItem;
  query: string;
  page: string;
}) {
  return (
    <span className="flex min-w-0 flex-1 flex-col gap-[2px]">
      <span className="truncate text-wv-fg">
        {labelRuns(item.label, query).map((run, index) =>
          run.matched ? (
            <mark
              key={index}
              className="bg-transparent font-semibold text-wv-accent"
            >
              {run.text}
            </mark>
          ) : (
            run.text
          ),
        )}
      </span>
      <span className="truncate text-[11.5px] text-wv-muted wv-touch:text-[12.5px]">
        {`${page} › ${item.blockTitle}`}
      </span>
    </span>
  );
}

/**
 * The settings' search box: the settings that match what is typed are listed
 * under it, best first, each with the page and section it is on, and the last
 * row shows them all in place of the page.
 */
export function SettingsSearch({
  query,
  onQuery,
  titles,
  registry,
  onPick,
  onShowAll,
  className,
}: {
  query: string;
  onQuery: (next: string) => void;
  /** Each panel's title by its slug, in rail order. */
  titles: ReadonlyMap<string, string>;
  registry: SearchRegistry;
  onPick: (item: PanelItem) => void;
  onShowAll: () => void;
  className: string;
}) {
  const t = useTranslate();
  const touch = useTouchLayout();
  const field = useRef<HTMLInputElement>(null);
  const answers = useSyncExternalStore(registry.subscribe, registry.answers);
  const asked = query.trim();
  const { items, loading } = foundItems([...titles.keys()], answers, query);
  const none = asked !== "" && items.length === 0;
  const waiting = useSettledFlag(none && loading);

  // The keyboard of a touch screen would cover the page that was opened.
  const leave = () => {
    if (touch) field.current?.blur();
  };

  const seen = new Map<string, number>();
  const options = items.slice(0, SHOWN).map((item): FieldOption => {
    // Records of one table may share a name.
    const name = JSON.stringify([
      item.panel,
      item.block,
      item.field,
      item.label,
    ]);
    const nth = seen.get(name) ?? 0;
    seen.set(name, nth + 1);
    return {
      key: `${name}${nth}`,
      onPick: () => {
        onPick(item);
        leave();
      },
      content: (
        <ItemOption
          item={item}
          query={query}
          page={titles.get(item.panel) ?? item.panel}
        />
      ),
    };
  });
  if (options.length > 0) {
    options.push({
      key: "all",
      onPick: () => {
        onShowAll();
        leave();
      },
      testId: testIds.option(settingsIds.search, "all"),
      content: t("next.settings.searchShowAll", { count: items.length }),
    });
  }

  let status;
  if (waiting) {
    status = (
      <div role="status" className="px-3 py-3">
        <LoadingMark className="h-8" />
        <span className="sr-only">{t("next.common.loading")}</span>
      </div>
    );
  } else if (none && !loading) {
    status = (
      <div className="px-3 py-3 text-[12.5px] text-wv-muted wv-touch:px-4 wv-touch:text-[14px]">
        {t("next.settings.noMatch", { search: asked })}
      </div>
    );
  }

  return (
    <OptionField
      ref={field}
      testId={settingsIds.search}
      label={t("next.settings.search")}
      placeholder={t("next.settings.search")}
      mono={false}
      value={query}
      options={options}
      status={status}
      onChange={onQuery}
      onEnter={() => {
        if (asked !== "") {
          onShowAll();
          leave();
        }
      }}
      onEscape={() => onQuery("")}
      tallest={TALLEST}
      detached
      className={className}
      // As wide as the field where that is the page's width, and wider than
      // one in a bar.
      menuClassName="w-[420px] wv-touch:w-0"
    />
  );
}
