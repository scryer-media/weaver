// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { i2pHostShort } from "@/lib/i2p";
import { LoadingMark } from "@/lib/loading-mark";
import { cn } from "@/lib/utils";
import { Icon } from "../components/icons";
import { RowIconButton } from "../components/rows";
import {
  I2P_TABS_MAX,
  i2pTabIcon,
  i2pTabLoads,
  i2pTabPlace,
  type I2pLive,
  type I2pLiveChange,
  type I2pTab,
} from "../data/i2p-live-site";
import { testIds } from "../testids";

/** How wide a tab is, in pixels, and the least it gives way to. */
const TAB_WIDTH = 220;
const TAB_WIDTH_MIN = 120;

/** Focus is drawn inside a control: the strip scrolls, and would cut it off. */
const FOCUS = "focus-visible:-outline-offset-2";

/** What the browser's tabs show in, one at a time. */
export const I2P_TAB_PANEL = "i2p-tab-panel";

export function i2pTabId(id: number): string {
  return `i2p-tab-${id}`;
}

/** The I2P browser's tabs. */
export function I2pTabStrip({
  live,
  change,
}: {
  live: I2pLive;
  change: (change: I2pLiveChange) => void;
}) {
  const t = useTranslate();
  const { tabs, active } = live;
  // The focus goes with the tab that a key or a close makes active.
  const focus = useRef(false);
  const count = tabs.length;
  useEffect(() => {
    if (active === null) return;
    const tab = document.getElementById(i2pTabId(active));
    tab?.scrollIntoView({ block: "nearest", inline: "nearest" });
    if (focus.current) tab?.focus();
    focus.current = false;
  }, [active, count]);
  const close = (tab: number) => {
    focus.current = true;
    change({ kind: "CLOSE", tab });
  };
  const move = (to: I2pTab | undefined) => {
    if (to === undefined || to.id === active) return;
    focus.current = true;
    change({ kind: "ACTIVATE", tab: to.id });
  };
  return (
    <div className="flex min-w-0 items-end overflow-x-auto [scrollbar-width:none]">
      <div
        role="tablist"
        aria-label={t("next.nav.i2pBrowsing")}
        className="flex items-end"
        style={{ width: count * TAB_WIDTH, minWidth: count * TAB_WIDTH_MIN }}
      >
        {tabs.map((tab, at) => {
          const { id } = tab;
          const host = i2pTabPlace(tab)?.host;
          const on = id === active;
          const title =
            host === undefined ? t("next.nav.i2pBrowsing") : i2pHostShort(host);
          return (
            <div
              key={id}
              role="presentation"
              className={cn(
                "group relative flex h-9 min-w-0 flex-1 items-center gap-1 rounded-t-[8px] border-x border-t-2 pr-1 wv-touch:h-11",
                on
                  ? "border-x-wv-line-strong border-t-wv-accent bg-wv-chrome text-wv-fg"
                  : "border-transparent text-wv-muted hover:bg-wv-nav-hover hover:text-wv-fg",
                // Between two tabs that are not active. The active has edges.
                !on &&
                  at + 1 < count &&
                  tabs[at + 1]?.id !== active &&
                  "after:absolute after:inset-y-2 after:-right-px after:w-px after:bg-wv-line-strong",
              )}
            >
              <button
                type="button"
                role="tab"
                id={i2pTabId(id)}
                aria-selected={on}
                aria-controls={on ? I2P_TAB_PANEL : undefined}
                tabIndex={on ? 0 : -1}
                title={host ?? title}
                data-testid={testIds.tableAction(`i2p-tab-${at}`)}
                className={cn(
                  "flex h-full min-w-0 flex-1 cursor-pointer items-center gap-2 rounded-t-[7px] pl-2.5 text-left text-[12.5px]",
                  FOCUS,
                )}
                onClick={() => change({ kind: "ACTIVATE", tab: id })}
                onKeyDown={(event) => {
                  switch (event.key) {
                    case "ArrowLeft":
                      move(tabs.at(at - 1));
                      break;
                    case "ArrowRight":
                      move(tabs[(at + 1) % tabs.length]);
                      break;
                    case "Home":
                      move(tabs[0]);
                      break;
                    case "End":
                      move(tabs.at(-1));
                      break;
                    case "Delete":
                      close(id);
                      break;
                    default:
                      return;
                  }
                  event.preventDefault();
                }}
              >
                <TabMark tab={tab} change={change} />
                <span className="min-w-0 truncate">{title}</span>
              </button>
              <RowIconButton
                icon="close"
                label={`${t("next.networking.close")}: ${title}`}
                className={cn(
                  "flex-none",
                  FOCUS,
                  !on &&
                    "opacity-0 group-focus-within:opacity-100 group-hover:opacity-100 wv-touch:opacity-100",
                )}
                testId={testIds.tableAction(`i2p-tab-close-${at}`)}
                onClick={() => close(id)}
              />
            </div>
          );
        })}
      </div>
      <RowIconButton
        icon="add"
        label={t("next.i2p.browsing.newTab")}
        disabled={count >= I2P_TABS_MAX}
        className={cn(
          "mb-1 ml-1 flex-none wv-touch:mb-0 wv-touch:size-11",
          FOCUS,
        )}
        testId={testIds.tableAction("i2p-tab-new")}
        onClick={() => change({ kind: "OPEN" })}
      />
    </div>
  );
}

/** The mark of a tab that loads, else its icon. Its room is the same for all. */
function TabMark({
  tab,
  change,
}: {
  tab: I2pTab;
  change: (change: I2pLiveChange) => void;
}) {
  const t = useTranslate();
  const loading = i2pTabLoads(tab);
  const icon = i2pTabIcon(tab, document.baseURI);
  return (
    <span className="flex size-4 flex-none items-center justify-center">
      {loading ? (
        <span
          role="status"
          aria-label={t("next.common.loading")}
          data-testid={testIds.sectionNote("i2p-site-loading")}
        >
          <LoadingMark className="h-[13px]" />
        </span>
      ) : null}
      {icon !== null ? (
        // It stays while the tab loads, so that it is not asked for again.
        <img
          key={icon}
          src={icon}
          alt=""
          width={16}
          height={16}
          referrerPolicy="no-referrer"
          className={cn("size-4 object-contain", loading && "hidden")}
          onError={() =>
            change({ kind: "ICON_FAILED", tab: tab.id, address: icon })
          }
        />
      ) : loading ? null : (
        <Icon name="egress" size={15} />
      )}
    </span>
  );
}
