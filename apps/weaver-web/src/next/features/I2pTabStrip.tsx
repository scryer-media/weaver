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
  type I2pLive,
  type I2pLiveChange,
  type I2pTab,
} from "../data/i2p-live-site";
import { testIds } from "../testids";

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
    <div className="flex min-w-0 items-center gap-1 overflow-x-auto [scrollbar-width:none]">
      <div
        role="tablist"
        aria-label={t("next.nav.i2pBrowsing")}
        className="flex items-center gap-1"
      >
        {tabs.map((tab, at) => {
          const { id, site } = tab;
          const on = id === active;
          const title =
            site === null ? t("next.nav.i2pBrowsing") : i2pHostShort(site.host);
          return (
            <div
              key={id}
              role="presentation"
              className={cn(
                "flex h-9 w-[180px] flex-none items-center gap-1 rounded-[6px] border pr-1 wv-touch:h-11",
                on
                  ? "border-wv-line-strong bg-wv-list text-wv-fg"
                  : "border-transparent text-wv-muted hover:text-wv-fg",
              )}
            >
              <button
                type="button"
                role="tab"
                id={i2pTabId(id)}
                aria-selected={on}
                aria-controls={on ? I2P_TAB_PANEL : undefined}
                tabIndex={on ? 0 : -1}
                title={site?.host ?? title}
                data-testid={testIds.tableAction(`i2p-tab-${at}`)}
                className="flex h-full min-w-0 flex-1 cursor-pointer items-center gap-2 pl-2.5 text-left text-[12.5px]"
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
        className="wv-touch:size-11"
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
  const loading = tab.site?.loading === true;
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
