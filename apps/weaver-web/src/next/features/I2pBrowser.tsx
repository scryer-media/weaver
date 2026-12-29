// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { Fragment, useEffect, useState, type ReactNode } from "react";
import {
  useLocation,
  useNavigate,
  useParams,
  useSearchParams,
} from "react-router";
import { useMutation } from "urql";
import { I2P_SITE_SCRIPTS_MUTATION } from "@/graphql/i2p";
import { useTranslate } from "@/lib/context/translate-context";
import {
  i2pChangeFailure,
  i2pHostShort,
  i2pSiteFailureKey,
  i2pSiteName,
} from "@/lib/i2p";
import { LoadingMark } from "@/lib/loading-mark";
import type { FailedRequest } from "@/lib/refusal";
import { cn } from "@/lib/utils";
import { SecondaryButton } from "../components/controls";
import { Icon } from "../components/icons";
import { onTv, STRIP } from "../components/tv-frame";
import {
  i2pActiveTab,
  i2pBrowsingRoute,
  i2pBrowsingTo,
  i2pTabColors,
  i2pTabLoads,
  i2pTabPlace,
  i2pTabStarts,
  type I2pLiveSite,
} from "../data/i2p-live-site";
import { useI2pLive } from "../data/use-i2p-live-site";
import { NextShell } from "../shell/NextShell";
import { AttentionBlock, UptimeBlock } from "../shell/rail-blocks";
import { testIds } from "../testids";
import { I2pHeldDialog, useI2pSiteHeld } from "./I2pSiteHeld";
import { I2pSiteBar } from "./I2pSiteBar";
import { I2pSiteScriptsDialog } from "./I2pSiteScripts";
import { I2P_TAB_PANEL, i2pTabId, I2pTabStrip } from "./I2pTabStrip";

/** Marks an address of Weaver's own that was set after the active tab. */
const FOLLOWS = { i2pTab: true } as const;

function isFollowing(state: unknown): boolean {
  return (
    typeof state === "object" &&
    state !== null &&
    "i2pTab" in state &&
    state.i2pTab === FOLLOWS.i2pTab
  );
}

/** Weaver's own address and the active tab, each kept to the other. */
function useFollowedTab() {
  const { live, change } = useI2pLive();
  const navigate = useNavigate();
  const { key: route, state } = useLocation();
  const named = useParams().host;
  const host = i2pSiteName(named);
  const path = useSearchParams()[0].get("path") ?? "/";
  const follows = isFollowing(state);
  useEffect(() => {
    const to = host === null ? null : { host, path };
    change({ kind: "SHOW", route, to, follows });
  }, [route, host, path, follows, change]);
  useEffect(() => () => change({ kind: "HIDE" }), [change]);

  // One that names no site is none of the browser's.
  const at =
    named !== undefined && host === null
      ? null
      : i2pBrowsingRoute(host === null ? null : { host, path });
  const to = i2pBrowsingTo(live);
  // Not before the tab has gone where the address says.
  const shown = live.route === route;
  useEffect(() => {
    if (!shown || at === to) return;
    void navigate(to, { replace: true, state: FOLLOWS });
  }, [shown, at, to, navigate]);
}

/** The I2P browser. `book` is what a tab on no site shows. */
export function I2pBrowser({ book }: { book: ReactNode }) {
  const t = useTranslate();
  useFollowedTab();
  const { live, place, change } = useI2pLive();
  const tab = i2pActiveTab(live);
  const site = tab?.site ?? null;
  const asking = tab?.asking ?? null;
  const [{ fetching: setting }, setScripts] = useMutation<
    { setI2pSiteScripts: boolean },
    { host: string; scripts: boolean }
  >(I2P_SITE_SCRIPTS_MUTATION);
  const [unset, setUnset] = useState<{
    host: string;
    error: FailedRequest | undefined;
  } | null>(null);
  const toggleScripts = async (host: string, scripts: boolean) => {
    setUnset(null);
    const { data, error } = await setScripts({ host, scripts });
    if (data && !error) {
      // Every pass to it has ended.
      change({ kind: "REOPEN", host });
    } else {
      setUnset({ host, error });
    }
  };
  const title = i2pTabPlace(tab)?.host ?? t("next.nav.i2pBrowsing");

  return (
    <NextShell
      title={title}
      header={
        <header
          data-tv-header={onTv() ? "" : undefined}
          className="flex flex-none flex-col border-b border-wv-line-strong bg-wv-chrome"
        >
          <h1 className="sr-only">{title}</h1>
          {/* Clear of the button that opens the navigation. */}
          <div
            className={cn(
              "min-w-0 bg-wv-rail",
              onTv()
                ? cn("pt-[var(--wv-safe-y)]", STRIP)
                : "pt-[max(8px,env(safe-area-inset-top))] pr-3 pl-12 sm:pr-6 wv-touch:pl-3 wv-rail:pl-6",
            )}
          >
            <I2pTabStrip live={live} change={change} />
          </div>
          {tab === null ? null : (
            <div
              className={
                onTv() ? cn("py-3", STRIP) : "px-3 py-2 sm:pr-6 wv-rail:pl-6"
              }
            >
              <I2pSiteBar
                tab={tab}
                colors={i2pTabColors(live, tab)}
                setting={setting}
                change={change}
                onScripts={(host, scripts) => void toggleScripts(host, scripts)}
                onFavorite={(host, answer) => {
                  switch (answer.kind) {
                    case "ASKED":
                      setUnset(null);
                      break;
                    case "REFUSED":
                      setUnset({ host, error: answer.error });
                      break;
                  }
                }}
              />
            </div>
          )}
        </header>
      }
      railMiddle={<AttentionBlock />}
      railFooter={<UptimeBlock />}
    >
      {tab === null ? null : (
        <div
          role="tabpanel"
          id={I2P_TAB_PANEL}
          aria-labelledby={i2pTabId(tab.id)}
          aria-busy={i2pTabLoads(tab)}
          className="flex min-h-0 min-w-0 flex-1 flex-col bg-wv-list"
        >
          {site === null || unset?.host !== site.host ? null : (
            <Notice testId={testIds.sectionNote("i2p-site-change")}>
              {i2pChangeFailure(t, unset.error, t("next.settings.saveFailed"))}
            </Notice>
          )}
          {/* Its frame stays: it may well go on. */}
          {site === null ||
          site.error === null ||
          site.opened === null ? null : (
            <Notice testId={testIds.sectionNote("i2p-site")}>
              {i2pChangeFailure(
                t,
                site.error,
                t("next.i2p.browsing.siteFailed"),
              )}
            </Notice>
          )}
          <div
            ref={place}
            className={cn(
              "flex min-h-0 w-full flex-1 flex-col",
              (site !== null || asking !== null) && "bg-wv-blank",
            )}
          >
            {asking !== null ? null : site === null ? (
              <Fragment key={tab.id}>{book}</Fragment>
            ) : site.error !== null && site.opened === null ? (
              <NoPage
                host={site.host}
                cause={i2pChangeFailure(
                  t,
                  site.error,
                  t("next.i2p.browsing.siteFailed"),
                )}
                onReload={() => change({ kind: "RELOAD" })}
              />
            ) : site.failed !== null ? (
              <NoPage
                host={site.host}
                cause={t(i2pSiteFailureKey(site.failed.reason))}
                onReload={() => change({ kind: "RELOAD" })}
              />
            ) : i2pTabStarts(tab) ? (
              <div
                role="status"
                aria-label={t("next.common.loading")}
                data-testid={testIds.sectionNote("i2p-site-starting")}
                className="flex flex-1 items-center justify-center"
              >
                <LoadingMark className="h-20" />
              </div>
            ) : null}
          </div>
        </div>
      )}
      {tab === null || asking?.choice !== "NOT_CHOSEN" ? null : (
        <I2pSiteScriptsDialog
          key={`${tab.id} ${asking.turn}`}
          host={asking.host}
          onSet={() => change({ kind: "REOPEN", host: asking.host })}
          onCancel={() => change({ kind: "CANCEL", tab: tab.id })}
        />
      )}
      {tab === null || site === null ? null : (
        <Held key={`${tab.id} ${site.host}`} site={site} />
      )}
    </NextShell>
  );
}

function Notice({ testId, children }: { testId: string; children: ReactNode }) {
  return (
    <div
      role="alert"
      data-testid={testId}
      className="border-b border-wv-hairline px-4 py-3 text-[13px] text-wv-error-text sm:px-[22px]"
    >
      {children}
    </div>
  );
}

/** In the place of a page of the site at `host` that there is none of. */
function NoPage({
  host,
  cause,
  onReload,
}: {
  host: string;
  cause: string;
  onReload: () => void;
}) {
  const t = useTranslate();
  return (
    <div
      role="alert"
      data-testid={testIds.sectionNote("i2p-site")}
      className="flex min-h-0 flex-1 flex-col items-center justify-center gap-3 overflow-y-auto px-6 py-8 text-center"
    >
      <Icon name="egress" size={28} className="flex-none text-wv-muted" />
      <h2 className="max-w-[440px] font-wv-title text-[17px] font-semibold text-wv-strong">
        {cause}
      </h2>
      <div
        title={host}
        className="max-w-full truncate font-wv-mono text-[12.5px] text-wv-muted"
      >
        {i2pHostShort(host)}
      </div>
      <SecondaryButton
        icon="refresh"
        className="mt-2"
        testId={testIds.tableAction("i2p-site-retry")}
        onClick={onReload}
      >
        {t("next.rules.reload")}
      </SecondaryButton>
    </div>
  );
}

/** Asks about the torrents that `site`, the active tab's, led to. */
function Held({ site: { host, holds } }: { site: I2pLiveSite }) {
  const { held, look, answered } = useI2pSiteHeld(host);
  // One can have been held while another tab or page was shown.
  useEffect(look, [look, holds]);
  return held === null ? null : (
    <I2pHeldDialog key={held.id} held={held} onAnswered={answered} />
  );
}
