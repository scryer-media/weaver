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
import { i2pChangeFailure, i2pSiteName } from "@/lib/i2p";
import type { FailedRequest } from "@/lib/refusal";
import { cn } from "@/lib/utils";
import { EmptyState } from "../components/chrome";
import { SecondaryButton } from "../components/controls";
import { onTv, STRIP } from "../components/tv-frame";
import {
  i2pActiveTab,
  i2pBrowsingRoute,
  i2pBrowsingTo,
  type I2pLiveSite,
} from "../data/i2p-live-site";
import { useI2pLive } from "../data/use-i2p-live-site";
import { NextShell } from "../shell/NextShell";
import { AttentionBlock, UptimeBlock } from "../shell/rail-blocks";
import { testIds } from "../testids";
import { I2pHeldDialog, useI2pSiteHeld } from "./I2pSiteHeld";
import { I2pSiteBar } from "./I2pSiteBar";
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
  const title = site?.host ?? t("next.nav.i2pBrowsing");

  return (
    <NextShell
      title={title}
      header={
        <header
          data-tv-header={onTv() ? "" : undefined}
          className={cn(
            "flex flex-none flex-col gap-2 border-b border-wv-line-strong bg-wv-chrome",
            onTv()
              ? cn("pt-[var(--wv-safe-y)] pb-3", STRIP)
              : "pt-[max(8px,env(safe-area-inset-top))] pr-3 pb-2 pl-3 sm:pr-6 wv-rail:pl-6",
          )}
        >
          <h1 className="sr-only">{title}</h1>
          {/* Clear of the button that opens the navigation. */}
          <div
            className={cn(
              "min-w-0",
              !onTv() && "pl-9 wv-touch:pl-0 wv-rail:pl-0",
            )}
          >
            <I2pTabStrip live={live} change={change} />
          </div>
          {tab === null ? null : (
            <I2pSiteBar
              tab={tab}
              colors={
                live.tabs.some(({ site }) => site !== null)
                  ? live.look.colors
                  : null
              }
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
          aria-busy={site?.loading === true}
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
          <div ref={place} className="flex min-h-0 w-full flex-1 flex-col">
            {site === null ? (
              <Fragment key={tab.id}>{book}</Fragment>
            ) : site.error !== null && site.opened === null ? (
              <Unopened
                error={site.error}
                onReload={() => change({ kind: "RELOAD" })}
              />
            ) : null}
          </div>
        </div>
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

function Unopened({
  error,
  onReload,
}: {
  error: FailedRequest;
  onReload: () => void;
}) {
  const t = useTranslate();
  return (
    <div role="alert" className="flex flex-1">
      <EmptyState
        centered
        testId={testIds.sectionNote("i2p-site")}
        title={i2pChangeFailure(t, error, t("next.i2p.browsing.siteFailed"))}
        action={
          <SecondaryButton
            testId={testIds.tableAction("i2p-site-retry")}
            onClick={onReload}
          >
            {t("next.rules.reload")}
          </SecondaryButton>
        }
      />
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
