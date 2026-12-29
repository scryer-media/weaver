// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect } from "react";
import {
  Navigate,
  useHref,
  useNavigate,
  useParams,
  useSearchParams,
} from "react-router";
import { useMutation } from "urql";
import { I2P_SITE_SCRIPTS_MUTATION } from "@/graphql/i2p";
import { useTranslate } from "@/lib/context/translate-context";
import { LoadingMark } from "@/lib/loading-mark";
import {
  i2pChangeFailure,
  i2pSiteName,
  i2pSiteRoute,
  i2pSiteSaid,
} from "@/lib/i2p";
import { EmptyState } from "../components/chrome";
import { SecondaryButton, SecondaryLink, Toggle } from "../components/controls";
import { i2pLiveIs } from "../data/i2p-live-site";
import { useI2pBrowsingPresence } from "../data/use-i2p-browsing";
import { useI2pLiveSite } from "../data/use-i2p-live-site";
import { I2pHeldDialog, useI2pSiteHeld } from "../features/I2pSiteHeld";
import { NextShell } from "../shell/NextShell";
import { testIds } from "../testids";

const LIST = "/i2p-browsing";

/** One I2P site, shown through Weaver. */
export function I2pSitePage() {
  const off = useI2pBrowsingPresence() === "OFF";
  const host = i2pSiteName(useParams().host);
  const path = useSearchParams()[0].get("path") ?? "/";
  const { show, hide } = useI2pLiveSite();
  useEffect(() => {
    if (off || host === null) return;
    show(host, path);
    return hide;
  }, [off, host, path, show, hide]);
  if (off || host === null) {
    return <Navigate to={LIST} replace />;
  }
  return <Site key={`${host} ${path}`} host={host} path={path} />;
}

function Site({ host, path }: { host: string; path: string }) {
  const t = useTranslate();
  const navigate = useNavigate();
  const live = useI2pLiveSite();
  const { frame, place } = live;
  const startOver = () => live.reload(host);
  // Until this page is shown the open site can be another.
  const own = i2pLiveIs(live.site, host, path) ? live : null;
  const site = own?.opened ?? null;
  const error = own?.error ?? null;
  const loaded = own?.loaded ?? false;
  const [{ fetching: setting, error: unset }, setScripts] = useMutation<
    { setI2pSiteScripts: boolean },
    { host: string; scripts: boolean }
  >(I2P_SITE_SCRIPTS_MUTATION);
  const toggleScripts = async (scripts: boolean) => {
    const { data: done, error: refused } = await setScripts({ host, scripts });
    // The frame's pass has ended with it.
    if (done && !refused) {
      startOver();
    }
  };
  const { held, look, answered } = useI2pSiteHeld(host);
  // One can have been held while another page was shown.
  useEffect(look, [look]);
  useEffect(() => {
    const onMessage = ({ source, data: message }: MessageEvent<unknown>) => {
      const said = i2pSiteSaid(source, frame.current?.contentWindow, message);
      switch (said?.kind) {
        case "LEAVE":
          void navigate(i2pSiteRoute(said.to.host, said.to.path));
          break;
        case "HELD":
          look();
          break;
        case undefined:
          break;
      }
    };
    window.addEventListener("message", onMessage);
    return () => window.removeEventListener("message", onMessage);
  }, [frame, navigate, look]);
  // This page again, not the frame's address: a site is held to itself only
  // while Weaver's page frames it.
  const href = useHref(i2pSiteRoute(host, path));
  const reload = (
    <SecondaryButton
      testId={testIds.tableAction("i2p-site-reload")}
      onClick={startOver}
    >
      {t("next.rules.reload")}
    </SecondaryButton>
  );

  return (
    <NextShell
      title={host}
      titleTag={
        loaded || error !== null ? null : (
          <span
            role="status"
            aria-label={t("next.common.loading")}
            data-testid={testIds.sectionNote("i2p-site-loading")}
            className="flex-none self-center"
          >
            <LoadingMark className="h-5" />
          </span>
        )
      }
      controls={
        <>
          <SecondaryButton
            icon="back"
            testId={testIds.tableAction("i2p-site-back")}
            onClick={() => {
              live.close();
              void navigate(LIST);
            }}
          >
            {t("next.firstRun.back")}
          </SecondaryButton>
          {reload}
          {site === null ? null : (
            <div className="flex items-center gap-2 whitespace-nowrap text-[13px] text-wv-muted">
              <span aria-hidden="true">{t("next.i2p.browsing.scripts")}</span>
              <Toggle
                size="table"
                checked={site.scripts}
                disabled={setting}
                label={t("next.i2p.browsing.scripts")}
                testId={testIds.tableAction("i2p-site-scripts")}
                onChange={(scripts) => void toggleScripts(scripts)}
              />
            </div>
          )}
          {site === null ? null : (
            <SecondaryLink
              href={href}
              newTab
              testId={testIds.tableAction("i2p-site-new-tab")}
            >
              {t("next.i2p.browsing.openNewTab")}
            </SecondaryLink>
          )}
        </>
      }
    >
      <div
        className="flex min-h-0 min-w-0 flex-1 flex-col bg-wv-list"
        aria-busy={!loaded && error === null}
      >
        {unset === undefined ? null : (
          <div
            role="alert"
            data-testid={testIds.sectionNote("i2p-site-scripts")}
            className="border-b border-wv-hairline px-4 py-3 text-[13px] text-wv-error-text sm:px-[22px]"
          >
            {i2pChangeFailure(t, unset, t("next.settings.saveFailed"))}
          </div>
        )}
        {error === null ? null : site !== null ? (
          // Its frame stays: it may well go on.
          <div
            role="alert"
            data-testid={testIds.sectionNote("i2p-site")}
            className="border-b border-wv-hairline px-4 py-3 text-[13px] text-wv-error-text sm:px-[22px]"
          >
            {i2pChangeFailure(t, error, t("next.i2p.browsing.siteFailed"))}
          </div>
        ) : (
          <div role="alert" className="flex flex-1">
            <EmptyState
              centered
              testId={testIds.sectionNote("i2p-site")}
              title={i2pChangeFailure(
                t,
                error,
                t("next.i2p.browsing.siteFailed"),
              )}
              action={reload}
            />
          </div>
        )}
        {site === null ? null : (
          <div ref={place} className="min-h-0 w-full flex-1" />
        )}
      </div>
      {held === null ? null : (
        <I2pHeldDialog key={held.id} held={held} onAnswered={answered} />
      )}
    </NextShell>
  );
}
