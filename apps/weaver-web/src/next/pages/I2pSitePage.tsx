// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import {
  Navigate,
  useHref,
  useNavigate,
  useParams,
  useSearchParams,
} from "react-router";
import { useMutation } from "urql";
import {
  I2P_SITE_OPEN_MUTATION,
  I2P_SITE_SCRIPTS_MUTATION,
} from "@/graphql/i2p";
import { useTranslate } from "@/lib/context/translate-context";
import { LoadingMark } from "@/lib/loading-mark";
import {
  i2pChangeFailure,
  i2pSiteFrameUrl,
  i2pSiteName,
  i2pSiteRoute,
  i2pSiteSaid,
} from "@/lib/i2p";
import { EmptyState } from "../components/chrome";
import { SecondaryButton, SecondaryLink, Toggle } from "../components/controls";
import { useI2pBrowsingPresence } from "../data/use-i2p-browsing";
import { I2pHeldDialog, useI2pSiteHeld } from "../features/I2pSiteHeld";
import { NextShell } from "../shell/NextShell";
import { testIds } from "../testids";

const LIST = "/i2p-browsing";

/** One I2P site, shown through Weaver. */
export function I2pSitePage() {
  const presence = useI2pBrowsingPresence();
  const host = i2pSiteName(useParams().host);
  const path = useSearchParams()[0].get("path") ?? "/";
  const [turn, setTurn] = useState(0);
  if (presence === "OFF" || host === null) {
    return <Navigate to={LIST} replace />;
  }
  // Another site, page or reload starts over, with the pass asked for again.
  return (
    <Site
      key={`${turn} ${host} ${path}`}
      host={host}
      path={path}
      onReload={() => setTurn(turn + 1)}
    />
  );
}

function Site({
  host,
  path,
  onReload,
}: {
  host: string;
  path: string;
  onReload: () => void;
}) {
  const t = useTranslate();
  const navigate = useNavigate();
  const frame = useRef<HTMLIFrameElement>(null);
  const [loaded, setLoaded] = useState(false);
  const [{ data, error }, open] = useMutation<
    { openI2pSite: { host: string; pass: string; scripts: boolean } },
    { host: string }
  >(I2P_SITE_OPEN_MUTATION);
  useEffect(() => {
    void open({ host });
  }, [open, host]);
  const [{ fetching: setting, error: unset }, setScripts] = useMutation<
    { setI2pSiteScripts: boolean },
    { host: string; scripts: boolean }
  >(I2P_SITE_SCRIPTS_MUTATION);
  const toggleScripts = async (scripts: boolean) => {
    const { data: done, error: refused } = await setScripts({ host, scripts });
    if (done && !refused) {
      onReload();
    }
  };
  const { held, look, answered } = useI2pSiteHeld(host);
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
  }, [navigate, look]);
  const site = data?.openI2pSite;
  const address =
    site === undefined
      ? null
      : i2pSiteFrameUrl(document.baseURI, site.pass, site.host, path);
  // This page again, not the frame's address: a site is held to itself only
  // while Weaver's page frames it.
  const own = useHref(i2pSiteRoute(host, path));
  const reload = (
    <SecondaryButton
      testId={testIds.tableAction("i2p-site-reload")}
      onClick={onReload}
    >
      {t("next.rules.reload")}
    </SecondaryButton>
  );

  return (
    <NextShell
      title={host}
      titleTag={
        loaded || error !== undefined ? null : (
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
            onClick={() => void navigate(LIST)}
          >
            {t("next.firstRun.back")}
          </SecondaryButton>
          {reload}
          {site === undefined ? null : (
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
          {address === null ? null : (
            <SecondaryLink
              href={own}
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
        aria-busy={!loaded && error === undefined}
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
        {error === undefined ? null : (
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
        {address === null ? null : (
          <iframe
            ref={frame}
            src={address}
            title={host}
            sandbox="allow-scripts allow-forms allow-downloads"
            referrerPolicy="no-referrer"
            data-testid={testIds.field("i2p-site-frame")}
            onLoad={() => setLoaded(true)}
            // Out of sight until its page is in: an empty frame is white.
            // A page that names no background is drawn on white, as it expects.
            className={
              loaded
                ? "min-h-0 w-full flex-1 border-0 bg-white"
                : "h-0 w-full flex-none border-0 opacity-0"
            }
          />
        )}
      </div>
      {held === null ? null : (
        <I2pHeldDialog key={held.id} held={held} onAnswered={answered} />
      )}
    </NextShell>
  );
}
