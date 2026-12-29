// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useEffect,
  useLayoutEffect,
  useMemo,
  useReducer,
  useRef,
  useState,
  type ReactNode,
} from "react";
import { useClient } from "urql";
import { I2P_SITE_OPEN_MUTATION } from "@/graphql/i2p";
import { cn } from "@/lib/utils";
import { i2pSiteFrameUrl } from "@/lib/i2p";
import {
  i2pLive,
  i2pLiveAnswered,
  NO_I2P_LIVE,
  type I2pLiveOpened,
  type I2pSiteOpened,
} from "../data/i2p-live-site";
import { useI2pBrowsingPresence } from "../data/use-i2p-browsing";
import {
  I2pLiveSiteContext,
  type I2pLiveSiteState,
} from "../data/use-i2p-live-site";
import { testIds } from "../testids";

/**
 * Holds the frame of the open I2P site above the pages, so that it goes on
 * while others are shown. It is laid over the site's page and never moved
 * into it: a frame that moves in the document loads again.
 */
export function I2pLiveSiteProvider({ children }: { children: ReactNode }) {
  const client = useClient();
  const presence = useI2pBrowsingPresence();
  const [{ site, shown }, change] = useReducer(i2pLive, NO_I2P_LIVE);
  const [answered, setAnswered] = useState<I2pLiveOpened | null>(null);
  const [loadedFrame, setLoadedFrame] = useState<string | null>(null);
  const [slot, place] = useState<HTMLElement | null>(null);
  const box = useRef<HTMLDivElement>(null);
  const frame = useRef<HTMLIFrameElement>(null);

  useEffect(() => {
    if (presence === "OFF") change({ kind: "CLOSE" });
  }, [presence]);

  // Asked again each time its page is shown: its pass may have ended since.
  const turn = site?.turn ?? null;
  const host = site?.host ?? null;
  useEffect(() => {
    if (turn === null || host === null || !shown) return;
    let left = false;
    void client
      .mutation<{ openI2pSite: I2pSiteOpened }>(I2P_SITE_OPEN_MUTATION, {
        host,
      })
      .toPromise()
      .then(({ data, error }) => {
        if (left) return;
        const opened = data?.openI2pSite;
        setAnswered((now) =>
          i2pLiveAnswered(
            now,
            turn,
            opened === undefined
              ? {
                  ok: false,
                  error: error ?? { message: "", graphQLErrors: [] },
                }
              : { ok: true, opened },
          ),
        );
      });
    return () => {
      left = true;
    };
  }, [client, host, shown, turn]);

  const current = answered?.turn === turn ? answered : null;
  const opened = current?.opened ?? null;
  const error = current?.error ?? null;
  const address =
    site === null || opened === null
      ? null
      : i2pSiteFrameUrl(document.baseURI, opened.pass, opened.host, site.path);
  const frameKey = address === null ? null : `${turn} ${address}`;
  const loaded = frameKey !== null && loadedFrame === frameKey;

  // Out of its page it keeps the size it had there.
  useLayoutEffect(() => {
    if (slot === null || frameKey === null) return;
    const lay = () => {
      if (box.current === null) return;
      const { left, top, width, height } = slot.getBoundingClientRect();
      Object.assign(box.current.style, {
        left: `${left}px`,
        top: `${top}px`,
        width: `${width}px`,
        height: `${height}px`,
      });
    };
    lay();
    const sized = new ResizeObserver(lay);
    sized.observe(slot);
    window.addEventListener("resize", lay);
    return () => {
      sized.disconnect();
      window.removeEventListener("resize", lay);
    };
  }, [slot, frameKey]);

  // Apart from what changes: a page shows and hides its site by these.
  const calls = useMemo(
    () => ({
      show: (host: string, path: string) =>
        change({ kind: "SHOW", host, path }),
      hide: () => change({ kind: "HIDE" }),
      reload: (host: string) => change({ kind: "RELOAD", host }),
      close: () => change({ kind: "CLOSE" }),
    }),
    [],
  );
  const live = useMemo<I2pLiveSiteState>(
    () => ({
      site,
      opened,
      error,
      loaded,
      frame,
      place,
      ...calls,
    }),
    [site, opened, error, loaded, calls],
  );
  // Out of sight until its page is in, too: an empty frame is white.
  const seen = shown && slot !== null && loaded;

  return (
    <I2pLiveSiteContext value={live}>
      {children}
      {site === null || address === null || frameKey === null ? null : (
        <div
          ref={box}
          inert={!seen}
          aria-hidden={!seen || undefined}
          // Over the page's content, and under menus, reports and dialogs.
          className={cn("fixed z-[1]", !seen && "invisible")}
        >
          <iframe
            key={frameKey}
            ref={frame}
            src={address}
            title={site.host}
            sandbox="allow-scripts allow-forms allow-downloads"
            referrerPolicy="no-referrer"
            data-testid={testIds.field("i2p-site-frame")}
            onLoad={() => setLoadedFrame(frameKey)}
            // A page that names no background is drawn on white, as it expects.
            className="block size-full border-0 bg-white"
          />
        </div>
      )}
    </I2pLiveSiteContext>
  );
}
