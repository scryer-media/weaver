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
import { useClient, type Client } from "urql";
import {
  I2P_SITE_OPEN_MUTATION,
  I2P_SITE_PAGE_QUERY,
  I2P_SITE_REVISIT_MUTATION,
  I2P_SITE_SCRIPTS_CHOICE_QUERY,
  I2P_SITE_TRANSITIONS_SUBSCRIPTION,
} from "@/graphql/i2p";
import { cn } from "@/lib/utils";
import { subscribeDrawnAppearance } from "@/lib/android-bridge";
import { i2pScriptsChoice, i2pSiteFrameUrl, i2pSiteSaidBy } from "@/lib/i2p";
import {
  i2pLookNow,
  i2pPageBase,
  type I2pLook,
  type I2pPageBase,
} from "../data/i2p-colors";
import {
  i2pLive,
  i2pRevisits,
  i2pSiteShows,
  NO_I2P_LIVE,
  type I2pAsking,
  type I2pLiveChange,
  type I2pLiveSite,
  type I2pSiteOpened,
} from "../data/i2p-live-site";
import { useI2pBrowsingPresence } from "../data/use-i2p-browsing";
import { I2pLiveContext, type I2pLiveState } from "../data/use-i2p-live-site";
import { testIds } from "../testids";

/**
 * Holds the frame of each tab on an I2P site above the pages, so that it goes
 * on while another tab or page is shown. It is laid over the browser's page
 * and never moved into it: a frame that moves in the document loads again.
 */
export function I2pLiveSiteProvider({ children }: { children: ReactNode }) {
  const presence = useI2pBrowsingPresence();
  const [live, change] = useReducer(i2pLive, NO_I2P_LIVE, (none) => ({
    ...none,
    look: i2pLookNow(),
  }));
  const [slot, place] = useState<HTMLElement | null>(null);
  const [frames] = useState(() => new Map<number, HTMLIFrameElement>());

  useEffect(() => {
    if (presence === "OFF") change({ kind: "CLOSE_ALL" });
  }, [presence]);

  // Pages go with Weaver's theme, also where the system decides that.
  useEffect(() => {
    const follow = () =>
      change({ kind: "SCHEME", scheme: i2pLookNow().scheme });
    follow();
    return subscribeDrawnAppearance(follow);
  }, []);

  // What a frame tells is its own tab's, shown or not.
  useEffect(() => {
    const onMessage = ({ source, data }: MessageEvent<unknown>) => {
      const windows = [...frames].map(
        ([tab, frame]) => [tab, frame.contentWindow] as const,
      );
      const told = i2pSiteSaidBy(source, windows, data);
      if (told === null) return;
      const { tab, said } = told;
      switch (said.kind) {
        case "LEAVE":
          change(
            said.to === null
              ? { kind: "RETURN", tab }
              : { kind: "GO", tab, ...said.to },
          );
          break;
        case "HELD":
          change({ kind: "HELD", tab });
          break;
        case "FAILED":
          change({ kind: "FAILED", tab, reason: said.reason });
          break;
      }
    };
    window.addEventListener("message", onMessage);
    return () => window.removeEventListener("message", onMessage);
  }, [frames]);

  const state = useMemo<I2pLiveState>(() => ({ live, place, change }), [live]);

  return (
    <I2pLiveContext value={state}>
      {children}
      {live.tabs.map(({ id, asking }) =>
        asking === null ? null : (
          <ReadChoice key={id} asking={asking} change={change} />
        ),
      )}
      {live.tabs.map(({ id, slot: tab, site }) =>
        site === null ? null : (
          <SiteFrame
            key={id}
            id={id}
            tab={tab}
            site={site}
            look={live.look}
            shown={live.route !== null && live.active === id}
            slot={slot}
            frames={frames}
            change={change}
          />
        ),
      )}
    </I2pLiveContext>
  );
}

/** Asks the daemon what is chosen for the scripts of a site to be opened. */
function ReadChoice({
  asking: { host, turn, choice },
  change,
}: {
  asking: I2pAsking;
  change: (change: I2pLiveChange) => void;
}) {
  const client = useClient();
  const reading = choice === "READING";
  useEffect(() => {
    if (!reading) return;
    let left = false;
    void client
      .query<{ i2pSiteScriptsChoice: unknown }>(
        I2P_SITE_SCRIPTS_CHOICE_QUERY,
        { host },
        { requestPolicy: "network-only" },
      )
      .toPromise()
      .then(({ data }) => {
        if (left) return;
        const choice = i2pScriptsChoice(data?.i2pSiteScriptsChoice);
        change({ kind: "CHOICE", turn, choice });
      });
    return () => {
      left = true;
    };
  }, [client, host, turn, reading, change]);
  return null;
}

/** What a page that names no background is drawn on. */
const PAGE_BASES = {
  WHITE: "bg-white",
  DARK: "bg-[#181a1b]",
} as const satisfies Record<I2pPageBase, string>;

/** The frame of the tab of `id`, which is `tab` to the daemon. */
function SiteFrame({
  id,
  tab,
  site,
  look,
  shown,
  slot,
  frames,
  change,
}: {
  id: number;
  tab: number;
  site: I2pLiveSite;
  look: I2pLook;
  shown: boolean;
  slot: HTMLElement | null;
  frames: Map<number, HTMLIFrameElement>;
  change: (change: I2pLiveChange) => void;
}) {
  const client = useClient();
  const box = useRef<HTMLDivElement>(null);
  const { host, turn, opened, going, loads, unread, from } = site;
  const { colors, scheme } = look;
  const pass = opened?.pass ?? null;

  // Asked again each time it is shown: its pass may have ended since.
  const due = shown || pass === null;
  useEffect(() => {
    if (!due) return;
    let left = false;
    void client
      .mutation<{ openI2pSite: I2pSiteOpened }>(I2P_SITE_OPEN_MUTATION, {
        host,
        tab,
        colors,
        scheme,
      })
      .toPromise()
      .then(({ data, error }) => {
        if (left) return;
        const opened = data?.openI2pSite;
        change({
          kind: "ANSWERED",
          turn,
          answer:
            opened === undefined
              ? {
                  ok: false,
                  error: error ?? { message: "", graphQLErrors: [] },
                }
              : { ok: true, opened },
        });
      });
    return () => {
      left = true;
    };
  }, [client, host, tab, colors, scheme, turn, due, change]);

  // Nothing in the frame tells when it sets out for a page, so the daemon does.
  // It ends with the pass.
  useEffect(() => {
    if (pass === null) return;
    const { unsubscribe } = client
      .subscription<{
        i2pSiteTransitions: { transitions: number; arrived: boolean };
      }>(I2P_SITE_TRANSITIONS_SUBSCRIPTION, { host, tab })
      .subscribe(({ data }) => {
        const told = data?.i2pSiteTransitions;
        if (told === undefined) return;
        change({ kind: "TRANSITION", tab: id, pass, count: told.transitions });
        if (told.arrived) change({ kind: "ARRIVED", tab: id, pass });
      });
    return unsubscribe;
  }, [client, host, tab, id, pass, change]);

  // The daemon is asked which page the frame is on as each begins to arrive,
  // and again after it loads: a page may be left before all of it is in. One
  // request at a time: another alike would be given the answer to the first.
  const asked = useRef<{ client: Client; last: Promise<unknown> } | null>(null);
  useEffect(() => {
    if (pass === null || !unread) return;
    let left = false;
    const before =
      asked.current?.client === client
        ? asked.current.last
        : Promise.resolve(null);
    const last = before.then(async () => {
      if (left) return;
      const { data } = await client
        .query<{
          i2pSitePage: {
            at: string | null;
            icon: string | null;
            transitions: number;
          } | null;
        }>(
          I2P_SITE_PAGE_QUERY,
          { host, tab },
          { requestPolicy: "network-only" },
        )
        .toPromise();
      if (left) return;
      const page = data?.i2pSitePage;
      change({
        kind: "REPORTED",
        tab: id,
        pass,
        page: page?.at ?? null,
        icon: page?.icon ?? null,
        transitions: page?.transitions ?? null,
      });
    });
    asked.current = { client, last };
    return () => {
      left = true;
    };
  }, [client, host, tab, id, pass, loads, unread, change]);

  // Back and forward are to the page as it was. Whatever the answer, the frame
  // goes on: with no page kept, the site is asked.
  const revisits = i2pRevisits(site);
  useEffect(() => {
    if (pass === null || revisits === null) return;
    let left = false;
    void client
      .mutation<{ revisitI2pSitePage: boolean }>(I2P_SITE_REVISIT_MUTATION, {
        host,
        tab,
        at: revisits,
      })
      .toPromise()
      .then(() => {
        if (!left) change({ kind: "REVISITED", tab: id });
      });
    return () => {
      left = true;
    };
  }, [client, host, tab, id, pass, revisits, change]);

  // In place of the page it is on: Weaver keeps the history, not the browser.
  useEffect(() => {
    if (going === null || going.starts || opened === null) return;
    if (revisits !== null) return;
    frames
      .get(id)
      ?.contentWindow?.location.replace(
        i2pSiteFrameUrl(document.baseURI, opened.pass, opened.host, going.path),
      );
  }, [going, opened, revisits, frames, id]);

  // Out of its page it keeps the size it had there.
  useLayoutEffect(() => {
    if (slot === null || pass === null) return;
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
  }, [slot, pass]);

  if (opened === null) return null;
  // Out of sight while it has no page of the site's to show, too.
  const shows = i2pSiteShows(site);
  const seen = shown && slot !== null && shows;
  return (
    <div
      ref={box}
      inert={!seen}
      aria-hidden={!seen || undefined}
      // Over the page's content, and under menus, reports and dialogs.
      className={cn("fixed z-[1]", !seen && "invisible")}
    >
      <iframe
        key={opened.pass}
        ref={(frame) => {
          if (frame === null) return;
          frames.set(id, frame);
          return () => {
            if (frames.get(id) === frame) frames.delete(id);
          };
        }}
        src={i2pSiteFrameUrl(document.baseURI, opened.pass, opened.host, from)}
        title={host}
        sandbox="allow-scripts allow-forms allow-downloads"
        referrerPolicy="no-referrer"
        data-testid={testIds.field(`i2p-site-frame-${tab}`)}
        onLoad={() => change({ kind: "LOADED", tab: id, pass: opened.pass })}
        // With none in, what is behind it is seen: the backdrop.
        className={cn(
          "block size-full border-0",
          shows && PAGE_BASES[i2pPageBase(look)],
        )}
      />
    </div>
  );
}
