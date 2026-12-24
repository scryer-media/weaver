// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { memo, useRef } from "react";
import { Link, useLocation } from "react-router";
import { remoteRegion, useRemoteStart } from "@/lib/android-focus";
import { openAndroidDevice } from "@/lib/android-bridge";
import { BrandLockup } from "@/lib/brand";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { testIds } from "@/next/testids";
import { useNextData, useNextDataSelector } from "../data/next-data";
import { useTorrentsEnabled } from "../data/use-torrents-shown";
import { formatCount, splitSpeed } from "../data/format";
import { Icon, type IconName } from "../components/icons";
import { TV_SCALE } from "../components/tv";
import { STRIP } from "../components/tv-page";
import type { NextShellProps } from "./NextShell";
import { Snackbar } from "./PhoneShell";

/** The entry of the rail a screen is under. */
export type TvPlace = "/" | "/history" | "/monitoring" | "/settings" | "/link";

/** The entry an address is under on its own. */
function placeOf(pathname: string): TvPlace | null {
  if (pathname === "/") return "/";
  for (const place of [
    "/history",
    "/monitoring",
    "/settings",
    "/link",
  ] as const)
    if (pathname === place || pathname.startsWith(`${place}/`)) return place;
  return null;
}

/**
 * The chrome of the TV app: a rail of the screens a remote goes between, with
 * the way to link a device and the speed at its foot, and a title over the
 * page. The rail and every ground and rule reach the edges of the screen; what
 * is read or pressed keeps inside the safe area.
 *
 * Of what a screen gives its shell, this draws the title or header, the TV's
 * own controls and the page; the rail's blocks, the note and the status bar of
 * the other shells have no place here.
 */
export function TvShell({
  title,
  titleTag,
  tvControls,
  tvPlace,
  header,
  beforeContent,
  afterContent,
  statusNote,
  statusNoteId,
  contentClassName,
  children,
}: NextShellProps) {
  const rail = useRef<HTMLElement>(null);
  useRemoteStart(rail);
  const { pathname } = useLocation();
  return (
    <div
      style={TV_SCALE}
      className="flex h-dvh overflow-hidden bg-wv-app font-wv-ui text-wv-fg"
    >
      <aside
        ref={rail}
        {...remoteRegion("rail")}
        className="flex min-h-0 w-75 flex-none flex-col border-r border-wv-line-strong bg-wv-rail py-[var(--wv-safe-y)]"
      >
        <Rail place={tvPlace ?? placeOf(pathname)} open={placeOf(pathname)} />
      </aside>
      <div
        {...remoteRegion("page")}
        className="wv-tv-page relative flex min-w-0 flex-1 flex-col"
      >
        {header ?? (
          <header
            data-tv-header=""
            className={cn(
              "flex flex-none items-center gap-3.5 border-b border-wv-line-strong bg-wv-chrome pt-[var(--wv-safe-y)] pb-3",
              STRIP,
            )}
          >
            <h1 className="flex h-14 min-w-0 items-center truncate font-wv-title text-[length:calc(var(--spacing)*9)] font-semibold tracking-[-0.01em] text-wv-strong">
              {title}
            </h1>
            {titleTag}
            <div className="ml-auto flex flex-none items-center gap-3.5">
              {tvControls}
            </div>
          </header>
        )}
        {/* What the page reports, under the header's actions and over those at its foot. */}
        {statusNote === undefined ? null : (
          <div className="relative z-20 h-0 flex-none">
            <Snackbar
              note={statusNote}
              noteId={statusNoteId}
              className="inset-x-auto top-1 right-[var(--wv-safe-x)] bottom-auto w-max max-w-1/2 text-[length:calc(var(--spacing)*4.25)] leading-snug"
            />
          </div>
        )}
        {beforeContent}
        <main className={cn("flex min-h-0 flex-1", contentClassName)}>
          {children}
        </main>
        {afterContent}
      </div>
    </div>
  );
}

const ENTRY =
  "flex h-12.5 flex-none cursor-pointer items-center gap-3.5 rounded-[calc(var(--spacing)*3)] px-4 text-left text-[length:calc(var(--spacing)*4.75)]";

/** The rail's own content, drawn again only as a count or the speed moves. */
const Rail = memo(function Rail({
  place,
  open,
}: {
  /** The entry that is lit. */
  place: TvPlace | null;
  /** The screen that is open; a job's page is none of them. */
  open: TvPlace | null;
}) {
  const t = useTranslate();
  const { version, historyCount } = useNextData("version", "historyCount");
  const downloadCount = useNextDataSelector(
    (data) => data.queue.summary.totalItems,
  );
  const screens: {
    to: TvPlace;
    label: string;
    icon: IconName;
    count?: number;
  }[] = [
    {
      to: "/",
      label: t("next.nav.downloads"),
      icon: "downloads",
      count: downloadCount,
    },
    {
      to: "/history",
      label: t("next.nav.history"),
      icon: "history",
      count: historyCount,
    },
    { to: "/monitoring", label: t("next.nav.monitoring"), icon: "monitoring" },
    { to: "/settings", label: t("nav.settings"), icon: "settings" },
  ];
  return (
    <>
      <div className="flex h-13 flex-none items-center gap-3 pr-4 pl-[calc(var(--wv-safe-x)+var(--spacing)*4)]">
        <BrandLockup className="h-5.5 w-auto flex-none" />
        <span className="font-wv-mono text-[length:calc(var(--spacing)*3.75)] text-wv-muted">
          {version || "—"}
        </span>
      </div>
      <nav
        data-testid={testIds.shellNav}
        className="mt-2 flex min-h-0 flex-1 flex-col gap-1 overflow-hidden pr-4 pl-[var(--wv-safe-x)]"
      >
        {screens.map((screen) => {
          const isActive = screen.to === place;
          return (
            <Link
              key={screen.to}
              to={screen.to}
              // Its own entry starts a screen over; Back still leaves it.
              replace={screen.to === open}
              aria-current={isActive ? "page" : undefined}
              data-testid={testIds.navLink(screen.icon)}
              className={cn(
                ENTRY,
                isActive
                  ? "bg-wv-nav-active font-semibold text-wv-strong"
                  : "text-wv-muted",
              )}
            >
              <Icon
                name={screen.icon}
                size={24}
                className={cn("flex-none", isActive && "text-wv-accent")}
              />
              <span className="min-w-0 flex-1 truncate">{screen.label}</span>
              {screen.count === undefined ? null : (
                <span className="flex-none text-[length:calc(var(--spacing)*4)] font-normal text-wv-muted">
                  {formatCount(screen.count)}
                </span>
              )}
            </Link>
          );
        })}
        {/* The app's own screen for the server on this device. */}
        <button
          type="button"
          data-testid={testIds.navLink("thisDevice")}
          onClick={openAndroidDevice}
          className={cn(ENTRY, "text-wv-muted")}
        >
          <Icon name="providers" size={24} className="flex-none" />
          <span className="min-w-0 flex-1 truncate">
            {t("next.nav.thisDevice")}
          </span>
        </button>
        <Link
          to="/link"
          aria-current={place === "/link" ? "page" : undefined}
          data-testid={testIds.navLink("linkDevice")}
          className={cn(
            ENTRY,
            "mt-auto h-13.5 font-semibold",
            place === "/link"
              ? "bg-wv-nav-active text-wv-strong"
              : "bg-wv-button text-wv-fg",
          )}
        >
          <Icon
            name="linkDevice"
            size={24}
            className="flex-none text-wv-accent"
          />
          <span className="min-w-0 flex-1 truncate">
            {t("next.nav.linkDevice")}
          </span>
        </Link>
      </nav>
      <RailSpeed />
    </>
  );
});

/** What Weaver downloads now, over the word that the connection is down while it is. */
function RailSpeed() {
  const t = useTranslate();
  const { speed, isPaused, torrentDownSpeed, connection } = useNextData(
    "speed",
    "isPaused",
    "torrentDownSpeed",
    "connection",
  );
  const torrents = useTorrentsEnabled();
  const now = splitSpeed(
    (isPaused ? 0 : speed) + (torrents ? torrentDownSpeed : 0),
  );
  return (
    <div className="mt-3 flex-none border-t border-wv-line-strong pt-3.5 pr-4 pl-[calc(var(--wv-safe-x)+var(--spacing)*4)]">
      {connection.isDisconnected ? (
        <div
          data-testid={testIds.shellConnection}
          className="pb-1 text-[length:calc(var(--spacing)*3.75)] text-wv-warn"
        >
          {t(
            connection.isPolling
              ? "next.shell.reconnectingPolling"
              : "next.shell.reconnecting",
          )}
        </div>
      ) : null}
      <div
        data-testid={testIds.shellThroughputRates}
        className="flex items-baseline gap-2 tabular-nums"
      >
        <span className="text-[length:calc(var(--spacing)*7.5)] leading-none font-semibold">
          {now.value}
        </span>
        <span className="text-[length:calc(var(--spacing)*4)] text-wv-muted">
          {now.unit}
        </span>
      </div>
    </div>
  );
}
