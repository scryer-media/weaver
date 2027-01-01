// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  lazy,
  memo,
  Suspense,
  useCallback,
  useEffect,
  useMemo,
  useState,
  useSyncExternalStore,
  type ReactNode,
} from "react";
import { NavLink, useLocation, useNavigate } from "react-router";
import {
  androidApp,
  androidOpenPending,
  openAndroidDevice,
  subscribeAndroidOpen,
} from "@/lib/android-bridge";
import { announceDesktopReady } from "@/lib/desktop-bridge";
import { useBackDismiss } from "@/lib/android-back";
import { BrandLockup } from "@/lib/brand";
import { useTranslate } from "@/lib/context/translate-context";
import { useCanSignOut } from "@/lib/login-required";
import { cn } from "@/lib/utils";
import { testIds } from "@/next/testids";
import { upgradesInApp } from "@/next/features/updates/application-upgrade";
import { useApplicationUpgradeStatus } from "@/next/features/updates/use-application-upgrade";
import { useNextData, useNextDataSelector } from "../data/next-data";
import { useCrossSeedInBuild } from "../data/use-cross-seed-in-build";
import { useCrossSeedingOn } from "../data/use-cross-seeding";
import { useI2pBrowsingListed } from "../data/use-i2p-browsing";
import { useI2pBrowsingTo } from "../data/use-i2p-live-site";
import { useRssInBuild } from "../data/use-rss-in-build";
import { useScriptsOffered } from "../data/use-scripts-offered";
import {
  useTorrentsEnabled,
  useTorrentsShown,
  useTorrentsState,
} from "../data/use-torrents-shown";
import { torrentsAvailable } from "../data/torrents-shown";
import { splitSpeed } from "../data/format";
import { Eyebrow } from "../components/chrome";
import { onTv } from "../components/tv-frame";
import { Icon, type IconName } from "../components/icons";
import { RateCounter } from "../components/RateCounter";
import {
  useSpeedLimitDialog,
  useSpeedLimitInForce,
} from "../features/SpeedLimitDialog";
import { useNetworkingWorkspace } from "../features/networking/data";
import { useFlowDns } from "../features/networking/dns-choices";
import type { FlowTarget } from "../features/networking/NetworkFlow";
import {
  PANEL_ENTRIES,
  panelsHere,
  settingsRail,
} from "../pages/settings/panel-list";
import { PanelListBlock } from "./rail-blocks";
import { settingsIds } from "@/next/testids";
import { CONNECTION_LABEL, shellConnectionState } from "./connection-state";
import { RailShortcuts } from "./RailShortcuts";
import { PhoneShell } from "./PhoneShell";
import { TvShell, type TvPlace } from "./TvShell";
import { ShellLayout, useShellLayout } from "./shell-layout";
import { useSignOut } from "./use-sign-out";

export { useSignOut };
import { useTouchLayout } from "../components/use-touch-layout";

const FlowPreview = lazy(() =>
  import("../features/networking/FlowPreview").then((m) => ({
    default: m.FlowPreview,
  })),
);
const ProxyEditorFor = lazy(() =>
  import("../pages/settings/panels/ProxiesPanel").then((m) => ({
    default: m.ProxyEditorFor,
  })),
);

/**
 * The chrome every Next screen shares: a 236px rail, a 56px top bar, the
 * scrolling content region, and a 34px status bar.
 *
 * Only the rail and the content region scroll. Anything a screen wants to keep
 * pinned above its list — a metric strip, a tab bar, a filter bar — is passed
 * as `beforeContent` so it sits outside the scroller.
 *
 * Below 1024px the rail is the one region that cannot simply narrow: at 236px
 * it is most of a phone. It becomes a drawer over the content instead, holding
 * the same blocks, and the top bar grows the button that opens it. The button
 * lives here rather than in the header markup so a screen that replaces the
 * whole title bar (job detail) keeps it without knowing the drawer exists.
 * `ShellLayout` says which of the two it is.
 *
 * Throughput is the one rail block that is not the screen's to choose: it is
 * pinned to the foot of the rail, outside the part that scrolls, so the download
 * speed is in the same place on every screen however long the rail above it is.
 *
 * Sign out is the top bar's counterpart: while a login exists it closes the
 * right end of the bar on every screen, beside whatever header the screen drew.
 *
 * In the touch layout none of this is drawn: the screen gets `PhoneShell`,
 * with a compact top bar, the More screen in place of the rail's blocks, and
 * a bottom bar on a phone or a narrow rail on a tablet. The TV app has a shell
 * of its own too, `TvShell`.
 */

interface NavEntry {
  to: string;
  label: string;
  icon: IconName;
  /** Right-aligned mono count; omitted entries render nothing. */
  count?: number;
  end?: boolean;
  /** Marked on every page beneath this, wherever it leads now. */
  under?: string;
}

export function NextShell(props: NextShellProps) {
  const touch = useTouchLayout();
  useAndroidOpenRedirect();
  if (onTv()) return <TvShell {...props} />;
  return touch ? <PhoneShell {...props} /> : <WideShell {...props} />;
}

/**
 * Links and files the Android or desktop app hands over open in Downloads'
 * Add dialog. The desktop app holds what it was asked to open until the shell
 * is up, so nothing is handed to a sign-in screen.
 */
function useAndroidOpenRedirect() {
  const openPending = useSyncExternalStore(
    subscribeAndroidOpen,
    androidOpenPending,
    () => 0,
  );
  const navigate = useNavigate();
  const { pathname } = useLocation();
  useEffect(() => {
    if (openPending > 0 && pathname !== "/") void navigate("/");
  }, [navigate, openPending, pathname]);
  useEffect(() => {
    announceDesktopReady();
  }, []);
}

export interface NextShellProps {
  /** Required unless `header` replaces the whole title bar. */
  title?: string;
  /** A chip right after the title — the beta marker on a settings panel. */
  titleTag?: ReactNode;
  note?: ReactNode;
  controls?: ReactNode;
  /**
   * Below `sm`, takes `controls` off the title bar and puts `content` in a
   * panel that slides in from the right, opened from a button at the end of
   * the title row, so the screen's content gets the height. `content` is laid
   * out for touch rather than being the header's controls again, and is given
   * the panel's close so an action can dismiss it. `flag` colours the button
   * so a state the controls carry (a paused queue) still shows while they are
   * tucked away.
   */
  controlsFlyout?: {
    flag?: "warn" | "accent";
    /** The panel's body. Sign out is pinned below it by the shell. */
    content: (close: () => void) => ReactNode;
  };
  /**
   * Replaces the title bar wholesale. Job detail needs a header that wraps —
   * a back link, a title, a state chip and four actions — which is a different
   * shape from `title` + `controls`, not a longer version of it.
   */
  header?: ReactNode;
  railMiddle?: ReactNode;
  railFooter?: ReactNode;
  beforeContent?: ReactNode;
  /** Pinned below the scrolling region: a pagination bar, nothing else so far. */
  afterContent?: ReactNode;
  /** Sits after the connection chip, behind a separator. */
  statusNote?: ReactNode;
  /** Tells apart two reports with the same words, so a phone shows the second. */
  statusNoteId?: number;
  statusRight?: ReactNode;
  contentClassName?: string;
  /**
   * Below `sm`, replaces the compact top bar the shell draws from `title`.
   * A screen whose top bar carries its own figures or actions gives one.
   */
  phoneBar?: ReactNode;
  /**
   * On a tablet, a pane beside the screen's own: the open job beside its list.
   * `asideOnly` gives it the whole width and keeps the screen's pane mounted
   * out of sight, so its scroll, search and selection survive.
   */
  aside?: ReactNode;
  asideOnly?: boolean;
  /** What the TV app's title bar carries beside the title. */
  tvControls?: ReactNode;
  /** The entry of the TV app's rail this screen is under, when its address is not one. */
  tvPlace?: TvPlace;
  /** What a tablet rail's Add does, for a screen with its own Add dialog. */
  onAdd?: () => void;
  children: ReactNode;
}

function WideShell({
  title,
  titleTag,
  note,
  controls,
  controlsFlyout,
  header,
  railMiddle,
  railFooter,
  beforeContent,
  afterContent,
  statusNote,
  statusRight,
  contentClassName,
  children,
}: NextShellProps) {
  const t = useTranslate();
  const { version, update, historyCount, connection } = useNextData(
    "version",
    "update",
    "historyCount",
    "connection",
  );
  const connectionState = shellConnectionState(connection);
  const downloadCount = useNextDataSelector(
    (data) => data.queue.summary.totalItems,
  );
  const upgradeInApp = upgradesInApp(useApplicationUpgradeStatus());
  const [navOpen, setNavOpen] = useState(false);
  const closeNav = useCallback(() => setNavOpen(false), []);
  // In the phone drawer, Settings opens its list of panels in place rather
  // than going to the first one, so the reader picks where to land.
  const [settingsPeek, setSettingsPeek] = useState(false);
  const peekSettings = useCallback(() => setSettingsPeek(true), []);
  const [controlsOpen, setControlsOpen] = useState(false);
  const closeControls = useCallback(() => setControlsOpen(false), []);
  const { pathname } = useLocation();
  const canSignOut = useCanSignOut();

  // Following a link out of the drawer should leave the drawer behind.
  useEffect(() => {
    setNavOpen(false);
  }, [pathname]);
  // In the Android app Back closes the drawer and the actions panel first.
  useBackDismiss(navOpen, closeNav);
  useBackDismiss(controlsOpen, closeControls);
  const layout = useShellLayout();
  useEffect(() => {
    if (layout === ShellLayout.Rail) setNavOpen(false);
  }, [layout]);

  useEffect(() => {
    if (!navOpen) {
      return;
    }
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        setNavOpen(false);
      }
    };
    document.addEventListener("keydown", onKeyDown);
    return () => document.removeEventListener("keydown", onKeyDown);
  }, [navOpen]);

  useEffect(() => {
    if (!controlsOpen) {
      return;
    }
    const onKeyDown = (event: KeyboardEvent) => {
      // A menu open inside the panel takes the first Escape.
      if (event.key === "Escape" && !event.defaultPrevented) {
        setControlsOpen(false);
      }
    };
    const wide = window.matchMedia("(min-width: 40rem)");
    const onWide = (event: MediaQueryListEvent) => {
      if (event.matches) setControlsOpen(false);
    };
    document.addEventListener("keydown", onKeyDown);
    wide.addEventListener("change", onWide);
    return () => {
      document.removeEventListener("keydown", onKeyDown);
      wide.removeEventListener("change", onWide);
    };
  }, [controlsOpen]);

  // Not a component: the aside and the drawer must render the same blocks, and
  // splitting it into one would put the rail's props back in a second signature.
  const renderRail = (onDismiss?: () => void) => (
    <>
      <div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
        <RailHead
          version={version}
          downloadCount={downloadCount}
          historyCount={historyCount}
          onDismiss={onDismiss}
          onSettings={onDismiss ? peekSettings : undefined}
        />

        {onDismiss && settingsPeek && !pathname.startsWith("/settings") ? (
          <SettingsPeek />
        ) : (
          railMiddle
        )}
        <div className="mt-auto flex flex-none flex-col">{railFooter}</div>
      </div>
      {update === undefined ? null : (
        <UpdateBlock
          version={update.version}
          url={update.url}
          inApp={upgradeInApp}
          onNavigate={onDismiss}
        />
      )}
      {/* The drawer is the narrow-screen rail; the drawing is too small to read there. */}
      {onDismiss ? null : <NetworkBlock />}
      <ThroughputBlock />
      {!navOpen || onDismiss ? <RailShortcuts onNavigate={onDismiss} /> : null}
      {/* A screen that draws its own header has no panel on a phone, so its sign out is here. */}
      {onDismiss && canSignOut && header !== undefined ? (
        <PhoneSignOut variant="drawer" />
      ) : null}
    </>
  );

  return (
    <div className="flex h-dvh overflow-hidden bg-wv-app text-wv-fg">
      <aside className="hidden min-h-0 w-[236px] flex-none flex-col border-r border-wv-line-strong bg-wv-rail wv-rail:flex">
        {renderRail()}
      </aside>

      {navOpen ? (
        <div className="fixed inset-0 z-40 wv-rail:hidden">
          <div
            className="absolute inset-0 bg-[rgb(0_0_0_/_0.55)]"
            onPointerDown={() => setNavOpen(false)}
          />
          <aside className="absolute inset-y-0 left-0 flex w-[264px] max-w-[86vw] flex-col border-r border-wv-line-strong bg-wv-rail">
            {renderRail(closeNav)}
          </aside>
        </div>
      ) : null}

      <div className="relative flex min-w-0 flex-1 flex-col">
        <button
          type="button"
          onClick={() => {
            setSettingsPeek(false);
            setNavOpen(true);
          }}
          data-testid={testIds.shellOpenNavigation}
          aria-label={t("next.shell.openNavigation")}
          aria-expanded={navOpen}
          className="absolute top-0 left-0 z-20 flex h-14 w-12 cursor-pointer items-center justify-center text-wv-muted hover:text-wv-fg wv-rail:hidden"
        >
          <Icon name="menu" size={17} />
          {update === undefined ? null : (
            // The drawer is where the release notice lives; the dot says there is one to open it for.
            <span
              aria-hidden="true"
              className="absolute top-[17px] right-[11px] size-[7px] bg-wv-accent"
            />
          )}
        </button>

        {/* Below `sm` sign out is in the drawer, not beside the title bar. */}
        <div className="relative flex flex-none">
          <div className="min-w-0 flex-1">
            {header ?? (
              /*
               * The vertical padding stays at every width. `min-h-14` already
               * fixes the resting height, so on a single row the padding changes
               * nothing — it only earns its keep once the controls wrap, where
               * dropping it left the first row flush against the top edge.
               *
               * Below `sm` the title row is the drawer button and the title, and
               * the controls take a full-width row of their own, or wait in the
               * panel when the screen gives one.
               */
              <header className="@container/wv-bar flex min-h-14 flex-none flex-wrap items-center gap-x-4 gap-y-2 border-b border-wv-line-strong bg-wv-chrome py-2 pr-4 pl-4 sm:pr-6 sm:pl-12 wv-rail:pl-6">
                <div className="flex min-w-0 items-baseline gap-[10px] max-sm:h-10 max-sm:w-full max-sm:items-center max-sm:pl-8">
                  <h1 className="flex-none font-wv-title text-[15px] font-semibold tracking-[-0.01em] max-sm:min-w-0 max-sm:flex-initial max-sm:truncate">
                    {title}
                  </h1>
                  {titleTag}
                  {note === undefined ? null : (
                    <span className="hidden truncate font-wv-mono text-[11.5px] text-wv-muted sm:inline">
                      {note}
                    </span>
                  )}
                  {(controls !== undefined && controlsFlyout) || canSignOut ? (
                    <button
                      type="button"
                      onClick={() => setControlsOpen(true)}
                      aria-label={t("next.common.moreActions")}
                      title={t("next.common.moreActions")}
                      aria-expanded={controlsOpen}
                      className={cn(
                        "relative -mr-2 ml-auto flex size-11 flex-none cursor-pointer items-center justify-center hover:text-wv-fg sm:hidden",
                        controlsFlyout?.flag === "warn"
                          ? "text-wv-warn"
                          : "text-wv-muted",
                      )}
                    >
                      <Icon name="moreActions" size={20} />
                      {controlsFlyout?.flag === undefined ? null : (
                        <span
                          aria-hidden="true"
                          className={cn(
                            "absolute top-[10px] right-[12px] size-[6px]",
                            controlsFlyout?.flag === "warn"
                              ? "bg-wv-warn"
                              : "bg-wv-accent",
                          )}
                        />
                      )}
                    </button>
                  ) : null}
                </div>
                {controls === undefined ? null : (
                  <div
                    className={cn(
                      "flex w-full min-w-0 flex-wrap items-center justify-start gap-x-[10px] gap-y-2 sm:ml-auto sm:w-auto sm:justify-end",
                      controlsFlyout && "max-sm:hidden",
                    )}
                  >
                    {controls}
                  </div>
                )}
              </header>
            )}
          </div>
          {canSignOut ? <SignOutControl /> : null}
        </div>

        {controlsOpen ? (
          <div className="fixed inset-0 z-40 sm:hidden">
            <div
              className="absolute inset-0 bg-[rgb(0_0_0_/_0.55)]"
              onPointerDown={() => setControlsOpen(false)}
            />
            <aside
              aria-label={t("next.common.moreActions")}
              className="wv-sheet-right absolute inset-y-0 right-0 flex w-[340px] max-w-[88vw] flex-col border-l border-wv-line-strong bg-wv-chrome"
            >
              <div className="flex h-14 flex-none items-center justify-between border-b border-wv-line-strong pr-1 pl-5">
                <span className="font-wv-title text-[17px] font-semibold tracking-[-0.01em]">
                  {title}
                </span>
                <button
                  type="button"
                  onClick={() => setControlsOpen(false)}
                  aria-label={t("next.networking.close")}
                  className="flex size-12 cursor-pointer items-center justify-center text-wv-muted hover:text-wv-fg"
                >
                  <Icon name="close" size={20} />
                </button>
              </div>
              <div className="flex min-h-0 flex-1 flex-col">
                {controlsFlyout?.content(closeControls)}
              </div>
              {canSignOut ? (
                <div className="flex-none border-t border-wv-line-strong px-5 pt-4 pb-[max(1rem,env(safe-area-inset-bottom))]">
                  <PhoneSignOut variant="panel" />
                </div>
              ) : null}
            </aside>
          </div>
        ) : null}

        {beforeContent}

        <main className={cn("flex min-h-0 flex-1", contentClassName)}>
          {children}
        </main>

        {afterContent}

        <footer
          data-testid={testIds.shellFooter}
          className="flex h-[34px] flex-none items-center gap-3 border-t border-wv-line-strong bg-wv-chrome px-4 font-wv-mono text-[11px] text-wv-muted sm:gap-4 sm:px-6"
        >
          <span
            data-testid={testIds.shellConnection}
            className="flex flex-none items-center gap-[7px] whitespace-nowrap"
          >
            <span
              aria-hidden="true"
              data-testid={testIds.shellConnectionState(connectionState)}
              className={cn(
                "size-1.5 flex-none",
                connection.isDisconnected ? "bg-wv-warn" : "bg-wv-accent",
              )}
            />
            {t(CONNECTION_LABEL[connectionState])}
          </span>
          {statusNote === undefined ? null : (
            // The note is the first thing to go: on a phone the connection chip
            // and the right-hand figure are the two that have to survive.
            <>
              <span
                aria-hidden="true"
                className="hidden flex-none text-wv-inert md:inline"
              >
                |
              </span>
              <span className="hidden min-w-0 truncate whitespace-nowrap md:inline">
                {statusNote}
              </span>
            </>
          )}
          {statusRight === undefined ? null : (
            <span
              data-testid={testIds.shellStatus}
              className="ml-auto truncate whitespace-nowrap text-right"
            >
              {statusRight}
            </span>
          )}
        </footer>
      </div>
    </div>
  );
}

/**
 * The brand row and the screen links, the part of the rail every screen shares.
 * A screen renders its shell again each time its own figures move, several
 * times a second on Downloads; these change only with a count or the version.
 */
const RailHead = memo(function RailHead({
  version,
  downloadCount,
  historyCount,
  onDismiss,
  onSettings,
}: {
  version: string;
  downloadCount: number;
  historyCount: number;
  onDismiss?: () => void;
  /** Given in the drawer: Settings shows its panels there instead of leaving. */
  onSettings?: () => void;
}) {
  const t = useTranslate();
  const torrents = useTorrentsShown();
  const crossSeeding = useCrossSeedingOn();
  const browsing = useI2pBrowsingListed();
  const browsingTo = useI2pBrowsingTo();
  const { pathname } = useLocation();
  const marked = (entry: NavEntry, isActive: boolean) =>
    entry.under === undefined ? isActive : pathname.startsWith(entry.under);

  // The prototypes each wire up only their own screens, so their rails show
  // different subsets. In the product the list is always whole — otherwise
  // Monitoring is unreachable from Downloads.
  const nav: NavEntry[] = [
    {
      to: "/",
      label: t("next.nav.downloads"),
      icon: "downloads",
      count: downloadCount,
      end: false,
    },
    { to: "/upload", label: t("next.nav.upload"), icon: "post" },
    {
      to: "/history",
      label: t("next.nav.history"),
      icon: "history",
      count: historyCount,
    },
    { to: "/monitoring", label: t("next.nav.monitoring"), icon: "monitoring" },
    { to: "/system-info", label: t("next.nav.systemInfo"), icon: "systemInfo" },
    ...(torrents && crossSeeding
      ? [
          {
            to: "/cross-seeds",
            label: t("next.nav.crossSeeds"),
            icon: "compare" as const,
          },
        ]
      : []),
    ...(browsing
      ? [
          {
            to: browsingTo,
            under: "/i2p-browsing",
            label: t("next.nav.i2pBrowsing"),
            icon: "egress" as const,
          },
        ]
      : []),
    { to: "/logs", label: t("next.nav.logs"), icon: "logs" },
    {
      to: "/tools/analyzer",
      label: t("next.nav.analyzer"),
      icon: "inspectFile",
    },
    { to: "/settings", label: t("nav.settings"), icon: "settings" },
  ];
  const linkClass = (isActive: boolean) =>
    cn(
      "flex h-8 items-center gap-[10px] px-[10px] text-[13.5px] hover:bg-wv-nav-hover",
      isActive ? "bg-wv-nav-active font-medium text-wv-strong" : "text-wv-fg",
    );

  return (
    <>
      <div className="flex h-14 flex-none items-center gap-[9px] border-b border-wv-line-strong px-[18px]">
        <BrandLockup className="h-[16px] w-auto flex-none" />
        <span className="ml-auto font-wv-mono text-[10px] text-wv-faint">
          {version || "—"}
        </span>
        {onDismiss === undefined ? null : (
          <button
            type="button"
            onClick={onDismiss}
            aria-label={t("next.shell.closeNavigation")}
            className="-mr-[7px] flex size-7 flex-none cursor-pointer items-center justify-center text-[15px] text-wv-muted hover:text-wv-fg"
          >
            <Icon name="close" size={16} />
          </button>
        )}
      </div>

      <nav
        data-testid={testIds.shellNav}
        className="flex flex-col gap-0.5 px-[10px] py-[14px]"
      >
        {nav.map((entry) => (
          <NavLink
            key={entry.to}
            data-testid={testIds.navLink(entry.icon)}
            to={entry.to}
            end={entry.to === "/"}
            onClick={(event) => {
              if (onSettings && entry.to === "/settings") {
                event.preventDefault();
                onSettings();
              }
            }}
            className={({ isActive }) => linkClass(marked(entry, isActive))}
          >
            {({ isActive }) => (
              <>
                <span
                  aria-hidden="true"
                  className={cn(
                    "h-[14px] w-[3px] flex-none",
                    marked(entry, isActive) && "bg-wv-accent",
                  )}
                />
                <Icon
                  name={entry.icon}
                  size={16}
                  className={cn(
                    "-ml-[1px] flex-none",
                    marked(entry, isActive)
                      ? "text-wv-accent"
                      : "text-wv-faint",
                  )}
                />
                <span className="truncate">{entry.label}</span>
                {entry.count === undefined ? null : (
                  <span className="ml-auto font-wv-mono text-[11px] text-wv-faint">
                    {entry.count}
                  </span>
                )}
              </>
            )}
          </NavLink>
        ))}
        {/* Inside the Android app: the app's own screen for the server on this device. */}
        {androidApp() === null ? null : (
          <button
            type="button"
            data-testid={testIds.navLink("thisDevice")}
            onClick={() => {
              onDismiss?.();
              openAndroidDevice();
            }}
            className={cn(linkClass(false), "cursor-pointer text-left")}
          >
            <span aria-hidden="true" className="h-[14px] w-[3px] flex-none" />
            <Icon
              name="providers"
              size={16}
              className="-ml-[1px] flex-none text-wv-faint"
            />
            <span className="truncate">{t("next.nav.thisDevice")}</span>
          </button>
        )}
      </nav>
    </>
  );
});

/** The settings panels, listed in the phone drawer when Settings is tapped. */
function SettingsPeek() {
  const t = useTranslate();
  const torrents = useTorrentsState();
  const scripts = useScriptsOffered();
  const crossSeeds = useCrossSeedInBuild();
  const rssFeeds = useRssInBuild();
  const serverCount = useNextDataSelector((data) => data.providers.length);
  const items = useMemo(
    () =>
      settingsRail(
        t,
        serverCount,
        panelsHere(PANEL_ENTRIES, {
          torrents: torrentsAvailable(torrents),
          scripts,
          crossSeeds,
          rssFeeds,
        }),
      ),
    [t, crossSeeds, rssFeeds, scripts, serverCount, torrents],
  );
  return (
    <PanelListBlock
      eyebrow={t("nav.settings")}
      items={items}
      testId={settingsIds.nav}
    />
  );
}

/**
 * Sign out on a phone, where the title bar has no room to keep it clear of
 * other controls: a full-width row in the right-hand panel, or the drawer's
 * last row on a screen that draws its own header.
 */
function PhoneSignOut({ variant }: { variant: "panel" | "drawer" }) {
  const t = useTranslate();
  const { busy, failed, run } = useSignOut();
  return (
    <div
      className={cn(
        "flex flex-none flex-col",
        variant === "drawer" ? "border-t border-wv-line-strong" : "gap-2",
      )}
    >
      {failed ? (
        <span
          role="alert"
          className={cn(
            "font-wv-mono text-[11px] text-wv-error",
            variant === "drawer" && "px-5 pt-3",
          )}
        >
          {t("next.shell.signOutFailed")}
        </span>
      ) : null}
      <button
        type="button"
        data-testid={testIds.shellSignOut}
        disabled={busy}
        onClick={run}
        className={cn(
          "flex h-12 items-center gap-3 font-medium",
          variant === "drawer"
            ? "px-5 text-[14px]"
            : "w-full border border-wv-error/60 bg-wv-danger-bg px-4 text-[15px]",
          busy
            ? "cursor-default text-wv-disabled"
            : "cursor-pointer text-wv-error-text hover:bg-wv-danger-bg",
        )}
      >
        <Icon name="signOut" size={16} className="flex-none" />
        {t("next.shell.signOut")}
      </button>
    </div>
  );
}

/**
 * Sign out, beside the title bar rather than inside it, so a screen that draws
 * its own header keeps it too. It stretches to the header's height to carry the
 * same bottom rule, and centres on the header's first row once the header's
 * controls wrap onto a second.
 */
function SignOutControl() {
  const t = useTranslate();
  const { busy, failed, run } = useSignOut();
  const label = t("next.shell.signOut");
  return (
    <div className="flex flex-none flex-col border-b border-wv-line-strong bg-wv-chrome pr-6 max-sm:hidden">
      <div className="flex max-h-14 flex-1 items-center gap-3">
        <span aria-hidden="true" className="h-5 w-px bg-wv-line-strong" />
        {failed ? (
          <span
            role="alert"
            className="font-wv-mono text-[11px] whitespace-nowrap text-wv-error"
          >
            {t("next.shell.signOutFailed")}
          </span>
        ) : null}
        <button
          type="button"
          title={label}
          aria-label={label}
          data-testid={testIds.shellSignOut}
          disabled={busy}
          onClick={run}
          className={cn(
            "flex h-8 items-center justify-center gap-[7px] border !border-wv-error bg-wv-danger-bg px-3 text-[12.5px] font-medium whitespace-nowrap",
            busy
              ? "cursor-default text-wv-disabled"
              : "cursor-pointer text-wv-error-text hover:!border-wv-error-text hover:bg-wv-danger-bg-hover",
          )}
        >
          <Icon name="signOut" size={13} className="flex-none" />
          <span>{label}</span>
        </button>
      </div>
    </div>
  );
}

/**
 * A newer weaver release, as the rail's loudest block.
 *
 * It sits pinned beside Throughput rather than inside the part that scrolls,
 * so it is on screen on every page for as long as the release is newer, and it
 * takes the accent ground and the ping — the same treatment as the one other
 * control the rail insists on — because an update is easy to miss and cheap to
 * act on.
 *
 * An installation that upgrades itself is taken to System Info's installer;
 * one something else manages (a container, a package manager) gets the release
 * page on GitHub, since the upgrade has to happen there.
 */
export const UpdateBlock = memo(function UpdateBlock({
  version,
  url,
  inApp,
  onNavigate,
}: {
  version: string;
  url: string;
  inApp: boolean;
  onNavigate?: () => void;
}) {
  const t = useTranslate();
  const className =
    "wv-ping flex items-center gap-3 bg-wv-accent px-[12px] py-[11px] text-wv-on-accent hover:bg-wv-accent-hover";
  const content = (
    <>
      <Icon name="update" size={22} className="flex-none" />
      <span className="flex min-w-0 flex-col gap-[3px]">
        <span className="text-[13.5px] leading-none font-semibold tracking-[-0.005em]">
          {t("next.shell.updateAvailable")}
        </span>
        <span className="truncate font-wv-mono text-[11px] leading-none">
          {t("next.shell.updateVersion", { version })}
        </span>
      </span>
      {inApp ? null : (
        <Icon name="external" size={15} className="ml-auto flex-none" />
      )}
    </>
  );
  return (
    <div className="flex-none border-t border-wv-line-strong px-[10px] py-[10px]">
      {inApp ? (
        <NavLink
          to="/system-info"
          onClick={onNavigate}
          aria-label={t("update.newVersionAria", { version })}
          className={className}
        >
          {content}
        </NavLink>
      ) : (
        <a
          href={url}
          target="_blank"
          rel="noreferrer noopener"
          aria-label={t("update.newVersionAria", { version })}
          className={className}
        >
          {content}
        </a>
      )}
    </div>
  );
});

/**
 * The speeds, with the speed limit a click away. A limit in force turns the
 * button amber and adds a line under the figures, so a slow queue that is only
 * doing as it was told says so.
 *
 * Without torrents it is the one download speed and its peak. While they are
 * switched on it is a line for Usenet and one for torrents, each with what it
 * downloads and what it uploads.
 */
const ThroughputBlock = memo(function ThroughputBlock() {
  const t = useTranslate();
  const { speed, peakSpeed, isPaused, torrentDownSpeed, torrentUpSpeed } =
    useNextData(
      "speed",
      "peakSpeed",
      "isPaused",
      "torrentDownSpeed",
      "torrentUpSpeed",
    );
  // The torrent rates only while torrents are switched on, not for jobs left after.
  const torrentsShown = useTorrentsEnabled();
  const { inForce, bySchedule } = useSpeedLimitInForce();
  const { openDialog, dialog } = useSpeedLimitDialog();
  // Held, nothing moves: 0 at once, not once the daemon's rate window drains.
  const usenet = isPaused ? 0 : speed;
  const now = splitSpeed(usenet);
  const peak = splitSpeed(peakSpeed);
  const limit = splitSpeed(inForce ?? 0);
  const title = bySchedule
    ? t("next.speedLimit.bySchedule")
    : t("next.speedLimit.buttonTitle");
  const limitLine =
    inForce !== null ? (
      <div
        className={cn(
          "font-wv-mono text-[11px] text-wv-warn",
          torrentsShown ? null : "-mt-[4px]",
        )}
      >
        {t(bySchedule ? "next.shell.scheduledLimit" : "next.shell.limit", {
          value: limit.value,
          unit: limit.unit,
        })}
      </div>
    ) : null;
  const button = (
    <button
      type="button"
      onClick={openDialog}
      title={title}
      aria-label={title}
      className={cn(
        "flex size-9 flex-none cursor-pointer items-center justify-center border bg-wv-button hover:bg-wv-button-hover",
        inForce !== null
          ? "border-wv-warn/60 text-wv-warn hover:border-wv-warn"
          : "border-wv-control text-wv-fg hover:border-wv-control-hover",
      )}
    >
      <Icon name="bandwidth" size={16} />
    </button>
  );
  if (torrentsShown) {
    return (
      <RailBlock>
        <div className="flex items-center justify-between gap-3">
          <Eyebrow tone="rail">{t("next.shell.throughput")}</Eyebrow>
          {button}
        </div>
        <dl
          className="m-0 grid grid-cols-[auto_1fr_auto] items-baseline gap-x-[10px] gap-y-[6px]"
          data-testid={testIds.shellThroughputRates}
        >
          <RailRates
            label={t("next.protocol.usenet")}
            down={{ rate: usenet, title: t("next.shell.usenetDown") }}
          />
          <RailRates
            label={t("next.protocol.torrent")}
            down={{
              rate: torrentDownSpeed,
              title: t("next.shell.torrentDown"),
            }}
            up={{ rate: torrentUpSpeed, title: t("next.shell.torrentUp") }}
          />
        </dl>
        {limitLine}
        {dialog}
      </RailBlock>
    );
  }
  return (
    <RailBlock>
      <div className="flex items-center justify-between gap-3">
        <div className="flex min-w-0 flex-col gap-[7px]">
          <Eyebrow tone="rail">{t("next.shell.throughput")}</Eyebrow>
          <RailMetric
            value={now.value}
            unit={now.unit}
            note={
              peakSpeed > 0
                ? t("next.shell.peak", { value: peak.value, unit: peak.unit })
                : t("next.shell.noTraffic")
            }
          />
          {limitLine}
        </div>
        {button}
      </div>
      {dialog}
    </RailBlock>
  );
});

/**
 * The live connection flow of every route, drawn small above the speeds and
 * full size once picked, as a job's network panel draws its own. A reader who
 * may not see the networking settings gets no block.
 */
export const NetworkBlock = memo(function NetworkBlock() {
  const workspace = useNetworkingWorkspace("overview");
  const { data, error, flow, consumers, message, failed } = workspace;
  const flowDns = useFlowDns(!data);
  const [editing, setEditing] = useState<FlowTarget | null>(null);
  if (error || !data || consumers.length === 0) {
    return null;
  }
  return (
    // No label and no padding: the drawing is the whole block. It grows with
    // the servers and routes drawn, so it is held to a share of the rail and
    // cut off below that: the screen links above it keep their room, and
    // picking the drawing still shows all of it. Its height is known once the
    // drawing's code is here, so the frame waits for it too.
    <Suspense fallback={null}>
      <div className="flex max-h-[30%] flex-none flex-col overflow-hidden border-t border-wv-line-strong">
        <FlowPreview
          workspace={{ ...workspace, data }}
          dns={flowDns}
          flow={flow}
          consumers={consumers}
          editing={editing}
          onEdit={setEditing}
          proxyEditor={(id, onClose, onChanged) => (
            <Suspense key={id} fallback={null}>
              <ProxyEditorFor id={id} onClose={onClose} onChanged={onChanged} />
            </Suspense>
          )}
          className="min-w-0 cursor-zoom-in hover:bg-wv-cell-hover"
        />
        {/* An edit made from the drawing that the daemon refused; a saved one says nothing here. */}
        {failed && message !== null ? (
          <div className="px-5 pb-2 font-wv-mono text-[11px] text-wv-warn">
            {message}
          </div>
        ) : null}
      </div>
    </Suspense>
  );
});

/**
 * One class's rates on a line: what it downloads, then what it uploads. Each
 * counter keeps three places and a fixed width, so the columns hold still as the
 * figures change. Usenet uploads nothing, so its upload column is a dash.
 */
function RailRates({
  label,
  down,
  up,
}: {
  label: string;
  down: { rate: number; title: string };
  up?: { rate: number; title: string };
}) {
  return (
    <>
      <dt className="whitespace-nowrap font-wv-mono text-[10.5px] text-wv-muted">
        {label}
      </dt>
      <RateCounter as="dd" arrow="down" {...down} />
      {up ? (
        <RateCounter as="dd" arrow="up" {...up} />
      ) : (
        <dd
          className="m-0 text-right font-wv-mono text-[11px] text-wv-faint"
          aria-hidden
        >
          —
        </dd>
      )}
    </>
  );
}

/**
 * A rail block: the bordered, padded unit the rail is built from.
 *
 * `position="middle"` is the contextual block between the nav and the footer
 * (categories, settings panels, attention); `position="footer"` is one of the
 * bottom-pinned blocks, which carry a top border.
 */
export function RailBlock({
  eyebrow,
  position = "footer",
  className,
  children,
}: {
  eyebrow?: string;
  position?: "middle" | "footer";
  className?: string;
  children: ReactNode;
}) {
  return (
    <div
      className={cn(
        "flex flex-none flex-col",
        position === "footer"
          ? "gap-[7px] border-t border-wv-line-strong px-5 py-[18px]"
          : "gap-[10px] px-5 pt-2 pb-4",
        className,
      )}
    >
      {eyebrow ? <Eyebrow tone="rail">{eyebrow}</Eyebrow> : null}
      {children}
    </div>
  );
}

/** The rail's 25px metric: big value, small unit, mono note. */
export function RailMetric({
  value,
  unit,
  note,
  valueClassName,
}: {
  value: ReactNode;
  unit?: ReactNode;
  note?: ReactNode;
  valueClassName?: string;
}) {
  return (
    <>
      <div className="flex items-baseline gap-1.5">
        <span
          className={cn(
            "text-[25px] font-semibold leading-none tracking-[-0.02em]",
            valueClassName ?? "text-wv-fg",
          )}
        >
          {value}
        </span>
        {unit === undefined ? null : (
          <span className="text-[12px] text-wv-muted">{unit}</span>
        )}
      </div>
      {note === undefined ? null : (
        <div className="font-wv-mono text-[11px] text-wv-muted">{note}</div>
      )}
    </>
  );
}
