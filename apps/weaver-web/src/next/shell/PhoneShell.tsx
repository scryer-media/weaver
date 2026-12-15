// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  createContext,
  memo,
  useCallback,
  useContext,
  useLayoutEffect,
  useRef,
  useState,
  type ReactNode,
} from "react";
import { NavLink, useLocation, useNavigate } from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
import { cn } from "@/lib/utils";
import { testIds } from "@/next/testids";
import { useNextData } from "../data/next-data";
import { Dialog } from "../components/Dialog";
import { Icon, type IconName } from "../components/icons";

/**
 * The chrome of a phone-width screen: a compact top bar, the content, and on
 * the four top-level screens a bottom bar. What the wide layout keeps in the
 * rail and the title bar's controls waits behind the top bar's overflow
 * button, in a bottom sheet. The connection state shows only while the page
 * has lost the server, as a slim bar under the top bar.
 *
 * The top bar and the bottom bar take the chrome ground, the colour the
 * Android app paints behind its status and navigation bars, so the page's
 * edges meet the system's.
 */

export interface PhoneShellProps {
  title?: string;
  titleTag?: ReactNode;
  /** Shown in a row under the top bar unless `controlsFlyout` takes them into the sheet. */
  controls?: ReactNode;
  /** The wide title bar, drawn as it is when the screen gives no `phoneBar`. */
  header?: ReactNode;
  controlsFlyout?: {
    flag?: "warn" | "accent";
    content: (close: () => void) => ReactNode;
  };
  /** Replaces the default top bar: Downloads, a job, a settings panel. */
  phoneBar?: ReactNode;
  railMiddle?: ReactNode;
  railFooter?: ReactNode;
  beforeContent?: ReactNode;
  afterContent?: ReactNode;
  statusNote?: ReactNode;
  /** Told apart reports with the same words: a new one shows again. */
  statusNoteId?: number;
  statusRight?: ReactNode;
  contentClassName?: string;
  children: ReactNode;
}

interface PhoneShellState {
  /** Opens the overflow sheet; null when the screen gives it nothing to hold. */
  openOverflow: (() => void) | null;
  /** The overflow button's flag, so a custom top bar draws it the same way. */
  flag?: "warn" | "accent";
}

const PhoneShellContext = createContext<PhoneShellState>({
  openOverflow: null,
});

/** The overflow sheet's opener, for a screen that draws its own top bar. */
export function usePhoneShell(): PhoneShellState {
  return useContext(PhoneShellContext);
}

const TOP_LEVEL = ["/", "/history", "/monitoring", "/more"];

/** Whether a path is one of the bottom bar's four destinations. */
export function isTopLevel(pathname: string): boolean {
  return TOP_LEVEL.some((root) =>
    root === "/" || root === "/more"
      ? pathname === root
      : pathname.startsWith(root),
  );
}

/** Where Back goes from a screen reached without history inside the app. */
function parentOf(pathname: string): string {
  if (pathname.startsWith("/jobs/")) return "/";
  if (/^\/upload\/./.test(pathname)) return "/upload";
  const group = /^\/settings\/(networking|scripts)\//.exec(pathname);
  if (group) return `/more/${group[1]}`;
  return "/more";
}

/** Back: the previous screen in the app, or the screen's parent when there is none. */
export function usePhoneBack(): () => void {
  const navigate = useNavigate();
  const location = useLocation();
  return useCallback(() => {
    if (location.key !== "default") {
      void navigate(-1);
    } else {
      void navigate(parentOf(location.pathname), { replace: true });
    }
  }, [location.key, location.pathname, navigate]);
}

export function PhoneShell({
  title,
  titleTag,
  controls,
  header,
  controlsFlyout,
  phoneBar,
  railMiddle,
  railFooter,
  beforeContent,
  afterContent,
  statusNote,
  statusNoteId,
  contentClassName,
  children,
}: PhoneShellProps) {
  const t = useTranslate();
  const { pathname } = useLocation();
  const [overflowOpen, setOverflowOpen] = useState(false);
  const closeOverflow = useCallback(() => setOverflowOpen(false), []);
  const hasOverflow =
    controlsFlyout !== undefined ||
    railMiddle !== undefined ||
    railFooter !== undefined;
  const openOverflow = useCallback(() => setOverflowOpen(true), []);
  const topLevel = isTopLevel(pathname);
  const state: PhoneShellState = {
    openOverflow: hasOverflow ? openOverflow : null,
    flag: controlsFlyout?.flag,
  };

  return (
    <PhoneShellContext value={state}>
      <div className="flex h-dvh flex-col overflow-hidden bg-wv-app text-wv-fg">
        {phoneBar ?? header ?? (
          <PhoneTopBar
            title={title}
            titleTag={titleTag}
            back={!topLevel}
            large={topLevel}
          />
        )}
        {controls === undefined || controlsFlyout !== undefined ? null : (
          <div className="flex flex-none flex-wrap items-center gap-2 bg-wv-chrome px-4 pb-3">
            {controls}
          </div>
        )}
        <ConnectionBar />
        {beforeContent}
        <main className={cn("relative flex min-h-0 flex-1", contentClassName)}>
          {children}
          <Snackbar note={statusNote} noteId={statusNoteId} />
        </main>
        {afterContent}
        {topLevel ? <BottomNav /> : <BottomInset />}
        {hasOverflow ? (
          <Dialog
            open={overflowOpen}
            title={title ?? t("next.common.moreActions")}
            onDismiss={closeOverflow}
            testId={testIds.shellOverflow}
          >
            <div className="flex flex-col pb-2">
              {controlsFlyout?.content(closeOverflow)}
              {railMiddle === undefined && railFooter === undefined ? null : (
                <div className="flex flex-col py-2 [&_a]:min-h-11 [&_button]:min-h-11">
                  {railMiddle}
                  {railFooter}
                </div>
              )}
            </div>
          </Dialog>
        ) : null}
      </div>
    </PhoneShellContext>
  );
}

/**
 * The screen's last report, such as an action the server refused, floating
 * over the foot of the content until it is dismissed or replaced.
 */
/**
 * The page's last report, over the foot of the screen until dismissed. A
 * dismissal holds for that one report: the same words reported again, told
 * by a new `noteId` or after a gap with no report, show again.
 */
function Snackbar({ note, noteId }: { note: ReactNode; noteId?: number }) {
  const t = useTranslate();
  const [dismissed, setDismissed] = useState<{
    note: ReactNode;
    id: number | undefined;
  } | null>(null);
  const empty = note === undefined || note === null || note === "";
  if (empty && dismissed !== null) setDismissed(null);
  if (
    empty ||
    (dismissed !== null && dismissed.note === note && dismissed.id === noteId)
  )
    return null;
  return (
    <div
      role="status"
      data-testid={testIds.shellSnackbar}
      className="absolute inset-x-3 bottom-3 z-20 flex min-h-[52px] items-center gap-2 rounded-wv-control bg-wv-fg py-1 pr-1 pl-4 text-[14px] leading-5 text-wv-app shadow-wv-float"
    >
      <span className="min-w-0 flex-1 [overflow-wrap:anywhere]">{note}</span>
      <button
        type="button"
        aria-label={t("next.networking.close")}
        onClick={() => setDismissed({ note, id: noteId })}
        className="flex size-11 flex-none cursor-pointer items-center justify-center rounded-wv-control"
      >
        <Icon name="close" size={18} />
      </button>
    </div>
  );
}

/**
 * The compact top bar: a Back arrow on a screen below the top level, the
 * title, the screen's own actions, and the overflow button.
 */
export function PhoneTopBar({
  title,
  titleTag,
  back = false,
  large = false,
  actions,
  overflow = true,
  className,
  children,
}: {
  title?: ReactNode;
  titleTag?: ReactNode;
  back?: boolean;
  /** A top-level screen's title, at the larger size. */
  large?: boolean;
  actions?: ReactNode;
  /** Whether the screen's overflow button closes the bar; a selection has its own. */
  overflow?: boolean;
  className?: string;
  /** Replaces the title: Downloads' speed, a selection count. */
  children?: ReactNode;
}) {
  return (
    <header
      className={cn(
        "flex min-h-[60px] flex-none items-center bg-wv-chrome pt-[env(safe-area-inset-top)] pr-1",
        back ? "pl-1" : "pl-4",
        className,
      )}
    >
      {back ? <PhoneBackButton /> : null}
      {children ?? (
        <div className="flex min-w-0 flex-1 items-center gap-[10px]">
          <h1
            className={cn(
              "min-w-0 truncate font-wv-title font-semibold tracking-[-0.02em]",
              large
                ? "text-[24px] leading-[30px]"
                : "ml-1 text-[20px] leading-[26px]",
            )}
          >
            {title}
          </h1>
          {titleTag}
        </div>
      )}
      <div className="ml-auto flex flex-none items-center">
        {actions}
        {overflow ? <PhoneOverflowButton /> : null}
      </div>
    </header>
  );
}

/** Back to the previous screen, or the screen's parent. */
export function PhoneBackButton() {
  const t = useTranslate();
  const back = usePhoneBack();
  return (
    <PhoneIconButton
      icon="back"
      label={t("next.firstRun.back")}
      onClick={back}
      testId={testIds.shellBack}
    />
  );
}

/** The overflow button; nothing when the screen has nothing behind it. */
export function PhoneOverflowButton() {
  const t = useTranslate();
  const { openOverflow, flag } = usePhoneShell();
  if (openOverflow === null) return null;
  return (
    <PhoneIconButton
      icon="moreActions"
      label={t("next.common.moreActions")}
      onClick={openOverflow}
      testId={testIds.shellOverflowOpen}
      flag={flag}
    />
  );
}

/** A 48px icon button for a phone's bars. */
export function PhoneIconButton({
  icon,
  label,
  onClick,
  tone = "fg",
  flag,
  disabled = false,
  testId,
  ...rest
}: {
  icon: IconName;
  label: string;
  onClick: () => void;
  tone?: "fg" | "muted" | "danger" | "warn";
  flag?: "warn" | "accent";
  disabled?: boolean;
  testId?: string;
  "aria-haspopup"?: "menu";
  "aria-expanded"?: boolean;
  "data-wv-menu-trigger"?: string;
}) {
  return (
    <button
      type="button"
      onClick={onClick}
      aria-label={label}
      title={label}
      disabled={disabled}
      data-testid={testId}
      {...rest}
      className={cn(
        "relative flex size-12 flex-none cursor-pointer items-center justify-center rounded-wv-control disabled:cursor-default disabled:text-wv-disabled",
        tone === "danger"
          ? "text-wv-error"
          : tone === "warn" || flag === "warn"
            ? "text-wv-warn"
            : tone === "muted"
              ? "text-wv-muted"
              : "text-wv-fg",
      )}
    >
      <Icon name={icon} size={22} />
      {flag === undefined ? null : (
        <span
          aria-hidden="true"
          className={cn(
            "absolute top-[11px] right-[11px] size-[7px]",
            flag === "warn" ? "bg-wv-warn" : "bg-wv-accent",
          )}
        />
      )}
    </button>
  );
}

/**
 * The connection state, only while the page has lost the server: a slim bar
 * under the top bar. The elements carry the same test IDs as the wide
 * layout's footer, which shows the state at all times.
 */
const ConnectionBar = memo(function ConnectionBar() {
  const t = useTranslate();
  const { connection } = useNextData("connection");
  const state = connection.isDisconnected
    ? connection.isPolling
      ? "polling"
      : "reconnecting"
    : "connected";
  return (
    <footer
      data-testid={testIds.shellFooter}
      role="status"
      className={cn(
        "flex h-8 flex-none items-center bg-wv-warn px-4 font-wv-mono text-[12px] text-wv-on-warn",
        state === "connected" && "hidden",
      )}
    >
      <span
        data-testid={testIds.shellConnection}
        className="flex min-w-0 items-center gap-2 truncate"
      >
        <span
          aria-hidden="true"
          data-testid={testIds.shellConnectionState(state)}
          className="size-1.5 flex-none bg-current"
        />
        {state === "polling"
          ? t("next.shell.reconnectingPolling")
          : state === "reconnecting"
            ? t("next.shell.reconnecting")
            : t("next.shell.connected")}
      </span>
    </footer>
  );
});

/** The bottom safe area on a screen without the bottom bar. */
function BottomInset() {
  return (
    <div className="h-[env(safe-area-inset-bottom)] flex-none bg-wv-app" />
  );
}

interface Destination {
  to: string;
  label: string;
  icon: IconName;
  end?: boolean;
  testId: string;
}

/** The four top-level destinations. */
const BottomNav = memo(function BottomNav() {
  const t = useTranslate();
  const { update } = useNextData("update");
  const destinations: Destination[] = [
    {
      to: "/",
      label: t("next.nav.downloads"),
      icon: "downloads",
      end: true,
      testId: testIds.bottomNav("downloads"),
    },
    {
      to: "/history",
      label: t("next.nav.history"),
      icon: "history",
      testId: testIds.bottomNav("history"),
    },
    {
      to: "/monitoring",
      label: t("next.nav.monitoring"),
      icon: "monitoring",
      testId: testIds.bottomNav("monitoring"),
    },
    {
      to: "/more",
      label: t("next.nav.more"),
      icon: "more",
      testId: testIds.bottomNav("more"),
    },
  ];
  return (
    <nav
      aria-label={t("next.shell.mainNavigation")}
      data-testid={testIds.bottomNavBar}
      className="flex flex-none border-t border-wv-hairline bg-wv-chrome pb-[env(safe-area-inset-bottom)]"
    >
      {destinations.map((entry) => (
        <NavLink
          key={entry.to}
          to={entry.to}
          end={entry.end}
          data-testid={entry.testId}
          className={({ isActive }) =>
            cn(
              "relative flex h-[72px] min-w-0 flex-1 flex-col items-center justify-center gap-1 text-[12px] leading-4",
              isActive ? "font-medium text-wv-fg" : "text-wv-muted",
            )
          }
        >
          {({ isActive }) => (
            <>
              <span
                className={cn(
                  "relative flex h-8 w-16 items-center justify-center rounded-wv-segment",
                  isActive && "bg-wv-chosen",
                )}
              >
                <Icon
                  name={entry.icon}
                  size={22}
                  className={isActive ? "text-wv-accent" : undefined}
                />
                {entry.to === "/more" && update !== undefined ? (
                  // A newer release waits on the More screen.
                  <span
                    aria-hidden="true"
                    className="absolute top-[3px] right-[18px] size-[7px] bg-wv-accent"
                  />
                ) : null}
              </span>
              <span className="max-w-full truncate px-1">{entry.label}</span>
            </>
          )}
        </NavLink>
      ))}
    </nav>
  );
});

/**
 * The selection bar's title. The count is never cut: where the words do not
 * fit, the number stands alone, and the heading keeps the words as its name.
 */
export function PhoneSelectedCount({
  label,
  count,
}: {
  label: string;
  count: number;
}) {
  const box = useRef<HTMLDivElement>(null);
  const words = useRef<HTMLSpanElement>(null);
  const [fits, setFits] = useState(true);
  useLayoutEffect(() => {
    const outer = box.current;
    const inner = words.current;
    if (outer === null || inner === null) return;
    const measure = () => setFits(inner.scrollWidth <= outer.clientWidth);
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(outer);
    return () => observer.disconnect();
  }, [label]);
  return (
    <div ref={box} className="relative min-w-0 flex-1 overflow-hidden">
      <h1
        aria-label={label}
        className="m-0 font-wv-title text-[20px] leading-[26px] font-semibold whitespace-nowrap"
      >
        <span
          ref={words}
          aria-hidden="true"
          className={cn("inline-block", !fits && "invisible absolute")}
        >
          {label}
        </span>
        {fits ? null : (
          <span aria-hidden="true" className="tabular-nums">
            {count}
          </span>
        )}
      </h1>
    </div>
  );
}
