// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  useEffect,
  useEffectEvent,
  useLayoutEffect,
  useRef,
  type ComponentType,
  type ReactNode,
} from "react";
import {
  Link,
  NavigationType,
  useBlocker,
  useLocation,
  useNavigate,
  useNavigationType,
} from "react-router";
import { leaveLayers, useBackDismiss } from "@/lib/android-back";
import {
  remoteColumn,
  remoteFirst,
  remoteRegion,
  remoteTabs,
} from "@/lib/android-focus";
import { useTranslate } from "@/lib/context/translate-context";
import type { DraftFate } from "@/lib/form-edits";
import { cn } from "@/lib/utils";
import { TvScroll } from "../../components/tv";
import { PAGE_SCALE, TV_SCALE, STRIP } from "../../components/tv-frame";
import { TvAction, TvTabs } from "../../components/tv-page";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import { useUnsavedQuestion } from "../../components/unsaved-question";
import type { NextShellProps } from "../../shell/NextShell";
import { settingsIds, tvIds } from "../../testids";
import type { PanelFlags } from "./framework";
import {
  groupOf,
  PANEL_GROUPS,
  settingsRail,
  type PanelEntry,
  type PanelGroup,
} from "./panel-list";
import { LinkPairing } from "./panels/LinkPairing";
import { useLinkPairing } from "./panels/use-link-pairing";

/** What Settings holds just now: the way in from a browser, or a panel. */
export type TvSettingsPlace =
  { kind: "browserSetup" } | { kind: "panel"; entry: PanelEntry | undefined };

interface PanelBar {
  /** Where the panel puts its own buttons. */
  setControlsHost: (host: HTMLElement | null) => void;
  flags: PanelFlags;
  saveLabel: string;
  saveTestId: string;
  onSave: () => void;
  onRevert: () => void;
}

/** The group whose whole screen was just left, for the list to put the remote back on its row. */
let leftGroup: PanelGroup | null = null;

/** Notes the group a whole screen is left for, until the list draws or another key is pressed. */
function leaveGroup(group: PanelGroup) {
  leftGroup = group;
  const moved = () => {
    leftGroup = null;
  };
  document.addEventListener("keydown", moved, { capture: true, once: true });
}

/**
 * Whether a whole screen was opened from the list, which then is one step
 * back; its pages hand this on to each other.
 */
interface WholeScreenState {
  fromList: boolean;
}

/**
 * The TV app's Settings: the panels in a column beside the rail, the open one
 * to its right. A group that takes the whole screen has neither beside it.
 */
export function TvSettings({
  Frame,
  panels,
  place,
  bar,
  children,
}: {
  Frame: ComponentType<NextShellProps>;
  panels: readonly PanelEntry[];
  place: TvSettingsPlace;
  bar: PanelBar;
  children: ReactNode;
}) {
  const t = useTranslate();
  const open = place.kind === "panel" ? place.entry : undefined;
  const question = useDraftQuestion(
    bar,
    open === undefined ? "" : t(open.label),
  );
  if (open?.group !== undefined && PANEL_GROUPS[open.group].tvWholeScreen)
    return (
      <WholeScreen group={open.group} panels={panels} open={open} bar={bar}>
        {children}
        {question}
      </WholeScreen>
    );
  return (
    <Frame title={t("nav.settings")}>
      {question}
      <PanelColumn panels={panels} place={place} />
      {place.kind === "browserSetup" ? (
        <BrowserSetup />
      ) : (
        <div className="flex min-h-0 min-w-0 flex-1 flex-col">
          {open?.group === undefined ? null : (
            <GroupTabs group={open.group} panels={panels} open={open} />
          )}
          <div
            data-tv-settings-bar=""
            style={PAGE_SCALE}
            // A panel with nothing to say, press or save has no bar.
            className="flex flex-none flex-wrap items-center justify-end gap-2.5 border-b border-wv-line-strong bg-wv-chrome px-[var(--wv-safe-x)] py-2.5 has-[>:only-child:empty]:hidden"
          >
            <PanelBarControls {...bar} />
          </div>
          <PanelBody>{children}</PanelBody>
        </div>
      )}
    </Frame>
  );
}

/**
 * A panel edited as a draft is left, by Back or for another page, only after
 * it is asked about, as a form is.
 */
function useDraftQuestion(
  { flags: { dirty, edited = dirty, fate }, onRevert }: PanelBar,
  name: string,
): ReactNode {
  const navigate = useNavigate();
  const root = useRef<HTMLElement>(null);
  // Where the draft is being left for, when that is not Back.
  const onward = useRef<(() => void) | null>(null);
  // The draft was saved by what moves on: there is nothing to ask about.
  const saved = useRef<"no" | "blocked" | "moving">("no");
  // Back takes the draft's own layer off, and is no navigation yet.
  const { state: move, reset } = useBlocker(
    ({ historyAction, currentLocation, nextLocation }) => {
      if (!edited || historyAction === "POP" || saved.current === "moving")
        return false;
      const becomes: DraftFate =
        nextLocation.pathname !== currentLocation.pathname
          ? "dropped"
          : (fate?.(
              new URLSearchParams(currentLocation.search),
              new URLSearchParams(nextLocation.search),
            ) ?? "kept");
      if (becomes === "kept") return false;
      saved.current = becomes === "saved" ? "blocked" : "no";
      onward.current = () =>
        void navigate(nextLocation, {
          replace: historyAction === "REPLACE",
          state: nextLocation.state,
        });
      return true;
    },
  );
  const { leave, question } = useUnsavedQuestion({
    form: { edited },
    open: edited,
    root,
    name,
    onLeave: () => {
      onRevert();
      leaveLayers(onward.current ?? (() => window.history.back()));
    },
  });
  useBackDismiss(edited, () => {
    onward.current = null;
    return leave();
  });
  const ask = useEffectEvent(() => {
    reset?.();
    const go = onward.current;
    if (saved.current === "no" || go === null) {
      leave();
      return;
    }
    // It takes the place of the form, once the draft's layer is off it.
    leaveLayers(() => {
      saved.current = "moving";
      go();
      saved.current = "no";
    });
  });
  useEffect(() => {
    if (move === "blocked") ask();
  }, [move]);
  return question;
}

function PanelBody({ children }: { children: ReactNode }) {
  return (
    <div
      {...remoteFirst}
      style={PAGE_SCALE}
      className="flex min-h-0 flex-1 flex-col overflow-y-auto bg-wv-list pb-[var(--wv-safe-y)]"
    >
      {children}
    </div>
  );
}

function PanelColumn({
  panels,
  place,
}: {
  panels: readonly PanelEntry[];
  place: TvSettingsPlace;
}) {
  const t = useTranslate();
  const rows = settingsRail(t, 0, panels);
  const slug = place.kind === "panel" ? place.entry?.slug : undefined;
  const openAt = slug === undefined ? null : `/settings/${slug}`;
  const list = useRef<HTMLElement>(null);
  // A panel that covered the list puts the remote back on its row.
  const covering =
    place.kind === "panel" && place.entry?.tvWholeScreen === true
      ? tvIds.settingsRow(place.entry.slug)
      : null;
  useLayoutEffect(() => {
    if (covering === null) return;
    const column = list.current;
    return () =>
      column
        ?.querySelector<HTMLElement>(`[data-testid="${CSS.escape(covering)}"]`)
        ?.focus();
  }, [covering]);
  // A page of the group that led on to a panel is not what is open now.
  const ledOn =
    useNavigationType() === NavigationType.Push && place.kind === "panel";
  const comeBack = useEffectEvent(() => {
    if (leftGroup === null) return;
    const row = list.current?.querySelector<HTMLElement>(
      ledOn ? '[aria-current="page"]' : `[data-group="${leftGroup}"]`,
    );
    leftGroup = null;
    row?.focus();
  });
  useLayoutEffect(() => comeBack(), []);
  return (
    <nav
      ref={list}
      data-testid={settingsIds.nav}
      {...remoteColumn}
      aria-label={t("nav.settings")}
      className="flex w-70.5 flex-none flex-col border-r border-wv-line-strong bg-wv-chrome pt-3 pr-3 pb-[var(--wv-safe-y)] pl-[var(--wv-safe-x)]"
    >
      {/* As high as eleven rows and what is between them: none is cut in two. */}
      <div
        data-remote-scroll=""
        className="flex max-h-147.5 min-h-0 flex-col gap-1 overflow-y-auto"
      >
        <PanelRow
          to="/settings"
          testId={tvIds.browserSetup}
          current={place.kind === "browserSetup"}
        >
          {t("next.settings.browserSetup")}
        </PanelRow>
        {rows.map((row) => {
          const group = groupOf(row.to) ?? undefined;
          return (
            <PanelRow
              key={row.to}
              to={row.to}
              testId={tvIds.settingsRow(row.to.slice("/settings/".length))}
              group={group}
              wholeScreen={
                group === undefined
                  ? panels.some(
                      (entry) =>
                        entry.tvWholeScreen === true &&
                        row.to === `/settings/${entry.slug}`,
                    )
                  : PANEL_GROUPS[group].tvWholeScreen === true
              }
              current={
                row.to === openAt ||
                row.children?.some((child) => child.to === openAt) === true
              }
            >
              {row.label}
            </PanelRow>
          );
        })}
      </div>
    </nav>
  );
}

function PanelRow({
  to,
  testId,
  group,
  wholeScreen = false,
  current,
  children,
}: {
  to: string;
  testId: string;
  group?: PanelGroup;
  wholeScreen?: boolean;
  current: boolean;
  children: ReactNode;
}) {
  return (
    <Link
      to={to}
      // One step back from a panel beside the list leaves Settings; from a
      // whole screen it leads back to the list.
      replace={!wholeScreen}
      state={
        wholeScreen ? ({ fromList: true } satisfies WholeScreenState) : null
      }
      data-testid={testId}
      data-group={group}
      aria-current={current ? "page" : undefined}
      className={cn(
        "flex min-h-12.5 flex-none items-center rounded-[calc(var(--spacing)*3)] px-3.5 py-1.5 text-[length:calc(var(--spacing)*4.5)] leading-tight",
        current
          ? "bg-wv-button-hover font-semibold text-wv-strong"
          : "text-wv-muted",
      )}
    >
      <span className="min-w-0 wrap-break-word">{children}</span>
    </Link>
  );
}

/** The pages of the open panel's group, by their own names. */
function GroupTabs({
  group,
  panels,
  open,
}: {
  group: PanelGroup;
  panels: readonly PanelEntry[];
  open: PanelEntry;
}) {
  const t = useTranslate();
  const navigate = useNavigate();
  const { state } = useLocation();
  return (
    <TvTabs
      testId={tvIds.settingsPages}
      tabs={panels
        .filter((entry) => entry.group === group)
        .map((entry) => ({ id: entry.slug, label: t(entry.label) }))}
      active={open.slug}
      onSelect={(slug) =>
        void navigate(`/settings/${slug}`, { replace: true, state })
      }
    />
  );
}

/** What the panel says of itself, its own buttons, and Revert and Save where it is edited as a draft. */
function PanelBarControls({
  setControlsHost,
  flags,
  saveLabel,
  saveTestId,
  onSave,
  onRevert,
}: PanelBar) {
  const t = useTranslate();
  return (
    <>
      {flags.status === null ? null : (
        <span
          role="status"
          className={cn(
            "mr-auto text-[13px]",
            flags.failed ? "text-wv-error-text" : "text-wv-muted",
          )}
        >
          {flags.status}
        </span>
      )}
      <div
        ref={setControlsHost}
        className="flex flex-wrap items-center gap-2.5 empty:hidden"
      />
      {flags.saves || flags.reverts ? (
        <SecondaryButton
          icon="revert"
          testId={settingsIds.revert}
          disabled={!(flags.dirty || flags.reverts) || flags.busy}
          onClick={onRevert}
        >
          {t("next.settings.revert")}
        </SecondaryButton>
      ) : null}
      {flags.saves ? (
        <PrimaryButton
          icon="save"
          testId={saveTestId}
          disabled={!flags.dirty || flags.busy}
          onClick={onSave}
        >
          {saveLabel}
        </PrimaryButton>
      ) : null}
    </>
  );
}

/** A group's pages over the whole screen, with nothing beside them. */
function WholeScreen({
  group,
  panels,
  open,
  bar,
  children,
}: {
  group: PanelGroup;
  panels: readonly PanelEntry[];
  open: PanelEntry;
  bar: PanelBar;
  children: ReactNode;
}) {
  const t = useTranslate();
  const navigate = useNavigate();
  const location = useLocation();
  const fromList =
    (location.state as WholeScreenState | null)?.fromList === true;
  const tabs = useRef<HTMLDivElement>(null);
  // The remote starts on the page that is open, and goes back to the group's
  // row in the list.
  useLayoutEffect(() => {
    tabs.current
      ?.querySelector<HTMLElement>('[aria-pressed="true"]')
      ?.focus({ preventScroll: true });
    return () => leaveGroup(group);
  }, [group]);
  return (
    <div
      {...remoteRegion("page")}
      data-testid={tvIds.wholeScreen}
      style={TV_SCALE}
      className="wv-tv-page flex h-dvh flex-col overflow-hidden bg-wv-app font-wv-ui text-wv-fg"
    >
      <header
        data-tv-header=""
        className={cn(
          "flex flex-none items-center gap-6 bg-wv-chrome pt-[var(--wv-safe-y)]",
          STRIP,
        )}
      >
        <h1 className="flex h-14 flex-none items-center font-wv-title text-[length:calc(var(--spacing)*9)] font-semibold tracking-[-0.01em] text-wv-strong">
          {t(PANEL_GROUPS[group].label)}
        </h1>
        <div
          style={PAGE_SCALE}
          className="flex min-w-0 flex-1 flex-wrap items-center justify-end gap-2.5"
        >
          <PanelBarControls {...bar} />
        </div>
      </header>
      <div
        ref={tabs}
        {...remoteTabs}
        className="flex flex-none items-center border-b border-wv-line-strong bg-wv-chrome"
      >
        <GroupTabs group={group} panels={panels} open={open} />
        <TvAction
          testId={tvIds.back}
          className="mr-[var(--wv-safe-x)] ml-auto h-11"
          onClick={() =>
            fromList
              ? void navigate(-1)
              : void navigate("/settings", { replace: true })
          }
        >
          {t("next.firstRun.back")}
        </TvAction>
      </div>
      <PanelBody>{children}</PanelBody>
    </div>
  );
}

/** The way into these settings from another device's browser. */
function BrowserSetup() {
  const pairing = useLinkPairing(true);
  return (
    <TvScroll className={cn("min-w-0 bg-wv-list py-[var(--wv-safe-y)]", STRIP)}>
      <LinkPairing pairing={pairing} arrangement="stacked" />
    </TvScroll>
  );
}
