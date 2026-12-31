// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  memo,
  Suspense,
  useCallback,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
  type ComponentType,
  type ReactElement,
} from "react";
import { Navigate, useLocation, useNavigate, useParams } from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
import { PasswordManagersKeptOut } from "@/lib/password-manager";
import { NextShell, type NextShellProps } from "../../shell/NextShell";
import { PhoneIconButton, PhoneTopBar } from "../../shell/PhoneShell";
import { useTouchLayout } from "../../components/use-touch-layout";
import { cn } from "@/lib/utils";
import { PanelListBlock } from "../../shell/rail-blocks";
import { useNextDataSelector } from "../../data/next-data";
import {
  torrentsAvailable,
  torrentsAvailableView,
} from "../../data/torrents-shown";
import { useCrossSeedInBuild } from "../../data/use-cross-seed-in-build";
import { useRssInBuild } from "../../data/use-rss-in-build";
import { useScriptsOffered } from "../../data/use-scripts-offered";
import { useTorrentsState } from "../../data/use-torrents-shown";
import { AlphaTag, BetaTag, EmptyState } from "../../components/chrome";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import {
  SettingsPanelScope,
  SettingsShellProvider,
  useSearchReport,
  type PanelFlags,
} from "./framework";
import {
  isTorrentOnlyPanel,
  panelSearchTitle,
  settingsRail,
  type PanelTag,
} from "./panel-list";
import { findPanel, settingsPanels, type PanelDefinition } from "./panels";
import {
  formatTarget,
  parseTarget,
  SearchRegistry,
  searchOutcome,
  type SettingTarget,
} from "./search";
import { SettingsSearch } from "./SettingsSearch";
import { settingsIds } from "@/next/testids";
import { onTv } from "../../components/tv-frame";
import { TvSettings } from "./TvSettings";

/**
 * The search's answer when no panel has a match: still loading, or nothing.
 * The matches themselves draw under each panel's heading.
 */
function SearchOutcomeState({
  search,
  registry,
  slugs,
}: {
  search: string;
  registry: SearchRegistry;
  slugs: readonly string[];
}) {
  const t = useTranslate();
  const state = useSyncExternalStore(
    registry.subscribe,
    () => searchOutcome(slugs, (slug) => registry.panel(slug)).state,
  );
  if (state === "loading") {
    return <EmptyState loading title={t("next.common.loading")} />;
  }
  if (state === "empty") {
    return <EmptyState title={t("next.settings.noMatch", { search })} />;
  }
  return null;
}

/**
 * The settings shell.
 *
 * One panel is mounted at a time; the top bar's Search, Revert and Save and
 * the status bar's dirty line belong to the shell, and the panel publishes
 * what they act on through `usePanelState`. Panels that write immediately —
 * the list-shaped ones and General — simply never publish, and the two buttons stay in
 * their resting state, which is exactly what the handoff draws.
 *
 * The search box searches every panel, not only the open one, and lists what
 * matches under it; picking a setting opens its panel at it. Asked for all the
 * results, the page gives way to each panel's matches under that panel's
 * heading, and clearing the query returns to the open panel as it was left.
 */

const CLEAN: PanelFlags = {
  saves: false,
  dirty: false,
  busy: false,
  status: null,
  failed: false,
};

/**
 * The ground of the settings area: the panels' column as a sheet, see
 * `.wv-sheet`. The column is 960px, and 1200px while any part of the page is
 * marked `data-wv-wide`. With a part that takes the whole width there is none.
 */
const SHEET =
  "wv-sheet [&:has([data-wv-wide])]:[--wv-sheet:600px] [&:has([data-wv-full])]:bg-none";

/** A panel whose code is on its way, which a search waits for. */
function PanelLoading() {
  const t = useTranslate();
  useSearchReport(0, true);
  return <EmptyState loading title={t("next.common.loading")} />;
}

/**
 * One panel's page, apart from the shell's own state: a keystroke in the
 * search box or a panel reporting itself dirty draws the shell again, not the
 * page. What a panel reads from the shell reaches it through context.
 */
const PanelPage = memo(function PanelPage({
  entry,
}: {
  entry: PanelDefinition;
}) {
  // The grouped screens, Networking, Torrents and Scripts, hold credentials
  // for other things, if any, and never the Weaver login.
  return (
    <PasswordManagersKeptOut value={entry.group !== undefined}>
      <Suspense fallback={<PanelLoading />}>
        <entry.Component />
      </Suspense>
    </PasswordManagersKeptOut>
  );
});

/**
 * One panel's place in the settings area. The shell drawing itself again for
 * its own state, or for the top bar's slot arriving, does not draw this again.
 */
const PanelSlot = memo(function PanelSlot({
  entry,
  active,
  title,
}: {
  entry: PanelDefinition;
  active: boolean;
  title: string;
}) {
  const navigate = useNavigate();
  return (
    <SettingsPanelScope
      slug={entry.slug}
      active={active}
      title={title}
      onOpen={() => navigate(`/settings/${entry.slug}`)}
    >
      <PanelPage entry={entry} />
    </SettingsPanelScope>
  );
});

/** The setting the address in view named, if it named one. */
interface Landing {
  key: string;
  hash: string;
  slug: string | undefined;
  target: SettingTarget | null;
  /** The last one named on this panel, which stays open though its toggle is off. */
  revealed: SettingTarget | null;
}

function landing(
  previous: Landing | null,
  { key, hash }: { key: string; hash: string },
  slug: string | undefined,
): Landing {
  // The TV app has no settings search, and no address names a setting there.
  const target = onTv() ? null : parseTarget(hash);
  const kept = previous?.slug === slug ? (previous?.revealed ?? null) : null;
  return { key, hash, slug, target, revealed: target ?? kept };
}

/**
 * Settings at its own address and at each panel's. With no panel named the TV
 * app has a screen of its own; every other browser goes on to General.
 */
/** The chip a panel's title carries; null for one whose tag is a count. */
function stageTag(tag: PanelTag): ReactElement | null {
  switch (tag) {
    case "alpha":
      return <AlphaTag />;
    case "beta":
      return <BetaTag />;
    case "count:providers":
      return null;
  }
}

export function SettingsPage() {
  const { panel: root, "*": nested } = useParams();
  if (root === undefined && !onTv())
    return <Navigate to="/settings/general" replace />;
  return <SettingsScreen slug={nested ? `${root}/${nested}` : root} />;
}

/**
 * Settings, open at the panel `slug` names, or at the list of panels with
 * none. `Frame` draws what is around it, the app's shell by default; it is
 * handed the bars, the notes and the content, as `NextShell` takes them.
 */
export function SettingsScreen({
  slug,
  Frame = NextShell,
}: {
  slug: string | undefined;
  Frame?: ComponentType<NextShellProps>;
}) {
  const t = useTranslate();
  // The panels there are: without the torrents' own on a server that has no
  // torrents, the Scripts group's on one that offers none, or Cross-seeds and
  // RSS on one built without them, where their addresses are ones no panel
  // answers.
  const torrents = useTorrentsState();
  const scripts = useScriptsOffered();
  const crossSeeds = useCrossSeedInBuild();
  const rssFeeds = useRssInBuild();
  const panels = useMemo(
    () =>
      settingsPanels({
        torrents: torrentsAvailable(torrents),
        scripts,
        crossSeeds,
        rssFeeds,
      }),
    [crossSeeds, rssFeeds, scripts, torrents],
  );
  const slugs = useMemo(() => panels.map((entry) => entry.slug), [panels]);
  const panel = findPanel(slug, panels);
  // A direct visit to a torrents' own panel waits, drawing nothing, for the
  // server's answer instead of saying there is no such panel and then
  // drawing it.
  const awaited =
    !panel &&
    isTorrentOnlyPanel(slug) &&
    torrentsAvailableView(torrents, false, false, true);
  const serverCount = useNextDataSelector((data) => data.providers.length);

  const touch = useTouchLayout();
  const location = useLocation();
  // More's search button opens a panel with the field already showing.
  const [searchShown, setSearchShown] = useState(
    () => (location.state as { search?: boolean } | null)?.search === true,
  );
  // More's list beside the panel asks for the field on the panel in view.
  const [searchAsked, setSearchAsked] = useState(location.key);
  if (searchAsked !== location.key) {
    setSearchAsked(location.key);
    if ((location.state as { search?: boolean } | null)?.search === true)
      setSearchShown(true);
  }
  const [search, setSearch] = useState("");
  // Whether every result was asked for, in place of the page.
  const [resultsAsked, setResultsAsked] = useState(false);
  const type = (next: string) => {
    setSearch(next);
    setResultsAsked(false);
  };
  const [landed, setLanded] = useState(() => landing(null, location, slug));
  if (
    landed.key !== location.key ||
    landed.hash !== location.hash ||
    landed.slug !== slug
  ) {
    const next = landing(landed, location, slug);
    setLanded(next);
    // The query led here; it goes as the page arrives.
    if (next.target !== null) type("");
  }
  const navigate = useNavigate();
  const [registry] = useState(() => new SearchRegistry());
  const [flags, setFlagsState] = useState<PanelFlags>(CLEAN);
  const [controlsHost, setControlsHost] = useState<HTMLElement | null>(null);
  const actionsRef = useRef<{ save: () => void; revert: () => void } | null>(
    null,
  );

  // Panels publish flags from an effect, so this must be stable or every panel
  // would re-register on each of the shell's own renders.
  const setFlags = useCallback((next: PanelFlags) => {
    setFlagsState((current) =>
      current.saves === next.saves &&
      current.dirty === next.dirty &&
      current.edited === next.edited &&
      current.reverts === next.reverts &&
      current.fate === next.fate &&
      current.busy === next.busy &&
      current.status === next.status &&
      current.failed === next.failed
        ? current
        : next,
    );
  }, []);

  const railItems = useMemo(
    () => settingsRail(t, serverCount, panels),
    [panels, serverCount, t],
  );

  const statusRight =
    flags.status ??
    (flags.dirty ? t("next.settings.unsaved") : t("next.settings.allSaved"));
  const statusTone = flags.failed
    ? "text-wv-error-text"
    : flags.dirty
      ? "text-wv-warn"
      : undefined;

  // A query searches every panel, so every panel mounts to answer it, hidden;
  // without one only the open panel does.
  const asking = search.trim() !== "";
  const searching = asking && resultsAsked;
  const mounted = asking ? panels : panel ? [panel] : [];
  const titles = useMemo(
    () =>
      new Map(panels.map((entry) => [entry.slug, panelSearchTitle(t, entry)])),
    [panels, t],
  );
  // Held between draws: a keystroke in the search box is not an arrival, and
  // must not draw every panel again.
  const arrival = useMemo(
    () => ({
      target: landed.target,
      revealed: landed.revealed,
      // Without the hash a reload does not highlight the setting again.
      onShown: () =>
        void navigate(
          { pathname: location.pathname, search: location.search, hash: "" },
          { replace: true, state: location.state },
        ),
    }),
    [
      landed.target,
      landed.revealed,
      navigate,
      location.pathname,
      location.search,
      location.state,
    ],
  );

  const title = panel ? t(panel.label) : t("nav.settings");
  const titleTag = panel?.tag === undefined ? undefined : stageTag(panel.tag);
  const saveTestId = flags.busy
    ? settingsIds.saving
    : flags.dirty
      ? settingsIds.save
      : settingsIds.saved;
  const saveLabel = flags.busy
    ? t("settings.saving")
    : flags.dirty
      ? t("next.settings.saveChanges")
      : t("next.settings.saved");
  const settled = !flags.dirty && !flags.busy;
  const searchField = (className: string) => (
    <SettingsSearch
      query={search}
      onQuery={type}
      titles={titles}
      registry={registry}
      onPick={(item) =>
        void navigate({
          pathname: `/settings/${item.panel}`,
          hash: formatTarget(item),
        })
      }
      onShowAll={() => setResultsAsked(true)}
      className={className}
    />
  );

  const page = (
    <SettingsShellProvider
      search={search}
      results={resultsAsked}
      arrival={arrival}
      actionsRef={actionsRef}
      setFlags={setFlags}
      controlsHost={controlsHost}
      registry={registry}
    >
      {/*
        One list keyed by slug in both modes, so the open panel is the
        same instance with or without a query and keeps its unsaved edits.
      */}
      {mounted.map((entry) => (
        <PanelSlot
          key={entry.slug}
          entry={entry}
          active={entry.slug === panel?.slug}
          title={panelSearchTitle(t, entry)}
        />
      ))}
      {searching ? (
        <SearchOutcomeState
          search={search.trim()}
          registry={registry}
          slugs={slugs}
        />
      ) : null}
      {!searching && !panel && !awaited ? (
        <EmptyState title={t("next.settings.noPanel")} />
      ) : null}
    </SettingsShellProvider>
  );

  if (onTv()) {
    return (
      <TvSettings
        Frame={Frame}
        panels={panels}
        place={
          slug === undefined
            ? { kind: "browserSetup" }
            : { kind: "panel", entry: panel }
        }
        bar={{
          setControlsHost,
          flags,
          saveLabel,
          saveTestId,
          onSave: () => actionsRef.current?.save(),
          onRevert: () => actionsRef.current?.revert(),
        }}
      >
        {page}
      </TvSettings>
    );
  }

  return (
    <Frame
      title={title}
      phoneBar={
        <PhoneTopBar
          title={title}
          titleTag={titleTag}
          back
          actions={
            <>
              <PhoneIconButton
                icon="search"
                label={t("next.settings.search")}
                aria-expanded={searchShown || asking}
                onClick={() => {
                  if (searchShown) type("");
                  setSearchShown(!searchShown);
                }}
                testId={settingsIds.searchOpen}
              />
              {flags.dirty || flags.reverts ? (
                <PhoneIconButton
                  icon="revert"
                  label={t("next.settings.revert")}
                  disabled={flags.busy}
                  onClick={() => actionsRef.current?.revert()}
                  testId={settingsIds.revert}
                />
              ) : null}
              <button
                type="button"
                data-testid={saveTestId}
                disabled={!flags.dirty || flags.busy}
                onClick={() => actionsRef.current?.save()}
                className="flex h-12 flex-none cursor-pointer items-center rounded-wv-control px-3 font-wv-title text-[15px] font-semibold text-wv-accent disabled:cursor-default disabled:text-wv-disabled"
              >
                {flags.busy ? saveLabel : t("action.save")}
              </button>
            </>
          }
        />
      }
      beforeContent={
        touch ? (
          <>
            {searchShown || asking ? (
              <div className="flex-none bg-wv-chrome px-4 pb-3">
                {searchField("w-full")}
              </div>
            ) : null}
            <div
              ref={setControlsHost}
              className="flex flex-none flex-wrap items-center gap-2 bg-wv-chrome px-4 pb-3 empty:hidden"
            />
          </>
        ) : undefined
      }
      titleTag={titleTag}
      railMiddle={
        <PanelListBlock
          eyebrow={t("nav.settings")}
          items={railItems}
          testId={settingsIds.nav}
        />
      }
      statusRight={<span className={statusTone}>{statusRight}</span>}
      // A touch screen has no status bar; a failed save says so here.
      statusNote={
        touch && flags.failed ? (flags.status ?? undefined) : undefined
      }
      controls={
        touch ? undefined : (
          <div data-wv-bar="" className="contents">
            {/*
            A measured field, not a greedy one: `w-full` here asked for the
            whole controls row, which pushed the panel's own button and the
            Revert/Save pair onto lines of their own. Same widths the other
            top bars use, and the same min-width, so the field yields before
            the title does.
          */}
            {searchField(
              "w-[132px] min-w-[88px] sm:w-[172px] sm:min-w-[96px] wv-bar-tight:w-[88px]",
            )}
            {/*
            The panel's own actions sit between the search and the commit
            pair. `empty:hidden` keeps a panel that publishes none — most of
            them — from spending a gap on an empty slot.
          */}
            <div
              ref={setControlsHost}
              data-wv-panel-controls=""
              className="flex flex-wrap items-center gap-[10px] empty:hidden"
            />
            <SecondaryButton
              icon="revert"
              testId={settingsIds.revert}
              disabled={!(flags.dirty || flags.reverts) || flags.busy}
              onClick={() => actionsRef.current?.revert()}
              title={t("next.settings.revert")}
              className="wv-bar-tight:px-[9px] wv-bar-tight:[&>svg]:mx-0"
            >
              <span className="wv-bar-tight:sr-only">
                {t("next.settings.revert")}
              </span>
            </SecondaryButton>
            <PrimaryButton
              icon="save"
              testId={saveTestId}
              disabled={!flags.dirty || flags.busy}
              onClick={() => actionsRef.current?.save()}
              title={saveLabel}
              // With something to save a label stays, the short one: only "Saved" folds.
              className={cn(
                settled && "wv-bar-tight:px-[9px] wv-bar-tight:[&>svg]:mx-0",
              )}
            >
              <span
                className={cn(
                  (settled || flags.dirty) && "wv-bar-tight:sr-only",
                )}
              >
                {saveLabel}
              </span>
              {flags.dirty && !flags.busy ? (
                <span aria-hidden="true" className="hidden wv-bar-tight:inline">
                  {t("action.save")}
                </span>
              ) : null}
            </PrimaryButton>
          </div>
        )
      }
    >
      <div
        className={cn(
          "flex min-h-0 flex-1 flex-col overflow-y-auto",
          // A tablet keeps a panel's column to 720px.
          touch ? "pb-4 sm:mx-auto sm:w-full sm:max-w-[720px]" : SHEET,
        )}
      >
        {page}
      </div>
    </Frame>
  );
}
