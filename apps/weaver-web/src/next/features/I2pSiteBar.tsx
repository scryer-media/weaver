// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery } from "urql";
import {
  I2P_SITE_FAVORITE_MUTATION,
  I2P_SITE_FAVORITE_QUERY,
} from "@/graphql/i2p";
import { useTranslate } from "@/lib/context/translate-context";
import { i2pAddress, i2pFavoriteToggle, i2pSiteHref } from "@/lib/i2p";
import type { FailedRequest } from "@/lib/refusal";
import { Toggle, TextField } from "../components/controls";
import { Menu, MenuItem } from "../components/Menu";
import { RowIconButton, RowIconLink } from "../components/rows";
import {
  I2P_SITE_COLORS,
  keepI2pColors,
  type I2pSiteColors,
} from "../data/i2p-colors";
import {
  i2pTabAddress,
  i2pTabMoves,
  i2pTabPlace,
  type I2pLiveChange,
  type I2pSitePlace,
  type I2pTab,
} from "../data/i2p-live-site";
import { testIds } from "../testids";

const BUTTON = "wv-touch:sm:size-11";

/** What came of asking the daemon to change a site's favourite, or not yet. */
export type I2pFavoriteAnswer =
  { kind: "ASKED" } | { kind: "REFUSED"; error: FailedRequest | undefined };

/** The browser's bar over what `tab`, the active one, shows. */
export function I2pSiteBar({
  tab,
  colors,
  setting,
  change,
  onScripts,
  onFavorite,
}: {
  tab: I2pTab;
  /** What sites are seen in, or null where that is not to change. */
  colors: I2pSiteColors | null;
  /** The scripts of a site are being turned on or off. */
  setting: boolean;
  change: (change: I2pLiveChange) => void;
  onScripts: (host: string, scripts: boolean) => void;
  /** The site at `host` is being made a favourite or not, or was not. */
  onFavorite: (host: string, answer: I2pFavoriteAnswer) => void;
}) {
  const t = useTranslate();
  const { site } = tab;
  const on = i2pTabPlace(tab);
  const moves = i2pTabMoves(tab);
  const scripts = site?.opened?.scripts;
  return (
    <div className="flex min-w-0 items-center gap-2 sm:gap-3">
      <div className="wv-hit-pack flex flex-none items-center gap-1 [--wv-hit-gap:2px]">
        <RowIconButton
          icon="back"
          label={t("next.firstRun.back")}
          disabled={!moves.back}
          className={BUTTON}
          testId={testIds.tableAction("i2p-site-back")}
          onClick={() => change({ kind: "BACK" })}
        />
        <RowIconButton
          icon="go"
          label={t("next.i2p.browsing.forward")}
          disabled={!moves.forward}
          className={BUTTON}
          testId={testIds.tableAction("i2p-site-forward")}
          onClick={() => change({ kind: "FORWARD" })}
        />
        <RowIconButton
          icon="refresh"
          label={t("next.rules.reload")}
          disabled={site === null}
          className={BUTTON}
          testId={testIds.tableAction("i2p-site-reload")}
          onClick={() => change({ kind: "RELOAD" })}
        />
      </div>
      <AddressField
        // What was typed for one tab is not another's.
        key={tab.id}
        shown={i2pTabAddress(tab)}
        onGo={(to) => change({ kind: "GO", tab: tab.id, ...to })}
      />
      <FavoriteToggle
        key={site?.host ?? ""}
        host={site?.host ?? null}
        onAnswer={onFavorite}
      />
      <div className="flex flex-none items-center gap-2 text-[13px] whitespace-nowrap text-wv-muted">
        <span aria-hidden="true" className="max-md:hidden">
          {t("next.i2p.browsing.scripts")}
        </span>
        <Toggle
          size="table"
          checked={scripts ?? false}
          disabled={setting || scripts === undefined}
          label={t("next.i2p.browsing.scripts")}
          testId={testIds.tableAction("i2p-site-scripts")}
          onChange={(next) => {
            if (site !== null) onScripts(site.host, next);
          }}
        />
      </div>
      <ColorsMenu colors={colors} change={change} />
      {site === null || on === null ? (
        <RowIconButton
          icon="external"
          label={t("next.i2p.browsing.openNewTab")}
          disabled
          className={BUTTON}
          testId={testIds.tableAction("i2p-site-new-tab")}
          onClick={() => {}}
        />
      ) : (
        <RowIconLink
          icon="external"
          label={t("next.i2p.browsing.openNewTab")}
          // The site's own address, which this browser reaches by its proxy.
          href={i2pSiteHref(on.host, on.path)}
          className={BUTTON}
          testId={testIds.tableAction("i2p-site-new-tab")}
        />
      )}
    </div>
  );
}

const COLORS_LABELS = {
  SITES: "next.i2p.browsing.colorsSites",
  REWRITTEN: "next.i2p.browsing.colorsRewritten",
  DARK_READER: "next.i2p.browsing.colorsDarkReader",
} as const satisfies Record<I2pSiteColors, string>;

/** Chooses what gives every site's pages their colours. */
function ColorsMenu({
  colors,
  change,
}: {
  colors: I2pSiteColors | null;
  change: (change: I2pLiveChange) => void;
}) {
  const t = useTranslate();
  const [opened, setOpened] = useState(false);
  const open = opened && colors !== null;
  // A press in a site's frame is told to nothing here but by this.
  useEffect(() => {
    if (!open) return;
    const shut = () => setOpened(false);
    window.addEventListener("blur", shut);
    return () => window.removeEventListener("blur", shut);
  }, [open]);
  return (
    <div className="relative flex-none">
      <RowIconButton
        icon="show"
        label={t("next.i2p.browsing.colors")}
        menuOpen={open}
        disabled={colors === null}
        className={BUTTON}
        testId={testIds.tableAction("i2p-site-colors")}
        onClick={() => setOpened(!open)}
      />
      <Menu
        open={open}
        onDismiss={() => setOpened(false)}
        label={t("next.i2p.browsing.colors")}
        className="top-full right-0 w-max max-w-[80vw]"
      >
        {I2P_SITE_COLORS.map((choice) => (
          <MenuItem
            key={choice}
            selected={choice === colors}
            testId={testIds.option("i2p-site-colors", choice)}
            onSelect={() => {
              setOpened(false);
              keepI2pColors(choice);
              change({ kind: "COLORS", colors: choice });
            }}
          >
            {t(COLORS_LABELS[choice])}
          </MenuItem>
        ))}
      </Menu>
    </div>
  );
}

/** Makes the site at `host` a favourite, or no longer one. */
function FavoriteToggle({
  host,
  onAnswer,
}: {
  host: string | null;
  onAnswer: (host: string, answer: I2pFavoriteAnswer) => void;
}) {
  const t = useTranslate();
  const [{ data }] = useQuery<{ i2pSiteFavorite: boolean }>({
    query: I2P_SITE_FAVORITE_QUERY,
    variables: { host },
    requestPolicy: "network-only",
    pause: host === null,
  });
  const [, setFavorite] = useMutation<
    { setI2pSiteFavorite: boolean },
    { name: string; favorite: boolean }
  >(I2P_SITE_FAVORITE_MUTATION);
  const [marked, setMarked] = useState<{
    favorite: boolean;
    taken: boolean;
  } | null>(null);
  const { pressed, disabled } = i2pFavoriteToggle(
    data?.i2pSiteFavorite,
    marked,
  );
  const toggle = async (name: string, favorite: boolean) => {
    const before = marked;
    onAnswer(name, { kind: "ASKED" });
    setMarked({ favorite, taken: false });
    const { data: done, error } = await setFavorite({ name, favorite });
    if (done && !error) {
      setMarked({ favorite, taken: true });
    } else {
      setMarked(before);
      onAnswer(name, { kind: "REFUSED", error });
    }
  };
  return (
    <RowIconButton
      icon="favorite"
      label={t(
        pressed
          ? "next.i2p.browsing.removeFavorite"
          : "next.i2p.browsing.addFavorite",
      )}
      pressed={pressed}
      disabled={disabled}
      className={BUTTON}
      testId={testIds.tableAction("i2p-site-favorite")}
      onClick={() => {
        if (host !== null) void toggle(host, !pressed);
      }}
    />
  );
}

/** The address that is `shown`, to be changed for another. */
function AddressField({
  shown,
  onGo,
}: {
  shown: string;
  onGo: (to: I2pSitePlace) => void;
}) {
  const t = useTranslate();
  const field = useRef<HTMLInputElement>(null);
  const focused = useRef(false);
  const [draft, setDraft] = useState<string | null>(null);
  const [invalid, setInvalid] = useState(false);
  const restore = () => {
    setDraft(null);
    setInvalid(false);
  };
  const enter = () => {
    const to = i2pAddress(draft ?? shown);
    if (to === null) {
      setInvalid(true);
      return;
    }
    onGo(to);
    field.current?.blur();
  };
  return (
    <TextField
      ref={field}
      label={t("next.dns.address")}
      value={draft ?? shown}
      invalid={invalid}
      autoComplete="off"
      testId={testIds.field("i2p-site-address")}
      className="min-w-0 flex-1 wv-touch:h-11 wv-touch:text-[16px]"
      onChange={(next) => {
        setDraft(next);
        setInvalid(false);
      }}
      onFocus={(event) => {
        focused.current = true;
        event.currentTarget.select();
      }}
      // The click that gives it the focus would leave only a caret.
      onClick={(event) => {
        const { selectionStart, selectionEnd } = event.currentTarget;
        if (focused.current && selectionStart === selectionEnd)
          event.currentTarget.select();
        focused.current = false;
      }}
      onBlur={restore}
      onKeyDown={(event) => {
        if (event.nativeEvent.isComposing) return;
        focused.current = false;
        if (event.key === "Enter") {
          event.preventDefault();
          enter();
        } else if (event.key === "Escape") {
          restore();
        }
      }}
    />
  );
}
