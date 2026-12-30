// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import { Link, Navigate } from "react-router";
import { useMutation, useQuery } from "urql";
import {
  I2P_ADDRESS_BOOK_QUERY,
  I2P_FAVORITE_TILES_QUERY,
  I2P_SITE_FAVORITE_MUTATION,
} from "@/graphql/i2p";
import { copyText } from "@/lib/clipboard";
import { useTranslate } from "@/lib/context/translate-context";
import {
  i2pB32Name,
  i2pB32Short,
  i2pChangeFailure,
  i2pFavoriteMarked,
  i2pFavoritesShown,
  i2pSiteHref,
  i2pSiteRoute,
  type I2pAddressBookName,
  type I2pFavoriteMarks,
} from "@/lib/i2p";
import { usePageVisible } from "@/lib/page-visible";
import { EmptyState, Eyebrow } from "../components/chrome";
import { SecondaryButton, TextField } from "../components/controls";
import { CursorPager } from "../components/CursorPager";
import {
  ExtensionInstallLink,
  useExtensionSource,
} from "../components/I2pBrowserMark";
import { Icon } from "../components/icons";
import { GridHeader, GridRow, RowIconButton } from "../components/rows";
import { onTv } from "../components/tv-frame";
import { useDebouncedValue, useVisibleInterval } from "../data/timers";
import { useI2pBrowsingPresence } from "../data/use-i2p-browsing";
import { I2pBrowser } from "../features/I2pBrowser";
import { I2pSiteIcon } from "../features/I2pSiteIcon";
import { testIds } from "../testids";

const COLUMNS = {
  base: "28px minmax(0,1fr) minmax(0,1.2fr)",
  sm: "28px minmax(0,2fr) minmax(0,3fr)",
};
const PAGE_SIZE = 50;
const TILES = 24;
/** What the address book is laid out in, in the middle of a wide window. */
const COLUMN = "mx-auto flex w-full max-w-[960px] flex-none flex-col";
/** What scrolls the column, which is a sheet in the middle of it. */
const AREA = "wv-sheet flex min-h-0 min-w-0 flex-1 flex-col overflow-y-auto";
const SEARCH_SETTLE_MS = 300;
/** How often a page is read again while the address book is being updated. */
const UPDATING_REFRESH_MS = 2000;
const TABLE = "i2p-address-book";
const SETTINGS = "/settings/torrents/i2p";

/** I2P sites, shown through Weaver. */
export function I2pBrowsingPage() {
  const presence = useI2pBrowsingPresence();
  switch (presence) {
    case "OFF":
      return <Navigate to={SETTINGS} replace />;
    case "ON":
    case "UNKNOWN":
      return <I2pBrowser book={<AddressBook />} />;
  }
}

type Tile = Pick<I2pAddressBookName, "name" | "icon">;

/** The I2P sites of the address book, a page at a time. */
function AddressBook() {
  const t = useTranslate();
  const visible = usePageVisible();
  const { source: extensionFrom } = useExtensionSource();
  const [query, setQuery] = useState("");
  const filter = useDebouncedValue(query.trim(), SEARCH_SETTLE_MS);
  const [favorites, setFavorites] = useState(false);
  // Where each page reached so far starts, for what it was reached with;
  // another filter starts over.
  const [reached, setReached] = useState<{
    filter: string;
    favorites: boolean;
    starts: (string | null)[];
  }>({ filter, favorites, starts: [null] });
  const starts =
    reached.filter === filter && reached.favorites === favorites
      ? reached.starts
      : [null];
  const turn = (next: (string | null)[]) =>
    setReached({ filter, favorites, starts: next });
  const whole = filter === "" && !favorites;
  const [{ data, error, fetching }, reread] = useQuery<{
    i2pAddressBook: {
      items: I2pAddressBookName[];
      nextAfter: string | null;
      updating: boolean;
    };
  }>({
    query: I2P_ADDRESS_BOOK_QUERY,
    variables: {
      filter: filter || null,
      favorites,
      first: PAGE_SIZE,
      after: starts[starts.length - 1],
    },
    requestPolicy: "network-only",
    pause: !visible,
  });
  const refresh = () => reread({ requestPolicy: "network-only" });
  const page = data?.i2pAddressBook;
  const updating = page?.updating === true;
  useVisibleInterval(refresh, updating ? UPDATING_REFRESH_MS : null);
  const nextAfter = page?.nextAfter ?? null;

  const [tiles, rereadTiles] = useQuery<{
    i2pAddressBook: { items: Tile[] };
  }>({
    query: I2P_FAVORITE_TILES_QUERY,
    variables: { first: TILES },
    requestPolicy: "network-only",
    pause: !visible || !whole,
  });
  const refreshTiles = () => {
    // While they are not shown, they are read as they come back.
    if (whole) rereadTiles({ requestPolicy: "network-only" });
  };
  const tileSites =
    !whole || tiles.error !== undefined
      ? []
      : (tiles.data?.i2pAddressBook.items ?? []);
  // The tiles stand above the rest, which is not drawn first to be moved.
  const placing =
    whole &&
    tiles.data === undefined &&
    tiles.error === undefined &&
    error === undefined;

  const [copied, setCopied] = useState<string | null>(null);

  const [marks, setMarks] = useState<I2pFavoriteMarks>(() => new Map());
  const [markFailure, setMarkFailure] = useState<string | null>(null);
  const [, setFavorite] = useMutation<{ setI2pSiteFavorite: boolean }>(
    I2P_SITE_FAVORITE_MUTATION,
  );
  // An answer comes to the page as it is then, not as it was when asked.
  const current = useRef({
    items: page?.items ?? null,
    readFirst: refresh,
    refreshTiles,
  });
  useEffect(() => {
    current.current = {
      items: page?.items ?? null,
      readFirst: starts.length === 1 ? refresh : () => turn([null]),
      refreshTiles,
    };
  });
  const toggleFavorite = async (name: string, favorite: boolean) => {
    if (marks.get(name)?.over === null) return;
    setMarkFailure(null);
    setMarks((held) =>
      i2pFavoriteMarked(held, current.current.items, name, {
        favorite,
        over: null,
      }),
    );
    const { data: done, error: refused } = await setFavorite({
      name,
      favorite,
    });
    const { items, readFirst, refreshTiles: readTiles } = current.current;
    if (refused || !done) {
      setMarks((held) => i2pFavoriteMarked(held, items, name, null));
      setMarkFailure(
        i2pChangeFailure(t, refused, t("next.settings.saveFailed")),
      );
      return;
    }
    setMarks((held) =>
      i2pFavoriteMarked(held, items, name, { favorite, over: items }),
    );
    readFirst();
    readTiles();
  };
  const failure =
    markFailure ??
    (error === undefined
      ? null
      : i2pChangeFailure(t, error, t("next.networking.loadFailed")));
  const label = t("next.completed.filterPlaceholder");

  if (placing) {
    return (
      <div className={AREA}>
        <div className={COLUMN}>
          <EmptyState loading title={t("next.common.loading")} />
        </div>
      </div>
    );
  }
  return (
    <div className={AREA}>
      <div className={COLUMN}>
        {tileSites.length === 0 ? null : <FavoriteTiles sites={tileSites} />}
        <Eyebrow className="px-4 pt-4 sm:px-[22px]">
          {t("next.i2p.browsing.addressBook")}
        </Eyebrow>
        <div className="flex min-h-[50px] flex-none items-center gap-3 border-b border-wv-hairline px-4 py-2 sm:px-[22px]">
          <TextField
            label={label}
            placeholder={label}
            mono={false}
            value={query}
            onChange={setQuery}
            className="min-w-0 flex-1 sm:max-w-[320px]"
            testId={testIds.field(`${TABLE}-filter`)}
          />
          <RowIconButton
            icon="favorite"
            label={t("next.i2p.browsing.favoritesOnly")}
            pressed={favorites}
            testId={testIds.tableAction(`${TABLE}-favorites`)}
            onClick={() => setFavorites(!favorites)}
          />
          <SecondaryButton
            testId={testIds.tableAction(`${TABLE}-refresh`)}
            disabled={fetching}
            onClick={() => {
              refresh();
              refreshTiles();
            }}
          >
            {t("action.refresh")}
          </SecondaryButton>
          <ExtensionInstallLink
            source={extensionFrom}
            testId={testIds.tableAction(`${TABLE}-get-extension`)}
          />
        </div>
        {failure === null ? null : (
          <div
            role="alert"
            data-testid={testIds.sectionNote(TABLE)}
            className="border-b border-wv-hairline px-4 py-3 text-[13px] text-wv-error-text sm:px-[22px]"
          >
            {failure}
          </div>
        )}
        {page === undefined ? (
          error === undefined ? (
            <EmptyState loading title={t("next.common.loading")} />
          ) : null
        ) : page.items.length === 0 && starts.length === 1 ? (
          updating && whole ? (
            <EmptyState loading title={t("next.torrent.tracker.UPDATING")} />
          ) : (
            <EmptyState
              testId={testIds.tableEmpty(TABLE)}
              title={t(
                whole
                  ? "next.i2p.browsing.empty"
                  : "next.rules.candidates.none",
              )}
            />
          )
        ) : (
          <div className="flex flex-col" aria-busy={fetching}>
            <GridHeader
              columns={COLUMNS}
              gap={14}
              cells={[
                <span key="favorite" className="sr-only">
                  {t("next.i2p.browsing.favorite")}
                </span>,
                t("next.files.name"),
                t("next.dns.address"),
              ]}
            />
            {i2pFavoritesShown(page.items, marks).map(
              ({ name, b32, favorite, icon }) => {
                const address = b32 === null ? null : i2pB32Name(b32);
                return (
                  <GridRow
                    key={name}
                    testId={testIds.row(TABLE, name)}
                    columns={COLUMNS}
                    gap={14}
                    className="min-h-[38px] border-b border-wv-hairline px-4 py-2 text-[12.5px] sm:px-[22px]"
                  >
                    <RowIconButton
                      icon="favorite"
                      label={t(
                        favorite
                          ? "next.i2p.browsing.removeFavorite"
                          : "next.i2p.browsing.addFavorite",
                      )}
                      pressed={favorite}
                      testId={testIds.tableAction(`${TABLE}-favorite-${name}`)}
                      onClick={() => void toggleFavorite(name, !favorite)}
                    />
                    <span className="flex min-w-0 items-center gap-2">
                      <I2pSiteIcon icon={icon} size="row" />
                      <Link
                        to={i2pSiteRoute(name)}
                        // The tab keeps where it was, not the browser.
                        replace
                        title={name}
                        data-testid={testIds.tableAction(
                          `${TABLE}-here-${name}`,
                        )}
                        className="min-w-0 truncate text-wv-fg underline-offset-2 hover:underline"
                      >
                        {name}
                      </Link>
                    </span>
                    <span className="flex min-w-0 items-center gap-2">
                      {b32 === null || address === null ? null : (
                        <span
                          title={address}
                          className="truncate font-wv-mono text-[12px] text-wv-muted"
                        >
                          {i2pB32Short(b32)}
                        </span>
                      )}
                      {address === null || onTv() ? null : (
                        <RowIconButton
                          icon={copied === name ? "copied" : "copy"}
                          label={t(
                            copied === name
                              ? "next.security.copied"
                              : "next.oidc.copyAddress",
                          )}
                          testId={testIds.tableAction(`${TABLE}-copy-${name}`)}
                          onClick={() => {
                            void copyText(address).then((taken) =>
                              setCopied(taken ? name : null),
                            );
                          }}
                        />
                      )}
                      <a
                        href={i2pSiteHref(name)}
                        target="_blank"
                        rel="noopener noreferrer"
                        data-testid={testIds.tableAction(
                          `${TABLE}-open-${name}`,
                        )}
                        className="ml-auto inline-flex flex-none items-center gap-[5px] whitespace-nowrap text-wv-muted underline-offset-2 hover:text-wv-fg hover:underline"
                      >
                        {t("next.i2p.browsing.openNewTab")}
                        <Icon name="external" size={13} className="flex-none" />
                      </a>
                    </span>
                  </GridRow>
                );
              },
            )}
            {starts.length === 1 && nextAfter === null ? null : (
              <div className="flex items-center justify-end gap-3 px-4 py-3 sm:px-[22px]">
                <CursorPager
                  testIds={{
                    previous: testIds.paginationPrevious,
                    next: testIds.paginationNext,
                  }}
                  onPrevious={
                    fetching || starts.length === 1
                      ? null
                      : () => turn(starts.slice(0, -1))
                  }
                  onNext={
                    fetching || nextAfter === null
                      ? null
                      : () => turn([...starts, nextAfter])
                  }
                />
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  );
}

/** The favourites, each opened in the current tab as its name in the list is. */
function FavoriteTiles({ sites }: { sites: readonly Tile[] }) {
  const t = useTranslate();
  const label = t("next.i2p.browsing.favoritesOnly");
  return (
    <section
      aria-label={label}
      data-testid={testIds.section(`${TABLE}-tiles`)}
      className="flex flex-none flex-col gap-3 px-4 pt-4 pb-1 sm:px-[22px]"
    >
      <Eyebrow>{label}</Eyebrow>
      <ul className="grid grid-cols-[repeat(auto-fill,minmax(150px,1fr))] gap-3">
        {sites.map(({ name, icon }) => (
          <li key={name} className="flex min-w-0">
            <Link
              to={i2pSiteRoute(name)}
              // The tab keeps where it was, not the browser.
              replace
              title={name}
              aria-label={name}
              data-testid={testIds.tableAction(`${TABLE}-tile-${name}`)}
              className="flex h-24 min-w-0 flex-1 flex-col items-center justify-center gap-2 border border-wv-hairline bg-wv-list px-3 text-[12.5px] text-wv-fg hover:bg-wv-row-hover wv-touch:rounded-wv-card"
            >
              <I2pSiteIcon icon={icon} size="tile" />
              <span className="max-w-full truncate">{name}</span>
            </Link>
          </li>
        ))}
      </ul>
    </section>
  );
}
