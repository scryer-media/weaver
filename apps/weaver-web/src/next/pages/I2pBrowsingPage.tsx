// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import { Link, Navigate } from "react-router";
import { useMutation, useQuery } from "urql";
import {
  I2P_ADDRESS_BOOK_QUERY,
  I2P_BROWSING_CHECK_QUERY,
  I2P_SITE_FAVORITE_MUTATION,
} from "@/graphql/i2p";
import { androidApp } from "@/lib/android-bridge";
import { copyText } from "@/lib/clipboard";
import { useTranslate } from "@/lib/context/translate-context";
import {
  browserPlatform,
  i2pB32Name,
  i2pB32Short,
  i2pChangeFailure,
  i2pFavoriteMarked,
  i2pFavoritesShown,
  i2pProxyConfigUrl,
  i2pSiteHref,
  i2pSiteRoute,
  proxySettingsHref,
  type I2pAddressBookName,
  type I2pFavoriteMarks,
} from "@/lib/i2p";
import { usePageVisible } from "@/lib/page-visible";
import { EmptyState } from "../components/chrome";
import { CopyButton } from "../components/CopyButton";
import {
  SecondaryButton,
  SecondaryLink,
  TextField,
} from "../components/controls";
import { CursorPager } from "../components/CursorPager";
import { I2pBrowserMark } from "../components/I2pBrowserMark";
import { Icon } from "../components/icons";
import { PhonePanel, PhoneSearch } from "../components/phone-panel";
import { GridHeader, GridRow, RowIconButton } from "../components/rows";
import { onTv } from "../components/tv-frame";
import { useDebouncedValue, useVisibleInterval } from "../data/timers";
import {
  useI2pBrowserCheck,
  useI2pBrowsingPresence,
} from "../data/use-i2p-browsing";
import { NextShell } from "../shell/NextShell";
import { AttentionBlock, UptimeBlock } from "../shell/rail-blocks";
import { testIds } from "../testids";

const COLUMNS = {
  base: "28px minmax(0,1fr) minmax(0,1.2fr)",
  sm: "28px minmax(0,1fr) minmax(0,1fr)",
};
const PAGE_SIZE = 50;
const SEARCH_SETTLE_MS = 300;
/** How often a page is read again while the address book is being updated. */
const UPDATING_REFRESH_MS = 2000;
const TABLE = "i2p-address-book";
const SETTINGS = "/settings/torrents/i2p";

/** The I2P sites of the address book, a page at a time. */
export function I2pBrowsingPage() {
  const presence = useI2pBrowsingPresence();
  switch (presence) {
    case "OFF":
      return <Navigate to={SETTINGS} replace />;
    case "ON":
    case "UNKNOWN":
      return <AddressBook />;
  }
}

/** Whether this browser uses the proxy, with what sets it up when it does not. */
function ThisBrowser() {
  const t = useTranslate();
  const [{ data, error }] = useQuery<{ i2pBrowsing: { checkHost: string } }>({
    query: I2P_BROWSING_CHECK_QUERY,
  });
  const check = useI2pBrowserCheck(data?.i2pBrowsing.checkHost ?? null);
  // Without the host there is nothing to check with.
  const shown = check ?? (error === undefined ? null : "UNKNOWN");
  const systemSettings =
    androidApp() === null
      ? proxySettingsHref[browserPlatform(navigator)]
      : null;
  return (
    <div className="flex min-h-[50px] flex-none flex-wrap items-center gap-x-4 gap-y-2 border-b border-wv-hairline px-4 py-2 sm:px-[22px]">
      <span className="text-[12.5px] text-wv-muted">
        {t("next.security.thisBrowser")}
      </span>
      <I2pBrowserMark check={shown} />
      {shown === null || shown === "USING_PROXY" ? null : (
        <span className="flex flex-wrap items-center gap-3 sm:ml-auto">
          <CopyButton
            value={i2pProxyConfigUrl(document.baseURI)}
            label={t("next.i2p.browsing.copyConfig")}
            testId={testIds.tableAction("i2p-browsing-copy-config")}
          />
          {systemSettings === null ? null : (
            <SecondaryLink
              href={systemSettings}
              testId={testIds.tableAction("i2p-browsing-open-settings")}
            >
              {t("next.i2p.browsing.openSettings")}
            </SecondaryLink>
          )}
          <Link
            to={SETTINGS}
            data-testid={testIds.tableAction("i2p-browsing-set-up")}
            className="inline-flex items-center text-[12px] whitespace-nowrap text-wv-muted underline-offset-2 hover:text-wv-fg hover:underline"
          >
            {t("next.i2p.browsing.setUp")}
          </Link>
        </span>
      )}
    </div>
  );
}

function AddressBook() {
  const t = useTranslate();
  const visible = usePageVisible();
  const [query, setQuery] = useState("");
  const filter = useDebouncedValue(query.trim(), SEARCH_SETTLE_MS);
  // Where each page reached so far starts, for the filter it was reached with;
  // another filter starts over.
  const [reached, setReached] = useState<{
    filter: string;
    starts: (string | null)[];
  }>({ filter, starts: [null] });
  const starts = reached.filter === filter ? reached.starts : [null];
  const turn = (next: (string | null)[]) =>
    setReached({ filter, starts: next });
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
  const [copied, setCopied] = useState<string | null>(null);

  const [marks, setMarks] = useState<I2pFavoriteMarks>(() => new Map());
  const [markFailure, setMarkFailure] = useState<string | null>(null);
  const [, setFavorite] = useMutation<{ setI2pSiteFavorite: boolean }>(
    I2P_SITE_FAVORITE_MUTATION,
  );
  // An answer comes to the page as it is then, not as it was when asked.
  const current = useRef({ items: page?.items ?? null, readFirst: refresh });
  useEffect(() => {
    current.current = {
      items: page?.items ?? null,
      readFirst: starts.length === 1 ? refresh : () => turn([null]),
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
    const { items, readFirst } = current.current;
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
  };
  const failure =
    markFailure ??
    (error === undefined
      ? null
      : i2pChangeFailure(t, error, t("next.networking.loadFailed")));
  const label = t("next.completed.filterPlaceholder");
  const filterId = testIds.field(`${TABLE}-filter`);

  return (
    <NextShell
      title={t("next.nav.i2pBrowsing")}
      controlsFlyout={{
        flag: query !== "" ? "accent" : undefined,
        content: (close) => (
          <PhonePanel>
            <PhoneSearch
              label={label}
              placeholder={label}
              value={query}
              onChange={setQuery}
              onDone={close}
              testId={filterId}
            />
          </PhonePanel>
        ),
      }}
      controls={
        <>
          <TextField
            label={label}
            placeholder={label}
            mono={false}
            value={query}
            onChange={setQuery}
            className="w-[118px] min-w-[80px] sm:w-[172px] sm:min-w-[96px]"
            testId={filterId}
          />
          <SecondaryButton
            testId={testIds.tableAction(`${TABLE}-refresh`)}
            disabled={fetching}
            onClick={refresh}
          >
            {t("action.refresh")}
          </SecondaryButton>
        </>
      }
      railMiddle={<AttentionBlock />}
      railFooter={<UptimeBlock />}
    >
      <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-y-auto bg-wv-list">
        <ThisBrowser />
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
          updating && filter === "" ? (
            <EmptyState loading title={t("next.torrent.tracker.UPDATING")} />
          ) : (
            <EmptyState
              testId={testIds.tableEmpty(TABLE)}
              title={t(
                filter === ""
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
              ({ name, b32, favorite }) => {
                const address = i2pB32Name(b32);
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
                    <a
                      href={i2pSiteHref(name)}
                      target="_blank"
                      rel="noopener noreferrer"
                      title={name}
                      data-testid={testIds.tableAction(`${TABLE}-open-${name}`)}
                      className="inline-flex min-w-0 items-center gap-[5px] justify-self-start text-wv-fg underline-offset-2 hover:underline"
                    >
                      <span className="truncate">{name}</span>
                      <Icon name="external" size={13} className="flex-none" />
                    </a>
                    <span className="flex min-w-0 items-center gap-2">
                      <span
                        title={address}
                        className="truncate font-wv-mono text-[12px] text-wv-muted"
                      >
                        {i2pB32Short(b32)}
                      </span>
                      {onTv() ? null : (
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
                      <Link
                        to={i2pSiteRoute(name)}
                        data-testid={testIds.tableAction(
                          `${TABLE}-here-${name}`,
                        )}
                        className="ml-auto flex-none whitespace-nowrap text-wv-muted underline-offset-2 hover:text-wv-fg hover:underline"
                      >
                        {t("next.i2p.browsing.openHere")}
                      </Link>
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
    </NextShell>
  );
}
