// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, useSyncExternalStore, type ReactNode } from "react";
import { Link } from "react-router";
import { useClient, useMutation, useQuery } from "urql";
import {
  I2P_ADDRESS_BOOK_UPDATE_MUTATION,
  I2P_BROWSING_NEW_PASSWORD_MUTATION,
  I2P_BROWSING_QUERY,
  I2P_BROWSING_SAVE_MUTATION,
  I2P_BROWSING_SETTINGS_QUERY,
} from "@/graphql/i2p";
import { androidApp } from "@/lib/android-bridge";
import {
  browserFamily,
  extensionShown,
  type ExtensionSource,
  extensionSource,
} from "@/lib/browser-extension";
import { useTranslate } from "@/lib/context/translate-context";
import {
  I2P_BROWSING_DEFAULT_PORT,
  I2P_BROWSING_PORTS,
  I2pBrowsingSaver,
  browserPlatform,
  proxySettingsHref,
  i2pBrowsingBindKey,
  i2pBrowsingPatch,
  i2pBrowsingPortFits,
  i2pBrowsingReaches,
  i2pBrowsingStatusKeys,
  i2pChangeFailure,
  i2pProxyConfigUrl,
  i2pUpdateFailureKey,
  type I2pAddressBookState,
  type I2pBrowsing,
  type I2pBrowsingBind,
  type I2pBrowsingLogin,
  type I2pBrowsingSettings,
} from "@/lib/i2p";
import { normalizeGraphqlTimestamp } from "@/lib/job-types";
import { ConfirmDialog } from "@/next/components/ConfirmDialog";
import { CopyButton } from "@/next/components/CopyButton";
import {
  BrowserExtensionMark,
  I2pBrowserMark,
} from "@/next/components/I2pBrowserMark";
import { SecondaryButton, SecondaryLink } from "@/next/components/controls";
import { RevealField } from "@/next/components/RevealField";
import { EM_DASH, formatDate } from "@/next/data/format";
import { useNextDataSelector } from "@/next/data/next-data";
import { useVisibleInterval } from "@/next/data/timers";
import { useBrowserExtension } from "@/next/data/use-browser-extension";
import {
  useI2pBrowserCheck,
  useI2pBrowsingInBuild,
  useI2pBrowsingPresence,
} from "@/next/data/use-i2p-browsing";
import { testIds } from "@/next/testids";
import type { FieldSpec, SettingsBlock } from "../framework";

/** How often the port and the address book are read while the page is visible. */
const REFRESH_MS = 2000;

/** A read-only value, as the settings pages draw one. */
const VALUE = "font-wv-mono text-[12px] break-all text-wv-muted select-text";

/** What the page's header says of the browsing settings. */
export interface BrowsingSaveStatus {
  failed: string | null;
  saving: boolean;
  edited: boolean;
  done: boolean;
  revert: () => void;
}

const nothingHeard = () => () => {};
const notRead = () => null;

/**
 * Browsing I2P sites through a proxy port of Weaver's: its section, what the
 * header says of its saves, and its dialog. No section where the build is
 * without it.
 */
export function useI2pBrowsingSection(): {
  blocks: SettingsBlock[];
  status: BrowsingSaveStatus;
  dialog: ReactNode;
} {
  const t = useTranslate();
  const client = useClient();
  const inBuild = useI2pBrowsingInBuild();
  const presence = useI2pBrowsingPresence();
  const refreshPresence = useNextDataSelector(
    (data) => data.refreshI2pBrowsing,
  );
  const [read, reread] = useQuery<{
    i2pBrowsing: I2pBrowsing;
    i2pAddressBook: I2pAddressBookState;
  }>({
    query: I2P_BROWSING_QUERY,
    requestPolicy: "network-only",
    pause: !inBuild,
  });
  const refresh = () => reread({ requestPolicy: "network-only" });
  useVisibleInterval(refresh, inBuild ? REFRESH_MS : null);

  const systemSettings =
    androidApp() === null
      ? proxySettingsHref[browserPlatform(navigator)]
      : null;
  const extension = useBrowserExtension();
  const extensionFrom = extensionSource(
    extension,
    browserFamily(navigator.userAgent),
  );
  const check = useI2pBrowserCheck(
    read.data?.i2pBrowsing.enabled ? read.data.i2pBrowsing.checkHost : null,
  );

  // The daemon gives a password once: it is held here until the page is left.
  const [login, setLogin] = useState<I2pBrowsingLogin | null>(null);
  // Made from the first read alone, so a later one never moves an edit.
  const [saver, setSaver] = useState<I2pBrowsingSaver | null>(null);
  const [reaches, setReaches] = useState<readonly I2pBrowsingBind[]>([]);
  if (saver === null && read.data) {
    const { enabled, port, bind, bindChoices } = read.data.i2pBrowsing;
    setReaches(i2pBrowsingReaches(bindChoices));
    setSaver(
      new I2pBrowsingSaver(
        { enabled, port, bind },
        {
          write: async (input) => {
            const { data, error } = await client
              .mutation<{
                saveI2pBrowsing: { login: I2pBrowsingLogin | null };
              }>(I2P_BROWSING_SAVE_MUTATION, { input })
              .toPromise();
            if (error || !data) return { ok: false, error };
            const made = data.saveI2pBrowsing.login;
            if (made !== null) setLogin(made);
            return { ok: true };
          },
          read: async () => {
            const { data, error } = await client
              .query<{ i2pBrowsing: I2pBrowsingSettings }>(
                I2P_BROWSING_SETTINGS_QUERY,
                {},
                { requestPolicy: "network-only" },
              )
              .toPromise();
            return error ? null : (data?.i2pBrowsing ?? null);
          },
          applied: () => {
            refresh();
            refreshPresence();
            return Promise.resolve("done");
          },
        },
      ),
    );
  }
  const state = useSyncExternalStore(
    saver?.subscribe ?? nothingHeard,
    saver?.state ?? notRead,
  );

  const [asking, setAsking] = useState(false);
  const [passwordError, setPasswordError] = useState<string | null>(null);
  const [passwordShown, setPasswordShown] = useState(false);
  const [{ fetching: making }, makePassword] = useMutation<{
    newI2pBrowsingPassword: I2pBrowsingLogin;
  }>(I2P_BROWSING_NEW_PASSWORD_MUTATION);
  const renewPassword = async () => {
    if (making) return;
    setPasswordError(null);
    const { data, error } = await makePassword({});
    setAsking(false);
    if (error || !data) {
      setPasswordError(
        i2pChangeFailure(t, error, t("next.settings.saveFailed")),
      );
      return;
    }
    setPasswordShown(false);
    setLogin(data.newI2pBrowsingPassword);
    refresh();
  };

  const [bookError, setBookError] = useState<string | null>(null);
  const [{ fetching: requesting }, requestBook] = useMutation<{
    updateI2pAddressBook: boolean;
  }>(I2P_ADDRESS_BOOK_UPDATE_MUTATION);
  const updateBook = async () => {
    setBookError(null);
    const { data, error } = await requestBook({});
    if (error || !data) {
      setBookError(i2pChangeFailure(t, error, t("next.settings.saveFailed")));
    }
    refresh();
  };

  if (!inBuild) {
    return { blocks: [], status: IDLE, dialog: null };
  }
  const title = t("next.i2p.browsing.title");
  if (saver === null || state === null) {
    const waiting: SettingsBlock = {
      kind: "custom",
      id: "i2p-browsing",
      title,
      searchText: `I2P ${title}`,
      body: (
        <div className="px-4 py-4 text-[13px] sm:px-6">
          {read.error ? (
            <SecondaryButton
              testId={testIds.tableAction("i2p-browsing-retry")}
              onClick={refresh}
            >
              {t("next.networking.retry")}
            </SecondaryButton>
          ) : (
            <p role="status">{t("next.common.loading")}</p>
          )}
        </div>
      ),
    };
    return { blocks: [waiting], status: IDLE, dialog: null };
  }

  const { saved, draft, written, saving, failure } = state;
  const now = read.data?.i2pBrowsing;
  const book = read.data?.i2pAddressBook;
  const username = login?.username ?? now?.username ?? null;
  const portLabel = t("next.proxies.port");
  const failed =
    failure === null
      ? i2pBrowsingPortFits(draft.port)
        ? null
        : `${portLabel}: ${t("next.posting.invalidRange", {
            range: t("next.posting.range", I2P_BROWSING_PORTS),
          })}`
      : failure.kind === "unread"
        ? t("next.networking.loadFailed")
        : i2pChangeFailure(t, failure.error, t("next.settings.saveFailed"));

  const fields: FieldSpec[] = [
    {
      id: "i2p-browsing-enabled",
      label: t("next.networking.enabled"),
      control: {
        kind: "toggle",
        value: draft.enabled,
        onChange: (enabled) => saver.commit({ enabled }),
      },
    },
    // Empty is the default port, and shows it.
    {
      id: "i2p-browsing-port",
      label: portLabel,
      control: {
        kind: "number",
        value: draft.port === I2P_BROWSING_DEFAULT_PORT ? null : draft.port,
        ghost: String(I2P_BROWSING_DEFAULT_PORT),
        ...I2P_BROWSING_PORTS,
        onChange: (port) => saver.commit({ port }),
        onClear: () => saver.commit({ port: I2P_BROWSING_DEFAULT_PORT }),
      },
    },
  ];
  if (reaches.length > 0) {
    fields.push({
      id: "i2p-browsing-reach",
      label: t("next.i2p.browsing.reach"),
      control: {
        kind: "select",
        value: draft.bind,
        options: reaches.map((bind) => ({
          value: bind,
          label: t(i2pBrowsingBindKey[bind]),
        })),
        onChange: (value) => {
          const bind = reaches.find((choice) => choice === value);
          if (bind !== undefined) saver.commit({ bind });
        },
      },
    });
  }
  fields.push({
    id: "i2p-browsing-status",
    label: t("next.i2p.status"),
    control: {
      kind: "static",
      value: read.error
        ? t("next.networking.loadFailed")
        : now === undefined
          ? t("next.common.loading")
          : i2pBrowsingStatusKeys(now)
              .map((key) => t(key))
              .join(" · "),
    },
  });
  if (username !== null) {
    fields.push(
      {
        id: "i2p-browsing-username",
        label: t("next.proxies.username"),
        control: {
          kind: "custom",
          control: <CopyValue id="i2p-browsing-username" value={username} />,
        },
      },
      {
        id: "i2p-browsing-password",
        label: t("next.proxies.password"),
        control: {
          kind: "custom",
          control: (
            <div className="flex min-w-0 flex-col items-start gap-[8px] sm:items-end">
              <div className="flex min-w-0 flex-wrap items-center gap-3">
                {login === null ? (
                  <span
                    data-testid={testIds.field("i2p-browsing-password")}
                    className={VALUE}
                  >
                    {t("next.i2p.browsing.passwordSet")}
                  </span>
                ) : (
                  <RevealField
                    // Another password starts hidden again.
                    key={login.password}
                    value={login.password}
                    onChange={() => {}}
                    shown={passwordShown}
                    onShown={setPasswordShown}
                    label={t("next.proxies.password")}
                    words={{
                      show: t("next.posting.showPassword"),
                      hide: t("next.posting.hidePassword"),
                      copy: t("next.posting.copyPassword"),
                    }}
                    testIds={{
                      field: testIds.field("i2p-browsing-password"),
                      show: testIds.tableAction("i2p-browsing-password-show"),
                      copy: testIds.tableAction("i2p-browsing-password-copy"),
                    }}
                  />
                )}
                <SecondaryButton
                  testId={testIds.tableAction("i2p-browsing-new-password")}
                  disabled={making}
                  onClick={() => setAsking(true)}
                >
                  {t("next.security.newPassword")}
                </SecondaryButton>
              </div>
              <Failure id="i2p-browsing-password-error" text={passwordError} />
            </div>
          ),
        },
      },
    );
  }
  if (saved.enabled) {
    fields.push({
      id: "i2p-browsing-config",
      label: t("next.i2p.browsing.configFile"),
      control: {
        kind: "custom",
        control: (
          <CopyValue
            id="i2p-browsing-config"
            value={i2pProxyConfigUrl(document.baseURI)}
          />
        ),
      },
    });
    // The Android app's own window takes no extension.
    if (androidApp() === null && extensionShown(extension, extensionFrom)) {
      fields.push({
        id: "i2p-browsing-extension",
        label: t("next.i2p.browsing.extension"),
        control: {
          kind: "custom",
          control: (
            <div className="flex flex-wrap items-center justify-end gap-3">
              <BrowserExtensionMark extension={extension} />
              {extensionFrom === null ? null : (
                <SecondaryLink
                  {...extensionLink(extensionFrom)}
                  testId={testIds.tableAction("i2p-browsing-get-extension")}
                >
                  {t("next.i2p.browsing.getExtension")}
                </SecondaryLink>
              )}
            </div>
          ),
        },
      });
    }
    fields.push({
      id: "i2p-browsing-this-browser",
      label: t("next.security.thisBrowser"),
      control: {
        kind: "custom",
        control: (
          <div className="flex flex-wrap items-center justify-end gap-3">
            <I2pBrowserMark check={check} />
            {check === null ||
            check === "USING_PROXY" ||
            systemSettings === null ? null : (
              <SecondaryLink
                href={systemSettings}
                testId={testIds.tableAction("i2p-browsing-open-settings")}
              >
                {t("next.i2p.browsing.openSettings")}
              </SecondaryLink>
            )}
          </div>
        ),
      },
    });
  }
  fields.push({
    id: "i2p-address-book",
    label: t("next.i2p.browsing.addressBook"),
    control: {
      kind: "custom",
      control: (
        <div className="flex min-w-0 flex-col items-start gap-[8px] sm:items-end">
          <div className="flex min-w-0 flex-wrap items-center gap-3">
            <span
              data-testid={testIds.field("i2p-address-book")}
              className={VALUE}
            >
              {book === undefined || book.release === null
                ? EM_DASH
                : `v${book.release} · ${formatDate(normalizeGraphqlTimestamp(book.fetchedAt))}`}
              {book?.updating ? (
                <> · {t("next.torrent.tracker.UPDATING")}</>
              ) : null}
            </span>
            {presence === "ON" ? (
              <Link
                to="/i2p-browsing"
                data-testid={testIds.tableAction("i2p-address-book-view")}
                className="inline-flex items-center text-[12px] whitespace-nowrap text-wv-muted underline-offset-2 hover:text-wv-fg hover:underline"
              >
                {t("next.i2p.viewList")}
              </Link>
            ) : null}
            <SecondaryButton
              testId={testIds.tableAction("i2p-address-book-update")}
              // The daemon fetches no book while browsing is off.
              disabled={!saved.enabled || requesting || book?.updating === true}
              onClick={() => void updateBook()}
            >
              {t("next.i2p.browsing.update")}
            </SecondaryButton>
          </div>
          <Failure
            id="i2p-address-book-failure"
            text={
              book?.updateFailure
                ? t(i2pUpdateFailureKey[book.updateFailure])
                : null
            }
          />
          <Failure id="i2p-address-book-error" text={bookError} />
        </div>
      ),
    },
  });

  return {
    blocks: [{ kind: "section", id: "i2p-browsing", title, fields }],
    status: {
      failed,
      saving,
      edited:
        !saving &&
        Object.keys(i2pBrowsingPatch(written ?? saved, draft)).length > 0,
      done: state.done,
      revert: () => saver.revert(),
    },
    dialog: (
      <ConfirmDialog
        testId={testIds.dialog("i2p-browsing-new-password")}
        open={asking}
        busy={making}
        title={t("next.security.newPassword")}
        body={t("next.i2p.browsing.newPasswordConfirm")}
        confirmLabel={t("next.security.newPassword")}
        onConfirm={() => void renewPassword()}
        onDismiss={() => setAsking(false)}
      />
    ),
  };
}

const IDLE: BrowsingSaveStatus = {
  failed: null,
  saving: false,
  edited: false,
  done: false,
  revert: () => {},
};

function Failure({ id, text }: { id: string; text: string | null }) {
  return text === null ? null : (
    <p
      role="status"
      data-testid={testIds.field(id)}
      className="text-[12px] text-wv-error-text"
    >
      {text}
    </p>
  );
}

/** A value to give to a browser, with its copy button. */
function CopyValue({ id, value }: { id: string; value: string }) {
  const t = useTranslate();
  return (
    <div className="flex min-w-0 flex-wrap items-center gap-3">
      <span data-testid={testIds.field(id)} className={VALUE}>
        {value}
      </span>
      <CopyButton
        value={value}
        label={t("next.support.copy")}
        testId={testIds.tableAction(`${id}-copy`)}
      />
    </div>
  );
}

// A store opens beside Weaver; the file is installed from this page.
function extensionLink(from: ExtensionSource): {
  href: string;
  newTab: boolean;
} {
  switch (from.kind) {
    case "STORE":
      return { href: from.href, newTab: true };
    case "FILE":
      return {
        href: new URL(from.path, document.baseURI).href,
        newTab: false,
      };
  }
}
