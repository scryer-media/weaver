// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { Fragment, useMemo, type ReactNode } from "react";
import { Link, useLocation } from "react-router";
import { androidApp, openAndroidDevice } from "@/lib/android-bridge";
import { BrandMark } from "@/lib/brand";
import { useTranslate } from "@/lib/context/translate-context";
import { useCanSignOut } from "@/lib/login-required";
import { cn } from "@/lib/utils";
import { settingsIds, testIds } from "@/next/testids";
import { upgradesInApp } from "@/next/features/updates/application-upgrade";
import { useApplicationUpgradeStatus } from "@/next/features/updates/use-application-upgrade";
import { useNextData, useNextDataSelector } from "../data/next-data";
import { torrentsAvailable } from "../data/torrents-shown";
import { useCrossSeedInBuild } from "../data/use-cross-seed-in-build";
import { useCrossSeedingOn } from "../data/use-cross-seeding";
import { useI2pBrowsingListed } from "../data/use-i2p-browsing";
import { useI2pBrowsingTo } from "../data/use-i2p-live-site";
import { useRssInBuild } from "../data/use-rss-in-build";
import { useScriptsOffered } from "../data/use-scripts-offered";
import { useTorrentsShown, useTorrentsState } from "../data/use-torrents-shown";
import { Square } from "../components/chrome";
import { Card, GroupHeading } from "../components/cards";
import { Icon, type IconName } from "../components/icons";
import { WV } from "../data/palette";
import {
  groupOf,
  PANEL_ENTRIES,
  panelsHere,
  settingsRail,
} from "../pages/settings/panel-list";
import { CONNECTION_LABEL, shellConnectionState } from "./connection-state";
import { RailShortcuts } from "./RailShortcuts";
import { useSignOut } from "./use-sign-out";

/** The settings rail as More lists it: a grouped row opens its group's list. */
export function useMoreSettings() {
  const t = useTranslate();
  const torrents = useTorrentsState();
  const scripts = useScriptsOffered();
  const crossSeeds = useCrossSeedInBuild();
  const rssFeeds = useRssInBuild();
  const serverCount = useNextDataSelector((data) => data.providers.length);
  return useMemo(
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
}

/**
 * The More screen's list: the server's state, a newer release, the settings,
 * the tools and the rail's shortcuts. Beside the chosen screen on a tablet
 * (`pane`) a group's panels are listed under its heading and the open one is
 * marked.
 */
export function MoreList({ pane = false }: { pane?: boolean }) {
  const t = useTranslate();
  const settings = useMoreSettings();
  const torrents = useTorrentsShown();
  const crossSeeding = useCrossSeedingOn();
  const browsing = useI2pBrowsingListed();
  const browsingTo = useI2pBrowsingTo();
  const tools: {
    to: string;
    under?: string;
    label: string;
    icon: IconName;
  }[] = [
    { to: "/upload", label: t("next.nav.upload"), icon: "post" },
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
  ];

  return (
    <>
      <StatusCard />
      <UpdateCard />
      <GroupHeading>{t("nav.settings")}</GroupHeading>
      <Card>
        <nav aria-label={t("nav.settings")} data-testid={settingsIds.nav}>
          {settings.map((item) => {
            const group = item.children ? groupOf(item.to) : null;
            if (pane && group !== null) return null;
            return (
              <MoreRow
                key={item.to}
                to={group === null ? item.to : `/more/${group}`}
                icon={item.icon}
                label={item.label}
                tag={item.tag}
                testId={testIds.moreLink(
                  group ?? item.to.slice("/settings/".length),
                )}
                pane={pane}
              />
            );
          })}
        </nav>
      </Card>
      {pane
        ? settings.map((item) => {
            const group = item.children ? groupOf(item.to) : null;
            if (group === null) return null;
            return (
              <Fragment key={item.to}>
                <GroupHeading>{item.label}</GroupHeading>
                <Card>
                  <nav aria-label={item.label}>
                    {(item.children ?? []).map((child) => (
                      <MoreRow
                        key={child.to}
                        to={child.to}
                        icon={child.icon}
                        label={child.label}
                        tag={child.tag}
                        testId={testIds.moreLink(
                          child.to.slice("/settings/".length),
                        )}
                        pane
                      />
                    ))}
                  </nav>
                </Card>
              </Fragment>
            );
          })
        : null}
      <GroupHeading>{t("next.more.tools")}</GroupHeading>
      <Card>
        <nav aria-label={t("next.more.tools")}>
          {tools.map((item) => (
            <MoreRow
              key={item.to}
              to={item.to}
              under={item.under}
              icon={item.icon}
              label={item.label}
              testId={testIds.navLink(item.icon)}
              pane={pane}
            />
          ))}
        </nav>
      </Card>
      <div className="mx-3 mt-4">
        <RailShortcuts />
      </div>
    </>
  );
}

/** The server's state and version, with This device and Sign out under them. */
function StatusCard() {
  const t = useTranslate();
  const { version, connection } = useNextData("version", "connection");
  const canSignOut = useCanSignOut();
  const android = androidApp() !== null;
  const { busy, failed, run } = useSignOut();
  const state = t(CONNECTION_LABEL[shellConnectionState(connection)]);
  return (
    <Card className="flex flex-col gap-[14px] p-4">
      <div className="flex items-center gap-[14px]">
        <BrandMark decorative className="h-8 w-auto flex-none" />
        <div className="flex min-w-0 flex-1 flex-col gap-[3px]">
          <span className="flex items-center gap-[9px] text-[15px] leading-[21px] font-medium">
            <Square color={connection.isDisconnected ? WV.warn : WV.ok} />
            {state}
          </span>
          <span className="font-wv-mono text-[13px] leading-[18px] text-wv-muted">
            Weaver {version || "—"}
          </span>
        </div>
      </div>
      {android || canSignOut ? (
        <div className="flex flex-wrap gap-2">
          {android ? (
            <button
              type="button"
              data-testid={testIds.navLink("thisDevice")}
              onClick={openAndroidDevice}
              className={CARD_BUTTON}
            >
              {t("next.nav.thisDevice")}
            </button>
          ) : null}
          {canSignOut ? (
            <button
              type="button"
              data-testid={testIds.shellSignOut}
              disabled={busy}
              onClick={run}
              className={cn(
                CARD_BUTTON,
                busy ? "text-wv-disabled" : "text-wv-error-text",
              )}
            >
              {t("next.shell.signOut")}
            </button>
          ) : null}
        </div>
      ) : null}
      {failed ? (
        <span role="alert" className="text-[13px] text-wv-error">
          {t("next.shell.signOutFailed")}
        </span>
      ) : null}
    </Card>
  );
}

const CARD_BUTTON =
  "flex h-12 flex-auto cursor-pointer items-center justify-center rounded-wv-control border border-wv-control px-2 text-[14px] font-medium whitespace-nowrap disabled:cursor-default";

/**
 * A newer release. One that upgrades itself goes to System info's installer;
 * one something else manages goes to the release page.
 */
function UpdateCard() {
  const t = useTranslate();
  const { update } = useNextData("update");
  const inApp = upgradesInApp(useApplicationUpgradeStatus());
  if (update === undefined) return null;
  const className =
    "mx-3 mt-2 flex min-h-[60px] items-center gap-[14px] rounded-wv-card bg-wv-accent px-4 py-3 text-wv-on-accent";
  const content = (
    <>
      <Icon name="update" size={22} className="flex-none" />
      <span className="flex min-w-0 flex-1 flex-col gap-[2px]">
        <span className="text-[15px] leading-5 font-semibold">
          {t("next.shell.updateAvailable")}
        </span>
        <span className="truncate font-wv-mono text-[13px] leading-[18px]">
          {t("next.shell.updateVersion", { version: update.version })}
        </span>
      </span>
      <Icon
        name={inApp ? "open" : "external"}
        size={18}
        className="flex-none"
      />
    </>
  );
  const label = t("update.newVersionAria", { version: update.version });
  return inApp ? (
    <Link to="/system-info" aria-label={label} className={className}>
      {content}
    </Link>
  ) : (
    <a
      href={update.url}
      target="_blank"
      rel="noreferrer noopener"
      aria-label={label}
      className={className}
    >
      {content}
    </a>
  );
}

export function MoreRow({
  to,
  under = to,
  icon,
  label,
  tag,
  testId,
  pane = false,
}: {
  to: string;
  /** Marked on every page beneath this, wherever it leads now. */
  under?: string;
  icon?: IconName;
  label: string;
  tag?: ReactNode;
  testId?: string;
  /** In the list beside the chosen screen: the open row is marked, no chevron. */
  pane?: boolean;
}) {
  const { pathname } = useLocation();
  const open = pane && (pathname === under || pathname.startsWith(`${under}/`));
  return (
    <Link
      to={to}
      data-testid={testId}
      aria-current={open ? "page" : undefined}
      className={cn(
        "flex min-h-[60px] items-center gap-[14px] border-t border-wv-card-line px-4 py-[10px] text-[15px] leading-5 first:border-t-0 active:bg-wv-row-hover",
        pane && "min-h-[52px]",
        open && "bg-wv-chosen font-medium",
      )}
    >
      {icon === undefined ? (
        <span aria-hidden="true" className="w-[22px] flex-none" />
      ) : (
        <Icon name={icon} size={22} className="flex-none text-wv-muted" />
      )}
      <span className="min-w-0 flex-1 [overflow-wrap:anywhere]">{label}</span>
      {tag === undefined ? null : (
        <span className="flex-none font-wv-mono text-[12px] text-wv-muted">
          {tag}
        </span>
      )}
      {pane ? null : (
        <Icon name="open" size={18} className="flex-none text-wv-muted" />
      )}
    </Link>
  );
}
