// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useMemo, type ReactNode } from "react";
import { Link, Navigate, useNavigate, useParams } from "react-router";
import { androidApp, openAndroidDevice } from "@/lib/android-bridge";
import { BrandMark } from "@/lib/brand";
import { useTranslate } from "@/lib/context/translate-context";
import { useLoginEnabled } from "@/lib/login-required";
import { cn } from "@/lib/utils";
import { settingsIds, testIds } from "@/next/testids";
import { upgradesInApp } from "@/next/features/updates/application-upgrade";
import { androidPackageUrl } from "@/next/features/updates/update-notification";
import { useApplicationUpgradeStatus } from "@/next/features/updates/use-application-upgrade";
import { useNextData, useNextDataSelector } from "../data/next-data";
import { torrentsAvailable } from "../data/torrents-shown";
import { useTorrentsState } from "../data/use-torrents-shown";
import { uploadsAvailable } from "../data/posting-shown";
import { useUploadPresence, useUploadShown } from "../data/use-posting-shown";
import { Square } from "../components/chrome";
import { Card, GroupHeading } from "../components/cards";
import { Icon, type IconName } from "../components/icons";
import { usePhone } from "../components/use-phone";
import { WV } from "../data/palette";
import {
  PANEL_GROUPS,
  settingsPanels,
  settingsRail,
  type PanelGroup,
} from "./settings/panels";
import { NextShell, useSignOut } from "../shell/NextShell";
import { PhoneIconButton, PhoneTopBar } from "../shell/PhoneShell";
import { RailShortcuts } from "../shell/RailShortcuts";

/**
 * Everything the bottom bar has no room for, at phone width: the server's
 * state and version, a newer release, Upload, the settings panels, the tools,
 * and the shortcuts the rail ends with. From `sm` up the rail holds all of it,
 * so the route goes to Settings there.
 */
export function MorePage() {
  const phone = usePhone();
  const { group } = useParams();
  const known = group === undefined || group in PANEL_GROUPS;
  if (!known) return <Navigate to="/more" replace />;
  if (!phone) {
    return (
      <Navigate
        to={group === undefined ? "/settings" : `/settings/${group}`}
        replace
      />
    );
  }
  return group === undefined ? (
    <PhoneMore />
  ) : (
    <PhoneGroup group={group as PanelGroup} />
  );
}

/** The settings rail as More lists it: a grouped row opens its group's list. */
function useMoreSettings() {
  const t = useTranslate();
  const torrents = useTorrentsState();
  const serverCount = useNextDataSelector((data) => data.providers.length);
  const uploads = useUploadPresence();
  return useMemo(
    () =>
      settingsRail(
        t,
        serverCount,
        settingsPanels(torrentsAvailable(torrents), uploadsAvailable(uploads)),
      ),
    [t, serverCount, torrents, uploads],
  );
}

/** The group a grouped settings row stands for, from the panel it opens. */
function groupOf(to: string): PanelGroup | null {
  const head = to.slice("/settings/".length).split("/")[0];
  return head !== undefined && head in PANEL_GROUPS
    ? (head as PanelGroup)
    : null;
}

/** A group of settings panels, such as Networking, as a list of its own. */
function PhoneGroup({ group }: { group: PanelGroup }) {
  const t = useTranslate();
  const settings = useMoreSettings();
  const entry = settings.find((item) => groupOf(item.to) === group);
  const title = t(PANEL_GROUPS[group].label);
  if (entry === undefined) return <Navigate to="/more" replace />;
  return (
    <NextShell title={title} phoneBar={<PhoneTopBar title={title} back />}>
      <div className="flex min-h-0 flex-1 flex-col overflow-y-auto pb-4">
        <Card>
          <nav aria-label={title}>
            {(entry.children ?? []).map((item) => (
              <MoreRow
                key={item.to}
                to={item.to}
                icon={item.icon}
                label={item.label}
                tag={item.tag}
                testId={testIds.moreLink(item.to.slice("/settings/".length))}
              />
            ))}
          </nav>
        </Card>
      </div>
    </NextShell>
  );
}

function PhoneMore() {
  const t = useTranslate();
  const navigate = useNavigate();
  const uploadShown = useUploadShown();
  const settings = useMoreSettings();
  const tools: { to: string; label: string; icon: IconName }[] = [
    ...(uploadShown
      ? [{ to: "/upload", label: t("next.nav.upload"), icon: "post" as const }]
      : []),
    { to: "/system-info", label: t("next.nav.systemInfo"), icon: "systemInfo" },
    { to: "/logs", label: t("next.nav.logs"), icon: "logs" },
    {
      to: "/tools/analyzer",
      label: t("next.nav.analyzer"),
      icon: "inspectFile",
    },
  ];

  return (
    <NextShell
      title={t("next.nav.more")}
      phoneBar={
        <PhoneTopBar
          title={t("next.nav.more")}
          large
          actions={
            <PhoneIconButton
              icon="search"
              label={t("next.settings.search")}
              onClick={() =>
                void navigate("/settings/general", {
                  state: { search: true },
                })
              }
              testId={testIds.moreLink("search")}
            />
          }
        />
      }
    >
      <div className="flex min-h-0 flex-1 flex-col overflow-y-auto pb-4">
        <StatusCard />
        <UpdateCard />
        <GroupHeading>{t("nav.settings")}</GroupHeading>
        <Card>
          <nav aria-label={t("nav.settings")} data-testid={settingsIds.nav}>
            {settings.map((item) => {
              const group = item.children ? groupOf(item.to) : null;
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
                />
              );
            })}
          </nav>
        </Card>
        <GroupHeading>{t("next.more.tools")}</GroupHeading>
        <Card>
          <nav aria-label={t("next.more.tools")}>
            {tools.map((item) => (
              <MoreRow
                key={item.to}
                to={item.to}
                icon={item.icon}
                label={item.label}
                testId={testIds.navLink(item.icon)}
              />
            ))}
          </nav>
        </Card>
        <div className="mx-3 mt-4">
          <RailShortcuts />
        </div>
      </div>
    </NextShell>
  );
}

/** The server's state and version, with This device and Sign out under them. */
function StatusCard() {
  const t = useTranslate();
  const { version, connection } = useNextData("version", "connection");
  const loginEnabled = useLoginEnabled();
  const android = androidApp() !== null;
  const { busy, failed, run } = useSignOut();
  const state = connection.isDisconnected
    ? connection.isPolling
      ? t("next.shell.reconnectingPolling")
      : t("next.shell.reconnecting")
    : t("next.shell.connected");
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
      {android || loginEnabled ? (
        <div className="flex gap-2">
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
          {loginEnabled ? (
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
  "flex h-12 min-w-0 flex-1 cursor-pointer items-center justify-center rounded-wv-control border border-wv-control px-3 text-[14px] font-medium disabled:cursor-default";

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
      href={androidApp() === null ? update.url : androidPackageUrl(update.url)}
      target="_blank"
      rel="noreferrer noopener"
      aria-label={label}
      className={className}
    >
      {content}
    </a>
  );
}

function MoreRow({
  to,
  icon,
  label,
  tag,
  testId,
}: {
  to: string;
  icon?: IconName;
  label: string;
  tag?: ReactNode;
  testId?: string;
}) {
  return (
    <Link
      to={to}
      data-testid={testId}
      className="flex min-h-[60px] items-center gap-[14px] border-t border-wv-card-line px-4 py-[10px] text-[15px] leading-5 first:border-t-0 active:bg-wv-row-hover"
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
      <Icon name="open" size={18} className="flex-none text-wv-muted" />
    </Link>
  );
}
