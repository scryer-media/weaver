// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useState } from "react";
import {
  Navigate,
  useLocation,
  useNavigate,
  useNavigationType,
  useParams,
} from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
import { testIds } from "@/next/testids";
import { Card } from "../components/cards";
import { useSettingsPanes } from "../components/use-panes";
import { useTouchLayout } from "../components/use-touch-layout";
import {
  groupOf,
  isTorrentOnlyGroup,
  PANEL_GROUPS,
  type PanelGroup,
} from "./settings/panel-list";
import { torrentsAvailableView } from "../data/torrents-shown";
import { useTorrentsState } from "../data/use-torrents-shown";
import { NextShell } from "../shell/NextShell";
import { PhoneIconButton, PhoneTopBar } from "../shell/PhoneShell";
import { MoreList, MoreRow, useMoreSettings } from "../shell/MoreList";

/**
 * Everything the bottom bar has no room for, at phone width: the server's
 * state and version, a newer release, Upload, the settings panels, the tools,
 * and the shortcuts the rail ends with. With a fine pointer the rail holds all
 * of it, and on a tablet the list stands beside Settings, so the route goes to
 * Settings there.
 */
export function MorePage() {
  const touch = useTouchLayout();
  const panes = useSettingsPanes();
  const { group } = useParams();
  const { key } = useLocation();
  // The entry that showed the list by itself: turned to stand beside Settings,
  // it opens Settings, however it was reached.
  const [shownAt, setShownAt] = useState<string | null>(null);
  const alone = touch && panes === null;
  if (alone && shownAt !== key) setShownAt(key);
  const known = group === undefined || group in PANEL_GROUPS;
  if (!known) return <Navigate to="/more" replace />;
  if (touch && panes !== null) {
    return (
      <PaneRedirect
        to={group !== undefined ? `/settings/${group}` : "/settings/general"}
        shown={shownAt === key}
      />
    );
  }
  if (!touch) {
    return (
      <Navigate
        to={group !== undefined ? `/settings/${group}` : "/settings"}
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

/**
 * On a tablet More is the list beside Settings, so its own address opens
 * General, or the group's first screen. Back that lands here goes on past it
 * rather than forward again.
 */
function PaneRedirect({ to, shown }: { to: string; shown: boolean }) {
  const navigate = useNavigate();
  const landed = useNavigationType() === "POP";
  const back =
    landed &&
    !shown &&
    ((window.history.state as { idx?: number } | null)?.idx ?? 0) > 0;
  useEffect(() => {
    if (back) void navigate(-1);
  }, [back, navigate]);
  return back ? null : <Navigate to={to} replace />;
}

/** A group of settings panels, such as Networking, as a list of its own. */
function PhoneGroup({ group }: { group: PanelGroup }) {
  const t = useTranslate();
  const settings = useMoreSettings();
  const torrents = useTorrentsState();
  const entry = settings.find((item) => groupOf(item.to) === group);
  const title = t(PANEL_GROUPS[group].label);
  // A group of torrent panels waits for the server's answer, as a direct
  // visit to one of its panels does.
  if (entry === undefined) {
    return isTorrentOnlyGroup(group) &&
      torrentsAvailableView(torrents, false, false, true) ? null : (
      <Navigate to="/more" replace />
    );
  }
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
        <MoreList />
      </div>
    </NextShell>
  );
}
