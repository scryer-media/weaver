// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { Navigate, useNavigate, useParams } from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
import { testIds } from "@/next/testids";
import { Card } from "../components/cards";
import { useSettingsPanes } from "../components/use-panes";
import { useTouchLayout } from "../components/use-touch-layout";
import { PANEL_GROUPS, type PanelGroup } from "./settings/panels";
import { NextShell } from "../shell/NextShell";
import { PhoneIconButton, PhoneTopBar } from "../shell/PhoneShell";
import { groupOf, MoreList, MoreRow, useMoreSettings } from "../shell/MoreList";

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
  const known = group === undefined || group in PANEL_GROUPS;
  if (!known) return <Navigate to="/more" replace />;
  // Settings beside the list opens on General.
  if (!touch || panes !== null) {
    return (
      <Navigate
        to={
          group !== undefined
            ? `/settings/${group}`
            : touch
              ? "/settings/general"
              : "/settings"
        }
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
