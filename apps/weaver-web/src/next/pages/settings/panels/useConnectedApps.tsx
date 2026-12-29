// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { accessLabel } from "@/lib/oauth";
import { TouchFact } from "../../../components/cards";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import { SecondaryButton } from "../../../components/controls";
import { Cell } from "../../../components/rows";
import { formatDate } from "../../../data/format";
import {
  needsPasswordCheck,
  type CheckedOutcome,
} from "../../../features/PasswordCheckDialog";
import { settingsIds, testIds } from "../../../testids";
import type { SettingsBlock } from "../framework";
import { useOauthApps, type ConnectedApp } from "./oauth-apps";

/** The apps linked with OAuth, in the security settings, each with its Revoke. */

export function useConnectedApps(
  runChecked: (attempt: () => Promise<CheckedOutcome>) => Promise<void>,
): { block: SettingsBlock; problem: string | null; dialogs: ReactNode } {
  const t = useTranslate();
  const { apps, more, error, busy, ...list } = useOauthApps();
  const [revoking, setRevoking] = useState<ConnectedApp | null>(null);
  const [problem, setProblem] = useState<string | null>(null);

  const showMore = async () => {
    if (busy) return;
    setProblem((await list.showMore())?.message ?? null);
  };

  const revoke = async (app: ConnectedApp): Promise<CheckedOutcome> => {
    const refused = await list.revoke(app);
    if (needsPasswordCheck(refused)) return "password";
    setRevoking(null);
    setProblem(refused?.message ?? null);
    list.restart();
    return "done";
  };

  const revokeButton = (app: ConnectedApp, className?: string) => (
    <SecondaryButton
      key="revoke"
      icon="remove"
      className={className}
      onClick={() => setRevoking(app)}
      testId={settingsIds.appRevoke(app.grantId)}
    >
      {t("next.security.revoke")}
    </SecondaryButton>
  );

  const block: SettingsBlock = {
    kind: "table",
    id: "connected-apps",
    title: t("next.oauth.apps"),
    touchCards: true,
    wide: true,
    columns: "minmax(0, 1fr) 160px 150px 150px 92px",
    headers: [
      t("next.security.name"),
      t("next.oauth.access"),
      t("next.oauth.linked"),
      t("next.security.lastUsed"),
      "",
    ],
    empty: t("next.oauth.empty"),
    failure: error
      ? {
          message: error.message,
          retry: {
            label: t("next.errorPage.retry"),
            onClick: list.reload,
          },
        }
      : undefined,
    action: more
      ? {
          label: t("next.job.showMore"),
          icon: "expand",
          onClick: () => void showMore(),
        }
      : undefined,
    rows: apps.map((app) => ({
      id: String(app.grantId),
      searchText: `${app.clientName} ${app.redirectHost} ${accessLabel(t, app.scope)}`,
      touch: {
        name: app.clientName,
        status: accessLabel(t, app.scope),
        lines: [
          <TouchFact
            key="host"
            label={t("next.oauth.host")}
            value={app.redirectHost}
          />,
          <TouchFact
            key="linked"
            label={t("next.oauth.linked")}
            value={formatDate(app.linkedAt)}
          />,
          <TouchFact
            key="used"
            label={t("next.security.lastUsed")}
            value={formatDate(app.lastUsedAt)}
          />,
        ],
        actions: revokeButton(app),
      },
      cells: [
        <div key="name" className="flex min-w-0 flex-col gap-1">
          <Cell title={app.clientName}>{app.clientName}</Cell>
          <Cell mono className="break-all whitespace-normal text-wv-secondary">
            {app.redirectHost}
          </Cell>
        </div>,
        <Cell key="access" mono className="text-wv-secondary">
          {accessLabel(t, app.scope)}
        </Cell>,
        <Cell key="linked" mono className="text-wv-muted">
          {formatDate(app.linkedAt)}
        </Cell>,
        <Cell key="used" mono className="text-wv-muted">
          {formatDate(app.lastUsedAt)}
        </Cell>,
        revokeButton(app, "h-7 px-2"),
      ],
    })),
  };

  const dialogs = (
    <ConfirmDialog
      open={revoking !== null}
      testId={testIds.dialog("app-revoke")}
      title={t("next.oauth.revokeTitle")}
      note={revoking?.clientName}
      busy={busy}
      confirmLabel={t("next.security.revoke")}
      body={t("next.oauth.revokeBody", { name: revoking?.clientName ?? "" })}
      onConfirm={() => {
        if (revoking) void runChecked(() => revoke(revoking));
      }}
      onDismiss={() => setRevoking(null)}
    />
  );

  return { block, problem, dialogs };
}
