// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useState, type ReactNode } from "react";
import { useClient, useMutation, useQuery } from "urql";
import {
  OAUTH_CONNECTED_APPS_QUERY,
  REVOKE_OAUTH_APP_MUTATION,
} from "@/graphql/queries";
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

/** The apps linked with OAuth, in the security settings, each with its Revoke. */

interface ConnectedApp {
  grantId: number;
  clientName: string;
  redirectHost: string;
  scope: string;
  linkedAt: number;
  lastUsedAt: number;
}

type Apps = { oauthConnectedApps: ConnectedApp[] };

const PAGE = 50;

export function useConnectedApps(
  runChecked: (attempt: () => Promise<CheckedOutcome>) => Promise<void>,
): { block: SettingsBlock; problem: string | null; dialogs: ReactNode } {
  const t = useTranslate();
  const client = useClient();
  const [{ data, error }, refetch] = useQuery<Apps>({
    query: OAUTH_CONNECTED_APPS_QUERY,
    variables: { limit: PAGE, offset: 0 },
    requestPolicy: "network-only",
  });
  const [, revokeApp] = useMutation(REVOKE_OAUTH_APP_MUTATION);
  // The pages after the first, as they were asked for.
  const [later, setLater] = useState<ConnectedApp[][]>([]);
  const [revoking, setRevoking] = useState<ConnectedApp | null>(null);
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState<string | null>(null);

  const pages = [data?.oauthConnectedApps ?? [], ...later];
  const apps = pages.flat();
  const more = pages.at(-1)?.length === PAGE;

  const showMore = async () => {
    if (busy) return;
    setBusy(true);
    const result = await client
      .query<Apps>(
        OAUTH_CONNECTED_APPS_QUERY,
        { limit: PAGE, offset: apps.length },
        { requestPolicy: "network-only" },
      )
      .toPromise();
    setBusy(false);
    setProblem(result.error?.message ?? null);
    const page = result.data?.oauthConnectedApps;
    if (page) setLater((current) => [...current, page]);
  };

  const revoke = async (app: ConnectedApp): Promise<CheckedOutcome> => {
    setBusy(true);
    const result = await revokeApp({ grantId: app.grantId });
    setBusy(false);
    if (needsPasswordCheck(result.error)) return "password";
    setRevoking(null);
    setProblem(result.error?.message ?? null);
    setLater([]);
    refetch({ requestPolicy: "network-only" });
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
            onClick: () => refetch({ requestPolicy: "network-only" }),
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
