// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback, useState } from "react";
import { useNavigate } from "react-router";
import { leaveLayers } from "@/lib/android-back";
import { useTranslate } from "@/lib/context/translate-context";
import { refusalMessage } from "@/lib/refusal";
import { settingsIds, testIds } from "@/next/testids";
import { TouchFact } from "../../../components/cards";
import { ConfirmDialog } from "../../../components/ConfirmDialog";
import {
  DangerButton,
  SecondaryButton,
  Toggle,
} from "../../../components/controls";
import { CursorPager } from "../../../components/CursorPager";
import { Icon, type IconName } from "../../../components/icons";
import { Cell } from "../../../components/rows";
import { onTv } from "../../../components/tv-frame";
import { leaveFromRow, useReturnToRow } from "../../../components/tv-page";
import { EM_DASH, formatDate } from "../../../data/format";
import { useWebhookApi } from "../../../features/webhooks/data";
import {
  OutcomeMark,
  OutcomeStatus,
} from "../../../features/webhooks/OutcomeMark";
import type { WebhookRow } from "../../../features/webhooks/types";
import { useCursorPages } from "../../../features/webhooks/use-cursor-pages";
import { WebhookEditor } from "../../../features/webhooks/WebhookEditor";
import { WebhookTestDialog } from "../../../features/webhooks/WebhookTestDialog";
import { eventLabel } from "../../../features/webhooks/words";
import {
  SettingsBlocks,
  usePanelStatus,
  type SettingsBlock,
} from "../framework";

const PAGE_SIZE = 50;

/** Where the deliveries of a webhook are listed. */
export const WEBHOOK_DELIVERIES_PATH = "/settings/webhooks/deliveries";

/** The webhooks: what each is sent for, where, and how the last delivery went. */
export function WebhooksPanel() {
  const t = useTranslate();
  const api = useWebhookApi();
  const navigate = useNavigate();
  const [editing, setEditing] = useState<{ id: number | null } | null>(null);
  const [testing, setTesting] = useState<Pick<
    WebhookRow,
    "id" | "name" | "events"
  > | null>(null);
  const [removing, setRemoving] = useState<{ id: number; name: string } | null>(
    null,
  );
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const read = useCallback(
    async (after: number | null) => {
      const result = await api.webhooks({ limit: PAGE_SIZE, after });
      return result.ok
        ? {
            ok: true as const,
            data: { rows: result.data.webhooks, next: result.data.nextAfter },
          }
        : result;
    },
    [api],
  );
  const pages = useCursorPages(read);
  usePanelStatus(error, error !== null);
  useReturnToRow(pages.rows !== null);

  /** Shows a webhook on screen as the server answered a change of it. */
  const keep = (webhook: WebhookRow) =>
    pages.update((row) => (row.id === webhook.id ? webhook : row));

  const enable = async (webhook: WebhookRow, enabled: boolean) => {
    setBusy(true);
    const result = await api.setWebhookEnabled(webhook.id, enabled);
    setBusy(false);
    if (result.ok) {
      setError(null);
      keep(result.data);
      return;
    }
    setError(refusalMessage(t, result.error));
    pages.refresh();
  };

  const remove = async (id: number) => {
    setBusy(true);
    const result = await api.removeWebhook(id);
    setBusy(false);
    setRemoving(null);
    setEditing(null);
    setError(result.ok ? null : refusalMessage(t, result.error));
    pages.refresh();
  };

  const toggle = (webhook: WebhookRow) => (
    <Toggle
      size="table"
      testId={settingsIds.webhookEnabled}
      checked={webhook.enabled}
      disabled={busy}
      label={t("next.postProcessing.enabledFor", { name: webhook.name })}
      onChange={(next) => void enable(webhook, next)}
    />
  );

  /** What can be done with a webhook, the same on a row and on a card. */
  const actionsOf = (webhook: WebhookRow) => ({
    // The row is noted on the page's own place in the history, under the menu's.
    deliveries: () =>
      leaveLayers(() => {
        if (onTv()) leaveFromRow(testIds.row("webhooks", String(webhook.id)));
        void navigate(`${WEBHOOK_DELIVERIES_PATH}?webhook=${webhook.id}`);
      }),
    test: () => setTesting(webhook),
    remove: () => setRemoving(webhook),
  });

  const blocks: SettingsBlock[] = [
    {
      kind: "table",
      id: "webhooks",
      title: t("next.webhooks.title"),
      wide: true,
      columns:
        "minmax(0, 1fr) minmax(0, 1.2fr) minmax(0, 1fr) minmax(0, 1.2fr) 64px 124px",
      columnsSm:
        "minmax(0, 1fr) minmax(0, 1fr) minmax(0, 0.8fr) minmax(0, 0.9fr) 64px 124px",
      headers: [
        t("next.rss.name"),
        t("next.inspector.destination"),
        t("next.webhooks.events"),
        t("next.webhooks.lastDelivery"),
        t("next.rss.enabled"),
        "",
      ],
      centered: [4],
      touchCards: true,
      empty: t("next.webhooks.empty"),
      failure:
        pages.error === null
          ? undefined
          : {
              message: refusalMessage(t, pages.error),
              retry: {
                label: t("next.networking.retry"),
                onClick: pages.refresh,
              },
            },
      add: {
        label: t("next.webhooks.add"),
        onClick: () => setEditing({ id: null }),
      },
      footer: pages.paged ? (
        <CursorPager onPrevious={pages.onPrevious} onNext={pages.onNext} />
      ) : undefined,
      onRowClick: (id) => setEditing({ id: Number(id) }),
      rows: (pages.rows ?? []).map((webhook) => {
        const last = webhook.lastDelivery;
        const actions = actionsOf(webhook);
        const events = webhook.events.map((event) => eventLabel(t, event));
        const eventsShown = eventsText(events);
        return {
          id: String(webhook.id),
          searchText: `${webhook.name} ${webhook.destination} ${events.join(" ")}`,
          touch: {
            name: webhook.name,
            status:
              last === null ? undefined : (
                <OutcomeStatus outcome={last.outcome} />
              ),
            lines: [
              <TouchFact
                key="last"
                label={t("next.webhooks.lastDelivery")}
                value={
                  last === null
                    ? EM_DASH
                    : [last.httpStatus, formatDate(last.at)]
                        .filter((part) => part !== null)
                        .join(" · ")
                }
              />,
              webhook.destination,
              eventsShown,
            ],
            end: toggle(webhook),
            actions: (
              <>
                <SecondaryButton
                  icon="scriptRuns"
                  onClick={actions.deliveries}
                  testId={settingsIds.webhookDeliveries}
                >
                  {t("next.webhooks.deliveries")}
                </SecondaryButton>
                <SecondaryButton
                  icon="test"
                  onClick={actions.test}
                  testId={settingsIds.webhookTest}
                >
                  {t("next.postProcessing.test")}
                </SecondaryButton>
                <DangerButton
                  icon="remove"
                  onClick={actions.remove}
                  testId={settingsIds.webhookRemove}
                >
                  {t("next.common.remove")}
                </DangerButton>
              </>
            ),
          },
          cells: [
            <Cell key="name" title={webhook.name}>
              {webhook.name}
            </Cell>,
            <Cell
              key="destination"
              mono
              className="text-wv-muted"
              title={webhook.destination}
            >
              {webhook.destination}
            </Cell>,
            <Cell
              key="events"
              className="text-wv-secondary"
              title={events.join(", ")}
            >
              {eventsShown}
            </Cell>,
            last === null ? (
              <Cell key="last" mono className="text-wv-faint">
                {EM_DASH}
              </Cell>
            ) : (
              <div key="last" className="flex min-w-0 flex-col gap-1">
                <OutcomeMark outcome={last.outcome} />
                <Cell mono className="text-[11.5px] text-wv-muted">
                  {[last.httpStatus, formatDate(last.at)]
                    .filter((part) => part !== null)
                    .join(" · ")}
                </Cell>
              </div>
            ),
            <span key="enabled" {...OWN}>
              {toggle(webhook)}
            </span>,
            <span
              key="actions"
              className="ml-auto flex items-center gap-1"
              {...OWN}
            >
              <RowAction
                icon="scriptRuns"
                title={t("next.webhooks.deliveries")}
                onClick={actions.deliveries}
                testId={settingsIds.webhookDeliveries}
              />
              <RowAction
                icon="test"
                title={t("next.postProcessing.test")}
                onClick={actions.test}
                testId={settingsIds.webhookTest}
              />
              <RowAction
                icon="remove"
                title={t("next.common.remove")}
                onClick={actions.remove}
                testId={settingsIds.webhookRemove}
              />
            </span>,
          ],
        };
      }),
    },
  ];

  return (
    <>
      <SettingsBlocks
        blocks={blocks}
        loading={pages.rows === null && pages.error === null}
      />
      {editing === null ? null : (
        <WebhookEditor
          key={editing.id ?? "new"}
          id={editing.id}
          onSaved={(webhook) => {
            setEditing(null);
            setError(null);
            // Where a new one is listed, the server says.
            if (editing.id === null) pages.refresh();
            else keep(webhook);
          }}
          onDismiss={() => setEditing(null)}
          onTest={setTesting}
          onDelete={setRemoving}
        />
      )}
      {testing === null ? null : (
        <WebhookTestDialog webhook={testing} onClose={() => setTesting(null)} />
      )}
      <ConfirmDialog
        testId={testIds.dialog("webhook-remove")}
        open={removing !== null}
        title={t("next.webhooks.remove")}
        busy={busy}
        body={t("next.webhooks.removeConfirm", { name: removing?.name })}
        onConfirm={() => removing && void remove(removing.id)}
        onDismiss={() => setRemoving(null)}
      />
    </>
  );
}

/** A control in a row that opens its record keeps its own clicks and keys. */
const OWN = {
  onClick: (event: { stopPropagation: () => void }) => event.stopPropagation(),
  onKeyDown: (event: { stopPropagation: () => void }) =>
    event.stopPropagation(),
};

/** The first event, and how many more there are. */
const eventsText = ([first, ...others]: readonly string[]) =>
  first === undefined
    ? EM_DASH
    : others.length === 0
      ? first
      : `${first} +${others.length}`;

function RowAction({
  icon,
  title,
  onClick,
  testId,
}: {
  icon: IconName;
  title: string;
  onClick: () => void;
  testId: string;
}) {
  return (
    <SecondaryButton
      className="h-7 px-2"
      title={title}
      onClick={onClick}
      testId={testId}
    >
      <Icon name={icon} size={13} />
    </SecondaryButton>
  );
}
