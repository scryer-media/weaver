// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback, useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router";
import { useTranslate } from "@/lib/context/translate-context";
import { refusalMessage } from "@/lib/refusal";
import { settingsIds } from "@/next/testids";
import { TouchFact } from "../../../components/cards";
import { SecondaryButton, Select } from "../../../components/controls";
import { CursorPager } from "../../../components/CursorPager";
import { Cell } from "../../../components/rows";
import { EM_DASH, formatDate } from "../../../data/format";
import { formatRunDuration } from "../../../data/script-runs";
import { useWebhookApi } from "../../../features/webhooks/data";
import {
  OutcomeMark,
  OutcomeStatus,
} from "../../../features/webhooks/OutcomeMark";
import type { WebhookName } from "../../../features/webhooks/types";
import { useCursorPages } from "../../../features/webhooks/use-cursor-pages";
import { eventLabel } from "../../../features/webhooks/words";
import {
  PanelControls,
  SettingsBlocks,
  usePanelStatus,
  type SettingsBlock,
} from "../framework";

const PAGE_SIZE = 25;

/** What one webhook sent, newest first, a page at a time; the address names the webhook. */
export function WebhookDeliveriesPanel() {
  const t = useTranslate();
  const api = useWebhookApi();
  const [params, setParams] = useSearchParams();
  const [names, setNames] = useState<readonly WebhookName[] | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let live = true;
    void api.webhookNames().then((result) => {
      if (!live) return;
      setNames(result.ok ? result.data : []);
      setError(result.ok ? null : refusalMessage(t, result.error));
    });
    return () => {
      live = false;
    };
  }, [api, t]);
  usePanelStatus(error, error !== null);

  const webhooks = useMemo(
    () =>
      (names ?? []).map(({ id, name }) => ({ value: String(id), label: name })),
    [names],
  );
  const asked = params.get("webhook");
  const shown =
    webhooks.find((webhook) => webhook.value === asked)?.value ??
    webhooks[0]?.value ??
    null;

  const read = useCallback(
    async (before: number | null) => {
      const result = await api.webhookDeliveries({
        webhookId: Number(shown),
        limit: PAGE_SIZE,
        before,
      });
      return result.ok
        ? {
            ok: true as const,
            data: {
              rows: result.data.deliveries,
              next: result.data.nextBefore,
            },
          }
        : result;
    },
    [api, shown],
  );
  const pages = useCursorPages(shown === null ? null : read);

  const blocks: SettingsBlock[] = [
    {
      kind: "table",
      id: "webhookDeliveries",
      title: t("next.webhooks.deliveries"),
      wide: true,
      columns: "152px minmax(128px, 1fr) minmax(0, 1.4fr) 92px 78px 72px",
      columnsSm: "136px minmax(0, 1fr) minmax(0, 1.4fr) 56px 64px 64px",
      headers: [
        t("next.schedules.time"),
        t("next.webhooks.event"),
        t("next.completed.outcome"),
        t("next.webhooks.httpStatus"),
        t("next.crossSeed.attempts"),
        t("next.scriptRuns.duration"),
      ],
      empty: t(
        shown === null ? "next.webhooks.empty" : "next.webhooks.noDeliveries",
      ),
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
      footer: pages.paged ? (
        <CursorPager onPrevious={pages.onPrevious} onNext={pages.onNext} />
      ) : undefined,
      rows: (pages.rows ?? []).map((delivery) => {
        const at = formatDate(delivery.at);
        const event = eventLabel(t, delivery.event);
        const status = delivery.httpStatus ?? EM_DASH;
        const duration =
          delivery.durationMs === null
            ? EM_DASH
            : formatRunDuration(delivery.durationMs);
        return {
          id: String(delivery.id),
          searchText: event,
          touch: {
            name: event,
            status: (
              <OutcomeStatus
                outcome={delivery.outcome}
                cause={delivery.cause}
                httpStatus={delivery.httpStatus}
              />
            ),
            lines: [
              <span key="sent" className="flex flex-wrap gap-x-4">
                <TouchFact
                  label={t("next.crossSeed.attempts")}
                  value={delivery.attempts}
                />
                <TouchFact
                  label={t("next.scriptRuns.duration")}
                  value={duration}
                />
              </span>,
              <span key="status" className="flex flex-wrap gap-x-4">
                <TouchFact
                  label={t("next.webhooks.httpStatus")}
                  value={status}
                />
                <span>{at}</span>
              </span>,
            ],
          },
          cells: [
            <Cell key="at" mono className="text-wv-muted" title={at}>
              {at}
            </Cell>,
            <Cell key="event" title={event}>
              {event}
            </Cell>,
            <OutcomeMark
              key="outcome"
              outcome={delivery.outcome}
              cause={delivery.cause}
              httpStatus={delivery.httpStatus}
            />,
            <Cell key="status" mono className="text-wv-muted">
              {status}
            </Cell>,
            <Cell key="attempts" mono className="text-wv-muted">
              {delivery.attempts}
            </Cell>,
            <Cell key="duration" mono className="text-wv-muted">
              {duration}
            </Cell>,
          ],
        };
      }),
    },
  ];

  return (
    <>
      <PanelControls>
        {shown === null ? null : (
          <Select
            testId={settingsIds.webhookDeliveriesOf}
            label={t("next.webhooks.webhook")}
            value={shown}
            className="min-w-0 sm:min-w-[180px]"
            options={webhooks}
            onChange={(webhook) => setParams({ webhook }, { replace: true })}
          />
        )}
        <SecondaryButton
          icon="refresh"
          disabled={shown === null}
          onClick={pages.refresh}
        >
          {t("action.refresh")}
        </SecondaryButton>
      </PanelControls>
      <SettingsBlocks
        blocks={blocks}
        loading={
          names === null ||
          (shown !== null && pages.rows === null && pages.error === null)
        }
      />
    </>
  );
}
