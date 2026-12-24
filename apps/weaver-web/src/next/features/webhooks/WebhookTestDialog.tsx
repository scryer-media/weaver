// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { refusalMessage } from "@/lib/refusal";
import { settingsIds, testIds } from "@/next/testids";
import { PrimaryButton, SecondaryButton } from "../../components/controls";
import { Dialog } from "../../components/Dialog";
import { EM_DASH } from "../../data/format";
import { useTorrentsAvailable } from "../../data/use-torrents-shown";
import { formatRunDuration } from "../../data/script-runs";
import { FieldRows, type FieldSpec } from "../../pages/settings/framework";
import { useWebhookApi } from "./data";
import { groupedEvents, listedEvents } from "./form";
import { OutcomeMark } from "./OutcomeMark";
import { eventLabel } from "./words";
import type {
  WebhookEvent,
  WebhookEventFacts,
  WebhookRow,
  WebhookTestResult,
} from "./types";

/**
 * A sample event sent to a saved webhook, once each time it is asked for, and
 * how that went. Opening the dialog sends nothing.
 */
export function WebhookTestDialog({
  webhook,
  onClose,
}: {
  webhook: Pick<WebhookRow, "id" | "name" | "events">;
  onClose: () => void;
}) {
  const t = useTranslate();
  const api = useWebhookApi();
  const torrentsAvailable = useTorrentsAvailable();
  const [offered, setOffered] = useState<readonly WebhookEventFacts[]>([]);
  const [event, setEvent] = useState<WebhookEvent | null>(
    webhook.events[0] ?? null,
  );
  const [sending, setSending] = useState(false);
  const [result, setResult] = useState<WebhookTestResult | null>(null);
  const [error, setError] = useState<string | null>(null);
  // An answer that comes after the dialog closed belongs to nothing on screen.
  const open = useRef(true);
  // Counts the tests sent: one of an event no longer chosen says nothing.
  const request = useRef(0);

  useEffect(() => {
    open.current = true;
    void api.webhookEventFacts().then((answer) => {
      if (!open.current) return;
      if (answer.ok) setOffered(answer.data);
      else setError(refusalMessage(t, answer.error));
    });
    return () => {
      open.current = false;
    };
  }, [api, t]);

  // Until the server has said which there are, the webhook's own.
  const events =
    offered.length === 0
      ? webhook.events
      : groupedEvents(
          listedEvents(offered, torrentsAvailable, webhook.events),
        ).flatMap((group) => group.events.map((entry) => entry.event));

  const send = async () => {
    if (event === null) return;
    const asked = ++request.current;
    setSending(true);
    setError(null);
    setResult(null);
    const answer = await api.testWebhook(webhook.id, event);
    if (!open.current || asked !== request.current) return;
    setSending(false);
    if (answer.ok) setResult(answer.data);
    else setError(refusalMessage(t, answer.error));
  };

  const fields: FieldSpec[] = [
    {
      id: "webhookTestEvent",
      label: t("next.webhooks.event"),
      control: {
        kind: "select",
        value: event ?? "",
        options: events.map((entry) => ({
          value: entry,
          label: eventLabel(t, entry),
        })),
        onChange: (next) => {
          request.current += 1;
          setSending(false);
          setEvent(events.find((entry) => entry === next) ?? null);
          setResult(null);
          setError(null);
        },
      },
    },
    ...(result === null
      ? []
      : [
          {
            id: "webhookTestOutcome",
            label: t("next.completed.outcome"),
            control: {
              kind: "custom" as const,
              control: (
                <div className="flex min-w-0">
                  <OutcomeMark
                    outcome={result.outcome}
                    cause={result.cause}
                    httpStatus={result.httpStatus}
                  />
                </div>
              ),
            },
          },
          {
            id: "webhookTestStatus",
            label: t("next.webhooks.httpStatus"),
            control: {
              kind: "static" as const,
              value: result.httpStatus ?? EM_DASH,
            },
          },
          {
            id: "webhookTestDuration",
            label: t("next.scriptRuns.duration"),
            control: {
              kind: "static" as const,
              value: formatRunDuration(result.durationMs),
            },
          },
        ]),
  ];

  return (
    <Dialog
      testId={testIds.dialog("webhook-test")}
      open
      title={t("next.webhooks.send")}
      note={webhook.name}
      width={560}
      onDismiss={onClose}
      footer={
        <>
          <SecondaryButton onClick={onClose}>
            {t("next.networking.close")}
          </SecondaryButton>
          <PrimaryButton
            icon="test"
            disabled={sending || event === null}
            onClick={() => void send()}
            testId={settingsIds.webhookTestSend}
          >
            {t(
              sending
                ? "next.webhooks.sending"
                : result === null
                  ? "next.webhooks.send"
                  : "next.webhooks.sendAgain",
            )}
          </PrimaryButton>
        </>
      }
    >
      <FieldRows fields={fields} />
      {error === null ? null : (
        <div
          role="alert"
          data-testid={testIds.editorError}
          className="flex-none border-b border-wv-hairline px-4 py-3 text-[12.5px] leading-[1.5] text-wv-error-text sm:px-6"
        >
          {error}
        </div>
      )}
    </Dialog>
  );
}
