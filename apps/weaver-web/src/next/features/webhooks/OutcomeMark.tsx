// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { settingsIds } from "@/next/testids";
import { RecordStatus } from "../../components/cards";
import { Square } from "../../components/chrome";
import { WV } from "../../data/palette";
import { isOneOf } from "../../data/named";
import {
  WEBHOOK_OUTCOMES,
  type Named,
  type WebhookFailure,
  type WebhookOutcome,
} from "./types";
import { failureText, outcomeLabel } from "./words";

interface Tone {
  color: string;
  text: string;
}

const OUTCOME_TONE: Record<WebhookOutcome, Tone> = {
  WAITING: { color: WV.inert, text: "text-wv-muted" },
  WAITING_FOR_ROUTE: { color: WV.warn, text: "text-wv-warn" },
  RETRYING: { color: WV.warn, text: "text-wv-warn" },
  DELIVERED: { color: WV.ok, text: "text-wv-ok" },
  FAILED: { color: WV.error, text: "text-wv-error-text" },
  DROPPED: { color: WV.error, text: "text-wv-error-text" },
};

const UNKNOWN_TONE: Tone = { color: WV.inert, text: "text-wv-muted" };

const outcomeTone = (outcome: Named<WebhookOutcome>) =>
  isOneOf(WEBHOOK_OUTCOMES, outcome) ? OUTCOME_TONE[outcome] : UNKNOWN_TONE;

/** How a delivery stands: a square of its colour and the word beside it, then the cause where it has one. */
export function OutcomeMark({
  outcome,
  cause = null,
  httpStatus = null,
}: {
  outcome: Named<WebhookOutcome>;
  cause?: Named<WebhookFailure> | null;
  httpStatus?: number | null;
}) {
  const t = useTranslate();
  const tone = outcomeTone(outcome);
  const word = outcomeLabel(t, outcome);
  const why = cause === null ? null : failureText(t, cause, httpStatus);
  return (
    <span
      data-testid={settingsIds.webhookOutcome(outcome)}
      title={why === null ? word : `${word} · ${why}`}
      className="flex min-w-0 items-center gap-[7px]"
    >
      <Square color={tone.color} />
      <span className="min-w-0 truncate text-[12.5px]">
        <span className={tone.text}>{word}</span>
        {why === null ? null : (
          <span className="text-wv-muted">{` · ${why}`}</span>
        )}
      </span>
    </span>
  );
}

/** The same on a record's card, where it wraps rather than being cut. */
export function OutcomeStatus({
  outcome,
  cause = null,
  httpStatus = null,
}: {
  outcome: Named<WebhookOutcome>;
  cause?: Named<WebhookFailure> | null;
  httpStatus?: number | null;
}) {
  const t = useTranslate();
  return (
    <RecordStatus color={outcomeTone(outcome).color}>
      {[
        outcomeLabel(t, outcome),
        ...(cause === null ? [] : [failureText(t, cause, httpStatus)]),
      ].join(" · ")}
    </RecordStatus>
  );
}
