// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef, useState } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { refusalMessage } from "@/lib/refusal";
import { cn } from "@/lib/utils";
import { settingsIds, testIds } from "@/next/testids";
import {
  SecondaryButton,
  Select,
  TextArea,
  TextField,
} from "../../components/controls";
import { placeableSecrets, type SecretRef } from "../../data/secrets";
import { Fold } from "../../pages/settings/framework";
import {
  InsertChip,
  InsertGroup,
  SecretInserts,
  useInsertAtCaret,
} from "../secrets/SecretInserts";
import { useWebhookApi } from "./data";
import type { OfferedFact } from "./form";
import { indexAtByte } from "./template-text";
import type {
  Named,
  WebhookContentType,
  WebhookEvent,
  WebhookSecretProblemCode,
  WebhookTemplateField,
  WebhookTemplateProblem,
} from "./types";
import { eventLabel, secretProblemText, templateProblemText } from "./words";

/** A preview, and what it was made from: it shows only while that has not changed. */
interface Preview {
  template: string;
  contentType: Named<WebhookContentType>;
  sample: WebhookEvent;
  text: string | null;
  error: string | null;
}

/**
 * A template typed in place: the facts and the saved secrets it may name, each
 * inserted at the caret, what the server finds wrong with it, and the text a sample event
 * gives. The server alone reads a template, so a mistake shows once it is
 * asked, by a preview or a save, with the caret put where it said.
 */
export function TemplateField({
  field,
  label,
  value,
  onChange,
  multiline = false,
  facts,
  secrets,
  events,
  contentType,
  problem,
  onProblem,
  secretProblem,
}: {
  field: WebhookTemplateField;
  label: string;
  value: string;
  onChange: (next: string) => void;
  multiline?: boolean;
  facts: readonly OfferedFact[];
  secrets: readonly SecretRef[];
  /** The events chosen for the webhook. */
  events: readonly WebhookEvent[];
  contentType: Named<WebhookContentType>;
  /** What the server last found wrong with the template as it stands. */
  problem: WebhookTemplateProblem | null;
  onProblem: (problem: WebhookTemplateProblem | null) => void;
  /** Why a secret the template links kept it from being saved. */
  secretProblem: WebhookSecretProblemCode | null;
}) {
  const t = useTranslate();
  const api = useWebhookApi();
  const { input, onFocus, insert } = useInsertAtCaret(value, onChange);
  const request = useRef(0);
  const [factsOpen, setFactsOpen] = useState(false);
  const [chosen, setChosen] = useState<WebhookEvent | null>(null);
  const [made, setMade] = useState<Preview | null>(null);

  const sample = events.find((event) => event === chosen) ?? events[0] ?? null;
  const preview =
    made?.template === value &&
    made.contentType === contentType &&
    made.sample === sample
      ? made
      : null;

  useEffect(() => {
    const node = input.current;
    if (problem === null || problem.offset === null || node === null) return;
    const at = indexAtByte(node.value, problem.offset);
    node.focus();
    node.setSelectionRange(at, at);
  }, [input, problem]);
  useEffect(() => {
    if (secretProblem !== null) input.current?.focus();
  }, [input, secretProblem]);

  const insertable = facts.length > 0 || placeableSecrets(secrets).length > 0;
  const refused =
    problem !== null
      ? { code: problem.code, text: templateProblemText(t, problem) }
      : secretProblem !== null
        ? { code: secretProblem, text: secretProblemText(t, secretProblem) }
        : null;

  const showPreview = async (event: WebhookEvent) => {
    const asked = ++request.current;
    const result = await api.previewWebhookTemplate({
      field,
      template: value,
      contentType,
      events,
      sample: event,
    });
    // What is found in a template since typed over is not said of the new one.
    if (asked !== request.current || input.current?.value !== value) return;
    const said = { template: value, contentType, sample: event };
    if (!result.ok) {
      setMade({ ...said, text: null, error: refusalMessage(t, result.error) });
      return;
    }
    onProblem(result.data.problem);
    setMade(
      result.data.problem === null
        ? { ...said, text: result.data.text, error: null }
        : null,
    );
  };

  const shared = {
    label,
    value,
    onChange,
    invalid: refused !== null,
    testId: settingsIds.webhookTemplate(field),
  };
  return (
    <div className="flex flex-none flex-col gap-[10px] border-b border-wv-hairline px-4 py-[14px] sm:px-6">
      <span
        aria-hidden="true"
        className="text-[13.5px] font-medium tracking-[-0.005em] text-wv-fg wv-touch:text-[15px] wv-touch:font-normal"
      >
        {label}
      </span>
      <div className="flex min-w-0" onFocus={onFocus}>
        {multiline ? (
          <TextArea
            {...shared}
            rows={6}
            className="w-full"
            ref={(node) => {
              input.current = node;
            }}
          />
        ) : (
          <TextField
            {...shared}
            secret
            className="w-full min-w-0"
            ref={(node) => {
              input.current = node;
            }}
          />
        )}
      </div>
      {refused === null ? null : (
        <span
          role="alert"
          data-testid={settingsIds.webhookTemplateProblem(field)}
          data-problem={refused.code}
          className="text-[12px] leading-[1.45] text-wv-error-text"
        >
          {refused.text}
        </span>
      )}
      <div className="flex flex-col">
        <div className="flex flex-wrap items-center gap-2">
          <SecondaryButton
            size="compact"
            disabled={!insertable}
            expanded={factsOpen}
            onClick={() => setFactsOpen(!factsOpen)}
            testId={settingsIds.webhookTemplateFacts(field)}
          >
            {t("next.webhooks.facts")}
          </SecondaryButton>
          <SecondaryButton
            size="compact"
            disabled={value === "" || sample === null}
            onClick={() => sample !== null && void showPreview(sample)}
            testId={settingsIds.webhookTemplatePreview(field)}
          >
            {t("next.posting.preview")}
          </SecondaryButton>
        </div>
        <Fold open={factsOpen && insertable}>
          {facts.length === 0 ? null : (
            <InsertGroup label={t("next.webhooks.facts")}>
              {facts.map((fact) => (
                <InsertChip
                  key={fact.name}
                  testId={settingsIds.webhookTemplateFact(field, fact.name)}
                  onClick={() => insert(`{${fact.name}}`)}
                >
                  <span className="min-w-0 truncate">{fact.name}</span>
                  {fact.kind === "LIST" ? (
                    <FactMark>{t("next.webhooks.factList")}</FactMark>
                  ) : null}
                  {fact.everyEvent ? null : (
                    <FactMark>{t("next.webhooks.factSomeEvents")}</FactMark>
                  )}
                </InsertChip>
              ))}
            </InsertGroup>
          )}
          <SecretInserts
            secrets={secrets}
            heading
            onInsert={insert}
            testId={testIds.option(
              settingsIds.webhookTemplate(field),
              "secrets",
            )}
          />
        </Fold>
      </div>
      {preview === null || sample === null ? null : (
        <div className="flex min-w-0 flex-col items-start gap-2">
          {events.length < 2 ? null : (
            <Select
              label={t("next.webhooks.sampleEvent")}
              value={sample}
              options={events.map((event) => ({
                value: event,
                label: eventLabel(t, event),
              }))}
              onChange={(event) => {
                setChosen(event);
                void showPreview(event);
              }}
              testId={settingsIds.webhookTemplateSample(field)}
            />
          )}
          <pre
            data-testid={settingsIds.webhookTemplateText(field)}
            role={preview.error === null ? undefined : "alert"}
            className={cn(
              "m-0 max-h-60 w-full overflow-auto bg-wv-input px-3 py-2 font-wv-mono text-[12px] leading-[1.55] break-words whitespace-pre-wrap",
              preview.error === null ? "text-wv-fg" : "text-wv-error-text",
            )}
          >
            {preview.error ?? preview.text}
          </pre>
        </div>
      )}
    </div>
  );
}

/** What sets a fact apart from the others: that it is a list, or not in every event. */
function FactMark({ children }: { children: string }) {
  return (
    <span className="flex-none text-[10.5px] text-wv-muted wv-touch:text-[12px]">
      {children}
    </span>
  );
}
