// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useRef } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { settingsIds } from "@/next/testids";
import { Combobox } from "../../components/Combobox";
import { SecondaryButton, TextField } from "../../components/controls";
import { Icon } from "../../components/icons";
import {
  keepsStoredValue,
  lostStoredValue,
  offeredHeaderNames,
  type HeaderRow,
} from "./form";
import type {
  WebhookHeaderProblem,
  WebhookHeaderProblemCode,
  WebhookSecretProblemCode,
} from "./types";
import { headerProblemText, secretProblemText } from "./words";

/** A refused header, by the row it was sent from. */
export interface HeaderRowProblem {
  key: number;
  problem: WebhookHeaderProblem;
}

/** Which of a row's two fields a refusal is about. */
const FAULTY_FIELD: Record<WebhookHeaderProblemCode, "name" | "value"> = {
  EMPTY_NAME: "name",
  NAME_TOO_LONG: "name",
  NAME_LINE_BREAK: "name",
  NAME_NOT_TOKEN: "name",
  SET_BY_SENDER: "name",
  VALUE_TOO_LONG: "value",
  VALUE_LINE_BREAK: "value",
  VALUE_NOT_VISIBLE_ASCII: "value",
  DUPLICATE: "name",
  TOO_MANY: "name",
  VALUE_MISSING: "value",
  SECRET_UNKNOWN: "value",
};

/**
 * The headers a webhook sends, a name and a value to a row. A saved value is
 * never shown: left alone it stays, and typing replaces it.
 */
export function HeaderRows({
  rows,
  problem,
  secretProblem,
  basicLogin,
  onChange,
}: {
  rows: readonly HeaderRow[];
  problem: HeaderRowProblem | null;
  /** Why a secret one of the values links kept them from being saved; which one is not told. */
  secretProblem: WebhookSecretProblemCode | null;
  /** Whether a username or password is set, which the server sends as Authorization. */
  basicLogin: boolean;
  onChange: (next: HeaderRow[]) => void;
}) {
  const t = useTranslate();
  const refused = useRef<HTMLInputElement>(null);
  useEffect(() => {
    if (problem !== null) refused.current?.focus();
  }, [problem]);

  const change = (key: number, next: Partial<HeaderRow>) =>
    onChange(rows.map((row) => (row.key === key ? { ...row, ...next } : row)));
  return (
    <div className="flex flex-none flex-col gap-3 border-b border-wv-hairline px-4 py-[14px] sm:px-6">
      {rows.map((row, index) => {
        const fault = problem?.key === row.key ? problem.problem : null;
        const faulty = fault === null ? null : FAULTY_FIELD[fault.reason];
        return (
          <div key={row.key} className="flex flex-col gap-[6px]">
            <div className="grid grid-cols-[minmax(0,1fr)_auto] items-center gap-2 sm:grid-cols-[minmax(0,0.9fr)_minmax(0,1.2fr)_auto]">
              <Combobox
                label={t("next.webhooks.headerName")}
                placeholder={t("next.webhooks.headerName")}
                suggestions={offeredHeaderNames(row, rows, basicLogin).map(
                  (value) => ({ value }),
                )}
                value={row.name}
                invalid={faulty === "name"}
                ref={faulty === "name" ? refused : undefined}
                className="w-full"
                onChange={(name) => change(row.key, { name })}
                testId={settingsIds.webhookHeaderName(index)}
              />
              <TextField
                label={t("next.webhooks.headerValue")}
                placeholder={
                  keepsStoredValue(row)
                    ? "••••••••"
                    : t("next.webhooks.headerValue")
                }
                value={row.value}
                invalid={faulty === "value" || lostStoredValue(row)}
                ref={faulty === "value" ? refused : undefined}
                secret
                className="w-full min-w-0 max-sm:order-last max-sm:col-span-2"
                onChange={(value) => change(row.key, { value })}
                testId={settingsIds.webhookHeaderValue(index)}
              />
              <SecondaryButton
                className="px-[10px]"
                title={t("next.postProcessing.removeInput", { name: row.name })}
                onClick={() =>
                  onChange(rows.filter((other) => other.key !== row.key))
                }
                testId={settingsIds.webhookHeaderRemove(index)}
              >
                <Icon name="remove" size={13} />
              </SecondaryButton>
            </div>
            {fault === null ? null : (
              <span
                role="alert"
                data-testid={settingsIds.webhookHeaderProblem}
                data-problem={fault.reason}
                className="text-[12px] leading-[1.45] text-wv-error-text"
              >
                {headerProblemText(t, fault)}
              </span>
            )}
          </div>
        );
      })}
      {secretProblem === null ? null : (
        <span
          role="alert"
          data-testid={settingsIds.webhookHeaderProblem}
          data-problem={secretProblem}
          className="text-[12px] leading-[1.45] text-wv-error-text"
        >
          {secretProblemText(t, secretProblem)}
        </span>
      )}
      <div className="flex">
        <SecondaryButton
          icon="add"
          onClick={() =>
            onChange([
              ...rows,
              {
                key: Math.max(-1, ...rows.map((row) => row.key)) + 1,
                name: "",
                value: "",
                storedAs: null,
              },
            ])
          }
          testId={settingsIds.webhookHeaderAdd}
        >
          {t("next.webhooks.addHeader")}
        </SecondaryButton>
      </div>
    </div>
  );
}
