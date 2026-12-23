// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useId, useRef } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { settingsIds, testIds } from "@/next/testids";
import { SecondaryButton, TextField } from "../../components/controls";
import { Icon } from "../../components/icons";
import {
  keepsStoredValue,
  lostStoredValue,
  offeredHeaderNames,
  type HeaderRow,
} from "./form";
import type { WebhookHeaderProblem } from "./types";
import { headerProblemText } from "./words";

/** A refused header, by the row it was sent from. */
export interface HeaderRowProblem {
  key: number;
  problem: WebhookHeaderProblem;
}

/**
 * The headers a webhook sends, a name and a value to a row. A saved value is
 * never shown: left alone it stays, and typing replaces it.
 */
export function HeaderRows({
  rows,
  problem,
  basicLogin,
  onChange,
}: {
  rows: readonly HeaderRow[];
  problem: HeaderRowProblem | null;
  /** Whether a username or password is set, which the server sends as Authorization. */
  basicLogin: boolean;
  onChange: (next: HeaderRow[]) => void;
}) {
  const t = useTranslate();
  const id = useId();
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
        const names = `${id}-names-${row.key}`;
        const nameId = settingsIds.webhookHeaderName(index);
        return (
          <div key={row.key} className="flex flex-col gap-[6px]">
            <div className="grid grid-cols-[minmax(0,1fr)_auto] items-center gap-2 sm:grid-cols-[minmax(0,0.9fr)_minmax(0,1.2fr)_auto]">
              <TextField
                label={t("next.webhooks.headerName")}
                placeholder={t("next.webhooks.headerName")}
                list={names}
                value={row.name}
                invalid={fault !== null}
                ref={fault === null ? undefined : refused}
                className="w-full min-w-0"
                onChange={(name) => change(row.key, { name })}
                testId={nameId}
              />
              <datalist id={names} data-testid={testIds.menu(nameId)}>
                {offeredHeaderNames(row, rows, basicLogin).map((name) => (
                  <option
                    key={name}
                    value={name}
                    data-testid={testIds.option(nameId, name)}
                  />
                ))}
              </datalist>
              <TextField
                label={t("next.webhooks.headerValue")}
                placeholder={
                  keepsStoredValue(row)
                    ? "••••••••"
                    : t("next.webhooks.headerValue")
                }
                value={row.value}
                invalid={lostStoredValue(row)}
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
