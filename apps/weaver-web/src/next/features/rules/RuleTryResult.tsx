// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { ListRow } from "@/next/components/rows";
import { CHIP } from "@/next/components/Tags";
import { testIds } from "@/next/testids";
import type { ScriptJob } from "./builder-model";
import { actionValueText, failureLabel } from "./rule-labels";
import { fieldLabel } from "./rule-names";
import type { TryOutcome } from "./rules-model";

export type RuleTryResultProps = {
  outcome: TryOutcome | null;
  /** Names the script job the rule would run. */
  scriptJobs: readonly ScriptJob[];
};

const LINE = "px-4 py-[13px] text-[13px] sm:px-6";

function Row({
  id,
  label,
  value,
}: {
  id: string;
  label: string;
  value: ReactNode;
}) {
  return (
    <ListRow
      density="compact"
      testId={testIds.row("rule-try", id)}
      left={<span className="min-w-0 text-[13px] text-wv-fg">{label}</span>}
      rightClassName="min-w-0 max-w-full flex-initial flex-wrap justify-end gap-1 text-[12.5px] text-wv-muted"
      right={value}
    />
  );
}

function Outcome({
  outcome,
  scriptJobs,
}: {
  outcome: TryOutcome;
  scriptJobs: readonly ScriptJob[];
}) {
  const t = useTranslate();
  switch (outcome.kind) {
    case "NO_MATCH":
      return (
        <div className={`${LINE} text-wv-muted`}>
          {t("next.rules.try.noMatch")}
        </div>
      );
    case "DECIDED":
      return outcome.actions.map((action) => {
        const text = actionValueText(t, scriptJobs, action);
        return (
          <Row
            key={`${action.kind} ${action.value ?? ""}`}
            id={
              action.value === null
                ? action.kind
                : `${action.kind}-${action.value}`
            }
            label={t(`next.rules.action.${action.kind}`)}
            value={
              text === null ? null : (
                <span title={text} className={CHIP}>
                  <span className="truncate">{text}</span>
                </span>
              )
            }
          />
        );
      });
    case "HELD":
      return (
        <>
          <div className={`${LINE} text-wv-muted`}>
            {t("next.rules.try.held")}
          </div>
          {outcome.facts.map(({ name, reason }) => (
            <Row
              key={name}
              id={name}
              label={fieldLabel(t, name)}
              value={t(`next.rules.reason.${reason}`)}
            />
          ))}
        </>
      );
    case "FAILED":
      return (
        <div className={`${LINE} text-wv-error-text`}>
          {failureLabel(t, outcome.failure)}
        </div>
      );
    case "NO_SUCH_JOB":
      return (
        <div className={`${LINE} text-wv-muted`}>
          {t("next.rules.try.noSuchJob")}
        </div>
      );
    case "REFUSED":
      return (
        <div className={`${LINE} text-wv-error-text`}>
          {t("next.refusal.RULE_REFUSED")}
        </div>
      );
    default: {
      const unhandled: never = outcome;
      return unhandled;
    }
  }
}

/** What a rule makes of one download. */
export function RuleTryResult({ outcome, scriptJobs }: RuleTryResultProps) {
  return outcome === null ? null : (
    <div
      role="status"
      data-testid={testIds.field("rule-try")}
      data-outcome={outcome.kind}
      className="flex min-w-0 flex-col"
    >
      <Outcome outcome={outcome} scriptJobs={scriptJobs} />
    </div>
  );
}
