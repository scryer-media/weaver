// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ReactNode } from "react";
import { useTranslate } from "@/lib/context/translate-context";
import { ListRow } from "@/next/components/rows";
import { CHIP } from "@/next/components/Tags";
import { testIds } from "@/next/testids";
import { RUN_SCRIPT, type ScriptJob } from "./builder-model";
import { fieldLabel, headLabel, labelOr, scriptJobName } from "./rule-labels";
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
      return outcome.outputs.map(({ head, values }) => (
        <Row
          key={head}
          id={head}
          label={headLabel(t, head)}
          value={values.map((value) => {
            const text =
              head === RUN_SCRIPT ? scriptJobName(scriptJobs, value) : value;
            return (
              <span key={value} title={text} className={CHIP}>
                <span className="truncate">{text}</span>
              </span>
            );
          })}
        />
      ));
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
              label={fieldLabel(t, "FACTS", name)}
              value={labelOr(t, `next.rules.reason.${reason}`, reason)}
            />
          ))}
        </>
      );
    case "FAILED":
      return (
        <div className={`${LINE} text-wv-error-text`}>
          {t(`next.rules.try.failed.${outcome.code}`)}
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
