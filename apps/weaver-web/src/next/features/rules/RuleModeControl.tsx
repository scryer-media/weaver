// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { ConfirmDialog } from "@/next/components/ConfirmDialog";
import { Segmented } from "@/next/components/controls";
import { formatCount } from "@/next/data/format";
import { testIds } from "@/next/testids";
import type { EnableCounts, RuleMode } from "./rules-model";

export type RuleModeControlProps = {
  ruleId: number;
  mode: RuleMode;
  /** Asked for only; enabling a rule is confirmed first. */
  onChoose: (mode: RuleMode) => void;
  disabled?: boolean;
};

const MODES: readonly RuleMode[] = ["DISABLED", "DRY_RUN", "ENABLED"];

/** Whether a rule is off, only shows what it would do, or acts. */
export function RuleModeControl({
  ruleId,
  mode,
  onChoose,
  disabled = false,
}: RuleModeControlProps) {
  const t = useTranslate();
  return (
    <Segmented
      label={t("next.rules.mode.label")}
      value={mode}
      options={MODES.map((value) => ({
        value,
        label: t(`next.rules.mode.${value}`),
        disabled,
      }))}
      onChange={(next) => {
        if (next !== mode) {
          onChoose(next);
        }
      }}
      testId={testIds.field(`rule-${ruleId}-mode`)}
    />
  );
}

export type RuleEnableDialogProps = {
  /** What the rule matches now; the dialog is open while it is set. */
  counts: EnableCounts | null;
  /** Why the last confirmation did not go through. */
  problem: string | null;
  onConfirm: () => void;
  onCancel: () => void;
  busy?: boolean;
};

/** Asks before a rule acts on what it matches. */
export function RuleEnableDialog({
  counts,
  problem,
  onConfirm,
  onCancel,
  busy = false,
}: RuleEnableDialogProps) {
  const t = useTranslate();
  const count = (id: string, label: string, value: number | null) =>
    value === null ? null : (
      <div className="flex items-baseline justify-between gap-4">
        <dt>{label}</dt>
        <dd
          className="m-0 font-wv-mono text-wv-fg"
          data-testid={testIds.fieldValue(`rule-enable-${id}`)}
        >
          {formatCount(value)}
        </dd>
      </div>
    );
  return (
    <ConfirmDialog
      testId={testIds.dialog("rule-enable")}
      open={counts !== null}
      title={t("next.rules.enable.title")}
      destructive={false}
      busy={busy}
      confirmLabel={t("next.rules.enable.confirm")}
      body={
        counts === null ? null : (
          <div className="flex flex-col gap-3">
            {problem === null ? null : (
              <span role="alert" className="text-[13px] text-wv-error-text">
                {problem}
              </span>
            )}
            <dl className="m-0 flex flex-col gap-2">
              {count("matches", t("next.rules.enable.matches"), counts.matches)}
              {count(
                "private",
                t("next.rules.enable.private"),
                counts.privateTorrents,
              )}
              {count(
                "short-of-goal",
                t("next.rules.enable.shortOfGoal"),
                counts.shortOfGoal,
              )}
            </dl>
          </div>
        )
      }
      onConfirm={onConfirm}
      onDismiss={onCancel}
    />
  );
}
