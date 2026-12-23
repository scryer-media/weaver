// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useTranslate } from "@/lib/context/translate-context";
import { ConfirmDialog } from "@/next/components/ConfirmDialog";
import { Segmented } from "@/next/components/controls";
import { formatCount } from "@/next/data/format";
import { testIds } from "@/next/testids";
import type { EnableCounts, RuleMode } from "./rules-model";

export type RuleModeControlProps = {
  mode: RuleMode;
  onChange: (mode: Exclude<RuleMode, "ENABLED">) => void;
  /** What the rule matches now; the dialog is open while it is set. */
  enableCounts: EnableCounts | null;
  onRequestEnable: () => void;
  onConfirmEnable: () => void;
  onCancelEnable: () => void;
  busy?: boolean;
};

const MODES: readonly RuleMode[] = ["DISABLED", "DRY_RUN", "ENABLED"];

/** Whether a rule is off, only shows what it would do, or acts. */
export function RuleModeControl({
  mode,
  onChange,
  enableCounts,
  onRequestEnable,
  onConfirmEnable,
  onCancelEnable,
  busy = false,
}: RuleModeControlProps) {
  const t = useTranslate();
  const choose = (next: RuleMode) => {
    if (next === mode) {
      return;
    }
    switch (next) {
      case "ENABLED":
        onRequestEnable();
        return;
      case "DISABLED":
      case "DRY_RUN":
        onChange(next);
        return;
      default: {
        const unhandled: never = next;
        return unhandled;
      }
    }
  };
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
    <>
      <Segmented
        label={t("next.rules.mode.label")}
        value={mode}
        options={MODES.map((value) => ({
          value,
          label: t(`next.rules.mode.${value}`),
          disabled: busy,
        }))}
        onChange={choose}
        testId={testIds.field("rule-mode")}
      />
      <ConfirmDialog
        testId={testIds.dialog("rule-enable")}
        open={enableCounts !== null}
        title={t("next.rules.enable.title")}
        destructive={false}
        busy={busy}
        confirmLabel={t("next.rules.enable.confirm")}
        body={
          enableCounts === null ? null : (
            <dl className="m-0 flex flex-col gap-2">
              {count(
                "matches",
                t("next.rules.enable.matches"),
                enableCounts.matches,
              )}
              {count(
                "private",
                t("next.rules.enable.private"),
                enableCounts.privateTorrents,
              )}
              {count(
                "short-of-goal",
                t("next.rules.enable.shortOfGoal"),
                enableCounts.shortOfGoal,
              )}
            </dl>
          )
        }
        onConfirm={onConfirmEnable}
        onDismiss={onCancelEnable}
      />
    </>
  );
}
